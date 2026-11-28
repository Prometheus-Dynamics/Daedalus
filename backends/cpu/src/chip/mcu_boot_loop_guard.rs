//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! persistent RTC/NVRAM boot-loop & reset-cause state machine ([`McuBootLoopGuard`]).
//!
//! Serializes into a compact fixed 48-byte CRC-32C-protected record ([`BOOT_LOOP_RECORD_LEN`])
//! suitable for surviving soft/WDT/brownout resets in uninitialized RTC RAM or NVRAM: classifies
//! [`ResetCause`] (`PowerOn | SoftReset | OtaUpdate | TaskWdt | IntWdt | Brownout | Panic |
//! Unknown`), tracks `total_boots`, `unclean_reset_streak`, `brownout_count`, `wdt_count`,
//! `panic_count`, and `last_uptime_s` before reset, clears `unclean_reset_streak` once a boot
//! reaches `healthy_uptime_s` (default `30 s`), recommends [`BootLoopAction`] (`Normal |
//! SafeMode | RollbackOta | HaltDiagnostic`; `HaltDiagnostic` is opt-in so firmware never
//! auto-halts by default), and exports zero-`core::fmt` JSON via [`write_boot_loop_json`]
//! (strictly omitting any `min` keys).

use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// 4-byte magic prefix for serialized RTC/NVRAM boot-loop records (`"DBLG"`).
pub const BOOT_LOOP_MAGIC: [u8; 4] = *b"DBLG";
/// Current wire format version (`1`).
pub const BOOT_LOOP_VERSION: u8 = 1;
/// Exact fixed byte length of one CRC-32C-protected RTC/NVRAM boot-loop record (`48 B`).
pub const BOOT_LOOP_RECORD_LEN: usize = 48;
/// Default uptime in seconds required to mark the current boot healthy (`30 s`).
pub const DEFAULT_HEALTHY_UPTIME_S: u32 = 30;
/// Default `unclean_reset_streak` triggering [`BootLoopAction::SafeMode`] (`2`).
pub const DEFAULT_SAFE_MODE_STREAK: u32 = 2;
/// Default `unclean_reset_streak` triggering [`BootLoopAction::RollbackOta`] (`4`).
pub const DEFAULT_ROLLBACK_OTA_STREAK: u32 = 4;
/// Default `unclean_reset_streak` triggering [`BootLoopAction::HaltDiagnostic`] (`0` = opt-in).
pub const DEFAULT_HALT_DIAGNOSTIC_STREAK: u32 = 0;

const FLAG_BOOT_HEALTHY: u8 = 1 << 0;

/// Error returned when decoding a persisted RTC/NVRAM boot-loop record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum BootLoopError {
    BufferTooSmall,
    BadMagic,
    UnsupportedVersion,
    BadCrc,
    InvalidResetCause,
}

/// Hardware/firmware reset cause reported at boot entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ResetCause {
    #[default]
    PowerOn = 0,
    SoftReset = 1,
    OtaUpdate = 2,
    TaskWdt = 3,
    IntWdt = 4,
    Brownout = 5,
    Panic = 6,
    Unknown = 7,
}

impl ResetCause {
    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::PowerOn),
            1 => Some(Self::SoftReset),
            2 => Some(Self::OtaUpdate),
            3 => Some(Self::TaskWdt),
            4 => Some(Self::IntWdt),
            5 => Some(Self::Brownout),
            6 => Some(Self::Panic),
            7 => Some(Self::Unknown),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PowerOn => "power_on",
            Self::SoftReset => "soft_reset",
            Self::OtaUpdate => "ota_update",
            Self::TaskWdt => "task_wdt",
            Self::IntWdt => "int_wdt",
            Self::Brownout => "brownout",
            Self::Panic => "panic",
            Self::Unknown => "unknown",
        }
    }

    /// Returns `true` for fault/unexpected reset causes that increment `unclean_reset_streak`.
    #[inline]
    pub const fn is_unclean(self) -> bool {
        matches!(
            self,
            Self::TaskWdt | Self::IntWdt | Self::Brownout | Self::Panic | Self::Unknown
        )
    }
}

/// Recommended boot recovery action derived from `unclean_reset_streak`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BootLoopAction {
    #[default]
    Normal = 0,
    SafeMode = 1,
    RollbackOta = 2,
    HaltDiagnostic = 3,
}

impl BootLoopAction {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::SafeMode => "safe_mode",
            Self::RollbackOta => "rollback_ota",
            Self::HaltDiagnostic => "halt_diagnostic",
        }
    }
}

/// Configurable thresholds for [`McuBootLoopGuard`] (`0` disables a threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BootLoopConfig {
    /// Uptime in seconds required to clear `unclean_reset_streak` (`0` clamps to `1`).
    pub healthy_uptime_s: u32,
    /// `unclean_reset_streak` (`>=`) triggering [`BootLoopAction::SafeMode`].
    pub safe_mode_streak: u32,
    /// `unclean_reset_streak` (`>=`) triggering [`BootLoopAction::RollbackOta`].
    pub rollback_ota_streak: u32,
    /// Opt-in `unclean_reset_streak` (`>=`) triggering [`BootLoopAction::HaltDiagnostic`]
    /// (`0` disables automatic halting by default).
    pub halt_diagnostic_streak: u32,
}

impl Default for BootLoopConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl BootLoopConfig {
    pub const fn new() -> Self {
        Self {
            healthy_uptime_s: DEFAULT_HEALTHY_UPTIME_S,
            safe_mode_streak: DEFAULT_SAFE_MODE_STREAK,
            rollback_ota_streak: DEFAULT_ROLLBACK_OTA_STREAK,
            halt_diagnostic_streak: DEFAULT_HALT_DIAGNOSTIC_STREAK,
        }
    }
}

/// Persisted state payload protected by CRC-32C inside [`BOOT_LOOP_RECORD_LEN`] bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BootLoopState {
    pub last_reset_cause: ResetCause,
    pub current_boot_healthy: bool,
    pub total_boots: u32,
    pub unclean_reset_streak: u32,
    pub brownout_count: u32,
    pub wdt_count: u32,
    pub panic_count: u32,
    pub last_uptime_s: u32,
    pub current_uptime_s: u32,
    pub safe_mode_entries: u32,
    pub rollback_requests: u32,
}

impl BootLoopState {
    pub const EMPTY: Self = Self {
        last_reset_cause: ResetCause::PowerOn,
        current_boot_healthy: false,
        total_boots: 0,
        unclean_reset_streak: 0,
        brownout_count: 0,
        wdt_count: 0,
        panic_count: 0,
        last_uptime_s: 0,
        current_uptime_s: 0,
        safe_mode_entries: 0,
        rollback_requests: 0,
    };

    /// Encodes this state into a fixed 48-byte CRC-32C-protected RTC/NVRAM record.
    pub fn encode_rtc(&self, out: &mut [u8]) -> Result<usize, BootLoopError> {
        if out.len() < BOOT_LOOP_RECORD_LEN {
            return Err(BootLoopError::BufferTooSmall);
        }
        let mut buf = [0u8; BOOT_LOOP_RECORD_LEN];
        buf[0] = BOOT_LOOP_MAGIC[0];
        buf[1] = BOOT_LOOP_MAGIC[1];
        buf[2] = BOOT_LOOP_MAGIC[2];
        buf[3] = BOOT_LOOP_MAGIC[3];
        buf[4] = BOOT_LOOP_VERSION;
        buf[5] = self.last_reset_cause as u8;
        buf[6] = if self.current_boot_healthy {
            FLAG_BOOT_HEALTHY
        } else {
            0
        };
        buf[7] = 0;
        put_le_u32(&mut buf, 8, self.total_boots);
        put_le_u32(&mut buf, 12, self.unclean_reset_streak);
        put_le_u32(&mut buf, 16, self.brownout_count);
        put_le_u32(&mut buf, 20, self.wdt_count);
        put_le_u32(&mut buf, 24, self.panic_count);
        put_le_u32(&mut buf, 28, self.last_uptime_s);
        put_le_u32(&mut buf, 32, self.current_uptime_s);
        put_le_u32(&mut buf, 36, self.safe_mode_entries);
        put_le_u32(&mut buf, 40, self.rollback_requests);
        let crc = crc32c(&buf[..44]);
        put_le_u32(&mut buf, 44, crc);
        for (dst, &src) in out.iter_mut().zip(buf.iter()) {
            *dst = src;
        }
        Ok(BOOT_LOOP_RECORD_LEN)
    }

    /// Decodes and validates CRC-32C of a 48-byte persisted RTC/NVRAM record.
    pub fn decode_rtc(src: &[u8]) -> Result<Self, BootLoopError> {
        if src.len() < BOOT_LOOP_RECORD_LEN {
            return Err(BootLoopError::BufferTooSmall);
        }
        let mut buf = [0u8; BOOT_LOOP_RECORD_LEN];
        for (dst, &b) in buf.iter_mut().zip(src.iter()) {
            *dst = b;
        }
        if buf[0] != BOOT_LOOP_MAGIC[0]
            || buf[1] != BOOT_LOOP_MAGIC[1]
            || buf[2] != BOOT_LOOP_MAGIC[2]
            || buf[3] != BOOT_LOOP_MAGIC[3]
        {
            return Err(BootLoopError::BadMagic);
        }
        if buf[4] != BOOT_LOOP_VERSION {
            return Err(BootLoopError::UnsupportedVersion);
        }
        let stored_crc = get_le_u32(&buf, 44);
        let actual_crc = crc32c(&buf[..44]);
        if stored_crc != actual_crc {
            return Err(BootLoopError::BadCrc);
        }
        let cause = ResetCause::from_u8(buf[5]).ok_or(BootLoopError::InvalidResetCause)?;
        Ok(Self {
            last_reset_cause: cause,
            current_boot_healthy: (buf[6] & FLAG_BOOT_HEALTHY) != 0,
            total_boots: get_le_u32(&buf, 8),
            unclean_reset_streak: get_le_u32(&buf, 12),
            brownout_count: get_le_u32(&buf, 16),
            wdt_count: get_le_u32(&buf, 20),
            panic_count: get_le_u32(&buf, 24),
            last_uptime_s: get_le_u32(&buf, 28),
            current_uptime_s: get_le_u32(&buf, 32),
            safe_mode_entries: get_le_u32(&buf, 36),
            rollback_requests: get_le_u32(&buf, 40),
        })
    }
}

/// Point-in-time snapshot returned by [`McuBootLoopGuard::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BootLoopSnapshot {
    pub action: BootLoopAction,
    pub rtc_restored: bool,
    pub healthy_uptime_s: u32,
    pub state: BootLoopState,
}

/// Fixed `Copy` persistent RTC/NVRAM-friendly boot-loop & reset-cause state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuBootLoopGuard {
    cfg: BootLoopConfig,
    rtc_restored: bool,
    state: BootLoopState,
}

impl Default for McuBootLoopGuard {
    fn default() -> Self {
        Self::new(BootLoopConfig::default())
    }
}

impl McuBootLoopGuard {
    /// Creates a fresh boot-loop guard with `cfg` (`healthy_uptime_s` `0` clamps to `1`).
    pub const fn new(mut cfg: BootLoopConfig) -> Self {
        if cfg.healthy_uptime_s == 0 {
            cfg.healthy_uptime_s = 1;
        }
        Self {
            cfg,
            rtc_restored: false,
            state: BootLoopState::EMPTY,
        }
    }

    /// Restores a guard from a 48-byte RTC/NVRAM buffer if its magic, version, and CRC-32C are
    /// valid; otherwise returns a fresh zeroed guard with `rtc_restored = false`.
    pub fn from_rtc_bytes_or_fresh(bytes: &[u8], cfg: BootLoopConfig) -> (Self, bool) {
        let mut guard = Self::new(cfg);
        match BootLoopState::decode_rtc(bytes) {
            Ok(state) => {
                guard.state = state;
                guard.rtc_restored = true;
                (guard, true)
            }
            Err(_) => (guard, false),
        }
    }

    #[inline]
    pub const fn config(&self) -> &BootLoopConfig {
        &self.cfg
    }

    #[inline]
    pub const fn state(&self) -> &BootLoopState {
        &self.state
    }

    #[inline]
    pub const fn rtc_restored(&self) -> bool {
        self.rtc_restored
    }

    /// Encodes the persisted RTC/NVRAM record with a fresh CRC-32C trailer.
    #[inline]
    pub fn encode_rtc(&self, out: &mut [u8]) -> Result<usize, BootLoopError> {
        self.state.encode_rtc(out)
    }

    /// Records a boot event with hardware `cause`, promoting previous `current_uptime_s` to
    /// `last_uptime_s`, updating reset counters & `unclean_reset_streak`, and returning the
    /// recommended [`BootLoopAction`].
    pub fn record_boot(&mut self, cause: ResetCause) -> BootLoopAction {
        if self.state.total_boots > 0 {
            self.state.last_uptime_s = self.state.current_uptime_s;
        }
        self.state.current_uptime_s = 0;
        self.state.current_boot_healthy = false;
        self.state.last_reset_cause = cause;
        self.state.total_boots = self.state.total_boots.saturating_add(1);

        match cause {
            ResetCause::PowerOn | ResetCause::OtaUpdate => {
                self.state.unclean_reset_streak = 0;
            }
            ResetCause::SoftReset => {}
            ResetCause::TaskWdt | ResetCause::IntWdt => {
                self.state.wdt_count = self.state.wdt_count.saturating_add(1);
                self.state.unclean_reset_streak = self.state.unclean_reset_streak.saturating_add(1);
            }
            ResetCause::Brownout => {
                self.state.brownout_count = self.state.brownout_count.saturating_add(1);
                self.state.unclean_reset_streak = self.state.unclean_reset_streak.saturating_add(1);
            }
            ResetCause::Panic => {
                self.state.panic_count = self.state.panic_count.saturating_add(1);
                self.state.unclean_reset_streak = self.state.unclean_reset_streak.saturating_add(1);
            }
            ResetCause::Unknown => {
                self.state.unclean_reset_streak = self.state.unclean_reset_streak.saturating_add(1);
            }
        }

        let act = self.action();
        match act {
            BootLoopAction::SafeMode => {
                self.state.safe_mode_entries = self.state.safe_mode_entries.saturating_add(1);
            }
            BootLoopAction::RollbackOta => {
                self.state.rollback_requests = self.state.rollback_requests.saturating_add(1);
            }
            BootLoopAction::Normal | BootLoopAction::HaltDiagnostic => {}
        }
        act
    }

    /// Updates the current boot's observed uptime in seconds. Once `uptime_s >= healthy_uptime_s`,
    /// clears `unclean_reset_streak` to `0` and marks `current_boot_healthy = true` (returns
    /// `true` on the transition to healthy).
    pub fn update_uptime_s(&mut self, uptime_s: u32) -> bool {
        if uptime_s > self.state.current_uptime_s {
            self.state.current_uptime_s = uptime_s;
        }
        if !self.state.current_boot_healthy
            && self.state.current_uptime_s >= self.cfg.healthy_uptime_s
        {
            self.state.current_boot_healthy = true;
            self.state.unclean_reset_streak = 0;
            return true;
        }
        false
    }

    /// Manually clears `unclean_reset_streak` (operator recovery).
    #[inline]
    pub fn clear_streak(&mut self) {
        self.state.unclean_reset_streak = 0;
    }

    /// Evaluates [`BootLoopAction`] from `unclean_reset_streak` and `cfg` thresholds.
    pub const fn action(&self) -> BootLoopAction {
        let s = self.state.unclean_reset_streak;
        let c = &self.cfg;
        if c.halt_diagnostic_streak > 0 && s >= c.halt_diagnostic_streak {
            return BootLoopAction::HaltDiagnostic;
        }
        if c.rollback_ota_streak > 0 && s >= c.rollback_ota_streak {
            return BootLoopAction::RollbackOta;
        }
        if c.safe_mode_streak > 0 && s >= c.safe_mode_streak {
            return BootLoopAction::SafeMode;
        }
        BootLoopAction::Normal
    }

    /// Captures a complete point-in-time [`BootLoopSnapshot`].
    #[inline]
    pub const fn snapshot(&self) -> BootLoopSnapshot {
        BootLoopSnapshot {
            action: self.action(),
            rtc_restored: self.rtc_restored,
            healthy_uptime_s: self.cfg.healthy_uptime_s,
            state: self.state,
        }
    }

    /// Clears all persisted counters and resets to fresh state while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes current boot-loop guard state into `out` as zero-`core::fmt` JSON.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_boot_loop_json(self, out)
    }
}

#[inline]
fn put_le_u32(buf: &mut [u8; BOOT_LOOP_RECORD_LEN], off: usize, v: u32) {
    let b = v.to_le_bytes();
    buf[off] = b[0];
    buf[off + 1] = b[1];
    buf[off + 2] = b[2];
    buf[off + 3] = b[3];
}

#[inline]
fn get_le_u32(buf: &[u8; BOOT_LOOP_RECORD_LEN], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn kv(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for [`McuBootLoopGuard`]
/// (strictly omitting any `min` keys).
pub fn write_boot_loop_json(
    guard: &McuBootLoopGuard,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = guard.snapshot();
    let st = &s.state;
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"action\":\"")?;
    w.bytes(s.action.as_str().as_bytes())?;
    w.bytes(b"\",\"last_reset_cause\":\"")?;
    w.bytes(st.last_reset_cause.as_str().as_bytes())?;
    w.bytes(b"\",\"rtc_restored\":")?;
    w.bool_lit(s.rtc_restored)?;
    w.bytes(b",\"current_boot_healthy\":")?;
    w.bool_lit(st.current_boot_healthy)?;
    let kvs: [(&[u8], u32); 10] = [
        (b",\"healthy_uptime_s\":", s.healthy_uptime_s),
        (b",\"total_boots\":", st.total_boots),
        (b",\"unclean_reset_streak\":", st.unclean_reset_streak),
        (b",\"brownout_count\":", st.brownout_count),
        (b",\"wdt_count\":", st.wdt_count),
        (b",\"panic_count\":", st.panic_count),
        (b",\"last_uptime_s\":", st.last_uptime_s),
        (b",\"current_uptime_s\":", st.current_uptime_s),
        (b",\"safe_mode_entries\":", st.safe_mode_entries),
        (b",\"rollback_requests\":", st.rollback_requests),
    ];
    for &(k, v) in &kvs {
        kv(w, k, v)?;
    }
    w.byte(b'}')?;
    Ok(writer.len())
}
