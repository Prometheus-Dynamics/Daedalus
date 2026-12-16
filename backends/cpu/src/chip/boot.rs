//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` boot, reset-reason, and firmware
//! identity telemetry ([`BootMetrics`], wire tag `0x0C`, `32` bytes LE) for bare-metal MCUs.
//!
//! Tracks the current [`ResetReason`], cumulative boot/crash/watchdog counters, active A/B slot,
//! packed firmware version, 32-bit firmware image hash, boot status flags (pending-verify,
//! rollback, safe-mode), and monotonic `uptime_ms` with a pure-32-bit zero-`core::fmt` HUD
//! formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_BOOT_METRICS, WIRE_VERSION, WireError, Write};

/// Hardware or software cause of the current MCU boot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ResetReason {
    #[default]
    Unknown = 0,
    PowerOn = 1,
    Software = 2,
    Watchdog = 3,
    Brownout = 4,
    Panic = 5,
    ExternalPin = 6,
    DeepSleepWake = 7,
    OtaUpdate = 8,
}

impl ResetReason {
    /// Decodes a wire byte into a [`ResetReason`], mapping unrecognized codes to [`Self::Unknown`].
    #[inline]
    pub const fn from_u8(code: u8) -> Self {
        match code {
            1 => Self::PowerOn,
            2 => Self::Software,
            3 => Self::Watchdog,
            4 => Self::Brownout,
            5 => Self::Panic,
            6 => Self::ExternalPin,
            7 => Self::DeepSleepWake,
            8 => Self::OtaUpdate,
            _ => Self::Unknown,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Short uppercase tag suitable for HUDs, tables, and metric labels.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::PowerOn => "POR",
            Self::Software => "SW",
            Self::Watchdog => "WDT",
            Self::Brownout => "BROWNOUT",
            Self::Panic => "PANIC",
            Self::ExternalPin => "EXT",
            Self::DeepSleepWake => "WAKE",
            Self::OtaUpdate => "OTA",
        }
    }

    /// Returns `true` for abnormal / fault-induced resets (`Watchdog`, `Brownout`, `Panic`).
    #[inline]
    pub const fn is_abnormal(self) -> bool {
        matches!(self, Self::Watchdog | Self::Brownout | Self::Panic)
    }
}

/// Fixed-width zero-float boot, firmware identity, and reset telemetry snapshot (`32` bytes
/// little-endian, tag `0x0C`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct BootMetrics {
    /// Cause of the current boot.
    pub reset_reason: ResetReason,
    /// Active firmware slot index (`0` = slot A / primary, `1` = slot B / secondary,
    /// [`Self::SLOT_UNKNOWN`] = unspecified).
    pub active_slot: u8,
    /// Boot/OTA status bitmask ([`Self::FLAG_PENDING_VERIFY`], [`Self::FLAG_ROLLBACK`],
    /// [`Self::FLAG_SAFE_MODE`]).
    pub flags: u16,
    /// Cumulative persisted boot count.
    pub boot_count: u32,
    /// Cumulative panic / hard-fault crash count.
    pub crash_count: u16,
    /// Cumulative watchdog reset count.
    pub wdt_count: u16,
    /// Packed firmware semantic version: `(major << 16) | (minor << 8) | patch`.
    pub firmware_version: u32,
    /// 32-bit firmware image / manifest checksum or hash (`0` when unset).
    pub firmware_hash: u32,
    /// Monotonic device uptime since boot in milliseconds.
    pub uptime_ms: u64,
}

impl BootMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `28`-byte body).
    pub const WIRE_LEN: usize = 32;
    /// Sentinel value for [`Self::active_slot`] when slot identity is unavailable.
    pub const SLOT_UNKNOWN: u8 = 0xFF;
    /// Status flag bit: active slot is awaiting post-update verification.
    pub const FLAG_PENDING_VERIFY: u16 = 0x0001;
    /// Status flag bit: device rolled back from a failed update slot.
    pub const FLAG_ROLLBACK: u16 = 0x0002;
    /// Status flag bit: device is operating in recovery / safe mode.
    pub const FLAG_SAFE_MODE: u16 = 0x0004;

    /// Zeroed boot telemetry snapshot (`Unknown` reset, `SLOT_UNKNOWN`).
    pub const EMPTY: Self = Self {
        reset_reason: ResetReason::Unknown,
        active_slot: Self::SLOT_UNKNOWN,
        flags: 0,
        boot_count: 0,
        crash_count: 0,
        wdt_count: 0,
        firmware_version: 0,
        firmware_hash: 0,
        uptime_ms: 0,
    };

    /// Packs `(major, minor, patch)` into [`Self::firmware_version`].
    #[inline]
    pub const fn pack_version(major: u16, minor: u8, patch: u8) -> u32 {
        ((major as u32) << 16) | ((minor as u32) << 8) | (patch as u32)
    }

    #[inline]
    pub const fn version_major(&self) -> u16 {
        (self.firmware_version >> 16) as u16
    }

    #[inline]
    pub const fn version_minor(&self) -> u8 {
        ((self.firmware_version >> 8) & 0xFF) as u8
    }

    #[inline]
    pub const fn version_patch(&self) -> u8 {
        (self.firmware_version & 0xFF) as u8
    }

    #[inline]
    pub const fn is_pending_verify(&self) -> bool {
        (self.flags & Self::FLAG_PENDING_VERIFY) != 0
    }

    #[inline]
    pub const fn is_rollback(&self) -> bool {
        (self.flags & Self::FLAG_ROLLBACK) != 0
    }

    #[inline]
    pub const fn is_safe_mode(&self) -> bool {
        (self.flags & Self::FLAG_SAFE_MODE) != 0
    }

    /// Converts [`Self::uptime_ms`] to whole seconds (`u32`, saturating at `u32::MAX` ~ 136 years)
    /// using pure 32-bit integer arithmetic (zero 64-bit division helpers on 32-bit MCUs).
    #[inline]
    pub const fn uptime_s(&self) -> u32 {
        let hi = (self.uptime_ms >> 32) as u32;
        let lo = self.uptime_ms as u32;
        if hi == 0 {
            return lo / 1_000;
        }
        // 2^32 = 4_294_967 * 1000 + 296; hi >= 1000 already exceeds u32::MAX seconds.
        if hi >= 1_000 {
            return u32::MAX;
        }
        let q_hi = hi.saturating_mul(4_294_967);
        let q_lo = lo / 1_000;
        let rem = hi * 296 + (lo % 1_000);
        q_hi.saturating_add(q_lo).saturating_add(rem / 1_000)
    }

    /// Encodes a deterministic 32-byte little-endian `BootMetrics` frame (`tag = 0x0C`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[
            TAG_BOOT_METRICS,
            WIRE_VERSION,
            self.reset_reason.as_u8(),
            self.active_slot,
        ]);
        out.u16_le(self.flags);
        out.u16_le(self.crash_count);
        out.u16_le(self.wdt_count);
        out.u16_le(0);
        out.u32_le(self.boot_count);
        out.u32_le(self.firmware_version);
        out.u32_le(self.firmware_hash);
        out.u64_le(self.uptime_ms);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `BootMetrics` frame (`tag = 0x0C`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let reason_code = reader.u8()?;
        let active_slot = reader.u8()?;
        let flags = reader.u16_le()?;
        let crash_count = reader.u16_le()?;
        let wdt_count = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        let boot_count = reader.u32_le()?;
        let firmware_version = reader.u32_le()?;
        let firmware_hash = reader.u32_le()?;
        let uptime_ms = reader.u64_le()?;
        if tag != TAG_BOOT_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            reset_reason: ResetReason::from_u8(reason_code),
            active_slot,
            flags,
            boot_count,
            crash_count,
            wdt_count,
            firmware_version,
            firmware_hash,
            uptime_ms,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float, zero-64-bit-div boot status summary into
    /// `out`, e.g. `"BOOT#4 POR S0 v1.2.3 #A1B2C3D4 UP:125s CR:1 WDT:2"`.
    ///
    /// Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("BOOT#");
        ok &= out.push_u32(self.boot_count);
        ok &= out.push_byte(b' ');
        ok &= out.push_str(self.reset_reason.as_str());
        if self.active_slot != Self::SLOT_UNKNOWN {
            ok &= out.push_str(" S");
            ok &= out.push_u32(u32::from(self.active_slot));
        }
        if self.firmware_version != 0 {
            ok &= out.push_str(" v");
            ok &= out.push_u32(u32::from(self.version_major()));
            ok &= out.push_byte(b'.');
            ok &= out.push_u32(u32::from(self.version_minor()));
            ok &= out.push_byte(b'.');
            ok &= out.push_u32(u32::from(self.version_patch()));
        }
        if self.firmware_hash != 0 {
            ok &= out.push_str(" #");
            ok &= out.push_hex_u16((self.firmware_hash >> 16) as u16);
            ok &= out.push_hex_u16(self.firmware_hash as u16);
        }
        ok &= out.push_str(" UP:");
        ok &= out.push_u32(self.uptime_s());
        ok &= out.push_byte(b's');
        if self.crash_count > 0 {
            ok &= out.push_str(" CR:");
            ok &= out.push_u32(u32::from(self.crash_count));
        }
        if self.wdt_count > 0 {
            ok &= out.push_str(" WDT:");
            ok &= out.push_u32(u32::from(self.wdt_count));
        }
        if self.is_rollback() {
            ok &= out.push_str(" RB");
        }
        if self.is_pending_verify() {
            ok &= out.push_str(" PV");
        }
        if self.is_safe_mode() {
            ok &= out.push_str(" SAFE");
        }
        ok
    }
}
