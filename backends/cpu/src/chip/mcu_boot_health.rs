//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` power-fail-safe A/B OTA rollback &
//! boot-loop confirmation watchdog ([`McuBootHealthBlob`], [`McuBootHealthAbStore`],
//! [`McuBootHealthGuard`]).
//!
//! Persists OTA slot health inside a fixed `64`-byte little-endian binary record
//! (`magic = b"DMBH"`, `version = 1`) protected by a trailing Castagnoli CRC-32C. Uses
//! alternating A/B NVS/flash slots so a power cut during erase or program cannot brick the
//! device, and automatically rolls back to the peer slot if a `PendingVerify` image crashes
//! across `max_boot_attempts` boots before sustaining `stable_frames_required` fault-free frames.

use super::boot::ResetReason;
use super::mcu_config_blob::ConfigSlot;
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::{Reader, SliceWriter, Write};

/// 4-byte magic prefix for [`McuBootHealthBlob`] records (`"DMBH"`).
pub const MCU_BOOT_HEALTH_MAGIC: [u8; 4] = *b"DMBH";
/// Current wire format version for [`McuBootHealthBlob`].
pub const MCU_BOOT_HEALTH_VERSION: u16 = 1;
/// Payload bytes covered by Castagnoli CRC-32C (`0..60`).
pub const MCU_BOOT_HEALTH_PAYLOAD_LEN: usize = 60;
/// Fixed total binary record size in bytes (`60` payload + `4` CRC-32C = `64` B LE).
pub const MCU_BOOT_HEALTH_LEN: usize = 64;
/// Default maximum failed boot attempts before automatic rollback to the peer slot.
pub const DEFAULT_MAX_BOOT_ATTEMPTS: u8 = 3;
/// Default consecutive fault-free frames required to confirm a `PendingVerify` OTA slot.
pub const DEFAULT_STABLE_FRAMES_REQUIRED: u32 = 150;

const RESERVED_TAIL_LEN: usize = 24;

/// Failure returned when encoding, validating, or decoding a `64`-byte [`McuBootHealthBlob`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum BootHealthBlobError {
    /// Caller output buffer had fewer than [`MCU_BOOT_HEALTH_LEN`] (`64`) bytes.
    BufferTooSmall,
    /// Input slice length was not equal to [`MCU_BOOT_HEALTH_LEN`] (`64`) bytes.
    InvalidLength,
    /// Slot contained all `0xFF` bytes (freshly erased NOR/NVS flash).
    ErasedSlot,
    /// Trailing Castagnoli CRC-32C did not match payload bytes (torn write or bit corruption).
    BadCrc,
    /// Magic prefix did not equal [`MCU_BOOT_HEALTH_MAGIC`] (`b"DMBH"`).
    BadMagic,
    /// Record version was not [`MCU_BOOT_HEALTH_VERSION`] (`1`).
    UnsupportedVersion,
    /// One or more decoded fields failed enum or range validation.
    InvalidField,
}

/// Lifecycle state of the currently active A/B firmware slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BootSlotState {
    #[default]
    Confirmed = 0,
    PendingVerify = 1,
    RolledBack = 2,
}

impl BootSlotState {
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Confirmed),
            1 => Some(Self::PendingVerify),
            2 => Some(Self::RolledBack),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::PendingVerify => "pending_verify",
            Self::RolledBack => "rolled_back",
        }
    }
}

/// Hardware or OTA cause of the most recent boot recorded in [`McuBootHealthBlob`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BootResetReason {
    #[default]
    PowerOn = 0,
    Software = 1,
    Watchdog = 2,
    Panic = 3,
    Brownout = 4,
    OtaSwitch = 5,
}

impl BootResetReason {
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::PowerOn),
            1 => Some(Self::Software),
            2 => Some(Self::Watchdog),
            3 => Some(Self::Panic),
            4 => Some(Self::Brownout),
            5 => Some(Self::OtaSwitch),
            _ => None,
        }
    }

    /// Maps telemetry [`ResetReason`] into [`BootResetReason`].
    #[inline]
    pub const fn from_reset_reason(reason: ResetReason) -> Self {
        match reason {
            ResetReason::PowerOn
            | ResetReason::ExternalPin
            | ResetReason::DeepSleepWake
            | ResetReason::Unknown => Self::PowerOn,
            ResetReason::Software => Self::Software,
            ResetReason::Watchdog => Self::Watchdog,
            ResetReason::Panic => Self::Panic,
            ResetReason::Brownout => Self::Brownout,
            ResetReason::OtaUpdate => Self::OtaSwitch,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn is_abnormal(self) -> bool {
        matches!(self, Self::Watchdog | Self::Panic | Self::Brownout)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PowerOn => "power_on",
            Self::Software => "software",
            Self::Watchdog => "watchdog",
            Self::Panic => "panic",
            Self::Brownout => "brownout",
            Self::OtaSwitch => "ota_switch",
        }
    }
}

/// Action returned by [`McuBootHealthGuard::on_boot`] and
/// [`McuBootHealthGuard::record_healthy_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum BootDecision {
    /// Active slot is already confirmed (or safely rolled back to peer); boot normally.
    BootConfirmed,
    /// Active slot is `PendingVerify` and within `max_boot_attempts`; run and verify frames.
    BootAndVerify,
    /// `PendingVerify` slot sustained `stable_frames_required` fault-free frames and is now
    /// marked `Confirmed`; persist the updated blob.
    ConfirmSlotGood,
    /// `PendingVerify` slot exhausted `max_boot_attempts`; active slot was flipped back to the
    /// peer slot (`RolledBack`). Persist the updated blob and reboot into the returned slot.
    RollbackToSlot(ConfigSlot),
}

/// Fixed `64`-byte LE versioned OTA boot-health record (`magic = b"DMBH"`, `version = 1`,
/// trailing Castagnoli CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuBootHealthBlob {
    /// Monotonic wrap-safe sequence number incremented on every A/B persistence write.
    pub seq: u32,
    /// Currently selected firmware partition slot (`ConfigSlot::A` or `ConfigSlot::B`).
    pub active_slot: ConfigSlot,
    /// Verification lifecycle state of `active_slot`.
    pub state: BootSlotState,
    /// Number of boot attempts consumed by the current `PendingVerify` image.
    pub boot_attempts: u8,
    /// Maximum boot attempts allowed before automatic rollback (`>= 1`).
    pub max_boot_attempts: u8,
    /// Reset reason observed on the most recent boot.
    pub last_reset_reason: BootResetReason,
    /// Cumulative lifetime automatic rollback counter.
    pub rollback_count: u32,
    /// Castagnoli CRC-32C digest of the last confirmed firmware image.
    pub confirmed_image_crc32c: u32,
    /// Castagnoli CRC-32C digest of the staged/pending firmware image.
    pub pending_image_crc32c: u32,
    /// Consecutive fault-free frames required to promote `PendingVerify` -> `Confirmed` (`>= 1`).
    pub stable_frames_required: u32,
}

impl McuBootHealthBlob {
    /// Factory default confirmed Slot A boot-health record.
    pub const DEFAULT: Self = Self {
        seq: 0,
        active_slot: ConfigSlot::A,
        state: BootSlotState::Confirmed,
        boot_attempts: 0,
        max_boot_attempts: DEFAULT_MAX_BOOT_ATTEMPTS,
        last_reset_reason: BootResetReason::PowerOn,
        rollback_count: 0,
        confirmed_image_crc32c: 0,
        pending_image_crc32c: 0,
        stable_frames_required: DEFAULT_STABLE_FRAMES_REQUIRED,
    };

    /// Validates range invariants (`max_boot_attempts >= 1`, `stable_frames_required >= 1`).
    #[inline]
    pub const fn validate(&self) -> Result<(), BootHealthBlobError> {
        if self.max_boot_attempts == 0 || self.stable_frames_required == 0 {
            return Err(BootHealthBlobError::InvalidField);
        }
        Ok(())
    }

    /// Validates and encodes this record into `out` as a `64`-byte LE `DMBH` v1 blob with
    /// trailing Castagnoli CRC-32C.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, BootHealthBlobError> {
        self.validate()?;
        if out.len() < MCU_BOOT_HEALTH_LEN {
            return Err(BootHealthBlobError::BufferTooSmall);
        }
        let (payload, rest) = out.split_at_mut(MCU_BOOT_HEALTH_PAYLOAD_LEN);
        let mut w = SliceWriter::new(payload);
        w.put(&MCU_BOOT_HEALTH_MAGIC);
        w.u16_le(MCU_BOOT_HEALTH_VERSION);
        w.u16_le(0); // reserved header flags
        w.u32_le(self.seq);
        w.put(&[
            self.active_slot as u8,
            self.state.as_u8(),
            self.boot_attempts,
            self.max_boot_attempts,
            self.last_reset_reason.as_u8(),
            0,
            0,
            0,
        ]);
        w.u32_le(self.rollback_count);
        w.u32_le(self.confirmed_image_crc32c);
        w.u32_le(self.pending_image_crc32c);
        w.u32_le(self.stable_frames_required);
        w.put(&[0u8; RESERVED_TAIL_LEN]);

        let written = w
            .finish()
            .map_err(|_| BootHealthBlobError::BufferTooSmall)?;
        if written != MCU_BOOT_HEALTH_PAYLOAD_LEN {
            return Err(BootHealthBlobError::BufferTooSmall);
        }
        let crc = crc32c(payload).to_le_bytes();
        rest[0] = crc[0];
        rest[1] = crc[1];
        rest[2] = crc[2];
        rest[3] = crc[3];
        Ok(MCU_BOOT_HEALTH_LEN)
    }

    /// Decodes, CRC-32C verifies, and validates a `64`-byte LE `DMBH` v1 blob.
    pub fn decode(frame: &[u8]) -> Result<Self, BootHealthBlobError> {
        if frame.len() != MCU_BOOT_HEALTH_LEN {
            return Err(BootHealthBlobError::InvalidLength);
        }
        if is_all_erased(frame) {
            return Err(BootHealthBlobError::ErasedSlot);
        }
        let expected_crc = crc32c(&frame[..MCU_BOOT_HEALTH_PAYLOAD_LEN]);
        let actual_crc = u32::from_le_bytes([
            frame[MCU_BOOT_HEALTH_PAYLOAD_LEN],
            frame[MCU_BOOT_HEALTH_PAYLOAD_LEN + 1],
            frame[MCU_BOOT_HEALTH_PAYLOAD_LEN + 2],
            frame[MCU_BOOT_HEALTH_PAYLOAD_LEN + 3],
        ]);
        if expected_crc != actual_crc {
            return Err(BootHealthBlobError::BadCrc);
        }

        let mut r = Reader::new(&frame[..MCU_BOOT_HEALTH_PAYLOAD_LEN]);
        let magic = r
            .bytes::<4>()
            .map_err(|_| BootHealthBlobError::InvalidLength)?;
        if magic != MCU_BOOT_HEALTH_MAGIC {
            return Err(BootHealthBlobError::BadMagic);
        }
        let version = r.u16_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        if version != MCU_BOOT_HEALTH_VERSION {
            return Err(BootHealthBlobError::UnsupportedVersion);
        }
        let _reserved_hdr = r.u16_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let seq = r.u32_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let active_slot = match r.u8().map_err(|_| BootHealthBlobError::InvalidLength)? {
            0 => ConfigSlot::A,
            1 => ConfigSlot::B,
            _ => return Err(BootHealthBlobError::InvalidField),
        };
        let state = BootSlotState::from_u8(r.u8().map_err(|_| BootHealthBlobError::InvalidLength)?)
            .ok_or(BootHealthBlobError::InvalidField)?;
        let boot_attempts = r.u8().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let max_boot_attempts = r.u8().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let last_reset_reason =
            BootResetReason::from_u8(r.u8().map_err(|_| BootHealthBlobError::InvalidLength)?)
                .ok_or(BootHealthBlobError::InvalidField)?;
        let _pad = r
            .bytes::<3>()
            .map_err(|_| BootHealthBlobError::InvalidLength)?;
        let rollback_count = r.u32_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let confirmed_image_crc32c = r.u32_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let pending_image_crc32c = r.u32_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let stable_frames_required = r.u32_le().map_err(|_| BootHealthBlobError::InvalidLength)?;
        let _tail = r
            .bytes::<RESERVED_TAIL_LEN>()
            .map_err(|_| BootHealthBlobError::InvalidLength)?;
        if !r.rest().is_empty() {
            return Err(BootHealthBlobError::InvalidLength);
        }

        let blob = Self {
            seq,
            active_slot,
            state,
            boot_attempts,
            max_boot_attempts,
            last_reset_reason,
            rollback_count,
            confirmed_image_crc32c,
            pending_image_crc32c,
            stable_frames_required,
        };
        blob.validate()?;
        Ok(blob)
    }
}

impl Default for McuBootHealthBlob {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Result of [`McuBootHealthAbStore::select_newest_valid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct BootHealthAbSelection {
    /// NVS/flash metadata slot holding the newest valid [`McuBootHealthBlob`].
    pub store_slot: ConfigSlot,
    /// Verified boot-health record loaded from `store_slot`.
    pub blob: McuBootHealthBlob,
    /// `true` if the opposite metadata slot was corrupt/torn (anything other than erased `0xFF`).
    pub fallback_used: bool,
    /// Error from decoding the opposite metadata slot, if invalid or erased.
    pub other_slot_error: Option<BootHealthBlobError>,
}

/// Deterministic zero-alloc power-fail-safe A/B selector and atomic write planner for
/// [`McuBootHealthBlob`].
pub struct McuBootHealthAbStore;

impl McuBootHealthAbStore {
    /// Selects the newest valid `64`-byte [`McuBootHealthBlob`] across `slot_a` and `slot_b`.
    pub fn select_newest_valid(slot_a: &[u8], slot_b: &[u8]) -> Option<BootHealthAbSelection> {
        let dec_a = McuBootHealthBlob::decode(slot_a);
        let dec_b = McuBootHealthBlob::decode(slot_b);
        match (dec_a, dec_b) {
            (Ok(a), Ok(b)) => {
                if is_newer_seq(b.seq, a.seq) {
                    Some(BootHealthAbSelection {
                        store_slot: ConfigSlot::B,
                        blob: b,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                } else {
                    Some(BootHealthAbSelection {
                        store_slot: ConfigSlot::A,
                        blob: a,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                }
            }
            (Ok(a), Err(err_b)) => Some(BootHealthAbSelection {
                store_slot: ConfigSlot::A,
                blob: a,
                fallback_used: err_b != BootHealthBlobError::ErasedSlot,
                other_slot_error: Some(err_b),
            }),
            (Err(err_a), Ok(b)) => Some(BootHealthAbSelection {
                store_slot: ConfigSlot::B,
                blob: b,
                fallback_used: err_a != BootHealthBlobError::ErasedSlot,
                other_slot_error: Some(err_a),
            }),
            (Err(_), Err(_)) => None,
        }
    }

    /// Selects the opposite metadata slot and next monotonic `seq` for a wear-leveled write.
    pub fn next_write_slot(slot_a: &[u8], slot_b: &[u8]) -> (ConfigSlot, u32) {
        if let Some(sel) = Self::select_newest_valid(slot_a, slot_b) {
            let mut next_seq = sel.blob.seq.wrapping_add(1);
            if next_seq == 0 {
                next_seq = 1;
            }
            (sel.store_slot.other(), next_seq)
        } else {
            (ConfigSlot::A, 1)
        }
    }

    /// Stamps `seq`, validates, and encodes `next_blob` into `out` (`64` B LE), returning
    /// `(target_store_slot, next_seq, 64)`.
    pub fn prepare_next_write(
        slot_a: &[u8],
        slot_b: &[u8],
        mut next_blob: McuBootHealthBlob,
        out: &mut [u8],
    ) -> Result<(ConfigSlot, u32, usize), BootHealthBlobError> {
        let (target_slot, next_seq) = Self::next_write_slot(slot_a, slot_b);
        next_blob.seq = next_seq;
        let len = next_blob.encode(out)?;
        Ok((target_slot, next_seq, len))
    }
}

/// Zero-alloc `#![no_std]` A/B OTA rollback & boot-loop confirmation watchdog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuBootHealthGuard {
    blob: McuBootHealthBlob,
    healthy_streak: u32,
    fault_resets: u32,
    dirty: bool,
}

impl Default for McuBootHealthGuard {
    fn default() -> Self {
        Self::new(McuBootHealthBlob::DEFAULT)
    }
}

impl McuBootHealthGuard {
    /// Creates a guard initialized from a persisted or default [`McuBootHealthBlob`].
    pub const fn new(blob: McuBootHealthBlob) -> Self {
        Self {
            blob,
            healthy_streak: 0,
            fault_resets: 0,
            dirty: false,
        }
    }

    /// Loads the newest valid [`McuBootHealthBlob`] from A/B flash slots, falling back to
    /// `fallback` if both slots are virgin or corrupt.
    pub fn from_ab_slots(
        slot_a: &[u8],
        slot_b: &[u8],
        fallback: McuBootHealthBlob,
    ) -> (Self, Option<BootHealthAbSelection>) {
        match McuBootHealthAbStore::select_newest_valid(slot_a, slot_b) {
            Some(sel) => (Self::new(sel.blob), Some(sel)),
            None => (Self::new(fallback), None),
        }
    }

    /// Records that a verified OTA image (`new_image_crc32c`) was flashed into `new_slot`,
    /// transitioning into [`BootSlotState::PendingVerify`] with `boot_attempts = 0`.
    pub fn on_ota_staged(&mut self, new_slot: ConfigSlot, new_image_crc32c: u32) {
        self.blob.active_slot = new_slot;
        self.blob.state = BootSlotState::PendingVerify;
        self.blob.boot_attempts = 0;
        self.blob.pending_image_crc32c = new_image_crc32c;
        self.blob.last_reset_reason = BootResetReason::OtaSwitch;
        self.healthy_streak = 0;
        self.dirty = true;
    }

    /// Evaluates boot health immediately after reset (before camera/ISP init) and returns the
    /// required [`BootDecision`].
    ///
    /// - If `PendingVerify` and `boot_attempts >= max_boot_attempts`: atomically flips
    ///   `active_slot` back to the peer slot, increments `rollback_count`, sets
    ///   [`BootSlotState::RolledBack`], resets `boot_attempts = 0`, and returns
    ///   [`BootDecision::RollbackToSlot`].
    /// - If `PendingVerify` and attempts remain: increments `boot_attempts` and returns
    ///   [`BootDecision::BootAndVerify`].
    /// - Otherwise returns [`BootDecision::BootConfirmed`].
    pub fn on_boot(&mut self, reset_reason: BootResetReason) -> BootDecision {
        self.blob.last_reset_reason = reset_reason;
        self.healthy_streak = 0;
        self.dirty = true;

        match self.blob.state {
            BootSlotState::PendingVerify => {
                let limit = self.blob.max_boot_attempts.max(1);
                if self.blob.boot_attempts >= limit {
                    let peer = self.blob.active_slot.other();
                    self.blob.active_slot = peer;
                    self.blob.state = BootSlotState::RolledBack;
                    self.blob.rollback_count = self.blob.rollback_count.saturating_add(1);
                    self.blob.boot_attempts = 0;
                    BootDecision::RollbackToSlot(peer)
                } else {
                    self.blob.boot_attempts = self.blob.boot_attempts.saturating_add(1);
                    BootDecision::BootAndVerify
                }
            }
            BootSlotState::Confirmed | BootSlotState::RolledBack => BootDecision::BootConfirmed,
        }
    }

    /// Records one completed pipeline frame during runtime verification.
    ///
    /// Any critical fault (`has_critical_fault == true`) resets `healthy_streak` to `0` and
    /// increments `fault_resets`. Once `healthy_streak >= stable_frames_required` while
    /// `PendingVerify`, promotes the active slot to [`BootSlotState::Confirmed`], records
    /// `confirmed_image_crc32c = pending_image_crc32c`, resets `boot_attempts = 0`, and returns
    /// `Some(BootDecision::ConfirmSlotGood)`.
    pub fn record_healthy_frame(&mut self, has_critical_fault: bool) -> Option<BootDecision> {
        if has_critical_fault {
            self.healthy_streak = 0;
            self.fault_resets = self.fault_resets.saturating_add(1);
            return None;
        }
        self.healthy_streak = self.healthy_streak.saturating_add(1);
        if self.blob.state == BootSlotState::PendingVerify {
            let required = self.blob.stable_frames_required.max(1);
            if self.healthy_streak >= required {
                self.blob.state = BootSlotState::Confirmed;
                self.blob.confirmed_image_crc32c = self.blob.pending_image_crc32c;
                self.blob.boot_attempts = 0;
                self.dirty = true;
                return Some(BootDecision::ConfirmSlotGood);
            }
        }
        None
    }

    /// Encodes the current boot-health state for the next alternating A/B NVS/flash slot,
    /// updating `self.blob.seq` and clearing `dirty` on success.
    pub fn prepare_persist(
        &mut self,
        slot_a: &[u8],
        slot_b: &[u8],
        out: &mut [u8],
    ) -> Result<(ConfigSlot, u32, usize), BootHealthBlobError> {
        let (target_slot, next_seq, len) =
            McuBootHealthAbStore::prepare_next_write(slot_a, slot_b, self.blob, out)?;
        self.blob.seq = next_seq;
        self.dirty = false;
        Ok((target_slot, next_seq, len))
    }

    #[inline]
    pub const fn blob(&self) -> McuBootHealthBlob {
        self.blob
    }

    #[inline]
    pub const fn active_slot(&self) -> ConfigSlot {
        self.blob.active_slot
    }

    #[inline]
    pub const fn state(&self) -> BootSlotState {
        self.blob.state
    }

    #[inline]
    pub const fn boot_attempts(&self) -> u8 {
        self.blob.boot_attempts
    }

    #[inline]
    pub const fn rollback_count(&self) -> u32 {
        self.blob.rollback_count
    }

    #[inline]
    pub const fn healthy_streak(&self) -> u32 {
        self.healthy_streak
    }

    #[inline]
    pub const fn fault_resets(&self) -> u32 {
        self.fault_resets
    }

    #[inline]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_boot_health_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_boot_health_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuBootHealthGuard`] (strictly omitting
/// any `min` keys).
pub fn write_boot_health_json(
    guard: &McuBootHealthGuard,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let b = guard.blob();

    w.bytes(b"{\"seq\":")?;
    w.u32(b.seq)?;
    w.bytes(b",\"active_slot\":\"")?;
    w.bytes(b.active_slot.as_str().as_bytes())?;
    w.bytes(b"\",\"state\":\"")?;
    w.bytes(b.state.as_str().as_bytes())?;
    w.bytes(b"\",\"boot_attempts\":")?;
    w.u32(u32::from(b.boot_attempts))?;
    w.bytes(b",\"max_boot_attempts\":")?;
    w.u32(u32::from(b.max_boot_attempts))?;
    w.bytes(b",\"last_reset_reason\":\"")?;
    w.bytes(b.last_reset_reason.as_str().as_bytes())?;
    w.bytes(b"\",\"rollback_count\":")?;
    w.u32(b.rollback_count)?;
    w.bytes(b",\"confirmed_image_crc32c\":")?;
    w.u32(b.confirmed_image_crc32c)?;
    w.bytes(b",\"pending_image_crc32c\":")?;
    w.u32(b.pending_image_crc32c)?;
    w.bytes(b",\"stable_frames_required\":")?;
    w.u32(b.stable_frames_required)?;
    w.bytes(b",\"healthy_streak\":")?;
    w.u32(guard.healthy_streak())?;
    w.bytes(b",\"fault_resets\":")?;
    w.u32(guard.fault_resets())?;
    w.bytes(b",\"dirty\":")?;
    w.bool_lit(guard.is_dirty())?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
fn is_all_erased(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != 0xFF {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
const fn is_newer_seq(candidate: u32, current: u32) -> bool {
    let diff = candidate.wrapping_sub(current);
    diff != 0 && diff < 0x8000_0000
}
