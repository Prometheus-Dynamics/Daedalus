//! Zero-alloc, zero-`unsafe`, `#![no_std]` power-fail-safe A/B NVS configuration persistence
//! ([`McuConfigBlob`], [`McuConfigAbStore`]).
//!
//! Stores active pipeline selection, [`McuPipelineConfig`], integer pinhole camera calibration
//! (`width`, `height`, `fx_x10`, `fy_x10`, `cx_x10`, `cy_x10`), camera defaults (`ae_enable`,
//! `exposure_us`, `gain_q8`, `target_fps`), and [`McuFrameBudgetConfig`] inside a deterministic,
//! 4-byte-aligned `128`-byte little-endian versioned record (`magic = b"DMCF"`, `version = 1`)
//! protected by a trailing Castagnoli CRC-32C.
//!
//! [`McuConfigAbStore`] implements double-slot A/B wear-leveled atomic persistence: every write
//! targets the inactive slot with `generation + 1`, so a power loss during erase (`0xFF`) or
//! mid-program (torn write / bad CRC) leaves the prior valid slot intact for automatic recovery.

use super::mcu_frame_budget::McuFrameBudgetConfig;
use super::mcu_pipeline::McuPipelineConfig;
use super::mcu_pipeline_bank::{McuPipelineBank, PIPELINE_SLOT_NONE};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::{Reader, SliceWriter, Write};

/// 4-byte magic prefix for [`McuConfigBlob`] records (`"DMCF"`).
pub const MCU_CONFIG_BLOB_MAGIC: [u8; 4] = *b"DMCF";
/// Current wire format version for [`McuConfigBlob`].
pub const MCU_CONFIG_BLOB_VERSION: u16 = 1;
/// Payload bytes covered by Castagnoli CRC-32C (`0..124`).
pub const MCU_CONFIG_BLOB_PAYLOAD_LEN: usize = 124;
/// Fixed total binary record size in bytes (`124` payload + `4` CRC-32C = `128` B LE).
pub const MCU_CONFIG_BLOB_LEN: usize = 128;

const RESERVED_TAIL_LEN: usize = 60;
const MIN_TARGET_FPS: u16 = 1;
const MAX_TARGET_FPS: u16 = 240;

/// Failure returned when encoding, validating, or decoding a `128`-byte [`McuConfigBlob`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ConfigBlobError {
    /// Caller output buffer had fewer than [`MCU_CONFIG_BLOB_LEN`] (`128`) bytes.
    BufferTooSmall,
    /// Input slice length was not equal to [`MCU_CONFIG_BLOB_LEN`] (`128`) bytes.
    InvalidLength,
    /// Slot contained all `0xFF` bytes (freshly erased NOR/NVS flash).
    ErasedSlot,
    /// Trailing Castagnoli CRC-32C did not match payload bytes (torn write or bit corruption).
    BadCrc,
    /// Magic prefix did not equal [`MCU_CONFIG_BLOB_MAGIC`] (`b"DMCF"`).
    BadMagic,
    /// Record version was not [`MCU_CONFIG_BLOB_VERSION`] (`1`).
    UnsupportedVersion,
    /// One or more decoded fields failed hardware-safe range validation.
    InvalidField,
}

/// Fixed-point pinhole camera calibration persisted inside [`McuConfigBlob`] (tenths of pixels,
/// zero floating-point).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuPinholeCalib {
    pub width: u16,
    pub height: u16,
    /// Horizontal focal length in tenths of pixels (`6200` = `620.0 px`).
    pub fx_x10: u32,
    /// Vertical focal length in tenths of pixels (`6200` = `620.0 px`).
    pub fy_x10: u32,
    /// Principal point X in tenths of pixels (`3200` = `320.0 px`).
    pub cx_x10: u32,
    /// Principal point Y in tenths of pixels (`2400` = `240.0 px`).
    pub cy_x10: u32,
}

impl McuPinholeCalib {
    /// Baseline VGA (`640x480`) pinhole calibration (`fx=fy=620.0`, `cx=320.0`, `cy=240.0`).
    pub const DEFAULT_640X480: Self = Self {
        width: 640,
        height: 480,
        fx_x10: 6_200,
        fy_x10: 6_200,
        cx_x10: 3_200,
        cy_x10: 2_400,
    };

    /// Validates non-zero dimensions and focal lengths.
    #[inline]
    pub const fn validate(&self) -> Result<(), ConfigBlobError> {
        if self.width == 0 || self.height == 0 || self.fx_x10 == 0 || self.fy_x10 == 0 {
            return Err(ConfigBlobError::InvalidField);
        }
        Ok(())
    }
}

impl Default for McuPinholeCalib {
    fn default() -> Self {
        Self::DEFAULT_640X480
    }
}

/// Camera sensor exposure, gain, and frame-rate defaults persisted inside [`McuConfigBlob`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuCameraDefaults {
    pub ae_enable: bool,
    pub exposure_us: u32,
    /// Q8.8 fixed-point sensor gain (`256` = `1.0x`).
    pub gain_q8: u16,
    pub target_fps: u16,
}

impl McuCameraDefaults {
    /// Safe baseline defaults (`ae_enable=true`, `exposure_us=8_000`, `gain_q8=256` = `1.0x`,
    /// `target_fps=30`).
    pub const DEFAULT: Self = Self {
        ae_enable: true,
        exposure_us: 8_000,
        gain_q8: 256,
        target_fps: 30,
    };

    /// Validates sensor defaults against safe bounds.
    #[inline]
    pub const fn validate(&self) -> Result<(), ConfigBlobError> {
        if self.target_fps < MIN_TARGET_FPS || self.target_fps > MAX_TARGET_FPS {
            return Err(ConfigBlobError::InvalidField);
        }
        if self.gain_q8 == 0 {
            return Err(ConfigBlobError::InvalidField);
        }
        Ok(())
    }
}

impl Default for McuCameraDefaults {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Versioned `128`-byte LE persistent MCU configuration record (`magic = b"DMCF"`, `version = 1`,
/// trailing Castagnoli CRC-32C).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuConfigBlob {
    pub flags: u16,
    pub generation: u32,
    pub active_slot: u8,
    pub pipeline: McuPipelineConfig,
    pub calibration: McuPinholeCalib,
    pub camera: McuCameraDefaults,
    pub budget: McuFrameBudgetConfig,
}

impl McuConfigBlob {
    /// Factory-default configuration record (`generation = 0`, `active_slot = 0`).
    pub const DEFAULT: Self = Self {
        flags: 0,
        generation: 0,
        active_slot: 0,
        pipeline: McuPipelineConfig::DEFAULT,
        calibration: McuPinholeCalib::DEFAULT_640X480,
        camera: McuCameraDefaults::DEFAULT,
        budget: McuFrameBudgetConfig::PRESET_30FPS,
    };

    /// Validates all nested pipeline, calibration, camera, and frame-budget fields.
    pub const fn validate(&self) -> Result<(), ConfigBlobError> {
        if self.pipeline.validate().is_err() {
            return Err(ConfigBlobError::InvalidField);
        }
        if self.calibration.validate().is_err() {
            return Err(ConfigBlobError::InvalidField);
        }
        if self.camera.validate().is_err() {
            return Err(ConfigBlobError::InvalidField);
        }
        if self.budget.frame_deadline_us == 0 {
            return Err(ConfigBlobError::InvalidField);
        }
        Ok(())
    }

    /// Encodes this record as a deterministic `128`-byte little-endian blob with trailing
    /// Castagnoli CRC-32C.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, ConfigBlobError> {
        self.validate()?;
        if out.len() < MCU_CONFIG_BLOB_LEN {
            return Err(ConfigBlobError::BufferTooSmall);
        }
        let (payload, rest) = out.split_at_mut(MCU_CONFIG_BLOB_PAYLOAD_LEN);
        let mut w = SliceWriter::new(payload);
        w.put(&MCU_CONFIG_BLOB_MAGIC);
        w.u16_le(MCU_CONFIG_BLOB_VERSION);
        w.u16_le(self.flags);
        w.u32_le(self.generation);
        w.put(&[
            self.active_slot,
            u8::from(self.pipeline.enabled),
            self.pipeline.dictionary,
            self.pipeline.ar_cubes_max,
        ]);
        w.u16_le(self.pipeline.tag_size_mm);
        w.u16_le(self.pipeline.min_perimeter_permille);
        w.put(&[
            self.pipeline.preview_quality,
            u8::from(self.camera.ae_enable),
        ]);
        w.u16_le(self.camera.target_fps);
        w.u32_le(self.camera.exposure_us);
        w.u16_le(self.camera.gain_q8);
        w.u16_le(0); // reserved0
        w.u16_le(self.calibration.width);
        w.u16_le(self.calibration.height);
        w.u32_le(self.calibration.fx_x10);
        w.u32_le(self.calibration.fy_x10);
        w.u32_le(self.calibration.cx_x10);
        w.u32_le(self.calibration.cy_x10);
        w.u32_le(self.budget.frame_deadline_us);
        w.u32_le(self.budget.commit_reserve_us);
        w.u32_le(self.budget.safety_margin_us);
        w.put(&[0u8; RESERVED_TAIL_LEN]);

        let written = w.finish().map_err(|_| ConfigBlobError::BufferTooSmall)?;
        if written != MCU_CONFIG_BLOB_PAYLOAD_LEN {
            return Err(ConfigBlobError::BufferTooSmall);
        }
        let crc = crc32c(payload).to_le_bytes();
        rest[0] = crc[0];
        rest[1] = crc[1];
        rest[2] = crc[2];
        rest[3] = crc[3];
        Ok(MCU_CONFIG_BLOB_LEN)
    }

    /// Decodes, CRC-32C verifies, and range-validates a `128`-byte LE [`McuConfigBlob`].
    pub fn decode(frame: &[u8]) -> Result<Self, ConfigBlobError> {
        if frame.len() != MCU_CONFIG_BLOB_LEN {
            return Err(ConfigBlobError::InvalidLength);
        }
        if is_all_erased(frame) {
            return Err(ConfigBlobError::ErasedSlot);
        }
        let expected_crc = crc32c(&frame[..MCU_CONFIG_BLOB_PAYLOAD_LEN]);
        let actual_crc = u32::from_le_bytes([
            frame[MCU_CONFIG_BLOB_PAYLOAD_LEN],
            frame[MCU_CONFIG_BLOB_PAYLOAD_LEN + 1],
            frame[MCU_CONFIG_BLOB_PAYLOAD_LEN + 2],
            frame[MCU_CONFIG_BLOB_PAYLOAD_LEN + 3],
        ]);
        if expected_crc != actual_crc {
            return Err(ConfigBlobError::BadCrc);
        }

        let mut r = Reader::new(&frame[..MCU_CONFIG_BLOB_PAYLOAD_LEN]);
        let magic = r.bytes::<4>().map_err(|_| ConfigBlobError::InvalidLength)?;
        if magic != MCU_CONFIG_BLOB_MAGIC {
            return Err(ConfigBlobError::BadMagic);
        }
        let version = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        if version != MCU_CONFIG_BLOB_VERSION {
            return Err(ConfigBlobError::UnsupportedVersion);
        }
        let flags = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let generation = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let active_slot = r.u8().map_err(|_| ConfigBlobError::InvalidLength)?;
        let enabled = r.bool().map_err(|_| ConfigBlobError::InvalidField)?;
        let dictionary = r.u8().map_err(|_| ConfigBlobError::InvalidLength)?;
        let ar_cubes_max = r.u8().map_err(|_| ConfigBlobError::InvalidLength)?;
        let tag_size_mm = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let min_perimeter_permille = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let preview_quality = r.u8().map_err(|_| ConfigBlobError::InvalidLength)?;
        let ae_enable = r.bool().map_err(|_| ConfigBlobError::InvalidField)?;
        let target_fps = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let exposure_us = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let gain_q8 = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let _reserved0 = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let width = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let height = r.u16_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let fx_x10 = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let fy_x10 = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let cx_x10 = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let cy_x10 = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let frame_deadline_us = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let commit_reserve_us = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let safety_margin_us = r.u32_le().map_err(|_| ConfigBlobError::InvalidLength)?;
        let _tail = r
            .bytes::<RESERVED_TAIL_LEN>()
            .map_err(|_| ConfigBlobError::InvalidLength)?;
        if !r.rest().is_empty() {
            return Err(ConfigBlobError::InvalidLength);
        }

        let blob = Self {
            flags,
            generation,
            active_slot,
            pipeline: McuPipelineConfig {
                enabled,
                dictionary,
                tag_size_mm,
                min_perimeter_permille,
                ar_cubes_max,
                preview_quality,
            },
            calibration: McuPinholeCalib {
                width,
                height,
                fx_x10,
                fy_x10,
                cx_x10,
                cy_x10,
            },
            camera: McuCameraDefaults {
                ae_enable,
                exposure_us,
                gain_q8,
                target_fps,
            },
            budget: McuFrameBudgetConfig {
                frame_deadline_us,
                commit_reserve_us,
                safety_margin_us,
            },
        };
        blob.validate()?;
        Ok(blob)
    }

    /// Applies this restored configuration to a live [`McuPipelineBank`] (active slot + hot
    /// reconfig table) and [`super::McuFrameBudgetGuard`] at boot without heap allocation.
    pub fn apply_to_runtime<const N: usize, const STAGES: usize>(
        &self,
        bank: &McuPipelineBank<N, STAGES>,
        budget_guard: &mut super::mcu_frame_budget::McuFrameBudgetGuard,
    ) {
        budget_guard.set_config(self.budget);
        if self.active_slot == PIPELINE_SLOT_NONE {
            bank.stop_all();
            return;
        }
        let idx = usize::from(self.active_slot);
        if let Some(slot) = bank.slot(idx) {
            let _ = slot.config.publish(self.pipeline);
            let _ = bank.start_by_id(slot.id);
        }
    }

    /// Serializes this configuration record to zero-`core::fmt` JSON into `out`.
    pub fn write_json_no_std(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let mut w = ByteWriter::new(out);
        w.bytes(b"{\"version\":")?;
        w.u32(u32::from(MCU_CONFIG_BLOB_VERSION))?;
        w.bytes(b",\"generation\":")?;
        w.u32(self.generation)?;
        w.bytes(b",\"flags\":")?;
        w.u32(u32::from(self.flags))?;
        w.bytes(b",\"active_slot\":")?;
        if self.active_slot == PIPELINE_SLOT_NONE {
            w.bytes(b"null")?;
        } else {
            w.u32(u32::from(self.active_slot))?;
        }
        w.bytes(b",\"calibration\":{\"width\":")?;
        w.u32(u32::from(self.calibration.width))?;
        w.bytes(b",\"height\":")?;
        w.u32(u32::from(self.calibration.height))?;
        w.bytes(b",\"fx_x10\":")?;
        w.u32(self.calibration.fx_x10)?;
        w.bytes(b",\"fy_x10\":")?;
        w.u32(self.calibration.fy_x10)?;
        w.bytes(b",\"cx_x10\":")?;
        w.u32(self.calibration.cx_x10)?;
        w.bytes(b",\"cy_x10\":")?;
        w.u32(self.calibration.cy_x10)?;
        w.bytes(b"},\"camera\":{\"ae_enable\":")?;
        w.bool_lit(self.camera.ae_enable)?;
        w.bytes(b",\"exposure_us\":")?;
        w.u32(self.camera.exposure_us)?;
        w.bytes(b",\"gain_q8\":")?;
        w.u32(u32::from(self.camera.gain_q8))?;
        w.bytes(b",\"target_fps\":")?;
        w.u32(u32::from(self.camera.target_fps))?;
        w.bytes(b"},\"budget\":{\"frame_deadline_us\":")?;
        w.u32(self.budget.frame_deadline_us)?;
        w.bytes(b",\"commit_reserve_us\":")?;
        w.u32(self.budget.commit_reserve_us)?;
        w.bytes(b",\"safety_margin_us\":")?;
        w.u32(self.budget.safety_margin_us)?;
        w.bytes(b"}}")?;
        Ok(w.len())
    }
}

impl Default for McuConfigBlob {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Identifies one of the two power-fail-safe A/B persistence slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ConfigSlot {
    A = 0,
    B = 1,
}

impl ConfigSlot {
    /// Returns the opposite slot for alternating wear-leveled atomic writes.
    #[inline]
    pub const fn other(self) -> Self {
        match self {
            Self::A => Self::B,
            Self::B => Self::A,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::A => "A",
            Self::B => "B",
        }
    }
}

/// Result of [`McuConfigAbStore::select_newest_valid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ConfigAbSelection {
    /// Slot holding the newest valid configuration record.
    pub active_slot: ConfigSlot,
    /// Verified configuration record loaded from `active_slot`.
    pub blob: McuConfigBlob,
    /// `true` if the opposite slot held a corrupt/torn record (anything other than virgin erased
    /// `0xFF`) and recovery transparently fell back to `active_slot`.
    pub fallback_used: bool,
    /// Error from decoding the opposite slot, if it was invalid or erased.
    pub other_slot_error: Option<ConfigBlobError>,
}

/// Deterministic zero-alloc A/B double-slot selector and atomic write planner for
/// [`McuConfigBlob`].
pub struct McuConfigAbStore;

impl McuConfigAbStore {
    /// Selects the newest valid [`McuConfigBlob`] across `slot_a` and `slot_b`.
    ///
    /// - If both slots are valid, returns the one with the higher wrap-safe `generation` (tie
    ///   breaks to [`ConfigSlot::A`]).
    /// - If one slot is erased (`0xFF`) or torn/corrupt (bad CRC, magic, version, or bounds),
    ///   transparently returns the surviving valid slot (setting `fallback_used = true` when the
    ///   other slot was corrupt/torn).
    /// - If neither slot is valid, returns `None` (caller falls back to [`McuConfigBlob::DEFAULT`]).
    pub fn select_newest_valid(slot_a: &[u8], slot_b: &[u8]) -> Option<ConfigAbSelection> {
        let dec_a = McuConfigBlob::decode(slot_a);
        let dec_b = McuConfigBlob::decode(slot_b);
        match (dec_a, dec_b) {
            (Ok(a), Ok(b)) => {
                let b_newer = is_newer_generation(b.generation, a.generation);
                if b_newer {
                    Some(ConfigAbSelection {
                        active_slot: ConfigSlot::B,
                        blob: b,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                } else {
                    Some(ConfigAbSelection {
                        active_slot: ConfigSlot::A,
                        blob: a,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                }
            }
            (Ok(a), Err(err_b)) => Some(ConfigAbSelection {
                active_slot: ConfigSlot::A,
                blob: a,
                fallback_used: err_b != ConfigBlobError::ErasedSlot,
                other_slot_error: Some(err_b),
            }),
            (Err(err_a), Ok(b)) => Some(ConfigAbSelection {
                active_slot: ConfigSlot::B,
                blob: b,
                fallback_used: err_a != ConfigBlobError::ErasedSlot,
                other_slot_error: Some(err_a),
            }),
            (Err(_), Err(_)) => None,
        }
    }

    /// Selects the target slot and next monotonic generation for a wear-leveled atomic write.
    ///
    /// Always targets the opposite of the currently newest valid slot so a power cut mid-erase or
    /// mid-program cannot destroy the last committed configuration. Returns `(ConfigSlot::A, 1)`
    /// when both slots are virgin or invalid.
    pub fn next_write_slot(slot_a: &[u8], slot_b: &[u8]) -> (ConfigSlot, u32) {
        if let Some(sel) = Self::select_newest_valid(slot_a, slot_b) {
            let mut next_gen = sel.blob.generation.wrapping_add(1);
            if next_gen == 0 {
                next_gen = 1;
            }
            (sel.active_slot.other(), next_gen)
        } else {
            (ConfigSlot::A, 1)
        }
    }

    /// Prepares the next wear-leveled A/B write by stamping `generation`, validating, and
    /// encoding `next_blob` into `out` (`128` B LE). Returns `(target_slot, generation, 128)`.
    pub fn prepare_next_write(
        slot_a: &[u8],
        slot_b: &[u8],
        mut next_blob: McuConfigBlob,
        out: &mut [u8],
    ) -> Result<(ConfigSlot, u32, usize), ConfigBlobError> {
        let (target_slot, next_gen) = Self::next_write_slot(slot_a, slot_b);
        next_blob.generation = next_gen;
        let len = next_blob.encode(out)?;
        Ok((target_slot, next_gen, len))
    }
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

/// RFC 1982-style wrap-safe 32-bit serial comparison: `true` if `candidate` is strictly newer
/// than `current`.
#[inline]
const fn is_newer_generation(candidate: u32, current: u32) -> bool {
    let diff = candidate.wrapping_sub(current);
    diff != 0 && diff < 0x8000_0000
}
