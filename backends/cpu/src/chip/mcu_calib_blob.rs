//! Zero-alloc, zero-`unsafe`, `#![no_std]` power-fail-safe A/B camera intrinsics & extrinsics
//! persistence ([`McuCalibrationBlob`], [`McuCalibrationAbStore`]).
//!
//! Stores bit-exact IEEE-754 `f32` pinhole intrinsics (`fx, fy, cx, cy`), Brown-Conrady
//! distortion (`k1, k2, p1, p2, k3`), reprojection error (`reproj_err_milli_px`), optional
//! camera-to-robot extrinsics (`tx_mm, ty_mm, tz_mm` + Q15 unit quaternion `qx, qy, qz, qw`), and
//! provenance ([`CalibrationSource`]) in a fixed `128`-byte little-endian versioned record
//! (`magic = b"DMCA"`, `version = 1`) protected by a trailing Castagnoli CRC-32C.
//!
//! All IEEE-754 validation and JSON decimal formatting operate purely on 32-bit raw bit patterns
//! (`f32::to_bits`), emitting zero soft-float helpers, zero 64-bit divisions, and zero `core::fmt`
//! on bare-metal RISC-V and Cortex-M targets.

use super::mcu_config_blob::ConfigSlot;
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::{Reader, SliceWriter, WireError, Write};

/// 4-byte magic prefix for [`McuCalibrationBlob`] records (`"DMCA"`).
pub const MCU_CALIB_BLOB_MAGIC: [u8; 4] = *b"DMCA";
/// Current wire schema version for [`McuCalibrationBlob`].
pub const MCU_CALIB_BLOB_VERSION: u16 = 1;
/// Payload length covered by trailing Castagnoli CRC-32C (`0..124`).
pub const MCU_CALIB_BLOB_PAYLOAD_LEN: usize = 124;
/// Fixed binary record size in bytes (`124` payload + `4` CRC-32C = `128` B LE).
pub const MCU_CALIB_BLOB_LEN: usize = 128;

const RESERVED_TAIL_LEN: usize = 44;
/// IEEE-754 `f32` bit pattern for `1_000_000.0` (upper sanity bound for `fx`/`fy`).
const F32_BITS_1E6: u32 = 0x4974_2400;
/// IEEE-754 `f32` bit pattern for `100.0` (upper magnitude bound for distortion coefficients).
const F32_BITS_100: u32 = 0x42C8_0000;
/// Minimum accepted Q15 unit quaternion squared norm (`≈ 0.98^2 * 32768^2`).
pub const QUAT_Q15_NORM_SQ_MIN: u32 = 1_031_158_416;
/// Maximum accepted Q15 unit quaternion squared norm (`≈ 1.02^2 * 32768^2`).
pub const QUAT_Q15_NORM_SQ_MAX: u32 = 1_117_120_993;

/// Provenance of a persisted camera calibration record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CalibrationSource {
    #[default]
    Factory = 0,
    ManualPut = 1,
    AutoSquare = 2,
    FleetSync = 3,
}

impl CalibrationSource {
    /// Decodes a wire byte into [`CalibrationSource`].
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Factory),
            1 => Some(Self::ManualPut),
            2 => Some(Self::AutoSquare),
            3 => Some(Self::FleetSync),
            _ => None,
        }
    }

    /// Lowercase snake_case identifier emitted in `/v1/cameras/{id}/calibration` JSON.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Factory => "factory",
            Self::ManualPut => "manual_put",
            Self::AutoSquare => "auto_square",
            Self::FleetSync => "fleet_sync",
        }
    }
}

/// Failure returned when validating, encoding, or decoding a `128`-byte [`McuCalibrationBlob`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum CalibrationBlobError {
    BufferTooSmall,
    InvalidLength,
    ErasedSlot,
    BadCrc,
    BadMagic,
    UnsupportedVersion,
    InvalidSource,
    InvalidDimensions,
    NonFiniteFloat,
    InvalidFocalLength,
    PrincipalPointOutOfBounds,
    InvalidDistortion,
    NonUnitQuaternion,
}

impl From<WireError> for CalibrationBlobError {
    #[inline]
    fn from(_: WireError) -> Self {
        Self::InvalidLength
    }
}

/// Camera-to-robot rigid transform (`tx_mm, ty_mm, tz_mm` + Q15 unit quaternion `qx, qy, qz, qw`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuCameraExtrinsics {
    pub tx_mm: i32,
    pub ty_mm: i32,
    pub tz_mm: i32,
    pub qx: i16,
    pub qy: i16,
    pub qz: i16,
    pub qw: i16,
}

impl McuCameraExtrinsics {
    /// Identity extrinsics (zero translation, Q15 identity quaternion `(0, 0, 0, 32767)`).
    pub const IDENTITY: Self = Self {
        tx_mm: 0,
        ty_mm: 0,
        tz_mm: 0,
        qx: 0,
        qy: 0,
        qz: 0,
        qw: i16::MAX,
    };

    /// Pure 32-bit integer squared norm of `(qx, qy, qz, qw)` (saturating, zero float/u64).
    #[inline]
    pub const fn quat_norm_sq(&self) -> u32 {
        let x = self.qx as i32;
        let y = self.qy as i32;
        let z = self.qz as i32;
        let w = self.qw as i32;
        ((x * x) as u32)
            .saturating_add((y * y) as u32)
            .saturating_add((z * z) as u32)
            .saturating_add((w * w) as u32)
    }

    /// Validates that `(qx, qy, qz, qw)` is a Q15 unit quaternion within `±2%` magnitude tolerance.
    #[inline]
    pub const fn validate(&self) -> Result<(), CalibrationBlobError> {
        let n2 = self.quat_norm_sq();
        if n2 < QUAT_Q15_NORM_SQ_MIN || n2 > QUAT_Q15_NORM_SQ_MAX {
            return Err(CalibrationBlobError::NonUnitQuaternion);
        }
        Ok(())
    }
}

impl Default for McuCameraExtrinsics {
    fn default() -> Self {
        Self::IDENTITY
    }
}

/// Versioned `128`-byte LE persistent camera intrinsics & extrinsics record (`magic = b"DMCA"`,
/// `version = 1`, trailing Castagnoli CRC-32C).
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuCalibrationBlob {
    pub seq: u32,
    pub camera_id: u16,
    pub source: CalibrationSource,
    pub flags: u8,
    pub width: u16,
    pub height: u16,
    pub fx: f32,
    pub fy: f32,
    pub cx: f32,
    pub cy: f32,
    pub k1: f32,
    pub k2: f32,
    pub p1: f32,
    pub p2: f32,
    pub k3: f32,
    pub reproj_err_milli_px: u32,
    pub extrinsics: McuCameraExtrinsics,
}

/// Bit-exact equality using raw IEEE-754 bits (avoids pulling `__eqsf2` soft-float on RV32IMC).
impl PartialEq for McuCalibrationBlob {
    fn eq(&self, other: &Self) -> bool {
        self.seq == other.seq
            && self.camera_id == other.camera_id
            && self.source == other.source
            && self.flags == other.flags
            && self.width == other.width
            && self.height == other.height
            && self.fx.to_bits() == other.fx.to_bits()
            && self.fy.to_bits() == other.fy.to_bits()
            && self.cx.to_bits() == other.cx.to_bits()
            && self.cy.to_bits() == other.cy.to_bits()
            && self.k1.to_bits() == other.k1.to_bits()
            && self.k2.to_bits() == other.k2.to_bits()
            && self.p1.to_bits() == other.p1.to_bits()
            && self.p2.to_bits() == other.p2.to_bits()
            && self.k3.to_bits() == other.k3.to_bits()
            && self.reproj_err_milli_px == other.reproj_err_milli_px
            && self.extrinsics == other.extrinsics
    }
}

impl Eq for McuCalibrationBlob {}

impl McuCalibrationBlob {
    /// Flag bit: camera-to-robot extrinsics are populated and valid.
    pub const FLAG_HAS_EXTRINSICS: u8 = 1 << 0;
    /// Flag bit: non-zero Brown-Conrady distortion model is active.
    pub const FLAG_HAS_DISTORTION: u8 = 1 << 1;

    /// Factory VGA (`640x480`) pinhole calibration (`fx=fy=620.0`, `cx=320.0`, `cy=240.0`).
    pub const DEFAULT_VGA: Self = Self {
        seq: 0,
        camera_id: 0,
        source: CalibrationSource::Factory,
        flags: 0,
        width: 640,
        height: 480,
        fx: 620.0,
        fy: 620.0,
        cx: 320.0,
        cy: 240.0,
        k1: 0.0,
        k2: 0.0,
        p1: 0.0,
        p2: 0.0,
        k3: 0.0,
        reproj_err_milli_px: 0,
        extrinsics: McuCameraExtrinsics::IDENTITY,
    };

    /// Attaches camera-to-robot extrinsics and sets [`Self::FLAG_HAS_EXTRINSICS`].
    #[inline]
    pub const fn with_extrinsics(mut self, extrinsics: McuCameraExtrinsics) -> Self {
        self.extrinsics = extrinsics;
        self.flags |= Self::FLAG_HAS_EXTRINSICS;
        self
    }

    /// Attaches Brown-Conrady distortion coefficients and sets [`Self::FLAG_HAS_DISTORTION`].
    #[inline]
    pub const fn with_distortion(mut self, k1: f32, k2: f32, p1: f32, p2: f32, k3: f32) -> Self {
        self.k1 = k1;
        self.k2 = k2;
        self.p1 = p1;
        self.p2 = p2;
        self.k3 = k3;
        self.flags |= Self::FLAG_HAS_DISTORTION;
        self
    }

    #[inline]
    pub const fn has_extrinsics(&self) -> bool {
        (self.flags & Self::FLAG_HAS_EXTRINSICS) != 0
    }

    #[inline]
    pub const fn has_distortion(&self) -> bool {
        (self.flags & Self::FLAG_HAS_DISTORTION) != 0
    }

    /// Fail-closed bit-level validation (zero soft-float).
    #[inline]
    pub const fn validate(&self) -> Result<(), CalibrationBlobError> {
        validate_calibration(self)
    }

    /// Encodes this record as a deterministic `128`-byte LE blob with trailing Castagnoli CRC-32C.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, CalibrationBlobError> {
        validate_calibration(self)?;
        if out.len() < MCU_CALIB_BLOB_LEN {
            return Err(CalibrationBlobError::BufferTooSmall);
        }
        let (payload, rest) = out.split_at_mut(MCU_CALIB_BLOB_PAYLOAD_LEN);
        let mut w = SliceWriter::new(payload);
        w.put(&MCU_CALIB_BLOB_MAGIC);
        w.u16_le(MCU_CALIB_BLOB_VERSION);
        w.put(&[self.source as u8, self.flags]);
        w.u32_le(self.seq);
        w.u16_le(self.width);
        w.u16_le(self.height);
        w.u32_le(self.fx.to_bits());
        w.u32_le(self.fy.to_bits());
        w.u32_le(self.cx.to_bits());
        w.u32_le(self.cy.to_bits());
        w.u32_le(self.k1.to_bits());
        w.u32_le(self.k2.to_bits());
        w.u32_le(self.p1.to_bits());
        w.u32_le(self.p2.to_bits());
        w.u32_le(self.k3.to_bits());
        w.u32_le(self.reproj_err_milli_px);
        w.u32_le(self.extrinsics.tx_mm as u32);
        w.u32_le(self.extrinsics.ty_mm as u32);
        w.u32_le(self.extrinsics.tz_mm as u32);
        w.u16_le(self.extrinsics.qx as u16);
        w.u16_le(self.extrinsics.qy as u16);
        w.u16_le(self.extrinsics.qz as u16);
        w.u16_le(self.extrinsics.qw as u16);
        w.u16_le(self.camera_id);
        w.u16_le(0); // reserved0
        w.put(&[0u8; RESERVED_TAIL_LEN]);

        let written = w
            .finish()
            .map_err(|_| CalibrationBlobError::BufferTooSmall)?;
        if written != MCU_CALIB_BLOB_PAYLOAD_LEN {
            return Err(CalibrationBlobError::BufferTooSmall);
        }
        let crc = crc32c(payload).to_le_bytes();
        rest[0] = crc[0];
        rest[1] = crc[1];
        rest[2] = crc[2];
        rest[3] = crc[3];
        Ok(MCU_CALIB_BLOB_LEN)
    }

    /// Decodes, CRC-32C verifies, and fail-closed validates a `128`-byte LE [`McuCalibrationBlob`].
    pub fn decode(frame: &[u8]) -> Result<Self, CalibrationBlobError> {
        if frame.len() != MCU_CALIB_BLOB_LEN {
            return Err(CalibrationBlobError::InvalidLength);
        }
        if is_all_erased(frame) {
            return Err(CalibrationBlobError::ErasedSlot);
        }
        let expected_crc = crc32c(&frame[..MCU_CALIB_BLOB_PAYLOAD_LEN]);
        let actual_crc = u32::from_le_bytes([
            frame[MCU_CALIB_BLOB_PAYLOAD_LEN],
            frame[MCU_CALIB_BLOB_PAYLOAD_LEN + 1],
            frame[MCU_CALIB_BLOB_PAYLOAD_LEN + 2],
            frame[MCU_CALIB_BLOB_PAYLOAD_LEN + 3],
        ]);
        if expected_crc != actual_crc {
            return Err(CalibrationBlobError::BadCrc);
        }

        let mut r = Reader::new(&frame[..MCU_CALIB_BLOB_PAYLOAD_LEN]);
        if r.bytes::<4>()? != MCU_CALIB_BLOB_MAGIC {
            return Err(CalibrationBlobError::BadMagic);
        }
        if r.u16_le()? != MCU_CALIB_BLOB_VERSION {
            return Err(CalibrationBlobError::UnsupportedVersion);
        }
        let source =
            CalibrationSource::from_u8(r.u8()?).ok_or(CalibrationBlobError::InvalidSource)?;
        let flags = r.u8()?;
        let seq = r.u32_le()?;
        let width = r.u16_le()?;
        let height = r.u16_le()?;
        let fx = f32::from_bits(r.u32_le()?);
        let fy = f32::from_bits(r.u32_le()?);
        let cx = f32::from_bits(r.u32_le()?);
        let cy = f32::from_bits(r.u32_le()?);
        let k1 = f32::from_bits(r.u32_le()?);
        let k2 = f32::from_bits(r.u32_le()?);
        let p1 = f32::from_bits(r.u32_le()?);
        let p2 = f32::from_bits(r.u32_le()?);
        let k3 = f32::from_bits(r.u32_le()?);
        let reproj_err_milli_px = r.u32_le()?;
        let tx_mm = r.u32_le()? as i32;
        let ty_mm = r.u32_le()? as i32;
        let tz_mm = r.u32_le()? as i32;
        let qx = r.u16_le()? as i16;
        let qy = r.u16_le()? as i16;
        let qz = r.u16_le()? as i16;
        let qw = r.u16_le()? as i16;
        let camera_id = r.u16_le()?;
        let _reserved0 = r.u16_le()?;
        let _tail = r.bytes::<RESERVED_TAIL_LEN>()?;
        if !r.rest().is_empty() {
            return Err(CalibrationBlobError::InvalidLength);
        }

        let blob = Self {
            seq,
            camera_id,
            source,
            flags,
            width,
            height,
            fx,
            fy,
            cx,
            cy,
            k1,
            k2,
            p1,
            p2,
            k3,
            reproj_err_milli_px,
            extrinsics: McuCameraExtrinsics {
                tx_mm,
                ty_mm,
                tz_mm,
                qx,
                qy,
                qz,
                qw,
            },
        };
        validate_calibration(&blob)?;
        Ok(blob)
    }

    /// Serializes this calibration record as zero-`core::fmt`, zero-soft-float JSON matching
    /// `/v1/cameras/{id}/calibration` (omitting any `min` keys).
    pub fn write_calibration_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calibration_json(self, out)
    }
}

impl Default for McuCalibrationBlob {
    fn default() -> Self {
        Self::DEFAULT_VGA
    }
}

/// Fail-closed pure-integer validator for [`McuCalibrationBlob`] (inspects raw IEEE-754 bits
/// directly so bare-metal targets never link soft-float helpers).
pub const fn validate_calibration(blob: &McuCalibrationBlob) -> Result<(), CalibrationBlobError> {
    if blob.width == 0 || blob.height == 0 {
        return Err(CalibrationBlobError::InvalidDimensions);
    }
    if let Err(e) = check_positive_focal_bits(blob.fx.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_positive_focal_bits(blob.fy.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_principal_point_bits(blob.cx.to_bits(), blob.width) {
        return Err(e);
    }
    if let Err(e) = check_principal_point_bits(blob.cy.to_bits(), blob.height) {
        return Err(e);
    }
    if let Err(e) = check_distortion_bits(blob.k1.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_distortion_bits(blob.k2.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_distortion_bits(blob.p1.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_distortion_bits(blob.p2.to_bits()) {
        return Err(e);
    }
    if let Err(e) = check_distortion_bits(blob.k3.to_bits()) {
        return Err(e);
    }
    blob.extrinsics.validate()
}

/// Result of [`McuCalibrationAbStore::select_newest_valid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CalibrationAbSelection {
    pub active_slot: ConfigSlot,
    pub blob: McuCalibrationBlob,
    pub fallback_used: bool,
    pub other_slot_error: Option<CalibrationBlobError>,
}

/// Power-fail-safe A/B double-slot selector and wear-leveled atomic write planner for
/// [`McuCalibrationBlob`].
pub struct McuCalibrationAbStore;

impl McuCalibrationAbStore {
    /// Selects the newest valid [`McuCalibrationBlob`] across `slot_a` and `slot_b`.
    ///
    /// Transparently recovers the surviving intact slot if a brownout left the peer slot erased
    /// (`0xFF`) or torn/corrupt (`BadCrc` / invalid fields). Returns `None` if neither slot is
    /// valid.
    pub fn select_newest_valid(slot_a: &[u8], slot_b: &[u8]) -> Option<CalibrationAbSelection> {
        let dec_a = McuCalibrationBlob::decode(slot_a);
        let dec_b = McuCalibrationBlob::decode(slot_b);
        match (dec_a, dec_b) {
            (Ok(a), Ok(b)) => {
                if is_newer_seq(b.seq, a.seq) {
                    Some(CalibrationAbSelection {
                        active_slot: ConfigSlot::B,
                        blob: b,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                } else {
                    Some(CalibrationAbSelection {
                        active_slot: ConfigSlot::A,
                        blob: a,
                        fallback_used: false,
                        other_slot_error: None,
                    })
                }
            }
            (Ok(a), Err(err_b)) => Some(CalibrationAbSelection {
                active_slot: ConfigSlot::A,
                blob: a,
                fallback_used: err_b != CalibrationBlobError::ErasedSlot,
                other_slot_error: Some(err_b),
            }),
            (Err(err_a), Ok(b)) => Some(CalibrationAbSelection {
                active_slot: ConfigSlot::B,
                blob: b,
                fallback_used: err_a != CalibrationBlobError::ErasedSlot,
                other_slot_error: Some(err_a),
            }),
            (Err(_), Err(_)) => None,
        }
    }

    /// Chooses the inactive peer slot and next wrap-safe monotonic `seq` for an atomic A/B write.
    pub fn next_write_slot(slot_a: &[u8], slot_b: &[u8]) -> (ConfigSlot, u32) {
        if let Some(sel) = Self::select_newest_valid(slot_a, slot_b) {
            let mut next_seq = sel.blob.seq.wrapping_add(1);
            if next_seq == 0 {
                next_seq = 1;
            }
            (sel.active_slot.other(), next_seq)
        } else {
            (ConfigSlot::A, 1)
        }
    }

    /// Stamps `seq`, validates fail-closed, and encodes `next_blob` (`128` B LE) for the inactive
    /// A/B target slot.
    pub fn prepare_next_write(
        slot_a: &[u8],
        slot_b: &[u8],
        mut next_blob: McuCalibrationBlob,
        out: &mut [u8],
    ) -> Result<(ConfigSlot, u32, usize), CalibrationBlobError> {
        let (target, next_seq) = Self::next_write_slot(slot_a, slot_b);
        next_blob.seq = next_seq;
        let len = next_blob.encode(out)?;
        Ok((target, next_seq, len))
    }
}

/// Zero-`core::fmt`, zero-soft-float JSON serializer for `/v1/cameras/{id}/calibration`
/// (strictly omitting any `min` keys).
pub fn write_calibration_json(
    blob: &McuCalibrationBlob,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    if validate_calibration(blob).is_err() {
        return Err(WebFrameError);
    }
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"version\":")?;
    w.u32(u32::from(MCU_CALIB_BLOB_VERSION))?;
    w.bytes(b",\"seq\":")?;
    w.u32(blob.seq)?;
    w.bytes(b",\"camera_id\":")?;
    w.u32(u32::from(blob.camera_id))?;
    w.bytes(b",\"source\":\"")?;
    w.bytes(blob.source.as_str().as_bytes())?;
    w.bytes(b"\",\"width\":")?;
    w.u32(u32::from(blob.width))?;
    w.bytes(b",\"height\":")?;
    w.u32(u32::from(blob.height))?;
    w.bytes(b",\"fx\":")?;
    write_f32_bits_decimal(&mut w, blob.fx.to_bits())?;
    w.bytes(b",\"fy\":")?;
    write_f32_bits_decimal(&mut w, blob.fy.to_bits())?;
    w.bytes(b",\"cx\":")?;
    write_f32_bits_decimal(&mut w, blob.cx.to_bits())?;
    w.bytes(b",\"cy\":")?;
    write_f32_bits_decimal(&mut w, blob.cy.to_bits())?;
    w.bytes(b",\"k1\":")?;
    write_f32_bits_decimal(&mut w, blob.k1.to_bits())?;
    w.bytes(b",\"k2\":")?;
    write_f32_bits_decimal(&mut w, blob.k2.to_bits())?;
    w.bytes(b",\"p1\":")?;
    write_f32_bits_decimal(&mut w, blob.p1.to_bits())?;
    w.bytes(b",\"p2\":")?;
    write_f32_bits_decimal(&mut w, blob.p2.to_bits())?;
    w.bytes(b",\"k3\":")?;
    write_f32_bits_decimal(&mut w, blob.k3.to_bits())?;
    w.bytes(b",\"reproj_err_milli_px\":")?;
    w.u32(blob.reproj_err_milli_px)?;
    w.bytes(b",\"has_distortion\":")?;
    w.bool_lit(blob.has_distortion())?;
    w.bytes(b",\"has_extrinsics\":")?;
    w.bool_lit(blob.has_extrinsics())?;
    w.bytes(b",\"extrinsics\":")?;
    if blob.has_extrinsics() {
        let e = blob.extrinsics;
        w.bytes(b"{\"tx_mm\":")?;
        w.i32(e.tx_mm)?;
        w.bytes(b",\"ty_mm\":")?;
        w.i32(e.ty_mm)?;
        w.bytes(b",\"tz_mm\":")?;
        w.i32(e.tz_mm)?;
        w.bytes(b",\"qx\":")?;
        w.i32(i32::from(e.qx))?;
        w.bytes(b",\"qy\":")?;
        w.i32(i32::from(e.qy))?;
        w.bytes(b",\"qz\":")?;
        w.i32(i32::from(e.qz))?;
        w.bytes(b",\"qw\":")?;
        w.i32(i32::from(e.qw))?;
        w.byte(b'}')?;
    } else {
        w.bytes(b"null")?;
    }
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn is_finite_f32_bits(bits: u32) -> bool {
    (bits & 0x7F80_0000) != 0x7F80_0000
}

#[inline]
const fn u16_to_f32_bits(v: u16) -> u32 {
    if v == 0 {
        return 0;
    }
    let n = v as u32;
    let msb = 31 - n.leading_zeros();
    let exp = (127 + msb) << 23;
    let mant = (n << (23 - msb)) & 0x007F_FFFF;
    exp | mant
}

#[inline]
const fn check_positive_focal_bits(bits: u32) -> Result<(), CalibrationBlobError> {
    if !is_finite_f32_bits(bits) {
        return Err(CalibrationBlobError::NonFiniteFloat);
    }
    let neg = (bits & 0x8000_0000) != 0;
    let mag = bits & 0x7FFF_FFFF;
    if neg || mag == 0 || mag > F32_BITS_1E6 {
        return Err(CalibrationBlobError::InvalidFocalLength);
    }
    Ok(())
}

#[inline]
const fn check_principal_point_bits(bits: u32, dim: u16) -> Result<(), CalibrationBlobError> {
    if !is_finite_f32_bits(bits) {
        return Err(CalibrationBlobError::NonFiniteFloat);
    }
    let mag = bits & 0x7FFF_FFFF;
    if mag == 0 {
        return Ok(());
    }
    if (bits & 0x8000_0000) != 0 || mag > u16_to_f32_bits(dim) {
        return Err(CalibrationBlobError::PrincipalPointOutOfBounds);
    }
    Ok(())
}

#[inline]
const fn check_distortion_bits(bits: u32) -> Result<(), CalibrationBlobError> {
    if !is_finite_f32_bits(bits) {
        return Err(CalibrationBlobError::NonFiniteFloat);
    }
    if (bits & 0x7FFF_FFFF) > F32_BITS_100 {
        return Err(CalibrationBlobError::InvalidDistortion);
    }
    Ok(())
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

/// Pure 32-bit integer IEEE-754 `f32` -> decimal formatter (up to 6 fractional digits, rounded to
/// nearest, trailing zeros trimmed to at least 1 digit). Zero soft-float, zero `u64` div, zero
/// `core::fmt`.
fn write_f32_bits_decimal(w: &mut ByteWriter<'_>, bits: u32) -> Result<(), WebFrameError> {
    if !is_finite_f32_bits(bits) {
        return Err(WebFrameError);
    }
    let neg = (bits >> 31) != 0;
    let mag = bits & 0x7FFF_FFFF;
    let exp_raw = (mag >> 23) as i32;
    if mag == 0 || exp_raw == 0 {
        return w.bytes(b"0.0");
    }
    let e = exp_raw - 127;
    let m = 0x0080_0000u32 | (mag & 0x007F_FFFF);

    let (mut int_part, mut frac_q24) = if e >= 23 {
        let shift = (e - 23) as u32;
        if shift >= 9 {
            return Err(WebFrameError);
        }
        (m << shift, 0u32)
    } else if e >= 0 {
        let rshift = (23 - e) as u32;
        let ip = m >> rshift;
        let rem = m & ((1u32 << rshift) - 1);
        (ip, rem << (24 - rshift))
    } else if e >= -24 {
        let rshift = (-1 - e) as u32;
        (0u32, m >> rshift)
    } else {
        (0u32, 0u32)
    };

    let mut digits = [0u8; 6];
    let mut i = 0;
    while i < 6 {
        let prod = frac_q24 * 10;
        digits[i] = (prod >> 24) as u8;
        frac_q24 = prod & 0x00FF_FFFF;
        i += 1;
    }
    // Round to nearest based on the 7th decimal digit.
    if ((frac_q24 * 10) >> 24) >= 5 {
        let mut carry = true;
        let mut k = 6usize;
        while k > 0 && carry {
            k -= 1;
            if digits[k] < 9 {
                digits[k] += 1;
                carry = false;
            } else {
                digits[k] = 0;
            }
        }
        if carry {
            int_part = int_part.saturating_add(1);
        }
    }

    let mut frac_len = 6usize;
    while frac_len > 1 && digits[frac_len - 1] == 0 {
        frac_len -= 1;
    }
    let non_zero = int_part != 0 || digits[0] != 0 || frac_len > 1;
    if neg && non_zero {
        w.byte(b'-')?;
    }
    w.u32(int_part)?;
    w.byte(b'.')?;
    let mut j = 0;
    while j < frac_len {
        w.byte(b'0' + digits[j])?;
        j += 1;
    }
    Ok(())
}
