//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` 6-DOF marker/target pose telemetry
//! ([`PoseMetrics`], wire tag `0x10`, `32` bytes LE) for bare-metal MCU pose solvers.
//!
//! Carries the primary marker identifier (`tag_id`), visible tag count (`tag_count`), status
//! bitmask (`flags`), camera-frame translation in millimeters (`tx_mm`, `ty_mm`, `tz_mm`),
//! Euler orientation in centidegrees (`roll_cdeg`, `pitch_cdeg`, `yaw_cdeg`), fixed-point
//! reprojection error (`reproj_err_x100` in `0.01 px`), and solver latency (`solve_us`), plus a
//! pure-integer Euclidean range helper and zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_POSE_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float 6-DOF pose telemetry snapshot (`32` bytes little-endian, tag `0x10`,
/// `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PoseMetrics {
    /// Primary marker/tag identifier (`0` when unlocked or multi-tag bundle without primary id).
    pub tag_id: u16,
    /// Number of markers/tags contributing to this pose (`0` when no target is visible).
    pub tag_count: u8,
    /// Status bitmask ([`Self::FLAG_LOCKED`], [`Self::FLAG_MULTI_TAG`], [`Self::FLAG_FILTERED`],
    /// [`Self::FLAG_STALE`], [`Self::FLAG_LOW_CONFIDENCE`]).
    pub flags: u8,
    /// Camera-frame X translation in millimeters (`+right`).
    pub tx_mm: i32,
    /// Camera-frame Y translation in millimeters (`+down`).
    pub ty_mm: i32,
    /// Camera-frame Z translation / depth in millimeters (`+forward`).
    pub tz_mm: i32,
    /// Roll angle in centidegrees (`0.01 deg`, e.g. `-1250` = `-12.50 deg`).
    pub roll_cdeg: i16,
    /// Pitch angle in centidegrees (`0.01 deg`).
    pub pitch_cdeg: i16,
    /// Yaw angle in centidegrees (`0.01 deg`).
    pub yaw_cdeg: i16,
    /// Mean reprojection error in hundredths of a pixel (`0.01 px`, e.g. `24` = `0.24 px`).
    pub reproj_err_x100: u16,
    /// Pose solver execution duration in microseconds.
    pub solve_us: u32,
}

impl PoseMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `28`-byte body).
    pub const WIRE_LEN: usize = 32;
    /// Status flag bit: valid 6-DOF pose lock acquired.
    pub const FLAG_LOCKED: u8 = 0x01;
    /// Status flag bit: multi-tag bundle solve active.
    pub const FLAG_MULTI_TAG: u8 = 0x02;
    /// Status flag bit: temporal/Kalman filter applied to pose output.
    pub const FLAG_FILTERED: u8 = 0x04;
    /// Status flag bit: pose held from a previous frame (not freshly solved).
    pub const FLAG_STALE: u8 = 0x08;
    /// Status flag bit: low-confidence solution (marginal geometry or high reprojection error).
    pub const FLAG_LOW_CONFIDENCE: u8 = 0x10;

    /// Zeroed pose telemetry snapshot.
    pub const EMPTY: Self = Self {
        tag_id: 0,
        tag_count: 0,
        flags: 0,
        tx_mm: 0,
        ty_mm: 0,
        tz_mm: 0,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 0,
        reproj_err_x100: 0,
        solve_us: 0,
    };

    #[inline]
    pub const fn is_locked(&self) -> bool {
        (self.flags & Self::FLAG_LOCKED) != 0
    }

    #[inline]
    pub const fn is_multi_tag(&self) -> bool {
        (self.flags & Self::FLAG_MULTI_TAG) != 0
    }

    #[inline]
    pub const fn is_filtered(&self) -> bool {
        (self.flags & Self::FLAG_FILTERED) != 0
    }

    #[inline]
    pub const fn is_stale(&self) -> bool {
        (self.flags & Self::FLAG_STALE) != 0
    }

    #[inline]
    pub const fn is_low_confidence(&self) -> bool {
        (self.flags & Self::FLAG_LOW_CONFIDENCE) != 0
    }

    /// Short uppercase status label for HUD/table displays.
    #[inline]
    pub const fn status_str(&self) -> &'static str {
        if self.is_stale() {
            "STALE"
        } else if self.is_multi_tag() {
            "MULTI"
        } else if self.is_locked() {
            "LOCK"
        } else {
            "NONE"
        }
    }

    /// Pure-integer Euclidean distance `sqrt(tx^2 + ty^2 + tz^2)` in millimeters (zero float,
    /// zero division, saturating on extreme `i32` coordinates).
    #[inline]
    pub const fn range_mm(&self) -> u32 {
        let x = self.tx_mm.unsigned_abs() as u64;
        let y = self.ty_mm.unsigned_abs() as u64;
        let z = self.tz_mm.unsigned_abs() as u64;
        let sum = x
            .saturating_mul(x)
            .saturating_add(y.saturating_mul(y))
            .saturating_add(z.saturating_mul(z));
        let root = isqrt_u64(sum);
        if root > u32::MAX as u64 {
            u32::MAX
        } else {
            root as u32
        }
    }

    /// Encodes a deterministic 32-byte little-endian `PoseMetrics` frame (`tag = 0x10`) into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_POSE_METRICS, WIRE_VERSION, self.tag_count, self.flags]);
        out.u16_le(self.tag_id);
        out.u16_le(self.reproj_err_x100);
        out.i32_le(self.tx_mm);
        out.i32_le(self.ty_mm);
        out.i32_le(self.tz_mm);
        out.i16_le(self.roll_cdeg);
        out.i16_le(self.pitch_cdeg);
        out.i16_le(self.yaw_cdeg);
        out.u16_le(0);
        out.u32_le(self.solve_us);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `PoseMetrics` frame (`tag = 0x10`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let tag_count = reader.u8()?;
        let flags = reader.u8()?;
        let tag_id = reader.u16_le()?;
        let reproj_err_x100 = reader.u16_le()?;
        let tx_mm = reader.i32_le()?;
        let ty_mm = reader.i32_le()?;
        let tz_mm = reader.i32_le()?;
        let roll_cdeg = reader.i16_le()?;
        let pitch_cdeg = reader.i16_le()?;
        let yaw_cdeg = reader.i16_le()?;
        let reserved = reader.u16_le()?;
        let solve_us = reader.u32_le()?;
        if tag != TAG_POSE_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            tag_id,
            tag_count,
            flags,
            tx_mm,
            ty_mm,
            tz_mm,
            roll_cdeg,
            pitch_cdeg,
            yaw_cdeg,
            reproj_err_x100,
            solve_us,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float 6-DOF pose summary into `out`, e.g.
    /// `"#7(2T) T:(-120,45,1420)mm R:(-3.5,12.0,179.5)d E:0.24px 0.9ms"`.
    ///
    /// Emits `"POSE:-"` when unlocked and `tag_count == 0`. Returns `true` if the full summary
    /// fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.tag_count == 0 && !self.is_locked() {
            return out.push_str("POSE:-");
        }
        let mut ok = out.push_byte(b'#');
        ok &= out.push_u32(u32::from(self.tag_id));
        if self.tag_count > 1 {
            ok &= out.push_byte(b'(');
            ok &= out.push_u32(u32::from(self.tag_count));
            ok &= out.push_str("T)");
        }
        ok &= out.push_str(" T:(");
        ok &= out.push_i32(self.tx_mm);
        ok &= out.push_byte(b',');
        ok &= out.push_i32(self.ty_mm);
        ok &= out.push_byte(b',');
        ok &= out.push_i32(self.tz_mm);
        ok &= out.push_str(")mm R:(");
        ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.roll_cdeg));
        ok &= out.push_byte(b',');
        ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.pitch_cdeg));
        ok &= out.push_byte(b',');
        ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.yaw_cdeg));
        ok &= out.push_str(")d");
        if self.reproj_err_x100 > 0 {
            let v = u32::from(self.reproj_err_x100);
            let whole = v / 100;
            let frac = v % 100;
            ok &= out.push_str(" E:");
            ok &= out.push_u32(whole);
            ok &= out.push_byte(b'.');
            ok &= out.push_byte(b'0' + (frac / 10) as u8);
            ok &= out.push_byte(b'0' + (frac % 10) as u8);
            ok &= out.push_str("px");
        }
        if self.solve_us > 0 {
            ok &= out.push_byte(b' ');
            if self.solve_us >= 1_000 {
                ok &= out.push_ms_tenths(self.solve_us);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(self.solve_us);
                ok &= out.push_str("us");
            }
        }
        if self.is_stale() {
            ok &= out.push_str(" STALE");
        }
        ok
    }
}

/// Bit-by-bit integer square root (`floor(sqrt(n))`) using only shifts, adds, and subtracts
/// (zero floating-point, zero 64-bit division).
#[inline]
const fn isqrt_u64(mut n: u64) -> u64 {
    let mut res = 0u64;
    let mut bit = 1u64 << 62;
    while bit > n {
        bit >>= 2;
    }
    while bit != 0 {
        if n >= res + bit {
            n -= res + bit;
            res = (res >> 1) + bit;
        } else {
            res >>= 1;
        }
        bit >>= 2;
    }
    res
}

#[inline]
const fn cdeg_to_tenths_signed(cdeg: i16) -> i32 {
    let v = cdeg as i32;
    if v < 0 {
        -(((v.unsigned_abs() + 5) / 10) as i32)
    } else {
        ((v as u32 + 5) / 10) as i32
    }
}
