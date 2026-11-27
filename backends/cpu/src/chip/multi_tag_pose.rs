//! Zero-alloc `#![no_std]` multi-tag 6-DOF field-frame pose telemetry (`MultiTagPoseMetrics`,
//! wire tag `0x18`, `32` B LE).

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_MULTI_TAG_POSE, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` multi-tag 6-DOF field-frame pose snapshot (`32` B LE, tag `0x18`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct MultiTagPoseMetrics {
    /// Multi-tag nonlinear pose estimation duration in microseconds.
    pub solve_us: u32,
    /// RMS corner reprojection error in millipixels (`350` = `0.350 px`).
    pub reproj_err_mpix: u32,
    /// Field-frame X translation in millimeters.
    pub field_x_mm: i32,
    /// Field-frame Y translation in millimeters.
    pub field_y_mm: i32,
    /// Field-frame Z translation in millimeters.
    pub field_z_mm: i32,
    /// Roll orientation in centidegrees (`100` = `1.00 deg`).
    pub roll_cdeg: i16,
    /// Pitch orientation in centidegrees (`100` = `1.00 deg`).
    pub pitch_cdeg: i16,
    /// Yaw / heading orientation in centidegrees (`100` = `1.00 deg`).
    pub yaw_cdeg: i16,
    /// Number of fiducial tags fused into the pose solution.
    pub tags_used: u8,
    /// Number of Gauss-Newton / LM refinement iterations performed.
    pub iterations: u8,
    /// Bitmask of `FLAG_*` solver status flags.
    pub flags: u16,
}

impl Default for MultiTagPoseMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl MultiTagPoseMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `28` B payload).
    pub const WIRE_LEN: usize = 32;

    /// Nonlinear multi-tag solver converged cleanly.
    pub const FLAG_CONVERGED: u16 = 1 << 0;
    /// Two or more tags contributed to the field-frame pose.
    pub const FLAG_MULTI_TAG: u16 = 1 << 1;
    /// Fell back to single-tag pose solution.
    pub const FLAG_FALLBACK_SINGLE: u16 = 1 << 2;
    /// RMS reprojection error exceeded the quality threshold.
    pub const FLAG_HIGH_REPROJ: u16 = 1 << 3;
    /// One or more outlier tag observations were rejected.
    pub const FLAG_OUTLIER_REJECTED: u16 = 1 << 4;
    /// Pose is held/stale without a fresh multi-tag update.
    pub const FLAG_STALE: u16 = 1 << 5;

    /// Empty multi-tag pose snapshot.
    pub const EMPTY: Self = Self {
        solve_us: 0,
        reproj_err_mpix: 0,
        field_x_mm: 0,
        field_y_mm: 0,
        field_z_mm: 0,
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 0,
        tags_used: 0,
        iterations: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_converged(&self) -> bool {
        (self.flags & Self::FLAG_CONVERGED) != 0
    }

    #[inline]
    pub const fn is_multi_tag(&self) -> bool {
        (self.flags & Self::FLAG_MULTI_TAG) != 0
    }

    #[inline]
    pub const fn is_fallback_single(&self) -> bool {
        (self.flags & Self::FLAG_FALLBACK_SINGLE) != 0
    }

    #[inline]
    pub const fn is_high_reproj(&self) -> bool {
        (self.flags & Self::FLAG_HIGH_REPROJ) != 0
    }

    #[inline]
    pub const fn is_outlier_rejected(&self) -> bool {
        (self.flags & Self::FLAG_OUTLIER_REJECTED) != 0
    }

    #[inline]
    pub const fn is_stale(&self) -> bool {
        (self.flags & Self::FLAG_STALE) != 0
    }

    /// Rounded RMS reprojection error in hundredths of a pixel (`350` mpix -> `35` = `0.35 px`).
    #[inline]
    pub const fn reproj_err_x100(&self) -> u32 {
        self.reproj_err_mpix.saturating_add(5) / 10
    }

    /// Rounded yaw in signed tenths of a degree (`4520` cdeg -> `452` = `45.2 deg`).
    #[inline]
    pub const fn yaw_tenths(&self) -> i32 {
        let mag = (self.yaw_cdeg as i32).unsigned_abs();
        let tenths = mag.saturating_add(5) / 10;
        if self.yaw_cdeg < 0 {
            -(tenths as i32)
        } else {
            tenths as i32
        }
    }

    /// Encodes this snapshot into `out` as a deterministic `32`-byte little-endian frame (`0x18`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[
            TAG_MULTI_TAG_POSE,
            WIRE_VERSION,
            self.tags_used,
            self.iterations,
        ]);
        writer.u32_le(self.solve_us);
        writer.u32_le(self.reproj_err_mpix);
        writer.i32_le(self.field_x_mm);
        writer.i32_le(self.field_y_mm);
        writer.i32_le(self.field_z_mm);
        writer.i16_le(self.roll_cdeg);
        writer.i16_le(self.pitch_cdeg);
        writer.i16_le(self.yaw_cdeg);
        writer.u16_le(self.flags);
        writer.finish()
    }

    /// Decodes a `32`-byte little-endian `0x18` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let tags_used = reader.u8()?;
        let iterations = reader.u8()?;
        let solve_us = reader.u32_le()?;
        let reproj_err_mpix = reader.u32_le()?;
        let field_x_mm = reader.i32_le()?;
        let field_y_mm = reader.i32_le()?;
        let field_z_mm = reader.i32_le()?;
        let roll_cdeg = reader.i16_le()?;
        let pitch_cdeg = reader.i16_le()?;
        let yaw_cdeg = reader.i16_le()?;
        let flags = reader.u16_le()?;
        if tag != TAG_MULTI_TAG_POSE || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            solve_us,
            reproj_err_mpix,
            field_x_mm,
            field_y_mm,
            field_z_mm,
            roll_cdeg,
            pitch_cdeg,
            yaw_cdeg,
            tags_used,
            iterations,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float multi-tag field-pose summary into `out`, e.g.
    /// `"4T@5it (1250,-420,680)mm Y:45.2deg E:0.35px 1.2ms"`.
    ///
    /// Emits `"MPOSE:-"` when unpopulated. Returns `true` if the full summary fit without
    /// truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.tags_used == 0
            && self.solve_us == 0
            && self.field_x_mm == 0
            && self.field_y_mm == 0
            && self.field_z_mm == 0
            && self.flags == 0
        {
            return out.push_str("MPOSE:-");
        }
        let mut ok = true;
        ok &= out.push_u32(u32::from(self.tags_used));
        ok &= out.push_byte(b'T');
        if self.iterations > 0 {
            ok &= out.push_byte(b'@');
            ok &= out.push_u32(u32::from(self.iterations));
            ok &= out.push_str("it");
        }
        ok &= out.push_str(" (");
        ok &= out.push_i32(self.field_x_mm);
        ok &= out.push_byte(b',');
        ok &= out.push_i32(self.field_y_mm);
        ok &= out.push_byte(b',');
        ok &= out.push_i32(self.field_z_mm);
        ok &= out.push_str(")mm Y:");
        ok &= out.push_signed_tenths(self.yaw_tenths());
        ok &= out.push_str("deg E:");
        ok &= push_hundredths(out, self.reproj_err_x100());
        ok &= out.push_str("px");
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

#[inline]
fn push_hundredths<const N: usize>(out: &mut StrBuf<N>, val_x100: u32) -> bool {
    let whole = val_x100 / 100;
    let frac = val_x100 % 100;
    let mut ok = out.push_u32(whole);
    ok &= out.push_byte(b'.');
    ok &= out.push_byte(b'0' + (frac / 10) as u8);
    ok &= out.push_byte(b'0' + (frac % 10) as u8);
    ok
}
