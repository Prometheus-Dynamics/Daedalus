//! Zero-alloc `#![no_std]` 2D visual-odometry telemetry (`VisualOdometryMetrics`, wire tag
//! `0x16`, `20` B LE) for keypoint/descriptor matching and RANSAC similarity front-ends.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_VO_METRICS, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` 2D similarity visual-odometry telemetry snapshot (`20` B LE, tag
/// `0x16`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct VisualOdometryMetrics {
    /// Total visual-odometry front-end duration (keypoint + descriptor + match + RANSAC) in us.
    pub vo_us: u32,
    /// Raw descriptor matches supplied to RANSAC.
    pub matches: u16,
    /// Geometric inliers surviving RANSAC.
    pub inliers: u16,
    /// Estimated frame-to-frame X translation in Q12.4 fixed-point pixels (`16 = +1.0 px`).
    pub dx_q4: i16,
    /// Estimated frame-to-frame Y translation in Q12.4 fixed-point pixels (`16 = +1.0 px`).
    pub dy_q4: i16,
    /// Estimated frame-to-frame planar yaw rotation in centidegrees (`100 = +1.00 deg`).
    pub yaw_cdeg: i16,
    /// Estimated similarity scale factor in Q4.12 fixed-point (`4096 = 1.000x`, `0` = unset).
    pub scale_q12: u16,
    /// Bitmask of `FLAG_*` status flags.
    pub flags: u8,
}

impl Default for VisualOdometryMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl VisualOdometryMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `16` B payload).
    pub const WIRE_LEN: usize = 20;
    /// Unit similarity scale in Q4.12 fixed-point (`1.000x`).
    pub const SCALE_ONE: u16 = 4_096;

    /// RANSAC converged with a valid 2D similarity transform.
    pub const FLAG_VALID: u8 = 1 << 0;
    /// Current frame promoted to a reference keyframe.
    pub const FLAG_KEYFRAME: u8 = 1 << 1;
    /// Scene lacked sufficient keypoints or matches.
    pub const FLAG_LOW_TEXTURE: u8 = 1 << 2;
    /// Match geometry was collinear or ill-conditioned.
    pub const FLAG_DEGENERATE: u8 = 1 << 3;
    /// Visual-odometry track lost / reset required.
    pub const FLAG_TRACK_LOST: u8 = 1 << 4;

    /// Empty visual-odometry telemetry snapshot.
    pub const EMPTY: Self = Self {
        vo_us: 0,
        matches: 0,
        inliers: 0,
        dx_q4: 0,
        dy_q4: 0,
        yaw_cdeg: 0,
        scale_q12: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_valid(&self) -> bool {
        (self.flags & Self::FLAG_VALID) != 0
    }

    #[inline]
    pub const fn is_keyframe(&self) -> bool {
        (self.flags & Self::FLAG_KEYFRAME) != 0
    }

    #[inline]
    pub const fn is_low_texture(&self) -> bool {
        (self.flags & Self::FLAG_LOW_TEXTURE) != 0
    }

    #[inline]
    pub const fn is_degenerate(&self) -> bool {
        (self.flags & Self::FLAG_DEGENERATE) != 0
    }

    #[inline]
    pub const fn is_track_lost(&self) -> bool {
        (self.flags & Self::FLAG_TRACK_LOST) != 0
    }

    /// Rounded RANSAC inlier ratio in permille (`0..=1000`, e.g. `750` = `75.0%`).
    #[inline]
    pub const fn inlier_permille(&self) -> u16 {
        if self.matches == 0 {
            return 0;
        }
        let num = if self.inliers > self.matches {
            self.matches
        } else {
            self.inliers
        };
        let m = self.matches as u32;
        let pm = ((num as u32).saturating_mul(1_000).saturating_add(m / 2)) / m;
        if pm > 1_000 { 1_000 } else { pm as u16 }
    }

    /// Rounded Q4 translation converted to signed tenths of a pixel (`24` -> `15` = `1.5 px`).
    #[inline]
    pub const fn dx_tenths(&self) -> i32 {
        q4_to_tenths(self.dx_q4)
    }

    /// Rounded Q4 Y translation converted to signed tenths of a pixel.
    #[inline]
    pub const fn dy_tenths(&self) -> i32 {
        q4_to_tenths(self.dy_q4)
    }

    /// Rounded Q4.12 similarity scale in hundredths (`4096` -> `100` = `1.00x`).
    #[inline]
    pub const fn scale_x100(&self) -> u32 {
        ((self.scale_q12 as u32)
            .saturating_mul(100)
            .saturating_add(2_048))
            >> 12
    }

    /// Encodes this snapshot into `out` as a deterministic `20`-byte little-endian frame (`0x16`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[TAG_VO_METRICS, WIRE_VERSION, self.flags, 0]);
        writer.u32_le(self.vo_us);
        writer.u16_le(self.matches);
        writer.u16_le(self.inliers);
        writer.i16_le(self.dx_q4);
        writer.i16_le(self.dy_q4);
        writer.i16_le(self.yaw_cdeg);
        writer.u16_le(self.scale_q12);
        writer.finish()
    }

    /// Decodes a `20`-byte little-endian `0x16` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u8()?;
        let reserved = reader.u8()?;
        let vo_us = reader.u32_le()?;
        let matches = reader.u16_le()?;
        let inliers = reader.u16_le()?;
        let dx_q4 = reader.i16_le()?;
        let dy_q4 = reader.i16_le()?;
        let yaw_cdeg = reader.i16_le()?;
        let scale_q12 = reader.u16_le()?;
        if tag != TAG_VO_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            vo_us,
            matches,
            inliers,
            dx_q4,
            dy_q4,
            yaw_cdeg,
            scale_q12,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float visual-odometry summary into `out`, e.g.
    /// `"I:48/64 2.4ms D:(3.5,-1.0)px Y:1.25deg S:1.00x KF"`.
    ///
    /// Emits `"VO:-"` when unpopulated. Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.vo_us == 0
            && self.matches == 0
            && self.inliers == 0
            && self.scale_q12 == 0
            && self.flags == 0
        {
            return out.push_str("VO:-");
        }
        let mut ok = true;
        ok &= out.push_str("I:");
        ok &= out.push_u32(u32::from(self.inliers));
        ok &= out.push_byte(b'/');
        ok &= out.push_u32(u32::from(self.matches));
        if self.vo_us > 0 {
            ok &= out.push_byte(b' ');
            if self.vo_us >= 1_000 {
                ok &= out.push_ms_tenths(self.vo_us);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(self.vo_us);
                ok &= out.push_str("us");
            }
        }
        ok &= out.push_str(" D:(");
        ok &= out.push_signed_tenths(self.dx_tenths());
        ok &= out.push_byte(b',');
        ok &= out.push_signed_tenths(self.dy_tenths());
        ok &= out.push_str(")px Y:");
        ok &= push_signed_hundredths(out, i32::from(self.yaw_cdeg));
        ok &= out.push_str("deg");
        if self.scale_q12 > 0 {
            ok &= out.push_str(" S:");
            ok &= push_unsigned_hundredths(out, self.scale_x100());
            ok &= out.push_byte(b'x');
        }
        if self.is_keyframe() {
            ok &= out.push_str(" KF");
        }
        if self.is_track_lost() {
            ok &= out.push_str(" LOST");
        }
        ok
    }
}

#[inline]
const fn q4_to_tenths(q4: i16) -> i32 {
    let mag = (q4 as i32).unsigned_abs();
    let tenths = ((mag * 10) + 8) >> 4;
    if q4 < 0 {
        -(tenths as i32)
    } else {
        tenths as i32
    }
}

#[inline]
fn push_unsigned_hundredths<const N: usize>(out: &mut StrBuf<N>, val_x100: u32) -> bool {
    let whole = val_x100 / 100;
    let frac = val_x100 % 100;
    let mut ok = out.push_u32(whole);
    ok &= out.push_byte(b'.');
    ok &= out.push_byte(b'0' + (frac / 10) as u8);
    ok &= out.push_byte(b'0' + (frac % 10) as u8);
    ok
}

#[inline]
fn push_signed_hundredths<const N: usize>(out: &mut StrBuf<N>, val_x100: i32) -> bool {
    if val_x100 < 0 {
        let a = out.push_byte(b'-');
        let b = push_unsigned_hundredths(out, val_x100.unsigned_abs());
        a && b
    } else {
        push_unsigned_hundredths(out, val_x100 as u32)
    }
}
