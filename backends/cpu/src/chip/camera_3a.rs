//! Zero-alloc `#![no_std]` single-pass camera 3A (AE / AWB / AF) statistics telemetry
//! (`Camera3aMetrics`, wire tag `0x17`, `28` B LE).

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_CAMERA_3A_METRICS, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` single-pass camera 3A statistics snapshot (`28` B LE, tag `0x17`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct Camera3aMetrics {
    /// Single-pass 3A statistics computation duration in microseconds.
    pub stats_us: u32,
    /// Active or commanded sensor exposure time in microseconds.
    pub exposure_us: u32,
    /// Contrast / gradient autofocus sharpness score (higher = sharper).
    pub focus_score: u32,
    /// Sensor analog/total gain in Q8.8 fixed-point (`256 = 1.0x`).
    pub gain_q8: u16,
    /// Auto white balance red channel gain in Q8.8 fixed-point (`256 = 1.0x`).
    pub r_gain_q8: u16,
    /// Auto white balance green channel gain in Q8.8 fixed-point (`256 = 1.0x`).
    pub g_gain_q8: u16,
    /// Auto white balance blue channel gain in Q8.8 fixed-point (`256 = 1.0x`).
    pub b_gain_q8: u16,
    /// Shadow-clipped pixel share in hundredths of percent (`0..=10000`, `120` = `1.20%`).
    pub shadow_clip_pct_x100: u16,
    /// Highlight-clipped pixel share in hundredths of percent (`0..=10000`, `40` = `0.40%`).
    pub highlight_clip_pct_x100: u16,
    /// Average frame luminance (`0..=255`).
    pub mean_luma: u8,
    /// Bitmask of `FLAG_*` 3A status flags.
    pub flags: u8,
}

impl Default for Camera3aMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl Camera3aMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `24` B payload).
    pub const WIRE_LEN: usize = 28;
    /// Unity gain in Q8.8 fixed-point (`1.0x`).
    pub const GAIN_ONE: u16 = 256;

    /// Auto-exposure loop converged / locked.
    pub const FLAG_AE_LOCKED: u8 = 1 << 0;
    /// Auto white balance loop converged / locked.
    pub const FLAG_AWB_LOCKED: u8 = 1 << 1;
    /// Autofocus loop locked.
    pub const FLAG_AF_LOCKED: u8 = 1 << 2;
    /// Excessive shadow or highlight clipping detected.
    pub const FLAG_CLIPPING: u8 = 1 << 3;
    /// Low-light / maximum-gain condition active.
    pub const FLAG_LOW_LIGHT: u8 = 1 << 4;

    /// Empty 3A telemetry snapshot.
    pub const EMPTY: Self = Self {
        stats_us: 0,
        exposure_us: 0,
        focus_score: 0,
        gain_q8: 0,
        r_gain_q8: 0,
        g_gain_q8: 0,
        b_gain_q8: 0,
        shadow_clip_pct_x100: 0,
        highlight_clip_pct_x100: 0,
        mean_luma: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_ae_locked(&self) -> bool {
        (self.flags & Self::FLAG_AE_LOCKED) != 0
    }

    #[inline]
    pub const fn is_awb_locked(&self) -> bool {
        (self.flags & Self::FLAG_AWB_LOCKED) != 0
    }

    #[inline]
    pub const fn is_af_locked(&self) -> bool {
        (self.flags & Self::FLAG_AF_LOCKED) != 0
    }

    #[inline]
    pub const fn is_clipping(&self) -> bool {
        (self.flags & Self::FLAG_CLIPPING) != 0
    }

    #[inline]
    pub const fn is_low_light(&self) -> bool {
        (self.flags & Self::FLAG_LOW_LIGHT) != 0
    }

    /// Rounded shadow-clip percentage in tenths (`0..=1000`, e.g. `12` = `1.2%`).
    #[inline]
    pub const fn shadow_clip_pct_x10(&self) -> u32 {
        ((self.shadow_clip_pct_x100 as u32).saturating_add(5)) / 10
    }

    /// Rounded highlight-clip percentage in tenths (`0..=1000`, e.g. `4` = `0.4%`).
    #[inline]
    pub const fn highlight_clip_pct_x10(&self) -> u32 {
        ((self.highlight_clip_pct_x100 as u32).saturating_add(5)) / 10
    }

    /// Encodes this snapshot into `out` as a deterministic `28`-byte little-endian frame (`0x17`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[
            TAG_CAMERA_3A_METRICS,
            WIRE_VERSION,
            self.mean_luma,
            self.flags,
        ]);
        writer.u32_le(self.stats_us);
        writer.u32_le(self.exposure_us);
        writer.u32_le(self.focus_score);
        writer.u16_le(self.gain_q8);
        writer.u16_le(self.r_gain_q8);
        writer.u16_le(self.g_gain_q8);
        writer.u16_le(self.b_gain_q8);
        writer.u16_le(self.shadow_clip_pct_x100);
        writer.u16_le(self.highlight_clip_pct_x100);
        writer.finish()
    }

    /// Decodes a `28`-byte little-endian `0x17` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let mean_luma = reader.u8()?;
        let flags = reader.u8()?;
        let stats_us = reader.u32_le()?;
        let exposure_us = reader.u32_le()?;
        let focus_score = reader.u32_le()?;
        let gain_q8 = reader.u16_le()?;
        let r_gain_q8 = reader.u16_le()?;
        let g_gain_q8 = reader.u16_le()?;
        let b_gain_q8 = reader.u16_le()?;
        let shadow_clip_pct_x100 = reader.u16_le()?;
        let highlight_clip_pct_x100 = reader.u16_le()?;
        if tag != TAG_CAMERA_3A_METRICS || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            stats_us,
            exposure_us,
            focus_score,
            gain_q8,
            r_gain_q8,
            g_gain_q8,
            b_gain_q8,
            shadow_clip_pct_x100,
            highlight_clip_pct_x100,
            mean_luma,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float 3A summary into `out`, e.g.
    /// `"Y:124 EXP:8.3ms G:1.5x WB:1.4/1.0/1.6 SH:1.2% HI:0.4% F:4820 350us"`.
    ///
    /// Emits `"3A:-"` when unpopulated. Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.stats_us == 0
            && self.exposure_us == 0
            && self.mean_luma == 0
            && self.gain_q8 == 0
            && self.flags == 0
        {
            return out.push_str("3A:-");
        }
        let mut ok = true;
        ok &= out.push_str("Y:");
        ok &= out.push_u32(u32::from(self.mean_luma));
        if self.exposure_us > 0 {
            ok &= out.push_str(" EXP:");
            if self.exposure_us >= 1_000 {
                ok &= out.push_ms_tenths(self.exposure_us);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(self.exposure_us);
                ok &= out.push_str("us");
            }
        }
        if self.gain_q8 > 0 {
            ok &= out.push_str(" G:");
            ok &= out.push_tenths(q8_to_tenths(self.gain_q8));
            ok &= out.push_byte(b'x');
        }
        if self.r_gain_q8 > 0 || self.g_gain_q8 > 0 || self.b_gain_q8 > 0 {
            ok &= out.push_str(" WB:");
            ok &= out.push_tenths(q8_to_tenths(self.r_gain_q8));
            ok &= out.push_byte(b'/');
            ok &= out.push_tenths(q8_to_tenths(self.g_gain_q8));
            ok &= out.push_byte(b'/');
            ok &= out.push_tenths(q8_to_tenths(self.b_gain_q8));
        }
        if self.shadow_clip_pct_x100 > 0 || self.highlight_clip_pct_x100 > 0 {
            ok &= out.push_str(" SH:");
            ok &= out.push_tenths(self.shadow_clip_pct_x10());
            ok &= out.push_str("% HI:");
            ok &= out.push_tenths(self.highlight_clip_pct_x10());
            ok &= out.push_byte(b'%');
        }
        if self.focus_score > 0 {
            ok &= out.push_str(" F:");
            ok &= out.push_u32(self.focus_score);
        }
        if self.stats_us > 0 {
            ok &= out.push_byte(b' ');
            if self.stats_us >= 1_000 {
                ok &= out.push_ms_tenths(self.stats_us);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(self.stats_us);
                ok &= out.push_str("us");
            }
        }
        if self.is_clipping() {
            ok &= out.push_str(" CLIP");
        }
        ok
    }
}

#[inline]
const fn q8_to_tenths(q8: u16) -> u32 {
    ((q8 as u32).saturating_mul(10).saturating_add(128)) >> 8
}
