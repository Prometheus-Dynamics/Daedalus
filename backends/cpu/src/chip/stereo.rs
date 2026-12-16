//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` stereo depth & obstacle-avoidance
//! telemetry ([`StereoMetrics`], wire tag `0x14`, `24` bytes LE) for bare-metal stereo pipelines.
//!
//! Carries disparity matching latency (`disparity_us`), valid disparity coverage and left-right
//! consistency rejection (`valid_pct_x100`, `lrc_rejected_pct_x100` in `0.01%`), nearest
//! obstacle distance and sector (`nearest_depth_mm`, `nearest_sector_idx`), stereo calibration
//! geometry (`max_disparity`, `baseline_um_x10` in `10 um` = `0.01 mm`, `focal_px`), and status
//! bitflags (`FLAG_VALID`, `FLAG_LRC_ENABLED`, `FLAG_OBSTACLE_NEAR`, `FLAG_SUBPIXEL`,
//! `FLAG_RECTIFIED`), plus a zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_STEREO_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float stereo depth & obstacle telemetry snapshot (`24` bytes little-endian,
/// tag `0x14`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StereoMetrics {
    /// Stereo matching / disparity computation duration in microseconds.
    pub disparity_us: u32,
    /// Valid disparity pixel coverage in hundredths of percent (`0..=10000` = `0.00%..100.00%`).
    pub valid_pct_x100: u16,
    /// Left-right consistency rejected percentage in hundredths of percent (`0..=10000`).
    pub lrc_rejected_pct_x100: u16,
    /// Nearest detected obstacle / surface depth in millimeters (`0` when none valid).
    pub nearest_depth_mm: u32,
    /// Horizontal sector index of the nearest obstacle (`0..N`; [`Self::SECTOR_NONE`] = `0xFF`).
    pub nearest_sector_idx: u8,
    /// Configured maximum disparity search range in pixels (e.g. `64`, `128`).
    pub max_disparity: u16,
    /// Stereo baseline in `10 um` (`0.01 mm`) units (e.g. `6000` = `60.00 mm`).
    pub baseline_um_x10: u16,
    /// Rectified camera focal length in pixels (e.g. `420`).
    pub focal_px: u16,
    /// Status bitmask ([`Self::FLAG_VALID`], [`Self::FLAG_LRC_ENABLED`],
    /// [`Self::FLAG_OBSTACLE_NEAR`], [`Self::FLAG_SUBPIXEL`], [`Self::FLAG_RECTIFIED`]).
    pub flags: u8,
}

impl StereoMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `20`-byte body).
    pub const WIRE_LEN: usize = 24;
    /// Sentinel sector index when no obstacle sector is active.
    pub const SECTOR_NONE: u8 = 0xFF;

    /// Flag bit: disparity map and nearest-depth readout are valid.
    pub const FLAG_VALID: u8 = 1 << 0;
    /// Flag bit: left-right consistency (LRC) check enabled.
    pub const FLAG_LRC_ENABLED: u8 = 1 << 1;
    /// Flag bit: nearest obstacle is within the configured warning/stop distance.
    pub const FLAG_OBSTACLE_NEAR: u8 = 1 << 2;
    /// Flag bit: subpixel disparity refinement enabled.
    pub const FLAG_SUBPIXEL: u8 = 1 << 3;
    /// Flag bit: stereo rectification LUT applied.
    pub const FLAG_RECTIFIED: u8 = 1 << 4;

    /// Zeroed stereo telemetry snapshot.
    pub const EMPTY: Self = Self {
        disparity_us: 0,
        valid_pct_x100: 0,
        lrc_rejected_pct_x100: 0,
        nearest_depth_mm: 0,
        nearest_sector_idx: Self::SECTOR_NONE,
        max_disparity: 0,
        baseline_um_x10: 0,
        focal_px: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_valid(&self) -> bool {
        (self.flags & Self::FLAG_VALID) != 0
    }

    #[inline]
    pub const fn is_lrc_enabled(&self) -> bool {
        (self.flags & Self::FLAG_LRC_ENABLED) != 0
    }

    #[inline]
    pub const fn is_obstacle_near(&self) -> bool {
        (self.flags & Self::FLAG_OBSTACLE_NEAR) != 0
    }

    #[inline]
    pub const fn is_subpixel(&self) -> bool {
        (self.flags & Self::FLAG_SUBPIXEL) != 0
    }

    #[inline]
    pub const fn is_rectified(&self) -> bool {
        (self.flags & Self::FLAG_RECTIFIED) != 0
    }

    /// Rounded valid coverage in tenths of percent (`0..=1000`, e.g. `915` = `91.5%`).
    #[inline]
    pub const fn valid_pct_x10(&self) -> u32 {
        ((self.valid_pct_x100 as u32).saturating_add(5)) / 10
    }

    /// Rounded LRC rejection in tenths of percent (`0..=1000`, e.g. `42` = `4.2%`).
    #[inline]
    pub const fn lrc_rejected_pct_x10(&self) -> u32 {
        ((self.lrc_rejected_pct_x100 as u32).saturating_add(5)) / 10
    }

    /// Rounded baseline in tenths of millimeters (`6000` -> `600` = `60.0 mm`).
    #[inline]
    pub const fn baseline_mm_x10(&self) -> u32 {
        ((self.baseline_um_x10 as u32).saturating_add(5)) / 10
    }

    /// Encodes a deterministic 24-byte little-endian `StereoMetrics` frame (`tag = 0x14`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[
            TAG_STEREO_METRICS,
            WIRE_VERSION,
            self.nearest_sector_idx,
            self.flags,
        ]);
        out.u32_le(self.disparity_us);
        out.u32_le(self.nearest_depth_mm);
        out.u16_le(self.valid_pct_x100);
        out.u16_le(self.lrc_rejected_pct_x100);
        out.u16_le(self.max_disparity);
        out.u16_le(self.baseline_um_x10);
        out.u16_le(self.focal_px);
        out.u16_le(0);
        out.finish()
    }

    /// Decodes a deterministic 24-byte little-endian `StereoMetrics` frame (`tag = 0x14`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let nearest_sector_idx = reader.u8()?;
        let flags = reader.u8()?;
        let disparity_us = reader.u32_le()?;
        let nearest_depth_mm = reader.u32_le()?;
        let valid_pct_x100 = reader.u16_le()?;
        let lrc_rejected_pct_x100 = reader.u16_le()?;
        let max_disparity = reader.u16_le()?;
        let baseline_um_x10 = reader.u16_le()?;
        let focal_px = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        if tag != TAG_STEREO_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            disparity_us,
            valid_pct_x100,
            lrc_rejected_pct_x100,
            nearest_depth_mm,
            nearest_sector_idx,
            max_disparity,
            baseline_um_x10,
            focal_px,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float stereo depth summary into `out`, e.g.
    /// `"D:128 8.4ms V:91.5% LRC:4.2% NEAR:640mm@S2 B:60.0mm F:420px"`.
    ///
    /// Emits `"STEREO:-"` when unpopulated. Returns `true` if the full summary fit without
    /// truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.disparity_us == 0
            && self.valid_pct_x100 == 0
            && self.nearest_depth_mm == 0
            && self.flags == 0
        {
            return out.push_str("STEREO:-");
        }
        let mut ok = true;
        let mut any = false;
        if self.max_disparity > 0 {
            ok &= out.push_str("D:");
            ok &= out.push_u32(u32::from(self.max_disparity));
            any = true;
        }
        if self.disparity_us > 0 {
            if any {
                ok &= out.push_byte(b' ');
            }
            if self.disparity_us >= 1_000 {
                ok &= out.push_ms_tenths(self.disparity_us);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(self.disparity_us);
                ok &= out.push_str("us");
            }
            any = true;
        }
        if any {
            ok &= out.push_byte(b' ');
        }
        ok &= out.push_str("V:");
        ok &= out.push_tenths(self.valid_pct_x10());
        ok &= out.push_byte(b'%');
        if self.lrc_rejected_pct_x100 > 0 || self.is_lrc_enabled() {
            ok &= out.push_str(" LRC:");
            ok &= out.push_tenths(self.lrc_rejected_pct_x10());
            ok &= out.push_byte(b'%');
        }
        if self.nearest_depth_mm > 0 {
            ok &= out.push_str(" NEAR:");
            ok &= out.push_u32(self.nearest_depth_mm);
            ok &= out.push_str("mm");
            if self.nearest_sector_idx != Self::SECTOR_NONE {
                ok &= out.push_str("@S");
                ok &= out.push_u32(u32::from(self.nearest_sector_idx));
            }
        }
        if self.baseline_um_x10 > 0 {
            ok &= out.push_str(" B:");
            ok &= out.push_tenths(self.baseline_mm_x10());
            ok &= out.push_str("mm");
        }
        if self.focal_px > 0 {
            ok &= out.push_str(" F:");
            ok &= out.push_u32(u32::from(self.focal_px));
            ok &= out.push_str("px");
        }
        if self.is_obstacle_near() {
            ok &= out.push_str(" OBS!");
        }
        ok
    }
}
