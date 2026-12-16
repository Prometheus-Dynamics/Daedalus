//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` computer-vision pipeline telemetry
//! ([`VisionMetrics`], wire tag `0x0E`, `32` bytes LE) for bare-metal MCU detectors and trackers.
//!
//! Carries processed frame dimensions (`width`, `height`), full-search and ROI-tracking pass
//! timings (`full_us`, `trk_us`), target & solved-pose counts (`detected_count`, `pose_count`),
//! cumulative direct-relock hits and full-search fallbacks (`relock_hits`, `fallback_count`),
//! fixed-point subpixel refinement error (`subpx_err_x100` in `0.01 px`), and mode bitflags
//! (`MODE_FULL`, `MODE_TRK`, `MODE_COARSE`, `MODE_DIRECT_RELOCK`, `MODE_POSE_F32`), plus a
//! compact zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_VISION_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float vision detection & tracking telemetry snapshot (`32` bytes little-endian,
/// tag `0x0E`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct VisionMetrics {
    /// Processed frame width in pixels.
    pub width: u16,
    /// Processed frame height in pixels.
    pub height: u16,
    /// Full-frame search duration in microseconds (`0` when not run).
    pub full_us: u32,
    /// ROI / tracking pass duration in microseconds (`0` when not run).
    pub trk_us: u32,
    /// Targets / markers detected in this frame.
    pub detected_count: u16,
    /// Cumulative direct-relock hits.
    pub relock_hits: u32,
    /// Cumulative fallbacks from tracking to full-frame search.
    pub fallback_count: u32,
    /// Solved 6-DOF poses in this frame.
    pub pose_count: u16,
    /// Mean subpixel refinement error in hundredths of a pixel (`0.01 px`, e.g. `12` = `0.12 px`).
    pub subpx_err_x100: u16,
    /// Pipeline execution mode bitmask ([`Self::MODE_FULL`], [`Self::MODE_TRK`],
    /// [`Self::MODE_COARSE`], [`Self::MODE_DIRECT_RELOCK`], [`Self::MODE_POSE_F32`]).
    pub mode_flags: u16,
}

impl VisionMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `28`-byte body).
    pub const WIRE_LEN: usize = 32;
    /// Mode flag bit: full-frame search active.
    pub const MODE_FULL: u16 = 0x0001;
    /// Mode flag bit: ROI / tracking mode active.
    pub const MODE_TRK: u16 = 0x0002;
    /// Mode flag bit: coarse decimated pre-pass active.
    pub const MODE_COARSE: u16 = 0x0004;
    /// Mode flag bit: direct relock path enabled / hit.
    pub const MODE_DIRECT_RELOCK: u16 = 0x0008;
    /// Mode flag bit: 32-bit float pose solver active.
    pub const MODE_POSE_F32: u16 = 0x0010;

    /// Zeroed vision telemetry snapshot.
    pub const EMPTY: Self = Self {
        width: 0,
        height: 0,
        full_us: 0,
        trk_us: 0,
        detected_count: 0,
        relock_hits: 0,
        fallback_count: 0,
        pose_count: 0,
        subpx_err_x100: 0,
        mode_flags: 0,
    };

    #[inline]
    pub const fn is_full(&self) -> bool {
        (self.mode_flags & Self::MODE_FULL) != 0
    }

    #[inline]
    pub const fn is_trk(&self) -> bool {
        (self.mode_flags & Self::MODE_TRK) != 0
    }

    #[inline]
    pub const fn is_coarse(&self) -> bool {
        (self.mode_flags & Self::MODE_COARSE) != 0
    }

    #[inline]
    pub const fn is_direct_relock(&self) -> bool {
        (self.mode_flags & Self::MODE_DIRECT_RELOCK) != 0
    }

    #[inline]
    pub const fn is_pose_f32(&self) -> bool {
        (self.mode_flags & Self::MODE_POSE_F32) != 0
    }

    /// Short uppercase label for the primary active pipeline mode.
    #[inline]
    pub const fn mode_str(&self) -> &'static str {
        if self.is_trk() {
            "TRK"
        } else if self.is_coarse() {
            "COARSE"
        } else if self.is_full() {
            "FULL"
        } else {
            "IDLE"
        }
    }

    /// Representative active pass latency in microseconds (prefers `trk_us` in tracking mode,
    /// otherwise `full_us`, falling back to whichever is non-zero).
    #[inline]
    pub const fn active_us(&self) -> u32 {
        if self.is_trk() && self.trk_us > 0 {
            self.trk_us
        } else if self.full_us > 0 {
            self.full_us
        } else {
            self.trk_us
        }
    }

    /// Encodes a deterministic 32-byte little-endian `VisionMetrics` frame (`tag = 0x0E`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_VISION_METRICS, WIRE_VERSION]);
        out.u16_le(self.mode_flags);
        out.u16_le(self.width);
        out.u16_le(self.height);
        out.u16_le(self.detected_count);
        out.u16_le(self.pose_count);
        out.u16_le(self.subpx_err_x100);
        out.u16_le(0);
        out.u32_le(self.full_us);
        out.u32_le(self.trk_us);
        out.u32_le(self.relock_hits);
        out.u32_le(self.fallback_count);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `VisionMetrics` frame (`tag = 0x0E`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let mode_flags = reader.u16_le()?;
        let width = reader.u16_le()?;
        let height = reader.u16_le()?;
        let detected_count = reader.u16_le()?;
        let pose_count = reader.u16_le()?;
        let subpx_err_x100 = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        let full_us = reader.u32_le()?;
        let trk_us = reader.u32_le()?;
        let relock_hits = reader.u32_le()?;
        let fallback_count = reader.u32_le()?;
        if tag != TAG_VISION_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            width,
            height,
            full_us,
            trk_us,
            detected_count,
            relock_hits,
            fallback_count,
            pose_count,
            subpx_err_x100,
            mode_flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float vision pipeline summary into `out`, e.g.
    /// `"1280x720 TRK 3T FULL:14.2ms TRK:1.8ms P:3 ERR:0.12px RL:12 FB:1"`.
    ///
    /// Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_u32(u32::from(self.width));
        ok &= out.push_byte(b'x');
        ok &= out.push_u32(u32::from(self.height));
        ok &= out.push_byte(b' ');
        ok &= out.push_str(self.mode_str());
        ok &= out.push_byte(b' ');
        ok &= out.push_u32(u32::from(self.detected_count));
        ok &= out.push_byte(b'T');
        if self.full_us > 0 {
            ok &= out.push_str(" FULL:");
            ok &= out.push_ms_tenths(self.full_us);
            ok &= out.push_str("ms");
        }
        if self.trk_us > 0 {
            ok &= out.push_str(" TRK:");
            ok &= out.push_ms_tenths(self.trk_us);
            ok &= out.push_str("ms");
        }
        if self.pose_count > 0 {
            ok &= out.push_str(" P:");
            ok &= out.push_u32(u32::from(self.pose_count));
        }
        if self.subpx_err_x100 > 0 {
            let v = u32::from(self.subpx_err_x100);
            let whole = v / 100;
            let frac = v % 100;
            ok &= out.push_str(" ERR:");
            ok &= out.push_u32(whole);
            ok &= out.push_byte(b'.');
            ok &= out.push_byte(b'0' + (frac / 10) as u8);
            ok &= out.push_byte(b'0' + (frac % 10) as u8);
            ok &= out.push_str("px");
        }
        if self.relock_hits > 0 {
            ok &= out.push_str(" RL:");
            ok &= out.push_u32(self.relock_hits);
        }
        if self.fallback_count > 0 {
            ok &= out.push_str(" FB:");
            ok &= out.push_u32(self.fallback_count);
        }
        ok
    }
}
