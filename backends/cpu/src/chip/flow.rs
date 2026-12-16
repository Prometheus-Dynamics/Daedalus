//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` optical-flow, corner-tracking, and
//! blob-detection telemetry ([`FlowMetrics`], wire tag `0x12`, `28` bytes LE) for bare-metal MCU
//! feature pipelines.
//!
//! Carries feature counts (`corners_found`, `tracks_ok`, `inliers`, `blobs_found`), Q4 fixed-point
//! egomotion & residual (`ego_dx_q4`, `ego_dy_q4`, `mad_q4` in `1/16 px` units), detection and
//! tracking timings (`detect_us`, `track_us`), and status bitflags (`flags`), plus pure-integer
//! inlier-ratio and zero-`core::fmt` HUD formatters.

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_FLOW_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float optical-flow & feature-tracking telemetry snapshot (`28` bytes
/// little-endian, tag `0x12`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FlowMetrics {
    /// Corners / keypoints detected in this frame.
    pub corners_found: u16,
    /// Features successfully tracked from the previous frame.
    pub tracks_ok: u16,
    /// Tracked features surviving outlier rejection / consensus.
    pub inliers: u16,
    /// Connected-component blobs detected in this frame.
    pub blobs_found: u16,
    /// Estimated horizontal egomotion shift in Q4 fixed-point pixels (`1/16 px`, signed).
    pub ego_dx_q4: i16,
    /// Estimated vertical egomotion shift in Q4 fixed-point pixels (`1/16 px`, signed).
    pub ego_dy_q4: i16,
    /// Median absolute deviation / residual flow error in Q4 fixed-point pixels (`1/16 px`).
    pub mad_q4: u16,
    /// Feature / corner / blob detection duration in microseconds.
    pub detect_us: u32,
    /// Optical-flow / correspondence tracking duration in microseconds.
    pub track_us: u32,
    /// Pipeline status bitmask ([`Self::FLAG_FLOW_VALID`], [`Self::FLAG_PYRAMID_USED`],
    /// [`Self::FLAG_RANSAC_OK`], [`Self::FLAG_BLOBS_ACTIVE`], [`Self::FLAG_LOW_TEXTURE`],
    /// [`Self::FLAG_SATURATED`]).
    pub flags: u32,
}

impl FlowMetrics {
    /// Exact deterministic little-endian wire size in bytes (`2`-byte header + `26`-byte body).
    pub const WIRE_LEN: usize = 28;
    /// Flag bit: egomotion / flow estimate is valid.
    pub const FLAG_FLOW_VALID: u32 = 1 << 0;
    /// Flag bit: multi-scale image pyramid tracking used.
    pub const FLAG_PYRAMID_USED: u32 = 1 << 1;
    /// Flag bit: outlier rejection / consensus converged.
    pub const FLAG_RANSAC_OK: u32 = 1 << 2;
    /// Flag bit: connected-component blob detector active.
    pub const FLAG_BLOBS_ACTIVE: u32 = 1 << 3;
    /// Flag bit: low scene texture / insufficient corners.
    pub const FLAG_LOW_TEXTURE: u32 = 1 << 4;
    /// Flag bit: detector hit its maximum feature or blob capacity.
    pub const FLAG_SATURATED: u32 = 1 << 5;

    /// Zeroed flow telemetry snapshot.
    pub const EMPTY: Self = Self {
        corners_found: 0,
        tracks_ok: 0,
        inliers: 0,
        blobs_found: 0,
        ego_dx_q4: 0,
        ego_dy_q4: 0,
        mad_q4: 0,
        detect_us: 0,
        track_us: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_flow_valid(&self) -> bool {
        (self.flags & Self::FLAG_FLOW_VALID) != 0
    }

    #[inline]
    pub const fn is_pyramid_used(&self) -> bool {
        (self.flags & Self::FLAG_PYRAMID_USED) != 0
    }

    #[inline]
    pub const fn is_ransac_ok(&self) -> bool {
        (self.flags & Self::FLAG_RANSAC_OK) != 0
    }

    #[inline]
    pub const fn is_blobs_active(&self) -> bool {
        (self.flags & Self::FLAG_BLOBS_ACTIVE) != 0
    }

    #[inline]
    pub const fn is_low_texture(&self) -> bool {
        (self.flags & Self::FLAG_LOW_TEXTURE) != 0
    }

    #[inline]
    pub const fn is_saturated(&self) -> bool {
        (self.flags & Self::FLAG_SATURATED) != 0
    }

    /// Combined detection + tracking execution time in microseconds (saturating).
    #[inline]
    pub const fn total_us(&self) -> u32 {
        self.detect_us.saturating_add(self.track_us)
    }

    /// Ratio of `inliers` to `tracks_ok` in permille (`0..=1000`, `0` when `tracks_ok == 0`).
    #[inline]
    pub const fn inlier_permille(&self) -> u16 {
        ratio_to_permille(self.inliers as u32, self.tracks_ok as u32)
    }

    /// Rounded horizontal egomotion shift in tenths of a pixel (`0.1 px`, signed).
    #[inline]
    pub const fn ego_dx_tenths_px(&self) -> i32 {
        q4_to_tenths_signed(self.ego_dx_q4)
    }

    /// Rounded vertical egomotion shift in tenths of a pixel (`0.1 px`, signed).
    #[inline]
    pub const fn ego_dy_tenths_px(&self) -> i32 {
        q4_to_tenths_signed(self.ego_dy_q4)
    }

    /// Rounded residual MAD in tenths of a pixel (`0.1 px`, unsigned).
    #[inline]
    pub const fn mad_tenths_px(&self) -> u32 {
        q4_to_tenths_unsigned(self.mad_q4)
    }

    /// Encodes a deterministic 28-byte little-endian `FlowMetrics` frame (`tag = 0x12`) into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_FLOW_METRICS, WIRE_VERSION]);
        out.u16_le(self.corners_found);
        out.u16_le(self.tracks_ok);
        out.u16_le(self.inliers);
        out.u16_le(self.blobs_found);
        out.i16_le(self.ego_dx_q4);
        out.i16_le(self.ego_dy_q4);
        out.u16_le(self.mad_q4);
        out.u32_le(self.detect_us);
        out.u32_le(self.track_us);
        out.u32_le(self.flags);
        out.finish()
    }

    /// Decodes a deterministic 28-byte little-endian `FlowMetrics` frame (`tag = 0x12`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let corners_found = reader.u16_le()?;
        let tracks_ok = reader.u16_le()?;
        let inliers = reader.u16_le()?;
        let blobs_found = reader.u16_le()?;
        let ego_dx_q4 = reader.i16_le()?;
        let ego_dy_q4 = reader.i16_le()?;
        let mad_q4 = reader.u16_le()?;
        let detect_us = reader.u32_le()?;
        let track_us = reader.u32_le()?;
        let flags = reader.u32_le()?;
        if tag != TAG_FLOW_METRICS || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            corners_found,
            tracks_ok,
            inliers,
            blobs_found,
            ego_dx_q4,
            ego_dy_q4,
            mad_q4,
            detect_us,
            track_us,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float flow/feature summary into `out`, e.g.
    /// `"C:120 T:96 I:88 B:4 V:(-3.5,1.3)px MAD:0.8px 1.4ms"`.
    ///
    /// Emits `"FLOW:-"` when all counts and flags are zero. Returns `true` if the full summary
    /// fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.corners_found == 0
            && self.tracks_ok == 0
            && self.inliers == 0
            && self.blobs_found == 0
            && self.flags == 0
        {
            return out.push_str("FLOW:-");
        }
        let mut ok = out.push_str("C:");
        ok &= out.push_u32(u32::from(self.corners_found));
        ok &= out.push_str(" T:");
        ok &= out.push_u32(u32::from(self.tracks_ok));
        ok &= out.push_str(" I:");
        ok &= out.push_u32(u32::from(self.inliers));
        if self.blobs_found > 0 || self.is_blobs_active() {
            ok &= out.push_str(" B:");
            ok &= out.push_u32(u32::from(self.blobs_found));
        }
        if self.is_flow_valid() || self.ego_dx_q4 != 0 || self.ego_dy_q4 != 0 {
            ok &= out.push_str(" V:(");
            ok &= out.push_signed_tenths(q4_to_tenths_signed(self.ego_dx_q4));
            ok &= out.push_byte(b',');
            ok &= out.push_signed_tenths(q4_to_tenths_signed(self.ego_dy_q4));
            ok &= out.push_str(")px");
        }
        if self.mad_q4 > 0 {
            ok &= out.push_str(" MAD:");
            ok &= out.push_tenths(q4_to_tenths_unsigned(self.mad_q4));
            ok &= out.push_str("px");
        }
        let tot = self.total_us();
        if tot > 0 {
            ok &= out.push_byte(b' ');
            if tot >= 1_000 {
                ok &= out.push_ms_tenths(tot);
                ok &= out.push_str("ms");
            } else {
                ok &= out.push_u32(tot);
                ok &= out.push_str("us");
            }
        }
        ok
    }
}

/// Converts signed Q4 (`1/16`) fixed-point value to rounded signed tenths (`0.1` units) using
/// pure 32-bit shift arithmetic.
#[inline]
pub(crate) const fn q4_to_tenths_signed(q4: i16) -> i32 {
    let v = q4 as i32;
    let mag = (v.unsigned_abs().saturating_mul(10).saturating_add(8)) >> 4;
    if v < 0 { -(mag as i32) } else { mag as i32 }
}

/// Converts unsigned Q4 (`1/16`) fixed-point value to rounded unsigned tenths (`0.1` units).
#[inline]
pub(crate) const fn q4_to_tenths_unsigned(q4: u16) -> u32 {
    ((q4 as u32) * 10 + 8) >> 4
}
