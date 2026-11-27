//! Zero-alloc `#![no_std]` color-target segmentation, morphological filtering, and blob telemetry
//! (`ColorBlobMetrics`, wire tag `0x15`, `28` B LE).

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_COLOR_BLOB_METRICS, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` color-target segmentation + 3x3 erode/dilate + connected-component blob
/// telemetry snapshot (`28` B LE, tag `0x15`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ColorBlobMetrics {
    /// Color threshold / LUT masking duration in microseconds.
    pub mask_us: u32,
    /// Morphological filtering (e.g. 3x3 erode/dilate) duration in microseconds.
    pub morph_us: u32,
    /// Connected-components / blob extraction duration in microseconds.
    pub blob_us: u32,
    /// Pixel area of the largest detected blob (`0` when no blob is found).
    pub largest_area_px: u32,
    /// Total number of blobs detected in the current frame.
    pub blob_count: u16,
    /// Centroid X coordinate (pixels) of the largest detected blob.
    pub largest_cx: u16,
    /// Centroid Y coordinate (pixels) of the largest detected blob.
    pub largest_cy: u16,
    /// Active color gate / LUT profile index ([`Self::GATE_NONE`] = unassigned).
    pub gate_id: u8,
    /// Bitmask of `FLAG_*` status flags.
    pub flags: u8,
}

impl Default for ColorBlobMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl ColorBlobMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `24` B payload).
    pub const WIRE_LEN: usize = 28;
    /// Sentinel value for [`Self::gate_id`] when no color gate index is active.
    pub const GATE_NONE: u8 = 0xFF;

    /// Primary target blob locked / meets area & shape criteria.
    pub const FLAG_LOCKED: u8 = 1 << 0;
    /// 3x3 morphological erosion pass enabled.
    pub const FLAG_MORPH_ERODE: u8 = 1 << 1;
    /// 3x3 morphological dilation pass enabled.
    pub const FLAG_MORPH_DILATE: u8 = 1 << 2;
    /// Blob table reached capacity and dropped additional candidates.
    pub const FLAG_SATURATED: u8 = 1 << 3;
    /// Region-of-interest crop active for segmentation.
    pub const FLAG_ROI_ACTIVE: u8 = 1 << 4;

    /// Empty color-blob telemetry snapshot.
    pub const EMPTY: Self = Self {
        mask_us: 0,
        morph_us: 0,
        blob_us: 0,
        largest_area_px: 0,
        blob_count: 0,
        largest_cx: 0,
        largest_cy: 0,
        gate_id: Self::GATE_NONE,
        flags: 0,
    };

    #[inline]
    pub const fn is_locked(&self) -> bool {
        (self.flags & Self::FLAG_LOCKED) != 0
    }

    #[inline]
    pub const fn is_morph_erode(&self) -> bool {
        (self.flags & Self::FLAG_MORPH_ERODE) != 0
    }

    #[inline]
    pub const fn is_morph_dilate(&self) -> bool {
        (self.flags & Self::FLAG_MORPH_DILATE) != 0
    }

    #[inline]
    pub const fn is_saturated(&self) -> bool {
        (self.flags & Self::FLAG_SATURATED) != 0
    }

    #[inline]
    pub const fn is_roi_active(&self) -> bool {
        (self.flags & Self::FLAG_ROI_ACTIVE) != 0
    }

    /// Total color-blob pipeline duration (`mask_us + morph_us + blob_us`), saturating on overflow.
    #[inline]
    pub const fn total_us(&self) -> u32 {
        self.mask_us
            .saturating_add(self.morph_us)
            .saturating_add(self.blob_us)
    }

    /// Encodes this snapshot into `out` as a deterministic `28`-byte little-endian frame (`0x15`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[
            TAG_COLOR_BLOB_METRICS,
            WIRE_VERSION,
            self.gate_id,
            self.flags,
        ]);
        writer.u32_le(self.mask_us);
        writer.u32_le(self.morph_us);
        writer.u32_le(self.blob_us);
        writer.u32_le(self.largest_area_px);
        writer.u16_le(self.blob_count);
        writer.u16_le(self.largest_cx);
        writer.u16_le(self.largest_cy);
        writer.u16_le(0); // reserved
        writer.finish()
    }

    /// Decodes a `28`-byte little-endian `0x15` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let gate_id = reader.u8()?;
        let flags = reader.u8()?;
        let mask_us = reader.u32_le()?;
        let morph_us = reader.u32_le()?;
        let blob_us = reader.u32_le()?;
        let largest_area_px = reader.u32_le()?;
        let blob_count = reader.u16_le()?;
        let largest_cx = reader.u16_le()?;
        let largest_cy = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        if tag != TAG_COLOR_BLOB_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            mask_us,
            morph_us,
            blob_us,
            largest_area_px,
            blob_count,
            largest_cx,
            largest_cy,
            gate_id,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float color-blob summary into `out`, e.g.
    /// `"G1 4B A:1240px@(160,120) M:0.4 F:0.5 B:0.3ms"`.
    ///
    /// Emits `"BLOB:-"` when unpopulated. Returns `true` if the full summary fit without
    /// truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.total_us() == 0
            && self.blob_count == 0
            && self.largest_area_px == 0
            && self.flags == 0
        {
            return out.push_str("BLOB:-");
        }
        let mut ok = true;
        let mut any = false;
        if self.gate_id != Self::GATE_NONE {
            ok &= out.push_byte(b'G');
            ok &= out.push_u32(u32::from(self.gate_id));
            any = true;
        }
        if any {
            ok &= out.push_byte(b' ');
        }
        ok &= out.push_u32(u32::from(self.blob_count));
        ok &= out.push_byte(b'B');
        if self.largest_area_px > 0 || self.blob_count > 0 {
            ok &= out.push_str(" A:");
            ok &= out.push_u32(self.largest_area_px);
            ok &= out.push_str("px@(");
            ok &= out.push_u32(u32::from(self.largest_cx));
            ok &= out.push_byte(b',');
            ok &= out.push_u32(u32::from(self.largest_cy));
            ok &= out.push_byte(b')');
        }
        if self.total_us() > 0 {
            ok &= out.push_str(" M:");
            ok &= out.push_ms_tenths(self.mask_us);
            ok &= out.push_str(" F:");
            ok &= out.push_ms_tenths(self.morph_us);
            ok &= out.push_str(" B:");
            ok &= out.push_ms_tenths(self.blob_us);
            ok &= out.push_str("ms");
        }
        if self.is_saturated() {
            ok &= out.push_str(" SAT");
        }
        ok
    }
}
