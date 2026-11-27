//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` camera, ISP, and display scanout
//! telemetry ([`CameraMetrics`], wire tag `0x0D`, `32` bytes LE) for bare-metal MCU pipelines.
//!
//! Carries active capture resolution (`width`, `height`), sensor frame rate (`sensor_fps_x10`),
//! exposure (`exposure_us`), `Q8.8` analog/digital gain (`gain_q8`), display brightness boost
//! (`disp_boost_q8`), mean frame luminance (`mean_luma`), `Q8.8` RGB white-balance gains
//! (`wb_gains_q8`), cumulative CSI/DMA capture drops (`csi_drops`), and display scanout underruns
//! (`display_underruns`), plus a compact zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_CAMERA_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float camera ISP & display pipeline telemetry snapshot (`32` bytes
/// little-endian, tag `0x0D`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CameraMetrics {
    /// Active capture frame width in pixels.
    pub width: u16,
    /// Active capture frame height in pixels.
    pub height: u16,
    /// Sensor capture frame rate in tenths of FPS (e.g. `300` = `30.0 FPS`).
    pub sensor_fps_x10: u16,
    /// Mean frame luminance (`0..=255`).
    pub mean_luma: u8,
    /// Camera status bitmask ([`Self::FLAG_AE_LOCKED`], [`Self::FLAG_AWB_LOCKED`],
    /// [`Self::FLAG_TEST_PATTERN`]).
    pub flags: u8,
    /// Active exposure time in microseconds.
    pub exposure_us: u32,
    /// Sensor gain in `Q8.8` fixed point (`256` = `1.0x`, `512` = `2.0x`).
    pub gain_q8: u16,
    /// Display brightness/gamma boost in `Q8.8` fixed point (`256` = `1.0x`).
    pub disp_boost_q8: u16,
    /// RGB white-balance channel gains `[R, G, B]` in `Q8.8` fixed point (`256` = `1.0x`).
    pub wb_gains_q8: [u16; 3],
    /// Cumulative CSI / DMA capture frame drops.
    pub csi_drops: u32,
    /// Cumulative display scanout / VSYNC underruns.
    pub display_underruns: u32,
}

impl CameraMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `28`-byte body).
    pub const WIRE_LEN: usize = 32;
    /// `Q8.8` representation of unity (`1.0x`).
    pub const UNITY_Q8: u16 = 256;
    /// Status flag bit: auto-exposure loop is locked / converged.
    pub const FLAG_AE_LOCKED: u8 = 0x01;
    /// Status flag bit: auto white-balance loop is locked / converged.
    pub const FLAG_AWB_LOCKED: u8 = 0x02;
    /// Status flag bit: sensor is outputting a synthetic test pattern.
    pub const FLAG_TEST_PATTERN: u8 = 0x04;

    /// Zeroed camera telemetry snapshot.
    pub const EMPTY: Self = Self {
        width: 0,
        height: 0,
        sensor_fps_x10: 0,
        mean_luma: 0,
        flags: 0,
        exposure_us: 0,
        gain_q8: 0,
        disp_boost_q8: 0,
        wb_gains_q8: [0; 3],
        csi_drops: 0,
        display_underruns: 0,
    };

    /// Converts a `Q8.8` fixed-point multiplier into rounded tenths (`256` -> `10` = `1.0x`) using
    /// pure 32-bit shift arithmetic (zero float, zero division).
    #[inline]
    pub const fn q8_to_tenths(q8: u16) -> u32 {
        ((q8 as u32) * 10 + 128) >> 8
    }

    #[inline]
    pub const fn gain_x10(&self) -> u32 {
        Self::q8_to_tenths(self.gain_q8)
    }

    #[inline]
    pub const fn disp_boost_x10(&self) -> u32 {
        Self::q8_to_tenths(self.disp_boost_q8)
    }

    #[inline]
    pub const fn wb_gains_x10(&self) -> [u32; 3] {
        [
            Self::q8_to_tenths(self.wb_gains_q8[0]),
            Self::q8_to_tenths(self.wb_gains_q8[1]),
            Self::q8_to_tenths(self.wb_gains_q8[2]),
        ]
    }

    #[inline]
    pub const fn is_ae_locked(&self) -> bool {
        (self.flags & Self::FLAG_AE_LOCKED) != 0
    }

    #[inline]
    pub const fn is_awb_locked(&self) -> bool {
        (self.flags & Self::FLAG_AWB_LOCKED) != 0
    }

    #[inline]
    pub const fn is_test_pattern(&self) -> bool {
        (self.flags & Self::FLAG_TEST_PATTERN) != 0
    }

    /// Encodes a deterministic 32-byte little-endian `CameraMetrics` frame (`tag = 0x0D`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_CAMERA_METRICS, WIRE_VERSION, self.mean_luma, self.flags]);
        out.u16_le(self.width);
        out.u16_le(self.height);
        out.u16_le(self.sensor_fps_x10);
        out.u16_le(self.gain_q8);
        out.u16_le(self.disp_boost_q8);
        out.u16_le(self.wb_gains_q8[0]);
        out.u16_le(self.wb_gains_q8[1]);
        out.u16_le(self.wb_gains_q8[2]);
        out.u32_le(self.exposure_us);
        out.u32_le(self.csi_drops);
        out.u32_le(self.display_underruns);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `CameraMetrics` frame (`tag = 0x0D`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let mean_luma = reader.u8()?;
        let flags = reader.u8()?;
        let width = reader.u16_le()?;
        let height = reader.u16_le()?;
        let sensor_fps_x10 = reader.u16_le()?;
        let gain_q8 = reader.u16_le()?;
        let disp_boost_q8 = reader.u16_le()?;
        let wb0 = reader.u16_le()?;
        let wb1 = reader.u16_le()?;
        let wb2 = reader.u16_le()?;
        let exposure_us = reader.u32_le()?;
        let csi_drops = reader.u32_le()?;
        let display_underruns = reader.u32_le()?;
        if tag != TAG_CAMERA_METRICS || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            width,
            height,
            sensor_fps_x10,
            mean_luma,
            flags,
            exposure_us,
            gain_q8,
            disp_boost_q8,
            wb_gains_q8: [wb0, wb1, wb2],
            csi_drops,
            display_underruns,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float camera & display status summary into `out`,
    /// e.g. `"1280x720@30.0 EXP:8.3ms G:2.0x B:1.5x Y:118 WB:1.2/1.0/1.4 CSI:2 UND:1"`.
    ///
    /// Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_u32(u32::from(self.width));
        ok &= out.push_byte(b'x');
        ok &= out.push_u32(u32::from(self.height));
        ok &= out.push_byte(b'@');
        ok &= out.push_tenths(u32::from(self.sensor_fps_x10));
        ok &= out.push_str(" EXP:");
        ok &= out.push_ms_tenths(self.exposure_us);
        ok &= out.push_str("ms G:");
        ok &= out.push_tenths(self.gain_x10());
        ok &= out.push_byte(b'x');
        if self.disp_boost_q8 > 0 {
            ok &= out.push_str(" B:");
            ok &= out.push_tenths(self.disp_boost_x10());
            ok &= out.push_byte(b'x');
        }
        ok &= out.push_str(" Y:");
        ok &= out.push_u32(u32::from(self.mean_luma));
        if self.wb_gains_q8 != [0, 0, 0] {
            let wb = self.wb_gains_x10();
            ok &= out.push_str(" WB:");
            ok &= out.push_tenths(wb[0]);
            ok &= out.push_byte(b'/');
            ok &= out.push_tenths(wb[1]);
            ok &= out.push_byte(b'/');
            ok &= out.push_tenths(wb[2]);
        }
        if self.csi_drops > 0 {
            ok &= out.push_str(" CSI:");
            ok &= out.push_u32(self.csi_drops);
        }
        if self.display_underruns > 0 {
            ok &= out.push_str(" UND:");
            ok &= out.push_u32(self.display_underruns);
        }
        ok
    }
}
