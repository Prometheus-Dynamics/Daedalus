//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` display panel & touch telemetry
//! ([`DisplayMetrics`], wire tag `0x13`, `32` bytes LE) for bare-metal MCU display pipelines.
//!
//! Carries panel geometry (`panel_w`, `panel_h`), refresh rate (`refresh_hz_x10`), backlight duty
//! (`backlight_permille`), draw/commit/vsync-wait durations (`draw_us`, `commit_us`,
//! `vsync_wait_us`), cumulative error counters (`underruns`, `vsync_timeouts`), active touch
//! coordinates (`touch_x`, `touch_y`), and status bitflags (`FLAG_TOUCH_ACTIVE`,
//! `FLAG_TRIPLE_BUF`, `FLAG_VSYNC_LOCKED`), plus a zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_DISPLAY_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float display & touch telemetry snapshot (`32` bytes little-endian, tag
/// `0x13`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DisplayMetrics {
    /// Active panel width in pixels.
    pub panel_w: u16,
    /// Active panel height in pixels.
    pub panel_h: u16,
    /// Panel refresh rate in tenths of Hz (e.g. `600` = `60.0 Hz`).
    pub refresh_hz_x10: u16,
    /// Backlight duty in permille (`0..=1000`, e.g. `800` = `80.0%`).
    pub backlight_permille: u16,
    /// Framebuffer draw / overlay render duration in microseconds.
    pub draw_us: u32,
    /// DMA / SPI / DSI framebuffer commit duration in microseconds.
    pub commit_us: u32,
    /// Time spent waiting for VSYNC / TE signal in microseconds.
    pub vsync_wait_us: u32,
    /// Cumulative display DMA / FIFO underrun count.
    pub underruns: u16,
    /// Cumulative VSYNC / TE wait timeouts.
    pub vsync_timeouts: u16,
    /// Latest touch X coordinate in panel pixels (`0` when inactive).
    pub touch_x: u16,
    /// Latest touch Y coordinate in panel pixels (`0` when inactive).
    pub touch_y: u16,
    /// Status bitmask ([`Self::FLAG_TOUCH_ACTIVE`], [`Self::FLAG_TRIPLE_BUF`],
    /// [`Self::FLAG_VSYNC_LOCKED`]).
    pub flags: u16,
}

impl DisplayMetrics {
    /// Exact deterministic little-endian wire size in bytes (`2`-byte header + `30`-byte body).
    pub const WIRE_LEN: usize = 32;
    /// Flag bit: touch controller currently reports an active touch point.
    pub const FLAG_TOUCH_ACTIVE: u16 = 1 << 0;
    /// Flag bit: display pipeline is running with triple buffering.
    pub const FLAG_TRIPLE_BUF: u16 = 1 << 1;
    /// Flag bit: display refresh is locked to hardware VSYNC / TE.
    pub const FLAG_VSYNC_LOCKED: u16 = 1 << 2;

    /// Zeroed display telemetry snapshot.
    pub const EMPTY: Self = Self {
        panel_w: 0,
        panel_h: 0,
        refresh_hz_x10: 0,
        backlight_permille: 0,
        draw_us: 0,
        commit_us: 0,
        vsync_wait_us: 0,
        underruns: 0,
        vsync_timeouts: 0,
        touch_x: 0,
        touch_y: 0,
        flags: 0,
    };

    #[inline]
    pub const fn is_touch_active(&self) -> bool {
        (self.flags & Self::FLAG_TOUCH_ACTIVE) != 0
    }

    #[inline]
    pub const fn is_triple_buf(&self) -> bool {
        (self.flags & Self::FLAG_TRIPLE_BUF) != 0
    }

    #[inline]
    pub const fn is_vsync_locked(&self) -> bool {
        (self.flags & Self::FLAG_VSYNC_LOCKED) != 0
    }

    /// Combined `draw_us + commit_us + vsync_wait_us` display pass duration in us (saturating).
    #[inline]
    pub const fn total_us(&self) -> u32 {
        self.draw_us
            .saturating_add(self.commit_us)
            .saturating_add(self.vsync_wait_us)
    }

    /// Encodes a deterministic 32-byte little-endian `DisplayMetrics` frame (`tag = 0x13`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_DISPLAY_METRICS, WIRE_VERSION]);
        out.u16_le(self.flags);
        out.u16_le(self.panel_w);
        out.u16_le(self.panel_h);
        out.u16_le(self.refresh_hz_x10);
        out.u16_le(self.backlight_permille);
        out.u32_le(self.draw_us);
        out.u32_le(self.commit_us);
        out.u32_le(self.vsync_wait_us);
        out.u16_le(self.underruns);
        out.u16_le(self.vsync_timeouts);
        out.u16_le(self.touch_x);
        out.u16_le(self.touch_y);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `DisplayMetrics` frame (`tag = 0x13`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u16_le()?;
        let panel_w = reader.u16_le()?;
        let panel_h = reader.u16_le()?;
        let refresh_hz_x10 = reader.u16_le()?;
        let backlight_permille = reader.u16_le()?;
        let draw_us = reader.u32_le()?;
        let commit_us = reader.u32_le()?;
        let vsync_wait_us = reader.u32_le()?;
        let underruns = reader.u16_le()?;
        let vsync_timeouts = reader.u16_le()?;
        let touch_x = reader.u16_le()?;
        let touch_y = reader.u16_le()?;
        if tag != TAG_DISPLAY_METRICS || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            panel_w,
            panel_h,
            refresh_hz_x10,
            backlight_permille,
            draw_us,
            commit_us,
            vsync_wait_us,
            underruns,
            vsync_timeouts,
            touch_x,
            touch_y,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float display & touch summary into `out`, e.g.
    /// `"480x800@60.0Hz BL:80.0% D:2.1 C:0.4 V:0.8ms T:(240,400)"`.
    ///
    /// Emits `"DISP:-"` when unpopulated. Returns `true` if the full summary fit without
    /// truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.panel_w == 0 && self.panel_h == 0 && self.flags == 0 && self.total_us() == 0 {
            return out.push_str("DISP:-");
        }
        let mut ok = out.push_u32(u32::from(self.panel_w));
        ok &= out.push_byte(b'x');
        ok &= out.push_u32(u32::from(self.panel_h));
        if self.refresh_hz_x10 > 0 {
            ok &= out.push_byte(b'@');
            ok &= out.push_tenths(u32::from(self.refresh_hz_x10));
            ok &= out.push_str("Hz");
        }
        if self.backlight_permille > 0 {
            ok &= out.push_str(" BL:");
            ok &= out.push_tenths(u32::from(self.backlight_permille.min(1_000)));
            ok &= out.push_byte(b'%');
        }
        if self.total_us() > 0 {
            ok &= out.push_str(" D:");
            ok &= out.push_ms_tenths(self.draw_us);
            ok &= out.push_str(" C:");
            ok &= out.push_ms_tenths(self.commit_us);
            ok &= out.push_str(" V:");
            ok &= out.push_ms_tenths(self.vsync_wait_us);
            ok &= out.push_str("ms");
        }
        if self.underruns > 0 || self.vsync_timeouts > 0 {
            ok &= out.push_str(" U:");
            ok &= out.push_u32(u32::from(self.underruns));
            ok &= out.push_byte(b'/');
            ok &= out.push_u32(u32::from(self.vsync_timeouts));
        }
        if self.is_touch_active() {
            ok &= out.push_str(" T:(");
            ok &= out.push_u32(u32::from(self.touch_x));
            ok &= out.push_byte(b',');
            ok &= out.push_u32(u32::from(self.touch_y));
            ok &= out.push_byte(b')');
        }
        ok
    }
}
