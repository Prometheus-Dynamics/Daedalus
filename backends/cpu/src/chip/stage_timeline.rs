//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` per-frame named stage timeline
//! telemetry ([`StageTimeline`], wire tag `0x0F`, `36` bytes LE) for bare-metal MCU pipelines.
//!
//! Captures up to 6 named execution stages (`StageId` + `u32` microseconds, e.g.
//! `csi / isp / det / ovl / com / vs`) in one fixed-width frame with pure-32-bit share calculation
//! and a compact zero-`core::fmt` HUD formatter.

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_STAGE_TIMELINE, WIRE_VERSION, WireError, Write};

/// Compact identifier for a named pipeline stage in [`StageTimeline`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum StageId {
    #[default]
    None = 0,
    Csi = 1,
    Isp = 2,
    Detect = 3,
    Overlay = 4,
    Commit = 5,
    Vsync = 6,
    Preprocess = 7,
    Pose = 8,
    Io = 9,
    Encode = 10,
    User0 = 11,
    User1 = 12,
}

impl StageId {
    /// Decodes a wire byte into a [`StageId`], mapping unknown codes to [`Self::None`].
    #[inline]
    pub const fn from_u8(code: u8) -> Self {
        match code {
            1 => Self::Csi,
            2 => Self::Isp,
            3 => Self::Detect,
            4 => Self::Overlay,
            5 => Self::Commit,
            6 => Self::Vsync,
            7 => Self::Preprocess,
            8 => Self::Pose,
            9 => Self::Io,
            10 => Self::Encode,
            11 => Self::User0,
            12 => Self::User1,
            _ => Self::None,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Short lowercase name used in HUDs, tables, JSON, CSV, OpenMetrics, and HTML breakdown bars.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Csi => "csi",
            Self::Isp => "isp",
            Self::Detect => "det",
            Self::Overlay => "ovl",
            Self::Commit => "com",
            Self::Vsync => "vs",
            Self::Preprocess => "pre",
            Self::Pose => "pos",
            Self::Io => "io",
            Self::Encode => "enc",
            Self::User0 => "u0",
            Self::User1 => "u1",
        }
    }

    /// Parses a lowercase or uppercase short stage name (e.g. `"csi"`, `"isp"`, `"det"`, `"ovl"`,
    /// `"com"`, `"vs"`) into a [`StageId`].
    pub fn from_name(name: &str) -> Option<Self> {
        let b = name.as_bytes();
        if b.eq_ignore_ascii_case(b"csi") {
            Some(Self::Csi)
        } else if b.eq_ignore_ascii_case(b"isp") {
            Some(Self::Isp)
        } else if b.eq_ignore_ascii_case(b"det") || b.eq_ignore_ascii_case(b"detect") {
            Some(Self::Detect)
        } else if b.eq_ignore_ascii_case(b"ovl") || b.eq_ignore_ascii_case(b"overlay") {
            Some(Self::Overlay)
        } else if b.eq_ignore_ascii_case(b"com") || b.eq_ignore_ascii_case(b"commit") {
            Some(Self::Commit)
        } else if b.eq_ignore_ascii_case(b"vs") || b.eq_ignore_ascii_case(b"vsync") {
            Some(Self::Vsync)
        } else if b.eq_ignore_ascii_case(b"pre") || b.eq_ignore_ascii_case(b"preprocess") {
            Some(Self::Preprocess)
        } else if b.eq_ignore_ascii_case(b"pos") || b.eq_ignore_ascii_case(b"pose") {
            Some(Self::Pose)
        } else if b.eq_ignore_ascii_case(b"io") {
            Some(Self::Io)
        } else if b.eq_ignore_ascii_case(b"enc") || b.eq_ignore_ascii_case(b"encode") {
            Some(Self::Encode)
        } else if b.eq_ignore_ascii_case(b"u0") {
            Some(Self::User0)
        } else if b.eq_ignore_ascii_case(b"u1") {
            Some(Self::User1)
        } else {
            None
        }
    }
}

/// One named stage timing entry in [`StageTimeline`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StageSample {
    pub id: StageId,
    pub us: u32,
}

/// Fixed-width zero-float per-frame named stage timeline snapshot (`36` bytes little-endian,
/// tag `0x0F`, `WIRE_VERSION = 1`, up to `6` named stages).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StageTimeline {
    /// Number of valid stages populated in `stage_ids[..count]` / `stage_us[..count]` (`0..=6`).
    pub count: u8,
    /// Status bitmask ([`Self::FLAG_OVERRUN`], [`Self::FLAG_TRUNCATED`]).
    pub flags: u8,
    /// Ordered stage identifiers (`0..count` active).
    pub stage_ids: [StageId; Self::MAX_STAGES],
    /// Ordered stage durations in microseconds (`0..count` active).
    pub stage_us: [u32; Self::MAX_STAGES],
}

impl StageTimeline {
    /// Maximum number of named stages carried in one wire frame.
    pub const MAX_STAGES: usize = 6;
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `32`-byte body).
    pub const WIRE_LEN: usize = 36;
    /// Status flag bit: frame exceeded its pipeline budget.
    pub const FLAG_OVERRUN: u8 = 0x01;
    /// Status flag bit: caller attempted to record more than [`Self::MAX_STAGES`] stages.
    pub const FLAG_TRUNCATED: u8 = 0x02;

    /// Empty stage timeline with zero stages.
    pub const EMPTY: Self = Self {
        count: 0,
        flags: 0,
        stage_ids: [StageId::None; Self::MAX_STAGES],
        stage_us: [0; Self::MAX_STAGES],
    };

    /// Builder helper appending `(id, us)` to the timeline. Sets [`Self::FLAG_TRUNCATED`] if full.
    #[inline]
    pub const fn with_stage(mut self, id: StageId, us: u32) -> Self {
        let idx = self.count as usize;
        if idx < Self::MAX_STAGES {
            self.stage_ids[idx] = id;
            self.stage_us[idx] = us;
            self.count += 1;
        } else {
            self.flags |= Self::FLAG_TRUNCATED;
        }
        self
    }

    /// Appends one `(id, us)` stage timing at runtime. Returns `false` and sets
    /// [`Self::FLAG_TRUNCATED`] when already at [`Self::MAX_STAGES`].
    #[inline]
    pub fn record(&mut self, id: StageId, us: u32) -> bool {
        let idx = usize::from(self.count);
        if idx < Self::MAX_STAGES {
            self.stage_ids[idx] = id;
            self.stage_us[idx] = us;
            self.count += 1;
            true
        } else {
            self.flags |= Self::FLAG_TRUNCATED;
            false
        }
    }

    /// Clears recorded stages and flags for the next frame.
    #[inline]
    pub fn clear(&mut self) {
        self.count = 0;
        self.flags = 0;
    }

    #[inline]
    pub const fn len(&self) -> usize {
        let n = self.count as usize;
        if n > Self::MAX_STAGES {
            Self::MAX_STAGES
        } else {
            n
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub const fn is_overrun(&self) -> bool {
        (self.flags & Self::FLAG_OVERRUN) != 0
    }

    #[inline]
    pub const fn is_truncated(&self) -> bool {
        (self.flags & Self::FLAG_TRUNCATED) != 0
    }

    /// Returns the stage at `idx` when `idx < self.len()`.
    #[inline]
    pub const fn stage(&self, idx: usize) -> Option<StageSample> {
        if idx < self.len() {
            Some(StageSample {
                id: self.stage_ids[idx],
                us: self.stage_us[idx],
            })
        } else {
            None
        }
    }

    /// Saturating total duration across all recorded stages in microseconds.
    #[inline]
    pub const fn total_us(&self) -> u32 {
        let n = self.len();
        let mut total = 0u32;
        let mut i = 0;
        while i < n {
            total = total.saturating_add(self.stage_us[i]);
            i += 1;
        }
        total
    }

    /// Rounded share of stage `idx` relative to [`Self::total_us`] in permille (`0..=1000`),
    /// using pure 32-bit unsigned arithmetic.
    #[inline]
    pub const fn share_permille(&self, idx: usize) -> u16 {
        if idx >= self.len() {
            return 0;
        }
        ratio_to_permille(self.stage_us[idx], self.total_us())
    }

    /// Encodes a deterministic 36-byte little-endian `StageTimeline` frame (`tag = 0x0F`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let n = self.len();
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_STAGE_TIMELINE, WIRE_VERSION, n as u8, self.flags]);
        for (i, &stage_id) in self.stage_ids.iter().enumerate() {
            let id = if i < n {
                stage_id.as_u8()
            } else {
                StageId::None.as_u8()
            };
            out.put(&[id]);
        }
        out.u16_le(0);
        for (i, &stage_us) in self.stage_us.iter().enumerate() {
            let us = if i < n { stage_us } else { 0 };
            out.u32_le(us);
        }
        out.finish()
    }

    /// Decodes a deterministic 36-byte little-endian `StageTimeline` frame (`tag = 0x0F`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let count = reader.u8()?;
        let flags = reader.u8()?;
        let mut stage_ids = [StageId::None; Self::MAX_STAGES];
        for slot in &mut stage_ids {
            *slot = StageId::from_u8(reader.u8()?);
        }
        let reserved = reader.u16_le()?;
        let mut stage_us = [0u32; Self::MAX_STAGES];
        for slot in &mut stage_us {
            *slot = reader.u32_le()?;
        }
        if tag != TAG_STAGE_TIMELINE
            || version != WIRE_VERSION
            || usize::from(count) > Self::MAX_STAGES
            || reserved != 0
        {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            count,
            flags,
            stage_ids,
            stage_us,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float stage breakdown into `out`, e.g.
    /// `"csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:1.0 TOT:14.4ms"`.
    ///
    /// Emits `"STG:-"` when empty. Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let n = self.len();
        if n == 0 {
            return out.push_str("STG:-");
        }
        let mut ok = true;
        for i in 0..n {
            if i > 0 {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str(self.stage_ids[i].as_str());
            ok &= out.push_byte(b':');
            ok &= out.push_ms_tenths(self.stage_us[i]);
        }
        ok &= out.push_str(" TOT:");
        ok &= out.push_ms_tenths(self.total_us());
        ok &= out.push_str("ms");
        ok
    }
}
