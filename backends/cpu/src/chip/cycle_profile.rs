//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` hardware cycle sub-stage profiler
//! ([`CycleProfile`], wire tag `0x11`, `72` bytes LE) for bare-metal `mcycle` / cycle-counter
//! instrumentation across up to `8` sub-stages (`relock_edge`, `decode`, `validate`, `pose`,
//! `isp`, `ovl`, `commit`, `vsync`, etc.).
//!
//! Each [`CycleEntry`] carries `{ stage_id: u8, core_id: u8, us: u32, cycles_k: u16 }` alongside
//! the active `cpu_mhz: u16`, with pure-integer cycle-to-microsecond conversion, per-stage
//! permille share helpers, and a zero-`core::fmt` HUD formatter.

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_CYCLE_PROFILE, WIRE_VERSION, WireError, Write};

/// Maximum number of sub-stage entries carried in one [`CycleProfile`] frame.
pub const MAX_CYCLE_ENTRIES: usize = 8;

/// One sub-stage timing & hardware cycle sample inside a [`CycleProfile`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CycleEntry {
    /// Sub-stage identifier ([`CycleProfile::STAGE_RELOCK_EDGE`]..=[`CycleProfile::STAGE_DMA`]
    /// or caller-defined `16..=255`).
    pub stage_id: u8,
    /// Hardware core index (`0`, `1`, ...; [`CycleProfile::CORE_ANY`] = `0xFF` when unspecified).
    pub core_id: u8,
    /// Sub-stage duration in microseconds.
    pub us: u32,
    /// Hardware cycle count in thousands of cycles (`kcycles`, saturating at `u16::MAX`).
    pub cycles_k: u16,
}

impl CycleEntry {
    /// Zeroed cycle entry.
    pub const EMPTY: Self = Self {
        stage_id: 0,
        core_id: 0,
        us: 0,
        cycles_k: 0,
    };

    /// Constructs an entry directly from a raw 32-bit cycle delta and active `cpu_mhz` using pure
    /// 32-bit integer arithmetic (zero floats, zero 64-bit division).
    #[inline]
    pub const fn from_cycles(stage_id: u8, core_id: u8, cycles: u32, cpu_mhz: u16) -> Self {
        let k = cycles.saturating_add(500) / 1_000;
        let cycles_k = if k > u16::MAX as u32 {
            u16::MAX
        } else {
            k as u16
        };
        let us = if cpu_mhz > 0 {
            cycles / (cpu_mhz as u32)
        } else {
            0
        };
        Self {
            stage_id,
            core_id,
            us,
            cycles_k,
        }
    }
}

/// Fixed-width zero-float hardware cycle sub-stage profile (`72` bytes little-endian, tag `0x11`,
/// `WIRE_VERSION = 1`) holding up to `8` [`CycleEntry`] records and the active `cpu_mhz`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CycleProfile {
    /// Active CPU frequency in MHz (`0` when unknown).
    pub cpu_mhz: u16,
    /// Number of valid entries in [`Self::entries`] (`0..=8`).
    pub count: u8,
    /// Bitflags ([`Self::FLAG_TRUNCATED`], [`Self::FLAG_MULTI_CORE`], [`Self::FLAG_OVERRUN`]).
    pub flags: u8,
    /// Populated sub-stage entries in execution order (`0..self.len()`).
    pub entries: [CycleEntry; MAX_CYCLE_ENTRIES],
}

impl CycleProfile {
    /// Maximum sub-stage entries per frame.
    pub const MAX_ENTRIES: usize = MAX_CYCLE_ENTRIES;
    /// Exact deterministic little-endian wire size in bytes (`8`-byte header + `8 * 8`-byte body).
    pub const WIRE_LEN: usize = 72;
    /// Sentinel `core_id` indicating core affinity was not recorded.
    pub const CORE_ANY: u8 = 0xFF;

    /// Flag bit: caller attempted to append more than `8` sub-stage entries.
    pub const FLAG_TRUNCATED: u8 = 0x01;
    /// Flag bit: entries span more than one distinct hardware core.
    pub const FLAG_MULTI_CORE: u8 = 0x02;
    /// Flag bit: total frame sub-stage duration overran its target budget.
    pub const FLAG_OVERRUN: u8 = 0x04;

    /// Canonical sub-stage IDs (`0..=15`; `16..=255` reserved for application-defined stages).
    pub const STAGE_NONE: u8 = 0;
    pub const STAGE_RELOCK_EDGE: u8 = 1;
    pub const STAGE_DECODE: u8 = 2;
    pub const STAGE_VALIDATE: u8 = 3;
    pub const STAGE_POSE: u8 = 4;
    pub const STAGE_ISP: u8 = 5;
    pub const STAGE_OVERLAY: u8 = 6;
    pub const STAGE_COMMIT: u8 = 7;
    pub const STAGE_VSYNC: u8 = 8;
    pub const STAGE_CSI: u8 = 9;
    pub const STAGE_THRESH: u8 = 10;
    pub const STAGE_QUAD: u8 = 11;
    pub const STAGE_PYRAMID: u8 = 12;
    pub const STAGE_CODEC: u8 = 13;
    pub const STAGE_USB: u8 = 14;
    pub const STAGE_DMA: u8 = 15;

    /// Empty cycle profile.
    pub const EMPTY: Self = Self {
        cpu_mhz: 0,
        count: 0,
        flags: 0,
        entries: [CycleEntry::EMPTY; MAX_CYCLE_ENTRIES],
    };

    /// Creates an empty profile tagged with the active `cpu_mhz`.
    #[inline]
    pub const fn new(cpu_mhz: u16) -> Self {
        Self {
            cpu_mhz,
            ..Self::EMPTY
        }
    }

    /// Canonical long stage name for JSON, OpenMetrics labels, and HTML legends.
    #[inline]
    pub const fn stage_name(stage_id: u8) -> &'static str {
        match stage_id {
            Self::STAGE_NONE => "none",
            Self::STAGE_RELOCK_EDGE => "relock_edge",
            Self::STAGE_DECODE => "decode",
            Self::STAGE_VALIDATE => "validate",
            Self::STAGE_POSE => "pose",
            Self::STAGE_ISP => "isp",
            Self::STAGE_OVERLAY => "ovl",
            Self::STAGE_COMMIT => "commit",
            Self::STAGE_VSYNC => "vsync",
            Self::STAGE_CSI => "csi",
            Self::STAGE_THRESH => "thresh",
            Self::STAGE_QUAD => "quad",
            Self::STAGE_PYRAMID => "pyr",
            Self::STAGE_CODEC => "codec",
            Self::STAGE_USB => "usb",
            Self::STAGE_DMA => "dma",
            _ => "custom",
        }
    }

    /// Compact stage label for zero-`core::fmt` HUD strings.
    #[inline]
    pub const fn stage_short(stage_id: u8) -> &'static str {
        match stage_id {
            Self::STAGE_NONE => "-",
            Self::STAGE_RELOCK_EDGE => "redge",
            Self::STAGE_DECODE => "dec",
            Self::STAGE_VALIDATE => "val",
            Self::STAGE_POSE => "pose",
            Self::STAGE_ISP => "isp",
            Self::STAGE_OVERLAY => "ovl",
            Self::STAGE_COMMIT => "com",
            Self::STAGE_VSYNC => "vs",
            Self::STAGE_CSI => "csi",
            Self::STAGE_THRESH => "thr",
            Self::STAGE_QUAD => "quad",
            Self::STAGE_PYRAMID => "pyr",
            Self::STAGE_CODEC => "cod",
            Self::STAGE_USB => "usb",
            Self::STAGE_DMA => "dma",
            _ => "s",
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        let c = self.count as usize;
        if c > MAX_CYCLE_ENTRIES {
            MAX_CYCLE_ENTRIES
        } else {
            c
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[inline]
    pub fn as_slice(&self) -> &[CycleEntry] {
        &self.entries[..self.len()]
    }

    #[inline]
    pub const fn is_truncated(&self) -> bool {
        (self.flags & Self::FLAG_TRUNCATED) != 0
    }

    #[inline]
    pub const fn is_multi_core(&self) -> bool {
        (self.flags & Self::FLAG_MULTI_CORE) != 0
    }

    #[inline]
    pub const fn is_overrun(&self) -> bool {
        (self.flags & Self::FLAG_OVERRUN) != 0
    }

    /// Appends one sub-stage entry in `const` builder style (sets [`Self::FLAG_TRUNCATED`] when
    /// already full, and auto-sets [`Self::FLAG_MULTI_CORE`] when cores differ).
    #[inline]
    pub const fn with_entry(mut self, stage_id: u8, core_id: u8, us: u32, cycles_k: u16) -> Self {
        let idx = self.count as usize;
        if idx < MAX_CYCLE_ENTRIES {
            if idx > 0
                && core_id != Self::CORE_ANY
                && self.entries[0].core_id != Self::CORE_ANY
                && core_id != self.entries[0].core_id
            {
                self.flags |= Self::FLAG_MULTI_CORE;
            }
            self.entries[idx] = CycleEntry {
                stage_id,
                core_id,
                us,
                cycles_k,
            };
            self.count += 1;
        } else {
            self.flags |= Self::FLAG_TRUNCATED;
        }
        self
    }

    /// Appends one sub-stage entry directly from a raw 32-bit `mcycle` delta using `self.cpu_mhz`.
    #[inline]
    pub const fn with_cycles(self, stage_id: u8, core_id: u8, cycles: u32) -> Self {
        let e = CycleEntry::from_cycles(stage_id, core_id, cycles, self.cpu_mhz);
        self.with_entry(e.stage_id, e.core_id, e.us, e.cycles_k)
    }

    /// Appends one entry in-place. Returns `true` if stored, `false` if truncated.
    #[inline]
    pub fn push(&mut self, entry: CycleEntry) -> bool {
        let idx = self.count as usize;
        if idx < MAX_CYCLE_ENTRIES {
            if idx > 0
                && entry.core_id != Self::CORE_ANY
                && self.entries[0].core_id != Self::CORE_ANY
                && entry.core_id != self.entries[0].core_id
            {
                self.flags |= Self::FLAG_MULTI_CORE;
            }
            self.entries[idx] = entry;
            self.count += 1;
            true
        } else {
            self.flags |= Self::FLAG_TRUNCATED;
            false
        }
    }

    /// Sum of populated sub-stage durations in microseconds (saturating).
    #[inline]
    pub const fn total_us(&self) -> u32 {
        let mut total = 0u32;
        let mut i = 0;
        let n = self.len();
        while i < n {
            total = total.saturating_add(self.entries[i].us);
            i += 1;
        }
        total
    }

    /// Sum of populated sub-stage hardware cycles in thousands of cycles (`kcycles`, saturating).
    #[inline]
    pub const fn total_cycles_k(&self) -> u32 {
        let mut total = 0u32;
        let mut i = 0;
        let n = self.len();
        while i < n {
            total = total.saturating_add(self.entries[i].cycles_k as u32);
            i += 1;
        }
        total
    }

    /// Share of `self.entries[idx].us` relative to [`Self::total_us`] in permille (`0..=1000`).
    #[inline]
    pub const fn share_permille(&self, idx: usize) -> u16 {
        if idx >= self.len() {
            return 0;
        }
        ratio_to_permille(self.entries[idx].us, self.total_us())
    }

    /// Encodes a deterministic 72-byte little-endian `CycleProfile` frame (`tag = 0x11`) into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let n = self.len();
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_CYCLE_PROFILE, WIRE_VERSION, n as u8, self.flags]);
        out.u16_le(self.cpu_mhz);
        out.u16_le(0);
        for i in 0..MAX_CYCLE_ENTRIES {
            let e = if i < n {
                self.entries[i]
            } else {
                CycleEntry::EMPTY
            };
            out.put(&[e.stage_id, e.core_id]);
            out.u16_le(e.cycles_k);
            out.u32_le(e.us);
        }
        out.finish()
    }

    /// Decodes a deterministic 72-byte little-endian `CycleProfile` frame (`tag = 0x11`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let count = reader.u8()?;
        let flags = reader.u8()?;
        let cpu_mhz = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        if tag != TAG_CYCLE_PROFILE
            || version != WIRE_VERSION
            || reserved != 0
            || usize::from(count) > MAX_CYCLE_ENTRIES
        {
            return Err(WireError);
        }
        let mut entries = [CycleEntry::EMPTY; MAX_CYCLE_ENTRIES];
        for (i, slot) in entries.iter_mut().enumerate() {
            let stage_id = reader.u8()?;
            let core_id = reader.u8()?;
            let cycles_k = reader.u16_le()?;
            let us = reader.u32_le()?;
            if i < usize::from(count) {
                *slot = CycleEntry {
                    stage_id,
                    core_id,
                    us,
                    cycles_k,
                };
            }
        }
        reader.finish()?;
        Ok(Self {
            cpu_mhz,
            count,
            flags,
            entries,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float hardware cycle summary into `out`, e.g.
    /// `"redge:18us(6k)@0 dec:42us(15k)@0 pose:35us(13k)@1 TOT:95us 360MHz"`.
    ///
    /// Emits `"CYC:-"` when empty. Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let n = self.len();
        if n == 0 {
            return out.push_str("CYC:-");
        }
        let mut ok = true;
        for i in 0..n {
            if i > 0 {
                ok &= out.push_byte(b' ');
            }
            let e = self.entries[i];
            ok &= out.push_str(Self::stage_short(e.stage_id));
            if e.stage_id > Self::STAGE_DMA {
                ok &= out.push_u32(u32::from(e.stage_id));
            }
            ok &= out.push_byte(b':');
            ok &= push_duration(out, e.us);
            if e.cycles_k > 0 {
                ok &= out.push_byte(b'(');
                ok &= out.push_u32(u32::from(e.cycles_k));
                ok &= out.push_str("k)");
            }
            if e.core_id != Self::CORE_ANY {
                ok &= out.push_byte(b'@');
                ok &= out.push_u32(u32::from(e.core_id));
            }
        }
        ok &= out.push_str(" TOT:");
        ok &= push_duration(out, self.total_us());
        if self.cpu_mhz > 0 {
            ok &= out.push_byte(b' ');
            ok &= out.push_u32(u32::from(self.cpu_mhz));
            ok &= out.push_str("MHz");
        }
        ok
    }
}

#[inline]
fn push_duration<const N: usize>(out: &mut StrBuf<N>, us: u32) -> bool {
    if us >= 1_000 {
        let a = out.push_ms_tenths(us);
        let b = out.push_str("ms");
        a && b
    } else {
        let a = out.push_u32(us);
        let b = out.push_str("us");
        a && b
    }
}
