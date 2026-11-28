//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-tier vision discovery-slice balance monitor ([`McuDiscoveryScheduleMonitor`]).
//!
//! Tracks up to `TIERS` discovery tiers (e.g. coarse sweep, split coarse, fine strips, fallback
//! ROI) in lockstep rolling windows plus lifetime totals:
//! - Per-tier `frames`, `novel_hits`, `clutter_rejects`, `barriers`, and lockstep double-buffered
//!   [`LogLinearHist`] `slice_us` (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly
//!   omitting `min`),
//! - Aggregate pure-32-bit `barriers_per_frame_x100`, `tier_skew_x100` (worst-tier `p99` vs
//!   fastest-tier `p50`), and `worst_tier_idx`,
//! - Non-latching [`DiscoveryScheduleVerdict`] (`Balanced | Skewed | Overloaded`), and
//! - Zero-`core::fmt` `/v1/vision/discovery` JSON via [`write_discovery_schedule_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_DISCOVERY_TIERS: usize = 4;
pub const DEFAULT_DISCOVERY_OCTAVES: usize = 16;
pub const DEFAULT_DISCOVERY_WINDOW: u32 = 120;
pub const DEFAULT_DISCOVERY_SKEWED_RATIO_X100: u32 = 250;
pub const DEFAULT_DISCOVERY_OVERLOADED_RATIO_X100: u32 = 500;
pub const DEFAULT_DISCOVERY_SKEWED_SLICE_P99_US: u32 = 4_000;
pub const DEFAULT_DISCOVERY_OVERLOADED_SLICE_P99_US: u32 = 10_000;
pub const DEFAULT_DISCOVERY_SKEWED_BARRIERS_X100: u32 = 250;
pub const DEFAULT_DISCOVERY_OVERLOADED_BARRIERS_X100: u32 = 400;
pub const DISCOVERY_TIER_TAG_LEN: usize = 12;
pub const DISCOVERY_NO_TIER: u8 = u8::MAX;

/// Non-latching multi-tier vision discovery schedule balance verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DiscoveryScheduleVerdict {
    #[default]
    Balanced = 0,
    Skewed = 1,
    Overloaded = 2,
}

impl DiscoveryScheduleVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::Skewed => "skewed",
            Self::Overloaded => "overloaded",
        }
    }
}

/// Errors returned by [`McuDiscoveryScheduleMonitor`] tier operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum DiscoveryScheduleError {
    InvalidTierIndex,
}

/// Configuration for [`McuDiscoveryScheduleMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscoveryScheduleConfig {
    pub skewed_ratio_x100: u32,
    pub overloaded_ratio_x100: u32,
    pub skewed_slice_p99_us: u32,
    pub overloaded_slice_p99_us: u32,
    pub skewed_barriers_x100: u32,
    pub overloaded_barriers_x100: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for DiscoveryScheduleConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl DiscoveryScheduleConfig {
    pub const fn new() -> Self {
        Self {
            skewed_ratio_x100: DEFAULT_DISCOVERY_SKEWED_RATIO_X100,
            overloaded_ratio_x100: DEFAULT_DISCOVERY_OVERLOADED_RATIO_X100,
            skewed_slice_p99_us: DEFAULT_DISCOVERY_SKEWED_SLICE_P99_US,
            overloaded_slice_p99_us: DEFAULT_DISCOVERY_OVERLOADED_SLICE_P99_US,
            skewed_barriers_x100: DEFAULT_DISCOVERY_SKEWED_BARRIERS_X100,
            overloaded_barriers_x100: DEFAULT_DISCOVERY_OVERLOADED_BARRIERS_X100,
            window_samples: DEFAULT_DISCOVERY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-slice observation fed to [`McuDiscoveryScheduleMonitor::record_slice`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiscoverySliceSample {
    pub tier_idx: usize,
    pub slice_us: u32,
    pub novel_hits: u16,
    pub clutter_rejects: u16,
    pub barriers: u16,
}

/// Per-tier or aggregate rolling/lifetime discovery slice counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryTierCounts {
    pub frames: u32,
    pub novel_hits: u32,
    pub clutter_rejects: u32,
    pub barriers: u32,
}

impl DiscoveryTierCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        novel_hits: 0,
        clutter_rejects: 0,
        barriers: 0,
    };

    #[inline]
    fn record(&mut self, novel_hits: u16, clutter_rejects: u16, barriers: u16) {
        self.frames = self.frames.saturating_add(1);
        self.novel_hits = self.novel_hits.saturating_add(u32::from(novel_hits));
        self.clutter_rejects = self
            .clutter_rejects
            .saturating_add(u32::from(clutter_rejects));
        self.barriers = self.barriers.saturating_add(u32::from(barriers));
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` slice latency summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl DiscoveryDistStats {
    #[inline]
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Point-in-time snapshot of one vision discovery tier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryTierSnapshot {
    pub index: u8,
    pub enabled: bool,
    pub tag: [u8; DISCOVERY_TIER_TAG_LEN],
    pub tag_len: u8,
    pub frames: u32,
    pub novel_hits: u32,
    pub clutter_rejects: u32,
    pub barriers: u32,
    pub slice_us: DiscoveryDistStats,
    pub lifetime: DiscoveryTierCounts,
}

impl DiscoveryTierSnapshot {
    #[inline]
    pub fn tag_str(&self) -> &str {
        let len = (self.tag_len as usize).min(DISCOVERY_TIER_TAG_LEN);
        core::str::from_utf8(&self.tag[..len]).unwrap_or("tier")
    }
}

/// Complete point-in-time snapshot of [`McuDiscoveryScheduleMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscoveryScheduleSnapshot<const TIERS: usize = DEFAULT_DISCOVERY_TIERS> {
    pub verdict: DiscoveryScheduleVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub enabled_tiers: u8,
    pub total_frames: u32,
    pub total_novel_hits: u32,
    pub total_clutter_rejects: u32,
    pub total_barriers: u32,
    pub barriers_per_frame_x100: u32,
    pub tier_skew_x100: u32,
    pub worst_tier_idx: u8,
    pub worst_p99_us: u32,
    pub lifetime: DiscoveryTierCounts,
    pub tiers: [DiscoveryTierSnapshot; TIERS],
}

impl<const TIERS: usize> DiscoveryScheduleSnapshot<TIERS> {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_discovery_schedule_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TierSlot<const OCTAVES: usize> {
    enabled: bool,
    tag: [u8; DISCOVERY_TIER_TAG_LEN],
    tag_len: u8,
    active: DiscoveryTierCounts,
    published: DiscoveryTierCounts,
    lifetime: DiscoveryTierCounts,
    active_hist: LogLinearHist<OCTAVES>,
    published_hist: LogLinearHist<OCTAVES>,
    lifetime_max_us: u32,
}

impl<const OCTAVES: usize> TierSlot<OCTAVES> {
    const fn new(base_shift: u8) -> Self {
        let h = LogLinearHist::with_base_shift(base_shift);
        Self {
            enabled: false,
            tag: [0u8; DISCOVERY_TIER_TAG_LEN],
            tag_len: 0,
            active: DiscoveryTierCounts::EMPTY,
            published: DiscoveryTierCounts::EMPTY,
            lifetime: DiscoveryTierCounts::EMPTY,
            active_hist: h,
            published_hist: h,
            lifetime_max_us: 0,
        }
    }
}

/// Sanitizes `raw` into up to [`DISCOVERY_TIER_TAG_LEN`] JSON-safe ASCII bytes (`[a-z0-9_-]`).
pub const fn sanitize_discovery_tier_tag(raw: &[u8]) -> ([u8; DISCOVERY_TIER_TAG_LEN], u8) {
    let mut out = [0u8; DISCOVERY_TIER_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < DISCOVERY_TIER_TAG_LEN {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else if matches!(b, b' ' | b'.' | b'/' | b':') {
            b'_'
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    if len == 0 {
        return (*b"tier\0\0\0\0\0\0\0\0", 4);
    }
    (out, len as u8)
}

const fn default_tier_tag(idx: usize) -> ([u8; DISCOVERY_TIER_TAG_LEN], u8) {
    let mut out = *b"tier00\0\0\0\0\0\0";
    if idx < 10 {
        out[4] = b'0' + idx as u8;
        (out, 5)
    } else {
        out[4] = b'0' + ((idx / 10) % 10) as u8;
        out[5] = b'0' + (idx % 10) as u8;
        (out, 6)
    }
}

/// Zero-alloc `#![no_std]` multi-tier vision discovery-slice balance monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDiscoveryScheduleMonitor<
    const TIERS: usize = DEFAULT_DISCOVERY_TIERS,
    const OCTAVES: usize = DEFAULT_DISCOVERY_OCTAVES,
> {
    cfg: DiscoveryScheduleConfig,
    windows_completed: u32,
    active_agg: DiscoveryTierCounts,
    published_agg: DiscoveryTierCounts,
    lifetime_agg: DiscoveryTierCounts,
    tiers: [TierSlot<OCTAVES>; TIERS],
}

impl Default for McuDiscoveryScheduleMonitor<DEFAULT_DISCOVERY_TIERS, DEFAULT_DISCOVERY_OCTAVES> {
    fn default() -> Self {
        Self::new(DiscoveryScheduleConfig::default())
    }
}

impl<const TIERS: usize, const OCTAVES: usize> McuDiscoveryScheduleMonitor<TIERS, OCTAVES> {
    pub const fn new(cfg: DiscoveryScheduleConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            cfg,
            windows_completed: 0,
            active_agg: DiscoveryTierCounts::EMPTY,
            published_agg: DiscoveryTierCounts::EMPTY,
            lifetime_agg: DiscoveryTierCounts::EMPTY,
            tiers: [TierSlot::new(cfg.base_shift); TIERS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &DiscoveryScheduleConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: DiscoveryScheduleConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn register_tier(
        &mut self,
        tier_idx: usize,
        tag: &[u8],
    ) -> Result<(), DiscoveryScheduleError> {
        if tier_idx >= TIERS {
            return Err(DiscoveryScheduleError::InvalidTierIndex);
        }
        let (clean, len) = sanitize_discovery_tier_tag(tag);
        let slot = &mut self.tiers[tier_idx];
        slot.enabled = true;
        slot.tag = clean;
        slot.tag_len = len;
        Ok(())
    }

    pub fn disable_tier(&mut self, tier_idx: usize) -> Result<(), DiscoveryScheduleError> {
        if tier_idx >= TIERS {
            return Err(DiscoveryScheduleError::InvalidTierIndex);
        }
        self.tiers[tier_idx].enabled = false;
        Ok(())
    }

    pub fn record_slice(
        &mut self,
        s: DiscoverySliceSample,
    ) -> Result<DiscoveryScheduleVerdict, DiscoveryScheduleError> {
        if s.tier_idx >= TIERS {
            return Err(DiscoveryScheduleError::InvalidTierIndex);
        }
        let slot = &mut self.tiers[s.tier_idx];
        if !slot.enabled {
            slot.enabled = true;
            if slot.tag_len == 0 {
                let (tag, len) = default_tier_tag(s.tier_idx);
                slot.tag = tag;
                slot.tag_len = len;
            }
        }
        slot.active
            .record(s.novel_hits, s.clutter_rejects, s.barriers);
        slot.lifetime
            .record(s.novel_hits, s.clutter_rejects, s.barriers);
        slot.active_hist.record(s.slice_us);
        if s.slice_us > slot.lifetime_max_us {
            slot.lifetime_max_us = s.slice_us;
        }

        self.active_agg
            .record(s.novel_hits, s.clutter_rejects, s.barriers);
        self.lifetime_agg
            .record(s.novel_hits, s.clutter_rejects, s.barriers);

        if self.active_agg.frames >= self.cfg.window_samples {
            self.published_agg = self.active_agg;
            self.active_agg = DiscoveryTierCounts::EMPTY;
            for t in &mut self.tiers {
                t.published = t.active;
                t.active = DiscoveryTierCounts::EMPTY;
                t.published_hist = t.active_hist;
                t.active_hist.reset();
            }
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        Ok(self.verdict())
    }

    #[inline]
    pub fn verdict(&self) -> DiscoveryScheduleVerdict {
        let agg = self.window_agg();
        let barriers_x100 = ratio_x100_u32(agg.barriers, agg.frames);
        let (_, worst_p99_us, skew_x100) = self.compute_tier_balance();
        classify_verdict(
            &self.cfg,
            agg.frames,
            worst_p99_us,
            skew_x100,
            barriers_x100,
        )
    }

    pub fn snapshot(&self) -> DiscoveryScheduleSnapshot<TIERS> {
        let use_pub = self.windows_completed > 0;
        let agg = self.window_agg();
        let barriers_x100 = ratio_x100_u32(agg.barriers, agg.frames);

        let mut tiers_out = [DiscoveryTierSnapshot::default(); TIERS];
        let mut enabled_tiers = 0u8;
        let mut worst_tier_idx = DISCOVERY_NO_TIER;
        let mut worst_p99_us = 0u32;
        let mut worst_max_us = 0u32;
        let mut fastest_p50_us = u32::MAX;
        let mut active_with_samples = 0u8;

        for (i, slot) in self.tiers.iter().enumerate() {
            if slot.enabled {
                enabled_tiers = enabled_tiers.saturating_add(1);
            }
            let wc = if use_pub { slot.published } else { slot.active };
            let hist = if use_pub {
                &slot.published_hist
            } else {
                &slot.active_hist
            };
            let dist = DiscoveryDistStats::from_hist(hist, slot.lifetime_max_us);
            if slot.enabled && dist.samples > 0 {
                active_with_samples = active_with_samples.saturating_add(1);
                if worst_tier_idx == DISCOVERY_NO_TIER
                    || dist.p99 > worst_p99_us
                    || (dist.p99 == worst_p99_us && dist.max > worst_max_us)
                {
                    worst_tier_idx = i as u8;
                    worst_p99_us = dist.p99;
                    worst_max_us = dist.max;
                }
                if dist.p50 < fastest_p50_us {
                    fastest_p50_us = dist.p50;
                }
            }
            tiers_out[i] = DiscoveryTierSnapshot {
                index: i as u8,
                enabled: slot.enabled,
                tag: slot.tag,
                tag_len: slot.tag_len,
                frames: wc.frames,
                novel_hits: wc.novel_hits,
                clutter_rejects: wc.clutter_rejects,
                barriers: wc.barriers,
                slice_us: dist,
                lifetime: slot.lifetime,
            };
        }

        let tier_skew_x100 = compute_skew_x100(active_with_samples, worst_p99_us, fastest_p50_us);
        DiscoveryScheduleSnapshot {
            verdict: classify_verdict(
                &self.cfg,
                agg.frames,
                worst_p99_us,
                tier_skew_x100,
                barriers_x100,
            ),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            enabled_tiers,
            total_frames: agg.frames,
            total_novel_hits: agg.novel_hits,
            total_clutter_rejects: agg.clutter_rejects,
            total_barriers: agg.barriers,
            barriers_per_frame_x100: barriers_x100,
            tier_skew_x100,
            worst_tier_idx,
            worst_p99_us,
            lifetime: self.lifetime_agg,
            tiers: tiers_out,
        }
    }

    pub fn reset(&mut self) {
        let mut fresh = Self::new(self.cfg);
        for (dst, src) in fresh.tiers.iter_mut().zip(self.tiers.iter()) {
            dst.enabled = src.enabled;
            dst.tag = src.tag;
            dst.tag_len = src.tag_len;
        }
        *self = fresh;
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_discovery_schedule_json(&self.snapshot(), out)
    }

    const fn window_agg(&self) -> DiscoveryTierCounts {
        if self.windows_completed > 0 {
            self.published_agg
        } else {
            self.active_agg
        }
    }

    fn compute_tier_balance(&self) -> (u8, u32, u32) {
        let use_pub = self.windows_completed > 0;
        let mut worst_tier_idx = DISCOVERY_NO_TIER;
        let mut worst_p99_us = 0u32;
        let mut worst_max_us = 0u32;
        let mut fastest_p50_us = u32::MAX;
        let mut active_with_samples = 0u8;
        for (i, slot) in self.tiers.iter().enumerate() {
            if !slot.enabled {
                continue;
            }
            let hist = if use_pub {
                &slot.published_hist
            } else {
                &slot.active_hist
            };
            if hist.count() == 0 {
                continue;
            }
            active_with_samples = active_with_samples.saturating_add(1);
            let p99 = hist.p99_us();
            let mx = hist.max_us();
            let p50 = hist.p50_us();
            if worst_tier_idx == DISCOVERY_NO_TIER
                || p99 > worst_p99_us
                || (p99 == worst_p99_us && mx > worst_max_us)
            {
                worst_tier_idx = i as u8;
                worst_p99_us = p99;
                worst_max_us = mx;
            }
            if p50 < fastest_p50_us {
                fastest_p50_us = p50;
            }
        }
        let skew = compute_skew_x100(active_with_samples, worst_p99_us, fastest_p50_us);
        (worst_tier_idx, worst_p99_us, skew)
    }
}

const fn sanitize_config(mut cfg: DiscoveryScheduleConfig) -> DiscoveryScheduleConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

/// Pure 32-bit scaled ratio (`num * 100 / den`, `0` when `den == 0`).
#[inline]
pub const fn ratio_x100_u32(num: u32, den: u32) -> u32 {
    if num == 0 {
        return 0;
    }
    if num <= (u32::MAX / 100) {
        match (num * 100).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match num.checked_div(den) {
            Some(q) => q.saturating_mul(100),
            None => 0,
        }
    }
}

const fn compute_skew_x100(active_with_samples: u8, worst_p99_us: u32, fastest_p50_us: u32) -> u32 {
    if active_with_samples == 0 {
        return 0;
    }
    if fastest_p50_us == 0 {
        if worst_p99_us == 0 {
            100
        } else {
            ratio_x100_u32(worst_p99_us, 1)
        }
    } else {
        ratio_x100_u32(worst_p99_us, fastest_p50_us)
    }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &DiscoveryScheduleConfig,
    total_frames: u32,
    worst_p99_us: u32,
    tier_skew_x100: u32,
    barriers_per_frame_x100: u32,
) -> DiscoveryScheduleVerdict {
    if total_frames == 0 {
        return DiscoveryScheduleVerdict::Balanced;
    }
    if hits(worst_p99_us, cfg.overloaded_slice_p99_us)
        || hits(tier_skew_x100, cfg.overloaded_ratio_x100)
        || hits(barriers_per_frame_x100, cfg.overloaded_barriers_x100)
    {
        return DiscoveryScheduleVerdict::Overloaded;
    }
    if hits(worst_p99_us, cfg.skewed_slice_p99_us)
        || hits(tier_skew_x100, cfg.skewed_ratio_x100)
        || hits(barriers_per_frame_x100, cfg.skewed_barriers_x100)
    {
        DiscoveryScheduleVerdict::Skewed
    } else {
        DiscoveryScheduleVerdict::Balanced
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_tier_entry(
    w: &mut ByteWriter<'_>,
    t: &DiscoveryTierSnapshot,
) -> Result<(), WebFrameError> {
    let d = &t.slice_us;
    w.bytes(b"{\"index\":")?;
    w.u32(u32::from(t.index))?;
    w.bytes(b",\"tag\":\"")?;
    w.bytes(t.tag_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"frames\":", t.frames),
            (b",\"novel_hits\":", t.novel_hits),
            (b",\"clutter_rejects\":", t.clutter_rejects),
            (b",\"barriers\":", t.barriers),
            (b",\"slice_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`DiscoveryScheduleSnapshot`] suitable for `/v1/vision/discovery` (strictly omitting any
/// `min` keys).
pub fn write_discovery_schedule_json<const TIERS: usize>(
    snap: &DiscoveryScheduleSnapshot<TIERS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let lt = &snap.lifetime;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"enabled_tiers\":", u32::from(snap.enabled_tiers)),
            (b",\"total_frames\":", snap.total_frames),
            (b",\"total_novel_hits\":", snap.total_novel_hits),
            (b",\"total_clutter_rejects\":", snap.total_clutter_rejects),
            (b",\"total_barriers\":", snap.total_barriers),
            (
                b",\"barriers_per_frame_x100\":",
                snap.barriers_per_frame_x100,
            ),
            (b",\"tier_skew_x100\":", snap.tier_skew_x100),
            (b",\"worst_tier_idx\":", u32::from(snap.worst_tier_idx)),
            (b",\"worst_p99_us\":", snap.worst_p99_us),
            (b",\"lifetime\":{\"frames\":", lt.frames),
            (b",\"novel_hits\":", lt.novel_hits),
            (b",\"clutter_rejects\":", lt.clutter_rejects),
            (b",\"barriers\":", lt.barriers),
        ],
    )?;
    w.bytes(b"},\"tiers\":[")?;
    let mut first = true;
    for t in &snap.tiers {
        if !t.enabled {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_tier_entry(w, t)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
