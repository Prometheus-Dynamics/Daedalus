//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-arena memory pool profiler ([`McuMemoryPoolProfiler`]).
//!
//! Tracks up to `POOLS` distinct memory arenas (e.g. internal SRAM, external PSRAM, DMA-capable
//! buffers, scratch arenas) in lockstep rolling windows plus lifetime high-water marks:
//! - Per-pool sanitized ASCII `tag`, `capacity_bytes`, `used_bytes`, `peak_used_bytes`,
//!   `largest_free_block_bytes`, `alloc_failures`, pure-32-bit `utilization_permille` &
//!   `fragmentation_permille`, and lockstep double-buffered [`LogLinearHist`]
//!   `utilization_permille` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`),
//! - Aggregate `total_capacity_bytes`, `total_used_bytes`, `worst_pool_idx`, and non-latching
//!   [`PoolHealthVerdict`] (`Healthy | Fragmented | Exhausted`), and
//! - Zero-`core::fmt` `/v1/memory/pools` JSON via [`write_memory_pool_profiler_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_MEMORY_POOLS: usize = 4;
pub const DEFAULT_MEMORY_POOL_OCTAVES: usize = 16;
pub const DEFAULT_MEMORY_POOL_WINDOW: u32 = 120;
pub const DEFAULT_POOL_FRAG_PERMILLE: u16 = 350;
pub const DEFAULT_POOL_HIGH_UTIL_PERMILLE: u16 = 800;
pub const DEFAULT_POOL_EXHAUSTED_UTIL_PERMILLE: u16 = 950;
pub const DEFAULT_POOL_EXHAUSTED_FAILURES: u32 = 1;
pub const MEMORY_POOL_TAG_LEN: usize = 12;
pub const MEMORY_POOL_NONE: u8 = u8::MAX;

/// Non-latching multi-arena memory pool health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PoolHealthVerdict {
    #[default]
    Healthy = 0,
    Fragmented = 1,
    Exhausted = 2,
}

impl PoolHealthVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Fragmented => "fragmented",
            Self::Exhausted => "exhausted",
        }
    }
}

/// Errors returned by [`McuMemoryPoolProfiler`] pool operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MemoryPoolError {
    InvalidPoolIndex,
}

/// Configuration for [`McuMemoryPoolProfiler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryPoolConfig {
    pub fragmented_permille: u16,
    pub high_util_permille: u16,
    pub exhausted_util_permille: u16,
    pub exhausted_alloc_failures: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for MemoryPoolConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryPoolConfig {
    pub const fn new() -> Self {
        Self {
            fragmented_permille: DEFAULT_POOL_FRAG_PERMILLE,
            high_util_permille: DEFAULT_POOL_HIGH_UTIL_PERMILLE,
            exhausted_util_permille: DEFAULT_POOL_EXHAUSTED_UTIL_PERMILLE,
            exhausted_alloc_failures: DEFAULT_POOL_EXHAUSTED_FAILURES,
            window_samples: DEFAULT_MEMORY_POOL_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-pool observation fed to [`McuMemoryPoolProfiler::record_pool`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryPoolSample {
    pub pool_idx: usize,
    pub capacity_bytes: u32,
    pub used_bytes: u32,
    pub largest_free_block_bytes: u32,
    pub alloc_failures: u16,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` utilization permille summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryPoolDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl MemoryPoolDistStats {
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

/// Point-in-time snapshot of one tracked memory pool arena.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryPoolSnapshot {
    pub index: u8,
    pub enabled: bool,
    pub verdict: PoolHealthVerdict,
    pub tag: [u8; MEMORY_POOL_TAG_LEN],
    pub tag_len: u8,
    pub capacity_bytes: u32,
    pub used_bytes: u32,
    pub peak_used_bytes: u32,
    pub largest_free_block_bytes: u32,
    pub alloc_failures: u32,
    pub lifetime_alloc_failures: u32,
    pub utilization_permille: u16,
    pub fragmentation_permille: u16,
    pub utilization_stats: MemoryPoolDistStats,
}

impl MemoryPoolSnapshot {
    #[inline]
    pub fn tag_str(&self) -> &str {
        let len = (self.tag_len as usize).min(MEMORY_POOL_TAG_LEN);
        core::str::from_utf8(&self.tag[..len]).unwrap_or("pool")
    }
}

/// Complete point-in-time snapshot of [`McuMemoryPoolProfiler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryPoolProfilerSnapshot<const POOLS: usize = DEFAULT_MEMORY_POOLS> {
    pub verdict: PoolHealthVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub enabled_pools: u8,
    pub total_capacity_bytes: u32,
    pub total_used_bytes: u32,
    pub total_utilization_permille: u16,
    pub total_alloc_failures: u32,
    pub lifetime_alloc_failures: u32,
    pub worst_pool_idx: u8,
    pub worst_util_permille: u16,
    pub worst_frag_permille: u16,
    pub pools: [MemoryPoolSnapshot; POOLS],
}

impl<const POOLS: usize> MemoryPoolProfilerSnapshot<POOLS> {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_memory_pool_profiler_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolWindowStats {
    alloc_failures: u32,
    max_frag_pm: u16,
}

impl PoolWindowStats {
    const EMPTY: Self = Self {
        alloc_failures: 0,
        max_frag_pm: 0,
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolSlot<const OCTAVES: usize> {
    enabled: bool,
    tag: [u8; MEMORY_POOL_TAG_LEN],
    tag_len: u8,
    capacity_bytes: u32,
    used_bytes: u32,
    peak_used_bytes: u32,
    largest_free_block_bytes: u32,
    last_util_pm: u16,
    last_frag_pm: u16,
    active_win: PoolWindowStats,
    published_win: PoolWindowStats,
    lifetime_alloc_failures: u32,
    active_util: LogLinearHist<OCTAVES>,
    published_util: LogLinearHist<OCTAVES>,
    util_lifetime_max_pm: u32,
}

impl<const OCTAVES: usize> PoolSlot<OCTAVES> {
    const fn new(base_shift: u8) -> Self {
        let h = LogLinearHist::with_base_shift(base_shift);
        Self {
            enabled: false,
            tag: [0u8; MEMORY_POOL_TAG_LEN],
            tag_len: 0,
            capacity_bytes: 0,
            used_bytes: 0,
            peak_used_bytes: 0,
            largest_free_block_bytes: 0,
            last_util_pm: 0,
            last_frag_pm: 0,
            active_win: PoolWindowStats::EMPTY,
            published_win: PoolWindowStats::EMPTY,
            lifetime_alloc_failures: 0,
            active_util: h,
            published_util: h,
            util_lifetime_max_pm: 0,
        }
    }
}

/// Sanitizes `raw` into up to [`MEMORY_POOL_TAG_LEN`] JSON-safe ASCII bytes (`[a-z0-9_-]`).
pub const fn sanitize_memory_pool_tag(raw: &[u8]) -> ([u8; MEMORY_POOL_TAG_LEN], u8) {
    let mut out = [0u8; MEMORY_POOL_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < MEMORY_POOL_TAG_LEN {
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
        return (*b"pool\0\0\0\0\0\0\0\0", 4);
    }
    (out, len as u8)
}

const fn default_pool_tag(idx: usize) -> ([u8; MEMORY_POOL_TAG_LEN], u8) {
    let mut out = *b"pool00\0\0\0\0\0\0";
    if idx < 10 {
        out[4] = b'0' + idx as u8;
        (out, 5)
    } else {
        out[4] = b'0' + ((idx / 10) % 10) as u8;
        out[5] = b'0' + (idx % 10) as u8;
        (out, 6)
    }
}

/// Zero-alloc `#![no_std]` multi-arena memory pool profiler.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMemoryPoolProfiler<
    const POOLS: usize = DEFAULT_MEMORY_POOLS,
    const OCTAVES: usize = DEFAULT_MEMORY_POOL_OCTAVES,
> {
    cfg: MemoryPoolConfig,
    active_samples: u32,
    windows_completed: u32,
    pools: [PoolSlot<OCTAVES>; POOLS],
}

impl Default for McuMemoryPoolProfiler<DEFAULT_MEMORY_POOLS, DEFAULT_MEMORY_POOL_OCTAVES> {
    fn default() -> Self {
        Self::new(MemoryPoolConfig::default())
    }
}

impl<const POOLS: usize, const OCTAVES: usize> McuMemoryPoolProfiler<POOLS, OCTAVES> {
    pub const fn new(cfg: MemoryPoolConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            cfg,
            active_samples: 0,
            windows_completed: 0,
            pools: [PoolSlot::new(cfg.base_shift); POOLS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &MemoryPoolConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: MemoryPoolConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn register_pool(
        &mut self,
        pool_idx: usize,
        tag: &[u8],
        capacity_bytes: u32,
    ) -> Result<(), MemoryPoolError> {
        if pool_idx >= POOLS {
            return Err(MemoryPoolError::InvalidPoolIndex);
        }
        let (clean, len) = sanitize_memory_pool_tag(tag);
        let slot = &mut self.pools[pool_idx];
        slot.enabled = true;
        slot.tag = clean;
        slot.tag_len = len;
        slot.capacity_bytes = capacity_bytes;
        Ok(())
    }

    pub fn disable_pool(&mut self, pool_idx: usize) -> Result<(), MemoryPoolError> {
        if pool_idx >= POOLS {
            return Err(MemoryPoolError::InvalidPoolIndex);
        }
        self.pools[pool_idx].enabled = false;
        Ok(())
    }

    pub fn record_pool(
        &mut self,
        s: MemoryPoolSample,
    ) -> Result<PoolHealthVerdict, MemoryPoolError> {
        if s.pool_idx >= POOLS {
            return Err(MemoryPoolError::InvalidPoolIndex);
        }
        let slot = &mut self.pools[s.pool_idx];
        if !slot.enabled {
            slot.enabled = true;
            if slot.tag_len == 0 {
                let (tag, len) = default_pool_tag(s.pool_idx);
                slot.tag = tag;
                slot.tag_len = len;
            }
        }
        let cap = if s.capacity_bytes > 0 {
            s.capacity_bytes
        } else {
            slot.capacity_bytes
        };
        let used = if cap > 0 && s.used_bytes > cap {
            cap
        } else {
            s.used_bytes
        };
        let free = cap.saturating_sub(used);
        let largest_free = if s.largest_free_block_bytes > free {
            free
        } else {
            s.largest_free_block_bytes
        };
        let util_pm = permille_u32(used, cap);
        let frag_pm = pool_frag_permille(free, largest_free);

        slot.capacity_bytes = cap;
        slot.used_bytes = used;
        if used > slot.peak_used_bytes {
            slot.peak_used_bytes = used;
        }
        slot.largest_free_block_bytes = largest_free;
        slot.last_util_pm = util_pm;
        slot.last_frag_pm = frag_pm;

        let fails = u32::from(s.alloc_failures);
        slot.active_win.alloc_failures = slot.active_win.alloc_failures.saturating_add(fails);
        slot.lifetime_alloc_failures = slot.lifetime_alloc_failures.saturating_add(fails);
        if frag_pm > slot.active_win.max_frag_pm {
            slot.active_win.max_frag_pm = frag_pm;
        }
        let util_u32 = u32::from(util_pm);
        slot.active_util.record(util_u32);
        if util_u32 > slot.util_lifetime_max_pm {
            slot.util_lifetime_max_pm = util_u32;
        }

        self.active_samples = self.active_samples.saturating_add(1);
        if self.active_samples >= self.cfg.window_samples {
            self.active_samples = 0;
            for p in &mut self.pools {
                p.published_win = p.active_win;
                p.active_win = PoolWindowStats::EMPTY;
                p.published_util = p.active_util;
                p.active_util.reset();
            }
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        Ok(self.verdict())
    }

    #[inline]
    pub fn verdict(&self) -> PoolHealthVerdict {
        let use_pub = self.windows_completed > 0;
        let mut overall = PoolHealthVerdict::Healthy;
        for slot in &self.pools {
            if !slot.enabled {
                continue;
            }
            let win = if use_pub {
                slot.published_win
            } else {
                slot.active_win
            };
            let hist = if use_pub {
                &slot.published_util
            } else {
                &slot.active_util
            };
            let v = classify_pool(&self.cfg, &win, hist.count(), hist.p99_us());
            if v > overall {
                overall = v;
            }
        }
        overall
    }

    pub fn snapshot(&self) -> MemoryPoolProfilerSnapshot<POOLS> {
        let use_pub = self.windows_completed > 0;
        let mut pools_out = [MemoryPoolSnapshot::default(); POOLS];
        let mut enabled_pools = 0u8;
        let mut total_cap = 0u32;
        let mut total_used = 0u32;
        let mut total_fails = 0u32;
        let mut life_fails = 0u32;
        let mut overall = PoolHealthVerdict::Healthy;
        let mut worst_pool_idx = MEMORY_POOL_NONE;
        let mut worst_verdict = PoolHealthVerdict::Healthy;
        let mut worst_util_pm = 0u16;
        let mut worst_frag_pm = 0u16;

        for (i, slot) in self.pools.iter().enumerate() {
            let win = if use_pub {
                slot.published_win
            } else {
                slot.active_win
            };
            let hist = if use_pub {
                &slot.published_util
            } else {
                &slot.active_util
            };
            let dist = MemoryPoolDistStats::from_hist(hist, slot.util_lifetime_max_pm);
            let pv = if slot.enabled {
                classify_pool(&self.cfg, &win, dist.samples, dist.p99)
            } else {
                PoolHealthVerdict::Healthy
            };

            if slot.enabled {
                enabled_pools = enabled_pools.saturating_add(1);
                total_cap = total_cap.saturating_add(slot.capacity_bytes);
                total_used = total_used.saturating_add(slot.used_bytes);
                total_fails = total_fails.saturating_add(win.alloc_failures);
                life_fails = life_fails.saturating_add(slot.lifetime_alloc_failures);
                if pv > overall {
                    overall = pv;
                }
                if dist.samples > 0 {
                    let eff_util = if dist.p99 > 1_000 {
                        1_000
                    } else {
                        dist.p99 as u16
                    };
                    let better_worst = worst_pool_idx == MEMORY_POOL_NONE
                        || pv > worst_verdict
                        || (pv == worst_verdict && eff_util > worst_util_pm)
                        || (pv == worst_verdict
                            && eff_util == worst_util_pm
                            && win.max_frag_pm > worst_frag_pm);
                    if better_worst {
                        worst_pool_idx = i as u8;
                        worst_verdict = pv;
                        worst_util_pm = eff_util;
                        worst_frag_pm = win.max_frag_pm;
                    }
                }
            }

            pools_out[i] = MemoryPoolSnapshot {
                index: i as u8,
                enabled: slot.enabled,
                verdict: pv,
                tag: slot.tag,
                tag_len: slot.tag_len,
                capacity_bytes: slot.capacity_bytes,
                used_bytes: slot.used_bytes,
                peak_used_bytes: slot.peak_used_bytes,
                largest_free_block_bytes: slot.largest_free_block_bytes,
                alloc_failures: win.alloc_failures,
                lifetime_alloc_failures: slot.lifetime_alloc_failures,
                utilization_permille: slot.last_util_pm,
                fragmentation_permille: slot.last_frag_pm,
                utilization_stats: dist,
            };
        }

        MemoryPoolProfilerSnapshot {
            verdict: overall,
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            enabled_pools,
            total_capacity_bytes: total_cap,
            total_used_bytes: total_used,
            total_utilization_permille: permille_u32(total_used, total_cap),
            total_alloc_failures: total_fails,
            lifetime_alloc_failures: life_fails,
            worst_pool_idx,
            worst_util_permille: worst_util_pm,
            worst_frag_permille: worst_frag_pm,
            pools: pools_out,
        }
    }

    pub fn reset(&mut self) {
        let mut fresh = Self::new(self.cfg);
        for (dst, src) in fresh.pools.iter_mut().zip(self.pools.iter()) {
            dst.enabled = src.enabled;
            dst.tag = src.tag;
            dst.tag_len = src.tag_len;
            dst.capacity_bytes = src.capacity_bytes;
        }
        *self = fresh;
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_memory_pool_profiler_json(&self.snapshot(), out)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: MemoryPoolConfig) -> MemoryPoolConfig {
    cfg.fragmented_permille = clamp_pm(cfg.fragmented_permille);
    cfg.high_util_permille = clamp_pm(cfg.high_util_permille);
    cfg.exhausted_util_permille = clamp_pm(cfg.exhausted_util_permille);
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    if num >= den {
        return 1_000;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else if num <= (u32::MAX / 100) {
        let scaled = num * 100;
        let t = scaled / den;
        let r = scaled % den;
        let sub = if r <= (u32::MAX / 10) {
            (r * 10) / den
        } else {
            match ((r >> 4) * 10).checked_div(den >> 4) {
                Some(v) => v,
                None => 0,
            }
        };
        t * 10 + sub
    } else {
        match ((num >> 10) * 1_000).checked_div(den >> 10) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

/// Pure 32-bit pool fragmentation permille: `(free_bytes - largest_free_block) * 1000 / free_bytes`.
#[inline]
pub const fn pool_frag_permille(free_bytes: u32, largest_free_block_bytes: u32) -> u16 {
    if free_bytes == 0 || largest_free_block_bytes >= free_bytes {
        return 0;
    }
    permille_u32(free_bytes - largest_free_block_bytes, free_bytes)
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_pool(
    cfg: &MemoryPoolConfig,
    win: &PoolWindowStats,
    samples: u32,
    util_p99: u32,
) -> PoolHealthVerdict {
    if samples == 0 {
        return PoolHealthVerdict::Healthy;
    }
    if hits(win.alloc_failures, cfg.exhausted_alloc_failures)
        || hits(util_p99, cfg.exhausted_util_permille as u32)
    {
        return PoolHealthVerdict::Exhausted;
    }
    if hits(win.max_frag_pm as u32, cfg.fragmented_permille as u32)
        || hits(util_p99, cfg.high_util_permille as u32)
    {
        PoolHealthVerdict::Fragmented
    } else {
        PoolHealthVerdict::Healthy
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_pool_entry(w: &mut ByteWriter<'_>, p: &MemoryPoolSnapshot) -> Result<(), WebFrameError> {
    let d = &p.utilization_stats;
    let util_pm = u32::from(p.utilization_permille);
    let frag_pm = u32::from(p.fragmentation_permille);
    w.bytes(b"{\"index\":")?;
    w.u32(u32::from(p.index))?;
    w.bytes(b",\"tag\":\"")?;
    w.bytes(p.tag_str().as_bytes())?;
    w.bytes(b"\",\"verdict\":\"")?;
    w.bytes(p.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"capacity_bytes\":", p.capacity_bytes),
            (b",\"used_bytes\":", p.used_bytes),
            (b",\"peak_used_bytes\":", p.peak_used_bytes),
            (
                b",\"largest_free_block_bytes\":",
                p.largest_free_block_bytes,
            ),
            (b",\"alloc_failures\":", p.alloc_failures),
            (b",\"lifetime_alloc_failures\":", p.lifetime_alloc_failures),
            (b",\"utilization_permille\":", util_pm),
            (b",\"fragmentation_permille\":", frag_pm),
            (b",\"utilization_stats\":{\"samples\":", d.samples),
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
/// [`MemoryPoolProfilerSnapshot`] suitable for `/v1/memory/pools` (strictly omitting any `min`
/// keys).
pub fn write_memory_pool_profiler_json<const POOLS: usize>(
    snap: &MemoryPoolProfilerSnapshot<POOLS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let tot_util = u32::from(snap.total_utilization_permille);
    let w_util = u32::from(snap.worst_util_permille);
    let w_frag = u32::from(snap.worst_frag_permille);
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"enabled_pools\":", u32::from(snap.enabled_pools)),
            (b",\"total_capacity_bytes\":", snap.total_capacity_bytes),
            (b",\"total_used_bytes\":", snap.total_used_bytes),
            (b",\"total_utilization_permille\":", tot_util),
            (b",\"total_alloc_failures\":", snap.total_alloc_failures),
            (
                b",\"lifetime_alloc_failures\":",
                snap.lifetime_alloc_failures,
            ),
            (b",\"worst_pool_idx\":", u32::from(snap.worst_pool_idx)),
            (b",\"worst_util_permille\":", w_util),
            (b",\"worst_frag_permille\":", w_frag),
        ],
    )?;
    w.bytes(b",\"pools\":[")?;
    let mut first = true;
    for p in &snap.pools {
        if !p.enabled {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_pool_entry(w, p)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
