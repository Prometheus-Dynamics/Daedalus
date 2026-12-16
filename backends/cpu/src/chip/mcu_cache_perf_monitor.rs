//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! L1I / L1D / external-RAM cache health & maintenance stall monitor ([`McuCachePerfMonitor`]).
//!
//! Tracks `l1i_miss_rate_permille`, `l1d_miss_rate_permille`, `writeback_count`,
//! `invalidate_count`, exact byte-accurate `sync_bytes_kib`, lockstep double-buffered
//! [`LogLinearHist`] `sync_stall_us` (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly
//! omitting `min`), non-latching [`CachePerfVerdict`] (`Warm | Thrashing | Saturated`), and
//! zero-`core::fmt` `/v1/cache/health` JSON via [`write_cache_perf_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_CACHE_PERF_OCTAVES: usize = 16;
pub const DEFAULT_CACHE_PERF_WINDOW: u32 = 120;
pub const DEFAULT_CACHE_THRASH_L1I_PERMILLE: u16 = 50;
pub const DEFAULT_CACHE_SAT_L1I_PERMILLE: u16 = 150;
pub const DEFAULT_CACHE_THRASH_L1D_PERMILLE: u16 = 80;
pub const DEFAULT_CACHE_SAT_L1D_PERMILLE: u16 = 250;
pub const DEFAULT_CACHE_THRASH_STALL_P99_US: u32 = 500;
pub const DEFAULT_CACHE_SAT_STALL_P99_US: u32 = 2_000;

/// Non-latching cache locality & maintenance stall verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CachePerfVerdict {
    #[default]
    Warm = 0,
    Thrashing = 1,
    Saturated = 2,
}

impl CachePerfVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::Thrashing => "thrashing",
            Self::Saturated => "saturated",
        }
    }
}

/// Configuration for [`McuCachePerfMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CachePerfConfig {
    pub thrash_l1i_permille: u16,
    pub sat_l1i_permille: u16,
    pub thrash_l1d_permille: u16,
    pub sat_l1d_permille: u16,
    pub thrash_stall_p99_us: u32,
    pub sat_stall_p99_us: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for CachePerfConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CachePerfConfig {
    pub const fn new() -> Self {
        Self {
            thrash_l1i_permille: DEFAULT_CACHE_THRASH_L1I_PERMILLE,
            sat_l1i_permille: DEFAULT_CACHE_SAT_L1I_PERMILLE,
            thrash_l1d_permille: DEFAULT_CACHE_THRASH_L1D_PERMILLE,
            sat_l1d_permille: DEFAULT_CACHE_SAT_L1D_PERMILLE,
            thrash_stall_p99_us: DEFAULT_CACHE_THRASH_STALL_P99_US,
            sat_stall_p99_us: DEFAULT_CACHE_SAT_STALL_P99_US,
            window_samples: DEFAULT_CACHE_PERF_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame / per-interval cache performance counter sample fed to
/// [`McuCachePerfMonitor::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CachePerfSample {
    pub l1i_accesses: u32,
    pub l1i_misses: u32,
    pub l1d_accesses: u32,
    pub l1d_misses: u32,
    pub writebacks: u16,
    pub invalidates: u16,
    pub sync_bytes: u32,
    pub sync_stall_us: u32,
}

/// Immediate per-sample evaluation returned by [`McuCachePerfMonitor::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CachePerfOutcome {
    pub l1i_miss_rate_permille: u16,
    pub l1d_miss_rate_permille: u16,
    pub sync_stall_us: u32,
    pub verdict: CachePerfVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` maintenance stall summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CacheDistStats {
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

/// Window or lifetime cache counter totals (pure 32-bit, byte-accurate KiB accumulation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CachePerfCounts {
    pub samples: u32,
    pub l1i_accesses: u32,
    pub l1i_misses: u32,
    pub l1d_accesses: u32,
    pub l1d_misses: u32,
    pub writeback_count: u32,
    pub invalidate_count: u32,
    pub sync_bytes_kib: u32,
    sync_bytes_rem: u16,
}

impl CachePerfCounts {
    pub const EMPTY: Self = Self {
        samples: 0,
        l1i_accesses: 0,
        l1i_misses: 0,
        l1d_accesses: 0,
        l1d_misses: 0,
        writeback_count: 0,
        invalidate_count: 0,
        sync_bytes_kib: 0,
        sync_bytes_rem: 0,
    };

    #[inline]
    pub const fn l1i_miss_rate_permille(&self) -> u16 {
        permille_u32(self.l1i_misses, self.l1i_accesses)
    }

    #[inline]
    pub const fn l1d_miss_rate_permille(&self) -> u16 {
        permille_u32(self.l1d_misses, self.l1d_accesses)
    }

    #[inline]
    fn record(&mut self, s: CachePerfSample) {
        let l1i_m = if s.l1i_misses > s.l1i_accesses {
            s.l1i_accesses
        } else {
            s.l1i_misses
        };
        let l1d_m = if s.l1d_misses > s.l1d_accesses {
            s.l1d_accesses
        } else {
            s.l1d_misses
        };
        self.samples = self.samples.saturating_add(1);
        self.l1i_accesses = self.l1i_accesses.saturating_add(s.l1i_accesses);
        self.l1i_misses = self.l1i_misses.saturating_add(l1i_m);
        self.l1d_accesses = self.l1d_accesses.saturating_add(s.l1d_accesses);
        self.l1d_misses = self.l1d_misses.saturating_add(l1d_m);
        self.writeback_count = self.writeback_count.saturating_add(u32::from(s.writebacks));
        self.invalidate_count = self
            .invalidate_count
            .saturating_add(u32::from(s.invalidates));
        let extra_kib = s.sync_bytes >> 10;
        let rem = u32::from(self.sync_bytes_rem) + (s.sync_bytes & 1_023);
        self.sync_bytes_kib = self
            .sync_bytes_kib
            .saturating_add(extra_kib)
            .saturating_add(rem >> 10);
        self.sync_bytes_rem = (rem & 1_023) as u16;
    }
}

/// Complete point-in-time snapshot of [`McuCachePerfMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CachePerfSnapshot {
    pub verdict: CachePerfVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub samples: u32,
    pub l1i_miss_rate_permille: u16,
    pub l1d_miss_rate_permille: u16,
    pub writeback_count: u32,
    pub invalidate_count: u32,
    pub sync_bytes_kib: u32,
    pub window: CachePerfCounts,
    pub lifetime: CachePerfCounts,
    pub sync_stall_us: CacheDistStats,
}

impl CachePerfSnapshot {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_cache_perf_health_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` L1I / L1D / external-RAM cache health & maintenance stall monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCachePerfMonitor<const OCTAVES: usize = DEFAULT_CACHE_PERF_OCTAVES> {
    cfg: CachePerfConfig,
    windows_completed: u32,
    stall_lifetime_max_us: u32,
    active_counts: CachePerfCounts,
    published_counts: CachePerfCounts,
    lifetime_counts: CachePerfCounts,
    active_stall: LogLinearHist<OCTAVES>,
    published_stall: LogLinearHist<OCTAVES>,
}

impl Default for McuCachePerfMonitor<DEFAULT_CACHE_PERF_OCTAVES> {
    fn default() -> Self {
        Self::new(CachePerfConfig::default())
    }
}

impl<const OCTAVES: usize> McuCachePerfMonitor<OCTAVES> {
    pub const fn new(cfg: CachePerfConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            windows_completed: 0,
            stall_lifetime_max_us: 0,
            active_counts: CachePerfCounts::EMPTY,
            published_counts: CachePerfCounts::EMPTY,
            lifetime_counts: CachePerfCounts::EMPTY,
            active_stall: h,
            published_stall: h,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CachePerfConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: CachePerfConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Records one cache performance sample, updates lockstep rolling windows, and returns the
    /// immediate [`CachePerfOutcome`].
    pub fn record_sample(&mut self, s: CachePerfSample) -> CachePerfOutcome {
        let l1i_m = if s.l1i_misses > s.l1i_accesses {
            s.l1i_accesses
        } else {
            s.l1i_misses
        };
        let l1d_m = if s.l1d_misses > s.l1d_accesses {
            s.l1d_accesses
        } else {
            s.l1d_misses
        };
        let l1i_pm = permille_u32(l1i_m, s.l1i_accesses);
        let l1d_pm = permille_u32(l1d_m, s.l1d_accesses);

        self.active_counts.record(s);
        self.lifetime_counts.record(s);
        self.active_stall.record(s.sync_stall_us);
        if s.sync_stall_us > self.stall_lifetime_max_us {
            self.stall_lifetime_max_us = s.sync_stall_us;
        }

        if self.active_counts.samples >= self.cfg.window_samples {
            self.published_counts = self.active_counts;
            self.active_counts = CachePerfCounts::EMPTY;
            self.published_stall = self.active_stall;
            self.active_stall.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        CachePerfOutcome {
            l1i_miss_rate_permille: l1i_pm,
            l1d_miss_rate_permille: l1d_pm,
            sync_stall_us: s.sync_stall_us,
            verdict: self.verdict(),
        }
    }

    #[inline]
    pub fn verdict(&self) -> CachePerfVerdict {
        let win = self.window_counts();
        let stall = CacheDistStats::from_hist(self.current_stall(), self.stall_lifetime_max_us);
        classify_verdict(&self.cfg, &win, &stall)
    }

    pub fn snapshot(&self) -> CachePerfSnapshot {
        let win = self.window_counts();
        let stall = CacheDistStats::from_hist(self.current_stall(), self.stall_lifetime_max_us);
        CachePerfSnapshot {
            verdict: classify_verdict(&self.cfg, &win, &stall),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            samples: win.samples,
            l1i_miss_rate_permille: win.l1i_miss_rate_permille(),
            l1d_miss_rate_permille: win.l1d_miss_rate_permille(),
            writeback_count: win.writeback_count,
            invalidate_count: win.invalidate_count,
            sync_bytes_kib: win.sync_bytes_kib,
            window: win,
            lifetime: self.lifetime_counts,
            sync_stall_us: stall,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_cache_perf_health_json(&self.snapshot(), out)
    }

    const fn window_counts(&self) -> CachePerfCounts {
        if self.windows_completed > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    const fn current_stall(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_stall
        } else {
            &self.active_stall
        }
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: CachePerfConfig) -> CachePerfConfig {
    cfg.thrash_l1i_permille = clamp_pm(cfg.thrash_l1i_permille);
    cfg.sat_l1i_permille = clamp_pm(cfg.sat_l1i_permille);
    cfg.thrash_l1d_permille = clamp_pm(cfg.thrash_l1d_permille);
    cfg.sat_l1d_permille = clamp_pm(cfg.sat_l1d_permille);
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

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &CachePerfConfig,
    win: &CachePerfCounts,
    stall: &CacheDistStats,
) -> CachePerfVerdict {
    if win.samples == 0 {
        return CachePerfVerdict::Warm;
    }
    let l1i = win.l1i_miss_rate_permille() as u32;
    let l1d = win.l1d_miss_rate_permille() as u32;
    let has_stall = stall.samples > 0;
    if hits(l1i, cfg.sat_l1i_permille as u32)
        || hits(l1d, cfg.sat_l1d_permille as u32)
        || (has_stall && hits(stall.p99, cfg.sat_stall_p99_us))
    {
        return CachePerfVerdict::Saturated;
    }
    if hits(l1i, cfg.thrash_l1i_permille as u32)
        || hits(l1d, cfg.thrash_l1d_permille as u32)
        || (has_stall && hits(stall.p99, cfg.thrash_stall_p99_us))
    {
        CachePerfVerdict::Thrashing
    } else {
        CachePerfVerdict::Warm
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_counts(w: &mut ByteWriter<'_>, c: &CachePerfCounts) -> Result<(), WebFrameError> {
    let l1i = u32::from(c.l1i_miss_rate_permille());
    let l1d = u32::from(c.l1d_miss_rate_permille());
    write_kv_u32s(
        w,
        &[
            (b"{\"samples\":", c.samples),
            (b",\"l1i_miss_rate_permille\":", l1i),
            (b",\"l1d_miss_rate_permille\":", l1d),
            (b",\"writeback_count\":", c.writeback_count),
            (b",\"invalidate_count\":", c.invalidate_count),
            (b",\"sync_bytes_kib\":", c.sync_bytes_kib),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`CachePerfSnapshot`] suitable for `/v1/cache/health` (strictly omitting any `min` keys).
pub fn write_cache_perf_health_json(
    snap: &CachePerfSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let l1i = u32::from(snap.l1i_miss_rate_permille);
    let l1d = u32::from(snap.l1d_miss_rate_permille);
    let d = &snap.sync_stall_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"samples\":", snap.samples),
            (b",\"l1i_miss_rate_permille\":", l1i),
            (b",\"l1d_miss_rate_permille\":", l1d),
            (b",\"writeback_count\":", snap.writeback_count),
            (b",\"invalidate_count\":", snap.invalidate_count),
            (b",\"sync_bytes_kib\":", snap.sync_bytes_kib),
        ],
    )?;
    w.bytes(b",\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    write_kv_u32s(
        w,
        &[
            (b",\"sync_stall_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
