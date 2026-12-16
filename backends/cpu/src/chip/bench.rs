//! Zero-alloc, zero-float micro-benchmark harness ([`BenchSummary`], [`run_bench`]) for bare-metal
//! firmware using [`StageClock`] wraparound-safe microsecond timestamps and [`LatencyHist`].
//!
//! Runs `warmup` unmeasured iterations followed by `iters` timed iterations, computes first-class
//! `avg_us`, `p50_us`, `p90_us`, `p99_us`, `max_us`, and `fps_x10`, checks [`PerfTier`] ladders,
//! and formats a compact zero-`core::fmt` report line into [`StrBuf`].

use super::log_linear_hist::LogLinearHist;
use super::metrics::StageClock;
use super::stats::{LatencyHist, PerfTier, period_us_to_fps_x10};
use super::str_buf::StrBuf;

/// Default histogram base shift for [`run_bench`] (`3` -> `8 us` base resolution, covering
/// `8 us .. 262 ms` across 16 buckets in 52 B of stack RAM).
pub const DEFAULT_BENCH_BASE_SHIFT: u8 = 3;

/// Compact zero-float benchmark summary (`28` bytes, `Copy`, `Eq`) exposing first-class
/// `avg_us`, `p50_us`, `p90_us`, `p99_us`, `max_us`, and derived `fps_x10`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct BenchSummary {
    /// Number of timed iterations recorded (excluding warmup).
    pub iters: u32,
    /// Mean iteration duration in microseconds.
    pub avg_us: u32,
    /// 50th-percentile iteration upper bound in microseconds.
    pub p50_us: u32,
    /// 90th-percentile iteration upper bound in microseconds.
    pub p90_us: u32,
    /// 99th-percentile iteration upper bound in microseconds.
    pub p99_us: u32,
    /// Exact maximum observed iteration duration in microseconds.
    pub max_us: u32,
    /// Sustained throughput in tenths of FPS derived from [`Self::avg_us`].
    pub fps_x10: u32,
}

impl BenchSummary {
    /// Empty benchmark summary with all fields zeroed.
    pub const EMPTY: Self = Self {
        iters: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
        fps_x10: 0,
    };

    /// Summarizes any populated [`LatencyHist`] into a [`BenchSummary`].
    pub fn from_hist<const B: usize>(hist: &LatencyHist<B>) -> Self {
        let avg_us = hist.avg_us();
        Self {
            iters: hist.count(),
            avg_us,
            p50_us: hist.p50_us(),
            p90_us: hist.p90_us(),
            p99_us: hist.p99_us(),
            max_us: hist.max_us(),
            fps_x10: period_us_to_fps_x10(avg_us),
        }
    }

    /// Summarizes any populated [`LogLinearHist`] into a [`BenchSummary`].
    pub fn from_log_linear<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>) -> Self {
        hist.to_bench_summary()
    }

    /// Returns the highest-FPS [`PerfTier`] in `tiers` matching `(width, height)` met by this
    /// benchmark's mean iteration duration ([`Self::avg_us`]).
    #[inline]
    pub fn highest_met(&self, tiers: &[PerfTier], width: u16, height: u16) -> Option<PerfTier> {
        PerfTier::highest_met(tiers, width, height, self.avg_us)
    }

    /// Returns the highest-FPS [`PerfTier`] in `tiers` matching `(width, height)` met by this
    /// benchmark's 90th-percentile duration ([`Self::p90_us`]).
    #[inline]
    pub fn highest_met_p90(&self, tiers: &[PerfTier], width: u16, height: u16) -> Option<PerfTier> {
        PerfTier::highest_met(tiers, width, height, self.p90_us)
    }

    /// Returns the highest-FPS [`PerfTier`] in `tiers` matching `(width, height)` met by this
    /// benchmark's 99th-percentile duration ([`Self::p99_us`]).
    #[inline]
    pub fn highest_met_p99(&self, tiers: &[PerfTier], width: u16, height: u16) -> Option<PerfTier> {
        PerfTier::highest_met(tiers, width, height, self.p99_us)
    }

    /// Formats a compact zero-`core::fmt`, zero-float report line into `out`, e.g.
    /// `"kernel: 60.0 FPS AVG:16.7 P50:16.4 P90:16.4 P99:32.8 MAX:19.0ms (n=60)"`.
    ///
    /// Omits the `"<label>: "` prefix when `label` is empty. Returns `true` if the full line fit
    /// without truncation.
    pub fn format_report<const N: usize>(&self, label: &str, out: &mut StrBuf<N>) -> bool {
        let mut ok = true;
        if !label.is_empty() {
            ok &= out.push_str(label);
            ok &= out.push_str(": ");
        }
        ok &= out.push_tenths(self.fps_x10);
        ok &= out.push_str(" FPS AVG:");
        ok &= out.push_ms_tenths(self.avg_us);
        ok &= out.push_str(" P50:");
        ok &= out.push_ms_tenths(self.p50_us);
        ok &= out.push_str(" P90:");
        ok &= out.push_ms_tenths(self.p90_us);
        ok &= out.push_str(" P99:");
        ok &= out.push_ms_tenths(self.p99_us);
        ok &= out.push_str(" MAX:");
        ok &= out.push_ms_tenths(self.max_us);
        ok &= out.push_str("ms (n=");
        ok &= out.push_u32(self.iters);
        ok &= out.push_byte(b')');
        ok
    }
}

/// Runs `warmup` unmeasured calls to `f` followed by `iters` timed calls using `clock`,
/// accumulating wraparound-safe microsecond durations into a stack [`LatencyHist<16>`] at
/// [`DEFAULT_BENCH_BASE_SHIFT`] (`8 us .. 262 ms`) and returning a [`BenchSummary`].
///
/// Zero heap allocations, zero floats, zero 64-bit division.
#[inline]
pub fn run_bench<C: StageClock, F: FnMut()>(
    clock: &C,
    warmup: u32,
    iters: u32,
    f: F,
) -> BenchSummary {
    run_bench_with_shift(clock, DEFAULT_BENCH_BASE_SHIFT, warmup, iters, f)
}

/// Like [`run_bench`], with an explicit histogram `base_shift` (`2^base_shift` us resolution;
/// e.g. `0` for `1 us .. 32.8 ms` or `4` for `16 us .. 524 ms`).
pub fn run_bench_with_shift<C: StageClock, F: FnMut()>(
    clock: &C,
    base_shift: u8,
    warmup: u32,
    iters: u32,
    mut f: F,
) -> BenchSummary {
    for _ in 0..warmup {
        f();
    }
    let mut hist = LatencyHist::<16>::with_base_shift(base_shift);
    for _ in 0..iters {
        let start = clock.now_us();
        f();
        let elapsed = clock.now_us().wrapping_sub(start);
        hist.record(elapsed);
    }
    BenchSummary::from_hist(&hist)
}
