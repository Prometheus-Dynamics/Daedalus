//! Zero-alloc, zero-float, zero-64-bit-division sub-octave log2-linear latency histograms
//! ([`LogLinearHist`] and [`RollingLogLinearHist`]).
//!
//! Each power-of-two octave is split into [`SUB_BUCKETS_PER_OCTAVE`] (`8`) equal-width linear
//! sub-buckets indexed in `O(1)` via `u32::leading_zeros` and bit shifts:
//! - Octave `0`: linear `[0..8) << base_shift` (exact `1 us` bins at `base_shift = 0`).
//! - Octave `1`: linear `[8..16) << base_shift` (exact `1 us` bins at `base_shift = 0`).
//! - Octave `k >= 1`: 8 linear sub-buckets across `[8, 16) << (base_shift + k - 1)`.
//!
//! Reporting each sub-bucket's integer midpoint bounds relative quantile error to at most
//! `(step / 2) / (8 * step) = 1 / 16 = 6.25%` across the entire dynamic range while clamping
//! every reported percentile to the observed `[min_us, max_us]` interval so
//! `p50_us <= p90_us <= p99_us <= max_us` always holds.
//!
//! For `OCTAVES = 16` at `base_shift = 0`, `LogLinearHist<16>` holds 128 sub-buckets covering
//! `0 us .. 262_143 us` (`262 ms`) in `280` bytes of stack or `static` RAM.

use super::bench::BenchSummary;
use super::stats::{DeviceStats, FpsMeter, period_us_to_fps_x10};

/// Linear sub-buckets per power-of-two octave (`8` -> `<= 6.25%` midpoint quantile error).
pub const SUB_BUCKETS_PER_OCTAVE: usize = 8;

/// Maximum supported `base_shift` (`2^24 us` ~= `16.7 s`).
const MAX_BASE_SHIFT: u8 = 24;

/// Zero-alloc, zero-float, zero-64-bit-div sub-octave log2-linear microsecond latency histogram.
///
/// Tracks `avg_us`, `p50_us`, `p90_us`, `p95_us`, `p99_us`, and exact `max_us` using
/// `[[u16; 8]; OCTAVES]` counters with automatic halving on `u16` / `u32` overflow so long-running
/// firmware telemetry never wraps or saturates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogLinearHist<const OCTAVES: usize> {
    total: u32,
    min_us: u32,
    max_us: u32,
    sum_us: u32,
    avg_count: u32,
    buckets: [[u16; SUB_BUCKETS_PER_OCTAVE]; OCTAVES],
    base_shift: u8,
}

impl<const OCTAVES: usize> Default for LogLinearHist<OCTAVES> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const OCTAVES: usize> LogLinearHist<OCTAVES> {
    /// Creates an empty histogram with `1 us` base resolution (`base_shift = 0`).
    ///
    /// At `OCTAVES = 16`, covers `0 us .. 262_143 us` (`262 ms`) with exact `1 us` bins for
    /// `0..=15 us` and `<= 6.25%` midpoint quantile error everywhere above.
    pub const fn new() -> Self {
        Self::with_base_shift(0)
    }

    /// Creates an empty histogram with `2^base_shift` microsecond base resolution (clamped to
    /// `24`). For example `base_shift = 2` (`4 us` unit) with `OCTAVES = 16` covers
    /// `0 us .. 1_048_575 us` (`~1.05 s`) in `280` bytes of RAM.
    pub const fn with_base_shift(base_shift: u8) -> Self {
        let shift = if base_shift > MAX_BASE_SHIFT {
            MAX_BASE_SHIFT
        } else {
            base_shift
        };
        Self {
            total: 0,
            min_us: 0,
            max_us: 0,
            sum_us: 0,
            avg_count: 0,
            buckets: [[0; SUB_BUCKETS_PER_OCTAVE]; OCTAVES],
            base_shift: shift,
        }
    }

    /// Configured base bit shift (`2^base_shift` us unit for octave 0).
    #[inline]
    pub const fn base_shift(&self) -> u8 {
        self.base_shift
    }

    /// Total live sample weight currently stored in the histogram (halves automatically if a
    /// sub-bucket reaches `u16::MAX`).
    #[inline]
    pub const fn count(&self) -> u32 {
        self.total
    }

    /// Exact maximum sample observed in microseconds (`0` when empty).
    #[inline]
    pub const fn max_us(&self) -> u32 {
        self.max_us
    }

    /// Integer mean latency in microseconds (`0` when empty). Pure 32-bit division.
    #[inline]
    pub const fn avg_us(&self) -> u32 {
        match self.sum_us.checked_div(self.avg_count) {
            Some(v) => v,
            None => 0,
        }
    }

    /// Maps `duration_us` to `(octave, sub)` in `O(1)` using only `leading_zeros` and shifts.
    #[inline]
    pub const fn bucket_of(&self, duration_us: u32) -> (usize, usize) {
        if OCTAVES == 0 {
            return (0, 0);
        }
        let scaled = duration_us >> self.base_shift;
        if scaled < 8 {
            return (0, scaled as usize);
        }
        let msb = 31 - scaled.leading_zeros();
        let octave = (msb - 2) as usize;
        if octave >= OCTAVES {
            (OCTAVES - 1, SUB_BUCKETS_PER_OCTAVE - 1)
        } else {
            let sub = ((scaled >> (msb - 3)) & 7) as usize;
            (octave, sub)
        }
    }

    /// Inclusive lower bound in microseconds of bucket `(octave, sub)`.
    #[inline]
    pub const fn bucket_lower_us(&self, octave: usize, sub: usize) -> u32 {
        let s = if sub < SUB_BUCKETS_PER_OCTAVE {
            sub as u32
        } else {
            (SUB_BUCKETS_PER_OCTAVE - 1) as u32
        };
        if octave == 0 {
            s << self.base_shift
        } else {
            let step_shift = (self.base_shift as u32).saturating_add((octave - 1) as u32);
            if step_shift > 28 {
                u32::MAX
            } else {
                (8 + s) << step_shift
            }
        }
    }

    /// Representative integer midpoint in microseconds of bucket `(octave, sub)`.
    #[inline]
    pub const fn bucket_midpoint_us(&self, octave: usize, sub: usize) -> u32 {
        let s = if sub < SUB_BUCKETS_PER_OCTAVE {
            sub as u32
        } else {
            (SUB_BUCKETS_PER_OCTAVE - 1) as u32
        };
        if octave == 0 {
            let shift = self.base_shift as u32;
            let lo = s << shift;
            if shift == 0 {
                lo
            } else {
                lo | (1u32 << (shift - 1))
            }
        } else {
            let step_shift = (self.base_shift as u32).saturating_add((octave - 1) as u32);
            if step_shift > 28 {
                u32::MAX
            } else {
                let lo = (8 + s) << step_shift;
                if step_shift == 0 {
                    lo
                } else {
                    lo | (1u32 << (step_shift - 1))
                }
            }
        }
    }

    /// Inclusive upper bound in microseconds of bucket `(octave, sub)`.
    #[inline]
    pub const fn bucket_upper_us(&self, octave: usize, sub: usize) -> u32 {
        let s = if sub < SUB_BUCKETS_PER_OCTAVE {
            sub as u32
        } else {
            (SUB_BUCKETS_PER_OCTAVE - 1) as u32
        };
        if octave == 0 {
            let shift = self.base_shift as u32;
            let lo = s << shift;
            if shift == 0 {
                lo
            } else {
                lo | ((1u32 << shift) - 1)
            }
        } else {
            let step_shift = (self.base_shift as u32).saturating_add((octave - 1) as u32);
            if step_shift > 28 {
                u32::MAX
            } else {
                let lo = (8 + s) << step_shift;
                if step_shift == 0 {
                    lo
                } else {
                    lo | ((1u32 << step_shift) - 1)
                }
            }
        }
    }

    /// Records one latency sample in microseconds. `O(1)`, zero-alloc, overflow-resilient.
    #[inline]
    pub fn record(&mut self, duration_us: u32) {
        if OCTAVES == 0 {
            return;
        }
        if self.total == 0 {
            self.min_us = duration_us;
            self.max_us = duration_us;
        } else {
            if duration_us < self.min_us {
                self.min_us = duration_us;
            }
            if duration_us > self.max_us {
                self.max_us = duration_us;
            }
        }
        if self.avg_count > 0
            && (self.sum_us > u32::MAX - duration_us || self.avg_count == u32::MAX)
        {
            self.sum_us >>= 1;
            self.avg_count = (self.avg_count >> 1).max(1);
        }
        self.sum_us = self.sum_us.saturating_add(duration_us);
        self.avg_count = self.avg_count.saturating_add(1);

        let (octave, sub) = self.bucket_of(duration_us);
        if self.buckets[octave][sub] == u16::MAX || self.total == u32::MAX {
            self.halve();
        }
        self.buckets[octave][sub] += 1;
        self.total += 1;
    }

    fn halve(&mut self) {
        let mut sum = 0u32;
        for row in &mut self.buckets {
            for count in row {
                *count >>= 1;
                sum = sum.saturating_add(u32::from(*count));
            }
        }
        self.total = sum;
    }

    /// Merges all samples from `other` into `self` in place without heap allocation, floats, or
    /// 64-bit division, preserving quantile fidelity across dual-core, multi-window, or
    /// multi-board aggregation.
    ///
    /// When both histograms share the same `base_shift`, sub-bucket counts add directly (halving
    /// both sides identically if any sub-bucket would exceed `u16::MAX` so relative weights stay
    /// balanced). When `base_shift` differs, each non-zero sub-bucket of `other` is re-binned at
    /// its representative midpoint into `self`.
    pub fn merge(&mut self, other: &Self) {
        if OCTAVES == 0 || other.total == 0 {
            return;
        }
        if self.total == 0 && self.base_shift == other.base_shift {
            *self = *other;
            return;
        }

        if self.total == 0 {
            self.min_us = other.min_us;
            self.max_us = other.max_us;
        } else {
            if other.min_us < self.min_us {
                self.min_us = other.min_us;
            }
            if other.max_us > self.max_us {
                self.max_us = other.max_us;
            }
        }

        // Merge mean accumulators with equal-weight halving if either would overflow u32.
        let mut a_sum = self.sum_us;
        let mut a_cnt = self.avg_count;
        let mut b_sum = other.sum_us;
        let mut b_cnt = other.avg_count;
        if a_cnt > 0 && b_cnt > 0 && (a_sum > u32::MAX - b_sum || a_cnt > u32::MAX - b_cnt) {
            a_sum >>= 1;
            a_cnt = (a_cnt >> 1).max(1);
            b_sum >>= 1;
            b_cnt = (b_cnt >> 1).max(1);
        }
        self.sum_us = a_sum.saturating_add(b_sum);
        self.avg_count = a_cnt.saturating_add(b_cnt);

        if self.base_shift == other.base_shift {
            let mut needs_halve = self.total > u32::MAX - other.total;
            if !needs_halve {
                'check: for oct in 0..OCTAVES {
                    for sub in 0..SUB_BUCKETS_PER_OCTAVE {
                        if u32::from(self.buckets[oct][sub]) + u32::from(other.buckets[oct][sub])
                            > u32::from(u16::MAX)
                        {
                            needs_halve = true;
                            break 'check;
                        }
                    }
                }
            }
            let mut sum = 0u32;
            for oct in 0..OCTAVES {
                for sub in 0..SUB_BUCKETS_PER_OCTAVE {
                    let merged = if needs_halve {
                        (self.buckets[oct][sub] >> 1) + (other.buckets[oct][sub] >> 1)
                    } else {
                        self.buckets[oct][sub] + other.buckets[oct][sub]
                    };
                    self.buckets[oct][sub] = merged;
                    sum = sum.saturating_add(u32::from(merged));
                }
            }
            self.total = sum;
        } else {
            let mut incoming_shift = 0u8;
            for oct in 0..OCTAVES {
                for sub in 0..SUB_BUCKETS_PER_OCTAVE {
                    let raw = other.buckets[oct][sub];
                    if raw == 0 {
                        continue;
                    }
                    let mut c = if incoming_shift >= 16 {
                        0
                    } else {
                        raw >> incoming_shift
                    };
                    if c == 0 {
                        continue;
                    }
                    let mid = other.bucket_midpoint_us(oct, sub);
                    let (dst_oct, dst_sub) = self.bucket_of(mid);
                    while u32::from(self.buckets[dst_oct][dst_sub]) + u32::from(c)
                        > u32::from(u16::MAX)
                        || self.total > u32::MAX - u32::from(c)
                    {
                        self.halve();
                        c >>= 1;
                        incoming_shift = incoming_shift.saturating_add(1);
                        if c == 0 {
                            break;
                        }
                    }
                    self.buckets[dst_oct][dst_sub] += c;
                    self.total += u32::from(c);
                }
            }
        }
    }

    /// Returns the integer microsecond percentile estimate for `pct` (`1..=100`), clamped to
    /// `[min_us, max_us]` so `p50_us <= p90_us <= p99_us <= max_us` always holds, or `0` when
    /// empty.
    #[inline]
    pub fn percentile_us(&self, pct: u8) -> u32 {
        if OCTAVES == 0 || self.total == 0 {
            return 0;
        }
        let p = u32::from(pct.clamp(1, 100));
        let target = if self.total <= u32::MAX / 100 {
            (self.total * p).div_ceil(100)
        } else {
            (self.total / 100).saturating_mul(p).max(1)
        };
        let mut seen = 0u32;
        for (octave, row) in self.buckets.iter().enumerate() {
            for (sub, &count) in row.iter().enumerate() {
                if count == 0 {
                    continue;
                }
                seen = seen.saturating_add(u32::from(count));
                if seen >= target {
                    let is_overflow_bin =
                        octave + 1 == OCTAVES && sub + 1 == SUB_BUCKETS_PER_OCTAVE;
                    let val = if is_overflow_bin && self.max_us > self.bucket_upper_us(octave, sub)
                    {
                        self.max_us
                    } else {
                        self.bucket_midpoint_us(octave, sub).min(self.max_us)
                    };
                    return val.max(self.min_us);
                }
            }
        }
        self.max_us
    }

    /// 50th-percentile (median) latency estimate in microseconds.
    #[inline]
    pub fn p50_us(&self) -> u32 {
        self.percentile_us(50)
    }

    /// 90th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p90_us(&self) -> u32 {
        self.percentile_us(90)
    }

    /// 95th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p95_us(&self) -> u32 {
        self.percentile_us(95)
    }

    /// 99th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p99_us(&self) -> u32 {
        self.percentile_us(99)
    }

    /// Populates `fps_x10`, `avg_us`, `p50_us`, `p90_us`, `p99_us`, `max_us`, and `frame_count`
    /// into a [`DeviceStats`] frame, leaving system fields at [`DeviceStats::EMPTY`] defaults.
    pub fn to_device_stats(&self, fps: &FpsMeter) -> DeviceStats {
        DeviceStats {
            fps_x10: fps.fps_x10(),
            avg_us: self.avg_us(),
            p50_us: self.p50_us(),
            p90_us: self.p90_us(),
            p99_us: self.p99_us(),
            max_us: self.max_us(),
            frame_count: fps.frames(),
            ..DeviceStats::EMPTY
        }
    }

    /// Summarizes this histogram into a [`BenchSummary`].
    pub fn to_bench_summary(&self) -> BenchSummary {
        let avg_us = self.avg_us();
        BenchSummary {
            iters: self.count(),
            avg_us,
            p50_us: self.p50_us(),
            p90_us: self.p90_us(),
            p99_us: self.p99_us(),
            max_us: self.max_us(),
            fps_x10: period_us_to_fps_x10(avg_us),
        }
    }

    /// Clears all sub-bucket counts, `min_us`, `max_us`, `sum_us`, and `avg_count` while keeping
    /// `base_shift`.
    pub fn reset(&mut self) {
        self.total = 0;
        self.min_us = 0;
        self.max_us = 0;
        self.sum_us = 0;
        self.avg_count = 0;
        self.buckets = [[0; SUB_BUCKETS_PER_OCTAVE]; OCTAVES];
    }
}

/// Zero-alloc double-buffered windowed [`LogLinearHist`] (`2 * size_of::<LogLinearHist<OCTAVES>>() + 16`
/// bytes RAM; `const fn` constructible for `static` storage).
///
/// Incoming samples accumulate into `active` and promote cleanly to `published` every
/// `window_samples` frames, so boot-time spikes roll off recent telemetry automatically while
/// [`Self::lifetime_max_us`] preserves the all-time peak separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollingLogLinearHist<const OCTAVES: usize> {
    active: LogLinearHist<OCTAVES>,
    published: LogLinearHist<OCTAVES>,
    window_samples: u32,
    active_count: u32,
    windows_completed: u32,
    lifetime_max_us: u32,
}

impl<const OCTAVES: usize> RollingLogLinearHist<OCTAVES> {
    /// Creates a rolling log-linear histogram with `1 us` base resolution (`base_shift = 0`) that
    /// swaps every `window_samples` samples (`0` clamps to `1`).
    pub const fn new(window_samples: u32) -> Self {
        Self::with_base_shift(window_samples, 0)
    }

    /// Creates a rolling log-linear histogram with `2^base_shift` microsecond base resolution that
    /// swaps every `window_samples` samples (`0` clamps to `1`).
    pub const fn with_base_shift(window_samples: u32, base_shift: u8) -> Self {
        let win = if window_samples == 0 {
            1
        } else {
            window_samples
        };
        Self {
            active: LogLinearHist::with_base_shift(base_shift),
            published: LogLinearHist::with_base_shift(base_shift),
            window_samples: win,
            active_count: 0,
            windows_completed: 0,
            lifetime_max_us: 0,
        }
    }

    /// Configured number of samples per window (`>= 1`).
    #[inline]
    pub const fn window_samples(&self) -> u32 {
        self.window_samples
    }

    /// Updates the window length in samples (`0` clamps to `1`). Takes effect on the next
    /// [`Self::record`].
    #[inline]
    pub fn set_window_samples(&mut self, window_samples: u32) {
        self.window_samples = if window_samples == 0 {
            1
        } else {
            window_samples
        };
    }

    /// Number of samples accumulated in the in-progress active window (`0..window_samples`).
    #[inline]
    pub const fn active_count(&self) -> u32 {
        self.active_count
    }

    /// Number of full windows published since creation or [`Self::reset`].
    #[inline]
    pub const fn windows_completed(&self) -> u32 {
        self.windows_completed
    }

    /// Returns `true` once at least one full window has been published.
    #[inline]
    pub const fn has_published(&self) -> bool {
        self.windows_completed > 0
    }

    /// All-time maximum sample observed across every window since creation or [`Self::reset`].
    #[inline]
    pub const fn lifetime_max_us(&self) -> u32 {
        self.lifetime_max_us
    }

    /// Records one latency sample in microseconds. Returns `true` when this sample closes the
    /// active window and promotes it to `published`.
    #[inline]
    pub fn record(&mut self, duration_us: u32) -> bool {
        if duration_us > self.lifetime_max_us {
            self.lifetime_max_us = duration_us;
        }
        self.active.record(duration_us);
        self.active_count = self.active_count.saturating_add(1);
        if self.active_count >= self.window_samples {
            self.published = self.active;
            self.active.reset();
            self.active_count = 0;
            self.windows_completed = self.windows_completed.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Promotes the in-progress `active` window to `published` early if it contains at least one
    /// sample, then resets `active`. Returns `true` if a non-empty window was promoted.
    pub fn flush(&mut self) -> bool {
        if self.active_count == 0 {
            return false;
        }
        self.published = self.active;
        self.active.reset();
        self.active_count = 0;
        self.windows_completed = self.windows_completed.saturating_add(1);
        true
    }

    /// Returns the most recently completed window once one exists, or falls back to the active
    /// window before the first window closes so dashboards show live readings immediately.
    #[inline]
    pub const fn current(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published
        } else {
            &self.active
        }
    }

    /// Direct read-only view of the in-progress active window.
    #[inline]
    pub const fn active(&self) -> &LogLinearHist<OCTAVES> {
        &self.active
    }

    /// Direct read-only view of the last published window (empty until [`Self::has_published`]).
    #[inline]
    pub const fn published(&self) -> &LogLinearHist<OCTAVES> {
        &self.published
    }

    /// Recent window mean latency in microseconds (`0` before any sample).
    #[inline]
    pub const fn avg_us(&self) -> u32 {
        self.current().avg_us()
    }

    /// Recent window 50th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p50_us(&self) -> u32 {
        self.current().p50_us()
    }

    /// Recent window 90th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p90_us(&self) -> u32 {
        self.current().p90_us()
    }

    /// Recent window 95th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p95_us(&self) -> u32 {
        self.current().p95_us()
    }

    /// Recent window 99th-percentile latency estimate in microseconds.
    #[inline]
    pub fn p99_us(&self) -> u32 {
        self.current().p99_us()
    }

    /// Recent window maximum latency in microseconds.
    #[inline]
    pub const fn max_us(&self) -> u32 {
        self.current().max_us()
    }

    /// Recent window percentile estimate (`pct` in `1..=100`) in microseconds.
    #[inline]
    pub fn percentile_us(&self, pct: u8) -> u32 {
        self.current().percentile_us(pct)
    }

    /// Populates a [`DeviceStats`] snapshot from `fps` and [`Self::current`].
    #[inline]
    pub fn to_device_stats(&self, fps: &FpsMeter) -> DeviceStats {
        self.current().to_device_stats(fps)
    }

    /// Summarizes [`Self::current`] into a [`BenchSummary`].
    #[inline]
    pub fn to_bench_summary(&self) -> BenchSummary {
        self.current().to_bench_summary()
    }

    /// Clears both `active` and `published` windows, window counters, and `lifetime_max_us` while
    /// keeping `window_samples` and `base_shift`.
    pub fn reset(&mut self) {
        self.active.reset();
        self.published.reset();
        self.active_count = 0;
        self.windows_completed = 0;
        self.lifetime_max_us = 0;
    }
}
