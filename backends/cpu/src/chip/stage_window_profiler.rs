//! Zero-alloc, zero-float, zero-64-bit-division, zero-`core::fmt` `#![no_std]` fixed-window
//! per-stage microsecond latency profiler (`WindowStageProfiler`).
//!
//! Computes exact sliding-window `AVG / P50 / P90 / P99 / MAX` latency (strictly omitting `min`)
//! plus monotonic lifetime `max_us` per stage and for the full frame using caller-selected
//! fixed-capacity ring buffers (`[u32; WINDOW]`) and pure 32-bit integer arithmetic.

/// Fixed-window latency summary for one pipeline stage or whole frame (`AVG / P50 / P90 / P99 / MAX`,
/// strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StageWindowStats {
    /// Total samples recorded since initialization or reset.
    pub samples: u32,
    /// Number of samples currently retained in the sliding window (`0..=WINDOW`).
    pub window_count: u16,
    /// Most recent recorded duration in microseconds.
    pub last_us: u32,
    /// Integer arithmetic mean over the active sliding window in microseconds.
    pub avg_us: u32,
    /// Exact 50th percentile (median) over the active sliding window in microseconds.
    pub p50_us: u32,
    /// Exact 90th percentile over the active sliding window in microseconds.
    pub p90_us: u32,
    /// Exact 99th percentile over the active sliding window in microseconds.
    pub p99_us: u32,
    /// Exact maximum over the active sliding window in microseconds (`>= p99_us >= p90_us >= p50_us`).
    pub max_us: u32,
    /// Monotonic high-water maximum observed across all windows since reset (`>= max_us`).
    pub lifetime_max_us: u32,
}

impl StageWindowStats {
    /// Empty zeroed window summary.
    pub const EMPTY: Self = Self {
        samples: 0,
        window_count: 0,
        last_us: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
        lifetime_max_us: 0,
    };
}

/// Fixed-window sliding ring of `WINDOW` microsecond samples for a single metric channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageWindow<const WINDOW: usize> {
    ring: [u32; WINDOW],
    cursor: usize,
    filled: usize,
    total_samples: u32,
    last_us: u32,
    lifetime_max_us: u32,
}

impl<const WINDOW: usize> Default for StageWindow<WINDOW> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const WINDOW: usize> StageWindow<WINDOW> {
    /// Creates an empty sliding window (`const fn` for `static` placement).
    pub const fn new() -> Self {
        Self {
            ring: [0; WINDOW],
            cursor: 0,
            filled: 0,
            total_samples: 0,
            last_us: 0,
            lifetime_max_us: 0,
        }
    }

    /// Resets all window samples and lifetime statistics to zero.
    pub fn reset(&mut self) {
        let mut i = 0;
        while i < WINDOW {
            self.ring[i] = 0;
            i += 1;
        }
        self.cursor = 0;
        self.filled = 0;
        self.total_samples = 0;
        self.last_us = 0;
        self.lifetime_max_us = 0;
    }

    /// Records one microsecond duration into the fixed sliding window (`O(1)`, zero allocation).
    #[inline]
    pub fn record(&mut self, duration_us: u32) {
        self.last_us = duration_us;
        self.total_samples = self.total_samples.saturating_add(1);
        if duration_us > self.lifetime_max_us {
            self.lifetime_max_us = duration_us;
        }
        if WINDOW == 0 {
            return;
        }
        self.ring[self.cursor] = duration_us;
        self.cursor += 1;
        if self.cursor >= WINDOW {
            self.cursor = 0;
        }
        if self.filled < WINDOW {
            self.filled += 1;
        }
    }

    /// Total recorded samples since creation or reset.
    #[inline]
    pub const fn samples(&self) -> u32 {
        self.total_samples
    }

    /// Number of samples currently in the sliding window (`0..=WINDOW`).
    #[inline]
    pub const fn window_len(&self) -> usize {
        self.filled
    }

    /// Computes exact sliding-window `AVG / P50 / P90 / P99 / MAX` (omitting `min`) using pure
    /// 32-bit integer arithmetic and an in-place stack insertion sort.
    pub fn summary(&self) -> StageWindowStats {
        let n = self.filled;
        if n == 0 {
            return StageWindowStats {
                samples: self.total_samples,
                window_count: 0,
                last_us: self.last_us,
                avg_us: 0,
                p50_us: 0,
                p90_us: 0,
                p99_us: 0,
                max_us: self.lifetime_max_us,
                lifetime_max_us: self.lifetime_max_us,
            };
        }

        let mut sorted = [0u32; WINDOW];
        let mut i = 0;
        while i < n {
            let v = self.ring[i];
            let mut j = i;
            while j > 0 && sorted[j - 1] > v {
                sorted[j] = sorted[j - 1];
                j -= 1;
            }
            sorted[j] = v;
            i += 1;
        }

        let avg_us = mean_u32_no_u64_div(&sorted[..n]);
        let p50_us = sorted[nearest_rank_index(n, 50)];
        let p90_us = sorted[nearest_rank_index(n, 90)];
        let p99_us = sorted[nearest_rank_index(n, 99)];
        let max_us = sorted[n - 1];

        StageWindowStats {
            samples: self.total_samples,
            window_count: n.min(u16::MAX as usize) as u16,
            last_us: self.last_us,
            avg_us,
            p50_us,
            p90_us,
            p99_us,
            max_us,
            lifetime_max_us: self.lifetime_max_us.max(max_us),
        }
    }
}

/// Fixed-window per-stage and whole-frame microsecond profiler (`STAGES` stages, `WINDOW`
/// samples per channel; zero heap, zero float, zero 64-bit division, zero `core::fmt`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowStageProfiler<const STAGES: usize, const WINDOW: usize> {
    stages: [StageWindow<WINDOW>; STAGES],
    frame: StageWindow<WINDOW>,
}

impl<const STAGES: usize, const WINDOW: usize> Default for WindowStageProfiler<STAGES, WINDOW> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const STAGES: usize, const WINDOW: usize> WindowStageProfiler<STAGES, WINDOW> {
    /// Creates a zeroed profiler (`const fn` for `static` placement).
    pub const fn new() -> Self {
        Self {
            stages: [StageWindow::new(); STAGES],
            frame: StageWindow::new(),
        }
    }

    /// Clears all stage and frame windows.
    pub fn reset(&mut self) {
        let mut i = 0;
        while i < STAGES {
            self.stages[i].reset();
            i += 1;
        }
        self.frame.reset();
    }

    /// Records one measured stage duration in microseconds (`stage < STAGES`). Returns `false` if
    /// out of range.
    #[inline]
    pub fn record_stage(&mut self, stage: usize, duration_us: u32) -> bool {
        if stage >= STAGES {
            return false;
        }
        self.stages[stage].record(duration_us);
        true
    }

    /// Records one measured whole-frame duration in microseconds.
    #[inline]
    pub fn record_frame_total(&mut self, total_us: u32) {
        self.frame.record(total_us);
    }

    /// Computes exact sliding-window `AVG / P50 / P90 / P99 / MAX` for `stage` (`None` if
    /// `stage >= STAGES`).
    pub fn stage_stats(&self, stage: usize) -> Option<StageWindowStats> {
        if stage < STAGES {
            Some(self.stages[stage].summary())
        } else {
            None
        }
    }

    /// Computes exact sliding-window `AVG / P50 / P90 / P99 / MAX` across all `STAGES`.
    pub fn all_stage_stats(&self) -> [StageWindowStats; STAGES] {
        let mut out = [StageWindowStats::EMPTY; STAGES];
        let mut i = 0;
        while i < STAGES {
            out[i] = self.stages[i].summary();
            i += 1;
        }
        out
    }

    /// Computes exact sliding-window `AVG / P50 / P90 / P99 / MAX` for total frame duration.
    pub fn frame_stats(&self) -> StageWindowStats {
        self.frame.summary()
    }
}

/// Nearest-rank percentile index for `n >= 1` and `pct` in `1..=100` using pure 32-bit math.
///
/// Guarantees `0 <= idx(50) <= idx(90) <= idx(99) <= n - 1` for every `n >= 1`.
#[inline]
const fn nearest_rank_index(n: usize, pct: u32) -> usize {
    let n32 = n as u32;
    let rank = (n32.saturating_mul(pct).saturating_add(99)) / 100;
    let idx = rank.saturating_sub(1) as usize;
    if idx >= n { n - 1 } else { idx }
}

/// Exact overflow-safe integer mean of a non-empty `u32` slice using strictly 32-bit division
/// (never emits `__udivdi3` / soft-float helpers on 32-bit MCUs).
fn mean_u32_no_u64_div(values: &[u32]) -> u32 {
    let count = values.len() as u32;
    if count == 0 {
        return 0;
    }
    let mut sum: u32 = 0;
    let mut overflow = false;
    let mut i = 0;
    while i < values.len() {
        match sum.checked_add(values[i]) {
            Some(next) => sum = next,
            None => {
                overflow = true;
                break;
            }
        }
        i += 1;
    }
    if !overflow {
        return sum / count;
    }
    // Overflow-safe exact fallback using only 32-bit quotient + remainder accumulation.
    let mut q: u32 = 0;
    let mut r: u32 = 0;
    let mut k = 0;
    while k < values.len() {
        let v = values[k];
        q = q.saturating_add(v / count);
        let rem = v % count;
        if rem >= count - r {
            q = q.saturating_add(1);
            r = rem - (count - r);
        } else {
            r += rem;
        }
        k += 1;
    }
    q
}
