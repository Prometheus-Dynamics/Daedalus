//! Double-buffered windowed latency histogram ([`RollingLatencyHist`]) for steady, non-flickering
//! recent `AVG / P50 / P90 / P99 / MAX` telemetry on long-running bare-metal dashboards.
//!
//! Keeps two [`LatencyHist`] buffers (`active` + `published`): incoming samples accumulate into
//! `active`, and every `window_samples` frames `active` is promoted into `published` and cleared.
//! Readers observe `published` once the first window completes (and fall back to `active` before
//! then), so a single boot-time glitch automatically rolls off instead of pinning `max_us`
//! forever, while [`RollingLatencyHist::lifetime_max_us`] preserves the all-time peak separately.

use super::stats::LatencyHist;

/// Zero-alloc double-buffered windowed latency histogram (`2 * size_of::<LatencyHist<B>>() + 16`
/// bytes RAM; `const fn` constructible for `static` storage).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollingLatencyHist<const B: usize> {
    active: LatencyHist<B>,
    published: LatencyHist<B>,
    window_samples: u32,
    active_count: u32,
    windows_completed: u32,
    lifetime_max_us: u32,
}

impl<const B: usize> RollingLatencyHist<B> {
    /// Creates a rolling histogram with `1 us` base resolution (`base_shift = 0`) that swaps
    /// every `window_samples` samples (`0` clamps to `1`).
    pub const fn new(window_samples: u32) -> Self {
        Self::with_base_shift(window_samples, 0)
    }

    /// Creates a rolling histogram with `2^base_shift` microsecond base resolution that swaps
    /// every `window_samples` samples (`0` clamps to `1`).
    pub const fn with_base_shift(window_samples: u32, base_shift: u8) -> Self {
        let win = if window_samples == 0 {
            1
        } else {
            window_samples
        };
        Self {
            active: LatencyHist::with_base_shift(base_shift),
            published: LatencyHist::with_base_shift(base_shift),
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
    pub const fn current(&self) -> &LatencyHist<B> {
        if self.windows_completed > 0 {
            &self.published
        } else {
            &self.active
        }
    }

    /// Direct read-only view of the in-progress active window.
    #[inline]
    pub const fn active(&self) -> &LatencyHist<B> {
        &self.active
    }

    /// Direct read-only view of the last published window (empty until [`Self::has_published`]).
    #[inline]
    pub const fn published(&self) -> &LatencyHist<B> {
        &self.published
    }

    /// Recent window mean latency in microseconds (`0` before any sample).
    #[inline]
    pub const fn avg_us(&self) -> u32 {
        self.current().avg_us()
    }

    /// Recent window 50th-percentile latency upper bound in microseconds.
    #[inline]
    pub fn p50_us(&self) -> u32 {
        self.current().p50_us()
    }

    /// Recent window 90th-percentile latency upper bound in microseconds.
    #[inline]
    pub fn p90_us(&self) -> u32 {
        self.current().p90_us()
    }

    /// Recent window 99th-percentile latency upper bound in microseconds.
    #[inline]
    pub fn p99_us(&self) -> u32 {
        self.current().p99_us()
    }

    /// Recent window exact maximum latency in microseconds (recovers after spikes roll off).
    #[inline]
    pub const fn max_us(&self) -> u32 {
        self.current().max_us()
    }

    /// Recent window arbitrary percentile (`1..=100`) latency upper bound in microseconds.
    #[inline]
    pub fn percentile_us(&self, pct: u8) -> u32 {
        self.current().percentile_us(pct)
    }

    /// Resets both active and published windows plus lifetime peak while keeping `window_samples`
    /// and `base_shift`.
    pub fn reset(&mut self) {
        self.active.reset();
        self.published.reset();
        self.active_count = 0;
        self.windows_completed = 0;
        self.lifetime_max_us = 0;
    }
}
