//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` pipeline stage profiler
//! ([`PipelineProfiler`] and [`StageBreakdownEntry`]) for bare-metal multi-stage pipelines.
//!
//! Combines per-stage integer `avg_us` / `max_us` / `last_us` timing with permille budget shares,
//! a compact zero-`core::fmt` HUD formatter (e.g.
//! `"CSI:0.1(0%) ISP:26.1(44%) DET:21.4(36%) HUD:11.2(19%)"`), and stacked-bar input arrays
//! ready for fixed-width RGB565 display bar renderers.

use super::metrics::{PipelineBudget, StageClock, StageMetrics};
use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;

/// Per-stage summary entry produced by [`PipelineProfiler::breakdown`] (`16` bytes, `Copy`, `Eq`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StageBreakdownEntry {
    /// Integer mean stage duration in microseconds (`0` when unmeasured).
    pub avg_us: u32,
    /// Exact maximum observed stage duration in microseconds.
    pub max_us: u32,
    /// Most recent observed stage duration in microseconds.
    pub last_us: u32,
    /// Stage share of total pipeline time in integer permille (`0..=1000`).
    pub share_permille: u16,
    /// Stage share of configured frame budget (`target_us`) in integer permille (`0..=1000`;
    /// falls back to [`Self::share_permille`] when `target_us == 0`).
    pub budget_share_permille: u16,
}

impl StageBreakdownEntry {
    /// Zeroed breakdown entry.
    pub const EMPTY: Self = Self {
        avg_us: 0,
        max_us: 0,
        last_us: 0,
        share_permille: 0,
        budget_share_permille: 0,
    };

    /// Rounded whole-percent share of total pipeline time (`0..=100`).
    #[inline]
    pub const fn share_pct(&self) -> u8 {
        ((self.share_permille as u32 + 5) / 10) as u8
    }

    /// Rounded whole-percent share of configured frame budget (`0..=100`).
    #[inline]
    pub const fn budget_share_pct(&self) -> u8 {
        ((self.budget_share_permille as u32 + 5) / 10) as u8
    }
}

/// Zero-alloc, zero-float, zero-64-bit-div per-stage pipeline profiler (`16 * STAGES + 4` bytes
/// RAM; `const fn` constructible for `static` storage).
///
/// Tracks overflow-safe integer `avg_us` (with `u32` sum halving so multi-hour runs never wrap),
/// exact `max_us`, and `last_us` for `STAGES` pipeline stages, and derives normalized permille
/// shares, zero-`core::fmt` HUD breakdowns, and RGB565 stacked-bar inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PipelineProfiler<const STAGES: usize> {
    sum_us: [u32; STAGES],
    avg_count: [u32; STAGES],
    max_us: [u32; STAGES],
    last_us: [u32; STAGES],
    target_us: u32,
}

impl<const STAGES: usize> Default for PipelineProfiler<STAGES> {
    fn default() -> Self {
        Self::new(0)
    }
}

impl<const STAGES: usize> PipelineProfiler<STAGES> {
    /// Creates an empty profiler with an optional frame budget `target_us` (`0` = budget-less,
    /// where budget shares equal total-time shares).
    pub const fn new(target_us: u32) -> Self {
        Self {
            sum_us: [0; STAGES],
            avg_count: [0; STAGES],
            max_us: [0; STAGES],
            last_us: [0; STAGES],
            target_us,
        }
    }

    /// Builds a [`PipelineProfiler`] snapshot directly from an existing [`StageMetrics`] and
    /// optional frame budget `target_us` (using each stage's `ema_us` as its mean duration).
    pub fn from_stage_metrics(metrics: &StageMetrics<STAGES>, target_us: u32) -> Self {
        let mut prof = Self::new(target_us);
        for (idx, stat) in metrics.stages().iter().enumerate() {
            if stat.count > 0 {
                prof.sum_us[idx] = stat.ema_us;
                prof.avg_count[idx] = 1;
                prof.max_us[idx] = stat.max_us;
                prof.last_us[idx] = stat.last_us;
            }
        }
        prof
    }

    /// Builds a [`PipelineProfiler`] snapshot directly from a [`PipelineBudget`] (e.g.
    /// `telemetry.budget()`).
    pub fn from_pipeline_budget(budget: &PipelineBudget<STAGES>) -> Self {
        Self::from_stage_metrics(budget.metrics(), budget.target_us())
    }

    /// Configured frame budget in microseconds (`0` if unspecified).
    #[inline]
    pub const fn target_us(&self) -> u32 {
        self.target_us
    }

    /// Updates the configured frame budget in microseconds.
    #[inline]
    pub fn set_target_us(&mut self, target_us: u32) {
        self.target_us = target_us;
    }

    /// Number of profiled stages (`STAGES`).
    #[inline]
    pub const fn stage_count(&self) -> usize {
        STAGES
    }

    /// Records one measured duration in microseconds for `stage` (`0..STAGES`). Returns `false`
    /// if `stage >= STAGES`.
    #[inline]
    pub fn record_stage(&mut self, stage: usize, duration_us: u32) -> bool {
        if stage >= STAGES {
            return false;
        }
        self.last_us[stage] = duration_us;
        if duration_us > self.max_us[stage] {
            self.max_us[stage] = duration_us;
        }
        let sum = self.sum_us[stage];
        let cnt = self.avg_count[stage];
        if cnt > 0 && (sum > u32::MAX - duration_us || cnt == u32::MAX) {
            self.sum_us[stage] = sum >> 1;
            self.avg_count[stage] = (cnt >> 1).max(1);
        }
        self.sum_us[stage] = self.sum_us[stage].saturating_add(duration_us);
        self.avg_count[stage] = self.avg_count[stage].saturating_add(1);
        true
    }

    /// Records one duration for every stage in a single call.
    #[inline]
    pub fn record_frame(&mut self, durations_us: &[u32; STAGES]) {
        for (idx, &dur) in durations_us.iter().enumerate() {
            let _ = self.record_stage(idx, dur);
        }
    }

    /// Times closure `f` with wraparound-safe [`StageClock`] timestamps and records its elapsed
    /// microseconds into `stage`.
    #[inline]
    pub fn time_stage<C: StageClock, R, F: FnOnce() -> R>(
        &mut self,
        stage: usize,
        clock: &C,
        f: F,
    ) -> R {
        let start = clock.now_us();
        let out = f();
        let elapsed = clock.now_us().wrapping_sub(start);
        let _ = self.record_stage(stage, elapsed);
        out
    }

    /// Integer mean duration in microseconds for `stage` (`0` when unmeasured or out of range).
    #[inline]
    pub const fn avg_us(&self, stage: usize) -> u32 {
        if stage >= STAGES {
            return 0;
        }
        match self.sum_us[stage].checked_div(self.avg_count[stage]) {
            Some(v) => v,
            None => 0,
        }
    }

    /// Peak observed duration in microseconds for `stage` (`0` when unmeasured or out of range).
    #[inline]
    pub const fn max_us(&self, stage: usize) -> u32 {
        if stage < STAGES {
            self.max_us[stage]
        } else {
            0
        }
    }

    /// Most recent observed duration in microseconds for `stage`.
    #[inline]
    pub const fn last_us(&self, stage: usize) -> u32 {
        if stage < STAGES {
            self.last_us[stage]
        } else {
            0
        }
    }

    /// Saturating sum of [`Self::avg_us`] across all stages.
    pub const fn total_avg_us(&self) -> u32 {
        let mut total = 0u32;
        let mut i = 0;
        while i < STAGES {
            total = total.saturating_add(self.avg_us(i));
            i += 1;
        }
        total
    }

    /// Saturating sum of [`Self::max_us`] across all stages.
    pub const fn total_max_us(&self) -> u32 {
        let mut total = 0u32;
        let mut i = 0;
        while i < STAGES {
            total = total.saturating_add(self.max_us[i]);
            i += 1;
        }
        total
    }

    /// Returns `(stage_idx, avg_us)` for the slowest stage by mean duration (`avg_us > 0`),
    /// breaking ties toward the lowest stage index.
    pub const fn bottleneck(&self) -> Option<(usize, u32)> {
        let mut best_idx = 0usize;
        let mut best_us = 0u32;
        let mut i = 0;
        while i < STAGES {
            let avg = self.avg_us(i);
            if avg > best_us {
                best_us = avg;
                best_idx = i;
            }
            i += 1;
        }
        if best_us == 0 {
            None
        } else {
            Some((best_idx, best_us))
        }
    }

    /// Computes each stage's share of [`Self::total_avg_us`] in integer permille (`0..=1000`).
    pub fn shares_permille(&self) -> [u16; STAGES] {
        let total = self.total_avg_us();
        let mut shares = [0u16; STAGES];
        if total == 0 {
            return shares;
        }
        for (idx, slot) in shares.iter_mut().enumerate() {
            *slot = ratio_to_permille(self.avg_us(idx), total);
        }
        shares
    }

    /// Computes each stage's share relative to `target_us` in integer permille (`0..=1000`),
    /// falling back to [`Self::shares_permille`] when `target_us == 0`.
    pub fn budget_shares_permille(&self) -> [u16; STAGES] {
        if self.target_us == 0 {
            return self.shares_permille();
        }
        let mut shares = [0u16; STAGES];
        for (idx, slot) in shares.iter_mut().enumerate() {
            *slot = ratio_to_permille(self.avg_us(idx), self.target_us);
        }
        shares
    }

    /// Computes the complete per-stage breakdown array (`avg_us`, `max_us`, `last_us`,
    /// `share_permille`, `budget_share_permille`).
    pub fn breakdown(&self) -> [StageBreakdownEntry; STAGES] {
        let total_shares = self.shares_permille();
        let budget_shares = self.budget_shares_permille();
        let mut out = [StageBreakdownEntry::EMPTY; STAGES];
        for (idx, entry) in out.iter_mut().enumerate() {
            *entry = StageBreakdownEntry {
                avg_us: self.avg_us(idx),
                max_us: self.max_us[idx],
                last_us: self.last_us[idx],
                share_permille: total_shares[idx],
                budget_share_permille: budget_shares[idx],
            };
        }
        out
    }

    /// Returns proportional stage weights (`[avg_us; STAGES]`) ready for stacked-bar display
    /// widgets.
    pub fn stacked_bar_weights(&self) -> [u32; STAGES] {
        let mut out = [0u32; STAGES];
        for (idx, slot) in out.iter_mut().enumerate() {
            *slot = self.avg_us(idx);
        }
        out
    }

    /// Pairs each stage's proportional duration (`avg_us`) with its RGB565 bar color for direct
    /// stacked-bar drawing (`[(weight_us, color_rgb565); STAGES]`).
    pub fn stacked_bar_segments(&self, colors_rgb565: &[u16; STAGES]) -> [(u32, u16); STAGES] {
        let mut out = [(0u32, 0u16); STAGES];
        for (idx, slot) in out.iter_mut().enumerate() {
            *slot = (self.avg_us(idx), colors_rgb565[idx]);
        }
        out
    }

    /// Pairs each stage's permille share (`0..=1000`) with its RGB565 bar color
    /// (`[(share_permille, color_rgb565); STAGES]`).
    pub fn stacked_bar_permille_segments(
        &self,
        colors_rgb565: &[u16; STAGES],
    ) -> [(u16, u16); STAGES] {
        let shares = self.shares_permille();
        let mut out = [(0u16, 0u16); STAGES];
        for (idx, slot) in out.iter_mut().enumerate() {
            *slot = (shares[idx], colors_rgb565[idx]);
        }
        out
    }

    /// Computes integer pixel widths for a horizontal stacked bar of `total_width_px` pixels,
    /// using pure 32-bit math (zero floats, zero 64-bit div).
    ///
    /// Returns all zeros when `total_width_px == 0` or no stage has non-zero `avg_us`. When
    /// non-empty, widths sum to `total_width_px` exactly by assigning rounding remainder to the
    /// dominant stage so the bar renders without trailing seam gaps.
    pub fn stacked_bar_widths(&self, total_width_px: u16) -> [u16; STAGES] {
        let mut widths = [0u16; STAGES];
        let total = self.total_avg_us();
        if total == 0 || total_width_px == 0 || STAGES == 0 {
            return widths;
        }
        let shares = self.shares_permille();
        let w_u32 = u32::from(total_width_px);
        let mut used = 0u32;
        let mut dominant_idx = 0usize;
        let mut dominant_avg = 0u32;

        for (idx, slot) in widths.iter_mut().enumerate() {
            let avg = self.avg_us(idx);
            if avg > dominant_avg {
                dominant_avg = avg;
                dominant_idx = idx;
            }
            if avg == 0 {
                continue;
            }
            let px = (u32::from(shares[idx]) * w_u32 + 500) / 1_000;
            // Ensure any non-zero stage stays visible (>= 1 px) while fitting within remaining px.
            let rem = w_u32.saturating_sub(used);
            let clamped = px.max(1).min(rem);
            *slot = clamped as u16;
            used += clamped;
        }

        if used < w_u32 {
            widths[dominant_idx] = widths[dominant_idx].saturating_add((w_u32 - used) as u16);
        }
        widths
    }

    /// Formats a compact zero-`core::fmt`, zero-float stage breakdown HUD line into `out`, e.g.
    /// `"CSI:0.5(1%) ISP:26.1(44%) DET:21.4(36%) HUD:11.2(19%)"`.
    ///
    /// Uses `labels[i]` when provided (falling back to `"S<i>"` when shorter or empty). Returns
    /// `true` if the full breakdown fit without truncation.
    pub fn format_hud<const N: usize>(&self, labels: &[&str], out: &mut StrBuf<N>) -> bool {
        self.format_hud_inner(labels, false, out)
    }

    /// Like [`Self::format_hud`], additionally including each stage's peak `max_us` in tenths of
    /// milliseconds, e.g. `"CSI:0.5/0.8(1%) ISP:26.1/29.4(44%)"`.
    pub fn format_hud_with_max<const N: usize>(
        &self,
        labels: &[&str],
        out: &mut StrBuf<N>,
    ) -> bool {
        self.format_hud_inner(labels, true, out)
    }

    fn format_hud_inner<const N: usize>(
        &self,
        labels: &[&str],
        include_max: bool,
        out: &mut StrBuf<N>,
    ) -> bool {
        let shares = self.shares_permille();
        let mut ok = true;
        for (idx, &share) in shares.iter().enumerate() {
            if idx > 0 {
                ok &= out.push_byte(b' ');
            }
            match labels.get(idx) {
                Some(label) if !label.is_empty() => ok &= out.push_str(label),
                _ => {
                    ok &= out.push_byte(b'S');
                    ok &= out.push_u32(idx as u32);
                }
            }
            ok &= out.push_byte(b':');
            ok &= out.push_ms_tenths(self.avg_us(idx));
            if include_max {
                ok &= out.push_byte(b'/');
                ok &= out.push_ms_tenths(self.max_us[idx]);
            }
            ok &= out.push_byte(b'(');
            let pct = (u32::from(share) + 5) / 10;
            ok &= out.push_u32(pct);
            ok &= out.push_str("%)");
        }
        ok
    }

    /// Clears all per-stage accumulators while keeping `target_us`.
    pub fn reset(&mut self) {
        self.sum_us = [0; STAGES];
        self.avg_count = [0; STAGES];
        self.max_us = [0; STAGES];
        self.last_us = [0; STAGES];
    }
}
