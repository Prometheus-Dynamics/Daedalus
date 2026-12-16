//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` frame-period jitter & deadline-miss
//! tracker ([`JitterTracker`]) for bare-metal pacing diagnostics (VSYNC, CSI, SPI, timer loops).
//!
//! Computes consecutive inter-frame period deltas `|dt_i - dt_{i-1}|` with integer EMA smoothing,
//! peak jitter tracking, deadline-miss count & streak tracking, wraparound-safe microsecond
//! timestamp ingestion, and a compact zero-`core::fmt` HUD formatter (e.g.
//! `"JIT:0.4ms PK:1.8ms MISS:0"`).

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;

/// Zero-alloc, zero-float, zero-64-bit-div consecutive frame-period jitter tracker (`48` bytes
/// RAM; `const fn` constructible for `static` storage).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JitterTracker {
    target_period_us: u32,
    tolerance_us: u32,
    last_ts_us: u32,
    last_period_us: u32,
    last_jitter_us: u32,
    ema_jitter_us: u32,
    peak_jitter_us: u32,
    deadline_misses: u32,
    miss_streak: u32,
    max_miss_streak: u32,
    samples: u32,
    ema_shift: u8,
    has_ts: bool,
}

impl Default for JitterTracker {
    fn default() -> Self {
        Self::new(0)
    }
}

impl JitterTracker {
    /// Default EMA shift (`3` -> smoothing factor `1/8`, matching `CpuLoadMeter`).
    pub const DEFAULT_EMA_SHIFT: u8 = 3;

    /// Creates a jitter tracker with expected `target_period_us` (`0` disables deadline-miss
    /// tracking), zero tolerance, and [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new(target_period_us: u32) -> Self {
        Self::with_config(target_period_us, 0, Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates a jitter tracker with `target_period_us` and `tolerance_us` slack before a period
    /// counts as a deadline miss (`period_us > target_period_us + tolerance_us`).
    pub const fn with_tolerance(target_period_us: u32, tolerance_us: u32) -> Self {
        Self::with_config(target_period_us, tolerance_us, Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates a jitter tracker with explicit `target_period_us`, `tolerance_us`, and `ema_shift`
    /// (`0..=15`; `0` = unsmoothed instantaneous jitter).
    pub const fn with_config(target_period_us: u32, tolerance_us: u32, ema_shift: u8) -> Self {
        let shift = if ema_shift > 15 { 15 } else { ema_shift };
        Self {
            target_period_us,
            tolerance_us,
            last_ts_us: 0,
            last_period_us: 0,
            last_jitter_us: 0,
            ema_jitter_us: 0,
            peak_jitter_us: 0,
            deadline_misses: 0,
            miss_streak: 0,
            max_miss_streak: 0,
            samples: 0,
            ema_shift: shift,
            has_ts: false,
        }
    }

    /// Updates `target_period_us` and `tolerance_us` at runtime (e.g. on resolution or tier
    /// switches).
    #[inline]
    pub fn set_target(&mut self, target_period_us: u32, tolerance_us: u32) {
        self.target_period_us = target_period_us;
        self.tolerance_us = tolerance_us;
    }

    /// Records one measured frame-to-frame period `period_us` and returns the consecutive jitter
    /// `|period_us - prev_period_us|` (`0` on the very first period).
    #[inline]
    pub fn record_period(&mut self, period_us: u32) -> u32 {
        if self.samples > 0 {
            let jitter = period_us.abs_diff(self.last_period_us);
            self.last_jitter_us = jitter;
            if jitter > self.peak_jitter_us {
                self.peak_jitter_us = jitter;
            }
            if self.samples == 1 || self.ema_shift == 0 {
                self.ema_jitter_us = jitter;
            } else {
                let s = u32::from(self.ema_shift);
                if jitter >= self.ema_jitter_us {
                    self.ema_jitter_us = self
                        .ema_jitter_us
                        .saturating_add((jitter - self.ema_jitter_us) >> s);
                } else {
                    self.ema_jitter_us = self
                        .ema_jitter_us
                        .saturating_sub((self.ema_jitter_us - jitter) >> s);
                }
            }
        }

        if self.target_period_us > 0 {
            let limit = self.target_period_us.saturating_add(self.tolerance_us);
            if period_us > limit {
                self.deadline_misses = self.deadline_misses.saturating_add(1);
                self.miss_streak = self.miss_streak.saturating_add(1);
                if self.miss_streak > self.max_miss_streak {
                    self.max_miss_streak = self.miss_streak;
                }
            } else {
                self.miss_streak = 0;
            }
        }

        self.last_period_us = period_us;
        self.samples = self.samples.saturating_add(1);
        self.last_jitter_us
    }

    /// Records a frame arrival timestamp `now_us` from a wrapping `u32` microsecond clock.
    ///
    /// Returns `None` on the very first call (priming the clock reference) and
    /// `Some(last_jitter_us)` on every subsequent call.
    #[inline]
    pub fn record_at_us(&mut self, now_us: u32) -> Option<u32> {
        if !self.has_ts {
            self.last_ts_us = now_us;
            self.has_ts = true;
            return None;
        }
        let dt = now_us.wrapping_sub(self.last_ts_us);
        self.last_ts_us = now_us;
        Some(self.record_period(dt))
    }

    /// Smoothed integer EMA jitter in microseconds (`0` until at least two periods are recorded).
    #[inline]
    pub const fn jitter_us(&self) -> u32 {
        self.ema_jitter_us
    }

    /// Most recent instantaneous consecutive jitter `|dt_i - dt_{i-1}|` in microseconds.
    #[inline]
    pub const fn last_jitter_us(&self) -> u32 {
        self.last_jitter_us
    }

    /// Peak observed consecutive jitter in microseconds.
    #[inline]
    pub const fn peak_jitter_us(&self) -> u32 {
        self.peak_jitter_us
    }

    /// Most recent recorded frame period in microseconds.
    #[inline]
    pub const fn last_period_us(&self) -> u32 {
        self.last_period_us
    }

    #[inline]
    pub const fn target_period_us(&self) -> u32 {
        self.target_period_us
    }

    #[inline]
    pub const fn tolerance_us(&self) -> u32 {
        self.tolerance_us
    }

    /// Total periods that exceeded `target_period_us + tolerance_us`.
    #[inline]
    pub const fn deadline_misses(&self) -> u32 {
        self.deadline_misses
    }

    /// Current ongoing streak of consecutive deadline misses (`0` after an on-time frame).
    #[inline]
    pub const fn deadline_miss_streak(&self) -> u32 {
        self.miss_streak
    }

    /// Longest consecutive deadline-miss streak observed since creation or [`Self::reset`].
    #[inline]
    pub const fn max_miss_streak(&self) -> u32 {
        self.max_miss_streak
    }

    /// Rounded deadline-miss rate in permille (`0..=1000`, where `50` = `5.0%`), or `0` when no
    /// periods have been recorded. Pure 32-bit unsigned integer math.
    #[inline]
    pub const fn miss_rate_permille(&self) -> u16 {
        ratio_to_permille(self.deadline_misses, self.samples)
    }

    /// Total number of frame periods recorded.
    #[inline]
    pub const fn samples(&self) -> u32 {
        self.samples
    }

    /// Formats a compact zero-`core::fmt`, zero-float jitter summary into `out`, e.g.
    /// `"JIT:0.4ms PK:1.8ms MISS:0"`.
    ///
    /// Returns `true` if the full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("JIT:");
        ok &= out.push_ms_tenths(self.ema_jitter_us);
        ok &= out.push_str("ms PK:");
        ok &= out.push_ms_tenths(self.peak_jitter_us);
        ok &= out.push_str("ms MISS:");
        ok &= out.push_u32(self.deadline_misses);
        ok
    }

    /// Clears all measured jitter, miss counts, and clock state while keeping `target_period_us`,
    /// `tolerance_us`, and `ema_shift`.
    pub fn reset(&mut self) {
        self.last_ts_us = 0;
        self.last_period_us = 0;
        self.last_jitter_us = 0;
        self.ema_jitter_us = 0;
        self.peak_jitter_us = 0;
        self.deadline_misses = 0;
        self.miss_streak = 0;
        self.max_miss_streak = 0;
        self.samples = 0;
        self.has_ts = false;
    }
}
