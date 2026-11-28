//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! dual-core MCU load balance, peer-starvation, and parallel efficiency monitor
//! ([`McuDualCoreBalanceMonitor`]).
//!
//! Tracks per-frame active microsecond loads `(core0_active_us, core1_active_us)` against
//! `frame_period_us` over double-buffered rolling windows: computes pure-32-bit per-core
//! utilization permille, `imbalance_permille = |c0 - c1| * 1000 / max(c0, c1, 1)`,
//! `parallel_efficiency_permille = (c0 + c1) * 500 / max(c0, c1, 1)` (`1000` = 50/50 split,
//! `500` = single-core), rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly
//! omitting `min`) via [`RollingLogLinearHist`] for `core0_permille`, `core1_permille`, and
//! `imbalance_permille`, counts `saturated_core0_frames`, `saturated_core1_frames`, and
//! `starved_peer_frames` (one core `>= 700` permille while the other `< 350` permille),
//! classifies non-latching [`CoreBalanceHealth`] (`Balanced | Skewed | Starved | Saturated`),
//! and exports compact zero-`core::fmt` JSON via [`write_core_balance_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_CORE_BALANCE_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_CORE_BALANCE_WINDOW: u32 = 120;
/// Default per-core utilization permille (`>=`) counted as saturated (`90.0%`).
pub const DEFAULT_CORE_SATURATED_PERMILLE: u16 = 900;
/// Default busy-core utilization floor (`>=`) for peer starvation detection (`70.0%`).
pub const DEFAULT_CORE_STARVE_BUSY_PERMILLE: u16 = 700;
/// Default peer-core utilization ceiling (`<`) for peer starvation detection (`35.0%`).
pub const DEFAULT_CORE_STARVE_IDLE_PERMILLE: u16 = 350;
/// Default imbalance permille (`>=`) counted as skewed (`35.0%`).
pub const DEFAULT_CORE_SKEWED_IMBALANCE_PERMILLE: u16 = 350;
/// Default window fraction permille of saturated frames triggering [`CoreBalanceHealth::Saturated`].
pub const DEFAULT_CORE_SATURATED_WINDOW_PERMILLE: u16 = 100;
/// Default window fraction permille of starved frames triggering [`CoreBalanceHealth::Starved`].
pub const DEFAULT_CORE_STARVED_WINDOW_PERMILLE: u16 = 200;
/// Default window fraction permille of skewed frames triggering [`CoreBalanceHealth::Skewed`].
pub const DEFAULT_CORE_SKEWED_WINDOW_PERMILLE: u16 = 250;

/// Non-latching dual-core load balance health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CoreBalanceHealth {
    #[default]
    Balanced = 0,
    Skewed = 1,
    Starved = 2,
    Saturated = 3,
}

impl CoreBalanceHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::Skewed => "skewed",
            Self::Starved => "starved",
            Self::Saturated => "saturated",
        }
    }
}

/// Configuration thresholds for [`McuDualCoreBalanceMonitor`] (`0` disables any optional check).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreBalanceConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub saturated_permille: u16,
    pub starve_busy_permille: u16,
    pub starve_idle_permille: u16,
    pub skewed_imbalance_permille: u16,
    pub saturated_window_permille: u16,
    pub starved_window_permille: u16,
    pub skewed_window_permille: u16,
}

impl Default for CoreBalanceConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CoreBalanceConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_CORE_BALANCE_WINDOW,
            base_shift: 0,
            saturated_permille: DEFAULT_CORE_SATURATED_PERMILLE,
            starve_busy_permille: DEFAULT_CORE_STARVE_BUSY_PERMILLE,
            starve_idle_permille: DEFAULT_CORE_STARVE_IDLE_PERMILLE,
            skewed_imbalance_permille: DEFAULT_CORE_SKEWED_IMBALANCE_PERMILLE,
            saturated_window_permille: DEFAULT_CORE_SATURATED_WINDOW_PERMILLE,
            starved_window_permille: DEFAULT_CORE_STARVED_WINDOW_PERMILLE,
            skewed_window_permille: DEFAULT_CORE_SKEWED_WINDOW_PERMILLE,
        }
    }
}

/// Struct form of one per-frame observation fed into [`McuDualCoreBalanceMonitor::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreBalanceSample {
    pub core0_active_us: u32,
    pub core1_active_us: u32,
    pub frame_period_us: u32,
}

/// Outcome returned by [`McuDualCoreBalanceMonitor::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreBalanceOutcome {
    pub health: CoreBalanceHealth,
    pub core0_permille: u16,
    pub core1_permille: u16,
    pub imbalance_permille: u16,
    pub parallel_efficiency_permille: u16,
    pub starved_peer: bool,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreBalanceDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CoreBalanceDistStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: 0,
        p50: 0,
        p90: 0,
        p99: 0,
        max: 0,
        lifetime_max: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg: cur.avg_us(),
            p50: cur.p50_us(),
            p90: cur.p90_us(),
            p99: cur.p99_us(),
            max: cur.max_us(),
            lifetime_max: hist.lifetime_max_us(),
        }
    }
}

/// Saturation, starvation, skew, and parallel-efficiency accumulators for a window or lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreBalanceCounts {
    pub frames: u32,
    pub saturated_core0_frames: u32,
    pub saturated_core1_frames: u32,
    pub starved_peer_frames: u32,
    pub skewed_frames: u32,
    eff_sum: u32,
    eff_samples: u32,
}

impl CoreBalanceCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        saturated_core0_frames: 0,
        saturated_core1_frames: 0,
        starved_peer_frames: 0,
        skewed_frames: 0,
        eff_sum: 0,
        eff_samples: 0,
    };

    #[inline]
    fn record(&mut self, sat0: bool, sat1: bool, starved: bool, skewed: bool, eff_pm: u16) {
        self.frames = self.frames.saturating_add(1);
        if sat0 {
            self.saturated_core0_frames = self.saturated_core0_frames.saturating_add(1);
        }
        if sat1 {
            self.saturated_core1_frames = self.saturated_core1_frames.saturating_add(1);
        }
        if starved {
            self.starved_peer_frames = self.starved_peer_frames.saturating_add(1);
        }
        if skewed {
            self.skewed_frames = self.skewed_frames.saturating_add(1);
        }
        if self.eff_samples > 0
            && (self.eff_sum > u32::MAX - u32::from(eff_pm) || self.eff_samples == u32::MAX)
        {
            self.eff_sum >>= 1;
            self.eff_samples = (self.eff_samples >> 1).max(1);
        }
        self.eff_sum = self.eff_sum.saturating_add(u32::from(eff_pm));
        self.eff_samples = self.eff_samples.saturating_add(1);
    }

    /// Integer mean `parallel_efficiency_permille` across recorded frames (`0` when empty).
    #[inline]
    pub const fn avg_parallel_efficiency_permille(&self) -> u16 {
        match self.eff_sum.checked_div(self.eff_samples) {
            Some(v) if v > 1_000 => 1_000,
            Some(v) => v as u16,
            None => 0,
        }
    }
}

/// Complete point-in-time snapshot of [`McuDualCoreBalanceMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreBalanceSnapshot {
    pub health: CoreBalanceHealth,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub parallel_efficiency_permille: u16,
    pub lifetime_parallel_efficiency_permille: u16,
    pub last_core0_permille: u16,
    pub last_core1_permille: u16,
    pub last_imbalance_permille: u16,
    pub last_parallel_efficiency_permille: u16,
    pub window: CoreBalanceCounts,
    pub lifetime: CoreBalanceCounts,
    pub core0_permille: CoreBalanceDistStats,
    pub core1_permille: CoreBalanceDistStats,
    pub imbalance_permille: CoreBalanceDistStats,
}

/// Zero-alloc `#![no_std]` dual-core MCU load balance & peer-starvation monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDualCoreBalanceMonitor<const OCTAVES: usize = DEFAULT_CORE_BALANCE_OCTAVES> {
    cfg: CoreBalanceConfig,
    last_core0_pm: u16,
    last_core1_pm: u16,
    last_imbalance_pm: u16,
    last_eff_pm: u16,
    active_counts: CoreBalanceCounts,
    published_counts: CoreBalanceCounts,
    lifetime_counts: CoreBalanceCounts,
    core0_hist: RollingLogLinearHist<OCTAVES>,
    core1_hist: RollingLogLinearHist<OCTAVES>,
    imbalance_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuDualCoreBalanceMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(CoreBalanceConfig::default())
    }
}

impl<const OCTAVES: usize> McuDualCoreBalanceMonitor<OCTAVES> {
    /// Creates an empty dual-core balance monitor with `cfg`.
    pub const fn new(cfg: CoreBalanceConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            last_core0_pm: 0,
            last_core1_pm: 0,
            last_imbalance_pm: 0,
            last_eff_pm: 0,
            active_counts: CoreBalanceCounts::EMPTY,
            published_counts: CoreBalanceCounts::EMPTY,
            lifetime_counts: CoreBalanceCounts::EMPTY,
            core0_hist: hist,
            core1_hist: hist,
            imbalance_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CoreBalanceConfig {
        &self.cfg
    }

    /// Updates thresholds and synchronizes rolling window size across all histograms.
    pub fn set_config(&mut self, cfg: CoreBalanceConfig) {
        self.cfg = cfg;
        self.core0_hist.set_window_samples(cfg.window_samples);
        self.core1_hist.set_window_samples(cfg.window_samples);
        self.imbalance_hist.set_window_samples(cfg.window_samples);
    }

    /// Records one frame's per-core active times and frame period (`O(1)`, zero heap, zero float,
    /// zero `div64`).
    pub fn record_frame(
        &mut self,
        core0_active_us: u32,
        core1_active_us: u32,
        frame_period_us: u32,
    ) -> CoreBalanceOutcome {
        let c0_pm = permille_u32(core0_active_us, frame_period_us);
        let c1_pm = permille_u32(core1_active_us, frame_period_us);
        let imbalance_pm = core_imbalance_permille(core0_active_us, core1_active_us);
        let eff_pm = core_parallel_efficiency_permille(core0_active_us, core1_active_us);

        self.last_core0_pm = c0_pm;
        self.last_core1_pm = c1_pm;
        self.last_imbalance_pm = imbalance_pm;
        self.last_eff_pm = eff_pm;

        let sat0 = self.cfg.saturated_permille > 0 && c0_pm >= self.cfg.saturated_permille;
        let sat1 = self.cfg.saturated_permille > 0 && c1_pm >= self.cfg.saturated_permille;
        let starved_peer = self.cfg.starve_busy_permille > 0
            && ((c0_pm >= self.cfg.starve_busy_permille && c1_pm < self.cfg.starve_idle_permille)
                || (c1_pm >= self.cfg.starve_busy_permille
                    && c0_pm < self.cfg.starve_idle_permille));
        let skewed = self.cfg.skewed_imbalance_permille > 0
            && imbalance_pm >= self.cfg.skewed_imbalance_permille;

        self.active_counts
            .record(sat0, sat1, starved_peer, skewed, eff_pm);
        self.lifetime_counts
            .record(sat0, sat1, starved_peer, skewed, eff_pm);

        let _ = self.core0_hist.record(u32::from(c0_pm));
        let _ = self.core1_hist.record(u32::from(c1_pm));
        let window_closed = self.imbalance_hist.record(u32::from(imbalance_pm));

        if window_closed {
            if self.core0_hist.active_count() > 0 {
                let _ = self.core0_hist.flush();
            }
            if self.core1_hist.active_count() > 0 {
                let _ = self.core1_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = CoreBalanceCounts::EMPTY;
        }

        CoreBalanceOutcome {
            health: self.health(),
            core0_permille: c0_pm,
            core1_permille: c1_pm,
            imbalance_permille: imbalance_pm,
            parallel_efficiency_permille: eff_pm,
            starved_peer,
            window_closed,
        }
    }

    /// Struct-argument convenience wrapper around [`Self::record_frame`].
    #[inline]
    pub fn record_sample(&mut self, s: CoreBalanceSample) -> CoreBalanceOutcome {
        self.record_frame(s.core0_active_us, s.core1_active_us, s.frame_period_us)
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.imbalance_hist.flush() {
            return false;
        }
        let _ = self.core0_hist.flush();
        let _ = self.core1_hist.flush();
        self.published_counts = self.active_counts;
        self.active_counts = CoreBalanceCounts::EMPTY;
        true
    }

    /// Clears all counters and histograms while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn window_counts(&self) -> &CoreBalanceCounts {
        if self.imbalance_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &CoreBalanceCounts {
        &self.lifetime_counts
    }

    #[inline]
    pub fn core0_stats(&self) -> CoreBalanceDistStats {
        CoreBalanceDistStats::from_rolling(&self.core0_hist)
    }

    #[inline]
    pub fn core1_stats(&self) -> CoreBalanceDistStats {
        CoreBalanceDistStats::from_rolling(&self.core1_hist)
    }

    #[inline]
    pub fn imbalance_stats(&self) -> CoreBalanceDistStats {
        CoreBalanceDistStats::from_rolling(&self.imbalance_hist)
    }

    /// Evaluates non-latching [`CoreBalanceHealth`] (`Balanced | Skewed | Starved | Saturated`)
    /// over the currently reported rolling window.
    pub fn health(&self) -> CoreBalanceHealth {
        let win = self.window_counts();
        if win.frames == 0 {
            return CoreBalanceHealth::Balanced;
        }
        let c = &self.cfg;
        let max_sat = win.saturated_core0_frames.max(win.saturated_core1_frames);
        if c.saturated_window_permille > 0
            && permille_u32(max_sat, win.frames) >= c.saturated_window_permille
        {
            return CoreBalanceHealth::Saturated;
        }
        if c.starved_window_permille > 0
            && permille_u32(win.starved_peer_frames, win.frames) >= c.starved_window_permille
        {
            return CoreBalanceHealth::Starved;
        }
        if (c.skewed_window_permille > 0
            && permille_u32(win.skewed_frames, win.frames) >= c.skewed_window_permille)
            || (c.skewed_imbalance_permille > 0
                && self.imbalance_hist.p50_us() >= u32::from(c.skewed_imbalance_permille))
        {
            return CoreBalanceHealth::Skewed;
        }
        CoreBalanceHealth::Balanced
    }

    /// Captures a complete point-in-time [`CoreBalanceSnapshot`].
    pub fn snapshot(&self) -> CoreBalanceSnapshot {
        let win = *self.window_counts();
        CoreBalanceSnapshot {
            health: self.health(),
            window_samples: self.imbalance_hist.window_samples(),
            windows_completed: self.imbalance_hist.windows_completed(),
            parallel_efficiency_permille: win.avg_parallel_efficiency_permille(),
            lifetime_parallel_efficiency_permille: self
                .lifetime_counts
                .avg_parallel_efficiency_permille(),
            last_core0_permille: self.last_core0_pm,
            last_core1_permille: self.last_core1_pm,
            last_imbalance_permille: self.last_imbalance_pm,
            last_parallel_efficiency_permille: self.last_eff_pm,
            window: win,
            lifetime: self.lifetime_counts,
            core0_permille: self.core0_stats(),
            core1_permille: self.core1_stats(),
            imbalance_permille: self.imbalance_stats(),
        }
    }

    /// Serializes current dual-core balance telemetry into `out` as zero-`core::fmt` JSON.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_core_balance_json(self, out)
    }
}

/// Pure-32-bit imbalance permille `|c0 - c1| * 1000 / max(c0, c1, 1)` (`0` when both `0`).
#[inline]
pub const fn core_imbalance_permille(c0: u32, c1: u32) -> u16 {
    let hi = if c0 >= c1 { c0 } else { c1 };
    if hi == 0 {
        return 0;
    }
    permille_u32(c0.abs_diff(c1), hi)
}

/// Pure-32-bit parallel efficiency permille `(c0 + c1) * 500 / max(c0, c1, 1)` (`1000` = 50/50
/// split, `500` = single-core, `0` when both `0`).
#[inline]
pub const fn core_parallel_efficiency_permille(c0: u32, c1: u32) -> u16 {
    let (hi, lo) = if c0 >= c1 { (c0, c1) } else { (c1, c0) };
    if hi == 0 {
        return 0;
    }
    let bonus = if lo <= (u32::MAX / 500) {
        (lo * 500) / hi
    } else {
        match ((lo >> 9) * 500).checked_div(hi >> 9) {
            Some(v) => v,
            None => 500,
        }
    };
    let res = 500 + bonus;
    if res > 1_000 { 1_000 } else { res as u16 }
}

#[inline]
const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= (u32::MAX / 1_000) {
        (part * 1_000) / total
    } else {
        match ((part >> 10) * 1_000).checked_div(total >> 10) {
            Some(v) => v,
            None => 1_000,
        }
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_counts_json(w: &mut ByteWriter<'_>, c: &CoreBalanceCounts) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"frames\":", c.frames)?;
    kv_u32(w, b",\"saturated_core0_frames\":", c.saturated_core0_frames)?;
    kv_u32(w, b",\"saturated_core1_frames\":", c.saturated_core1_frames)?;
    kv_u32(w, b",\"starved_peer_frames\":", c.starved_peer_frames)?;
    kv_u32(w, b",\"skewed_frames\":", c.skewed_frames)?;
    w.byte(b'}')
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &CoreBalanceDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", st.samples)?;
    kv_u32(w, b",\"avg\":", st.avg)?;
    kv_u32(w, b",\"p50\":", st.p50)?;
    kv_u32(w, b",\"p90\":", st.p90)?;
    kv_u32(w, b",\"p99\":", st.p99)?;
    kv_u32(w, b",\"max\":", st.max)?;
    kv_u32(w, b",\"lifetime_max\":", st.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuDualCoreBalanceMonitor`] (strictly omitting any `min` keys).
pub fn write_core_balance_json<const OCTAVES: usize>(
    monitor: &McuDualCoreBalanceMonitor<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    kv_u32(
        w,
        b",\"parallel_efficiency_permille\":",
        u32::from(s.parallel_efficiency_permille),
    )?;
    kv_u32(
        w,
        b",\"lifetime_parallel_efficiency_permille\":",
        u32::from(s.lifetime_parallel_efficiency_permille),
    )?;
    kv_u32(
        w,
        b",\"last_core0_permille\":",
        u32::from(s.last_core0_permille),
    )?;
    kv_u32(
        w,
        b",\"last_core1_permille\":",
        u32::from(s.last_core1_permille),
    )?;
    kv_u32(
        w,
        b",\"last_imbalance_permille\":",
        u32::from(s.last_imbalance_permille),
    )?;
    kv_u32(
        w,
        b",\"last_parallel_efficiency_permille\":",
        u32::from(s.last_parallel_efficiency_permille),
    )?;
    w.bytes(b",\"window\":")?;
    write_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"core0_permille\":")?;
    write_dist_json(w, &s.core0_permille)?;
    w.bytes(b",\"core1_permille\":")?;
    write_dist_json(w, &s.core1_permille)?;
    w.bytes(b",\"imbalance_permille\":")?;
    write_dist_json(w, &s.imbalance_permille)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
