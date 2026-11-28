//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` pure-integer reprojection-error & lens
//! focal-drift monitor + auto-calibration commit gate ([`McuCalibHealthMonitor`]).
//!
//! Tracks sliding-window `AVG / P50 / P90 / P99 / MAX` statistics (strictly omitting `min`) for
//! reprojection error (`milli-px`), pose ambiguity (`milli`), and physically bounded online focal
//! length estimates (`fx * 10` in tenths of a pixel, `2000..=30000`). Detects wrong-lens or
//! calibration drift with configurable debouncing (`DriftWarning`), blocks commits on degraded
//! reprojection (`ReprojDegraded`), and signals `ReadyToCommit(recommended_fx_x10)` only once
//! sample count and relative focal spread are tightly converged.

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` observations).
pub const DEFAULT_CALIB_HEALTH_WINDOW: usize = 32;
/// Lower physical focal-length acceptance bound (`200.0 px` in tenths of a pixel).
pub const FX_X10_LOWER_BOUND: u32 = 2_000;
/// Upper physical focal-length acceptance bound (`3000.0 px` in tenths of a pixel).
pub const FX_X10_UPPER_BOUND: u32 = 30_000;
/// Default reprojection error ceiling (`2.500 px` in milli-pixels).
pub const DEFAULT_MAX_REPROJ_MILLI_PX: u32 = 2_500;
/// Default relative focal drift tolerance (`50` permille = `5.0%`).
pub const DEFAULT_MAX_DRIFT_PERMILLE: u16 = 50;
/// Default relative focal spread tolerance (`25` permille = `2.5%`).
pub const DEFAULT_MAX_SPREAD_PERMILLE: u16 = 25;
/// Default accepted focal sample count required before `ReadyToCommit`.
pub const DEFAULT_COMMIT_SAMPLES: u16 = 16;
/// Default consecutive drifted observations required to raise `DriftWarning`.
pub const DEFAULT_DRIFT_DEBOUNCE: u16 = 8;

/// Health & auto-calibration commit-gate state produced by [`McuCalibHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum CalibHealthState {
    /// Reprojection error is within budget and focal length agrees with active calibration.
    Healthy,
    /// Sustained focal-length drift exceeded `max_drift_permille` for `drift_debounce` frames,
    /// while focal convergence or sample count is not yet sufficient to persist.
    DriftWarning,
    /// Median reprojection error exceeded `max_reproj_milli_px`; auto-commit is blocked.
    ReprojDegraded,
    /// Online focal estimate has at least `min_samples_for_commit` accepted samples, healthy
    /// reprojection, and tightly converged relative spread; payload is recommended `fx_x10`.
    ReadyToCommit(u32),
}

impl CalibHealthState {
    /// Stable lowercase identifier for telemetry / JSON export.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::DriftWarning => "drift_warning",
            Self::ReprojDegraded => "reproj_degraded",
            Self::ReadyToCommit(_) => "ready_to_commit",
        }
    }

    /// Returns `Some(fx_x10)` if `self` is [`Self::ReadyToCommit`].
    #[inline]
    pub const fn recommended_fx_x10(self) -> Option<u32> {
        match self {
            Self::ReadyToCommit(fx) => Some(fx),
            Self::Healthy | Self::DriftWarning | Self::ReprojDegraded => None,
        }
    }
}

/// Pure-integer threshold configuration for [`McuCalibHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCalibHealthConfig {
    /// Currently active calibration focal length in tenths of a pixel (`0` if uncalibrated).
    pub active_fx_x10: u32,
    /// Reprojection error ceiling in milli-pixels above which [`CalibHealthState::ReprojDegraded`]
    /// is raised.
    pub max_reproj_milli_px: u32,
    /// Maximum tolerated relative focal drift `|median_fx - active_fx| * 1000 / active_fx`.
    pub max_drift_permille: u16,
    /// Maximum relative focal spread (`(p90 - p50)`, `(max - p50)`, `|p50 - avg|`) in permille of
    /// `p50` required for [`CalibHealthState::ReadyToCommit`].
    pub max_spread_permille: u16,
    /// Minimum accepted in-bounds focal samples required before commit may be signalled.
    pub min_samples_for_commit: u16,
    /// Consecutive drifted observations required to raise [`CalibHealthState::DriftWarning`].
    pub drift_debounce: u16,
}

impl McuCalibHealthConfig {
    /// Creates a default configuration anchored to `active_fx_x10` (`0` if uncalibrated).
    pub const fn with_active_fx_x10(active_fx_x10: u32) -> Self {
        Self {
            active_fx_x10,
            max_reproj_milli_px: DEFAULT_MAX_REPROJ_MILLI_PX,
            max_drift_permille: DEFAULT_MAX_DRIFT_PERMILLE,
            max_spread_permille: DEFAULT_MAX_SPREAD_PERMILLE,
            min_samples_for_commit: DEFAULT_COMMIT_SAMPLES,
            drift_debounce: DEFAULT_DRIFT_DEBOUNCE,
        }
    }
}

impl Default for McuCalibHealthConfig {
    fn default() -> Self {
        Self::with_active_fx_x10(0)
    }
}

/// Complete snapshot of [`McuCalibHealthMonitor`] metrics and commit-gate decision (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCalibHealthSummary {
    pub state: CalibHealthState,
    pub observations: u32,
    pub fx_accepted: u32,
    pub fx_rejected: u32,
    pub reproj_over_count: u32,
    pub drift_streak: u16,
    pub median_fx_x10: u32,
    pub drift_permille: u16,
    pub p90_spread_x10: u32,
    pub max_spread_x10: u32,
    pub p90_spread_permille: u16,
    pub max_spread_permille: u16,
    pub converged: bool,
    pub reproj: StageWindowStats,
    pub ambiguity: StageWindowStats,
    pub fx: StageWindowStats,
}

/// Zero-alloc `#![no_std]` pure-integer reprojection-error & focal-drift health monitor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCalibHealthMonitor<const WINDOW: usize = DEFAULT_CALIB_HEALTH_WINDOW> {
    cfg: McuCalibHealthConfig,
    reproj_window: StageWindow<WINDOW>,
    ambiguity_window: StageWindow<WINDOW>,
    fx_window: StageWindow<WINDOW>,
    observations: u32,
    fx_accepted: u32,
    fx_rejected: u32,
    reproj_over_count: u32,
    drift_streak: u16,
    state: CalibHealthState,
}

impl Default for McuCalibHealthMonitor<DEFAULT_CALIB_HEALTH_WINDOW> {
    fn default() -> Self {
        Self::new(McuCalibHealthConfig::default())
    }
}

impl<const WINDOW: usize> McuCalibHealthMonitor<WINDOW> {
    /// Creates an empty calibration health monitor (`const fn` for `static` or stack placement).
    pub const fn new(cfg: McuCalibHealthConfig) -> Self {
        Self {
            cfg,
            reproj_window: StageWindow::new(),
            ambiguity_window: StageWindow::new(),
            fx_window: StageWindow::new(),
            observations: 0,
            fx_accepted: 0,
            fx_rejected: 0,
            reproj_over_count: 0,
            drift_streak: 0,
            state: CalibHealthState::Healthy,
        }
    }

    /// Resets all rolling windows, counters, and health state while keeping configuration.
    pub fn reset(&mut self) {
        self.reproj_window.reset();
        self.ambiguity_window.reset();
        self.fx_window.reset();
        self.observations = 0;
        self.fx_accepted = 0;
        self.fx_rejected = 0;
        self.reproj_over_count = 0;
        self.drift_streak = 0;
        self.state = CalibHealthState::Healthy;
    }

    #[inline]
    pub const fn config(&self) -> McuCalibHealthConfig {
        self.cfg
    }

    #[inline]
    pub const fn active_fx_x10(&self) -> u32 {
        self.cfg.active_fx_x10
    }

    /// Updates `active_fx_x10` (for example after persisting a committed calibration) and clears
    /// the focal drift debounce streak.
    pub fn set_active_fx_x10(&mut self, active_fx_x10: u32) {
        self.cfg.active_fx_x10 = active_fx_x10;
        self.drift_streak = 0;
        let eval = self.evaluate();
        self.state = eval.state;
    }

    /// Acknowledges that `committed_fx_x10` was persisted as the active calibration, clearing the
    /// drift streak and re-evaluating [`CalibHealthState`].
    pub fn acknowledge_commit(&mut self, committed_fx_x10: u32) {
        self.set_active_fx_x10(committed_fx_x10);
    }

    /// Records one pose/calibration observation (`reproj_milli_px`, `ambiguity_milli`, and
    /// optional `measured_fx_x10`) and returns the updated [`CalibHealthState`].
    ///
    /// Focal estimates outside `FX_X10_LOWER_BOUND..=FX_X10_UPPER_BOUND` (`2000..=30000`) are
    /// counted in `fx_rejected` and excluded from the sliding focal window.
    pub fn record_observation(
        &mut self,
        reproj_milli_px: u32,
        ambiguity_milli: u16,
        measured_fx_x10: Option<u32>,
    ) -> CalibHealthState {
        self.observations = self.observations.saturating_add(1);
        self.reproj_window.record(reproj_milli_px);
        self.ambiguity_window.record(u32::from(ambiguity_milli));
        if reproj_milli_px > self.cfg.max_reproj_milli_px {
            self.reproj_over_count = self.reproj_over_count.saturating_add(1);
        }

        if let Some(fx) = measured_fx_x10 {
            if (FX_X10_LOWER_BOUND..=FX_X10_UPPER_BOUND).contains(&fx) {
                self.fx_window.record(fx);
                self.fx_accepted = self.fx_accepted.saturating_add(1);
            } else {
                self.fx_rejected = self.fx_rejected.saturating_add(1);
            }
        }

        let fx_st = self.fx_window.summary();
        if fx_st.window_count > 0 && self.cfg.active_fx_x10 > 0 {
            let drift = permille_u32_capped(
                fx_st.p50_us.abs_diff(self.cfg.active_fx_x10),
                self.cfg.active_fx_x10,
            );
            if drift > self.cfg.max_drift_permille {
                self.drift_streak = self.drift_streak.saturating_add(1);
            } else {
                self.drift_streak = 0;
            }
        } else {
            self.drift_streak = 0;
        }

        let reproj = self.reproj_window.summary();
        self.state = self.classify(&reproj, &fx_st).state;
        self.state
    }

    #[inline]
    pub const fn state(&self) -> CalibHealthState {
        self.state
    }

    #[inline]
    pub const fn observations(&self) -> u32 {
        self.observations
    }

    #[inline]
    pub const fn fx_accepted(&self) -> u32 {
        self.fx_accepted
    }

    #[inline]
    pub const fn fx_rejected(&self) -> u32 {
        self.fx_rejected
    }

    #[inline]
    pub const fn reproj_over_count(&self) -> u32 {
        self.reproj_over_count
    }

    #[inline]
    pub const fn drift_streak(&self) -> u16 {
        self.drift_streak
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for reprojection error in milli-pixels.
    #[inline]
    pub fn reproj_stats(&self) -> StageWindowStats {
        self.reproj_window.summary()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for pose ambiguity in milli-units.
    #[inline]
    pub fn ambiguity_stats(&self) -> StageWindowStats {
        self.ambiguity_window.summary()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for accepted `fx_x10` estimates.
    #[inline]
    pub fn fx_stats(&self) -> StageWindowStats {
        self.fx_window.summary()
    }

    /// Returns a full pure-integer snapshot of all rolling windows, spreads, drift, and gate
    /// status (strictly omitting `min`).
    pub fn summary(&self) -> McuCalibHealthSummary {
        self.evaluate()
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_calib_health_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calib_health_json(self, out)
    }

    fn evaluate(&self) -> McuCalibHealthSummary {
        let reproj = self.reproj_window.summary();
        let ambiguity = self.ambiguity_window.summary();
        let fx = self.fx_window.summary();
        let ev = self.classify(&reproj, &fx);

        McuCalibHealthSummary {
            state: ev.state,
            observations: self.observations,
            fx_accepted: self.fx_accepted,
            fx_rejected: self.fx_rejected,
            reproj_over_count: self.reproj_over_count,
            drift_streak: self.drift_streak,
            median_fx_x10: fx.p50_us,
            drift_permille: ev.drift_permille,
            p90_spread_x10: ev.p90_spread_x10,
            max_spread_x10: ev.max_spread_x10,
            p90_spread_permille: ev.p90_spread_permille,
            max_spread_permille: ev.max_spread_permille,
            converged: ev.converged,
            reproj,
            ambiguity,
            fx,
        }
    }

    fn classify(&self, reproj: &StageWindowStats, fx: &StageWindowStats) -> CalibEval {
        let median_fx_x10 = fx.p50_us;
        let p90_spread_x10 = fx.p90_us.saturating_sub(median_fx_x10);
        let max_spread_x10 = fx.max_us.saturating_sub(median_fx_x10);
        let avg_skew_x10 = median_fx_x10.abs_diff(fx.avg_us);

        let p90_spread_permille = permille_u32_capped(p90_spread_x10, median_fx_x10);
        let max_spread_permille = permille_u32_capped(max_spread_x10, median_fx_x10);
        let avg_skew_permille = permille_u32_capped(avg_skew_x10, median_fx_x10);

        let drift_permille = if fx.window_count > 0 && self.cfg.active_fx_x10 > 0 {
            permille_u32_capped(
                median_fx_x10.abs_diff(self.cfg.active_fx_x10),
                self.cfg.active_fx_x10,
            )
        } else {
            0
        };

        let required_samples = u32::from(self.cfg.min_samples_for_commit.max(1));
        let effective_debounce = self.cfg.drift_debounce.max(1);

        let converged = fx.window_count > 0
            && self.fx_accepted >= required_samples
            && p90_spread_permille <= self.cfg.max_spread_permille
            && max_spread_permille <= self.cfg.max_spread_permille
            && avg_skew_permille <= self.cfg.max_spread_permille;

        let reproj_degraded =
            reproj.window_count > 0 && reproj.p50_us > self.cfg.max_reproj_milli_px;
        let drift_debounced = self.drift_streak >= effective_debounce;
        let needs_commit = self.cfg.active_fx_x10 == 0 || drift_debounced;

        let state = if reproj_degraded {
            CalibHealthState::ReprojDegraded
        } else if converged && needs_commit {
            CalibHealthState::ReadyToCommit(median_fx_x10)
        } else if drift_debounced {
            CalibHealthState::DriftWarning
        } else {
            CalibHealthState::Healthy
        };

        CalibEval {
            state,
            converged,
            drift_permille,
            p90_spread_x10,
            max_spread_x10,
            p90_spread_permille,
            max_spread_permille,
        }
    }
}

struct CalibEval {
    state: CalibHealthState,
    converged: bool,
    drift_permille: u16,
    p90_spread_x10: u32,
    max_spread_x10: u32,
    p90_spread_permille: u16,
    max_spread_permille: u16,
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuCalibHealthMonitor`] (strictly omitting
/// any `min` keys).
pub fn write_calib_health_json<const WINDOW: usize>(
    monitor: &McuCalibHealthMonitor<WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = monitor.summary();
    let cfg = monitor.config();

    w.bytes(b"{\"state\":\"")?;
    w.bytes(s.state.as_str().as_bytes())?;
    w.bytes(b"\",\"recommended_fx_x10\":")?;
    w.u32(s.state.recommended_fx_x10().unwrap_or(0))?;
    w.bytes(b",\"observations\":")?;
    w.u32(s.observations)?;
    w.bytes(b",\"active_fx_x10\":")?;
    w.u32(cfg.active_fx_x10)?;
    w.bytes(b",\"max_reproj_milli_px\":")?;
    w.u32(cfg.max_reproj_milli_px)?;
    w.bytes(b",\"max_drift_permille\":")?;
    w.u32(u32::from(cfg.max_drift_permille))?;
    w.bytes(b",\"max_spread_permille\":")?;
    w.u32(u32::from(cfg.max_spread_permille))?;
    w.bytes(b",\"commit_samples_required\":")?;
    w.u32(u32::from(cfg.min_samples_for_commit))?;
    w.bytes(b",\"drift_debounce\":")?;
    w.u32(u32::from(cfg.drift_debounce))?;
    w.bytes(b",\"drift_streak\":")?;
    w.u32(u32::from(s.drift_streak))?;
    w.bytes(b",\"reproj_over_count\":")?;
    w.u32(s.reproj_over_count)?;
    w.bytes(b",\"fx_accepted\":")?;
    w.u32(s.fx_accepted)?;
    w.bytes(b",\"fx_rejected\":")?;
    w.u32(s.fx_rejected)?;
    w.bytes(b",\"median_fx_x10\":")?;
    w.u32(s.median_fx_x10)?;
    w.bytes(b",\"drift_permille\":")?;
    w.u32(u32::from(s.drift_permille))?;
    w.bytes(b",\"p90_spread_x10\":")?;
    w.u32(s.p90_spread_x10)?;
    w.bytes(b",\"max_spread_x10\":")?;
    w.u32(s.max_spread_x10)?;
    w.bytes(b",\"p90_spread_permille\":")?;
    w.u32(u32::from(s.p90_spread_permille))?;
    w.bytes(b",\"max_spread_permille\":")?;
    w.u32(u32::from(s.max_spread_permille))?;
    w.bytes(b",\"converged\":")?;
    w.bool_lit(s.converged)?;
    w.bytes(b",\"reproj_milli_px\":")?;
    write_window_stats_json(&mut w, &s.reproj)?;
    w.bytes(b",\"ambiguity_milli\":")?;
    write_window_stats_json(&mut w, &s.ambiguity)?;
    w.bytes(b",\"fx_x10\":")?;
    write_window_stats_json(&mut w, &s.fx)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn permille_u32_capped(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    let val = if num <= (u32::MAX / 1000) {
        match (num * 1000).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((num >> 10) * 1000).checked_div(den >> 10) {
            Some(v) => v,
            None => u16::MAX as u32,
        }
    };
    if val > u16::MAX as u32 {
        u16::MAX
    } else {
        val as u16
    }
}
