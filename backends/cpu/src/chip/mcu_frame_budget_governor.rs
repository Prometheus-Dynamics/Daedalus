//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` rolling-window real-time
//! frame-budget governor ([`McuFrameBudgetGovernor`]).
//!
//! Tracks sliding-window `AVG / P50 / P90 / P99 / MAX` stage costs (`detect_us`, `overlay_us`,
//! `encode_us`, `io_us`, `total_us`, strictly omitting `min`) against `target_period_us` minus a
//! `headroom_us` guard band, and deterministically plans the next frame's optional work
//! (`run_discovery_slice`, `run_preview_encode`, `run_hud_redraw`, `max_fallback_rois`) so heavy
//! stages never stack past VSYNC into a frame overrun.

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` frames).
pub const DEFAULT_BUDGET_GOVERNOR_WINDOW: usize = 32;
/// Default frame period target (`33_333 us` = 30 Hz).
pub const DEFAULT_TARGET_PERIOD_US: u32 = 33_333;
/// Default VSYNC guard band subtracted from `target_period_us` (`3_000 us`).
pub const DEFAULT_HEADROOM_US: u32 = 3_000;
/// Default remaining slack below which pressure becomes [`BudgetPressure::Tight`] (`6_000 us`).
pub const DEFAULT_TIGHT_SLACK_US: u32 = 6_000;
/// Default tracked-object count at or above which discovery slices are shed (`6`).
pub const DEFAULT_DENSE_TRACKED_THRESHOLD: u16 = 6;
/// Default estimated cost per fallback recovery ROI (`1_200 us`).
pub const DEFAULT_RECOVERY_ROI_COST_US: u32 = 1_200;
/// Default hard ceiling on fallback recovery ROIs admitted in a single frame (`4`).
pub const DEFAULT_MAX_FALLBACK_ROIS: u8 = 4;

/// Real-time frame-budget pressure classification produced by [`McuFrameBudgetGovernor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BudgetPressure {
    /// Comfortable microsecond slack remains after mandatory + planned optional work.
    #[default]
    Nominal = 0,
    /// All requested work fits, but remaining slack is below `tight_slack_us`.
    Tight = 1,
    /// One or more optional tasks (discovery, preview encode, HUD redraw, or fallback ROIs) were
    /// shed or staggered to protect VSYNC.
    Shedding = 2,
    /// The latest frame or rolling P90 exceeded `target_period_us`; optional work is halted until
    /// total frame latency recovers inside budget.
    Overrun = 3,
}

impl BudgetPressure {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Tight => "tight",
            Self::Shedding => "shedding",
            Self::Overrun => "overrun",
        }
    }
}

/// Measured per-stage microsecond costs for one completed frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameStageCosts {
    pub detect_us: u32,
    pub overlay_us: u32,
    pub encode_us: u32,
    pub io_us: u32,
    pub total_us: u32,
}

/// Caller-supplied hints describing optional work requested for the upcoming frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageBudgetHints {
    /// `true` if a full/partial discovery slice is desired this frame.
    pub discovery_requested: bool,
    /// `true` if a preview / JPEG frame encode is queued for this frame.
    pub preview_encode_due: bool,
    /// `true` if a HUD redraw is due this frame.
    pub hud_redraw_due: bool,
    /// Estimated microsecond cost of discovery (`0` falls back to config default).
    pub est_discovery_us: u32,
    /// Estimated microsecond cost of preview encode (`0` falls back to rolling P90 / default).
    pub est_encode_us: u32,
    /// Estimated microsecond cost of HUD redraw (`0` falls back to rolling P90 / default).
    pub est_hud_us: u32,
    /// Estimated microsecond cost per fallback recovery ROI (`0` falls back to config default).
    pub est_roi_recovery_us: u32,
    /// Number of fallback recovery ROIs desired by the tracker this frame.
    pub desired_fallback_rois: u8,
}

impl Default for StageBudgetHints {
    fn default() -> Self {
        Self::new()
    }
}

impl StageBudgetHints {
    /// Creates an idle hint struct with no optional work requested (`const fn`).
    pub const fn new() -> Self {
        Self {
            discovery_requested: false,
            preview_encode_due: false,
            hud_redraw_due: false,
            est_discovery_us: 0,
            est_encode_us: 0,
            est_hud_us: 0,
            est_roi_recovery_us: 0,
            desired_fallback_rois: 0,
        }
    }
}

/// Pure-integer real-time budget configuration for [`McuFrameBudgetGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameBudgetGovernorConfig {
    /// Target frame period in microseconds (e.g., `33_333` for 30 Hz, `16_667` for 60 Hz).
    pub target_period_us: u32,
    /// Guard band reserved before VSYNC in microseconds.
    pub headroom_us: u32,
    /// Remaining slack threshold below which [`BudgetPressure::Tight`] is reported.
    pub tight_slack_us: u32,
    /// Tracked-object density at or above which discovery slices are shed.
    pub dense_tracked_threshold: u16,
    /// Default cost per fallback recovery ROI in microseconds.
    pub recovery_roi_cost_us: u32,
    /// Hard upper cap on `max_fallback_rois` returned in any plan.
    pub max_fallback_rois: u8,
    /// Fallback discovery slice cost estimate in microseconds when hint is `0`.
    pub default_discovery_us: u32,
    /// Fallback preview encode cost estimate in microseconds when hint & history are `0`.
    pub default_encode_us: u32,
    /// Fallback HUD redraw cost estimate in microseconds when hint & history are `0`.
    pub default_hud_us: u32,
}

impl Default for FrameBudgetGovernorConfig {
    fn default() -> Self {
        Self::for_30hz()
    }
}

impl FrameBudgetGovernorConfig {
    /// Creates a 30 Hz (`33_333 us`, `3_000 us` headroom) budget configuration (`const fn`).
    pub const fn for_30hz() -> Self {
        Self {
            target_period_us: DEFAULT_TARGET_PERIOD_US,
            headroom_us: DEFAULT_HEADROOM_US,
            tight_slack_us: DEFAULT_TIGHT_SLACK_US,
            dense_tracked_threshold: DEFAULT_DENSE_TRACKED_THRESHOLD,
            recovery_roi_cost_us: DEFAULT_RECOVERY_ROI_COST_US,
            max_fallback_rois: DEFAULT_MAX_FALLBACK_ROIS,
            default_discovery_us: 4_000,
            default_encode_us: 3_500,
            default_hud_us: 2_500,
        }
    }

    /// Creates a 60 Hz (`16_667 us`, `2_000 us` headroom) budget configuration (`const fn`).
    pub const fn for_60hz() -> Self {
        Self {
            target_period_us: 16_667,
            headroom_us: 2_000,
            tight_slack_us: 3_000,
            dense_tracked_threshold: DEFAULT_DENSE_TRACKED_THRESHOLD,
            recovery_roi_cost_us: DEFAULT_RECOVERY_ROI_COST_US,
            max_fallback_rois: DEFAULT_MAX_FALLBACK_ROIS,
            default_discovery_us: 3_000,
            default_encode_us: 2_500,
            default_hud_us: 1_800,
        }
    }

    /// Usable microsecond budget before the VSYNC guard band (`target_period_us - headroom_us`).
    #[inline]
    pub const fn usable_budget_us(&self) -> u32 {
        self.target_period_us.saturating_sub(self.headroom_us)
    }
}

/// Deterministic next-frame execution plan returned by [`McuFrameBudgetGovernor::plan_next_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FrameBudgetPlan {
    pub run_discovery_slice: bool,
    pub run_preview_encode: bool,
    pub run_hud_redraw: bool,
    pub max_fallback_rois: u8,
    pub pressure: BudgetPressure,
    pub predicted_total_us: u32,
    pub remaining_slack_us: u32,
}

/// Complete telemetry snapshot of [`McuFrameBudgetGovernor`] (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameBudgetGovernorSnapshot {
    pub pressure: BudgetPressure,
    pub frames_recorded: u32,
    pub plans_issued: u32,
    pub deadline_overruns: u32,
    pub shed_discovery_count: u32,
    pub shed_encode_count: u32,
    pub shed_hud_count: u32,
    pub last_plan: FrameBudgetPlan,
    pub detect_us: StageWindowStats,
    pub overlay_us: StageWindowStats,
    pub encode_us: StageWindowStats,
    pub io_us: StageWindowStats,
    pub total_us: StageWindowStats,
}

/// Zero-alloc `#![no_std]` rolling-window frame-budget governor for real-time MCU pipelines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFrameBudgetGovernor<const W: usize = DEFAULT_BUDGET_GOVERNOR_WINDOW> {
    cfg: FrameBudgetGovernorConfig,
    detect_window: StageWindow<W>,
    overlay_window: StageWindow<W>,
    encode_window: StageWindow<W>,
    io_window: StageWindow<W>,
    total_window: StageWindow<W>,
    last_costs: FrameStageCosts,
    last_plan_now_us: u64,
    last_plan: FrameBudgetPlan,
    frames_recorded: u32,
    plans_issued: u32,
    deadline_overruns: u32,
    shed_discovery_count: u32,
    shed_encode_count: u32,
    shed_hud_count: u32,
}

impl Default for McuFrameBudgetGovernor<DEFAULT_BUDGET_GOVERNOR_WINDOW> {
    fn default() -> Self {
        Self::new(FrameBudgetGovernorConfig::for_30hz())
    }
}

impl<const W: usize> McuFrameBudgetGovernor<W> {
    /// Creates an empty frame-budget governor (`const fn` for `static` or stack placement).
    pub const fn new(cfg: FrameBudgetGovernorConfig) -> Self {
        Self {
            cfg,
            detect_window: StageWindow::new(),
            overlay_window: StageWindow::new(),
            encode_window: StageWindow::new(),
            io_window: StageWindow::new(),
            total_window: StageWindow::new(),
            last_costs: FrameStageCosts {
                detect_us: 0,
                overlay_us: 0,
                encode_us: 0,
                io_us: 0,
                total_us: 0,
            },
            last_plan_now_us: 0,
            last_plan: FrameBudgetPlan {
                run_discovery_slice: false,
                run_preview_encode: false,
                run_hud_redraw: false,
                max_fallback_rois: 0,
                pressure: BudgetPressure::Nominal,
                predicted_total_us: 0,
                remaining_slack_us: 0,
            },
            frames_recorded: 0,
            plans_issued: 0,
            deadline_overruns: 0,
            shed_discovery_count: 0,
            shed_encode_count: 0,
            shed_hud_count: 0,
        }
    }

    /// Resets all rolling stage windows, shed counters, and overrun history while preserving config.
    pub fn reset(&mut self) {
        self.detect_window.reset();
        self.overlay_window.reset();
        self.encode_window.reset();
        self.io_window.reset();
        self.total_window.reset();
        self.last_costs = FrameStageCosts::default();
        self.last_plan_now_us = 0;
        self.last_plan = FrameBudgetPlan::default();
        self.frames_recorded = 0;
        self.plans_issued = 0;
        self.deadline_overruns = 0;
        self.shed_discovery_count = 0;
        self.shed_encode_count = 0;
        self.shed_hud_count = 0;
    }

    #[inline]
    pub const fn config(&self) -> FrameBudgetGovernorConfig {
        self.cfg
    }

    /// Records measured per-stage microsecond costs for a completed frame.
    ///
    /// Returns `true` if `costs.total_us` exceeded `target_period_us` (deadline overrun).
    pub fn record_frame_costs(&mut self, costs: FrameStageCosts) -> bool {
        self.frames_recorded = self.frames_recorded.saturating_add(1);
        self.last_costs = costs;
        self.detect_window.record(costs.detect_us);
        self.overlay_window.record(costs.overlay_us);
        self.encode_window.record(costs.encode_us);
        self.io_window.record(costs.io_us);
        self.total_window.record(costs.total_us);

        let overrun = costs.total_us > self.cfg.target_period_us;
        if overrun {
            self.deadline_overruns = self.deadline_overruns.saturating_add(1);
        }
        overrun
    }

    /// Convenience helper recording individual stage microsecond timings.
    #[inline]
    pub fn record_stage_costs(
        &mut self,
        detect_us: u32,
        overlay_us: u32,
        encode_us: u32,
        io_us: u32,
        total_us: u32,
    ) -> bool {
        self.record_frame_costs(FrameStageCosts {
            detect_us,
            overlay_us,
            encode_us,
            io_us,
            total_us,
        })
    }

    /// Deterministically plans optional work for the next frame so heavy detect, discovery, HUD
    /// redraw, and preview encoding never stack past VSYNC.
    pub fn plan_next_frame(
        &mut self,
        now_us: u64,
        tracked_count: u16,
        hints: StageBudgetHints,
    ) -> FrameBudgetPlan {
        self.last_plan_now_us = now_us;
        self.plans_issued = self.plans_issued.saturating_add(1);

        let usable_us = self.cfg.usable_budget_us();
        let det_st = self.detect_window.summary();
        let ov_st = self.overlay_window.summary();
        let enc_st = self.encode_window.summary();
        let io_st = self.io_window.summary();
        let tot_st = self.total_window.summary();

        let base_detect = max_u32(det_st.p90_us, self.last_costs.detect_us);
        let base_io = max_u32(io_st.p90_us, self.last_costs.io_us);
        let base_us = base_detect.saturating_add(base_io);
        let mut planned_us = base_us;
        let mut slack = usable_us.saturating_sub(base_us);

        let is_overrun = self.last_costs.total_us > self.cfg.target_period_us
            || tot_st.p90_us > self.cfg.target_period_us;
        let heavy_detect = base_detect > ((usable_us / 3).saturating_mul(2));

        let disc_cost = if hints.est_discovery_us > 0 {
            hints.est_discovery_us
        } else {
            self.cfg.default_discovery_us
        };
        let enc_cost = if hints.est_encode_us > 0 {
            hints.est_encode_us
        } else if enc_st.p90_us > 0 {
            enc_st.p90_us
        } else {
            self.cfg.default_encode_us
        };
        let hud_cost = if hints.est_hud_us > 0 {
            hints.est_hud_us
        } else if ov_st.p90_us > 0 {
            ov_st.p90_us
        } else {
            self.cfg.default_hud_us
        };
        let roi_cost = if hints.est_roi_recovery_us > 0 {
            hints.est_roi_recovery_us
        } else {
            self.cfg.recovery_roi_cost_us.max(1)
        };

        let mut any_shed = false;

        // 1. Discovery slice: shed on overrun, dense tracked targets, or insufficient slack.
        let dense = self.cfg.dense_tracked_threshold > 0
            && tracked_count >= self.cfg.dense_tracked_threshold;
        let run_discovery_slice = if !hints.discovery_requested {
            false
        } else if is_overrun || dense || disc_cost > slack {
            self.shed_discovery_count = self.shed_discovery_count.saturating_add(1);
            any_shed = true;
            false
        } else {
            planned_us = planned_us.saturating_add(disc_cost);
            slack = slack.saturating_sub(disc_cost);
            true
        };

        // 2. Fallback recovery ROIs: dynamically capped to remaining slack (0 on overrun).
        let desired_rois = if hints.desired_fallback_rois <= self.cfg.max_fallback_rois {
            hints.desired_fallback_rois
        } else {
            self.cfg.max_fallback_rois
        };
        let max_fallback_rois = if desired_rois == 0 || is_overrun {
            if desired_rois > 0 {
                any_shed = true;
            }
            0
        } else {
            let fit = match slack.checked_div(roi_cost) {
                Some(v) => v,
                None => u32::from(desired_rois),
            };
            let cap = if fit > u32::from(desired_rois) {
                desired_rois
            } else {
                fit as u8
            };
            if cap < desired_rois {
                any_shed = true;
            }
            let cost = u32::from(cap).saturating_mul(roi_cost);
            planned_us = planned_us.saturating_add(cost);
            slack = slack.saturating_sub(cost);
            cap
        };

        // 3. HUD redraw: staggered strictly onto light frames (never stacked with heavy detect
        //    or discovery on tight budgets).
        let run_hud_redraw = if !hints.hud_redraw_due {
            false
        } else if is_overrun || heavy_detect || run_discovery_slice || hud_cost > slack {
            self.shed_hud_count = self.shed_hud_count.saturating_add(1);
            any_shed = true;
            false
        } else {
            planned_us = planned_us.saturating_add(hud_cost);
            slack = slack.saturating_sub(hud_cost);
            true
        };

        // 4. Preview / JPEG encode: strictly deferred away from heavy detect, HUD redraw, and
        //    discovery frames so encode bursts never push total work past VSYNC.
        let run_preview_encode = if !hints.preview_encode_due {
            false
        } else if is_overrun
            || heavy_detect
            || run_hud_redraw
            || run_discovery_slice
            || enc_cost > slack
        {
            self.shed_encode_count = self.shed_encode_count.saturating_add(1);
            any_shed = true;
            false
        } else {
            planned_us = planned_us.saturating_add(enc_cost);
            slack = slack.saturating_sub(enc_cost);
            true
        };

        let pressure = if is_overrun {
            BudgetPressure::Overrun
        } else if any_shed {
            BudgetPressure::Shedding
        } else if slack < self.cfg.tight_slack_us {
            BudgetPressure::Tight
        } else {
            BudgetPressure::Nominal
        };

        let plan = FrameBudgetPlan {
            run_discovery_slice,
            run_preview_encode,
            run_hud_redraw,
            max_fallback_rois,
            pressure,
            predicted_total_us: planned_us,
            remaining_slack_us: slack,
        };
        self.last_plan = plan;
        plan
    }

    #[inline]
    pub const fn frames_recorded(&self) -> u32 {
        self.frames_recorded
    }

    #[inline]
    pub const fn plans_issued(&self) -> u32 {
        self.plans_issued
    }

    #[inline]
    pub const fn deadline_overruns(&self) -> u32 {
        self.deadline_overruns
    }

    #[inline]
    pub const fn shed_discovery_count(&self) -> u32 {
        self.shed_discovery_count
    }

    #[inline]
    pub const fn shed_encode_count(&self) -> u32 {
        self.shed_encode_count
    }

    #[inline]
    pub const fn shed_hud_count(&self) -> u32 {
        self.shed_hud_count
    }

    #[inline]
    pub const fn last_plan(&self) -> FrameBudgetPlan {
        self.last_plan
    }

    #[inline]
    pub const fn last_plan_now_us(&self) -> u64 {
        self.last_plan_now_us
    }

    /// Returns a full snapshot of governor counters, latest plan, and rolling `AVG / P50 / P90 /
    /// P99 / MAX` stage latencies (strictly omitting `min`).
    pub fn snapshot(&self) -> FrameBudgetGovernorSnapshot {
        FrameBudgetGovernorSnapshot {
            pressure: self.last_plan.pressure,
            frames_recorded: self.frames_recorded,
            plans_issued: self.plans_issued,
            deadline_overruns: self.deadline_overruns,
            shed_discovery_count: self.shed_discovery_count,
            shed_encode_count: self.shed_encode_count,
            shed_hud_count: self.shed_hud_count,
            last_plan: self.last_plan,
            detect_us: self.detect_window.summary(),
            overlay_us: self.overlay_window.summary(),
            encode_us: self.encode_window.summary(),
            io_us: self.io_window.summary(),
            total_us: self.total_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_budget_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_budget_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuFrameBudgetGovernor`]
/// (strictly omitting any `min` keys).
pub fn write_budget_json<const W: usize>(
    governor: &McuFrameBudgetGovernor<W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = governor.snapshot();
    let cfg = governor.config();
    let p = s.last_plan;

    w.bytes(b"{\"pressure\":\"")?;
    w.bytes(s.pressure.as_str().as_bytes())?;
    w.bytes(b"\",\"target_period_us\":")?;
    w.u32(cfg.target_period_us)?;
    w.bytes(b",\"headroom_us\":")?;
    w.u32(cfg.headroom_us)?;
    w.bytes(b",\"usable_budget_us\":")?;
    w.u32(cfg.usable_budget_us())?;
    w.bytes(b",\"frames_recorded\":")?;
    w.u32(s.frames_recorded)?;
    w.bytes(b",\"plans_issued\":")?;
    w.u32(s.plans_issued)?;
    w.bytes(b",\"deadline_overruns\":")?;
    w.u32(s.deadline_overruns)?;
    w.bytes(b",\"shed_discovery_count\":")?;
    w.u32(s.shed_discovery_count)?;
    w.bytes(b",\"shed_encode_count\":")?;
    w.u32(s.shed_encode_count)?;
    w.bytes(b",\"shed_hud_count\":")?;
    w.u32(s.shed_hud_count)?;
    w.bytes(b",\"last_plan\":{\"run_discovery_slice\":")?;
    w.bool_lit(p.run_discovery_slice)?;
    w.bytes(b",\"run_preview_encode\":")?;
    w.bool_lit(p.run_preview_encode)?;
    w.bytes(b",\"run_hud_redraw\":")?;
    w.bool_lit(p.run_hud_redraw)?;
    w.bytes(b",\"max_fallback_rois\":")?;
    w.u32(u32::from(p.max_fallback_rois))?;
    w.bytes(b",\"predicted_total_us\":")?;
    w.u32(p.predicted_total_us)?;
    w.bytes(b",\"remaining_slack_us\":")?;
    w.u32(p.remaining_slack_us)?;
    w.bytes(b"},\"detect_us\":")?;
    write_window_stats_json(&mut w, &s.detect_us)?;
    w.bytes(b",\"overlay_us\":")?;
    write_window_stats_json(&mut w, &s.overlay_us)?;
    w.bytes(b",\"encode_us\":")?;
    write_window_stats_json(&mut w, &s.encode_us)?;
    w.bytes(b",\"io_us\":")?;
    write_window_stats_json(&mut w, &s.io_us)?;
    w.bytes(b",\"total_us\":")?;
    write_window_stats_json(&mut w, &s.total_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn max_u32(a: u32, b: u32) -> u32 {
    if a >= b { a } else { b }
}
