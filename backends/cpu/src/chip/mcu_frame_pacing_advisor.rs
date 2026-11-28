//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! closed-loop sensor frame-pacing & VTS advisor ([`McuFramePacingAdvisor`]).
//!
//! Tracks per-frame `(loop_us, det_us, dropped_vsync)` samples inside a fixed-capacity sliding
//! window, computes exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` statistics
//! (strictly omitting `min`), measures headroom against the active sensor VTS frame period
//! (`current_period_us`), and emits hysteretic [`PacingAction`] recommendations (`Hold`,
//! `SpeedUp { target_vts }`, `BackOff { target_vts }`) so closed-loop VTS tuning (e.g.
//! `VTS=780 -> 756` for `50.0 FPS`) converges without chattering across the SOF cliff.
//!
//! Exports compact `/v1/vision/pacing` JSON via [`write_frame_pacing_advisor_json`].

use super::stats::{period_us_to_fps_x10, ratio_to_permille};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in frames (`64` frames).
pub const DEFAULT_PACING_ADVISOR_WINDOW: usize = 64;
/// Default fastest permitted VTS register value (`756` lines -> `20,000 us` = `50.0 FPS`).
pub const DEFAULT_VTS_FLOOR: u16 = 756;
/// Default slowest permitted VTS register value (`1,260` lines -> `33,333 us` = `30.0 FPS`).
pub const DEFAULT_VTS_CEILING: u16 = 1_260;
/// Default starting VTS register value (`780` lines -> `20,635 us` = `48.5 FPS`).
pub const DEFAULT_INITIAL_VTS: u16 = 780;
/// Default horizontal sensor line period in nanoseconds (`26,455 ns` -> `756 * 26,455 ns = 20 ms`).
pub const DEFAULT_LINE_TIME_NS: u32 = 26_455;
/// Default SOF-cliff safety margin in microseconds (`1,500 us`).
pub const DEFAULT_SOF_CLIFF_MARGIN_US: u32 = 1_500;
/// Default extra headroom deadband above `sof_cliff_margin_us` required before speeding up (`500 us`).
pub const DEFAULT_SPEEDUP_DEADBAND_US: u32 = 500;
/// Default consecutive frames required before emitting a `SpeedUp` or `BackOff` recommendation (`16`).
pub const DEFAULT_PACING_HYSTERESIS_FRAMES: u16 = 16;

/// Converts sensor vertical total lines (`vts`) and horizontal line period (`line_time_ns`)
/// into a rounded frame period in microseconds using pure 32-bit arithmetic (zero `u64`, zero float).
#[inline]
pub const fn vts_to_period_us(vts: u16, line_time_ns: u32) -> u32 {
    let v = vts as u32;
    let q = line_time_ns / 1_000;
    let r = line_time_ns % 1_000;
    // v <= 65_535 and r <= 999 => v * r + 500 <= 65_469_965 < u32::MAX.
    let rem_us = (v * r + 500) / 1_000;
    v.saturating_mul(q).saturating_add(rem_us)
}

/// Converts a required frame period in microseconds into the smallest `vts` (`1..=u16::MAX`)
/// whose [`vts_to_period_us`] is `>= period_us`, using a 16-step pure-32-bit binary search
/// (zero `div64`, zero overflow for all inputs).
pub const fn period_us_to_vts_ceil(period_us: u32, line_time_ns: u32) -> u16 {
    if line_time_ns == 0 {
        return u16::MAX;
    }
    if period_us == 0 {
        return 1;
    }
    if vts_to_period_us(u16::MAX, line_time_ns) < period_us {
        return u16::MAX;
    }
    let mut lo: u32 = 1;
    let mut hi: u32 = u16::MAX as u32;
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if vts_to_period_us(mid as u16, line_time_ns) >= period_us {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo as u16
}

/// Converts `(vts, line_time_ns)` into rounded tenths of frames per second (`500` = `50.0 FPS`).
#[inline]
pub const fn vts_to_fps_x10(vts: u16, line_time_ns: u32) -> u32 {
    period_us_to_fps_x10(vts_to_period_us(vts, line_time_ns))
}

/// Closed-loop VTS recommendation emitted by [`McuFramePacingAdvisor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PacingAction {
    /// Keep current VTS unchanged.
    #[default]
    Hold,
    /// Reduce VTS (shorter period / higher FPS) with verified SOF-cliff headroom.
    SpeedUp { target_vts: u16 },
    /// Increase VTS (longer period / lower FPS) to back away from the SOF cliff.
    BackOff { target_vts: u16 },
}

impl PacingAction {
    /// Wire/JSON action tag (`"hold"`, `"speed_up"`, or `"back_off"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hold => "hold",
            Self::SpeedUp { .. } => "speed_up",
            Self::BackOff { .. } => "back_off",
        }
    }

    /// Returns `Some(target_vts)` for [`Self::SpeedUp`] and [`Self::BackOff`], or `None` for
    /// [`Self::Hold`].
    #[inline]
    pub const fn target_vts(self) -> Option<u16> {
        match self {
            Self::Hold => None,
            Self::SpeedUp { target_vts } | Self::BackOff { target_vts } => Some(target_vts),
        }
    }
}

/// Point-in-time SOF-cliff health verdict over the sliding window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PacingAdvisorVerdict {
    /// Comfortable headroom above the SOF cliff at target VTS (or idle warm-up).
    #[default]
    Optimal = 0,
    /// Comfortable headroom with enough spare margin to speed up toward `vts_floor`.
    HeadroomAvailable = 1,
    /// Tail latency encroached into `sof_cliff_margin_us` or a VSYNC drop occurred in window.
    NearCliff = 2,
    /// Tail latency exceeded `current_period_us` or repeated VSYNC drops occurred in window.
    OverCliff = 3,
}

impl PacingAdvisorVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Optimal => "optimal",
            Self::HeadroomAvailable => "headroom_available",
            Self::NearCliff => "near_cliff",
            Self::OverCliff => "over_cliff",
        }
    }
}

/// Pure-integer configuration for [`McuFramePacingAdvisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramePacingAdvisorConfig {
    /// Fastest permitted VTS register value (`>= 1`, lower VTS = higher FPS).
    pub vts_floor: u16,
    /// Slowest permitted VTS register value (`>= vts_floor`, higher VTS = lower FPS).
    pub vts_ceiling: u16,
    /// Sensor horizontal line period in nanoseconds (`>= 1`).
    pub line_time_ns: u32,
    /// Safety margin in microseconds kept between `loop_us.p99` and `current_period_us`.
    pub sof_cliff_margin_us: u32,
    /// Consecutive qualifying frames required before emitting `SpeedUp` or `BackOff` (`>= 1`).
    pub hysteresis_frames: u16,
    /// Extra headroom deadband above `sof_cliff_margin_us` required before `SpeedUp`.
    pub speedup_deadband_us: u32,
    /// Optional per-recommendation VTS step cap (`0` = uncapped direct jump to target VTS).
    pub max_vts_step: u16,
}

impl Default for FramePacingAdvisorConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FramePacingAdvisorConfig {
    /// Default 50 Hz–30 Hz sensor VTS configuration (`756..=1260`, `26_455 ns/line`,
    /// `1_500 us` SOF-cliff margin, `500 us` speedup deadband, `16`-frame hysteresis).
    pub const fn new() -> Self {
        Self {
            vts_floor: DEFAULT_VTS_FLOOR,
            vts_ceiling: DEFAULT_VTS_CEILING,
            line_time_ns: DEFAULT_LINE_TIME_NS,
            sof_cliff_margin_us: DEFAULT_SOF_CLIFF_MARGIN_US,
            hysteresis_frames: DEFAULT_PACING_HYSTERESIS_FRAMES,
            speedup_deadband_us: DEFAULT_SPEEDUP_DEADBAND_US,
            max_vts_step: 0,
        }
    }

    /// Normalizes degenerate zero or inverted bounds so downstream math is infallible.
    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.vts_floor == 0 {
            self.vts_floor = 1;
        }
        if self.vts_ceiling < self.vts_floor {
            self.vts_ceiling = self.vts_floor;
        }
        if self.line_time_ns == 0 {
            self.line_time_ns = 1;
        }
        if self.hysteresis_frames == 0 {
            self.hysteresis_frames = 1;
        }
        self
    }
}

/// One per-frame timing observation ingested by [`McuFramePacingAdvisor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacingAdvisorSample {
    /// End-to-end processing loop time in microseconds.
    pub loop_us: u32,
    /// Vision detector stage time in microseconds.
    pub det_us: u32,
    /// `true` if a sensor VSYNC/SOF boundary was missed on this frame.
    pub dropped_vsync: bool,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` latency stats
/// (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacingDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuFramePacingAdvisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramePacingAdvisorSnapshot {
    pub verdict: PacingAdvisorVerdict,
    pub action: PacingAction,
    pub current_vts: u16,
    pub recommended_vts: u16,
    pub vts_floor: u16,
    pub vts_ceiling: u16,
    pub line_time_ns: u32,
    pub sof_cliff_margin_us: u32,
    pub hysteresis_frames: u16,
    pub current_period_us: u32,
    pub current_fps_x10: u32,
    pub headroom_us: i32,
    pub margin_headroom_us: i32,
    pub det_share_permille: u16,
    pub window_frames: u32,
    pub window_dropped_vsync: u32,
    pub lifetime_frames: u32,
    pub lifetime_dropped_vsync: u32,
    pub speedup_streak: u16,
    pub backoff_streak: u16,
    pub speedups_emitted: u32,
    pub backoffs_emitted: u32,
    pub loop_us: PacingDistStats,
    pub det_us: PacingDistStats,
}

/// Closed-loop `#![no_std]` sensor VTS & SOF-cliff frame-pacing advisor with fixed-capacity
/// sliding window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFramePacingAdvisor<const W: usize = DEFAULT_PACING_ADVISOR_WINDOW> {
    cfg: FramePacingAdvisorConfig,
    current_vts: u16,
    loop_ring: [u32; W],
    det_ring: [u32; W],
    drop_ring: [u8; W],
    head: usize,
    count: usize,
    window_dropped_vsync: u32,
    lifetime_frames: u32,
    lifetime_dropped_vsync: u32,
    lifetime_loop_max: u32,
    lifetime_det_max: u32,
    speedup_streak: u16,
    backoff_streak: u16,
    speedups_emitted: u32,
    backoffs_emitted: u32,
    last_action: PacingAction,
}

impl<const W: usize> Default for McuFramePacingAdvisor<W> {
    fn default() -> Self {
        Self::new(FramePacingAdvisorConfig::new(), DEFAULT_INITIAL_VTS)
    }
}

impl<const W: usize> McuFramePacingAdvisor<W> {
    /// Creates a new advisor with normalized `cfg` and `initial_vts` clamped to
    /// `[vts_floor, vts_ceiling]`.
    pub const fn new(cfg: FramePacingAdvisorConfig, initial_vts: u16) -> Self {
        let cfg = cfg.normalized();
        let clamped_vts = clamp_u16(initial_vts, cfg.vts_floor, cfg.vts_ceiling);
        Self {
            cfg,
            current_vts: clamped_vts,
            loop_ring: [0; W],
            det_ring: [0; W],
            drop_ring: [0; W],
            head: 0,
            count: 0,
            window_dropped_vsync: 0,
            lifetime_frames: 0,
            lifetime_dropped_vsync: 0,
            lifetime_loop_max: 0,
            lifetime_det_max: 0,
            speedup_streak: 0,
            backoff_streak: 0,
            speedups_emitted: 0,
            backoffs_emitted: 0,
            last_action: PacingAction::Hold,
        }
    }

    #[inline]
    pub const fn config(&self) -> &FramePacingAdvisorConfig {
        &self.cfg
    }

    /// Updates advisor configuration, re-clamps `current_vts`, and resets hysteresis streaks.
    pub fn set_config(&mut self, cfg: FramePacingAdvisorConfig) {
        self.cfg = cfg.normalized();
        self.current_vts = clamp_u16(self.current_vts, self.cfg.vts_floor, self.cfg.vts_ceiling);
        self.speedup_streak = 0;
        self.backoff_streak = 0;
        self.last_action = PacingAction::Hold;
    }

    /// Active sensor VTS register value.
    #[inline]
    pub const fn current_vts(&self) -> u16 {
        self.current_vts
    }

    /// Active sensor frame period in microseconds (`vts_to_period_us(current_vts, line_time_ns)`).
    #[inline]
    pub const fn current_period_us(&self) -> u32 {
        vts_to_period_us(self.current_vts, self.cfg.line_time_ns)
    }

    /// Active sensor frame rate in tenths of FPS (`500` = `50.0 FPS`).
    #[inline]
    pub const fn current_fps_x10(&self) -> u32 {
        vts_to_fps_x10(self.current_vts, self.cfg.line_time_ns)
    }

    /// Last recommendation emitted by [`Self::record`].
    #[inline]
    pub const fn last_action(&self) -> PacingAction {
        self.last_action
    }

    /// Informs the advisor that the sensor VTS register is now `vts` (clamped to
    /// `[vts_floor, vts_ceiling]`), resetting hysteresis streaks so the new operating point
    /// settles cleanly.
    pub fn set_current_vts(&mut self, vts: u16) {
        self.current_vts = clamp_u16(vts, self.cfg.vts_floor, self.cfg.vts_ceiling);
        self.speedup_streak = 0;
        self.backoff_streak = 0;
        self.last_action = PacingAction::Hold;
    }

    /// Applies a [`PacingAction`] returned by [`Self::record`] to `current_vts` and returns the
    /// resulting active VTS.
    pub fn apply_action(&mut self, action: PacingAction) -> u16 {
        if let Some(target_vts) = action.target_vts() {
            self.set_current_vts(target_vts);
        }
        self.current_vts
    }

    /// Resets sliding window, lifetime counters, and streaks while setting `current_vts` to
    /// `initial_vts` (clamped to `[vts_floor, vts_ceiling]`).
    pub fn reset(&mut self, initial_vts: u16) {
        *self = Self::new(self.cfg, initial_vts);
    }

    /// Convenience wrapper around [`Self::record`] accepting a [`PacingAdvisorSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: PacingAdvisorSample) -> PacingAction {
        self.record(sample.loop_us, sample.det_us, sample.dropped_vsync)
    }

    /// Ingests one frame's `(loop_us, det_us, dropped_vsync)` into the sliding window and returns
    /// the hysteretic [`PacingAction`] recommendation.
    pub fn record(&mut self, loop_us: u32, det_us: u32, dropped_vsync: bool) -> PacingAction {
        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        if loop_us > self.lifetime_loop_max {
            self.lifetime_loop_max = loop_us;
        }
        if det_us > self.lifetime_det_max {
            self.lifetime_det_max = det_us;
        }
        if dropped_vsync {
            self.lifetime_dropped_vsync = self.lifetime_dropped_vsync.saturating_add(1);
        }

        if W == 0 {
            self.last_action = PacingAction::Hold;
            return PacingAction::Hold;
        }

        if self.count == W {
            if self.drop_ring[self.head] != 0 {
                self.window_dropped_vsync = self.window_dropped_vsync.saturating_sub(1);
            }
        } else {
            self.count += 1;
        }
        self.loop_ring[self.head] = loop_us;
        self.det_ring[self.head] = det_us;
        self.drop_ring[self.head] = if dropped_vsync { 1 } else { 0 };
        if dropped_vsync {
            self.window_dropped_vsync = self.window_dropped_vsync.saturating_add(1);
        }
        self.head += 1;
        if self.head == W {
            self.head = 0;
        }

        let loop_stats = compute_dist_stats(&self.loop_ring, self.count, self.lifetime_loop_max);
        let period_us = self.current_period_us();
        let frame_hot =
            dropped_vsync || loop_us.saturating_add(self.cfg.sof_cliff_margin_us) > period_us;
        let half_window = if W >= 2 { W / 2 } else { 1 };
        let sustained_p90_hot = self.count >= half_window
            && loop_stats.p90.saturating_add(self.cfg.sof_cliff_margin_us) > period_us;

        let action = if frame_hot || sustained_p90_hot {
            self.speedup_streak = 0;
            if self.current_vts < self.cfg.vts_ceiling {
                if self.backoff_streak < self.cfg.hysteresis_frames {
                    self.backoff_streak = self.backoff_streak.saturating_add(1);
                }
                if self.backoff_streak >= self.cfg.hysteresis_frames {
                    let target_vts = self.compute_backoff_vts(loop_stats);
                    PacingAction::BackOff { target_vts }
                } else {
                    PacingAction::Hold
                }
            } else {
                self.backoff_streak = 0;
                PacingAction::Hold
            }
        } else {
            self.backoff_streak = 0;
            let candidate_vts = self.compute_speedup_candidate_vts(loop_stats);
            if self.current_vts > self.cfg.vts_floor
                && self.window_dropped_vsync == 0
                && candidate_vts < self.current_vts
            {
                if self.speedup_streak < self.cfg.hysteresis_frames {
                    self.speedup_streak = self.speedup_streak.saturating_add(1);
                }
                if self.speedup_streak >= self.cfg.hysteresis_frames {
                    let target_vts = self.apply_speedup_step_cap(candidate_vts);
                    PacingAction::SpeedUp { target_vts }
                } else {
                    PacingAction::Hold
                }
            } else {
                self.speedup_streak = 0;
                PacingAction::Hold
            }
        };

        match action {
            PacingAction::SpeedUp { .. } => {
                if !matches!(self.last_action, PacingAction::SpeedUp { .. }) {
                    self.speedups_emitted = self.speedups_emitted.saturating_add(1);
                }
            }
            PacingAction::BackOff { .. } => {
                if !matches!(self.last_action, PacingAction::BackOff { .. }) {
                    self.backoffs_emitted = self.backoffs_emitted.saturating_add(1);
                }
            }
            PacingAction::Hold => {}
        }
        self.last_action = action;
        action
    }

    /// Captures a complete point-in-time snapshot of window stats, headroom, verdict, and action.
    pub fn snapshot(&self) -> FramePacingAdvisorSnapshot {
        let loop_us = compute_dist_stats(&self.loop_ring, self.count, self.lifetime_loop_max);
        let det_us = compute_dist_stats(&self.det_ring, self.count, self.lifetime_det_max);
        let current_period_us = self.current_period_us();
        let current_fps_x10 = period_us_to_fps_x10(current_period_us);
        let effective_budget_us = current_period_us.saturating_sub(self.cfg.sof_cliff_margin_us);
        let headroom_us = signed_diff_u32(current_period_us, loop_us.p99);
        let margin_headroom_us = signed_diff_u32(effective_budget_us, loop_us.p99);
        let det_share_permille = ratio_to_permille(det_us.avg, loop_us.avg);
        let verdict = self.classify_verdict(loop_us, current_period_us);
        let recommended_vts = self.last_action.target_vts().unwrap_or(self.current_vts);

        FramePacingAdvisorSnapshot {
            verdict,
            action: self.last_action,
            current_vts: self.current_vts,
            recommended_vts,
            vts_floor: self.cfg.vts_floor,
            vts_ceiling: self.cfg.vts_ceiling,
            line_time_ns: self.cfg.line_time_ns,
            sof_cliff_margin_us: self.cfg.sof_cliff_margin_us,
            hysteresis_frames: self.cfg.hysteresis_frames,
            current_period_us,
            current_fps_x10,
            headroom_us,
            margin_headroom_us,
            det_share_permille,
            window_frames: self.count as u32,
            window_dropped_vsync: self.window_dropped_vsync,
            lifetime_frames: self.lifetime_frames,
            lifetime_dropped_vsync: self.lifetime_dropped_vsync,
            speedup_streak: self.speedup_streak,
            backoff_streak: self.backoff_streak,
            speedups_emitted: self.speedups_emitted,
            backoffs_emitted: self.backoffs_emitted,
            loop_us,
            det_us,
        }
    }

    fn classify_verdict(
        &self,
        loop_us: PacingDistStats,
        current_period_us: u32,
    ) -> PacingAdvisorVerdict {
        if self.count == 0 {
            return PacingAdvisorVerdict::Optimal;
        }
        if loop_us.p99 > current_period_us || self.window_dropped_vsync >= 2 {
            return PacingAdvisorVerdict::OverCliff;
        }
        if loop_us.p99.saturating_add(self.cfg.sof_cliff_margin_us) > current_period_us
            || self.window_dropped_vsync > 0
        {
            return PacingAdvisorVerdict::NearCliff;
        }
        let candidate_vts = self.compute_speedup_candidate_vts(loop_us);
        if self.current_vts > self.cfg.vts_floor && candidate_vts < self.current_vts {
            PacingAdvisorVerdict::HeadroomAvailable
        } else {
            PacingAdvisorVerdict::Optimal
        }
    }

    fn compute_backoff_vts(&self, loop_stats: PacingDistStats) -> u16 {
        let ref_us = if self.window_dropped_vsync > 0 {
            loop_stats.max
        } else {
            loop_stats.p99
        };
        let cushion = self.cfg.speedup_deadband_us >> 1;
        let desired_period_us = ref_us
            .saturating_add(self.cfg.sof_cliff_margin_us)
            .saturating_add(cushion);
        let raw_vts = period_us_to_vts_ceil(desired_period_us, self.cfg.line_time_ns);
        let next_floor = self.current_vts.saturating_add(1);
        let mut target = if raw_vts < next_floor {
            next_floor
        } else {
            raw_vts
        };
        if self.cfg.max_vts_step > 0 {
            let cap = self.current_vts.saturating_add(self.cfg.max_vts_step);
            if target > cap {
                target = cap;
            }
        }
        if target > self.cfg.vts_ceiling {
            self.cfg.vts_ceiling
        } else {
            target
        }
    }

    fn compute_speedup_candidate_vts(&self, loop_stats: PacingDistStats) -> u16 {
        let safe_period_us = loop_stats
            .p99
            .saturating_add(self.cfg.sof_cliff_margin_us)
            .saturating_add(self.cfg.speedup_deadband_us);
        let raw_vts = period_us_to_vts_ceil(safe_period_us, self.cfg.line_time_ns);
        clamp_u16(raw_vts, self.cfg.vts_floor, self.cfg.vts_ceiling)
    }

    fn apply_speedup_step_cap(&self, candidate_vts: u16) -> u16 {
        let mut target = candidate_vts;
        if self.cfg.max_vts_step > 0 {
            let stepped = self.current_vts.saturating_sub(self.cfg.max_vts_step);
            if target < stepped {
                target = stepped;
            }
        }
        clamp_u16(target, self.cfg.vts_floor, self.cfg.vts_ceiling)
    }
}

/// Serializes [`FramePacingAdvisorSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/vision/pacing` (strictly omitting `min` keys).
pub fn write_frame_pacing_advisor_json(
    out: &mut [u8],
    snap: &FramePacingAdvisorSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/vision/pacing\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"action\":\"")?;
    w.bytes(snap.action.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(&mut w, b",\"current_vts\":", snap.current_vts as u32)?;
    json_u32(
        &mut w,
        b",\"recommended_vts\":",
        snap.recommended_vts as u32,
    )?;
    json_u32(&mut w, b",\"vts_floor\":", snap.vts_floor as u32)?;
    json_u32(&mut w, b",\"vts_ceiling\":", snap.vts_ceiling as u32)?;
    json_u32(&mut w, b",\"line_time_ns\":", snap.line_time_ns)?;
    json_u32(
        &mut w,
        b",\"sof_cliff_margin_us\":",
        snap.sof_cliff_margin_us,
    )?;
    json_u32(
        &mut w,
        b",\"hysteresis_frames\":",
        snap.hysteresis_frames as u32,
    )?;
    json_u32(&mut w, b",\"current_period_us\":", snap.current_period_us)?;
    json_u32(&mut w, b",\"current_fps_x10\":", snap.current_fps_x10)?;
    json_i32(&mut w, b",\"headroom_us\":", snap.headroom_us)?;
    json_i32(&mut w, b",\"margin_headroom_us\":", snap.margin_headroom_us)?;
    json_u32(
        &mut w,
        b",\"det_share_permille\":",
        snap.det_share_permille as u32,
    )?;
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(
        &mut w,
        b",\"window_dropped_vsync\":",
        snap.window_dropped_vsync,
    )?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(
        &mut w,
        b",\"lifetime_dropped_vsync\":",
        snap.lifetime_dropped_vsync,
    )?;
    json_u32(&mut w, b",\"speedup_streak\":", snap.speedup_streak as u32)?;
    json_u32(&mut w, b",\"backoff_streak\":", snap.backoff_streak as u32)?;
    json_u32(&mut w, b",\"speedups_emitted\":", snap.speedups_emitted)?;
    json_u32(&mut w, b",\"backoffs_emitted\":", snap.backoffs_emitted)?;
    w.bytes(b",\"loop_us\":")?;
    write_dist_stats_json(&mut w, &snap.loop_us)?;
    w.bytes(b",\"det_us\":")?;
    write_dist_stats_json(&mut w, &snap.det_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
fn json_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn json_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_dist_stats_json(
    w: &mut ByteWriter<'_>,
    stats: &PacingDistStats,
) -> Result<(), WebFrameError> {
    json_u32(w, b"{\"samples\":", stats.samples)?;
    json_u32(w, b",\"avg\":", stats.avg)?;
    json_u32(w, b",\"p50\":", stats.p50)?;
    json_u32(w, b",\"p90\":", stats.p90)?;
    json_u32(w, b",\"p99\":", stats.p99)?;
    json_u32(w, b",\"max\":", stats.max)?;
    json_u32(w, b",\"lifetime_max\":", stats.lifetime_max)?;
    w.byte(b'}')
}

fn compute_dist_stats<const W: usize>(
    ring: &[u32; W],
    count: usize,
    lifetime_max: u32,
) -> PacingDistStats {
    if count == 0 || W == 0 {
        return PacingDistStats {
            samples: 0,
            avg: 0,
            p50: 0,
            p90: 0,
            p99: 0,
            max: 0,
            lifetime_max,
        };
    }
    let n = if count > W { W } else { count };
    let mut sorted = [0u32; W];
    let mut i = 0usize;
    while i < n {
        sorted[i] = ring[i];
        i += 1;
    }

    // Insertion sort on `sorted[0..n]` — deterministic, zero-alloc, zero recursion.
    let mut pos = 1usize;
    while pos < n {
        let key = sorted[pos];
        let mut j = pos;
        while j > 0 && sorted[j - 1] > key {
            sorted[j] = sorted[j - 1];
            j -= 1;
        }
        sorted[j] = key;
        pos += 1;
    }

    // Overflow-free pure-32-bit exact integer mean (zero `u64` division).
    let n_u32 = n as u32;
    let mut q_sum = 0u32;
    let mut r_sum = 0u32;
    let mut k = 0usize;
    while k < n {
        let v = sorted[k];
        q_sum = q_sum.saturating_add(v / n_u32);
        r_sum += v % n_u32;
        if r_sum >= n_u32 {
            q_sum = q_sum.saturating_add(1);
            r_sum -= n_u32;
        }
        k += 1;
    }

    PacingDistStats {
        samples: n_u32,
        avg: q_sum,
        p50: sorted[quantile_index(n, 50)],
        p90: sorted[quantile_index(n, 90)],
        p99: sorted[quantile_index(n, 99)],
        max: sorted[n - 1],
        lifetime_max,
    }
}

#[inline]
const fn quantile_index(n: usize, pct: usize) -> usize {
    if n <= 1 {
        return 0;
    }
    let rank = (n.saturating_mul(pct).saturating_add(99)) / 100;
    if rank == 0 {
        0
    } else if rank >= n {
        n - 1
    } else {
        rank - 1
    }
}

#[inline]
const fn clamp_u16(val: u16, floor: u16, ceiling: u16) -> u16 {
    if val < floor {
        floor
    } else if val > ceiling {
        ceiling
    } else {
        val
    }
}

#[inline]
const fn signed_diff_u32(a: u32, b: u32) -> i32 {
    if a >= b {
        let d = a - b;
        if d > i32::MAX as u32 {
            i32::MAX
        } else {
            d as i32
        }
    } else {
        let d = b - a;
        if d > i32::MAX as u32 {
            -i32::MAX
        } else {
            -(d as i32)
        }
    }
}
