//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! hard worst-case `MAX` latency ceiling guard and hysteresis SLA throttle controller
//! ([`McuMaxLatencyGuard`]).
//!
//! Enforces strict worst-case `MAX` budgets across up to `MAX_STAGES` named stages plus an
//! overall `loop_max_budget_us` over double-buffered rolling windows: tracks per-stage
//! `window_max_us`, `lifetime_max_us`, `breach_count`, `consecutive_breach_streak`, and
//! `worst_breach_excess_us`; computes overall `compliance_permille` (`frames <= loop_max_budget_us`),
//! [`LatencySlaVerdict`] (`Compliant | MarginTight | Breached | ChronicBreach`),
//! `worst_offender_stage`, and hysteresis-protected [`SlaAction`] escalation/relaxation
//! (`None | DeferTelemetry | SkipPreview | ShedAuxiliary | StepDownMode`); and exports compact
//! zero-`core::fmt` JSON via [`write_latency_guard_json`] (strictly omitting any `min` keys).

use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of guarded named stages (`8`).
pub const DEFAULT_LATENCY_GUARD_STAGES: usize = 8;
/// Default rolling compliance window length in frames (`120`).
pub const DEFAULT_LATENCY_GUARD_WINDOW: u32 = 120;
/// Fixed width in bytes of a sanitized ASCII stage tag (`8`).
pub const LATENCY_GUARD_TAG_LEN: usize = 8;
/// Default budget utilization permille (`850` = `85%`) triggering [`LatencySlaVerdict::MarginTight`].
pub const DEFAULT_MARGIN_TIGHT_PERMILLE: u16 = 850;
/// Default consecutive breach streak (`3`) triggering [`LatencySlaVerdict::ChronicBreach`].
pub const DEFAULT_CHRONIC_BREACH_STREAK: u32 = 3;
/// Default rolling window breach count (`5`) triggering [`LatencySlaVerdict::ChronicBreach`].
pub const DEFAULT_CHRONIC_BREACH_COUNT: u32 = 5;
/// Default consecutive comfortable-margin frames (`8`) required to relax [`SlaAction`] by 1 step.
pub const DEFAULT_HYSTERESIS_CLEAN_FRAMES: u32 = 8;

/// Error returned when registering a stage into a full [`McuMaxLatencyGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum LatencyGuardError {
    StagesFull,
}

/// Rolling worst-case `MAX` latency SLA compliance verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum LatencySlaVerdict {
    #[default]
    Compliant = 0,
    MarginTight = 1,
    Breached = 2,
    ChronicBreach = 3,
}

impl LatencySlaVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compliant => "compliant",
            Self::MarginTight => "margin_tight",
            Self::Breached => "breached",
            Self::ChronicBreach => "chronic_breach",
        }
    }
}

/// Ordered hysteresis-protected throttle action recommended to keep `MAX` strictly under budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SlaAction {
    #[default]
    None = 0,
    DeferTelemetry = 1,
    SkipPreview = 2,
    ShedAuxiliary = 3,
    StepDownMode = 4,
}

impl SlaAction {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::DeferTelemetry => "defer_telemetry",
            Self::SkipPreview => "skip_preview",
            Self::ShedAuxiliary => "shed_auxiliary",
            Self::StepDownMode => "step_down_mode",
        }
    }

    /// Steps down by one throttle level toward [`Self::None`].
    #[inline]
    pub const fn relax(self) -> Self {
        match self {
            Self::None | Self::DeferTelemetry => Self::None,
            Self::SkipPreview => Self::DeferTelemetry,
            Self::ShedAuxiliary => Self::SkipPreview,
            Self::StepDownMode => Self::ShedAuxiliary,
        }
    }
}

/// Configuration for [`McuMaxLatencyGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyGuardConfig {
    /// Hard overall end-to-end loop `MAX` budget in microseconds (`0` disables loop check).
    pub loop_max_budget_us: u32,
    /// Rolling window size in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Utilization permille (`>=`) classified as [`LatencySlaVerdict::MarginTight`] (`0` disables).
    pub margin_tight_permille: u16,
    /// Consecutive breach frames (`>=`) classified as [`LatencySlaVerdict::ChronicBreach`].
    pub chronic_breach_streak: u32,
    /// Total breach frames in one window (`>=`) classified as [`LatencySlaVerdict::ChronicBreach`].
    pub chronic_breach_count: u32,
    /// Consecutive clean comfortable-headroom frames required to relax [`SlaAction`] by 1 step.
    pub hysteresis_clean_frames: u32,
}

impl Default for LatencyGuardConfig {
    fn default() -> Self {
        Self::new(33_333)
    }
}

impl LatencyGuardConfig {
    pub const fn new(loop_max_budget_us: u32) -> Self {
        Self {
            loop_max_budget_us,
            window_samples: DEFAULT_LATENCY_GUARD_WINDOW,
            margin_tight_permille: DEFAULT_MARGIN_TIGHT_PERMILLE,
            chronic_breach_streak: DEFAULT_CHRONIC_BREACH_STREAK,
            chronic_breach_count: DEFAULT_CHRONIC_BREACH_COUNT,
            hysteresis_clean_frames: DEFAULT_HYSTERESIS_CLEAN_FRAMES,
        }
    }
}

/// Per-stage SLA snapshot entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageLatencyGuardSnapshot {
    pub idx: u8,
    pub name_tag: [u8; LATENCY_GUARD_TAG_LEN],
    pub max_budget_us: u32,
    pub window_max_us: u32,
    pub lifetime_max_us: u32,
    pub breach_count: u32,
    pub lifetime_breach_count: u32,
    pub consecutive_breach_streak: u32,
    pub worst_breach_excess_us: u32,
}

/// Outcome returned by [`McuMaxLatencyGuard::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyGuardOutcome {
    pub verdict: LatencySlaVerdict,
    pub action: SlaAction,
    pub loop_breached: bool,
    pub stage_breach_mask: u32,
    pub worst_offender_idx: Option<u8>,
    pub window_closed: bool,
}

/// Aggregate snapshot returned by [`McuMaxLatencyGuard::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyGuardSnapshot {
    pub verdict: LatencySlaVerdict,
    pub action: SlaAction,
    pub loop_max_budget_us: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub compliance_permille: u16,
    pub lifetime_compliance_permille: u16,
    pub frames: u32,
    pub breach_frames: u32,
    pub lifetime_frames: u32,
    pub lifetime_breach_frames: u32,
    pub loop_window_max_us: u32,
    pub loop_lifetime_max_us: u32,
    pub loop_worst_excess_us: u32,
    pub max_breach_streak: u32,
    pub clean_streak: u32,
    pub worst_offender_idx: Option<u8>,
    pub worst_offender_tag: [u8; LATENCY_GUARD_TAG_LEN],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StageWindowState {
    window_max_us: u32,
    breach_count: u32,
    worst_breach_excess_us: u32,
}

impl StageWindowState {
    const EMPTY: Self = Self {
        window_max_us: 0,
        breach_count: 0,
        worst_breach_excess_us: 0,
    };
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StageLifetimeState {
    name_tag: [u8; LATENCY_GUARD_TAG_LEN],
    max_budget_us: u32,
    lifetime_max_us: u32,
    lifetime_breach_count: u32,
    consecutive_breach_streak: u32,
}

impl StageLifetimeState {
    const EMPTY: Self = Self {
        name_tag: [0; LATENCY_GUARD_TAG_LEN],
        max_budget_us: 0,
        lifetime_max_us: 0,
        lifetime_breach_count: 0,
        consecutive_breach_streak: 0,
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WindowSummary<const MAX_STAGES: usize> {
    frames: u32,
    compliant_frames: u32,
    breach_frames: u32,
    tight_frames: u32,
    loop_max_us: u32,
    loop_worst_excess_us: u32,
    max_breach_streak: u32,
    stages: [StageWindowState; MAX_STAGES],
}

impl<const MAX_STAGES: usize> WindowSummary<MAX_STAGES> {
    const EMPTY: Self = Self {
        frames: 0,
        compliant_frames: 0,
        breach_frames: 0,
        tight_frames: 0,
        loop_max_us: 0,
        loop_worst_excess_us: 0,
        max_breach_streak: 0,
        stages: [StageWindowState::EMPTY; MAX_STAGES],
    };

    #[inline]
    const fn compliance_permille(&self) -> u16 {
        if self.frames == 0 {
            1_000
        } else {
            permille_u32(self.compliant_frames, self.frames)
        }
    }
}

/// Sanitizes up to [`LATENCY_GUARD_TAG_LEN`] (`8`) bytes of `name` into a NUL-padded JSON-safe
/// ASCII tag (`0x20..=0x7E` excluding `"` and `\`).
pub const fn sanitize_guard_stage_tag(name: &str) -> [u8; LATENCY_GUARD_TAG_LEN] {
    let src = name.as_bytes();
    let mut tag = [0u8; LATENCY_GUARD_TAG_LEN];
    let mut i = 0;
    while i < src.len() && i < LATENCY_GUARD_TAG_LEN {
        let b = src[i];
        if b == 0 {
            break;
        }
        tag[i] = sanitize_ascii_byte(b);
        i += 1;
    }
    tag
}

/// Zero-alloc `#![no_std]` hard worst-case `MAX` latency budget guard and hysteresis throttle
/// controller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMaxLatencyGuard<const MAX_STAGES: usize = DEFAULT_LATENCY_GUARD_STAGES> {
    cfg: LatencyGuardConfig,
    stage_count: u8,
    stages: [StageLifetimeState; MAX_STAGES],
    active_win: WindowSummary<MAX_STAGES>,
    published_win: WindowSummary<MAX_STAGES>,
    windows_completed: u32,
    lifetime_frames: u32,
    lifetime_compliant_frames: u32,
    lifetime_breach_frames: u32,
    lifetime_loop_max_us: u32,
    live_breach_streak: u32,
    clean_streak: u32,
    action: SlaAction,
}

impl<const MAX_STAGES: usize> Default for McuMaxLatencyGuard<MAX_STAGES> {
    fn default() -> Self {
        Self::new(LatencyGuardConfig::default())
    }
}

impl<const MAX_STAGES: usize> McuMaxLatencyGuard<MAX_STAGES> {
    /// Creates an empty latency guard with `cfg` (`window_samples` `0` clamps to `1`).
    pub const fn new(mut cfg: LatencyGuardConfig) -> Self {
        if cfg.window_samples == 0 {
            cfg.window_samples = 1;
        }
        Self {
            cfg,
            stage_count: 0,
            stages: [StageLifetimeState::EMPTY; MAX_STAGES],
            active_win: WindowSummary::EMPTY,
            published_win: WindowSummary::EMPTY,
            windows_completed: 0,
            lifetime_frames: 0,
            lifetime_compliant_frames: 0,
            lifetime_breach_frames: 0,
            lifetime_loop_max_us: 0,
            live_breach_streak: 0,
            clean_streak: 0,
            action: SlaAction::None,
        }
    }

    #[inline]
    pub const fn config(&self) -> &LatencyGuardConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, mut cfg: LatencyGuardConfig) {
        if cfg.window_samples == 0 {
            cfg.window_samples = 1;
        }
        self.cfg = cfg;
    }

    /// Registers one named guarded stage with a hard `max_budget_us` ceiling (`0` disables per-stage
    /// budget breach checks while still tracking `window_max_us` and `lifetime_max_us`).
    pub fn register_stage(
        &mut self,
        name: &str,
        max_budget_us: u32,
    ) -> Result<u8, LatencyGuardError> {
        let idx = usize::from(self.stage_count);
        let cap = if MAX_STAGES < 32 { MAX_STAGES } else { 32 };
        if idx >= cap {
            return Err(LatencyGuardError::StagesFull);
        }
        self.stages[idx] = StageLifetimeState {
            name_tag: sanitize_guard_stage_tag(name),
            max_budget_us,
            lifetime_max_us: 0,
            lifetime_breach_count: 0,
            consecutive_breach_streak: 0,
        };
        self.active_win.stages[idx] = StageWindowState::EMPTY;
        self.published_win.stages[idx] = StageWindowState::EMPTY;
        self.stage_count += 1;
        Ok(idx as u8)
    }

    /// Atomically registers all `(name, max_budget_us)` pairs, returning the new stage count or
    /// [`LatencyGuardError::StagesFull`] without partial mutation.
    pub fn register_stages(&mut self, specs: &[(&str, u32)]) -> Result<u8, LatencyGuardError> {
        let cap = if MAX_STAGES < 32 { MAX_STAGES } else { 32 };
        if specs.len() > cap.saturating_sub(usize::from(self.stage_count)) {
            return Err(LatencyGuardError::StagesFull);
        }
        for &(name, budget) in specs {
            let _ = self.register_stage(name, budget)?;
        }
        Ok(self.stage_count)
    }

    #[inline]
    pub const fn stage_count(&self) -> usize {
        self.stage_count as usize
    }

    #[inline]
    pub const fn action(&self) -> SlaAction {
        self.action
    }

    /// Records one completed frame's overall `loop_us` and per-stage `stage_us` durations
    /// (`O(stage_count)`, zero heap, zero float, zero `div64`).
    pub fn record_frame(&mut self, loop_us: u32, stage_us: &[u32]) -> LatencyGuardOutcome {
        let count = usize::from(self.stage_count).min(MAX_STAGES);

        self.active_win.frames = self.active_win.frames.saturating_add(1);
        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        if loop_us > self.active_win.loop_max_us {
            self.active_win.loop_max_us = loop_us;
        }
        if loop_us > self.lifetime_loop_max_us {
            self.lifetime_loop_max_us = loop_us;
        }

        let loop_budget = self.cfg.loop_max_budget_us;
        let loop_breached = loop_budget > 0 && loop_us > loop_budget;
        let mut severe_breach = loop_budget > 0 && loop_us >= loop_budget.saturating_mul(2);
        if loop_breached {
            let ex = loop_us - loop_budget;
            if ex > self.active_win.loop_worst_excess_us {
                self.active_win.loop_worst_excess_us = ex;
            }
        } else {
            self.active_win.compliant_frames = self.active_win.compliant_frames.saturating_add(1);
            self.lifetime_compliant_frames = self.lifetime_compliant_frames.saturating_add(1);
        }

        let mut tight = !loop_breached
            && loop_budget > 0
            && self.cfg.margin_tight_permille > 0
            && permille_u32(loop_us, loop_budget) >= self.cfg.margin_tight_permille;

        let mut stage_breach_mask = 0u32;
        for i in 0..count {
            let v = stage_us.get(i).copied().unwrap_or(0);
            let lt = &mut self.stages[i];
            let ws = &mut self.active_win.stages[i];
            if v > ws.window_max_us {
                ws.window_max_us = v;
            }
            if v > lt.lifetime_max_us {
                lt.lifetime_max_us = v;
            }
            let budget = lt.max_budget_us;
            if budget > 0 && v > budget {
                stage_breach_mask |= 1u32 << i;
                let ex = v - budget;
                if ex > ws.worst_breach_excess_us {
                    ws.worst_breach_excess_us = ex;
                }
                ws.breach_count = ws.breach_count.saturating_add(1);
                lt.lifetime_breach_count = lt.lifetime_breach_count.saturating_add(1);
                lt.consecutive_breach_streak = lt.consecutive_breach_streak.saturating_add(1);
                if v >= budget.saturating_mul(2) {
                    severe_breach = true;
                }
            } else {
                lt.consecutive_breach_streak = 0;
                if budget > 0
                    && self.cfg.margin_tight_permille > 0
                    && permille_u32(v, budget) >= self.cfg.margin_tight_permille
                {
                    tight = true;
                }
            }
        }

        let any_breach = loop_breached || stage_breach_mask != 0;
        if any_breach {
            self.active_win.breach_frames = self.active_win.breach_frames.saturating_add(1);
            self.lifetime_breach_frames = self.lifetime_breach_frames.saturating_add(1);
            self.live_breach_streak = self.live_breach_streak.saturating_add(1);
            if self.live_breach_streak > self.active_win.max_breach_streak {
                self.active_win.max_breach_streak = self.live_breach_streak;
            }
            self.clean_streak = 0;

            let chronic_now = (self.cfg.chronic_breach_streak > 0
                && self.live_breach_streak >= self.cfg.chronic_breach_streak)
                || (self.cfg.chronic_breach_count > 0
                    && self.active_win.breach_frames >= self.cfg.chronic_breach_count);
            let target = if chronic_now {
                SlaAction::StepDownMode
            } else if severe_breach {
                SlaAction::ShedAuxiliary
            } else if self.live_breach_streak >= 2 {
                SlaAction::SkipPreview
            } else {
                SlaAction::DeferTelemetry
            };
            if target > self.action {
                self.action = target;
            }
        } else {
            self.live_breach_streak = 0;
            if tight {
                self.active_win.tight_frames = self.active_win.tight_frames.saturating_add(1);
                self.clean_streak = 0;
            } else {
                self.clean_streak = self.clean_streak.saturating_add(1);
                let req = if self.cfg.hysteresis_clean_frames == 0 {
                    1
                } else {
                    self.cfg.hysteresis_clean_frames
                };
                if self.action != SlaAction::None && self.clean_streak >= req {
                    self.action = self.action.relax();
                    self.clean_streak = 0;
                }
            }
        }

        let window_closed = self.active_win.frames >= self.cfg.window_samples;
        if window_closed {
            self.published_win = self.active_win;
            self.active_win = WindowSummary::EMPTY;
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        LatencyGuardOutcome {
            verdict: self.verdict(),
            action: self.action,
            loop_breached,
            stage_breach_mask,
            worst_offender_idx: self.worst_offender_stage(),
            window_closed,
        }
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if self.active_win.frames == 0 {
            return false;
        }
        self.published_win = self.active_win;
        self.active_win = WindowSummary::EMPTY;
        self.windows_completed = self.windows_completed.saturating_add(1);
        true
    }

    /// Clears all rolling/lifetime counters and relaxes action to `None` while keeping registered
    /// stages, budgets, and `cfg`.
    pub fn reset(&mut self) {
        let mut stages = self.stages;
        let count = self.stage_count;
        for st in stages.iter_mut().take(usize::from(count).min(MAX_STAGES)) {
            st.lifetime_max_us = 0;
            st.lifetime_breach_count = 0;
            st.consecutive_breach_streak = 0;
        }
        *self = Self::new(self.cfg);
        self.stages = stages;
        self.stage_count = count;
    }

    #[inline]
    const fn current_win(&self) -> &WindowSummary<MAX_STAGES> {
        if self.windows_completed > 0 {
            &self.published_win
        } else {
            &self.active_win
        }
    }

    /// Current rolling SLA compliance permille (`frames <= loop_max_budget_us`).
    #[inline]
    pub const fn compliance_permille(&self) -> u16 {
        self.current_win().compliance_permille()
    }

    /// Lifetime SLA compliance permille.
    #[inline]
    pub const fn lifetime_compliance_permille(&self) -> u16 {
        if self.lifetime_frames == 0 {
            1_000
        } else {
            permille_u32(self.lifetime_compliant_frames, self.lifetime_frames)
        }
    }

    /// Evaluates [`LatencySlaVerdict`] (`Compliant | MarginTight | Breached | ChronicBreach`)
    /// over the currently reported rolling window.
    pub const fn verdict(&self) -> LatencySlaVerdict {
        let win = self.current_win();
        if (self.cfg.chronic_breach_streak > 0
            && win.max_breach_streak >= self.cfg.chronic_breach_streak)
            || (self.cfg.chronic_breach_count > 0
                && win.breach_frames >= self.cfg.chronic_breach_count)
        {
            return LatencySlaVerdict::ChronicBreach;
        }
        if win.breach_frames > 0 {
            return LatencySlaVerdict::Breached;
        }
        if win.tight_frames > 0 {
            return LatencySlaVerdict::MarginTight;
        }
        LatencySlaVerdict::Compliant
    }

    /// Identifies the stage index (`0..stage_count`) most responsible for SLA breach or tight
    /// margin in the current window (`None` when `Compliant` or no stages registered).
    pub const fn worst_offender_stage(&self) -> Option<u8> {
        let count = if (self.stage_count as usize) < MAX_STAGES {
            self.stage_count as usize
        } else {
            MAX_STAGES
        };
        if count == 0 || matches!(self.verdict(), LatencySlaVerdict::Compliant) {
            return None;
        }
        let win = self.current_win();
        let (mut best_idx, mut best_excess, mut best_breaches) = (0usize, 0u32, 0u32);
        let (mut util_idx, mut best_util, mut i) = (0usize, 0u32, 0usize);
        while i < count {
            let s = &win.stages[i];
            if s.worst_breach_excess_us > best_excess
                || (s.worst_breach_excess_us == best_excess
                    && best_excess > 0
                    && s.breach_count > best_breaches)
            {
                best_idx = i;
                best_excess = s.worst_breach_excess_us;
                best_breaches = s.breach_count;
            }
            let budget = self.stages[i].max_budget_us;
            let score = if budget > 0 {
                permille_u32(s.window_max_us, budget) as u32
            } else {
                s.window_max_us
            };
            if i == 0 || score > best_util {
                util_idx = i;
                best_util = score;
            }
            i += 1;
        }
        Some(if best_excess > 0 { best_idx } else { util_idx } as u8)
    }

    /// Returns per-stage SLA snapshot for registered stage `idx`.
    pub const fn stage_snapshot(&self, idx: usize) -> Option<StageLatencyGuardSnapshot> {
        if idx >= self.stage_count as usize || idx >= MAX_STAGES {
            return None;
        }
        let win = &self.current_win().stages[idx];
        let lt = &self.stages[idx];
        Some(StageLatencyGuardSnapshot {
            idx: idx as u8,
            name_tag: lt.name_tag,
            max_budget_us: lt.max_budget_us,
            window_max_us: win.window_max_us,
            lifetime_max_us: lt.lifetime_max_us,
            breach_count: win.breach_count,
            lifetime_breach_count: lt.lifetime_breach_count,
            consecutive_breach_streak: lt.consecutive_breach_streak,
            worst_breach_excess_us: win.worst_breach_excess_us,
        })
    }

    /// Captures a complete point-in-time [`LatencyGuardSnapshot`].
    pub const fn snapshot(&self) -> LatencyGuardSnapshot {
        let win = self.current_win();
        let offender = self.worst_offender_stage();
        let offender_tag = match offender {
            Some(i) if (i as usize) < MAX_STAGES => self.stages[i as usize].name_tag,
            _ => [0; LATENCY_GUARD_TAG_LEN],
        };
        LatencyGuardSnapshot {
            verdict: self.verdict(),
            action: self.action,
            loop_max_budget_us: self.cfg.loop_max_budget_us,
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            compliance_permille: win.compliance_permille(),
            lifetime_compliance_permille: self.lifetime_compliance_permille(),
            frames: win.frames,
            breach_frames: win.breach_frames,
            lifetime_frames: self.lifetime_frames,
            lifetime_breach_frames: self.lifetime_breach_frames,
            loop_window_max_us: win.loop_max_us,
            loop_lifetime_max_us: self.lifetime_loop_max_us,
            loop_worst_excess_us: win.loop_worst_excess_us,
            max_breach_streak: win.max_breach_streak,
            clean_streak: self.clean_streak,
            worst_offender_idx: offender,
            worst_offender_tag: offender_tag,
        }
    }

    /// Serializes current latency guard state into `out` as zero-`core::fmt` JSON (strictly
    /// omitting any `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_latency_guard_json(self, out)
    }
}

#[inline]
const fn sanitize_ascii_byte(b: u8) -> u8 {
    if b >= 0x20 && b <= 0x7E && b != b'"' && b != b'\\' {
        b
    } else {
        b'_'
    }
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

fn kv(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_sanitized_tag(
    w: &mut ByteWriter<'_>,
    tag: &[u8; LATENCY_GUARD_TAG_LEN],
) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(sanitize_ascii_byte(b))?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuMaxLatencyGuard`] (strictly omitting any `min` keys).
pub fn write_latency_guard_json<const MAX_STAGES: usize>(
    guard: &McuMaxLatencyGuard<MAX_STAGES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = guard.snapshot();
    let count = guard.stage_count().min(MAX_STAGES);
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(s.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"action\":\"")?;
    w.bytes(s.action.as_str().as_bytes())?;
    w.byte(b'"')?;
    let header_kvs: [(&[u8], u32); 14] = [
        (b",\"loop_max_budget_us\":", s.loop_max_budget_us),
        (b",\"window_samples\":", s.window_samples),
        (b",\"windows_completed\":", s.windows_completed),
        (b",\"compliance_permille\":", s.compliance_permille as u32),
        (
            b",\"lifetime_compliance_permille\":",
            s.lifetime_compliance_permille as u32,
        ),
        (b",\"frames\":", s.frames),
        (b",\"breach_frames\":", s.breach_frames),
        (b",\"lifetime_frames\":", s.lifetime_frames),
        (b",\"lifetime_breach_frames\":", s.lifetime_breach_frames),
        (b",\"loop_window_max_us\":", s.loop_window_max_us),
        (b",\"loop_lifetime_max_us\":", s.loop_lifetime_max_us),
        (b",\"loop_worst_excess_us\":", s.loop_worst_excess_us),
        (b",\"max_breach_streak\":", s.max_breach_streak),
        (b",\"clean_streak\":", s.clean_streak),
    ];
    for &(k, v) in &header_kvs {
        kv(w, k, v)?;
    }
    w.bytes(b",\"worst_offender_idx\":")?;
    match s.worst_offender_idx {
        Some(idx) => w.u32(u32::from(idx))?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"worst_offender_stage\":\"")?;
    write_sanitized_tag(w, &s.worst_offender_tag)?;
    w.bytes(b"\",\"stages\":[")?;

    for idx in 0..count {
        let Some(st) = guard.stage_snapshot(idx) else {
            continue;
        };
        if idx > 0 {
            w.byte(b',')?;
        }
        kv(w, b"{\"idx\":", u32::from(st.idx))?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(w, &st.name_tag)?;
        let stage_kvs: [(&[u8], u32); 7] = [
            (b"\",\"max_budget_us\":", st.max_budget_us),
            (b",\"window_max_us\":", st.window_max_us),
            (b",\"lifetime_max_us\":", st.lifetime_max_us),
            (b",\"breach_count\":", st.breach_count),
            (b",\"lifetime_breach_count\":", st.lifetime_breach_count),
            (
                b",\"consecutive_breach_streak\":",
                st.consecutive_breach_streak,
            ),
            (b",\"worst_breach_excess_us\":", st.worst_breach_excess_us),
        ];
        for &(k, v) in &stage_kvs {
            kv(w, k, v)?;
        }
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
