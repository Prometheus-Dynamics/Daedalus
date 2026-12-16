//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! anti-collision periodic frame work scheduler ([`McuFrameWorkScheduler`]).
//!
//! Coordinates up to `MAX_JOBS` (up to 8) periodic auxiliary vision/system jobs (e.g. exposure
//! control, touch polling, HUD/status rendering, preview compression, telemetry export) inside
//! each frame's remaining sensor-period budget:
//! - Picks highest-priority due jobs whose EWMA cost estimate fits strictly inside
//!   `remaining_budget_us`, capped by `max_jobs_this_frame`.
//! - Enforces anti-collision staggering: never schedules two heavy jobs (`ewma_cost_us >=
//!   heavy_job_threshold_us`) in the same frame.
//! - Guarantees starvation-free execution via deadline override once a deferred job reaches
//!   `age >= max_defer_frames`.
//! - Adapts job costs online with pure-integer bit-shift EWMA via
//!   [`McuFrameWorkScheduler::report_job_cost`], tracks double-buffered [`RollingLogLinearHist`]
//!   `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for post-schedule
//!   budget headroom and deferral age, and exports compact zero-`core::fmt` JSON via
//!   [`write_work_scheduler_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum periodic auxiliary jobs managed by [`McuFrameWorkScheduler`] (`8`).
pub const DEFAULT_WORK_SCHEDULER_JOBS: usize = 8;
/// Fixed ASCII tag byte length for each scheduled job (`8`).
pub const WORK_JOB_TAG_LEN: usize = 8;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_WORK_SCHEDULER_WINDOW: u32 = 120;
/// Default EWMA cost threshold (`>=`) classifying a job as heavy (`1_500 us`).
pub const DEFAULT_HEAVY_JOB_THRESHOLD_US: u32 = 1_500;
/// Default EWMA right-shift smoothing exponent (`2` => alpha = `1/4`).
pub const DEFAULT_EWMA_ALPHA_SHIFT: u8 = 2;

const WORK_SCHEDULER_OCTAVES: usize = 16;
const MAX_MASK_JOBS: usize = 8;

/// Error returned when registering a job or reporting cost in [`McuFrameWorkScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum WorkSchedulerError {
    /// Job table is full (`MAX_JOBS` or 8-bit mask cap reached).
    Full,
    /// Invalid job configuration (`cadence_frames == 0`).
    InvalidJob,
    /// Job index is out of range.
    InvalidIndex,
}

/// Non-latching health classification of [`McuFrameWorkScheduler`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum WorkSchedulerHealth {
    #[default]
    Balanced = 0,
    Deferred = 1,
    StarvationOverride = 2,
    Overloaded = 3,
}

impl WorkSchedulerHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::Deferred => "deferred",
            Self::StarvationOverride => "starvation_override",
            Self::Overloaded => "overloaded",
        }
    }
}

/// Sanitizes up to 8 ASCII tag bytes into a NUL-padded JSON-safe tag.
pub const fn sanitize_work_job_tag(src: &str) -> [u8; WORK_JOB_TAG_LEN] {
    let bytes = src.as_bytes();
    let mut out = [0u8; WORK_JOB_TAG_LEN];
    let mut i = 0;
    while i < bytes.len() && i < WORK_JOB_TAG_LEN {
        let b = bytes[i];
        out[i] = if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.' {
            b
        } else {
            b'_'
        };
        i += 1;
    }
    out
}

/// Registration configuration for one periodic auxiliary job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkJobConfig {
    pub tag: [u8; WORK_JOB_TAG_LEN],
    /// Nominal cadence in frames (`>= 1`).
    pub cadence_frames: u16,
    /// Maximum deferral frames before starvation-free deadline override fires.
    pub max_defer_frames: u16,
    /// Scheduling priority (higher value runs first; ties break by deferral age, then index).
    pub priority: u8,
    /// Initial EWMA cost estimate in microseconds.
    pub initial_cost_us: u32,
    /// Optional initial stagger phase in frames relative to the first planned frame.
    pub phase_offset: u16,
}

impl WorkJobConfig {
    pub const fn new(
        tag: &str,
        cadence_frames: u16,
        max_defer_frames: u16,
        priority: u8,
        initial_cost_us: u32,
    ) -> Self {
        Self {
            tag: sanitize_work_job_tag(tag),
            cadence_frames,
            max_defer_frames,
            priority,
            initial_cost_us,
            phase_offset: 0,
        }
    }

    #[inline]
    pub const fn with_phase_offset(mut self, phase_offset: u16) -> Self {
        self.phase_offset = phase_offset;
        self
    }
}

/// Scheduler-wide configuration for [`McuFrameWorkScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkSchedulerConfig {
    /// EWMA cost (`>=`) treated as heavy; at most one heavy job runs per frame (`0` disables).
    pub heavy_job_threshold_us: u32,
    /// Bit-shift EWMA smoothing exponent (`0..=6`, default `2` => alpha = `1/4`).
    pub ewma_alpha_shift: u8,
    /// Rolling histogram window length in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0` => `1 us` / `1 frame` resolution).
    pub base_shift: u8,
}

impl Default for WorkSchedulerConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkSchedulerConfig {
    pub const fn new() -> Self {
        Self {
            heavy_job_threshold_us: DEFAULT_HEAVY_JOB_THRESHOLD_US,
            ewma_alpha_shift: DEFAULT_EWMA_ALPHA_SHIFT,
            window_samples: DEFAULT_WORK_SCHEDULER_WINDOW,
            base_shift: 0,
        }
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl WorkDistStats {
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
    fn from_rolling(hist: &RollingLogLinearHist<WORK_SCHEDULER_OCTAVES>) -> Self {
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

/// Per-job point-in-time telemetry snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkJobSnapshot {
    pub job_idx: u8,
    pub tag: [u8; WORK_JOB_TAG_LEN],
    pub cadence_frames: u16,
    pub max_defer_frames: u16,
    pub priority: u8,
    pub ewma_cost_us: u32,
    pub last_actual_us: u32,
    pub max_actual_us: u32,
    pub grants: u32,
    pub deferrals: u32,
    pub deadline_overrides: u32,
    pub max_defer_age: u32,
}

/// Complete point-in-time snapshot of [`McuFrameWorkScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkSchedulerSnapshot {
    pub health: WorkSchedulerHealth,
    pub job_count: u8,
    pub frames_planned: u32,
    pub windows_completed: u32,
    pub last_grant_mask: u8,
    pub last_remaining_headroom_us: u32,
    pub total_grants: u32,
    pub total_deferrals: u32,
    pub total_deadline_overrides: u32,
    pub heavy_collisions_avoided: u32,
    pub window_deferrals: u32,
    pub window_deadline_overrides: u32,
    pub headroom_us: WorkDistStats,
    pub defer_age_frames: WorkDistStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WorkJobSlot {
    active: bool,
    initialized: bool,
    tag: [u8; WORK_JOB_TAG_LEN],
    cadence_frames: u16,
    max_defer_frames: u16,
    priority: u8,
    phase_offset: u16,
    initial_cost_us: u32,
    ewma_cost_us: u32,
    next_due_frame: u32,
    last_actual_us: u32,
    max_actual_us: u32,
    grants: u32,
    deferrals: u32,
    deadline_overrides: u32,
    max_defer_age: u32,
}

impl WorkJobSlot {
    const EMPTY: Self = Self {
        active: false,
        initialized: false,
        tag: [0; WORK_JOB_TAG_LEN],
        cadence_frames: 0,
        max_defer_frames: 0,
        priority: 0,
        phase_offset: 0,
        initial_cost_us: 0,
        ewma_cost_us: 0,
        next_due_frame: 0,
        last_actual_us: 0,
        max_actual_us: 0,
        grants: 0,
        deferrals: 0,
        deadline_overrides: 0,
        max_defer_age: 0,
    };

    #[inline]
    fn due_age(&self, frame_idx: u32) -> Option<u32> {
        let diff = frame_idx.wrapping_sub(self.next_due_frame);
        if diff < 0x8000_0000 { Some(diff) } else { None }
    }

    #[inline]
    fn snapshot(&self, idx: u8) -> WorkJobSnapshot {
        WorkJobSnapshot {
            job_idx: idx,
            tag: self.tag,
            cadence_frames: self.cadence_frames,
            max_defer_frames: self.max_defer_frames,
            priority: self.priority,
            ewma_cost_us: self.ewma_cost_us,
            last_actual_us: self.last_actual_us,
            max_actual_us: self.max_actual_us,
            grants: self.grants,
            deferrals: self.deferrals,
            deadline_overrides: self.deadline_overrides,
            max_defer_age: self.max_defer_age,
        }
    }
}

/// Zero-alloc `#![no_std]` anti-collision periodic frame work scheduler.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFrameWorkScheduler<const MAX_JOBS: usize = DEFAULT_WORK_SCHEDULER_JOBS> {
    cfg: WorkSchedulerConfig,
    jobs: [WorkJobSlot; MAX_JOBS],
    job_count: u8,
    frames_planned: u32,
    last_grant_mask: u8,
    last_remaining_headroom_us: u32,
    last_health: WorkSchedulerHealth,
    total_grants: u32,
    total_deferrals: u32,
    total_deadline_overrides: u32,
    heavy_collisions_avoided: u32,
    active_window_deferrals: u32,
    published_window_deferrals: u32,
    active_window_overrides: u32,
    published_window_overrides: u32,
    headroom_hist: RollingLogLinearHist<WORK_SCHEDULER_OCTAVES>,
    defer_hist: RollingLogLinearHist<WORK_SCHEDULER_OCTAVES>,
}

impl Default for McuFrameWorkScheduler<DEFAULT_WORK_SCHEDULER_JOBS> {
    fn default() -> Self {
        Self::new(WorkSchedulerConfig::default())
    }
}

impl<const MAX_JOBS: usize> McuFrameWorkScheduler<MAX_JOBS> {
    /// Creates an empty work scheduler with sanitized `cfg`.
    pub const fn new(cfg: WorkSchedulerConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            headroom_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            defer_hist: RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift),
            cfg,
            jobs: [WorkJobSlot::EMPTY; MAX_JOBS],
            job_count: 0,
            frames_planned: 0,
            last_grant_mask: 0,
            last_remaining_headroom_us: 0,
            last_health: WorkSchedulerHealth::Balanced,
            total_grants: 0,
            total_deferrals: 0,
            total_deadline_overrides: 0,
            heavy_collisions_avoided: 0,
            active_window_deferrals: 0,
            published_window_deferrals: 0,
            active_window_overrides: 0,
            published_window_overrides: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &WorkSchedulerConfig {
        &self.cfg
    }

    /// Updates thresholds live without clearing registered jobs or counters.
    pub fn set_config(&mut self, cfg: WorkSchedulerConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Registers one periodic auxiliary job and returns its `0..MAX_JOBS` index (capped at 8 for
    /// the 8-bit grant mask).
    pub fn register_job(&mut self, job: WorkJobConfig) -> Result<u8, WorkSchedulerError> {
        if job.cadence_frames == 0 {
            return Err(WorkSchedulerError::InvalidJob);
        }
        let idx = usize::from(self.job_count);
        let cap = if MAX_JOBS < MAX_MASK_JOBS {
            MAX_JOBS
        } else {
            MAX_MASK_JOBS
        };
        if idx >= cap {
            return Err(WorkSchedulerError::Full);
        }
        self.jobs[idx] = WorkJobSlot {
            active: true,
            initialized: false,
            tag: job.tag,
            cadence_frames: job.cadence_frames,
            max_defer_frames: job.max_defer_frames,
            priority: job.priority,
            phase_offset: job.phase_offset,
            initial_cost_us: job.initial_cost_us,
            ewma_cost_us: job.initial_cost_us,
            next_due_frame: 0,
            last_actual_us: 0,
            max_actual_us: 0,
            grants: 0,
            deferrals: 0,
            deadline_overrides: 0,
            max_defer_age: 0,
        };
        self.job_count = self.job_count.saturating_add(1);
        Ok(idx as u8)
    }

    #[inline]
    pub const fn job_count(&self) -> u8 {
        self.job_count
    }

    /// Returns a point-in-time snapshot of job `job_idx` if registered.
    pub fn job_snapshot(&self, job_idx: u8) -> Option<WorkJobSnapshot> {
        if job_idx < self.job_count {
            Some(self.jobs[usize::from(job_idx)].snapshot(job_idx))
        } else {
            None
        }
    }

    /// Plans which periodic auxiliary jobs execute on `frame_idx` and returns an 8-bit grant mask
    /// (`bit i == 1` => run job `i`).
    ///
    /// Guarantees:
    /// - Never grants more than `max_jobs_this_frame` jobs.
    /// - Never stacks two heavy jobs (`ewma_cost_us >= heavy_job_threshold_us`) in the same frame.
    /// - Normal grants always fit strictly inside `remaining_budget_us`.
    /// - Starvation-free deadline override fires when a due job reaches `age >= max_defer_frames`.
    pub fn plan_frame(
        &mut self,
        frame_idx: u32,
        remaining_budget_us: u32,
        max_jobs_this_frame: u8,
    ) -> u8 {
        let count = usize::from(self.job_count);
        for slot in self.jobs.iter_mut().take(count) {
            if !slot.initialized {
                slot.next_due_frame = frame_idx.wrapping_add(u32::from(slot.phase_offset));
                slot.initialized = true;
            }
        }

        let mut grant_mask = 0u8;
        let mut granted_count = 0u8;
        let mut granted_heavy = false;
        let mut budget_left = remaining_budget_us;
        let mut overrides_this_frame = 0u32;
        let mut overrun_override = false;

        // Pass 1 (`override_pass = true`): starvation-free deadline overrides (`age >= max_defer`).
        // Pass 2 (`override_pass = false`): normal due jobs fitting strictly inside `budget_left`.
        for override_pass in [true, false] {
            while granted_count < max_jobs_this_frame {
                let mut best: Option<(usize, u8, u32)> = None;
                for (i, slot) in self.jobs.iter().enumerate().take(count) {
                    if (grant_mask & (1u8 << i)) != 0 {
                        continue;
                    }
                    let Some(age) = slot.due_age(frame_idx) else {
                        continue;
                    };
                    if override_pass {
                        if age < u32::from(slot.max_defer_frames) {
                            continue;
                        }
                    } else if slot.ewma_cost_us > budget_left {
                        continue;
                    }
                    if granted_heavy && self.is_heavy(slot.ewma_cost_us) {
                        continue;
                    }
                    if is_better_candidate(best, slot.priority, age) {
                        best = Some((i, slot.priority, age));
                    }
                }
                let Some((idx, _, _)) = best else {
                    break;
                };
                let slot = &mut self.jobs[idx];
                let cost = slot.ewma_cost_us;
                let heavy =
                    self.cfg.heavy_job_threshold_us > 0 && cost >= self.cfg.heavy_job_threshold_us;
                if override_pass && cost > budget_left {
                    overrun_override = true;
                }
                budget_left = budget_left.saturating_sub(cost);
                grant_mask |= 1u8 << idx;
                granted_count = granted_count.saturating_add(1);
                granted_heavy |= heavy;
                slot.grants = slot.grants.saturating_add(1);
                slot.next_due_frame = frame_idx.wrapping_add(u32::from(slot.cadence_frames));
                self.total_grants = self.total_grants.saturating_add(1);
                if override_pass {
                    slot.deadline_overrides = slot.deadline_overrides.saturating_add(1);
                    self.total_deadline_overrides = self.total_deadline_overrides.saturating_add(1);
                    self.active_window_overrides = self.active_window_overrides.saturating_add(1);
                    overrides_this_frame = overrides_this_frame.saturating_add(1);
                }
            }
        }

        // Post-pass: account for due jobs deferred on this frame.
        let mut deferred_this_frame = 0u32;
        for (i, slot) in self.jobs.iter_mut().enumerate().take(count) {
            if (grant_mask & (1u8 << i)) != 0 {
                continue;
            }
            let Some(age) = slot.due_age(frame_idx) else {
                continue;
            };
            let next_age = age.saturating_add(1);
            slot.deferrals = slot.deferrals.saturating_add(1);
            if next_age > slot.max_defer_age {
                slot.max_defer_age = next_age;
            }
            deferred_this_frame = deferred_this_frame.saturating_add(1);
            self.total_deferrals = self.total_deferrals.saturating_add(1);
            self.active_window_deferrals = self.active_window_deferrals.saturating_add(1);
            let _ = self.defer_hist.record(next_age);
            if granted_heavy
                && self.cfg.heavy_job_threshold_us > 0
                && slot.ewma_cost_us >= self.cfg.heavy_job_threshold_us
            {
                self.heavy_collisions_avoided = self.heavy_collisions_avoided.saturating_add(1);
            }
        }

        self.frames_planned = self.frames_planned.saturating_add(1);
        self.last_grant_mask = grant_mask;
        self.last_remaining_headroom_us = budget_left;
        self.last_health = if overrun_override || (budget_left == 0 && deferred_this_frame > 0) {
            WorkSchedulerHealth::Overloaded
        } else if overrides_this_frame > 0 {
            WorkSchedulerHealth::StarvationOverride
        } else if deferred_this_frame > 0 {
            WorkSchedulerHealth::Deferred
        } else {
            WorkSchedulerHealth::Balanced
        };

        if self.headroom_hist.record(budget_left) {
            self.published_window_deferrals = self.active_window_deferrals;
            self.published_window_overrides = self.active_window_overrides;
            self.active_window_deferrals = 0;
            self.active_window_overrides = 0;
        }
        grant_mask
    }

    /// Reports the actual measured execution duration (`actual_us`) for `job_idx` and returns its
    /// updated pure-integer EWMA cost estimate.
    pub fn report_job_cost(
        &mut self,
        job_idx: u8,
        actual_us: u32,
    ) -> Result<u32, WorkSchedulerError> {
        if job_idx >= self.job_count {
            return Err(WorkSchedulerError::InvalidIndex);
        }
        let slot = &mut self.jobs[usize::from(job_idx)];
        slot.last_actual_us = actual_us;
        if actual_us > slot.max_actual_us {
            slot.max_actual_us = actual_us;
        }
        slot.ewma_cost_us =
            update_ewma_u32(slot.ewma_cost_us, actual_us, self.cfg.ewma_alpha_shift);
        Ok(slot.ewma_cost_us)
    }

    #[inline]
    pub const fn health(&self) -> WorkSchedulerHealth {
        self.last_health
    }

    /// Returns a point-in-time [`WorkSchedulerSnapshot`].
    pub fn snapshot(&self) -> WorkSchedulerSnapshot {
        let (win_def, win_ovr) = if self.headroom_hist.windows_completed() > 0 {
            (
                self.published_window_deferrals,
                self.published_window_overrides,
            )
        } else {
            (self.active_window_deferrals, self.active_window_overrides)
        };
        WorkSchedulerSnapshot {
            health: self.last_health,
            job_count: self.job_count,
            frames_planned: self.frames_planned,
            windows_completed: self.headroom_hist.windows_completed(),
            last_grant_mask: self.last_grant_mask,
            last_remaining_headroom_us: self.last_remaining_headroom_us,
            total_grants: self.total_grants,
            total_deferrals: self.total_deferrals,
            total_deadline_overrides: self.total_deadline_overrides,
            heavy_collisions_avoided: self.heavy_collisions_avoided,
            window_deferrals: win_def,
            window_deadline_overrides: win_ovr,
            headroom_us: WorkDistStats::from_rolling(&self.headroom_hist),
            defer_age_frames: WorkDistStats::from_rolling(&self.defer_hist),
        }
    }

    /// Resets scheduling counters, EWMA estimates, and histograms while keeping registered jobs.
    pub fn reset(&mut self) {
        for slot in self.jobs.iter_mut().take(usize::from(self.job_count)) {
            slot.initialized = false;
            slot.ewma_cost_us = slot.initial_cost_us;
            slot.next_due_frame = 0;
            slot.last_actual_us = 0;
            slot.max_actual_us = 0;
            slot.grants = 0;
            slot.deferrals = 0;
            slot.deadline_overrides = 0;
            slot.max_defer_age = 0;
        }
        self.frames_planned = 0;
        self.last_grant_mask = 0;
        self.last_remaining_headroom_us = 0;
        self.last_health = WorkSchedulerHealth::Balanced;
        self.total_grants = 0;
        self.total_deferrals = 0;
        self.total_deadline_overrides = 0;
        self.heavy_collisions_avoided = 0;
        self.active_window_deferrals = 0;
        self.published_window_deferrals = 0;
        self.active_window_overrides = 0;
        self.published_window_overrides = 0;
        self.headroom_hist =
            RollingLogLinearHist::with_base_shift(self.cfg.window_samples, self.cfg.base_shift);
        self.defer_hist =
            RollingLogLinearHist::with_base_shift(self.cfg.window_samples, self.cfg.base_shift);
    }

    /// Serializes scheduler summary and per-job table into compact zero-`core::fmt` JSON (zero
    /// `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_work_scheduler_json(self, out)
    }

    #[inline]
    const fn is_heavy(&self, cost_us: u32) -> bool {
        self.cfg.heavy_job_threshold_us > 0 && cost_us >= self.cfg.heavy_job_threshold_us
    }
}

const fn sanitize_config(mut cfg: WorkSchedulerConfig) -> WorkSchedulerConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.ewma_alpha_shift > 6 {
        cfg.ewma_alpha_shift = 6;
    }
    cfg
}

#[inline]
const fn is_better_candidate(current: Option<(usize, u8, u32)>, prio: u8, age: u32) -> bool {
    match current {
        None => true,
        Some((_, best_prio, best_age)) => {
            if prio != best_prio {
                prio > best_prio
            } else {
                age > best_age
            }
        }
    }
}

/// Pure-integer bit-shift EWMA step with 1-unit convergence nudge so small deltas never stall.
#[inline]
pub const fn update_ewma_u32(prev: u32, sample: u32, shift: u8) -> u32 {
    if shift == 0 {
        return sample;
    }
    if sample >= prev {
        let diff = sample - prev;
        if diff == 0 {
            return prev;
        }
        let step = diff >> shift;
        prev.saturating_add(if step == 0 { 1 } else { step })
    } else {
        let diff = prev - sample;
        let step = diff >> shift;
        prev.saturating_sub(if step == 0 { 1 } else { step })
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_tag(w: &mut ByteWriter<'_>, tag: &[u8; WORK_JOB_TAG_LEN]) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(b)?;
    }
    Ok(())
}

fn write_dist(w: &mut ByteWriter<'_>, d: &WorkDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", d.samples)?;
    kv_u32(w, b",\"avg\":", d.avg)?;
    kv_u32(w, b",\"p50\":", d.p50)?;
    kv_u32(w, b",\"p90\":", d.p90)?;
    kv_u32(w, b",\"p99\":", d.p99)?;
    kv_u32(w, b",\"max\":", d.max)?;
    kv_u32(w, b",\"lifetime_max\":", d.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuFrameWorkScheduler`] (strictly omitting any `min` keys).
pub fn write_work_scheduler_json<const MAX_JOBS: usize>(
    sched: &McuFrameWorkScheduler<MAX_JOBS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = sched.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    let summary_fields: [(&[u8], u32); 11] = [
        (b"\",\"job_count\":", u32::from(snap.job_count)),
        (b",\"frames_planned\":", snap.frames_planned),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"last_grant_mask\":", u32::from(snap.last_grant_mask)),
        (
            b",\"last_remaining_headroom_us\":",
            snap.last_remaining_headroom_us,
        ),
        (b",\"total_grants\":", snap.total_grants),
        (b",\"total_deferrals\":", snap.total_deferrals),
        (
            b",\"total_deadline_overrides\":",
            snap.total_deadline_overrides,
        ),
        (
            b",\"heavy_collisions_avoided\":",
            snap.heavy_collisions_avoided,
        ),
        (b",\"window_deferrals\":", snap.window_deferrals),
        (
            b",\"window_deadline_overrides\":",
            snap.window_deadline_overrides,
        ),
    ];
    for (k, v) in summary_fields {
        kv_u32(w, k, v)?;
    }
    w.bytes(b",\"headroom_us\":")?;
    write_dist(w, &snap.headroom_us)?;
    w.bytes(b",\"defer_age_frames\":")?;
    write_dist(w, &snap.defer_age_frames)?;
    w.bytes(b",\"jobs\":[")?;

    let mut first = true;
    for i in 0..sched.job_count() {
        let Some(job) = sched.job_snapshot(i) else {
            continue;
        };
        if !first {
            w.byte(b',')?;
        }
        first = false;
        kv_u32(w, b"{\"id\":", u32::from(job.job_idx))?;
        w.bytes(b",\"tag\":\"")?;
        write_tag(w, &job.tag)?;
        let job_fields: [(&[u8], u32); 10] = [
            (b"\",\"cadence_frames\":", u32::from(job.cadence_frames)),
            (b",\"max_defer_frames\":", u32::from(job.max_defer_frames)),
            (b",\"priority\":", u32::from(job.priority)),
            (b",\"ewma_cost_us\":", job.ewma_cost_us),
            (b",\"last_actual_us\":", job.last_actual_us),
            (b",\"max_actual_us\":", job.max_actual_us),
            (b",\"grants\":", job.grants),
            (b",\"deferrals\":", job.deferrals),
            (b",\"deadline_overrides\":", job.deadline_overrides),
            (b",\"max_defer_age\":", job.max_defer_age),
        ];
        for (k, v) in job_fields {
            kv_u32(w, k, v)?;
        }
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
