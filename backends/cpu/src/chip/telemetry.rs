//! Zero-alloc dirty-tracked telemetry emission scheduler for bare-metal frame loops.
//!
//! Decides per frame whether to emit a `0x02` [`super::PipelineBudget`] report (every `K` frames
//! and/or immediately on budget overrun) and a `0x03` parameter snapshot (only when parameters
//! changed or on an optional heartbeat cadence), keeping serial/network bandwidth minimal.

use super::metrics::BudgetStatus;

/// Cadence and trigger configuration for [`TelemetryScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TelemetryConfig {
    /// Emit a `0x02` `PipelineBudget` report every `budget_every_frames` frames (`0` disables
    /// periodic emission).
    pub budget_every_frames: u32,
    /// Emit a `0x02` `PipelineBudget` report immediately whenever a frame overruns its budget.
    pub emit_budget_on_overrun: bool,
    /// Emit a `0x03` parameter snapshot every `param_heartbeat_frames` frames even when no
    /// parameter changed (`0` disables heartbeat — emit only on dirty).
    pub param_heartbeat_frames: u32,
    /// Emit an initial `0x03` parameter snapshot on the first frame so a host learns defaults.
    pub emit_params_on_start: bool,
}

impl TelemetryConfig {
    /// Periodic budget every `budget_every_frames` frames (plus immediate overrun reports) and
    /// dirty-tracked param snapshots with an optional heartbeat (`0` = dirty-only).
    pub const fn new(budget_every_frames: u32, param_heartbeat_frames: u32) -> Self {
        Self {
            budget_every_frames,
            emit_budget_on_overrun: true,
            param_heartbeat_frames,
            emit_params_on_start: true,
        }
    }
}

/// Per-frame emission decision returned by [`TelemetryScheduler::on_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TelemetryDue {
    /// Encode and publish a `0x02` `PipelineBudget` report this frame.
    pub budget: bool,
    /// Encode and publish a `0x03` parameter snapshot this frame.
    pub params: bool,
}

impl TelemetryDue {
    pub const NONE: Self = Self {
        budget: false,
        params: false,
    };

    pub const fn any(self) -> bool {
        self.budget || self.params
    }
}

/// Zero-alloc dirty-tracked scheduler deciding when to emit `0x02` budget and `0x03` parameter
/// telemetry frames in a bare-metal loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TelemetryScheduler {
    config: TelemetryConfig,
    frames_since_budget: u32,
    frames_since_params: u32,
    params_dirty: bool,
    budget_dirty: bool,
}

impl TelemetryScheduler {
    /// Creates a scheduler with `config`. `const fn` so it can sit directly in a `static`.
    pub const fn new(config: TelemetryConfig) -> Self {
        Self {
            config,
            frames_since_budget: 0,
            frames_since_params: 0,
            params_dirty: config.emit_params_on_start,
            budget_dirty: false,
        }
    }

    /// Creates a scheduler with periodic budget every `budget_every_frames` frames (plus overrun
    /// triggers) and dirty-tracked param snapshots with optional `param_heartbeat_frames` cadence.
    pub const fn with_cadence(budget_every_frames: u32, param_heartbeat_frames: u32) -> Self {
        Self::new(TelemetryConfig::new(
            budget_every_frames,
            param_heartbeat_frames,
        ))
    }

    pub const fn config(&self) -> TelemetryConfig {
        self.config
    }

    pub fn set_config(&mut self, config: TelemetryConfig) {
        self.config = config;
    }

    /// Marks parameters dirty so the next [`Self::on_frame`] schedules a `0x03` snapshot.
    #[inline]
    pub fn mark_params_dirty(&mut self) {
        self.params_dirty = true;
    }

    /// Marks budget telemetry dirty (for example to retry after a full TX buffer).
    #[inline]
    pub fn mark_budget_dirty(&mut self) {
        self.budget_dirty = true;
    }

    /// Re-queues any reports in `failed` for retry on the next frame (e.g. if TX was full).
    #[inline]
    pub fn retry(&mut self, failed: TelemetryDue) {
        if failed.budget {
            self.budget_dirty = true;
        }
        if failed.params {
            self.params_dirty = true;
        }
    }

    pub const fn is_params_dirty(&self) -> bool {
        self.params_dirty
    }

    /// Advances frame counters and returns which telemetry frames should be emitted now.
    #[inline]
    pub fn on_frame(&mut self, status: BudgetStatus) -> TelemetryDue {
        self.frames_since_budget = self.frames_since_budget.saturating_add(1);
        self.frames_since_params = self.frames_since_params.saturating_add(1);

        let budget = self.budget_dirty
            || (self.config.emit_budget_on_overrun && status.is_overrun())
            || (self.config.budget_every_frames > 0
                && self.frames_since_budget >= self.config.budget_every_frames);

        let params = self.params_dirty
            || (self.config.param_heartbeat_frames > 0
                && self.frames_since_params >= self.config.param_heartbeat_frames);

        if budget {
            self.budget_dirty = false;
            self.frames_since_budget = 0;
        }
        if params {
            self.params_dirty = false;
            self.frames_since_params = 0;
        }

        TelemetryDue { budget, params }
    }

    /// Resets frame counters and restores initial dirty flags from `config`.
    pub fn reset(&mut self) {
        self.frames_since_budget = 0;
        self.frames_since_params = 0;
        self.params_dirty = self.config.emit_params_on_start;
        self.budget_dirty = false;
    }
}
