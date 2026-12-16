//! Zero-alloc, zero-`unsafe`, zero-float, zero-64-bit-division, zero-`core::fmt` `#![no_std]`
//! compiled MCU pipeline descriptor and frame-boundary runner.
//!
//! Designed for bare-metal firmware executing fixed-capacity sequential vision pipelines
//! (`Capture -> Isp -> Detect -> PoseFilter -> PreviewEncode -> Publish`) with live typed
//! `PATCH`-style parameter updates applied atomically at frame boundaries and per-stage sliding
//! window `AVG / P50 / P90 / P99 / MAX` profiling (strictly omitting `min`).

use super::mcu_pipeline_config::write_config_json;
pub use super::mcu_pipeline_config::{
    HotReconfigTable, McuPipelineConfig, PipelineConfigError, PipelineConfigPatch,
    parse_patch_pipeline_path,
};
use super::metrics::StageClock;
use super::stage_timeline::{StageId, StageTimeline};
use super::stage_window_profiler::{StageWindowStats, WindowStageProfiler};
use super::str_buf::StrBuf;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default stage count for the standard 6-stage vision pipeline.
pub const DEFAULT_MCU_PIPELINE_STAGES: usize = 6;
/// Default sliding-window depth (frames) for per-stage latency quantiles.
pub const DEFAULT_MCU_PROFILER_WINDOW: usize = 32;

/// Built-in stage kinds for compiled bare-metal MCU pipelines.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum McuStageKind {
    #[default]
    Capture = 0,
    Isp = 1,
    Detect = 2,
    PoseFilter = 3,
    PreviewEncode = 4,
    Publish = 5,
    User0 = 6,
    User1 = 7,
}

impl McuStageKind {
    /// Decodes a wire byte into an [`McuStageKind`].
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Capture),
            1 => Some(Self::Isp),
            2 => Some(Self::Detect),
            3 => Some(Self::PoseFilter),
            4 => Some(Self::PreviewEncode),
            5 => Some(Self::Publish),
            6 => Some(Self::User0),
            7 => Some(Self::User1),
            _ => None,
        }
    }

    /// Short lowercase stage tag for compact HUDs and JSON.
    #[inline]
    pub const fn short_name(self) -> &'static str {
        match self {
            Self::Capture => "cap",
            Self::Isp => "isp",
            Self::Detect => "det",
            Self::PoseFilter => "pose",
            Self::PreviewEncode => "prev",
            Self::Publish => "pub",
            Self::User0 => "u0",
            Self::User1 => "u1",
        }
    }

    /// Descriptive PascalCase stage name matching compiled pipeline schemas.
    #[inline]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Capture => "Capture",
            Self::Isp => "Isp",
            Self::Detect => "Detect",
            Self::PoseFilter => "PoseFilter",
            Self::PreviewEncode => "PreviewEncode",
            Self::Publish => "Publish",
            Self::User0 => "User0",
            Self::User1 => "User1",
        }
    }

    /// Maps this stage kind to a wire [`StageId`] for tag `0x0F` [`StageTimeline`] reporting.
    #[inline]
    pub const fn to_stage_id(self) -> StageId {
        match self {
            Self::Capture => StageId::Csi,
            Self::Isp => StageId::Isp,
            Self::Detect => StageId::Detect,
            Self::PoseFilter => StageId::Pose,
            Self::PreviewEncode => StageId::Encode,
            Self::Publish => StageId::Commit,
            Self::User0 => StageId::User0,
            Self::User1 => StageId::User1,
        }
    }
}

/// Static descriptor for one stage in a compiled [`McuPipelinePlan`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuStageDesc {
    pub kind: McuStageKind,
    pub enabled: bool,
    /// Optional per-stage microsecond budget hint (`0` = unspecified).
    pub budget_us: u32,
}

impl McuStageDesc {
    pub const fn enabled(kind: McuStageKind, budget_us: u32) -> Self {
        Self {
            kind,
            enabled: true,
            budget_us,
        }
    }

    pub const fn disabled(kind: McuStageKind, budget_us: u32) -> Self {
        Self {
            kind,
            enabled: false,
            budget_us,
        }
    }
}

/// Error returned when adding a stage to a full [`McuPipelinePlan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PipelinePlanFull;

/// Fixed-capacity compiled MCU pipeline plan (`const fn` constructible for `static` placement).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPipelinePlan<const STAGES: usize> {
    pub id: u16,
    pub target_us: u32,
    stages: [McuStageDesc; STAGES],
    len: usize,
}

impl McuPipelinePlan<DEFAULT_MCU_PIPELINE_STAGES> {
    /// Constructs the standard 6-stage vision pipeline plan:
    /// `Capture -> Isp -> Detect -> PoseFilter -> PreviewEncode -> Publish`.
    pub const fn default_vision(id: u16, target_us: u32) -> Self {
        Self {
            id,
            target_us,
            stages: [
                McuStageDesc::enabled(McuStageKind::Capture, 0),
                McuStageDesc::enabled(McuStageKind::Isp, 0),
                McuStageDesc::enabled(McuStageKind::Detect, 0),
                McuStageDesc::enabled(McuStageKind::PoseFilter, 0),
                McuStageDesc::enabled(McuStageKind::PreviewEncode, 0),
                McuStageDesc::enabled(McuStageKind::Publish, 0),
            ],
            len: DEFAULT_MCU_PIPELINE_STAGES,
        }
    }
}

impl<const STAGES: usize> McuPipelinePlan<STAGES> {
    /// Creates an empty fixed-capacity plan with `id` and frame budget `target_us`.
    pub const fn new(id: u16, target_us: u32) -> Self {
        Self {
            id,
            target_us,
            stages: [McuStageDesc::disabled(McuStageKind::Capture, 0); STAGES],
            len: 0,
        }
    }

    /// Appends a stage descriptor, returning its slot index or [`PipelinePlanFull`] if full.
    pub fn push_stage(&mut self, desc: McuStageDesc) -> Result<usize, PipelinePlanFull> {
        if self.len >= STAGES {
            return Err(PipelinePlanFull);
        }
        let idx = self.len;
        self.stages[idx] = desc;
        self.len += 1;
        Ok(idx)
    }

    /// Const-time builder appending `desc` when space remains.
    pub const fn with_stage_const(mut self, desc: McuStageDesc) -> Self {
        if self.len < STAGES {
            self.stages[self.len] = desc;
            self.len += 1;
        }
        self
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn stages(&self) -> &[McuStageDesc] {
        &self.stages[..self.len]
    }

    #[inline]
    pub fn set_stage_enabled(&mut self, index: usize, enabled: bool) -> bool {
        if index < self.len {
            self.stages[index].enabled = enabled;
            true
        } else {
            false
        }
    }

    /// Finds the first stage matching `kind`, returning its index.
    pub fn find_stage(&self, kind: McuStageKind) -> Option<usize> {
        let mut i = 0;
        while i < self.len {
            if self.stages[i].kind == kind {
                return Some(i);
            }
            i += 1;
        }
        None
    }
}

/// Outcome of one [`McuPipelineRunner::run_frame`] invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameExecOutcome {
    /// Pipeline was disabled in the active configuration; zero stages ran.
    Skipped { generation: u32, reconfigured: bool },
    /// Pipeline executed all enabled stages and recorded their durations.
    Executed {
        generation: u32,
        reconfigured: bool,
        total_us: u32,
        stages_run: u8,
        timeline: StageTimeline,
    },
}

/// Error returned when a pipeline stage fails during [`McuPipelineRunner::run_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageExecError<E> {
    pub stage_index: usize,
    pub kind: McuStageKind,
    pub elapsed_us: u32,
    pub error: E,
}

/// Zero-alloc compiled MCU pipeline runner combining a fixed [`McuPipelinePlan`], frame-boundary
/// hot-reconfiguration from a [`HotReconfigTable`], and a sliding-window per-stage profiler
/// (`AVG / P50 / P90 / P99 / MAX`, omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPipelineRunner<const STAGES: usize, const WINDOW: usize> {
    plan: McuPipelinePlan<STAGES>,
    active_config: McuPipelineConfig,
    applied_generation: u32,
    frames_executed: u32,
    frames_skipped: u32,
    reconfig_count: u32,
    profiler: WindowStageProfiler<STAGES, WINDOW>,
}

impl McuPipelineRunner<DEFAULT_MCU_PIPELINE_STAGES, DEFAULT_MCU_PROFILER_WINDOW> {
    /// Creates a runner for the standard 6-stage vision pipeline with a 32-frame sliding window.
    pub const fn default_vision(
        id: u16,
        target_us: u32,
        initial_config: McuPipelineConfig,
    ) -> Self {
        Self::new(
            McuPipelinePlan::default_vision(id, target_us),
            initial_config,
        )
    }
}

impl<const STAGES: usize, const WINDOW: usize> McuPipelineRunner<STAGES, WINDOW> {
    /// Creates a runner for `plan` starting at generation `0` with `initial_config`.
    pub const fn new(plan: McuPipelinePlan<STAGES>, initial_config: McuPipelineConfig) -> Self {
        Self {
            plan,
            active_config: initial_config,
            applied_generation: 0,
            frames_executed: 0,
            frames_skipped: 0,
            reconfig_count: 0,
            profiler: WindowStageProfiler::new(),
        }
    }

    #[inline]
    pub const fn plan(&self) -> &McuPipelinePlan<STAGES> {
        &self.plan
    }

    #[inline]
    pub fn plan_mut(&mut self) -> &mut McuPipelinePlan<STAGES> {
        &mut self.plan
    }

    #[inline]
    pub const fn active_config(&self) -> McuPipelineConfig {
        self.active_config
    }

    #[inline]
    pub const fn applied_generation(&self) -> u32 {
        self.applied_generation
    }

    #[inline]
    pub const fn frames_executed(&self) -> u32 {
        self.frames_executed
    }

    #[inline]
    pub const fn frames_skipped(&self) -> u32 {
        self.frames_skipped
    }

    #[inline]
    pub const fn reconfig_count(&self) -> u32 {
        self.reconfig_count
    }

    #[inline]
    pub const fn profiler(&self) -> &WindowStageProfiler<STAGES, WINDOW> {
        &self.profiler
    }

    /// Resets per-stage and frame sliding-window latency statistics without altering config.
    pub fn reset_profiler(&mut self) {
        self.profiler.reset();
    }

    /// Samples `table` at a frame boundary. Returns `Some((new_gen, new_cfg))` only when a newer
    /// generation was committed since the previous frame.
    #[inline]
    pub fn sync_config(&mut self, table: &HotReconfigTable) -> Option<(u32, McuPipelineConfig)> {
        if table.generation() == self.applied_generation {
            return None;
        }
        let (generation, cfg) = table.load();
        if generation == self.applied_generation {
            return None;
        }
        self.active_config = cfg;
        self.applied_generation = generation;
        self.reconfig_count = self.reconfig_count.saturating_add(1);
        Some((generation, cfg))
    }

    /// Applies any pending hot-reconfig at the frame boundary, then executes every enabled stage
    /// sequentially while profiling per-stage and total microsecond durations.
    pub fn run_frame<C: StageClock, E, F>(
        &mut self,
        table: &HotReconfigTable,
        clock: &C,
        mut exec_stage: F,
    ) -> Result<FrameExecOutcome, StageExecError<E>>
    where
        F: FnMut(usize, McuStageKind, &McuPipelineConfig) -> Result<(), E>,
    {
        let reconfigured = self.sync_config(table).is_some();
        let generation = self.applied_generation;
        if !self.active_config.enabled {
            self.frames_skipped = self.frames_skipped.saturating_add(1);
            return Ok(FrameExecOutcome::Skipped {
                generation,
                reconfigured,
            });
        }

        let cfg = self.active_config;
        let mut timeline = StageTimeline::EMPTY;
        let mut total_us: u32 = 0;
        let mut stages_run: u8 = 0;
        let stage_count = self.plan.len();

        let mut i = 0;
        while i < stage_count {
            let desc = self.plan.stages[i];
            if desc.enabled {
                let start = clock.now_us();
                let res = exec_stage(i, desc.kind, &cfg);
                let elapsed = clock.now_us().wrapping_sub(start);
                let _ = self.profiler.record_stage(i, elapsed);
                let _ = timeline.record(desc.kind.to_stage_id(), elapsed);
                total_us = total_us.saturating_add(elapsed);
                stages_run = stages_run.saturating_add(1);
                if let Err(error) = res {
                    self.profiler.record_frame_total(total_us);
                    return Err(StageExecError {
                        stage_index: i,
                        kind: desc.kind,
                        elapsed_us: elapsed,
                        error,
                    });
                }
            }
            i += 1;
        }

        self.profiler.record_frame_total(total_us);
        self.frames_executed = self.frames_executed.saturating_add(1);
        Ok(FrameExecOutcome::Executed {
            generation,
            reconfigured,
            total_us,
            stages_run,
            timeline,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float pipeline summary into `out`, e.g.
    /// `"P#1 G2 ON AVG:14.2 P99:16.5 MAX:18.0ms"`.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let f = self.profiler.frame_stats();
        let mut ok = out.push_str("P#");
        ok &= out.push_u32(u32::from(self.plan.id));
        ok &= out.push_str(" G");
        ok &= out.push_u32(self.applied_generation);
        ok &= out.push_str(if self.active_config.enabled {
            " ON"
        } else {
            " OFF"
        });
        if f.samples > 0 {
            ok &= out.push_str(" AVG:");
            ok &= out.push_ms_tenths(f.avg_us);
            ok &= out.push_str(" P99:");
            ok &= out.push_ms_tenths(f.p99_us);
            ok &= out.push_str(" MAX:");
            ok &= out.push_ms_tenths(f.max_us);
            ok &= out.push_str("ms");
        }
        ok
    }

    /// Serializes a compact single-line RFC 8259 JSON status & per-stage profiler snapshot into
    /// `out` with zero heap, zero `core::fmt`, zero float, and zero `u64` division (strictly
    /// exposing `AVG / P50 / P90 / P99 / MAX`, omitting `min`).
    pub fn write_status_json_no_std(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let mut w = ByteWriter::new(out);
        w.bytes(b"{\"id\":")?;
        w.u32(u32::from(self.plan.id))?;
        w.bytes(b",\"target_us\":")?;
        w.u32(self.plan.target_us)?;
        w.bytes(b",\"generation\":")?;
        w.u32(self.applied_generation)?;
        w.bytes(b",\"reconfig_count\":")?;
        w.u32(self.reconfig_count)?;
        w.bytes(b",\"frames_executed\":")?;
        w.u32(self.frames_executed)?;
        w.bytes(b",\"frames_skipped\":")?;
        w.u32(self.frames_skipped)?;
        w.bytes(b",\"config\":")?;
        write_config_json(&mut w, &self.active_config)?;
        w.bytes(b",\"frame_latency_us\":")?;
        write_window_stats_json(&mut w, &self.profiler.frame_stats())?;
        w.bytes(b",\"stages\":[")?;
        let mut i = 0;
        while i < self.plan.len {
            if i > 0 {
                w.byte(b',')?;
            }
            let desc = self.plan.stages[i];
            let st = self
                .profiler
                .stage_stats(i)
                .unwrap_or(StageWindowStats::EMPTY);
            w.bytes(b"{\"name\":\"")?;
            w.bytes(desc.kind.display_name().as_bytes())?;
            w.bytes(b"\",\"tag\":\"")?;
            w.bytes(desc.kind.short_name().as_bytes())?;
            w.bytes(b"\",\"enabled\":")?;
            w.bool_lit(desc.enabled)?;
            w.bytes(b",\"latency_us\":")?;
            write_window_stats_json(&mut w, &st)?;
            w.byte(b'}')?;
            i += 1;
        }
        w.bytes(b"]}")?;
        Ok(w.len())
    }
}

pub(super) fn write_window_stats_json(
    w: &mut ByteWriter<'_>,
    s: &StageWindowStats,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"samples\":")?;
    w.u32(s.samples)?;
    w.bytes(b",\"avg\":")?;
    w.u32(s.avg_us)?;
    w.bytes(b",\"p50\":")?;
    w.u32(s.p50_us)?;
    w.bytes(b",\"p90\":")?;
    w.u32(s.p90_us)?;
    w.bytes(b",\"p99\":")?;
    w.u32(s.p99_us)?;
    w.bytes(b",\"max\":")?;
    w.u32(s.max_us)?;
    w.bytes(b",\"lifetime_max\":")?;
    w.u32(s.lifetime_max_us)?;
    w.byte(b'}')
}
