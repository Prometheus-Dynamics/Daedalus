//! Zero-alloc, zero-`unsafe`, zero-float, zero-64-bit-division, zero-`core::fmt` `#![no_std]`
//! multi-pipeline bank ([`McuPipelineBank`]), typed inter-stage bus ([`McuStageBus`]), and
//! frame-boundary bank runner ([`McuBankRunner`]).
//!
//! Supports lock-free atomic active-slot switching across `N` compiled MCU pipeline profiles
//! (`apriltag-16h5`, `apriltag-36h11`, `dense-64tag`, `preview-only`), zero-alloc REST control
//! routing (`/v1/pipelines`, `/v1/pipelines/templates`, `PATCH /v1/pipelines/{id}`,
//! `POST /v1/pipelines/{id}/start`, `POST /v1/pipelines/{id}/stop`), and zero-`core::fmt` JSON
//! responses strictly exposing `AVG / P50 / P90 / P99 / MAX` latency (omitting `min`).

use core::sync::atomic::{AtomicU32, Ordering};

use super::mcu_pipeline::{
    DEFAULT_MCU_PIPELINE_STAGES, DEFAULT_MCU_PROFILER_WINDOW, McuPipelinePlan, McuStageDesc,
    McuStageKind, StageExecError,
};
use super::mcu_pipeline_config::{
    HotReconfigTable, McuPipelineConfig, PipelineConfigError, PipelineConfigPatch,
    parse_patch_pipeline_path,
};
use super::metrics::StageClock;
use super::stage_timeline::StageTimeline;
use super::stage_window_profiler::WindowStageProfiler;
use super::web_frame::WebFrameError;

/// Default compiled profile count in [`McuPipelineBank::default_profiles`].
pub const DEFAULT_MCU_PIPELINE_BANK_LEN: usize = 4;
/// Sentinel slot index packed into the low 8 bits of the active atomic word when all pipelines
/// are stopped.
pub const PIPELINE_SLOT_NONE: u8 = 0xFF;

const SLOT_MASK: u32 = 0xFF;
const GEN_SHIFT: u32 = 8;
const GEN_MASK: u32 = 0x00FF_FFFF;

#[inline]
const fn pack_active(generation: u32, slot: u8) -> u32 {
    ((generation & GEN_MASK) << GEN_SHIFT) | (slot as u32)
}

#[inline]
const fn unpack_gen(word: u32) -> u32 {
    (word >> GEN_SHIFT) & GEN_MASK
}

#[inline]
const fn unpack_slot(word: u32) -> Option<usize> {
    let raw = (word & SLOT_MASK) as u8;
    if raw == PIPELINE_SLOT_NONE {
        None
    } else {
        Some(raw as usize)
    }
}

/// Parsed REST control route for bare-metal `/v1/pipelines*` endpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum McuPipelineRoute {
    /// `GET /v1/pipelines`
    List,
    /// `GET /v1/pipelines/templates`
    Templates,
    /// `PATCH /v1/pipelines/{id}`
    Patch(u16),
    /// `POST /v1/pipelines/{id}/start`
    Start(u16),
    /// `POST /v1/pipelines/{id}/stop`
    Stop(u16),
}

/// Zero-alloc parser for bare-metal pipeline REST control routes (`/v1/pipelines`,
/// `/v1/pipelines/templates`, `PATCH /v1/pipelines/{id}`, `POST /v1/pipelines/{id}/start`,
/// `POST /v1/pipelines/{id}/stop`).
pub fn parse_pipeline_route(method: &[u8], path: &[u8]) -> Option<McuPipelineRoute> {
    if method == b"GET" {
        if path == b"/v1/pipelines" {
            return Some(McuPipelineRoute::List);
        }
        if path == b"/v1/pipelines/templates" {
            return Some(McuPipelineRoute::Templates);
        }
        return None;
    }
    if method == b"PATCH" {
        return parse_patch_pipeline_path(path).map(McuPipelineRoute::Patch);
    }
    if method == b"POST" {
        if let Some(prefix) = strip_suffix_bytes(path, b"/start") {
            return parse_patch_pipeline_path(prefix).map(McuPipelineRoute::Start);
        }
        if let Some(prefix) = strip_suffix_bytes(path, b"/stop") {
            return parse_patch_pipeline_path(prefix).map(McuPipelineRoute::Stop);
        }
    }
    None
}

#[inline]
fn strip_suffix_bytes<'a>(bytes: &'a [u8], suffix: &[u8]) -> Option<&'a [u8]> {
    if bytes.len() <= suffix.len() {
        return None;
    }
    let split = bytes.len() - suffix.len();
    if &bytes[split..] == suffix {
        Some(&bytes[..split])
    } else {
        None
    }
}

/// Errors returned by [`McuPipelineBank`] control operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PipelineBankError {
    /// No compiled pipeline slot matched the requested numeric `id`.
    NotFound,
    /// Configuration validation or JSON patch parsing failed.
    Config(PipelineConfigError),
}

impl From<PipelineConfigError> for PipelineBankError {
    #[inline]
    fn from(err: PipelineConfigError) -> Self {
        Self::Config(err)
    }
}

/// One compiled pipeline slot inside [`McuPipelineBank`], pairing a static stage plan and template
/// metadata with its own lock-free [`HotReconfigTable`].
pub struct McuPipelineSlot<const STAGES: usize = DEFAULT_MCU_PIPELINE_STAGES> {
    pub id: u16,
    pub slug: &'static str,
    pub label: &'static str,
    pub template: &'static str,
    pub plan: McuPipelinePlan<STAGES>,
    pub default_config: McuPipelineConfig,
    pub config: HotReconfigTable,
}

impl<const STAGES: usize> McuPipelineSlot<STAGES> {
    /// Creates a compiled slot (`const fn` for `static` placement).
    pub const fn new(
        id: u16,
        slug: &'static str,
        label: &'static str,
        template: &'static str,
        plan: McuPipelinePlan<STAGES>,
        default_config: McuPipelineConfig,
    ) -> Self {
        Self {
            id,
            slug,
            label,
            template,
            plan,
            default_config,
            config: HotReconfigTable::new(default_config),
        }
    }
}

/// Zero-alloc, zero-`unsafe`, `#![no_std]` fixed-capacity bank of `N` compiled MCU pipelines with
/// lock-free atomic active-slot switching at frame boundaries.
pub struct McuPipelineBank<const N: usize, const STAGES: usize = DEFAULT_MCU_PIPELINE_STAGES> {
    slots: [McuPipelineSlot<STAGES>; N],
    /// Packed `(switch_generation: 24 bits << 8) | (active_slot: 8 bits, 0xFF = stopped)`.
    active: AtomicU32,
}

impl McuPipelineBank<DEFAULT_MCU_PIPELINE_BANK_LEN, DEFAULT_MCU_PIPELINE_STAGES> {
    /// Builds the 4 standard compiled vision profiles (`const fn` for `static` placement) with
    /// slot `0` (`apriltag-16h5`) initially active:
    /// - `0`: `apriltag-16h5` (60 FPS budget, 6 stages)
    /// - `1`: `apriltag-36h11` (60 FPS budget, 6 stages)
    /// - `2`: `dense-64tag` (30 FPS budget, 6 stages, up to 16 AR cubes)
    /// - `3`: `preview-only` (120 FPS budget, `Detect` & `PoseFilter` bypassed)
    pub const fn default_profiles() -> Self {
        let cfg_16h5 = McuPipelineConfig {
            enabled: true,
            dictionary: 0,
            tag_size_mm: 165,
            min_perimeter_permille: 40,
            ar_cubes_max: 4,
            preview_quality: 75,
        };
        let cfg_36h11 = McuPipelineConfig {
            enabled: true,
            dictionary: 1,
            tag_size_mm: 165,
            min_perimeter_permille: 35,
            ar_cubes_max: 6,
            preview_quality: 75,
        };
        let cfg_dense = McuPipelineConfig {
            enabled: true,
            dictionary: 2,
            tag_size_mm: 100,
            min_perimeter_permille: 20,
            ar_cubes_max: 16,
            preview_quality: 65,
        };
        let cfg_preview = McuPipelineConfig {
            enabled: true,
            dictionary: 0,
            tag_size_mm: 165,
            min_perimeter_permille: 40,
            ar_cubes_max: 0,
            preview_quality: 85,
        };

        let preview_plan = preview_only_plan(3, 8_333);

        Self::new(
            [
                McuPipelineSlot::new(
                    0,
                    "apriltag-16h5",
                    "Fiducial 16h5 Fast",
                    "fiducial-16h5",
                    McuPipelinePlan::default_vision(0, 16_667),
                    cfg_16h5,
                ),
                McuPipelineSlot::new(
                    1,
                    "apriltag-36h11",
                    "Fiducial 36h11 Standard",
                    "fiducial-36h11",
                    McuPipelinePlan::default_vision(1, 16_667),
                    cfg_36h11,
                ),
                McuPipelineSlot::new(
                    2,
                    "dense-64tag",
                    "Dense 64-Tag Multi",
                    "fiducial-dense",
                    McuPipelinePlan::default_vision(2, 33_333),
                    cfg_dense,
                ),
                McuPipelineSlot::new(
                    3,
                    "preview-only",
                    "Preview Stream Only",
                    "preview-only",
                    preview_plan,
                    cfg_preview,
                ),
            ],
            Some(0),
        )
    }
}

const fn preview_only_plan(
    id: u16,
    target_us: u32,
) -> McuPipelinePlan<DEFAULT_MCU_PIPELINE_STAGES> {
    let mut out = McuPipelinePlan::new(id, target_us);
    let descs = [
        McuStageDesc::enabled(McuStageKind::Capture, 0),
        McuStageDesc::enabled(McuStageKind::Isp, 0),
        McuStageDesc::disabled(McuStageKind::Detect, 0),
        McuStageDesc::disabled(McuStageKind::PoseFilter, 0),
        McuStageDesc::enabled(McuStageKind::PreviewEncode, 0),
        McuStageDesc::enabled(McuStageKind::Publish, 0),
    ];
    let mut i = 0;
    while i < descs.len() {
        out = out.with_stage_const(descs[i]);
        i += 1;
    }
    out
}

impl<const N: usize, const STAGES: usize> McuPipelineBank<N, STAGES> {
    /// Creates a pipeline bank with `slots` and optional initially active slot index (`0..N`).
    pub const fn new(slots: [McuPipelineSlot<STAGES>; N], initial_slot: Option<usize>) -> Self {
        let active_byte = match initial_slot {
            Some(idx) if idx < N && idx < (PIPELINE_SLOT_NONE as usize) => idx as u8,
            _ => PIPELINE_SLOT_NONE,
        };
        Self {
            slots,
            active: AtomicU32::new(pack_active(0, active_byte)),
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        N
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        N == 0
    }

    #[inline]
    pub fn slots(&self) -> &[McuPipelineSlot<STAGES>; N] {
        &self.slots
    }

    #[inline]
    pub fn slot(&self, index: usize) -> Option<&McuPipelineSlot<STAGES>> {
        if index < N {
            Some(&self.slots[index])
        } else {
            None
        }
    }

    /// Finds the slot index whose `id` matches `pipeline_id`.
    pub fn find_by_id(&self, pipeline_id: u16) -> Option<usize> {
        let mut i = 0;
        while i < N {
            if self.slots[i].id == pipeline_id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// Returns `(switch_generation, active_slot_index)` atomically in one wait-free load.
    #[inline]
    pub fn active_state(&self) -> (u32, Option<usize>) {
        let w = self.active.load(Ordering::Acquire);
        let slot = unpack_slot(w).filter(|&idx| idx < N);
        (unpack_gen(w), slot)
    }

    #[inline]
    pub fn active_slot(&self) -> Option<usize> {
        self.active_state().1
    }

    #[inline]
    pub fn switch_generation(&self) -> u32 {
        self.active_state().0
    }

    /// Handles `POST /v1/pipelines/{id}/start`: selects the matching compiled pipeline as the
    /// active slot (also re-enabling its config `enabled = true` if previously disabled) and
    /// increments the atomic switch generation for frame-boundary transition.
    pub fn start_by_id(&self, pipeline_id: u16) -> Result<(u32, usize), PipelineBankError> {
        let idx = self
            .find_by_id(pipeline_id)
            .ok_or(PipelineBankError::NotFound)?;
        let (_, cur_cfg) = self.slots[idx].config.load();
        if !cur_cfg.enabled {
            let _ = self.slots[idx]
                .config
                .apply_patch(&PipelineConfigPatch::EMPTY.with_enabled(true))?;
        }
        let next_gen = self.store_active_slot(idx as u8);
        Ok((next_gen, idx))
    }

    /// Handles `POST /v1/pipelines/{id}/stop`: stops `pipeline_id` if currently active (idempotent
    /// if another pipeline or none is active), advancing the atomic switch generation when stopped.
    pub fn stop_by_id(&self, pipeline_id: u16) -> Result<u32, PipelineBankError> {
        let idx = self
            .find_by_id(pipeline_id)
            .ok_or(PipelineBankError::NotFound)?;
        let (cur_gen, cur_slot) = self.active_state();
        if cur_slot == Some(idx) {
            Ok(self.store_active_slot(PIPELINE_SLOT_NONE))
        } else {
            Ok(cur_gen)
        }
    }

    /// Stops whichever pipeline is currently active.
    pub fn stop_all(&self) -> u32 {
        self.store_active_slot(PIPELINE_SLOT_NONE)
    }

    /// Handles `PATCH /v1/pipelines/{id}` using a typed [`PipelineConfigPatch`].
    pub fn patch_by_id(
        &self,
        pipeline_id: u16,
        patch: &PipelineConfigPatch,
    ) -> Result<(u32, McuPipelineConfig), PipelineBankError> {
        let idx = self
            .find_by_id(pipeline_id)
            .ok_or(PipelineBankError::NotFound)?;
        Ok(self.slots[idx].config.apply_patch(patch)?)
    }

    /// Handles `PATCH /v1/pipelines/{id}` directly from a raw JSON patch slice (zero alloc, zero
    /// `core::fmt`).
    pub fn patch_json_by_id(
        &self,
        pipeline_id: u16,
        json: &[u8],
    ) -> Result<(u32, McuPipelineConfig), PipelineBankError> {
        let idx = self
            .find_by_id(pipeline_id)
            .ok_or(PipelineBankError::NotFound)?;
        Ok(self.slots[idx].config.apply_patch_json(json)?)
    }

    #[cfg(target_has_atomic = "32")]
    fn store_active_slot(&self, slot: u8) -> u32 {
        loop {
            let cur = self.active.load(Ordering::Acquire);
            let next_gen = unpack_gen(cur).wrapping_add(1) & GEN_MASK;
            let next_word = pack_active(next_gen, slot);
            if self
                .active
                .compare_exchange_weak(cur, next_word, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return next_gen;
            }
        }
    }

    #[cfg(not(target_has_atomic = "32"))]
    fn store_active_slot(&self, slot: u8) -> u32 {
        let cur = self.active.load(Ordering::Relaxed);
        let next_gen = unpack_gen(cur).wrapping_add(1) & GEN_MASK;
        self.active
            .store(pack_active(next_gen, slot), Ordering::Release);
        next_gen
    }
}

/// Zero-alloc typed inter-stage bus carried across `Capture -> Isp -> Detect -> PoseFilter ->
/// PreviewEncode -> Publish` within a single frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuStageBus {
    pub frame_seq: u32,
    pub capture_ts_us: u32,
    pub width: u16,
    pub height: u16,
    pub mean_luma: u8,
    pub min_luma: u8,
    pub max_luma: u8,
    pub flags: u8,
    pub luma_variance: u16,
    pub detected_tags: u16,
    pub pose_count: u16,
    pub primary_tag_id: u16,
    pub primary_range_mm: u16,
    pub dma_underrun_count: u16,
    pub sensor_error_code: u16,
    pub preview_bytes: u32,
    pub isp_error_mask: u32,
    pub capture_elapsed_us: u32,
}

impl McuStageBus {
    pub const FLAG_FRAME_READY: u8 = 1 << 0;
    pub const FLAG_ISP_DONE: u8 = 1 << 1;
    pub const FLAG_DETECTIONS_READY: u8 = 1 << 2;
    pub const FLAG_POSE_VALID: u8 = 1 << 3;
    pub const FLAG_PREVIEW_READY: u8 = 1 << 4;
    pub const FLAG_PUBLISHED: u8 = 1 << 5;

    pub const EMPTY: Self = Self {
        frame_seq: 0,
        capture_ts_us: 0,
        width: 0,
        height: 0,
        mean_luma: 0,
        min_luma: 0,
        max_luma: 0,
        flags: 0,
        luma_variance: 0,
        detected_tags: 0,
        pose_count: 0,
        primary_tag_id: 0,
        primary_range_mm: 0,
        dma_underrun_count: 0,
        sensor_error_code: 0,
        preview_bytes: 0,
        isp_error_mask: 0,
        capture_elapsed_us: 0,
    };

    /// Resets per-frame stage outputs for the next frame boundary without heap allocation.
    #[inline]
    pub fn begin_frame(&mut self, frame_seq: u32, capture_ts_us: u32) {
        *self = Self {
            frame_seq,
            capture_ts_us,
            ..Self::EMPTY
        };
    }

    /// Populates integer luma statistics observed by capture/ISP for blank-frame monitoring.
    #[inline]
    pub fn set_luma_stats(
        &mut self,
        mean_luma: u8,
        min_luma: u8,
        max_luma: u8,
        luma_variance: u16,
    ) {
        self.mean_luma = mean_luma;
        self.min_luma = min_luma;
        self.max_luma = max_luma;
        self.luma_variance = luma_variance;
    }
}

/// Outcome of one [`McuBankRunner::run_frame`] invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BankFrameOutcome {
    /// No active pipeline (bank stopped or active pipeline's `config.enabled == false`).
    Idle {
        switch_generation: u32,
        active_slot: Option<usize>,
        switched: bool,
    },
    /// Active pipeline executed all enabled stages sequentially and recorded window timings.
    Executed {
        slot_index: usize,
        pipeline_id: u16,
        switch_generation: u32,
        config_generation: u32,
        switched: bool,
        reconfigured: bool,
        total_us: u32,
        stages_run: u8,
        timeline: StageTimeline,
    },
}

/// Zero-alloc frame-boundary multi-pipeline bank executor with independent per-slot sliding-window
/// profilers (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuBankRunner<
    const N: usize,
    const STAGES: usize = DEFAULT_MCU_PIPELINE_STAGES,
    const WINDOW: usize = DEFAULT_MCU_PROFILER_WINDOW,
> {
    applied_switch_gen: u32,
    applied_slot: Option<usize>,
    applied_config_gens: [u32; N],
    active_configs: [McuPipelineConfig; N],
    switch_count: u32,
    frames_executed: u32,
    frames_idle: u32,
    profilers: [WindowStageProfiler<STAGES, WINDOW>; N],
}

impl<const N: usize, const STAGES: usize, const WINDOW: usize> McuBankRunner<N, STAGES, WINDOW> {
    /// Creates a bank runner initialized from `bank`'s starting slot and default configs.
    pub fn new(bank: &McuPipelineBank<N, STAGES>) -> Self {
        let (switch_gen, active_slot) = bank.active_state();
        let mut applied_config_gens = [0u32; N];
        let mut active_configs = [McuPipelineConfig::DEFAULT; N];
        let mut i = 0;
        while i < N {
            let (cg, cfg) = bank.slots[i].config.load();
            applied_config_gens[i] = cg;
            active_configs[i] = cfg;
            i += 1;
        }
        Self {
            applied_switch_gen: switch_gen,
            applied_slot: active_slot,
            applied_config_gens,
            active_configs,
            switch_count: 0,
            frames_executed: 0,
            frames_idle: 0,
            profilers: [WindowStageProfiler::new(); N],
        }
    }

    #[inline]
    pub const fn applied_slot(&self) -> Option<usize> {
        self.applied_slot
    }

    #[inline]
    pub const fn applied_switch_generation(&self) -> u32 {
        self.applied_switch_gen
    }

    #[inline]
    pub const fn switch_count(&self) -> u32 {
        self.switch_count
    }

    #[inline]
    pub const fn frames_executed(&self) -> u32 {
        self.frames_executed
    }

    #[inline]
    pub const fn frames_idle(&self) -> u32 {
        self.frames_idle
    }

    #[inline]
    pub fn slot_config(&self, slot: usize) -> Option<McuPipelineConfig> {
        if slot < N {
            Some(self.active_configs[slot])
        } else {
            None
        }
    }

    #[inline]
    pub fn slot_config_generation(&self, slot: usize) -> Option<u32> {
        if slot < N {
            Some(self.applied_config_gens[slot])
        } else {
            None
        }
    }

    #[inline]
    pub fn slot_profiler(&self, slot: usize) -> Option<&WindowStageProfiler<STAGES, WINDOW>> {
        if slot < N {
            Some(&self.profilers[slot])
        } else {
            None
        }
    }

    /// Applies any pending active-slot switch and per-slot config patch cleanly at the frame
    /// boundary, then executes all enabled stages of the active slot over `bus`.
    pub fn run_frame<C: StageClock, E, F>(
        &mut self,
        bank: &McuPipelineBank<N, STAGES>,
        clock: &C,
        bus: &mut McuStageBus,
        mut exec_stage: F,
    ) -> Result<BankFrameOutcome, StageExecError<E>>
    where
        F: FnMut(usize, usize, McuStageKind, &McuPipelineConfig, &mut McuStageBus) -> Result<(), E>,
    {
        let (switch_gen, active_slot) = bank.active_state();
        let switched = switch_gen != self.applied_switch_gen || active_slot != self.applied_slot;
        if switched {
            self.applied_switch_gen = switch_gen;
            self.applied_slot = active_slot;
            self.switch_count = self.switch_count.saturating_add(1);
        }

        let Some(slot_idx) = self.applied_slot else {
            self.frames_idle = self.frames_idle.saturating_add(1);
            return Ok(BankFrameOutcome::Idle {
                switch_generation: switch_gen,
                active_slot: None,
                switched,
            });
        };

        let slot = &bank.slots[slot_idx];
        let mut reconfigured = false;
        if slot.config.generation() != self.applied_config_gens[slot_idx] {
            let (cg, cfg) = slot.config.load();
            if cg != self.applied_config_gens[slot_idx] {
                self.applied_config_gens[slot_idx] = cg;
                self.active_configs[slot_idx] = cfg;
                reconfigured = true;
            }
        }

        let cfg = self.active_configs[slot_idx];
        let config_generation = self.applied_config_gens[slot_idx];
        if !cfg.enabled {
            self.frames_idle = self.frames_idle.saturating_add(1);
            return Ok(BankFrameOutcome::Idle {
                switch_generation: switch_gen,
                active_slot: Some(slot_idx),
                switched,
            });
        }

        let mut timeline = StageTimeline::EMPTY;
        let mut total_us: u32 = 0;
        let mut stages_run: u8 = 0;
        let plan_stages = slot.plan.stages();

        let mut i = 0;
        while i < plan_stages.len() {
            let desc = plan_stages[i];
            if desc.enabled {
                let start = clock.now_us();
                let res = exec_stage(slot_idx, i, desc.kind, &cfg, bus);
                let elapsed = clock.now_us().wrapping_sub(start);
                if desc.kind == McuStageKind::Capture && bus.capture_elapsed_us == 0 {
                    bus.capture_elapsed_us = elapsed;
                }
                let _ = self.profilers[slot_idx].record_stage(i, elapsed);
                let _ = timeline.record(desc.kind.to_stage_id(), elapsed);
                total_us = total_us.saturating_add(elapsed);
                stages_run = stages_run.saturating_add(1);
                if let Err(error) = res {
                    self.profilers[slot_idx].record_frame_total(total_us);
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

        self.profilers[slot_idx].record_frame_total(total_us);
        self.frames_executed = self.frames_executed.saturating_add(1);
        Ok(BankFrameOutcome::Executed {
            slot_index: slot_idx,
            pipeline_id: slot.id,
            switch_generation: switch_gen,
            config_generation,
            switched,
            reconfigured,
            total_us,
            stages_run,
            timeline,
        })
    }

    /// Serializes the full `GET /v1/pipelines` JSON response directly into `out` with zero heap,
    /// zero `core::fmt`, zero float, and zero `u64` division (strictly `AVG / P50 / P90 / P99 / MAX`,
    /// omitting `min`).
    pub fn write_pipelines_json_no_std(
        &self,
        bank: &McuPipelineBank<N, STAGES>,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        super::mcu_stage_snapshot::write_pipelines_json_no_std(self, bank, out)
    }
}
