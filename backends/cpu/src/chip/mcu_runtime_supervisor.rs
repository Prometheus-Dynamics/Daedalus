//! Zero-alloc, zero-`unsafe`, `#![no_std]` unified single-step frame orchestrator
//! ([`McuRuntimeSupervisor`]).
//!
//! Combines the full bare-metal chip runtime suite ([`McuFramePacer`], [`McuThermalGuard`],
//! [`McuFrameBudgetGuard`], [`McuFaultWatchdog`], [`McuDiagRing`], [`McuTelemetryMux`], and
//! 4-stage [`WindowStageProfiler`]) behind a 2-call firmware loop (`begin_frame` / `end_frame`)
//! and a single zero-`core::fmt` status JSON writer ([`McuRuntimeSupervisor::write_supervisor_json`],
//! strictly omitting any `min` keys).

use super::mcu_diag_ring::{DiagFreezePolicy, McuDiagRing};
use super::mcu_fault_event::{
    FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN, FAULT_BIT_ISP_ERROR,
    FAULT_BIT_SENSOR_ERROR, FAULT_MASK_ALL, McuCameraFault, McuFrameHealthSample,
};
use super::mcu_fault_watchdog::{McuFaultWatchdog, McuFaultWatchdogConfig, McuWatchdogOutcome};
use super::mcu_frame_budget::{FrameBudgetOutcome, McuFrameBudgetConfig, McuFrameBudgetGuard};
use super::mcu_pacer_thermal::{
    DEFAULT_PACER_WINDOW, FramePacerSample, McuFramePacer, McuFramePacerConfig, McuThermalConfig,
    McuThermalGuard, McuThermalState, ThermalTransition, write_pacer_thermal_json,
};
use super::mcu_pipeline::{
    McuPipelineConfig, McuPipelinePlan, McuStageDesc, McuStageKind, write_window_stats_json,
};
use super::mcu_pipeline_bank::{McuPipelineBank, McuPipelineSlot};
use super::mcu_stage_snapshot::{MAX_SNAPSHOT_STAGES, McuStageSnapshot, McuStageSnapshotEntry};
use super::mcu_telemetry_mux::{McuTelemetryMux, McuTelemetryMuxConfig, TelemetryMuxTick};
use super::stage_window_profiler::WindowStageProfiler;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::WireError;

/// Default diagnostic flight-recorder ring depth (`32` faults / `32` snapshots).
pub const DEFAULT_SUPERVISOR_RING: usize = 32;
/// Number of pipeline stages recorded by [`McuRuntimeSupervisor::end_frame`] (`[Capture, Isp,
/// Detect, Publish]`).
pub const SUPERVISOR_STAGES: usize = 4;

const THERMAL_CRITICAL_SENSOR_CODE: u16 = 0x5448;
const STAGE_KINDS: [McuStageKind; SUPERVISOR_STAGES] = [
    McuStageKind::Capture,
    McuStageKind::Isp,
    McuStageKind::Detect,
    McuStageKind::Publish,
];

/// Declarative configuration bundle for [`McuRuntimeSupervisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuSupervisorConfig {
    pub pipeline_id: u16,
    pub pacer: McuFramePacerConfig,
    pub thermal: McuThermalConfig,
    pub budget: McuFrameBudgetConfig,
    pub watchdog: McuFaultWatchdogConfig,
    pub diag_policy: DiagFreezePolicy,
    pub mux: McuTelemetryMuxConfig,
    /// Estimated microseconds for optional preview encoding (used by `begin_frame` budget gate).
    pub preview_est_us: u32,
    /// Estimated microseconds for optional HUD/AR overlays (used by `begin_frame` budget gate).
    pub overlay_est_us: u32,
}

impl McuSupervisorConfig {
    /// 30 FPS baseline supervisor configuration (`33_333` us period, `2_500` us commit reserve,
    /// `65/75/85 C` thermal ladder, 1 Hz `0x1B` pacing, `250 ms -> 8 s` fault repeat backoff).
    pub const PRESET_30FPS: Self = Self {
        pipeline_id: 0,
        pacer: McuFramePacerConfig::PRESET_30FPS,
        thermal: McuThermalConfig::DEFAULT,
        budget: McuFrameBudgetConfig::PRESET_30FPS,
        watchdog: McuFaultWatchdogConfig::DEFAULT,
        diag_policy: DiagFreezePolicy::DEFAULT,
        mux: McuTelemetryMuxConfig::DEFAULT,
        preview_est_us: 3_000,
        overlay_est_us: 1_500,
    };

    /// 60 FPS baseline supervisor configuration (`16_667` us period, `2_500` us commit reserve).
    pub const PRESET_60FPS: Self = Self {
        pipeline_id: 0,
        pacer: McuFramePacerConfig::PRESET_60FPS,
        thermal: McuThermalConfig::DEFAULT,
        budget: McuFrameBudgetConfig::PRESET_60FPS,
        watchdog: McuFaultWatchdogConfig::DEFAULT,
        diag_policy: DiagFreezePolicy::DEFAULT,
        mux: McuTelemetryMuxConfig::DEFAULT,
        preview_est_us: 2_500,
        overlay_est_us: 1_200,
    };
}

impl Default for McuSupervisorConfig {
    fn default() -> Self {
        Self::PRESET_30FPS
    }
}

/// Deterministic per-frame execution plan returned by [`McuRuntimeSupervisor::begin_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFramePlan {
    pub frame_seq: u32,
    pub halt_capture: bool,
    pub run_detect: bool,
    pub run_overlays: bool,
    pub run_preview: bool,
    pub discovery_budget_us: u32,
    pub thermal_state: McuThermalState,
    pub active_fault: McuCameraFault,
}

impl McuFramePlan {
    pub const EMPTY: Self = Self {
        frame_seq: 0,
        halt_capture: false,
        run_detect: true,
        run_overlays: true,
        run_preview: true,
        discovery_budget_us: 0,
        thermal_state: McuThermalState::Nominal,
        active_fault: McuCameraFault::None,
    };
}

/// Combined end-of-frame telemetry & health outcome returned by
/// [`McuRuntimeSupervisor::end_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuSupervisorTick {
    pub frame_seq: u32,
    pub pacer: FramePacerSample,
    pub budget: FrameBudgetOutcome,
    pub watchdog: McuWatchdogOutcome,
    pub thermal: ThermalTransition,
    pub mux: TelemetryMuxTick,
    pub detections: u16,
}

impl McuSupervisorTick {
    /// Returns `true` if either a `0x1C` fault event or `0x1B` stage snapshot is ready to emit.
    #[inline]
    pub const fn has_wire_output(&self) -> bool {
        self.mux.has_output()
    }

    /// Returns `true` if a rate-paced or critical-edge `0x1B` stage snapshot is ready to emit.
    #[inline]
    pub const fn has_stage_snapshot(&self) -> bool {
        self.mux.snapshot.is_some()
    }

    /// Returns `true` if an edge-triggered or backoff-elapsed `0x1C` fault frame is ready to emit.
    #[inline]
    pub const fn has_fault_event(&self) -> bool {
        self.mux.fault.is_some()
    }

    /// Encodes any emitted `0x1C` fault and/or `0x1B` snapshot contiguously into `out` (max
    /// [`super::MAX_MUX_WIRE_LEN`] = `232` bytes).
    #[inline]
    pub fn encode_wire_frames(&self, out: &mut [u8]) -> Result<usize, WireError> {
        self.mux.encode_wire_frames(out)
    }
}

/// Zero-alloc `#![no_std]` unified single-step MCU runtime orchestrator (`begin_frame` /
/// `end_frame` / `write_supervisor_json`).
pub struct McuRuntimeSupervisor<
    const WINDOW: usize = DEFAULT_PACER_WINDOW,
    const RING: usize = DEFAULT_SUPERVISOR_RING,
> {
    config: McuSupervisorConfig,
    bank: McuPipelineBank<1, SUPERVISOR_STAGES>,
    pacer: McuFramePacer<WINDOW>,
    thermal: McuThermalGuard,
    budget: McuFrameBudgetGuard,
    watchdog: McuFaultWatchdog,
    diag_ring: McuDiagRing<RING, RING>,
    mux: McuTelemetryMux,
    stage_profiler: WindowStageProfiler<SUPERVISOR_STAGES, WINDOW>,
    frame_seq: u32,
    pending_csi_fault_flags: u32,
    pending_thermal_critical: bool,
    last_plan: McuFramePlan,
    last_detections: u16,
    total_detections: u32,
    halted_frames: u32,
}

impl<const WINDOW: usize, const RING: usize> Default for McuRuntimeSupervisor<WINDOW, RING> {
    fn default() -> Self {
        Self::for_30fps()
    }
}

impl<const WINDOW: usize, const RING: usize> McuRuntimeSupervisor<WINDOW, RING> {
    /// Creates a new supervisor (`const fn` for direct `static` placement in bare-metal firmware).
    pub const fn new(config: McuSupervisorConfig) -> Self {
        let plan = build_supervisor_plan(config.pipeline_id, config.pacer.target_period_us);
        let slot = McuPipelineSlot::new(
            config.pipeline_id,
            "supervised",
            "Supervised Vision Pipeline",
            "supervised",
            plan,
            McuPipelineConfig::DEFAULT,
        );
        Self {
            config,
            bank: McuPipelineBank::new([slot], Some(0)),
            pacer: McuFramePacer::new(config.pacer),
            thermal: McuThermalGuard::new(config.thermal),
            budget: McuFrameBudgetGuard::new(config.budget),
            watchdog: McuFaultWatchdog::new(config.watchdog),
            diag_ring: McuDiagRing::with_policy(config.diag_policy),
            mux: McuTelemetryMux::new(config.mux),
            stage_profiler: WindowStageProfiler::new(),
            frame_seq: 0,
            pending_csi_fault_flags: 0,
            pending_thermal_critical: false,
            last_plan: McuFramePlan::EMPTY,
            last_detections: 0,
            total_detections: 0,
            halted_frames: 0,
        }
    }

    #[inline]
    pub const fn for_30fps() -> Self {
        Self::new(McuSupervisorConfig::PRESET_30FPS)
    }

    #[inline]
    pub const fn for_60fps() -> Self {
        Self::new(McuSupervisorConfig::PRESET_60FPS)
    }

    #[inline]
    pub const fn config(&self) -> McuSupervisorConfig {
        self.config
    }

    #[inline]
    pub const fn frame_seq(&self) -> u32 {
        self.frame_seq
    }

    #[inline]
    pub const fn last_plan(&self) -> McuFramePlan {
        self.last_plan
    }

    #[inline]
    pub const fn last_detections(&self) -> u16 {
        self.last_detections
    }

    #[inline]
    pub const fn total_detections(&self) -> u32 {
        self.total_detections
    }

    #[inline]
    pub const fn halted_frames(&self) -> u32 {
        self.halted_frames
    }

    #[inline]
    pub const fn pacer(&self) -> &McuFramePacer<WINDOW> {
        &self.pacer
    }

    #[inline]
    pub const fn thermal(&self) -> &McuThermalGuard {
        &self.thermal
    }

    #[inline]
    pub const fn budget(&self) -> &McuFrameBudgetGuard {
        &self.budget
    }

    #[inline]
    pub const fn watchdog(&self) -> &McuFaultWatchdog {
        &self.watchdog
    }

    #[inline]
    pub const fn diag_ring(&self) -> &McuDiagRing<RING, RING> {
        &self.diag_ring
    }

    #[inline]
    pub fn diag_ring_mut(&mut self) -> &mut McuDiagRing<RING, RING> {
        &mut self.diag_ring
    }

    #[inline]
    pub const fn mux(&self) -> &McuTelemetryMux {
        &self.mux
    }

    #[inline]
    pub const fn stage_profiler(&self) -> &WindowStageProfiler<SUPERVISOR_STAGES, WINDOW> {
        &self.stage_profiler
    }

    /// Resets all runtime counters, windows, flight-recorder ring, and telemetry timers.
    pub fn reset(&mut self) {
        self.pacer.reset();
        self.thermal.reset();
        self.budget.reset_counters();
        let _ = self.watchdog.force_recover(&self.bank);
        self.diag_ring.clear();
        self.mux.reset();
        self.stage_profiler.reset();
        self.frame_seq = 0;
        self.pending_csi_fault_flags = 0;
        self.pending_thermal_critical = false;
        self.last_plan = McuFramePlan::EMPTY;
        self.last_detections = 0;
        self.total_detections = 0;
        self.halted_frames = 0;
    }

    /// Starts one frame cycle: updates [`McuThermalGuard`], evaluates [`McuFrameBudgetGuard`] and
    /// [`McuFaultWatchdog`], and returns a deterministic [`McuFramePlan`].
    ///
    /// If [`McuThermalState::CriticalShutdown`] is entered, automatically raises a critical
    /// thermal fault in the watchdog, records it, and freezes [`McuDiagRing`] so pre-shutdown
    /// stage timings are preserved.
    pub fn begin_frame(
        &mut self,
        vsync_ts_us: u64,
        temp_deci_c: i16,
        csi_fault_flags: u32,
    ) -> McuFramePlan {
        self.frame_seq = self.frame_seq.wrapping_add(1);
        if self.frame_seq == 0 {
            self.frame_seq = 1;
        }
        self.budget.begin_frame(vsync_ts_us as u32);
        self.pending_csi_fault_flags = csi_fault_flags;

        let tr = self.thermal.record_temp_dc(temp_deci_c);
        let pol = tr.policy;

        if pol.halt_capture {
            self.pending_thermal_critical = true;
            self.halted_frames = self.halted_frames.saturating_add(1);
            let crit_sample = self.build_health_sample(0, csi_fault_flags, true);
            let wd_out = self.watchdog.observe_sample(&self.bank, &crit_sample);
            let snap = self.build_stage_snapshot(false);
            let _ = self.diag_ring.record_frame(snap, &wd_out);
            self.diag_ring.freeze();

            let plan = McuFramePlan {
                frame_seq: self.frame_seq,
                halt_capture: true,
                run_detect: false,
                run_overlays: false,
                run_preview: false,
                discovery_budget_us: 0,
                thermal_state: tr.state,
                active_fault: if wd_out.primary_fault != McuCameraFault::None {
                    wd_out.primary_fault
                } else {
                    McuCameraFault::SensorError
                },
            };
            self.last_plan = plan;
            return plan;
        }

        self.pending_thermal_critical = false;
        let usable = self.budget.config().usable_budget_us();
        let seq = self.frame_seq;

        let run_detect = stride_admits(seq, pol.detect_stride);
        let run_overlays =
            pol.allow_overlays && self.budget.can_admit(0, self.config.overlay_est_us);
        let preview_thermal_ok = stride_admits(seq, pol.preview_stride);
        let overlay_cost = if run_overlays {
            self.config.overlay_est_us
        } else {
            0
        };
        let run_preview = preview_thermal_ok
            && self
                .budget
                .can_admit(overlay_cost, self.config.preview_est_us);
        let preview_cost = if run_preview {
            self.config.preview_est_us
        } else {
            0
        };

        let mut discovery_budget_us = if run_detect {
            usable.saturating_sub(overlay_cost.saturating_add(preview_cost))
        } else {
            0
        };
        if tr.state == McuThermalState::HotThrottle {
            discovery_budget_us >>= 1;
        }

        let csi_mask = csi_flags_to_mask(csi_fault_flags);
        let active_fault = if csi_mask != 0 {
            McuCameraFault::from_mask(csi_mask)
        } else if !self.watchdog.is_healthy() {
            self.watchdog
                .last_event()
                .map_or(McuCameraFault::None, |ev| ev.primary_fault)
        } else {
            McuCameraFault::None
        };

        let plan = McuFramePlan {
            frame_seq: seq,
            halt_capture: false,
            run_detect,
            run_overlays,
            run_preview,
            discovery_budget_us,
            thermal_state: tr.state,
            active_fault,
        };
        self.last_plan = plan;
        plan
    }

    /// Completes one frame cycle: updates [`McuFramePacer`], 4-stage [`WindowStageProfiler`],
    /// [`McuFrameBudgetGuard`], [`McuThermalGuard`], [`McuFaultWatchdog`], [`McuDiagRing`], and
    /// [`McuTelemetryMux`] in one deterministic zero-alloc call.
    pub fn end_frame(
        &mut self,
        vsync_ts_us: u64,
        active_compute_us: u32,
        wait_us: u32,
        stage_us: [u32; SUPERVISOR_STAGES],
        detections: u16,
        temp_deci_c: i16,
    ) -> McuSupervisorTick {
        if self.frame_seq == 0 {
            self.frame_seq = 1;
        }
        let pacer_sample = self
            .pacer
            .record_frame(vsync_ts_us, active_compute_us, wait_us);
        let mut i = 0;
        while i < SUPERVISOR_STAGES {
            let _ = self.stage_profiler.record_stage(i, stage_us[i]);
            i += 1;
        }
        self.stage_profiler.record_frame_total(active_compute_us);

        let budget_out = self.budget.finish_frame(active_compute_us);
        let thermal_tr = self.thermal.record_temp_dc(temp_deci_c);
        let thermal_crit =
            self.pending_thermal_critical || thermal_tr.state == McuThermalState::CriticalShutdown;

        let health_sample =
            self.build_health_sample(stage_us[0], self.pending_csi_fault_flags, thermal_crit);
        let wd_out = self.watchdog.observe_sample(&self.bank, &health_sample);

        let snap = self.build_stage_snapshot(!thermal_crit);
        let mux_tick = self
            .mux
            .on_snapshot(vsync_ts_us as u32, snap, &wd_out, &mut self.diag_ring);
        if thermal_crit {
            self.diag_ring.freeze();
        }

        self.last_detections = detections;
        self.total_detections = self.total_detections.saturating_add(u32::from(detections));
        self.pending_csi_fault_flags = 0;
        self.pending_thermal_critical = false;

        McuSupervisorTick {
            frame_seq: self.frame_seq,
            pacer: pacer_sample,
            budget: budget_out,
            watchdog: wd_out,
            thermal: thermal_tr,
            mux: mux_tick,
            detections,
        }
    }

    /// Writes a compact zero-`core::fmt` unified status JSON document into `out`, strictly
    /// omitting any `min` keys. Returns `Some(bytes_written)` or `None` if `out` is too small.
    pub fn write_supervisor_json(&self, out: &mut [u8]) -> Option<usize> {
        self.write_supervisor_json_res(out).ok()
    }

    fn write_supervisor_json_res(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let mut pos = 0usize;
        let plan = self.last_plan;

        pos += write_chunk(out, pos, |w| {
            w.bytes(b"{\"frame_seq\":")?;
            w.u32(self.frame_seq)?;
            w.bytes(b",\"pipeline_id\":")?;
            w.u32(u32::from(self.config.pipeline_id))?;
            w.bytes(b",\"detections\":")?;
            w.u32(u32::from(self.last_detections))?;
            w.bytes(b",\"total_detections\":")?;
            w.u32(self.total_detections)?;
            w.bytes(b",\"halted_frames\":")?;
            w.u32(self.halted_frames)?;
            w.bytes(b",\"plan\":{\"halt_capture\":")?;
            w.bool_lit(plan.halt_capture)?;
            w.bytes(b",\"run_detect\":")?;
            w.bool_lit(plan.run_detect)?;
            w.bytes(b",\"run_overlays\":")?;
            w.bool_lit(plan.run_overlays)?;
            w.bytes(b",\"run_preview\":")?;
            w.bool_lit(plan.run_preview)?;
            w.bytes(b",\"discovery_budget_us\":")?;
            w.u32(plan.discovery_budget_us)?;
            w.bytes(b"},\"pacer_thermal\":")
        })?;

        pos += {
            let (_, tail) = out.split_at_mut(pos);
            write_pacer_thermal_json(&self.pacer, &self.thermal, tail)?
        };

        pos += write_chunk(out, pos, |w| w.bytes(b",\"budget\":"))?;
        pos += {
            let (_, tail) = out.split_at_mut(pos);
            self.budget.write_budget_json_no_std(tail)?
        };

        pos += write_chunk(out, pos, |w| w.bytes(b",\"watchdog\":"))?;
        pos += {
            let (_, tail) = out.split_at_mut(pos);
            self.watchdog.write_health_json_no_std(tail)?
        };

        pos += write_chunk(out, pos, |w| {
            w.bytes(b",\"stages\":[")?;
            let mut i = 0;
            while i < SUPERVISOR_STAGES {
                if i > 0 {
                    w.byte(b',')?;
                }
                w.bytes(b"{\"kind\":\"")?;
                w.bytes(STAGE_KINDS[i].short_name().as_bytes())?;
                w.bytes(b"\",\"stats\":")?;
                if let Some(st) = self.stage_profiler.stage_stats(i) {
                    write_window_stats_json(w, &st)?;
                } else {
                    w.bytes(b"null")?;
                }
                w.byte(b'}')?;
                i += 1;
            }
            w.bytes(b"],\"diag_ring\":{\"frozen\":")?;
            w.bool_lit(self.diag_ring.is_frozen())?;
            w.bytes(b",\"fault_count\":")?;
            w.u32(self.diag_ring.fault_len() as u32)?;
            w.bytes(b",\"snapshot_count\":")?;
            w.u32(self.diag_ring.snapshot_len() as u32)?;
            w.bytes(b"},\"mux\":{\"snapshots_emitted\":")?;
            w.u32(self.mux.snapshots_emitted())?;
            w.bytes(b",\"faults_emitted\":")?;
            w.u32(self.mux.faults_emitted())?;
            w.bytes(b",\"faults_suppressed\":")?;
            w.u32(self.mux.faults_suppressed())?;
            w.bytes(b"}}")
        })?;

        Ok(pos)
    }

    fn build_health_sample(
        &self,
        capture_stage_us: u32,
        csi_fault_flags: u32,
        thermal_critical: bool,
    ) -> McuFrameHealthSample {
        let timeout_flag = (csi_fault_flags & u32::from(FAULT_BIT_CSI_TIMEOUT)) != 0;
        let isp_flag = (csi_fault_flags & u32::from(FAULT_BIT_ISP_ERROR)) != 0
            || (csi_fault_flags & !u32::from(FAULT_MASK_ALL)) != 0;
        let blank_flag = (csi_fault_flags & u32::from(FAULT_BIT_BLANK_FRAME)) != 0;
        let dma_flag = (csi_fault_flags & u32::from(FAULT_BIT_DMA_UNDERRUN)) != 0;
        let sensor_flag = (csi_fault_flags & u32::from(FAULT_BIT_SENSOR_ERROR)) != 0;

        let capture_elapsed_us = if timeout_flag {
            let lim = self.watchdog.config().capture_timeout_us;
            if capture_stage_us > lim {
                capture_stage_us
            } else {
                lim
            }
        } else {
            capture_stage_us
        };
        let (min_luma, max_luma, luma_variance) = if blank_flag {
            (0, 0, 0)
        } else {
            (16, 224, 512)
        };
        let sensor_error_code = if thermal_critical {
            THERMAL_CRITICAL_SENSOR_CODE
        } else if sensor_flag {
            1
        } else {
            0
        };

        McuFrameHealthSample {
            active_slot: 0,
            pipeline_id: self.config.pipeline_id,
            frame_seq: self.frame_seq,
            capture_elapsed_us,
            isp_error_mask: if isp_flag { csi_fault_flags } else { 0 },
            min_luma,
            max_luma,
            luma_variance,
            dma_underrun_count: u16::from(dma_flag),
            sensor_error_code,
            frame_present: !thermal_critical,
            stage_exec_err: thermal_critical,
        }
    }

    fn build_stage_snapshot(&self, running: bool) -> McuStageSnapshot {
        let frame_stats = self.stage_profiler.frame_stats();
        let mut stages = [McuStageSnapshotEntry::EMPTY; MAX_SNAPSHOT_STAGES];
        let mut i = 0;
        while i < SUPERVISOR_STAGES {
            if let Some(st) = self.stage_profiler.stage_stats(i) {
                stages[i] = McuStageSnapshotEntry {
                    kind: STAGE_KINDS[i],
                    flags: McuStageSnapshotEntry::FLAG_ENABLED,
                    avg_us: st.avg_us,
                    p50_us: st.p50_us,
                    p90_us: st.p90_us,
                    p99_us: st.p99_us,
                    max_us: st.max_us,
                };
            }
            i += 1;
        }
        let mut flags = 0u16;
        if running {
            flags |= McuStageSnapshot::FLAG_RUNNING;
        }
        if self.config.pacer.target_period_us > 0
            && frame_stats.max_us > self.config.pacer.target_period_us
        {
            flags |= McuStageSnapshot::FLAG_OVERRUN;
        }
        McuStageSnapshot {
            active_slot: 0,
            stage_count: SUPERVISOR_STAGES as u8,
            pipeline_id: self.config.pipeline_id,
            flags,
            config_generation: 0,
            frame_seq: self.frame_seq,
            frame_avg_us: frame_stats.avg_us,
            frame_p50_us: frame_stats.p50_us,
            frame_p90_us: frame_stats.p90_us,
            frame_p99_us: frame_stats.p99_us,
            frame_max_us: frame_stats.max_us,
            stages,
        }
    }
}

const fn build_supervisor_plan(id: u16, target_us: u32) -> McuPipelinePlan<SUPERVISOR_STAGES> {
    let mut plan = McuPipelinePlan::new(id, target_us);
    let mut i = 0;
    while i < SUPERVISOR_STAGES {
        plan = plan.with_stage_const(McuStageDesc::enabled(STAGE_KINDS[i], 0));
        i += 1;
    }
    plan
}

#[inline]
const fn stride_admits(frame_seq: u32, stride: u8) -> bool {
    match stride {
        0 => false,
        1 => true,
        s => match frame_seq.checked_rem(s as u32) {
            Some(rem) => rem == 0,
            None => false,
        },
    }
}

#[inline]
const fn csi_flags_to_mask(csi_fault_flags: u32) -> u8 {
    let mut mask = (csi_fault_flags as u8) & FAULT_MASK_ALL;
    if (csi_fault_flags & !(FAULT_MASK_ALL as u32)) != 0 {
        mask |= FAULT_BIT_ISP_ERROR;
    }
    mask
}

#[inline]
fn write_chunk<F>(out: &mut [u8], pos: usize, f: F) -> Result<usize, WebFrameError>
where
    F: FnOnce(&mut ByteWriter<'_>) -> Result<(), WebFrameError>,
{
    if pos > out.len() {
        return Err(WebFrameError);
    }
    let (_, tail) = out.split_at_mut(pos);
    let mut w = ByteWriter::new(tail);
    f(&mut w)?;
    Ok(w.len())
}
