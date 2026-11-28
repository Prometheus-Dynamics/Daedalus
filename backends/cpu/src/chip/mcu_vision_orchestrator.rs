//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` one-call
//! real-time vision runtime orchestrator ([`McuVisionRuntimeOrchestrator`]).
//!
//! Composes [`McuCommandQueue`], [`McuVisionModeController`], [`McuFrameBudgetGovernor`],
//! [`McuCameraFaultDetector`], [`McuThermalPowerBudget`], [`McuDiagnosticAlertEngine`], and
//! [`McuTelemetryBundleWriter`] into a single deterministic frame-boundary tick for bare-metal
//! RISC-V and Cortex-M vision pipelines.

use super::mcu_alert_engine::{
    AlertPolicyConfig, AlertSeverity, AlertSummary, McuDiagnosticAlertEngine, write_alerts_json,
};
use super::mcu_camera_fault::{
    CameraFaultConfig, CameraFaultState, CameraRecoveryAction, McuCameraFaultDetector,
};
use super::mcu_command_queue::{
    CmdAckStatus, CmdEnqueueOutcome, ControlCmdKind, McuCommandAck, McuCommandQueue,
    McuControlCommand,
};
use super::mcu_frame_budget_governor::{
    BudgetPressure, FrameBudgetGovernorConfig, FrameStageCosts, McuFrameBudgetGovernor,
    StageBudgetHints,
};
use super::mcu_telemetry_bundle::{
    MCU_DIAGNOSTICS_SCHEMA_VERSION, McuDiagnosticsBundle, McuTelemetryBundleWriter,
};
use super::mcu_thermal_power::{
    McuThermalPowerBudget, ThermalPowerBudgetConfig, ThermalPowerSample, ThermalZone,
};
use super::mcu_vision_mode::{McuVisionModeController, ModeInterlocks, VisionMode};
use super::web_frame::WebFrameError;

/// Command queue depth inside [`McuVisionRuntimeOrchestrator`].
pub const ORCHESTRATOR_CMD_CAP: usize = 8;
/// Recent acknowledgement & command-latency window depth inside [`McuVisionRuntimeOrchestrator`].
pub const ORCHESTRATOR_ACK_WINDOW: usize = 16;
/// Rolling telemetry window depth for frame budget, camera fault, and thermal governors.
pub const ORCHESTRATOR_STATS_WINDOW: usize = 32;
/// Maximum prioritized alerts retained per frame tick.
pub const ORCHESTRATOR_MAX_ALERTS: usize = 8;

/// Unified configuration for [`McuVisionRuntimeOrchestrator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeOrchestratorConfig {
    pub initial_mode: VisionMode,
    pub calib_supported: bool,
    pub frame_budget: FrameBudgetGovernorConfig,
    pub camera_fault: CameraFaultConfig,
    pub thermal_power: ThermalPowerBudgetConfig,
    pub alert_policy: AlertPolicyConfig,
    pub schema_version: u8,
}

impl Default for RuntimeOrchestratorConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeOrchestratorConfig {
    /// Balanced 30 Hz embedded vision orchestrator defaults (`const fn`).
    pub const fn new() -> Self {
        Self {
            initial_mode: VisionMode::Idle,
            calib_supported: true,
            frame_budget: FrameBudgetGovernorConfig::for_30hz(),
            camera_fault: CameraFaultConfig::new(),
            thermal_power: ThermalPowerBudgetConfig::new(),
            alert_policy: AlertPolicyConfig::new(),
            schema_version: MCU_DIAGNOSTICS_SCHEMA_VERSION,
        }
    }
}

/// Per-frame telemetry and work hints supplied to [`McuVisionRuntimeOrchestrator::tick_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeFrameInput {
    pub now_us: u64,
    pub dt_ms: u32,
    pub capture_ok: bool,
    pub capture_us: u32,
    pub camera_fault_flags: u16,
    pub prev_stage_costs: FrameStageCosts,
    pub tracked_count: u16,
    pub budget_hints: StageBudgetHints,
    pub soc_temp_c_x10: i16,
    pub power_mw: Option<u32>,
    pub ambient_c_x10: Option<i16>,
}

impl Default for RuntimeFrameInput {
    fn default() -> Self {
        Self::nominal(0)
    }
}

impl RuntimeFrameInput {
    /// Creates a clean nominal 30 Hz frame input at `now_us` (`const fn`).
    pub const fn nominal(now_us: u64) -> Self {
        Self {
            now_us,
            dt_ms: 33,
            capture_ok: true,
            capture_us: 10_000,
            camera_fault_flags: 0,
            prev_stage_costs: FrameStageCosts {
                detect_us: 8_000,
                overlay_us: 1_000,
                encode_us: 3_000,
                io_us: 500,
                total_us: 12_500,
            },
            tracked_count: 1,
            budget_hints: StageBudgetHints::new(),
            soc_temp_c_x10: 420,
            power_mw: None,
            ambient_c_x10: None,
        }
    }
}

/// Merged per-frame execution & health plan returned by
/// [`McuVisionRuntimeOrchestrator::tick_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeFramePlan {
    pub active_mode: VisionMode,
    pub run_discovery_slice: bool,
    pub run_preview_encode: bool,
    pub run_hud_redraw: bool,
    pub max_fallback_rois: u8,
    pub camera_recovery: CameraRecoveryAction,
    pub camera_backoff_us: u32,
    pub target_fps_cap_x10: u16,
    pub discovery_stride: u8,
    pub led_duty_permille: u16,
    pub fan_duty_permille: u16,
    pub thermal_zone: ThermalZone,
    pub thermal_throttled: bool,
    pub budget_pressure: BudgetPressure,
    pub healthy_for_production: bool,
    pub highest_severity: Option<AlertSeverity>,
    pub alert_bitmask: u32,
    pub alert_count: u8,
    /// Command popped on this tick (for external hardware commands like `SetExposure`/`SetAwbMode`).
    pub last_dispatched_cmd: Option<McuControlCommand>,
    /// Acknowledgement recorded on this tick (for handled mode & `ClearFaults` commands).
    pub last_ack: Option<McuCommandAck>,
}

/// Zero-alloc `#![no_std]` one-call real-time vision runtime orchestrator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuVisionRuntimeOrchestrator {
    cfg: RuntimeOrchestratorConfig,
    cmd_queue: McuCommandQueue<ORCHESTRATOR_CMD_CAP, ORCHESTRATOR_ACK_WINDOW>,
    vision_mode: McuVisionModeController,
    frame_budget: McuFrameBudgetGovernor<ORCHESTRATOR_STATS_WINDOW>,
    camera_fault: McuCameraFaultDetector<ORCHESTRATOR_STATS_WINDOW>,
    thermal_power: McuThermalPowerBudget<ORCHESTRATOR_STATS_WINDOW>,
    alert_engine: McuDiagnosticAlertEngine<ORCHESTRATOR_MAX_ALERTS>,
    bundle_writer: McuTelemetryBundleWriter,
    ticks: u32,
}

impl Default for McuVisionRuntimeOrchestrator {
    fn default() -> Self {
        Self::new(RuntimeOrchestratorConfig::new())
    }
}

impl McuVisionRuntimeOrchestrator {
    /// Creates a new zero-alloc vision runtime orchestrator (`const fn`).
    pub const fn new(cfg: RuntimeOrchestratorConfig) -> Self {
        Self {
            cfg,
            cmd_queue: McuCommandQueue::new(),
            vision_mode: McuVisionModeController::new(cfg.initial_mode),
            frame_budget: McuFrameBudgetGovernor::new(cfg.frame_budget),
            camera_fault: McuCameraFaultDetector::new(cfg.camera_fault),
            thermal_power: McuThermalPowerBudget::new(cfg.thermal_power),
            alert_engine: McuDiagnosticAlertEngine::new(cfg.alert_policy),
            bundle_writer: McuTelemetryBundleWriter::new(cfg.schema_version),
            ticks: 0,
        }
    }

    /// Resets all composed governors, queues, mode FSM, alert engine, and tick counter.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn ticks(&self) -> u32 {
        self.ticks
    }

    #[inline]
    pub const fn command_queue(
        &self,
    ) -> &McuCommandQueue<ORCHESTRATOR_CMD_CAP, ORCHESTRATOR_ACK_WINDOW> {
        &self.cmd_queue
    }

    #[inline]
    pub const fn vision_mode(&self) -> &McuVisionModeController {
        &self.vision_mode
    }

    #[inline]
    pub const fn frame_budget(&self) -> &McuFrameBudgetGovernor<ORCHESTRATOR_STATS_WINDOW> {
        &self.frame_budget
    }

    #[inline]
    pub const fn camera_fault(&self) -> &McuCameraFaultDetector<ORCHESTRATOR_STATS_WINDOW> {
        &self.camera_fault
    }

    #[inline]
    pub fn camera_fault_mut(&mut self) -> &mut McuCameraFaultDetector<ORCHESTRATOR_STATS_WINDOW> {
        &mut self.camera_fault
    }

    #[inline]
    pub const fn thermal_power(&self) -> &McuThermalPowerBudget<ORCHESTRATOR_STATS_WINDOW> {
        &self.thermal_power
    }

    #[inline]
    pub const fn alert_engine(&self) -> &McuDiagnosticAlertEngine<ORCHESTRATOR_MAX_ALERTS> {
        &self.alert_engine
    }

    #[inline]
    pub const fn bundle_writer(&self) -> &McuTelemetryBundleWriter {
        &self.bundle_writer
    }

    /// Enqueues a typed control-plane command for frame-boundary dispatch.
    #[inline]
    pub fn enqueue_command(&mut self, kind: ControlCmdKind, enqueued_us: u64) -> CmdEnqueueOutcome {
        self.cmd_queue.push(kind, enqueued_us)
    }

    /// Records an acknowledgement for an external command surfaced via `last_dispatched_cmd`.
    #[inline]
    pub fn ack_command(
        &mut self,
        cmd: &McuControlCommand,
        status: CmdAckStatus,
        now_us: u64,
        detail_code: u16,
    ) -> McuCommandAck {
        self.cmd_queue
            .record_ack_for(cmd, status, now_us, detail_code)
    }

    /// Looks up a recent command acknowledgement by sequence number.
    #[inline]
    pub fn recent_ack(&self, seq: u32) -> Option<McuCommandAck> {
        self.cmd_queue.recent_ack(seq)
    }

    /// Runs one deterministic frame-boundary runtime tick across all 6 composed subsystems:
    /// 1. Ingests camera capture status/flags, SoC temp/power, and previous stage costs.
    /// 2. Drains up to 1 command from `McuCommandQueue` (handling `ClearFaults` & mode changes).
    /// 3. Commits mode transitions & safety interlocks cleanly at the frame boundary.
    /// 4. Merges `FrameBudgetPlan` + `ThermalBudgetPlan` + `CameraRecoveryAction` + `AlertSummary`.
    pub fn tick_frame(&mut self, inputs: RuntimeFrameInput) -> RuntimeFramePlan {
        // 1. Ingest sensor, thermal/power, and frame-timing telemetry.
        let cam_outcome = self.camera_fault.record_frame(
            inputs.capture_ok,
            inputs.capture_us,
            inputs.camera_fault_flags,
        );
        let therm_plan = self.thermal_power.record_sample(ThermalPowerSample::new(
            inputs.soc_temp_c_x10,
            inputs.power_mw,
            inputs.ambient_c_x10,
            inputs.dt_ms,
        ));
        self.frame_budget
            .record_frame_costs(inputs.prev_stage_costs);

        // 2. Drain up to 1 pending command from McuCommandQueue.
        let popped = self.cmd_queue.pop_next();
        let mut last_ack: Option<McuCommandAck> = None;

        if let Some(cmd) = popped {
            match cmd.kind {
                ControlCmdKind::ClearFaults => {
                    self.camera_fault.clear_latch();
                    self.camera_fault.clear_sticky_faults();
                    self.alert_engine.clear_sticky();
                    last_ack = Some(self.cmd_queue.record_ack_for(
                        &cmd,
                        CmdAckStatus::Applied,
                        inputs.now_us,
                        0,
                    ));
                }
                ControlCmdKind::SetPipelineMode { .. }
                | ControlCmdKind::StartCalibSession
                | ControlCmdKind::ResetCalibSession => {
                    if let Some((ack_seq, status, reason)) =
                        self.vision_mode.stage_control_command(&cmd)
                    {
                        let lat = if ack_seq == cmd.seq {
                            inputs
                                .now_us
                                .saturating_sub(cmd.enqueued_us)
                                .min(u32::MAX as u64) as u32
                        } else {
                            0
                        };
                        last_ack =
                            Some(
                                self.cmd_queue
                                    .record_ack(ack_seq, status, lat, reason.as_u16()),
                            );
                    }
                }
                _ => {}
            }
        }

        // 3. Commit frame-boundary vision mode & safety interlocks.
        let cam_snap = self.camera_fault.snapshot();
        let camera_latched_fault = matches!(cam_snap.state, CameraFaultState::LatchedFault);
        let camera_healthy = matches!(cam_snap.state, CameraFaultState::Healthy);
        let thermal_critical = matches!(therm_plan.zone, ThermalZone::Critical);
        let interlocks = ModeInterlocks {
            camera_healthy,
            camera_latched_fault,
            thermal_critical,
            calib_supported: self.cfg.calib_supported,
        };
        let mode_out = self
            .vision_mode
            .commit_frame_boundary(inputs.now_us, interlocks);

        if let Some(ack_seq) = mode_out.ack_seq {
            let lat_us = match popped {
                Some(c) if c.seq == ack_seq => inputs
                    .now_us
                    .saturating_sub(c.enqueued_us)
                    .min(u32::MAX as u64) as u32,
                _ => 0,
            };
            last_ack = Some(self.cmd_queue.record_ack(
                ack_seq,
                mode_out.ack_status,
                lat_us,
                mode_out.reject_reason.as_u16(),
            ));
        }

        // 4. Plan frame budget and merge thermal + mode constraints.
        let budget_plan = self.frame_budget.plan_next_frame(
            inputs.now_us,
            inputs.tracked_count,
            inputs.budget_hints,
        );
        let active_mode = mode_out.active_mode;
        let stride = if therm_plan.discovery_stride == 0 {
            1
        } else {
            therm_plan.discovery_stride
        };
        let stride_due = self.ticks.is_multiple_of(stride as u32);

        let (run_discovery_slice, run_preview_encode, max_fallback_rois) = match active_mode {
            VisionMode::SafeFaultBypass => (false, false, 0),
            VisionMode::Idle => (
                false,
                budget_plan.run_preview_encode && therm_plan.allow_preview_encode,
                0,
            ),
            VisionMode::TagTrack
            | VisionMode::ColorBlob
            | VisionMode::MotionDetect
            | VisionMode::CalibCapture
            | VisionMode::FocusAssist => (
                budget_plan.run_discovery_slice && stride_due,
                budget_plan.run_preview_encode && therm_plan.allow_preview_encode,
                if thermal_critical {
                    0
                } else {
                    budget_plan.max_fallback_rois
                },
            ),
        };

        // 5. Evaluate unified fail-loud alerts over live snapshots.
        let fb_snap = self.frame_budget.snapshot();
        let therm_snap = self.thermal_power.snapshot();
        let bundle = McuDiagnosticsBundle {
            frame_budget: Some(&fb_snap),
            camera_fault: Some(&cam_snap),
            thermal_power: Some(&therm_snap),
            ..McuDiagnosticsBundle::empty()
        };
        let alerts: AlertSummary<ORCHESTRATOR_MAX_ALERTS> = self.alert_engine.evaluate(&bundle);

        self.ticks = self.ticks.saturating_add(1);

        let (camera_recovery, camera_backoff_us) = if camera_latched_fault {
            (
                CameraRecoveryAction::LatchFault,
                cam_snap.current_backoff_us,
            )
        } else {
            (cam_outcome.action, cam_outcome.backoff_us)
        };

        RuntimeFramePlan {
            active_mode,
            run_discovery_slice,
            run_preview_encode,
            run_hud_redraw: budget_plan.run_hud_redraw,
            max_fallback_rois,
            camera_recovery,
            camera_backoff_us,
            target_fps_cap_x10: therm_plan.target_fps_cap_x10,
            discovery_stride: therm_plan.discovery_stride,
            led_duty_permille: therm_plan.led_duty_permille,
            fan_duty_permille: therm_plan.fan_duty_permille,
            thermal_zone: therm_plan.zone,
            thermal_throttled: therm_plan.thermal_throttled,
            budget_pressure: budget_plan.pressure,
            healthy_for_production: alerts.healthy_for_production,
            highest_severity: alerts.highest_severity,
            alert_bitmask: alerts.alert_bitmask,
            alert_count: alerts.alert_count,
            last_dispatched_cmd: popped,
            last_ack,
        }
    }

    /// Writes a unified `/v1/mcu/diagnostics` JSON envelope directly via [`McuTelemetryBundleWriter`]
    /// (zero heap, zero `core::fmt`, zero `div64`, strictly zero `min` keys).
    pub fn write_diagnostics_json(&mut self, buf: &mut [u8], uptime_ms: u32) -> Option<usize> {
        let fb_snap = self.frame_budget.snapshot();
        let cam_snap = self.camera_fault.snapshot();
        let therm_snap = self.thermal_power.snapshot();
        let bundle = McuDiagnosticsBundle {
            frame_budget: Some(&fb_snap),
            camera_fault: Some(&cam_snap),
            thermal_power: Some(&therm_snap),
            ..McuDiagnosticsBundle::empty()
        };
        self.bundle_writer.write_bundle(buf, uptime_ms, &bundle)
    }

    /// Writes the most recent prioritized alert list JSON via [`write_alerts_json`] (zero `min` keys).
    pub fn write_alerts_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_alerts_json(self.alert_engine.last_summary(), out)
    }
}
