//! Integration tests for `#![no_std]` zero-alloc [`McuVisionRuntimeOrchestrator`]: 1-call
//! frame-boundary composition of `McuCommandQueue`, `McuVisionModeController`,
//! `McuFrameBudgetGovernor`, `McuCameraFaultDetector`, `McuThermalPowerBudget`,
//! `McuDiagnosticAlertEngine`, and `McuTelemetryBundleWriter` with `CountingAlloc` zero-heap
//! proof and zero-`min`-key JSON verification.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    AlertCode, AlertSeverity, CAM_FAULT_CSI_TIMEOUT, CameraRecoveryAction, CmdAckStatus,
    CmdEnqueueOutcome, ControlCmdKind, McuVisionRuntimeOrchestrator, ModeRejectReason,
    RuntimeFrameInput, RuntimeOrchestratorConfig, StageBudgetHints, ThermalZone, VisionMode,
};

fn discovery_hints() -> StageBudgetHints {
    StageBudgetHints {
        discovery_requested: true,
        desired_fallback_rois: 3,
        ..StageBudgetHints::new()
    }
}

fn preview_hints() -> StageBudgetHints {
    StageBudgetHints {
        preview_encode_due: true,
        desired_fallback_rois: 3,
        ..StageBudgetHints::new()
    }
}

#[test]
fn vision_orchestrator_end_to_end_thermal_fault_recovery_commands_json_and_zero_alloc() {
    let mut orch = McuVisionRuntimeOrchestrator::new(RuntimeOrchestratorConfig::new());
    let mut diag_buf = [0u8; 4096];
    let mut alert_buf = [0u8; 1024];

    let ((diag_len, alert_len), allocs) = counted(|| {
        // 1. Enqueue SetPipelineMode(TagTrack) -> applied atomically on frame 1 (discovery frame).
        let CmdEnqueueOutcome::Enqueued { seq: s_tag } = orch.enqueue_command(
            ControlCmdKind::SetPipelineMode {
                mode_id: VisionMode::TagTrack.as_u8(),
            },
            10_000,
        ) else {
            panic!("expected enqueue");
        };
        let mut inp = RuntimeFrameInput::nominal(33_333);
        inp.budget_hints = discovery_hints();
        let p1 = orch.tick_frame(inp);
        assert_eq!(p1.active_mode, VisionMode::TagTrack);
        assert!(p1.run_discovery_slice);
        assert!(p1.max_fallback_rois > 0);
        assert_eq!(p1.target_fps_cap_x10, 300);
        assert!(p1.healthy_for_production);
        assert_eq!(p1.highest_severity, None);
        assert_eq!(p1.last_ack.unwrap().seq, s_tag);
        assert_eq!(p1.last_ack.unwrap().status, CmdAckStatus::Applied);
        assert_eq!(
            orch.recent_ack(s_tag).unwrap().status,
            CmdAckStatus::Applied
        );

        // 1b. Preview encode frame under Nominal -> admitted cleanly!
        inp.now_us = 50_000;
        inp.budget_hints = preview_hints();
        let p_prev = orch.tick_frame(inp);
        assert!(p_prev.run_preview_encode);
        assert!(p_prev.healthy_for_production);

        // 2. Thermal Hot (74.0 C): preview encode gated off despite ample frame budget; Warning only -> still healthy.
        inp.now_us = 66_666;
        inp.soc_temp_c_x10 = 740;
        inp.budget_hints = preview_hints();
        let p_hot = orch.tick_frame(inp);
        assert_eq!(p_hot.thermal_zone, ThermalZone::Hot);
        assert_eq!(p_hot.target_fps_cap_x10, 120);
        assert!(!p_hot.run_preview_encode);
        assert!(p_hot.thermal_throttled);
        assert_eq!(p_hot.highest_severity, Some(AlertSeverity::Warning));
        assert!(p_hot.healthy_for_production);

        // 3. Thermal Critical (84.0 C) + StartCalibSession -> interlock rejects CalibCapture!
        let CmdEnqueueOutcome::Enqueued { seq: s_calib } =
            orch.enqueue_command(ControlCmdKind::StartCalibSession, 70_000)
        else {
            panic!("expected enqueue");
        };
        inp.now_us = 100_000;
        inp.soc_temp_c_x10 = 840;
        let p_crit = orch.tick_frame(inp);
        assert_eq!(p_crit.active_mode, VisionMode::TagTrack);
        assert_eq!(p_crit.thermal_zone, ThermalZone::Critical);
        assert_eq!(p_crit.target_fps_cap_x10, 50);
        assert_eq!(p_crit.max_fallback_rois, 0);
        assert!(!p_crit.healthy_for_production);
        assert_eq!(p_crit.highest_severity, Some(AlertSeverity::Critical));
        assert_ne!(p_crit.alert_bitmask & AlertCode::ThermalCritical.bit(), 0);
        let ack_calib = p_crit.last_ack.unwrap();
        assert_eq!(ack_calib.seq, s_calib);
        assert_eq!(ack_calib.status, CmdAckStatus::Rejected);
        assert_eq!(
            ack_calib.detail_code,
            ModeRejectReason::ThermalCritical.as_u16()
        );

        // 4. Cool back to Nominal (45.0 C) -> recovers cleanly.
        inp.now_us = 133_333;
        inp.soc_temp_c_x10 = 450;
        let p_cool = orch.tick_frame(inp);
        assert_eq!(p_cool.thermal_zone, ThermalZone::Nominal);
        assert!(p_cool.healthy_for_production);
        assert_eq!(p_cool.target_fps_cap_x10, 300);

        // 5. Latched camera fault -> forces SafeFaultBypass + Fatal alert + sheds all work.
        orch.camera_fault_mut().latch_fault();
        inp.now_us = 166_666;
        inp.capture_ok = false;
        inp.camera_fault_flags = CAM_FAULT_CSI_TIMEOUT;
        let p_fault = orch.tick_frame(inp);
        assert_eq!(p_fault.active_mode, VisionMode::SafeFaultBypass);
        assert!(!p_fault.run_discovery_slice);
        assert!(!p_fault.run_preview_encode);
        assert_eq!(p_fault.max_fallback_rois, 0);
        assert_eq!(p_fault.camera_recovery, CameraRecoveryAction::LatchFault);
        assert!(!p_fault.healthy_for_production);
        assert_eq!(p_fault.highest_severity, Some(AlertSeverity::Fatal));
        assert_ne!(
            p_fault.alert_bitmask & AlertCode::CameraLatchedFault.bit(),
            0
        );

        // Capture diagnostics & alerts JSON while faulted (plus tiny overflow check).
        let mut tiny = [0u8; 32];
        assert_eq!(orch.write_diagnostics_json(&mut tiny, 166), None);
        let d_n = orch.write_diagnostics_json(&mut diag_buf, 166).unwrap();
        let a_n = orch.write_alerts_json(&mut alert_buf).unwrap();

        // 6. Enqueue ClearFaults -> clears camera latch, acks Applied, restores TagTrack!
        let CmdEnqueueOutcome::Enqueued { seq: s_clear } =
            orch.enqueue_command(ControlCmdKind::ClearFaults, 170_000)
        else {
            panic!("expected enqueue");
        };
        inp.now_us = 200_000;
        inp.capture_ok = true;
        inp.camera_fault_flags = 0;
        let p_rec = orch.tick_frame(inp);
        assert_eq!(p_rec.active_mode, VisionMode::TagTrack);
        assert_eq!(p_rec.last_ack.unwrap().seq, s_clear);
        assert_eq!(p_rec.last_ack.unwrap().status, CmdAckStatus::Applied);

        // 7. External hardware command (SetExposure) surfaces in last_dispatched_cmd for caller ack.
        let CmdEnqueueOutcome::Enqueued { seq: s_exp } = orch.enqueue_command(
            ControlCmdKind::SetExposure {
                exposure_us: 6_000,
                gain_q8: 320,
            },
            210_000,
        ) else {
            panic!("expected enqueue");
        };
        inp.now_us = 233_333;
        let p_exp = orch.tick_frame(inp);
        let ext_cmd = p_exp.last_dispatched_cmd.unwrap();
        assert_eq!(ext_cmd.seq, s_exp);
        assert_eq!(p_exp.last_ack, None);
        orch.ack_command(&ext_cmd, CmdAckStatus::Applied, 233_500, 0);
        assert_eq!(
            orch.recent_ack(s_exp).unwrap().status,
            CmdAckStatus::Applied
        );

        assert_eq!(orch.ticks(), 8);
        orch.reset();
        assert_eq!(orch.ticks(), 0);
        assert_eq!(orch.vision_mode().active_mode(), VisionMode::Idle);

        (d_n, a_n)
    });

    assert_eq!(
        allocs, 0,
        "McuVisionRuntimeOrchestrator must allocate zero heap"
    );

    let diag_json = core::str::from_utf8(&diag_buf[..diag_len]).unwrap();
    assert!(diag_json.starts_with('{') && diag_json.ends_with('}'));
    assert!(diag_json.contains("\"schema\":1,\"uptime_ms\":166,\"sections_present\":3"));
    assert!(diag_json.contains("\"frame_budget\":{"));
    assert!(diag_json.contains("\"camera_fault\":{\"state\":\"latched_fault\""));
    assert!(diag_json.contains("\"thermal_power\":{"));
    assert!(
        !diag_json.contains("\"min\"") && !diag_json.contains("min_"),
        "Diagnostics JSON must strictly omit any min keys: {diag_json}"
    );

    let alert_json = core::str::from_utf8(&alert_buf[..alert_len]).unwrap();
    assert!(alert_json.contains("\"highest_severity\":\"fatal\""));
    assert!(alert_json.contains("\"code\":\"camera_latched_fault\""));
    assert!(
        !alert_json.contains("\"min\"") && !alert_json.contains("min_"),
        "Alert JSON must strictly omit any min keys: {alert_json}"
    );
}
