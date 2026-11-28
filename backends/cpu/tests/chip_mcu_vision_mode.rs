//! Integration tests for `#![no_std]` zero-alloc [`McuVisionModeController`]: atomic
//! frame-boundary transitions paired with [`McuCommandQueue`], `CalibCapture` safety interlocks,
//! automatic `SafeFaultBypass` + `previous_operational_mode` recovery, superseded-request `Busy`
//! ack, per-mode frame counters, zero-`core::fmt` / zero-`div64` JSON export (strictly omitting
//! `min`), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CmdAckStatus, ControlCmdKind, McuCommandQueue, McuVisionModeController, ModeInterlocks,
    ModeRejectReason, VisionMode, write_vision_mode_json,
};

#[test]
fn vision_mode_frame_boundary_interlocks_fault_bypass_queue_bridge_and_zero_alloc() {
    let mut ctrl = McuVisionModeController::new(VisionMode::Idle);
    let mut queue = McuCommandQueue::<8, 16>::new();
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        let healthy = ModeInterlocks::healthy();

        // Initial idle frame.
        let o0 = ctrl.commit_frame_boundary(1_000, healthy);
        assert_eq!(o0.active_mode, VisionMode::Idle);
        assert!(!o0.transitioned);
        assert_eq!(o0.ack_seq, None);

        // Enqueue TagTrack via McuCommandQueue; staging must NOT tear active_mode mid-frame!
        queue.push(
            ControlCmdKind::SetPipelineMode {
                mode_id: VisionMode::TagTrack.as_u8(),
            },
            2_000,
        );
        let cmd1 = queue.pop_next().unwrap();
        assert_eq!(ctrl.stage_control_command(&cmd1), None);
        assert_eq!(ctrl.active_mode(), VisionMode::Idle);
        assert_eq!(ctrl.pending_mode(), Some(VisionMode::TagTrack));

        // Commit atomically at frame boundary -> Applied!
        let o1 = ctrl.commit_frame_boundary(33_333, healthy);
        assert_eq!(o1.active_mode, VisionMode::TagTrack);
        assert_eq!(o1.previous_mode, VisionMode::Idle);
        assert!(o1.transitioned);
        assert_eq!(o1.ack_seq, Some(cmd1.seq));
        assert_eq!(o1.ack_status, CmdAckStatus::Applied);
        queue.record_ack_for(&cmd1, o1.ack_status, 33_333, o1.reject_reason.as_u16());
        assert_eq!(
            queue.recent_ack(cmd1.seq).unwrap().status,
            CmdAckStatus::Applied
        );

        // Superseding an uncommitted pending mode reports Busy for the older seq.
        assert_eq!(ctrl.request_mode(VisionMode::ColorBlob, 100), None);
        assert_eq!(
            ctrl.request_mode(VisionMode::MotionDetect, 101),
            Some((100, CmdAckStatus::Busy, ModeRejectReason::SupersededPending))
        );
        let o2 = ctrl.commit_frame_boundary(66_666, healthy);
        assert_eq!(o2.active_mode, VisionMode::MotionDetect);
        assert_eq!(o2.ack_seq, Some(101));
        assert_eq!(o2.ack_status, CmdAckStatus::Applied);

        // Switch back to TagTrack so previous_operational_mode == TagTrack.
        ctrl.request_mode(VisionMode::TagTrack, 102);
        let _ = ctrl.commit_frame_boundary(100_000, healthy);

        // Safety interlocks for CalibCapture: reject on !calib_supported, thermal_critical, !camera_healthy.
        ctrl.request_mode(VisionMode::CalibCapture, 103);
        let r_nosup = ctrl.commit_frame_boundary(
            133_333,
            ModeInterlocks {
                calib_supported: false,
                ..healthy
            },
        );
        assert_eq!(r_nosup.active_mode, VisionMode::TagTrack);
        assert_eq!(r_nosup.ack_status, CmdAckStatus::Rejected);
        assert_eq!(r_nosup.reject_reason, ModeRejectReason::CalibUnsupported);

        ctrl.request_mode(VisionMode::CalibCapture, 104);
        let r_therm = ctrl.commit_frame_boundary(
            166_666,
            ModeInterlocks {
                thermal_critical: true,
                ..healthy
            },
        );
        assert_eq!(r_therm.ack_status, CmdAckStatus::Rejected);
        assert_eq!(r_therm.reject_reason, ModeRejectReason::ThermalCritical);

        ctrl.request_mode(VisionMode::CalibCapture, 105);
        let r_unhealthy = ctrl.commit_frame_boundary(
            200_000,
            ModeInterlocks {
                camera_healthy: false,
                ..healthy
            },
        );
        assert_eq!(r_unhealthy.ack_status, CmdAckStatus::Rejected);
        assert_eq!(r_unhealthy.reject_reason, ModeRejectReason::CameraUnhealthy);

        // Healthy interlocks allow CalibCapture via StartCalibSession command!
        queue.push(ControlCmdKind::StartCalibSession, 210_000);
        let cmd_calib = queue.pop_next().unwrap();
        assert_eq!(ctrl.stage_control_command(&cmd_calib), None);
        let o_calib = ctrl.commit_frame_boundary(233_333, healthy);
        assert_eq!(o_calib.active_mode, VisionMode::CalibCapture);
        assert_eq!(o_calib.ack_status, CmdAckStatus::Applied);

        // Switch to ColorBlob, then hit camera_latched_fault -> forced SafeFaultBypass!
        ctrl.request_mode(VisionMode::ColorBlob, 106);
        let _ = ctrl.commit_frame_boundary(266_666, healthy);
        assert_eq!(ctrl.active_mode(), VisionMode::ColorBlob);

        ctrl.request_mode(VisionMode::FocusAssist, 107);
        let o_fault = ctrl.commit_frame_boundary(
            300_000,
            ModeInterlocks {
                camera_healthy: false,
                camera_latched_fault: true,
                ..healthy
            },
        );
        assert_eq!(o_fault.active_mode, VisionMode::SafeFaultBypass);
        assert!(o_fault.fault_bypass_active);
        assert!(o_fault.transitioned);
        assert_eq!(o_fault.ack_seq, Some(107));
        assert_eq!(o_fault.ack_status, CmdAckStatus::Rejected);
        assert_eq!(o_fault.reject_reason, ModeRejectReason::CameraLatchedFault);
        assert_eq!(ctrl.previous_operational_mode(), VisionMode::ColorBlob);

        // Once camera_latched_fault clears, automatically restores previous_operational_mode (ColorBlob)!
        let o_rec = ctrl.commit_frame_boundary(12_345_678_901_234u64, healthy);
        assert_eq!(o_rec.active_mode, VisionMode::ColorBlob);
        assert!(!o_rec.fault_bypass_active);
        assert!(o_rec.restored_from_bypass);
        assert!(o_rec.transitioned);

        // Also visit FocusAssist + test unsupported mode_id rejection via stage_control_command.
        ctrl.request_mode(VisionMode::FocusAssist, 108);
        let _ = ctrl.commit_frame_boundary(12_345_678_934_567u64, healthy);

        queue.push(
            ControlCmdKind::SetPipelineMode { mode_id: 99 },
            12_345_679_000_000,
        );
        let bad_cmd = queue.pop_next().unwrap();
        assert_eq!(
            ctrl.stage_control_command(&bad_cmd),
            Some((
                bad_cmd.seq,
                CmdAckStatus::Unsupported,
                ModeRejectReason::UnsupportedModeId
            ))
        );

        let snap = ctrl.snapshot();
        assert_eq!(snap.active_mode, VisionMode::FocusAssist);
        assert_eq!(snap.total_frames, 12);
        assert_eq!(snap.fault_bypass_entries, 1);
        assert_eq!(snap.fault_bypass_recoveries, 1);
        assert_eq!(snap.rejected_requests, 5);
        assert_eq!(snap.frames_in_mode[VisionMode::Idle.index()], 1);
        assert_eq!(snap.frames_in_mode[VisionMode::TagTrack.index()], 5);
        assert_eq!(snap.frames_in_mode[VisionMode::ColorBlob.index()], 2);
        assert_eq!(snap.frames_in_mode[VisionMode::MotionDetect.index()], 1);
        assert_eq!(snap.frames_in_mode[VisionMode::CalibCapture.index()], 1);
        assert_eq!(snap.frames_in_mode[VisionMode::FocusAssist.index()], 1);
        assert_eq!(snap.frames_in_mode[VisionMode::SafeFaultBypass.index()], 1);

        let mut tiny = [0u8; 32];
        assert_eq!(write_vision_mode_json(&ctrl, &mut tiny), Err(WebFrameError));
        let n = write_vision_mode_json(&ctrl, &mut json_buf).unwrap();

        ctrl.reset(VisionMode::TagTrack);
        assert_eq!(ctrl.active_mode(), VisionMode::TagTrack);
        assert_eq!(ctrl.snapshot().total_frames, 0);
        n
    });

    assert_eq!(allocs, 0, "McuVisionModeController must allocate zero heap");

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"active_mode\":\"focus_assist\""));
    assert!(json.contains("\"last_transition_us\":12345678934567"));
    assert!(json.contains("\"fault_bypass_entries\":1,\"fault_bypass_recoveries\":1"));
    assert!(json.contains("\"safe_fault_bypass\":1"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_"),
        "JSON must strictly omit any min keys: {json}"
    );
}
