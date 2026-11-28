//! Integration tests for `#![no_std]` zero-alloc [`McuCameraFaultDetector`]: 7-bit fault mask
//! handling, hysteresis FSM (`Healthy | Degraded | Faulted | Recovering | LatchedFault`),
//! recovery escalation (`ClearFifo -> RestartStream -> HardResetSensor -> LatchFault`), `8 s`
//! capped backoff without default auto-latch, and zero-`core::fmt` JSON export (omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CAM_FAULT_BLANK_ZERO, CAM_FAULT_BUS_UNDERRUN, CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_FIFO_OVERFLOW,
    CAM_FAULT_FLAT_CONSTANT, CAM_FAULT_GREEN_STALL, CAM_FAULT_STATIC_BARS, CameraFaultConfig,
    CameraFaultState, CameraRecoveryAction, MAX_CAMERA_BACKOFF_US, McuCameraFaultDetector,
    write_fault_json,
};

#[test]
fn camera_fault_detector_fsm_escalation_recovery_latch_and_is_zero_alloc() {
    let cfg = CameraFaultConfig {
        healthy_recovery_frames: 3,
        ..CameraFaultConfig::new().with_max_recovery_attempts(4)
    };
    let mut det = McuCameraFaultDetector::<16>::new(cfg);
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        // 1. Single soft FIFO overflow -> Degraded + ClearFifo, then recovers over 3 clean frames.
        let soft = det.record_frame(true, 18_000, CAM_FAULT_FIFO_OVERFLOW);
        assert_eq!(soft.state, CameraFaultState::Degraded);
        assert_eq!(soft.action, CameraRecoveryAction::ClearFifo);
        assert_eq!(soft.backoff_us, 0);

        assert_eq!(
            det.record_frame(true, 16_000, 0).state,
            CameraFaultState::Recovering
        );
        assert_eq!(
            det.record_frame(true, 16_000, 0).state,
            CameraFaultState::Recovering
        );
        assert_eq!(
            det.record_frame(true, 16_000, 0).state,
            CameraFaultState::Healthy
        );

        // 2. Sustained green stall + blank zero: debounces 2 frames, then escalates through
        //    2x RestartStream -> 2x HardResetSensor -> LatchedFault.
        let mask = CAM_FAULT_GREEN_STALL | CAM_FAULT_BLANK_ZERO;
        assert_eq!(
            det.record_frame(false, 33_000, mask).action,
            CameraRecoveryAction::None
        );
        assert_eq!(
            det.record_frame(false, 33_000, mask).action,
            CameraRecoveryAction::None
        );

        let r1 = det.record_frame(false, 33_000, mask);
        assert_eq!(r1.state, CameraFaultState::Faulted);
        assert_eq!(r1.action, CameraRecoveryAction::RestartStream);
        assert_eq!(r1.backoff_us, 250_000);
        det.mark_recovery_started();
        assert_eq!(det.state(), CameraFaultState::Recovering);

        let r2 = det.record_frame(false, 33_000, mask);
        assert_eq!(r2.action, CameraRecoveryAction::RestartStream);
        assert_eq!(r2.backoff_us, 500_000);

        let r3 = det.record_frame(false, 33_000, mask);
        assert_eq!(r3.action, CameraRecoveryAction::HardResetSensor);
        assert_eq!(r3.backoff_us, 1_000_000);

        let r4 = det.record_frame(false, 33_000, mask);
        assert_eq!(r4.action, CameraRecoveryAction::HardResetSensor);
        assert_eq!(r4.backoff_us, 2_000_000);

        // 5th fault exceeds max_recovery_attempts (4) -> LatchedFault!
        let latched = det.record_frame(false, 33_000, mask);
        assert_eq!(latched.state, CameraFaultState::LatchedFault);
        assert_eq!(latched.action, CameraRecoveryAction::LatchFault);

        // Clean frames stay LatchedFault until explicit manual clear_latch().
        assert_eq!(
            det.record_frame(true, 16_000, 0).state,
            CameraFaultState::LatchedFault
        );

        write_fault_json(&det, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state camera fault detection and JSON export must not allocate"
    );

    let snap = det.snapshot();
    assert_eq!(snap.state, CameraFaultState::LatchedFault);
    assert_eq!(snap.total_recovery_attempts, 4);
    assert_eq!(
        snap.sticky_faults,
        CAM_FAULT_FIFO_OVERFLOW | CAM_FAULT_GREEN_STALL | CAM_FAULT_BLANK_ZERO
    );
    assert_eq!(snap.capture_us.samples, 12);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"state\":\"latched_fault\",\"last_action\":\"latch_fault\","));
    assert!(json.contains("\"total_recovery_attempts\":4,\"cycle_recovery_attempts\":4"));
    assert!(json.contains("\"capture_us\":{\"samples\":12,"));
    assert!(
        !json.contains("min"),
        "camera fault JSON must strictly omit min anywhere: {json}"
    );

    // Explicit manual unlatch returns to Recovering -> Healthy after 3 clean frames.
    det.clear_latch();
    assert_eq!(det.state(), CameraFaultState::Recovering);
    for _ in 0..2 {
        assert_eq!(
            det.record_frame(true, 16_000, 0).state,
            CameraFaultState::Recovering
        );
    }
    assert_eq!(
        det.record_frame(true, 16_000, 0).state,
        CameraFaultState::Healthy
    );
}

#[test]
fn camera_fault_default_never_gives_up_8s_backoff_cap_all_flags_and_reset() {
    // Default config: max_recovery_attempts == 0 -> never auto-latches, backoff capped at 8 s.
    let mut det = McuCameraFaultDetector::<8>::new(CameraFaultConfig::new());
    let flags = CAM_FAULT_STATIC_BARS | CAM_FAULT_FLAT_CONSTANT | CAM_FAULT_BUS_UNDERRUN;

    let mut max_seen_backoff = 0u32;
    for i in 0..12u32 {
        // Frame 0 triggers automatic CSI timeout via capture_us > 100_000.
        let cap_us = if i == 0 { 150_000 } else { 33_000 };
        let out = det.record_frame(false, cap_us, flags);
        assert_ne!(out.state, CameraFaultState::LatchedFault);
        assert!(out.backoff_us <= MAX_CAMERA_BACKOFF_US);
        if out.backoff_us > max_seen_backoff {
            max_seen_backoff = out.backoff_us;
        }
    }
    assert_eq!(max_seen_backoff, MAX_CAMERA_BACKOFF_US);
    assert_eq!(det.current_backoff_us(), MAX_CAMERA_BACKOFF_US);
    assert_eq!(det.sticky_faults(), flags | CAM_FAULT_CSI_TIMEOUT);

    // Manual latch & sticky clear work as expected.
    det.latch_fault();
    assert_eq!(det.state(), CameraFaultState::LatchedFault);
    det.clear_sticky_faults();
    assert_eq!(det.sticky_faults(), 0);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(det.write_fault_json(&mut tiny), Err(WebFrameError));

    // Reset restores Healthy state & clears counters while keeping config.
    let cfg = det.config();
    det.reset();
    assert_eq!(det.state(), CameraFaultState::Healthy);
    assert_eq!(det.total_recovery_attempts(), 0);
    assert_eq!(det.consecutive_faults(), 0);
    assert_eq!(det.config(), cfg);
}
