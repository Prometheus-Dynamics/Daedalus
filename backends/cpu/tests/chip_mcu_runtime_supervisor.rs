//! End-to-end tests for zero-alloc `#![no_std]` `McuRuntimeSupervisor` unified 2-call firmware
//! orchestrator (`begin_frame` / `end_frame` / `write_supervisor_json`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FaultEmitReason, MAX_MUX_WIRE_LEN,
    McuCameraFault, McuFaultEvent, McuRuntimeSupervisor, McuStageSnapshot, McuThermalState,
    SnapshotEmitReason,
};

#[test]
fn runtime_supervisor_two_call_loop_handles_pacing_thermal_faults_freeze_and_zero_alloc() {
    let mut sup = McuRuntimeSupervisor::<16, 16>::for_30fps();
    let mut wire_buf = [0u8; MAX_MUX_WIRE_LEN];
    let mut json_buf = [0u8; 4096];
    let mut json_len = 0usize;

    let ((), allocs) = counted(|| {
        let mut ts: u64 = 10_000_000;

        // 1) Nominal 30 FPS frames at 52.0 C: full detect + overlays + preview.
        let p1 = sup.begin_frame(ts, 520, 0);
        assert!(!p1.halt_capture);
        assert!(p1.run_detect);
        assert!(p1.run_overlays);
        assert!(p1.run_preview);
        assert_eq!(p1.discovery_budget_us, 30_833 - 3_000 - 1_500);
        assert_eq!(p1.thermal_state, McuThermalState::Nominal);
        assert_eq!(p1.active_fault, McuCameraFault::None);

        let t1 = sup.end_frame(ts, 22_000, 11_333, [3_500, 2_500, 12_000, 4_000], 3, 520);
        assert_eq!(t1.mux.snapshot_reason, SnapshotEmitReason::Initial);
        assert!(t1.has_stage_snapshot());
        assert!(!t1.has_fault_event());
        let n1 = t1.encode_wire_frames(&mut wire_buf).expect("encode 0x1B");
        assert_eq!(n1, McuStageSnapshot::WIRE_LEN);
        let snap1 = McuStageSnapshot::decode(&wire_buf[..n1]).expect("decode 0x1B");
        assert_eq!(snap1.stage_count, 4);
        assert_eq!(snap1.frame_max_us, 22_000);

        // Next frame 33.3 ms later: quiet on wire (under 1 s pacing interval).
        ts += 33_333;
        let _ = sup.begin_frame(ts, 520, 0);
        let t2 = sup.end_frame(ts, 21_000, 12_333, [3_200, 2_400, 11_400, 4_000], 2, 520);
        assert!(!t2.has_wire_output());

        // 2) Sustained 69.0 C -> enters WarmThrottle (overlays off, preview stride 2).
        for _ in 0..3 {
            ts += 33_333;
            let _ = sup.begin_frame(ts, 690, 0);
            let _ = sup.end_frame(ts, 20_000, 13_333, [3_200, 2_400, 11_000, 3_400], 2, 690);
        }
        ts += 33_333;
        let pw_a = sup.begin_frame(ts, 690, 0);
        assert_eq!(pw_a.thermal_state, McuThermalState::WarmThrottle);
        assert!(!pw_a.halt_capture);
        assert!(pw_a.run_detect);
        assert!(!pw_a.run_overlays);
        let _ = sup.end_frame(ts, 20_000, 13_333, [3_200, 2_400, 11_000, 3_400], 1, 690);

        ts += 33_333;
        let pw_b = sup.begin_frame(ts, 690, 0);
        assert_ne!(
            pw_a.run_preview, pw_b.run_preview,
            "WarmThrottle must alternate preview at stride 2"
        );
        let _ = sup.end_frame(ts, 20_000, 13_333, [3_200, 2_400, 11_000, 3_400], 1, 690);

        // 3) Sustained 76.0 C -> enters HotThrottle (preview dropped, detect stride 2, halved budget).
        for _ in 0..3 {
            ts += 33_333;
            let _ = sup.begin_frame(ts, 760, 0);
            let _ = sup.end_frame(ts, 18_000, 15_333, [3_200, 2_400, 9_400, 3_000], 1, 760);
        }
        ts += 33_333;
        let ph_a = sup.begin_frame(ts, 760, 0);
        assert_eq!(ph_a.thermal_state, McuThermalState::HotThrottle);
        assert!(!ph_a.run_preview);
        assert!(!ph_a.run_overlays);
        let _ = sup.end_frame(ts, 18_000, 15_333, [3_200, 2_400, 9_400, 3_000], 1, 760);

        ts += 33_333;
        let ph_b = sup.begin_frame(ts, 760, 0);
        assert_ne!(
            ph_a.run_detect, ph_b.run_detect,
            "HotThrottle must alternate detect at stride 2"
        );
        let _ = sup.end_frame(ts, 18_000, 15_333, [3_200, 2_400, 9_400, 3_000], 1, 760);

        // 4) CSI timeout + blank frame fault emits 0x1C immediately on first edge.
        ts += 66_666;
        let fault_bits = u32::from(FAULT_BIT_CSI_TIMEOUT | FAULT_BIT_BLANK_FRAME);
        let pf = sup.begin_frame(ts, 760, fault_bits);
        assert_eq!(pf.active_fault, McuCameraFault::CsiTimeout);
        let tf = sup.end_frame(ts, 250_000, 0, [250_000, 0, 0, 0], 0, 760);
        assert!(tf.has_fault_event());
        assert_eq!(tf.mux.fault_reason, FaultEmitReason::NewFault);
        assert_eq!(tf.pacer.missed_vsyncs, 1);
        assert!(!tf.budget.met_deadline);
        let nf = tf.encode_wire_frames(&mut wire_buf).expect("encode 0x1C");
        assert!(nf >= McuFaultEvent::WIRE_LEN);
        let dec_ev = McuFaultEvent::decode(&wire_buf[..McuFaultEvent::WIRE_LEN]).unwrap();
        assert_eq!(dec_ev.primary_fault, McuCameraFault::CsiTimeout);

        // 5) Critical thermal shutdown (87.0 C) halts capture, raises watchdog fault, and freezes
        // the diagnostic flight recorder so pre-shutdown timings cannot be overwritten!
        let mut halted_plan = sup.last_plan();
        for _ in 0..3 {
            ts += 33_333;
            halted_plan = sup.begin_frame(ts, 870, 0);
        }
        assert!(halted_plan.halt_capture);
        assert!(!halted_plan.run_detect);
        assert!(!halted_plan.run_preview);
        assert!(!halted_plan.run_overlays);
        assert_eq!(halted_plan.discovery_budget_us, 0);
        assert_eq!(halted_plan.thermal_state, McuThermalState::CriticalShutdown);
        assert_eq!(halted_plan.active_fault, McuCameraFault::SensorError);
        assert!(sup.diag_ring().is_frozen());
        assert!(sup.halted_frames() >= 1);

        json_len = sup
            .write_supervisor_json(&mut json_buf)
            .expect("write unified supervisor json");
    });

    assert_eq!(
        allocs, 0,
        "McuRuntimeSupervisor hot path must allocate zero bytes"
    );

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"pipeline_id\":0"));
    assert!(json.contains("\"plan\":{\"halt_capture\":true"));
    assert!(json.contains("\"pacer_thermal\":{\"pacer\":{"));
    assert!(json.contains("\"state\":\"critical_shutdown\""));
    assert!(json.contains("\"budget\":{\"frame_deadline_us\":33333"));
    assert!(json.contains("\"watchdog\":{\"healthy\":false"));
    assert!(json.contains("\"stages\":[{\"kind\":\"cap\""));
    assert!(json.contains("\"diag_ring\":{\"frozen\":true"));
    assert!(json.contains("\"mux\":{\"snapshots_emitted\":"));
    assert!(!json.contains("\"min\""), "must strictly omit min");
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");
}

#[test]
fn runtime_supervisor_60fps_wire_encode_small_buffer_and_reset() {
    let mut sup = McuRuntimeSupervisor::<8, 8>::for_60fps();
    let p = sup.begin_frame(1_000, 450, 0);
    assert!(!p.halt_capture);
    assert_eq!(sup.budget().config().frame_deadline_us, 16_667);

    let t = sup.end_frame(1_000, 12_000, 4_667, [2_000, 1_500, 6_500, 2_000], 4, 450);
    assert!(t.budget.met_deadline);
    assert_eq!(sup.total_detections(), 4);

    // Undersized JSON buffer returns None cleanly.
    let mut tiny = [0u8; 64];
    assert!(sup.write_supervisor_json(&mut tiny).is_none());

    // Reset clears counters, windows, and freeze state.
    sup.diag_ring_mut().freeze();
    assert!(sup.diag_ring().is_frozen());
    sup.reset();
    assert!(!sup.diag_ring().is_frozen());
    assert_eq!(sup.frame_seq(), 0);
    assert_eq!(sup.total_detections(), 0);
    assert_eq!(sup.halted_frames(), 0);
}
