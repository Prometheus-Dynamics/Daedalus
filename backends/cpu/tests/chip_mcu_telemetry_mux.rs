//! End-to-end tests for zero-alloc `#![no_std]` `McuTelemetryMux` unified telemetry pacer,
//! fault-edge immediate emission, 8 s capped repeat suppression, contiguous `0x1C`+`0x1B` wire
//! framing, and combined zero-`core::fmt` `/v1/metrics` JSON export.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_MCU_FAULT_EVENT, TAG_MCU_STAGE_SNAPSHOT};
use daedalus_cpu::chip::{
    FaultEmitReason, MAX_FAULT_REPEAT_BACKOFF_US, MAX_MUX_WIRE_LEN, McuBankRunner, McuCameraFault,
    McuDiagRing, McuFaultEvent, McuFaultWatchdog, McuFaultWatchdogConfig, McuFrameBudgetGuard,
    McuPipelineBank, McuStageBus, McuStageKind, McuStageSnapshot, McuTelemetryMux,
    McuTelemetryMuxConfig, McuWatchdogState, SnapshotEmitReason, StageClock,
    write_full_status_json_no_std,
};

struct ScriptClock(Cell<u32>);

impl ScriptClock {
    fn new(start: u32) -> Self {
        Self(Cell::new(start))
    }

    fn advance(&self, delta: u32) {
        self.0.set(self.0.get().wrapping_add(delta));
    }

    fn set(&self, ts: u32) {
        self.0.set(ts);
    }
}

impl StageClock for ScriptClock {
    fn now_us(&self) -> u32 {
        self.0.get()
    }
}

#[allow(clippy::too_many_arguments)]
fn run_one_frame<const FAULTS: usize, const SNAPSHOTS: usize>(
    clock: &ScriptClock,
    bank: &McuPipelineBank<4, 6>,
    runner: &mut McuBankRunner<4, 6, 16>,
    wd: &mut McuFaultWatchdog,
    budget: &mut McuFrameBudgetGuard,
    ring: &mut McuDiagRing<FAULTS, SNAPSHOTS>,
    mux: &mut McuTelemetryMux,
    bus: &mut McuStageBus,
    seq: u32,
    capture_us: u32,
    blank: bool,
    isp_err: u32,
) -> daedalus_cpu::chip::TelemetryMuxTick {
    budget.begin_frame_clock(clock);
    bus.begin_frame(seq, clock.now_us());
    let (res, wd_out) = wd.run_watched_frame(
        runner,
        bank,
        clock,
        bus,
        |_slot, _idx, kind, _cfg, b| -> Result<(), u8> {
            match kind {
                McuStageKind::Capture => {
                    clock.advance(capture_us);
                    b.width = 640;
                    b.height = 480;
                    b.flags |= McuStageBus::FLAG_FRAME_READY;
                    if blank {
                        b.set_luma_stats(149, 149, 149, 0);
                    } else {
                        b.set_luma_stats(118, 12, 224, 620);
                    }
                }
                McuStageKind::Isp => {
                    clock.advance(400);
                    b.isp_error_mask = isp_err;
                    b.flags |= McuStageBus::FLAG_ISP_DONE;
                }
                McuStageKind::PreviewEncode => {
                    let elapsed = budget.elapsed_since_start(clock);
                    if budget.allow_preview_encode(elapsed, 2_000) {
                        clock.advance(2_000);
                        b.flags |= McuStageBus::FLAG_PREVIEW_READY;
                    }
                }
                _ => {
                    clock.advance(150);
                    b.flags |= McuStageBus::FLAG_PUBLISHED;
                }
            }
            Ok(())
        },
    );
    assert!(res.is_ok());
    let _ = budget.finish_frame_clock(clock);
    mux.on_frame_clock(clock, seq, runner, bank, &wd_out, ring)
}

#[test]
fn telemetry_mux_paces_snapshots_emits_fault_edges_rate_limits_repeats_and_is_zero_alloc() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(1).expect("start apriltag-36h11");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let mut wd = McuFaultWatchdog::new(
        McuFaultWatchdogConfig {
            consecutive_fault_limit: 3,
            recovery_healthy_frames: 5,
            ..McuFaultWatchdogConfig::DEFAULT
        }
        .with_safe_fallback(3),
    );
    let mut budget = McuFrameBudgetGuard::for_30fps();
    let mut ring = McuDiagRing::<8, 8>::new();
    let mut mux = McuTelemetryMux::new(McuTelemetryMuxConfig::DEFAULT);
    let clock = ScriptClock::new(10_000);
    let mut bus = McuStageBus::EMPTY;

    let mut wire_buf = [0u8; MAX_MUX_WIRE_LEN];
    let mut status_json = [0u8; 4096];
    let mut status_len = 0usize;

    let ((), allocs) = counted(|| {
        // 1) Initial healthy frame emits 0x1B snapshot immediately (`Initial`).
        let t1 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            1,
            3_000,
            false,
            0,
        );
        assert_eq!(t1.snapshot_reason, SnapshotEmitReason::Initial);
        assert_eq!(t1.fault_reason, FaultEmitReason::None);
        assert!(t1.has_output());
        let n1 = t1.encode_wire_frames(&mut wire_buf).expect("encode 0x1B");
        assert_eq!(n1, McuStageSnapshot::WIRE_LEN);
        assert_eq!(wire_buf[0], TAG_MCU_STAGE_SNAPSHOT);
        assert_eq!(
            McuStageSnapshot::decode(&wire_buf[..n1]).unwrap().frame_seq,
            1
        );

        // 2) Healthy frames within 1 s interval do NOT re-emit 0x1B.
        clock.set(500_000);
        let t2 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            2,
            3_000,
            false,
            0,
        );
        assert!(!t2.has_output());
        assert_eq!(t2.snapshot_reason, SnapshotEmitReason::None);

        // 3) Once >= 1_000_000 us elapsed, routine 0x1B emits (`IntervalElapsed`).
        clock.set(1_050_000);
        let t3 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            3,
            3_000,
            false,
            0,
        );
        assert_eq!(t3.snapshot_reason, SnapshotEmitReason::IntervalElapsed);
        assert!(t3.snapshot.is_some());

        // 4) First blank frame emits 0x1C IMMEDIATELY (`NewFault`).
        clock.set(1_083_333);
        let t4 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            4,
            3_000,
            true,
            0,
        );
        assert_eq!(t4.fault_reason, FaultEmitReason::NewFault);
        assert!(!t4.fault_suppressed);
        let n4 = t4.encode_wire_frames(&mut wire_buf).expect("encode 0x1C");
        assert_eq!(n4, McuFaultEvent::WIRE_LEN);
        assert_eq!(wire_buf[0], TAG_MCU_FAULT_EVENT);
        assert_eq!(
            McuFaultEvent::decode(&wire_buf[..n4])
                .unwrap()
                .primary_fault,
            McuCameraFault::BlankFrame
        );

        // 5) Second identical blank frame 33 ms later (< 250 ms repeat backoff) is SUPPRESSED!
        clock.set(1_116_666);
        let t5 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            5,
            3_000,
            true,
            0,
        );
        assert!(t5.fault.is_none());
        assert!(t5.fault_suppressed);
        assert_eq!(mux.faults_suppressed(), 1);

        // 6) Third fault (250 ms stalled blank capture) triggers fallback -> emits BOTH 0x1C
        // (`FallbackTriggered`) AND correlated 0x1B (`CriticalFaultEdge`) = 232 bytes contiguous!
        clock.set(1_150_000);
        let t6 = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            6,
            250_000,
            true,
            0,
        );
        assert_eq!(t6.fault_reason, FaultEmitReason::FallbackTriggered);
        assert_eq!(t6.snapshot_reason, SnapshotEmitReason::CriticalFaultEdge);
        assert!(ring.is_frozen());
        let n6 = t6
            .encode_wire_frames(&mut wire_buf)
            .expect("encode 0x1C+0x1B");
        assert_eq!(n6, MAX_MUX_WIRE_LEN);
        let dec_ev = McuFaultEvent::decode(&wire_buf[..McuFaultEvent::WIRE_LEN]).unwrap();
        let dec_snap = McuStageSnapshot::decode(&wire_buf[McuFaultEvent::WIRE_LEN..n6]).unwrap();
        assert_eq!(dec_ev.frame_seq, 6);
        assert_eq!(dec_snap.frame_seq, 6);

        // 7) Repeated identical faults during fallback respect exponential backoff capped at 8 s.
        let mut ts = 1_500_000u32;
        for step in 0..8u32 {
            // Advance by 8_000_001 us so repeat backoff elapses each step and doubles to 8 s cap.
            ts = ts.wrapping_add(MAX_FAULT_REPEAT_BACKOFF_US + 1);
            clock.set(ts);
            let tr = run_one_frame(
                &clock,
                &bank,
                &mut runner,
                &mut wd,
                &mut budget,
                &mut ring,
                &mut mux,
                &mut bus,
                7 + step,
                250_000,
                true,
                0,
            );
            assert_eq!(tr.fault_reason, FaultEmitReason::RepeatBackoffElapsed);
            assert!(mux.current_repeat_backoff_us() <= MAX_FAULT_REPEAT_BACKOFF_US);
        }
        assert_eq!(mux.current_repeat_backoff_us(), MAX_FAULT_REPEAT_BACKOFF_US);

        // 8) Five consecutive healthy frames recover back to primary -> emits `Recovered` + 0x1B.
        for i in 0..5u32 {
            ts = ts.wrapping_add(33_333);
            clock.set(ts);
            let tr = run_one_frame(
                &clock,
                &bank,
                &mut runner,
                &mut wd,
                &mut budget,
                &mut ring,
                &mut mux,
                &mut bus,
                15 + i,
                3_000,
                false,
                0,
            );
            if i == 4 {
                assert_eq!(tr.fault_reason, FaultEmitReason::Recovered);
                assert_eq!(tr.snapshot_reason, SnapshotEmitReason::CriticalFaultEdge);
                assert_eq!(mux.current_repeat_backoff_us(), 0);
            }
        }
        assert_eq!(wd.state(), McuWatchdogState::Healthy);

        // Next frame boundary applies the recovered primary pipeline (`apriltag-36h11`).
        ts = ts.wrapping_add(33_333);
        clock.set(ts);
        let _ = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            20,
            3_000,
            false,
            0,
        );

        // 9) Combined `/v1/metrics` JSON export allocates zero bytes.
        status_len = mux
            .write_full_status_json_no_std(
                &runner,
                &bank,
                &wd,
                &budget,
                &ring,
                20,
                &mut status_json,
            )
            .expect("write full status json");
    });

    assert_eq!(
        allocs, 0,
        "McuTelemetryMux hot path must allocate zero bytes"
    );

    let json = core::str::from_utf8(&status_json[..status_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"frame_seq\":20"));
    assert!(json.contains("\"active_pipeline\":{"));
    assert!(json.contains("\"name\":\"apriltag-36h11\""));
    assert!(json.contains("\"avg_us\":"));
    assert!(json.contains("\"p50_us\":"));
    assert!(json.contains("\"p90_us\":"));
    assert!(json.contains("\"p99_us\":"));
    assert!(json.contains("\"max_us\":"));
    assert!(json.contains("\"watchdog\":{\"healthy\":true"));
    assert!(json.contains("\"budget\":{\"frame_deadline_us\":33333"));
    assert!(json.contains("\"diag_ring\":{\"frozen\":true"));
    assert!(json.contains("\"mux\":{\"frames_processed\":20"));
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");
    assert!(!json.contains("\"min\":"), "must strictly omit min");
}

#[test]
fn telemetry_mux_frame_stride_escalation_stopped_bank_and_small_buffers() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(0).expect("start apriltag-16h5");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let mut wd = McuFaultWatchdog::new(McuFaultWatchdogConfig {
        consecutive_fault_limit: 5,
        ..McuFaultWatchdogConfig::DEFAULT
    });
    let mut budget = McuFrameBudgetGuard::for_30fps();
    let mut ring = McuDiagRing::<4, 4>::new();
    let mut mux = McuTelemetryMux::new(
        McuTelemetryMuxConfig::DEFAULT
            .with_snapshot_interval_us(0)
            .with_snapshot_frame_stride(3),
    );
    let clock = ScriptClock::new(1_000);
    let mut bus = McuStageBus::EMPTY;

    // Frame 1: Initial. Frames 2 & 3: no snapshot. Frame 4: FrameStride (3 frames since frame 1).
    let t1 = run_one_frame(
        &clock,
        &bank,
        &mut runner,
        &mut wd,
        &mut budget,
        &mut ring,
        &mut mux,
        &mut bus,
        1,
        3_000,
        false,
        0,
    );
    assert_eq!(t1.snapshot_reason, SnapshotEmitReason::Initial);
    for seq in 2..=3u32 {
        let t = run_one_frame(
            &clock,
            &bank,
            &mut runner,
            &mut wd,
            &mut budget,
            &mut ring,
            &mut mux,
            &mut bus,
            seq,
            3_000,
            false,
            0,
        );
        assert_eq!(t.snapshot_reason, SnapshotEmitReason::None);
    }
    let t4 = run_one_frame(
        &clock,
        &bank,
        &mut runner,
        &mut wd,
        &mut budget,
        &mut ring,
        &mut mux,
        &mut bus,
        4,
        3_000,
        false,
        0,
    );
    assert_eq!(t4.snapshot_reason, SnapshotEmitReason::FrameStride);

    // Fault #1: blank frame (`NewFault`). Fault #2 immediately adds `isp_error` -> `Escalation`
    // emits immediately even though clock did not advance past repeat backoff!
    let t5 = run_one_frame(
        &clock,
        &bank,
        &mut runner,
        &mut wd,
        &mut budget,
        &mut ring,
        &mut mux,
        &mut bus,
        5,
        3_000,
        true,
        0,
    );
    assert_eq!(t5.fault_reason, FaultEmitReason::NewFault);
    let t6 = run_one_frame(
        &clock,
        &bank,
        &mut runner,
        &mut wd,
        &mut budget,
        &mut ring,
        &mut mux,
        &mut bus,
        6,
        3_000,
        true,
        0x10,
    );
    assert_eq!(t6.fault_reason, FaultEmitReason::Escalation);
    assert_eq!(t6.snapshot_reason, SnapshotEmitReason::CriticalFaultEdge);

    // Undersized wire & JSON buffers fail cleanly.
    let mut small_wire = [0u8; 40];
    assert!(t6.encode_wire_frames(&mut small_wire).is_err());
    let mut small_json = [0u8; 64];
    assert!(
        write_full_status_json_no_std(
            &mux,
            &runner,
            &bank,
            &wd,
            &budget,
            &ring,
            6,
            &mut small_json
        )
        .is_err()
    );

    // Stopped bank produces `"active_pipeline":null`.
    bank.stop_all();
    let _ = runner.run_frame(&bank, &clock, &mut bus, |_, _, _, _, _| Ok::<(), u8>(()));
    let mut buf = [0u8; 4096];
    let n = write_full_status_json_no_std(&mux, &runner, &bank, &wd, &budget, &ring, 7, &mut buf)
        .expect("stopped status json");
    let json = core::str::from_utf8(&buf[..n]).expect("utf8");
    assert!(json.contains("\"active_pipeline\":null"));

    mux.reset();
    assert_eq!(mux.frames_processed(), 0);
    assert_eq!(mux.snapshots_emitted(), 0);
    assert_eq!(mux.faults_emitted(), 0);
}
