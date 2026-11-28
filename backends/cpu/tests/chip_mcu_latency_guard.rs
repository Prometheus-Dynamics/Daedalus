//! Integration tests for `#![no_std]` zero-alloc [`McuMaxLatencyGuard`]: hard worst-case `MAX`
//! ceiling enforcement across named stages + `loop_max_budget_us`, all 4 [`LatencySlaVerdict`]
//! states (`Compliant | MarginTight | Breached | ChronicBreach`), full [`SlaAction`] escalation
//! & hysteresis relaxation (`None <-> DeferTelemetry <-> SkipPreview <-> ShedAuxiliary <->
//! StepDownMode`), `worst_offender_stage` attribution, `write_latency_guard_json`, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    LatencyGuardConfig, LatencyGuardError, LatencySlaVerdict, McuMaxLatencyGuard, SlaAction,
    write_latency_guard_json,
};

#[test]
fn escalation_hysteresis_relaxation_and_offender_attribution() {
    let mut cfg = LatencyGuardConfig::new(33_333);
    cfg.window_samples = 4;
    cfg.chronic_breach_streak = 3;
    cfg.chronic_breach_count = 4;
    cfg.hysteresis_clean_frames = 2;

    let mut guard: McuMaxLatencyGuard<4> = McuMaxLatencyGuard::new(cfg);

    // Atomic register_stages rejects overflow without partial mutation.
    assert_eq!(
        guard.register_stages(&[("a", 1), ("b", 1), ("c", 1), ("d", 1), ("e", 1)]),
        Err(LatencyGuardError::StagesFull)
    );
    assert_eq!(guard.stage_count(), 0);

    assert_eq!(
        guard.register_stages(&[
            ("wait", 4_000),
            ("det", 20_000),
            ("jpeg", 4_000),
            ("eth", 3_000),
        ]),
        Ok(4)
    );

    // Window 1: 4 comfortable Compliant frames (< 85% budget).
    for i in 0..4u32 {
        let out = guard.record_frame(18_000, &[1_500, 12_000, 1_800, 800]);
        assert_eq!(out.verdict, LatencySlaVerdict::Compliant);
        assert_eq!(out.action, SlaAction::None);
        assert!(!out.loop_breached);
        assert_eq!(out.stage_breach_mask, 0);
        assert_eq!(out.worst_offender_idx, None);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(guard.compliance_permille(), 1_000);

    // Window 2: MarginTight (`det` at 18_000 / 20_000 = 90% >= 85%, still <= budget).
    for _ in 0..4 {
        let _ = guard.record_frame(24_000, &[2_000, 18_000, 2_000, 1_000]);
    }
    assert_eq!(guard.verdict(), LatencySlaVerdict::MarginTight);
    assert_eq!(guard.action(), SlaAction::None);
    assert_eq!(guard.compliance_permille(), 1_000);
    assert_eq!(guard.worst_offender_stage(), Some(1)); // `det` at 90%

    // Escalation sequence:
    // Frame 1: mild breach on `jpeg` (+1_000 us) -> DeferTelemetry.
    let o1 = guard.record_frame(26_000, &[1_500, 14_000, 5_000, 1_000]);
    assert_eq!(o1.action, SlaAction::DeferTelemetry);
    assert_eq!(o1.stage_breach_mask, 1u32 << 2);

    // Frame 2: 2nd consecutive mild breach on `jpeg` -> SkipPreview.
    let o2 = guard.record_frame(27_000, &[1_500, 14_000, 5_500, 1_000]);
    assert_eq!(o2.action, SlaAction::SkipPreview);

    // Frame 3: 3rd consecutive breach (severe `wait` stall 120 ms) -> ChronicBreach + StepDownMode!
    let o3 = guard.record_frame(140_000, &[120_000, 15_000, 2_000, 1_000]);
    assert!(o3.loop_breached);
    assert_eq!(o3.action, SlaAction::StepDownMode);
    assert_eq!(o3.stage_breach_mask, 1u32 << 0);

    // Frame 4 closes window 3 (clean frame does not relax yet; hysteresis needs 2 clean frames).
    let o4 = guard.record_frame(16_000, &[1_200, 10_000, 1_500, 800]);
    assert!(o4.window_closed);
    assert_eq!(guard.verdict(), LatencySlaVerdict::ChronicBreach);
    assert_eq!(guard.action(), SlaAction::StepDownMode);
    assert_eq!(guard.compliance_permille(), 750); // 3 of 4 frames <= loop_max_budget_us
    assert_eq!(guard.worst_offender_stage(), Some(0)); // `wait` had +116_000 us excess!
    let wait_st = guard.stage_snapshot(0).unwrap();
    assert_eq!(wait_st.window_max_us, 120_000);
    assert_eq!(wait_st.worst_breach_excess_us, 116_000);
    assert_eq!(wait_st.breach_count, 1);

    // Tight-margin frame resets clean_streak -> holds StepDownMode without chattering!
    let _ = guard.record_frame(29_000, &[2_000, 18_500, 2_000, 1_000]);
    assert_eq!(guard.action(), SlaAction::StepDownMode);

    // 8 consecutive comfortable frames (hysteresis_clean_frames = 2 per step) relax cleanly:
    // StepDownMode -> ShedAuxiliary -> SkipPreview -> DeferTelemetry -> None!
    let expected = [
        SlaAction::StepDownMode,
        SlaAction::ShedAuxiliary,
        SlaAction::ShedAuxiliary,
        SlaAction::SkipPreview,
        SlaAction::SkipPreview,
        SlaAction::DeferTelemetry,
        SlaAction::DeferTelemetry,
        SlaAction::None,
    ];
    for &want in &expected {
        let out = guard.record_frame(16_000, &[1_200, 10_000, 1_500, 800]);
        assert_eq!(out.action, want);
    }
    // Window rolled over cleanly to Compliant while lifetime_max_us preserves 140 ms spike.
    assert!(guard.flush_window());
    assert_eq!(guard.verdict(), LatencySlaVerdict::Compliant);
    assert_eq!(guard.snapshot().loop_window_max_us, 16_000);
    assert_eq!(guard.snapshot().loop_lifetime_max_us, 140_000);
    assert_eq!(guard.stage_snapshot(0).unwrap().lifetime_max_us, 120_000);
}

#[test]
fn severe_single_breach_zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 1024];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = LatencyGuardConfig::new(16_667);
        cfg.window_samples = 4;
        let mut guard: McuMaxLatencyGuard<8> = McuMaxLatencyGuard::new(cfg);

        let e_n = guard.write_json(&mut empty_buf).unwrap();

        guard
            .register_stages(&[
                ("wait\"0", 3_000),
                ("det", 10_000),
                ("jpeg", 2_500),
                ("eth", 2_000),
            ])
            .unwrap();

        let _ = guard.record_frame(12_000, &[1_000, 8_000, 1_500, 800]);
        // Single severe >=2x breach jumps directly to ShedAuxiliary!
        let o = guard.record_frame(45_000, &[32_000, 9_000, 2_000, 900]);
        assert_eq!(o.action, SlaAction::ShedAuxiliary);
        let _ = guard.record_frame(12_500, &[1_200, 8_200, 1_500, 800]);
        let _ = guard.record_frame(12_000, &[1_000, 8_000, 1_500, 800]);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_latency_guard_json(&guard, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_latency_guard_json(&guard, &mut full_buf).unwrap();

        guard.reset();
        assert_eq!(guard.stage_count(), 4);
        assert_eq!(guard.action(), SlaAction::None);
        assert_eq!(guard.verdict(), LatencySlaVerdict::Compliant);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuMaxLatencyGuard must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"verdict\":\"compliant\",\"action\":\"none\""));
    assert!(empty_json.contains("\"worst_offender_idx\":null,\"worst_offender_stage\":\"\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"verdict\":\"breached\",\"action\":\"shed_auxiliary\""));
    assert!(full_json.contains("\"compliance_permille\":750,\"lifetime_compliance_permille\":750"));
    assert!(full_json.contains("\"worst_offender_idx\":0,\"worst_offender_stage\":\"wait_0\""));
    assert!(full_json.contains("\"worst_breach_excess_us\":29000"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
