//! Integration tests for `#![no_std]` zero-alloc [`McuFrameBudgetGovernor`]: rolling stage
//! tracking, HUD vs. preview encode staggering, dense-tracking discovery shedding, dynamic
//! `max_fallback_rois` capping, `Overrun` lockout & recovery, `Tight` pressure, and
//! zero-`core::fmt` JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BudgetPressure, FrameBudgetGovernorConfig, McuFrameBudgetGovernor, StageBudgetHints,
    write_budget_json,
};

#[test]
fn frame_budget_governor_staggers_hud_encode_caps_rois_sheds_on_overrun_and_is_zero_alloc() {
    let mut gov = McuFrameBudgetGovernor::<16>::new(FrameBudgetGovernorConfig::for_30hz());
    let mut json_buf = [0u8; 2048];

    let ((p_nom, p_stagger1, p_stagger2, p_dense, p_overrun, json_len), allocs) = counted(|| {
        // 1. Light steady frames: detect=10ms, overlay=1.8ms, encode=3.2ms, io=1.5ms, total=16.5ms.
        for _ in 0..4 {
            assert!(!gov.record_stage_costs(10_000, 1_800, 3_200, 1_500, 16_500));
        }

        let p_nom = gov.plan_next_frame(
            100_000,
            2,
            StageBudgetHints {
                discovery_requested: true,
                desired_fallback_rois: 2,
                ..StageBudgetHints::new()
            },
        );
        assert!(p_nom.run_discovery_slice);
        assert_eq!(p_nom.max_fallback_rois, 2);
        assert_eq!(p_nom.pressure, BudgetPressure::Nominal);

        // 2. Request BOTH HUD redraw and preview encode -> HUD runs, preview encode strictly deferred!
        let p_stagger1 = gov.plan_next_frame(
            133_333,
            2,
            StageBudgetHints {
                hud_redraw_due: true,
                preview_encode_due: true,
                ..StageBudgetHints::new()
            },
        );
        assert!(p_stagger1.run_hud_redraw);
        assert!(!p_stagger1.run_preview_encode);
        assert_eq!(p_stagger1.pressure, BudgetPressure::Shedding);

        // Next frame (HUD done): deferred preview encode now executes cleanly within budget.
        let p_stagger2 = gov.plan_next_frame(
            166_666,
            2,
            StageBudgetHints {
                preview_encode_due: true,
                ..StageBudgetHints::new()
            },
        );
        assert!(!p_stagger2.run_hud_redraw);
        assert!(p_stagger2.run_preview_encode);
        assert_eq!(p_stagger2.pressure, BudgetPressure::Nominal);

        // 3. Heavy detect frame (24.5ms + 2ms IO -> 3.833ms slack) + dense tracking (8 >= 6):
        //    sheds discovery/HUD/encode and caps 4 desired ROIs down to 3 (3 * 1200 = 3600 us).
        assert!(!gov.record_stage_costs(24_500, 0, 0, 2_000, 26_500));
        let p_dense = gov.plan_next_frame(
            200_000,
            8,
            StageBudgetHints {
                discovery_requested: true,
                hud_redraw_due: true,
                preview_encode_due: true,
                desired_fallback_rois: 4,
                ..StageBudgetHints::new()
            },
        );
        assert!(!p_dense.run_discovery_slice);
        assert!(!p_dense.run_hud_redraw);
        assert!(!p_dense.run_preview_encode);
        assert_eq!(p_dense.max_fallback_rois, 3);
        assert_eq!(p_dense.pressure, BudgetPressure::Shedding);

        // 4. Hard deadline overrun (36ms > 33.333ms) halts ALL optional work & ROIs.
        assert!(gov.record_stage_costs(31_000, 2_000, 0, 3_000, 36_000));
        let p_overrun = gov.plan_next_frame(
            233_333,
            1,
            StageBudgetHints {
                discovery_requested: true,
                hud_redraw_due: true,
                preview_encode_due: true,
                desired_fallback_rois: 4,
                ..StageBudgetHints::new()
            },
        );
        assert!(!p_overrun.run_discovery_slice);
        assert!(!p_overrun.run_preview_encode);
        assert!(!p_overrun.run_hud_redraw);
        assert_eq!(p_overrun.max_fallback_rois, 0);
        assert_eq!(p_overrun.pressure, BudgetPressure::Overrun);

        let len = write_budget_json(&gov, &mut json_buf).expect("json fits");
        (p_nom, p_stagger1, p_stagger2, p_dense, p_overrun, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state frame budget governor planning and JSON export must not allocate"
    );

    assert_eq!(p_nom.pressure, BudgetPressure::Nominal);
    assert!(!p_stagger1.run_preview_encode);
    assert!(p_stagger2.run_preview_encode);
    assert_eq!(p_dense.max_fallback_rois, 3);
    assert_eq!(p_overrun.pressure, BudgetPressure::Overrun);

    assert_eq!(gov.frames_recorded(), 6);
    assert_eq!(gov.plans_issued(), 5);
    assert_eq!(gov.deadline_overruns(), 1);
    assert_eq!(gov.shed_discovery_count(), 2);
    assert_eq!(gov.shed_encode_count(), 3);
    assert_eq!(gov.shed_hud_count(), 2);
    assert_eq!(gov.last_plan_now_us(), 233_333);

    let snap = gov.snapshot();
    assert_eq!(snap.total_us.samples, 6);
    assert_eq!(snap.total_us.max_us, 36_000);
    assert_eq!(snap.detect_us.max_us, 31_000);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(
        json.starts_with(
            "{\"pressure\":\"overrun\",\"target_period_us\":33333,\"headroom_us\":3000,"
        )
    );
    assert!(json.contains("\"deadline_overruns\":1,\"shed_discovery_count\":2,\"shed_encode_count\":3,\"shed_hud_count\":2"));
    assert!(json.contains("\"detect_us\":{\"samples\":6,"));
    assert!(json.contains("\"total_us\":{\"samples\":6,"));
    assert!(
        !json.contains("min"),
        "budget governor JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn frame_budget_governor_tight_pressure_60hz_recovery_tiny_buf_and_reset() {
    let mut gov = McuFrameBudgetGovernor::<4>::new(FrameBudgetGovernorConfig::for_60hz());

    // 60 Hz usable budget = 14_667 us, tight_slack = 3_000 us.
    // detect=9_500 + io=2_500 = 12_000 -> slack=2_667 < 3_000 -> Tight (no shedding needed).
    assert!(!gov.record_stage_costs(9_500, 0, 0, 2_500, 12_000));
    let tight = gov.plan_next_frame(16_667, 1, StageBudgetHints::new());
    assert_eq!(tight.pressure, BudgetPressure::Tight);
    assert_eq!(tight.remaining_slack_us, 2_667);

    // Trigger overrun, then push 4 fast frames through the 4-frame sliding window to recover.
    assert!(gov.record_stage_costs(16_000, 1_000, 0, 2_000, 19_000));
    assert_eq!(
        gov.plan_next_frame(33_334, 1, StageBudgetHints::new())
            .pressure,
        BudgetPressure::Overrun
    );
    for _ in 0..4 {
        assert!(!gov.record_stage_costs(6_000, 500, 0, 1_500, 8_000));
    }
    let recovered = gov.plan_next_frame(100_000, 1, StageBudgetHints::new());
    assert_eq!(recovered.pressure, BudgetPressure::Nominal);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(gov.write_budget_json(&mut tiny), Err(WebFrameError));

    // Reset clears counters & rolling windows while keeping config.
    let cfg = gov.config();
    gov.reset();
    assert_eq!(gov.frames_recorded(), 0);
    assert_eq!(gov.plans_issued(), 0);
    assert_eq!(gov.deadline_overruns(), 0);
    assert_eq!(gov.shed_discovery_count(), 0);
    assert_eq!(gov.shed_encode_count(), 0);
    assert_eq!(gov.config(), cfg);
}
