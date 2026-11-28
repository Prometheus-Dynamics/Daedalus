//! Integration tests for `#![no_std]` zero-alloc [`McuVisionPipelineBudget`]:
//! - Real-time 50 Hz (`20_000 us`) and 40 Hz (`25_000 us`) vision pipeline frame budget tracking,
//! - Five-stage breakdown (`detect_us`, `pose_us`, `overlay_us`, `encode_us`, `comms_us`), derived
//!   `total_us`, signed `headroom_signed_us`, clamped non-negative `headroom_us`, `overrun_us`,
//!   `utilization_permille`, `overrun_frames`, `overrun_rate_permille`, and per-frame + window
//!   `dominant_stage` across all five [`VisionBudgetStage`] variants,
//! - Non-latching [`BudgetVerdict`] (`OnBudget -> Tight -> Overrun -> OnBudget`) transitions,
//! - Double-buffered [`RollingLogLinearHist`] `AVG / P50 / P90 / P99 / MAX` + `lifetime_max`
//!   (strictly omitting `min`) for `total_us`, `headroom_us`, and all five stages,
//! - Zero-`core::fmt` `/v1/vision/budget` JSON contract (`write_vision_pipeline_budget_json`,
//!   `WebFrameError` on undersized buffer, strictly zero `min` keys), `reset()`, and
//!   `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BudgetVerdict, DEFAULT_VISION_TARGET_PERIOD_US, McuVisionPipelineBudget, VisionBudgetStage,
    VisionPipelineBudgetConfig, VisionStageTimings, write_vision_pipeline_budget_json,
};

#[test]
fn vision_pipeline_budget_transitions_dominant_stage_and_recovery() {
    // 50 Hz budget (20_000 us), tight at >= 85% (17_000 us), overrun rate >= 50 permille (5%).
    let mut cfg = VisionPipelineBudgetConfig::new(DEFAULT_VISION_TARGET_PERIOD_US);
    cfg.window_samples = 4;
    let mut mon: McuVisionPipelineBudget = McuVisionPipelineBudget::new(cfg);

    // 1. Fresh monitor starts OnBudget with full headroom.
    assert_eq!(mon.verdict(), BudgetVerdict::OnBudget);
    assert_eq!(mon.snapshot().last.headroom_signed_us, 20_000);

    // 2. Clean 50 Hz window (~12_000 us total, Detect dominant) -> OnBudget.
    for _ in 0..4 {
        let out = mon.record_frame(VisionStageTimings {
            detect_us: 6_500,
            pose_us: 2_000,
            overlay_us: 800,
            encode_us: 2_200,
            comms_us: 500,
        });
        assert_eq!(out.total_us, 12_000);
        assert_eq!(out.headroom_signed_us, 8_000);
        assert_eq!(out.headroom_us, 8_000);
        assert_eq!(out.overrun_us, 0);
        assert_eq!(out.utilization_permille, 600);
        assert!(!out.overrun);
        assert_eq!(out.dominant_stage, VisionBudgetStage::Detect);
        assert_eq!(out.verdict, BudgetVerdict::OnBudget);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, BudgetVerdict::OnBudget);
    assert_eq!(s1.overrun_frames, 0);
    assert_eq!(s1.overrun_rate_permille, 0);
    assert_eq!(s1.dominant_stage, VisionBudgetStage::Detect);
    assert_eq!(s1.total_us.max, 12_000);
    assert_eq!(s1.headroom_us.max, 8_000);
    assert_eq!(s1.stage(VisionBudgetStage::Detect).max, 6_500);
    assert_eq!(s1.stage(VisionBudgetStage::Encode).max, 2_200);

    // 3. Tight window (~18_000 us = 90% >= 85%, zero overruns, Encode dominant) -> Tight!
    for _ in 0..4 {
        let out = mon.record_frame(VisionStageTimings {
            detect_us: 5_000,
            pose_us: 2_000,
            overlay_us: 1_000,
            encode_us: 9_000,
            comms_us: 1_000,
        });
        assert_eq!(out.total_us, 18_000);
        assert_eq!(out.headroom_signed_us, 2_000);
        assert_eq!(out.utilization_permille, 900);
        assert!(!out.overrun);
        assert_eq!(out.dominant_stage, VisionBudgetStage::Encode);
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, BudgetVerdict::Tight);
    assert_eq!(s2.overrun_frames, 0);
    assert_eq!(s2.dominant_stage, VisionBudgetStage::Encode);
    assert!(s2.total_us.p99 >= 17_000);

    // 4. Overrun window (2/4 frames exceed 20_000 us -> 500 permille >= 50, Pose dominant) -> Overrun!
    let over = mon.record_frame(VisionStageTimings {
        detect_us: 6_000,
        pose_us: 11_500,
        overlay_us: 1_200,
        encode_us: 3_500,
        comms_us: 1_300,
    });
    assert_eq!(over.total_us, 23_500);
    assert_eq!(over.headroom_signed_us, -3_500);
    assert_eq!(over.headroom_us, 0);
    assert_eq!(over.overrun_us, 3_500);
    assert_eq!(over.utilization_permille, 1_175);
    assert!(over.overrun);
    assert_eq!(over.dominant_stage, VisionBudgetStage::Pose);

    let _ = mon.record_frame(VisionStageTimings {
        detect_us: 5_500,
        pose_us: 10_500,
        overlay_us: 1_000,
        encode_us: 3_500,
        comms_us: 1_500,
    });
    for _ in 0..2 {
        let _ = mon.record_frame(VisionStageTimings {
            detect_us: 4_000,
            pose_us: 8_500,
            overlay_us: 1_000,
            encode_us: 2_500,
            comms_us: 1_000,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, BudgetVerdict::Overrun);
    assert_eq!(s3.overrun_frames, 2);
    assert_eq!(s3.overrun_rate_permille, 500);
    assert_eq!(s3.window.max_overrun_us, 3_500);
    assert_eq!(s3.lifetime.overrun_frames, 2);
    assert_eq!(s3.lifetime.max_overrun_us, 3_500);
    assert_eq!(s3.total_us.lifetime_max, 23_500);
    assert_eq!(s3.dominant_stage, VisionBudgetStage::Pose);

    // 5. Reconfigure to 40 Hz (25_000 us) & verify non-latching recovery + Overlay & Comms dominance.
    cfg.target_period_us = 25_000;
    mon.set_config(cfg);
    for _ in 0..4 {
        let out = mon.record_frame(VisionStageTimings {
            detect_us: 2_000,
            pose_us: 1_500,
            overlay_us: 6_000,
            encode_us: 2_500,
            comms_us: 1_000,
        });
        assert_eq!(out.dominant_stage, VisionBudgetStage::Overlay);
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, BudgetVerdict::OnBudget);
    assert_eq!(s4.target_period_us, 25_000);
    assert_eq!(s4.dominant_stage, VisionBudgetStage::Overlay);
    assert_eq!(s4.overrun_frames, 0);
    assert_eq!(s4.total_us.lifetime_max, 23_500);

    // Verify Comms dominant stage as well.
    for _ in 0..4 {
        let out = mon.record_frame(VisionStageTimings {
            detect_us: 1_000,
            pose_us: 1_000,
            overlay_us: 500,
            encode_us: 1_500,
            comms_us: 7_000,
        });
        assert_eq!(out.dominant_stage, VisionBudgetStage::Comms);
    }
    assert_eq!(mon.snapshot().dominant_stage, VisionBudgetStage::Comms);
}

#[test]
fn vision_pipeline_budget_json_contract_and_zero_heap() {
    let mut buf = [0u8; 3_072];

    let (len, allocs) = counted(|| {
        let mut cfg = VisionPipelineBudgetConfig::new(20_000);
        cfg.window_samples = 4;
        let mut mon: McuVisionPipelineBudget = McuVisionPipelineBudget::new(cfg);

        for (det, enc) in [
            (4_000u32, 3_000u32),
            (5_000, 4_000),
            (6_000, 4_500),
            (7_000, 5_000),
        ] {
            let _ = mon.record_frame(VisionStageTimings {
                detect_us: det,
                pose_us: 1_500,
                overlay_us: 500,
                encode_us: enc,
                comms_us: 500,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, BudgetVerdict::OnBudget);
        assert_eq!(snap.total_us.samples, 4);
        assert_eq!(snap.headroom_us.samples, 4);
        assert_eq!(snap.stage(VisionBudgetStage::Detect).samples, 4);

        let mut tiny = [0u8; 48];
        assert_eq!(
            write_vision_pipeline_budget_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, BudgetVerdict::OnBudget);
        assert_eq!(cleared.lifetime.frames, 0);
        assert_eq!(cleared.windows_completed, 0);
        assert_eq!(cleared.total_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"on_budget\""));
    assert!(json.contains("\"dominant_stage\":\"detect\""));
    assert!(json.contains("\"target_period_us\":20000"));
    assert!(json.contains("\"overrun_frames\":0"));
    assert!(json.contains("\"overrun_rate_permille\":0"));
    assert!(json.contains("\"headroom_signed_us\":5500"));
    assert!(json.contains("\"total_us\":{\"samples\":4"));
    assert!(json.contains("\"headroom_us\":{\"samples\":4"));
    assert!(json.contains("\"stages\":{\"detect\":{"));
    assert!(json.contains(",\"pose\":{"));
    assert!(json.contains(",\"overlay\":{"));
    assert!(json.contains(",\"encode\":{"));
    assert!(json.contains(",\"comms\":{"));
    assert!(json.contains("\"lifetime_max\":"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
