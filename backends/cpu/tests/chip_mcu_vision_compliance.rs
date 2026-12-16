//! Integration tests for `#![no_std]` zero-alloc [`McuVisionComplianceReceipt`]: end-to-end live
//! composition of all 6 vision quality & timing monitors (`pose_stability`, `coplanar_consensus`,
//! `latency_guard`, `frame_pacer`, `ae_budget`, `multicam_sync`), sparse subset mode, deterministic
//! `vision_score_permille` deduction & clamping, `active_check_mask` (`0x3F`), `worst_check_tag`,
//! `/v1/vision/compliance` JSON contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AeBudgetConfig, AeMeterSample, ComplianceCheck, ComplianceVerdict, CoplanarConsensusConfig,
    FramePacerDisciplineConfig, FramePacingSample, LatencyGuardConfig, McuBudgetCappedAeController,
    McuCoplanarConsensusMonitor, McuFramePacerDiscipline, McuMaxLatencyGuard,
    McuMultiCamSyncMonitor, McuPoseStabilityMonitor, McuVisionComplianceReceipt,
    MultiCamSyncConfig, PoseObservation, PoseStabilityConfig, VisionComplianceInputs,
    write_vision_compliance_json,
};

#[test]
fn all_six_live_monitors_pass_mixed_and_saturated() {
    let evaluator = McuVisionComplianceReceipt::default();

    // 1. Pose stability (Locked).
    let mut pose: McuPoseStabilityMonitor<4> =
        McuPoseStabilityMonitor::new(PoseStabilityConfig::new());
    let _ = pose.record_pose(
        0,
        PoseObservation {
            tag_id: 1,
            nz_q10: 1_024,
            tz_mm: 1_200,
            jitter_mpx: 200,
            skew_permille: 80,
            ..PoseObservation::default()
        },
    );

    // 2. Coplanar consensus (Locked).
    let mut coplanar_cfg = CoplanarConsensusConfig::new();
    coplanar_cfg.window_samples = 4;
    let mut coplanar: McuCoplanarConsensusMonitor = McuCoplanarConsensusMonitor::new(coplanar_cfg);
    for _ in 0..4 {
        let _ = coplanar.record_frame(4, 4, 1_010, 500, true);
    }

    // 3. Latency guard (Compliant).
    let mut lg_cfg = LatencyGuardConfig::new(16_667);
    lg_cfg.chronic_breach_streak = 2;
    let mut lat: McuMaxLatencyGuard<2> = McuMaxLatencyGuard::new(lg_cfg);
    let _ = lat.register_stage("det", 10_000);
    let _ = lat.record_frame(11_000, &[6_000]);

    // 4. Frame pacer (Locked 60 Hz).
    let mut pacer_cfg = FramePacerDisciplineConfig::PRESET_60HZ;
    pacer_cfg.window_samples = 4;
    let mut pacer: McuFramePacerDiscipline = McuFramePacerDiscipline::new(pacer_cfg);
    let _ = pacer.record_frame(FramePacingSample {
        frame_period_us: 16_667,
        capture_wait_us: 1_000,
        display_vsync_us: 500,
        vsync_timeout: false,
        underrun: false,
    });

    // 5. Budget-capped AE (Locked).
    let mut ae: McuBudgetCappedAeController =
        McuBudgetCappedAeController::new(AeBudgetConfig::new(16_667, 1_000));
    let _ = ae.step(AeMeterSample {
        mean_luma: 128,
        bright_permille: 0,
    });

    // 6. Multi-cam sync (Locked).
    let mut sync_cfg = MultiCamSyncConfig::new(1_500);
    sync_cfg.window_samples = 4;
    let mut sync: McuMultiCamSyncMonitor<2> = McuMultiCamSyncMonitor::new(sync_cfg);
    let _ = sync.register_camera("left");
    let _ = sync.register_camera("right");
    for i in 0..4u64 {
        let t = 1_000_000 + i * 16_667;
        let _ = sync.record_bundle(&[t, t + 200]);
    }

    // All 6 passing -> Pass, score = 1000, active_check_mask = 0x3F.
    let p_snap = pose.snapshot();
    let c_snap = coplanar.snapshot();
    let l_snap = lat.snapshot();
    let fp_snap = pacer.snapshot();
    let ae_snap = ae.snapshot();
    let mc_snap = sync.snapshot();

    let all_pass = evaluator.evaluate(&VisionComplianceInputs {
        pose_stability: Some(&p_snap),
        coplanar_consensus: Some(&c_snap),
        latency_guard: Some(&l_snap),
        frame_pacer: Some(&fp_snap),
        ae_budget: Some(&ae_snap),
        multicam_sync: Some(&mc_snap),
    });
    assert_eq!(all_pass.overall, ComplianceVerdict::Pass);
    assert_eq!(all_pass.vision_score_permille, 1_000);
    assert_eq!(all_pass.active_count, 6);
    assert_eq!(all_pass.pass_count, 6);
    assert_eq!(all_pass.warn_count, 0);
    assert_eq!(all_pass.fail_count, 0);
    assert_eq!(all_pass.active_check_mask, 0x3F);
    assert_eq!(all_pass.worst_check, None);
    assert_eq!(all_pass.worst_check_tag, [0; 8]);

    // Mixed Warn (coplanar -> Partial, -125) + Fail (multicam_sync -> Desynced, -350) => score 525.
    let _ = coplanar.record_frame(4, 3, 950, 1_500, true);
    let _ = coplanar.record_frame(4, 3, 950, 1_500, true);
    let _ = coplanar.record_frame(4, 3, 950, 2_800, true);
    let _ = coplanar.record_frame(4, 2, 880, 3_000, false);
    for i in 0..4u64 {
        let t = 2_000_000 + i * 16_667;
        let _ = sync.record_bundle(&[t, t + 12_000]);
    }
    let c_warn = coplanar.snapshot();
    let mc_fail = sync.snapshot();
    let mixed = evaluator.evaluate(&VisionComplianceInputs {
        pose_stability: Some(&p_snap),
        coplanar_consensus: Some(&c_warn),
        latency_guard: Some(&l_snap),
        frame_pacer: Some(&fp_snap),
        ae_budget: Some(&ae_snap),
        multicam_sync: Some(&mc_fail),
    });
    assert_eq!(mixed.overall, ComplianceVerdict::Fail);
    assert_eq!(mixed.pass_count, 4);
    assert_eq!(mixed.warn_count, 1);
    assert_eq!(mixed.fail_count, 1);
    assert_eq!(mixed.vision_score_permille, 525);
    assert_eq!(mixed.worst_check, Some(ComplianceCheck::MultiCamSync));
    assert_eq!(mixed.worst_check_tag, *b"sync\0\0\0\0");

    // Multi-fail saturation clamps score to 0 and breaks ties to lowest bit (PoseStability).
    let _ = pose.record_pose(
        1,
        PoseObservation {
            tag_id: 1,
            nz_q10: -1_024, // 180 deg IPPE flip -> Flipping (Fail)
            tz_mm: 1_200,
            ..PoseObservation::default()
        },
    );
    let _ = lat.record_frame(30_000, &[20_000]); // Breached (Fail)
    let _ = ae.step(AeMeterSample {
        mean_luma: 128,
        bright_permille: 200, // ClipBackoff (Fail)
    });
    let p_fail = pose.snapshot();
    let l_fail = lat.snapshot();
    let ae_fail = ae.snapshot();
    let sat = evaluator.evaluate(&VisionComplianceInputs {
        pose_stability: Some(&p_fail),
        latency_guard: Some(&l_fail),
        ae_budget: Some(&ae_fail),
        multicam_sync: Some(&mc_fail),
        ..VisionComplianceInputs::default()
    });
    assert_eq!(sat.overall, ComplianceVerdict::Fail);
    assert_eq!(sat.fail_count, 4);
    assert_eq!(sat.vision_score_permille, 0);
    assert_eq!(sat.worst_check, Some(ComplianceCheck::PoseStability));
    assert_eq!(sat.worst_check_tag, *b"pose\0\0\0\0");
}

#[test]
fn sparse_subset_empty_json_contract_and_zero_heap() {
    let mut empty_buf = [0u8; 256];
    let mut sparse_buf = [0u8; 768];

    let ((empty_len, sparse_len), allocs) = counted(|| {
        let evaluator = McuVisionComplianceReceipt::default();

        let (empty_r, e_n) = evaluator
            .evaluate_and_write_json(&VisionComplianceInputs::default(), &mut empty_buf)
            .unwrap();
        assert_eq!(empty_r.overall, ComplianceVerdict::Pass);
        assert_eq!(empty_r.active_count, 0);
        assert_eq!(empty_r.active_check_mask, 0);
        assert_eq!(empty_r.vision_score_permille, 1_000);

        let mut pose: McuPoseStabilityMonitor<2> =
            McuPoseStabilityMonitor::new(PoseStabilityConfig::new());
        let _ = pose.record_pose(
            0,
            PoseObservation {
                tag_id: 2,
                nz_q10: 1_024,
                jitter_mpx: 2_000, // Jittery -> Warn
                ..PoseObservation::default()
            },
        );
        let mut ae: McuBudgetCappedAeController =
            McuBudgetCappedAeController::new(AeBudgetConfig::new(16_667, 1_000));
        let _ = ae.step(AeMeterSample {
            mean_luma: 128,
            bright_permille: 0,
        });

        let p_snap = pose.snapshot();
        let ae_snap = ae.snapshot();
        let inputs = VisionComplianceInputs {
            pose_stability: Some(&p_snap),
            ae_budget: Some(&ae_snap),
            ..VisionComplianceInputs::default()
        };
        let r = evaluator.evaluate(&inputs);
        assert_eq!(r.active_count, 2);
        assert_eq!(
            r.active_check_mask,
            ComplianceCheck::PoseStability.bit() | ComplianceCheck::AeBudget.bit()
        );
        assert_eq!(r.get(ComplianceCheck::MultiCamSync), None);
        assert_eq!(
            r.get(ComplianceCheck::PoseStability).unwrap().verdict,
            ComplianceVerdict::Warn
        );
        assert_eq!(
            r.get(ComplianceCheck::AeBudget).unwrap().verdict,
            ComplianceVerdict::Pass
        );
        assert_eq!(r.overall, ComplianceVerdict::Warn);
        assert_eq!(r.vision_score_permille, 875);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_vision_compliance_json(&r, &mut tiny),
            Err(WebFrameError)
        );
        let s_n = r.write_json(&mut sparse_buf).unwrap();
        (e_n, s_n)
    });

    assert_eq!(
        allocs, 0,
        "McuVisionComplianceReceipt must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.contains("\"overall\":\"pass\",\"vision_score_permille\":1000"));
    assert!(empty_json.contains("\"worst_check\":\"\",\"checks\":[]"));

    let sparse_json = core::str::from_utf8(&sparse_buf[..sparse_len]).unwrap();
    assert!(sparse_json.starts_with('{') && sparse_json.ends_with('}'));
    assert!(sparse_json.contains("\"overall\":\"warn\",\"vision_score_permille\":875"));
    assert!(
        sparse_json
            .contains("\"active_count\":2,\"pass_count\":1,\"warn_count\":1,\"fail_count\":0")
    );
    assert!(sparse_json.contains("\"active_check_mask\":17,\"worst_check\":\"pose\""));
    assert!(sparse_json.contains("\"name\":\"pose\",\"verdict\":\"warn\""));
    assert!(sparse_json.contains("\"name\":\"ae\",\"verdict\":\"pass\""));
    assert!(
        !sparse_json.contains("\"min\":")
            && !sparse_json.contains("\"min_")
            && !sparse_json.contains("_min\":"),
        "JSON must strictly omit any min keys: {sparse_json}"
    );
}
