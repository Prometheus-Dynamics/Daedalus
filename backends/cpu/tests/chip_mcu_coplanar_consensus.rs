//! Integration tests for `#![no_std]` zero-alloc [`McuCoplanarConsensusMonitor`]: per-frame
//! coplanar multi-tag consensus & outlier rejection accounting, pure-32-bit `consensus_permille`
//! & `inlier_permille`, non-latching [`CoplanarConsensusHealth`] (`NoBoard | Locked | Partial |
//! Fragmented`) transitions & recovery, rolling `RollingLogLinearHist` stats
//! (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`) for `worst_residual_mpx` & `inlier_tags`,
//! `write_coplanar_consensus_json` contract (strictly zero `min` keys), and `CountingAlloc`
//! zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    COPLANAR_ALIGN_Q10_UNIT, CoplanarConsensusConfig, CoplanarConsensusHealth,
    CoplanarConsensusSample, McuCoplanarConsensusMonitor, write_coplanar_consensus_json,
};

#[test]
fn coplanar_consensus_health_transitions_outlier_rejection_and_recovery() {
    let mut cfg = CoplanarConsensusConfig::new();
    cfg.window_samples = 4;
    let mut mon: McuCoplanarConsensusMonitor = McuCoplanarConsensusMonitor::new(cfg);

    // 1. Fresh monitor & empty-board frames -> NoBoard.
    assert_eq!(mon.health(), CoplanarConsensusHealth::NoBoard);
    for _ in 0..4 {
        let out = mon.record_frame(0, 0, 0, 0, false);
        assert_eq!(out.health, CoplanarConsensusHealth::NoBoard);
        assert!(!out.consensus_locked);
    }
    let s0 = mon.snapshot();
    assert_eq!(s0.windows_completed, 1);
    assert_eq!(s0.window.no_board_frames, 4);
    assert_eq!(s0.consensus_permille, 0);

    // 2. Clean 4-tag locked board -> Locked, consensus=1000, inlier=1000, mean_align=1010.
    for _ in 0..4 {
        let out = mon.record_frame(4, 4, 1_010, 600, true);
        assert!(out.consensus_locked);
        assert_eq!(out.outliers_rejected, 0);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.health, CoplanarConsensusHealth::Locked);
    assert_eq!(s1.consensus_permille, 1_000);
    assert_eq!(s1.inlier_permille, 1_000);
    assert_eq!(s1.window.locked_frames, 4);
    assert_eq!(s1.window.mean_align_q10, 1_010);
    assert_eq!(s1.inlier_tags.max, 4);

    // 3. Partial occlusion & occasional outlier (3/4 locked, 11/16 inliers = 687 permille,
    // residual <= 3_000 mpx) -> Partial!
    let _ = mon.record_frame(4, 3, 960, 1_200, true);
    let _ = mon.record_frame(4, 3, 950, 1_500, true);
    let _ = mon.record_frame(4, 3, 940, 2_800, true);
    let _ = mon.record_frame(4, 2, 880, 3_000, false);
    let s2 = mon.snapshot();
    assert_eq!(s2.health, CoplanarConsensusHealth::Partial);
    assert_eq!(s2.window.locked_frames, 3);
    assert_eq!(s2.window.unlocked_frames, 1);
    assert_eq!(s2.window.outlier_tags_rejected, 5);
    assert_eq!(s2.consensus_permille, 750);
    assert_eq!(s2.inlier_permille, 687);

    // 4. Heavy fragmentation (high residual & outliers, plus clamping check for inliers > total)
    // -> Fragmented!
    let clamped = mon.record_sample(CoplanarConsensusSample {
        total_tags: 4,
        inlier_tags: 1,
        mean_align_q10: 2_000, // clamped to 1024
        worst_residual_mpx: 8_500,
        consensus_locked: true, // rejected because inliers=1 < required_inliers=2
    });
    assert_eq!(clamped.mean_align_q10, COPLANAR_ALIGN_Q10_UNIT);
    assert!(!clamped.consensus_locked);
    assert_eq!(clamped.outliers_rejected, 3);
    for _ in 0..3 {
        let _ = mon.record_frame(4, 1, 700, 9_000, false);
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.health, CoplanarConsensusHealth::Fragmented);
    assert_eq!(s3.window.locked_frames, 0);
    assert_eq!(s3.window.outlier_tags_rejected, 12);
    assert_eq!(s3.worst_residual_mpx.lifetime_max, 9_000);

    // 5. Non-latching recovery back to Locked on a clean window!
    for _ in 0..4 {
        let _ = mon.record_frame(5, 5, 1_015, 500, true);
    }
    assert_eq!(mon.health(), CoplanarConsensusHealth::Locked);
    assert_eq!(mon.snapshot().inlier_tags.lifetime_max, 5);
}

#[test]
fn coplanar_consensus_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_536];

    let (len, allocs) = counted(|| {
        let mut cfg = CoplanarConsensusConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuCoplanarConsensusMonitor = McuCoplanarConsensusMonitor::new(cfg);

        for resid in [400u32, 600, 800, 1_100] {
            let _ = mon.record_frame(4, 4, 1_000, resid, true);
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.health, CoplanarConsensusHealth::Locked);
        assert_eq!(snap.worst_residual_mpx.samples, 4);
        assert_eq!(snap.inlier_tags.samples, 4);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_coplanar_consensus_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.health(), CoplanarConsensusHealth::NoBoard);
        assert_eq!(mon.snapshot().lifetime.frames, 0);
        n
    });

    assert_eq!(
        allocs, 0,
        "McuCoplanarConsensusMonitor must allocate zero heap"
    );

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"health\":\"locked\""));
    assert!(json.contains("\"consensus_permille\":1000,\"inlier_permille\":1000"));
    assert!(json.contains("\"locked_frames\":4,\"unlocked_frames\":0"));
    assert!(json.contains("\"outlier_tags_rejected\":0"));
    assert!(json.contains("\"worst_residual_mpx\":{\"samples\":4"));
    assert!(json.contains("\"inlier_tags\":{\"samples\":4"));
    assert!(
        !json.contains("\"min\":") && !json.contains("\"min_") && !json.contains("_min\":"),
        "JSON must strictly omit any min keys: {json}"
    );
}
