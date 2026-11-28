//! Integration tests for `#![no_std]` zero-alloc [`McuPoseStabilityMonitor`]: exact pure-32-bit
//! Q10/Q20 dot-product & Euclidean 3-D distance helpers, per-tag IPPE normal flip & translation
//! jump detection, gap continuity reset, LRU tag eviction, non-latching `PoseStabilityHealth`
//! (`Locked | Jittery | Flipping | Unstable`) transitions & recovery, rolling
//! `RollingLogLinearHist` stats (`AVG/P50/P90/P99/MAX` + `lifetime_max`),
//! `write_pose_stability_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuPoseStabilityMonitor, POSE_Q10_UNIT, POSE_Q20_UNIT, PoseObservation, PoseStabilityConfig,
    PoseStabilityHealth, dist3_mm, isqrt_u32, jump_exceeds_mm, normal_dot_q20,
    write_pose_stability_json,
};

#[test]
fn pure32_geometry_helpers_match_exact_math() {
    assert_eq!(isqrt_u32(0), 0);
    assert_eq!(isqrt_u32(1), 1);
    assert_eq!(isqrt_u32(15), 3);
    assert_eq!(isqrt_u32(16), 4);
    assert_eq!(isqrt_u32(1_000_000), 1_000);
    assert_eq!(dist3_mm(30, 40, 0), 50);
    assert_eq!(dist3_mm(100, 200, 200), 300);
    assert!(!jump_exceeds_mm(100, 100, 100, 250)); // sqrt(30000) ~ 173 <= 250
    assert!(jump_exceeds_mm(100, 200, 200, 250)); // 300 > 250
    assert_eq!(
        normal_dot_q20(0, 0, POSE_Q10_UNIT, 0, 0, POSE_Q10_UNIT),
        POSE_Q20_UNIT
    );
    assert_eq!(
        normal_dot_q20(0, 0, POSE_Q10_UNIT, 0, 0, -POSE_Q10_UNIT),
        -POSE_Q20_UNIT
    );
}

#[test]
fn ippe_flips_translation_jumps_gap_continuity_lru_and_recovery() {
    let mut cfg = PoseStabilityConfig::new();
    cfg.window_samples = 4;
    cfg.max_gap_frames = 3;
    cfg.jump_threshold_mm = 250;
    let mut mon: McuPoseStabilityMonitor<2> = McuPoseStabilityMonitor::new(cfg);

    // 1. Steady tag 7 -> Locked.
    let o0 = mon.record_pose(
        0,
        PoseObservation {
            tag_id: 7,
            nx_q10: 0,
            ny_q10: 0,
            nz_q10: 1_024,
            tx_mm: 100,
            ty_mm: -50,
            tz_mm: 1_500,
            jitter_mpx: 200,
            skew_permille: 80,
        },
    );
    assert!(!o0.continuous);
    assert_eq!(o0.health, PoseStabilityHealth::Locked);

    let o1 = mon.record_pose(
        1,
        PoseObservation {
            tag_id: 7,
            nx_q10: 50,
            ny_q10: 0,
            nz_q10: 1_023,
            tx_mm: 110,
            ty_mm: -45,
            tz_mm: 1_510,
            jitter_mpx: 250,
            skew_permille: 90,
        },
    );
    assert!(o1.continuous);
    assert!(!o1.pose_flip);
    assert!(!o1.translation_jump);
    assert_eq!(o1.health, PoseStabilityHealth::Locked);

    // 2. IPPE normal flip (~60 deg -> dot ~ 524_288 < 741_455) -> Flipping!
    let o2 = mon.record_pose(
        2,
        PoseObservation {
            tag_id: 7,
            nx_q10: 887,
            ny_q10: 0,
            nz_q10: 512,
            tx_mm: 115,
            ty_mm: -45,
            tz_mm: 1_515,
            jitter_mpx: 400,
            skew_permille: 120,
        },
    );
    assert!(o2.continuous);
    assert!(o2.pose_flip);
    assert!(!o2.translation_jump);
    assert_eq!(o2.health, PoseStabilityHealth::Flipping);

    // 3. Translation jump (300 mm > 250 mm) in same window as flip -> Unstable!
    let o3 = mon.record_pose(
        3,
        PoseObservation {
            tag_id: 7,
            nx_q10: 887,
            ny_q10: 0,
            nz_q10: 512,
            tx_mm: 215,
            ty_mm: 155,
            tz_mm: 1_715,
            jitter_mpx: 1_800,
            skew_permille: 400,
        },
    );
    assert!(o3.continuous);
    assert!(!o3.pose_flip);
    assert!(o3.translation_jump);
    assert_eq!(o3.jump_mm, 300);
    assert!(o3.high_jitter);
    assert!(o3.high_skew);
    assert_eq!(o3.health, PoseStabilityHealth::Unstable);

    let tag7 = mon.get_tag(7).unwrap();
    assert_eq!(tag7.flips, 1);
    assert_eq!(tag7.jumps, 1);

    // 4. Returning after > max_gap_frames (gap = 10 > 3) does NOT false-flag a flip/jump!
    // Plus 3 more clean observations roll a clean window -> recovers back to Locked!
    for step in 0..4u32 {
        let out = mon.record_pose(
            13 + step,
            PoseObservation {
                tag_id: 7,
                nx_q10: 0,
                ny_q10: 0,
                nz_q10: -1_024,
                tx_mm: -500,
                ty_mm: 400,
                tz_mm: 2_800,
                jitter_mpx: 150,
                skew_permille: 60,
            },
        );
        if step == 0 {
            assert!(!out.continuous);
            assert!(!out.pose_flip);
            assert!(!out.translation_jump);
        }
    }
    assert_eq!(mon.health(), PoseStabilityHealth::Locked);

    // 5. LRU eviction with MAX_TAGS = 2: insert tags 8 and 9 -> tag 7 (oldest) evicted.
    let _ = mon.record_pose(
        20,
        PoseObservation {
            tag_id: 8,
            nz_q10: 1_024,
            ..PoseObservation::default()
        },
    );
    let _ = mon.record_pose(
        21,
        PoseObservation {
            tag_id: 9,
            nz_q10: 1_024,
            ..PoseObservation::default()
        },
    );
    assert!(mon.get_tag(7).is_none());
    assert!(mon.get_tag(8).is_some());
    assert!(mon.get_tag(9).is_some());
}

#[test]
fn pose_stability_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut cfg = PoseStabilityConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuPoseStabilityMonitor<8> = McuPoseStabilityMonitor::new(cfg);

        for f in 0..4u32 {
            let _ = mon.record_pose(
                f,
                PoseObservation {
                    tag_id: 1,
                    nx_q10: 0,
                    ny_q10: 0,
                    nz_q10: 1_024,
                    tx_mm: 100 + (f as i32) * 5,
                    ty_mm: 0,
                    tz_mm: 1_200,
                    jitter_mpx: 300 + f * 500,
                    skew_permille: 100 + (f as u16) * 100,
                },
            );
        }

        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.health, PoseStabilityHealth::Jittery);
        assert_eq!(snap.jitter_mpx.samples, 4);
        assert_eq!(snap.skew_permille.samples, 4);
        assert_eq!(snap.jitter_mpx.lifetime_max, 1_800);
        assert_eq!(snap.skew_permille.lifetime_max, 400);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_pose_stability_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().tracked_tags, 0);
        n
    });

    assert_eq!(allocs, 0, "McuPoseStabilityMonitor must allocate zero heap");

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"health\":\"jittery\""));
    assert!(json.contains("\"tracked_tags\":1,\"window_samples\":4,\"windows_completed\":1"));
    assert!(json.contains("\"jitter_mpx\":{\"samples\":4"));
    assert!(json.contains("\"skew_permille\":{\"samples\":4"));
    assert!(
        !json.contains("\"min\":") && !json.contains("\"min_") && !json.contains("_min\":"),
        "JSON must strictly omit any min keys: {json}"
    );
}
