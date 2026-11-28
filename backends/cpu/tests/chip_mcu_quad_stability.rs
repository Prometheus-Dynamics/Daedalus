//! Integration tests for `#![no_std]` zero-alloc [`McuQuadStabilityGuard`]: stationary square
//! tracking, `±77 px` trapezoid warp rejection (`SkewRejected` without poisoning anchor),
//! frame-to-frame corner jump & per-side delta drift detection (`DriftDetected`), bow-tie /
//! degenerate quad rejection, LRU eviction, and zero-`core::fmt` JSON export (omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuQuadStabilityConfig, McuQuadStabilityGuard, QuadStabilityVerdict, write_quad_stability_json,
};

const fn square_q4(x0_px: i32, y0_px: i32, side_px: i32) -> [(i32, i32); 4] {
    let x0 = x0_px * 16;
    let y0 = y0_px * 16;
    let s = side_px * 16;
    [(x0, y0), (x0 + s, y0), (x0 + s, y0 + s), (x0, y0 + s)]
}

#[test]
fn quad_stability_catches_trapezoid_warp_corner_drift_and_is_zero_alloc() {
    let mut guard = McuQuadStabilityGuard::<8, 16>::new(McuQuadStabilityConfig::new());
    let mut json_buf = [0u8; 1536];

    let ((first_s, warp_s, recover_v, jump_s, scale_s, json_len), allocs) = counted(|| {
        let base = square_q4(100, 100, 280);
        let first_s = guard.record_quad_detailed(7, base);
        assert_eq!(first_s.verdict, QuadStabilityVerdict::Stable);

        // 8 steady frames with tiny subpixel jitter (±4 q4 = ±0.25 px).
        for i in 0..8i32 {
            let d = if i % 2 == 0 { 4 } else { -4 };
            let jittered = [
                (base[0].0 + d, base[0].1),
                (base[1].0 + d, base[1].1),
                (base[2].0 + d, base[2].1),
                (base[3].0 + d, base[3].1),
            ];
            assert_eq!(guard.record_quad(7, jittered), QuadStabilityVerdict::Stable);
        }

        // Grotesque ±77 px trapezoid warp: bottom corners pulled inward by 77 px each
        // (top = 280 px = 4480 q4, bottom = 126 px = 2016 q4 -> opp_skew = 550 pm > 250 pm).
        let warp = 77 * 16;
        let trapezoid = [
            base[0],
            base[1],
            (base[2].0 - warp, base[2].1),
            (base[3].0 + warp, base[3].1),
        ];
        let warp_s = guard.record_quad_detailed(7, trapezoid);
        assert_eq!(warp_s.verdict, QuadStabilityVerdict::SkewRejected);

        // Anchor was NOT poisoned by the rejected trapezoid: next clean frame stays Stable.
        let recover_v = guard.record_quad(7, base);

        // Runaway rigid corner jump (+32 px = +512 q4 > 256 q4) with valid square geometry.
        let jumped = square_q4(132, 100, 280);
        let jump_s = guard.record_quad_detailed(7, jumped);
        assert_eq!(jump_s.verdict, QuadStabilityVerdict::DriftDetected);

        // Per-side scale drift on a smaller 40x40 px tag: expanding by +12 px per side
        // (+300 pm > 200 pm) while max corner jump stays within 256 q4 -> DriftDetected.
        let small = square_q4(200, 200, 40);
        assert_eq!(guard.record_quad(9, small), QuadStabilityVerdict::Stable);
        let scaled = square_q4(194, 194, 52); // each corner moves (6, 6) px (~135 q4 <= 256 q4)
        let scale_s = guard.record_quad_detailed(9, scaled);
        assert_eq!(scale_s.verdict, QuadStabilityVerdict::DriftDetected);

        let len = write_quad_stability_json(&guard, &mut json_buf).expect("json fits");
        (first_s, warp_s, recover_v, jump_s, scale_s, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state quad stability checks and JSON export must not allocate"
    );

    assert!(!first_s.had_prev);
    assert!(first_s.is_convex);
    assert_eq!(first_s.side_len_q4, [4_480; 4]);
    assert_eq!(first_s.side_sq, [4_480u64 * 4_480u64; 4]);
    assert_eq!(first_s.opp_skew_permille, 0);
    assert_eq!(first_s.diag_skew_permille, 0);
    assert_eq!(first_s.diag_ratio_permille, 1_000);

    assert_eq!(warp_s.opp_skew_permille, 550);
    assert!(warp_s.corner_jump_q4 >= 77 * 16 - 8);
    assert_eq!(recover_v, QuadStabilityVerdict::Stable);

    assert_eq!(jump_s.opp_skew_permille, 0);
    assert_eq!(jump_s.corner_jump_q4, 32 * 16);

    assert!(scale_s.corner_jump_q4 <= 256);
    assert_eq!(scale_s.side_delta_permille, 300);

    assert_eq!(guard.total_quads(), 14);
    assert_eq!(guard.stable_quads(), 11);
    assert_eq!(guard.skew_rejects(), 1);
    assert_eq!(guard.drift_events(), 2);
    assert_eq!(guard.tracked_tags(), 2);
    assert_eq!(guard.peak_opp_skew_permille(), 550);
    assert_eq!(guard.peak_side_delta_permille(), 550);

    let jitter = guard.corner_jitter_stats();
    assert_eq!(jitter.samples, 12);
    assert!(jitter.max_us >= 77 * 16 - 8);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"total_quads\":14,\"stable_quads\":11,\"drift_events\":2,\"skew_rejects\":1,"
    ));
    assert!(json.contains("\"tracked_tags\":2,\"evictions\":0"));
    assert!(json.contains("\"last_tag_id\":9,\"last_verdict\":\"drift_detected\""));
    assert!(json.contains("\"peak_opp_skew_permille\":550,\"peak_side_delta_permille\":550"));
    assert!(json.contains("\"corner_jitter_q4\":{\"samples\":12,"));
    assert!(json.contains("\"opp_skew_permille\":{\"samples\":14,"));
    assert!(
        !json.contains("min"),
        "quad stability JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn quad_stability_rejects_bowtie_degenerate_handles_lru_eviction_clear_and_reset() {
    let mut guard = McuQuadStabilityGuard::<2, 8>::new(McuQuadStabilityConfig::new());

    // Self-intersecting bow-tie quad (swapped c2 and c3) -> SkewRejected.
    let sq = square_q4(50, 50, 100);
    let bowtie = [sq[0], sq[1], sq[3], sq[2]];
    let bt = guard.record_quad_detailed(1, bowtie);
    assert!(!bt.is_convex);
    assert_eq!(bt.verdict, QuadStabilityVerdict::SkewRejected);

    // Degenerate zero-length edge -> SkewRejected.
    let collapsed = [sq[0], sq[0], sq[2], sq[3]];
    assert_eq!(
        guard.record_quad(1, collapsed),
        QuadStabilityVerdict::SkewRejected
    );

    // Reversed winding (CCW) valid square is still convex -> Stable.
    let ccw = [sq[0], sq[3], sq[2], sq[1]];
    assert_eq!(guard.record_quad(1, ccw), QuadStabilityVerdict::Stable);
    assert_eq!(guard.record_quad(2, sq), QuadStabilityVerdict::Stable);
    assert_eq!(guard.tracked_tags(), 2);
    assert_eq!(guard.evictions(), 0);

    // 3rd tag evicts oldest (tag 1) from 2-slot table.
    assert_eq!(guard.record_quad(3, sq), QuadStabilityVerdict::Stable);
    assert_eq!(guard.tracked_tags(), 2);
    assert_eq!(guard.evictions(), 1);
    assert!(!guard.clear_tag(1));
    assert!(guard.clear_tag(2));
    assert_eq!(guard.tracked_tags(), 1);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(
        guard.write_quad_stability_json(&mut tiny),
        Err(WebFrameError)
    );

    // Reset clears all slots, counters, and windows while preserving config.
    let cfg = guard.config();
    guard.reset();
    assert_eq!(guard.total_quads(), 0);
    assert_eq!(guard.tracked_tags(), 0);
    assert_eq!(guard.drift_events(), 0);
    assert_eq!(guard.skew_rejects(), 0);
    assert_eq!(guard.evictions(), 0);
    assert_eq!(guard.config(), cfg);
}
