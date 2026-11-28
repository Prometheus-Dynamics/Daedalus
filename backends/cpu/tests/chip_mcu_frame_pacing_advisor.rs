//! Integration tests for `#![no_std]` zero-alloc [`McuFramePacingAdvisor`]:
//! - Pure-32-bit VTS <-> period_us <-> fps_x10 math (`VTS=780 -> 756` for `50.0 FPS`),
//! - Hysteretic `Hold / SpeedUp / BackOff` closed-loop convergence without SOF-cliff chatter,
//! - Sliding-window monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero `min`),
//! - Zero-`core::fmt` `/v1/vision/pacing` JSON serialization (`WebFrameError`, zero `"min"` keys),
//! - `CountingAlloc` zero-heap-allocation proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DEFAULT_INITIAL_VTS, DEFAULT_LINE_TIME_NS, DEFAULT_VTS_CEILING, DEFAULT_VTS_FLOOR,
    FramePacingAdvisorConfig, McuFramePacingAdvisor, PacingAction, PacingAdvisorSample,
    PacingAdvisorVerdict, period_us_to_vts_ceil, vts_to_fps_x10, vts_to_period_us,
    write_frame_pacing_advisor_json,
};

#[test]
fn vts_period_math_and_closed_loop_tuning_780_to_756_without_chatter() {
    // 756 lines * 26_455 ns = 19_999_980 ns -> 20_000 us = 50.0 FPS (500).
    assert_eq!(
        vts_to_period_us(DEFAULT_VTS_FLOOR, DEFAULT_LINE_TIME_NS),
        20_000
    );
    assert_eq!(vts_to_fps_x10(DEFAULT_VTS_FLOOR, DEFAULT_LINE_TIME_NS), 500);
    // 780 lines * 26_455 ns = 20_634_900 ns -> 20_635 us = 48.5 FPS (485).
    assert_eq!(
        vts_to_period_us(DEFAULT_INITIAL_VTS, DEFAULT_LINE_TIME_NS),
        20_635
    );
    assert_eq!(
        vts_to_fps_x10(DEFAULT_INITIAL_VTS, DEFAULT_LINE_TIME_NS),
        485
    );
    assert_eq!(period_us_to_vts_ceil(20_000, DEFAULT_LINE_TIME_NS), 756);
    assert_eq!(period_us_to_vts_ceil(20_001, DEFAULT_LINE_TIME_NS), 757);
    assert_eq!(period_us_to_vts_ceil(0, DEFAULT_LINE_TIME_NS), 1);
    assert_eq!(
        period_us_to_vts_ceil(u32::MAX, DEFAULT_LINE_TIME_NS),
        u16::MAX
    );
    assert_eq!(period_us_to_vts_ceil(20_000, 0), u16::MAX);

    let cfg = FramePacingAdvisorConfig {
        vts_floor: DEFAULT_VTS_FLOOR,
        vts_ceiling: DEFAULT_VTS_CEILING,
        line_time_ns: DEFAULT_LINE_TIME_NS,
        sof_cliff_margin_us: 1_500,
        hysteresis_frames: 8,
        speedup_deadband_us: 600,
        max_vts_step: 0,
    };
    let mut advisor: McuFramePacingAdvisor<32> =
        McuFramePacingAdvisor::new(cfg, DEFAULT_INITIAL_VTS);
    assert_eq!(advisor.current_vts(), 780);
    assert_eq!(advisor.current_period_us(), 20_635);

    // 7 clean frames hold; 8th clean frame emits SpeedUp { target_vts: 756 }.
    for _ in 0..7 {
        assert_eq!(advisor.record(16_000, 11_000, false), PacingAction::Hold);
    }
    let act = advisor.record(16_000, 11_000, false);
    assert_eq!(act, PacingAction::SpeedUp { target_vts: 756 });
    let snap = advisor.snapshot();
    assert_eq!(snap.verdict, PacingAdvisorVerdict::HeadroomAvailable);
    assert_eq!(snap.recommended_vts, 756);
    assert_eq!(snap.speedups_emitted, 1);

    // Apply VTS=756 (50.0 FPS) and verify stable Optimal Hold.
    assert_eq!(advisor.apply_action(act), 756);
    assert_eq!(advisor.current_fps_x10(), 500);
    for _ in 0..16 {
        assert_eq!(advisor.record(16_000, 11_000, false), PacingAction::Hold);
    }
    let settled = advisor.snapshot();
    assert_eq!(settled.verdict, PacingAdvisorVerdict::Optimal);
    assert_eq!(settled.headroom_us, 4_000);
    assert_eq!(settled.margin_headroom_us, 2_500);
    assert_eq!(settled.det_share_permille, 688);

    // Transient 3-frame SOF-cliff excursion (< hysteresis_frames) must NOT trigger BackOff.
    for _ in 0..3 {
        assert_eq!(advisor.record(19_200, 14_000, false), PacingAction::Hold);
    }
    for _ in 0..10 {
        assert_eq!(advisor.record(16_000, 11_000, false), PacingAction::Hold);
    }
    assert_eq!(advisor.snapshot().backoffs_emitted, 0);

    // Sustained SOF-cliff encroachment (loop_us = 19_100 -> 900 us < 1_500 us margin).
    for _ in 0..7 {
        assert_eq!(advisor.record(19_100, 14_200, false), PacingAction::Hold);
    }
    let backoff = advisor.record(19_100, 14_200, false);
    let backed_vts = match backoff {
        PacingAction::BackOff { target_vts } => target_vts,
        other => panic!("expected BackOff, got {other:?}"),
    };
    assert!(backed_vts > 756 && backed_vts <= DEFAULT_VTS_CEILING);
    assert_eq!(advisor.snapshot().verdict, PacingAdvisorVerdict::NearCliff);
    assert_eq!(advisor.snapshot().backoffs_emitted, 1);

    // Apply backed-off VTS and keep feeding 19_100 us: must sit in deadband and NEVER chatter!
    advisor.apply_action(backoff);
    for _ in 0..48 {
        assert_eq!(advisor.record(19_100, 14_200, false), PacingAction::Hold);
    }
    let quiet = advisor.snapshot();
    assert_eq!(quiet.current_vts, backed_vts);
    assert_eq!(quiet.speedups_emitted, 1);
    assert_eq!(quiet.backoffs_emitted, 1);
    assert!(quiet.margin_headroom_us >= 0);

    // Sustained dropped VSYNC triggers BackOff even if loop_us appears short, and blocks SpeedUp.
    for _ in 0..7 {
        assert_eq!(advisor.record(15_000, 10_000, true), PacingAction::Hold);
    }
    let drop_backoff = advisor.record(15_000, 10_000, true);
    assert!(
        matches!(drop_backoff, PacingAction::BackOff { target_vts } if target_vts > backed_vts)
    );
    assert_eq!(advisor.snapshot().verdict, PacingAdvisorVerdict::OverCliff);
    assert_eq!(advisor.snapshot().window_dropped_vsync, 8);
    advisor.apply_action(drop_backoff);

    // Clean frames still cannot SpeedUp until all 8 drops slide out of the 32-frame window.
    for _ in 0..24 {
        assert_eq!(advisor.record(14_000, 9_000, false), PacingAction::Hold);
    }
    assert!(advisor.snapshot().window_dropped_vsync > 0);
    // Flush the remaining drops + hysteresis_frames -> cleanly speeds back up to vts_floor.
    let mut saw_recovery_speedup = false;
    for _ in 0..24 {
        if let PacingAction::SpeedUp { target_vts } = advisor.record(14_000, 9_000, false) {
            assert_eq!(target_vts, DEFAULT_VTS_FLOOR);
            saw_recovery_speedup = true;
            break;
        }
    }
    assert!(saw_recovery_speedup);
}

#[test]
fn sliding_window_monotonic_stats_slew_cap_json_and_zero_alloc() {
    let cfg = FramePacingAdvisorConfig {
        vts_floor: 756,
        vts_ceiling: 1_260,
        line_time_ns: DEFAULT_LINE_TIME_NS,
        sof_cliff_margin_us: 1_500,
        hysteresis_frames: 4,
        speedup_deadband_us: 500,
        max_vts_step: 10,
    };
    let mut advisor: McuFramePacingAdvisor<16> = McuFramePacingAdvisor::new(cfg, 780);

    // Push a large spike first, then 16 lower samples so spike ages out of window max while
    // lifetime_max retains it.
    let _ = advisor.record_sample(PacingAdvisorSample {
        loop_us: 25_000,
        det_us: 19_000,
        dropped_vsync: false,
    });
    for i in 0..16u32 {
        let _ = advisor.record(12_000 + i * 200, 8_000 + i * 100, false);
    }
    let snap = advisor.snapshot();
    assert_eq!(snap.window_frames, 16);
    assert_eq!(snap.lifetime_frames, 17);
    assert_eq!(snap.loop_us.max, 15_000);
    assert_eq!(snap.loop_us.lifetime_max, 25_000);
    assert_eq!(snap.det_us.max, 9_500);
    assert_eq!(snap.det_us.lifetime_max, 19_000);
    assert!(snap.loop_us.p50 <= snap.loop_us.p90);
    assert!(snap.loop_us.p90 <= snap.loop_us.p99);
    assert!(snap.loop_us.p99 <= snap.loop_us.max);
    assert!(snap.loop_us.avg <= snap.loop_us.max);
    assert!(snap.det_us.p50 <= snap.det_us.p90);
    assert!(snap.det_us.p90 <= snap.det_us.p99);
    assert!(snap.det_us.p99 <= snap.det_us.max);
    // The 25_000 spike just slid out on the 16th sample, so speedup_streak == 1 (Hold).
    assert_eq!(snap.speedup_streak, 1);
    assert_eq!(snap.action, PacingAction::Hold);
    // 3 more clean frames complete hysteresis_frames = 4; max_vts_step = 10 caps 780 -> 770.
    assert_eq!(advisor.record(14_000, 9_000, false), PacingAction::Hold);
    assert_eq!(advisor.record(14_000, 9_000, false), PacingAction::Hold);
    assert_eq!(
        advisor.record(14_000, 9_000, false),
        PacingAction::SpeedUp { target_vts: 770 }
    );

    // Alternating 50% hot/cool stream at 756 must still trigger BackOff via p90.
    let mut alt: McuFramePacingAdvisor<16> = McuFramePacingAdvisor::new(
        FramePacingAdvisorConfig {
            hysteresis_frames: 4,
            ..FramePacingAdvisorConfig::new()
        },
        756,
    );
    let mut alt_backed_off = false;
    for i in 0..24u32 {
        let loop_us = if i % 2 == 0 { 19_500 } else { 15_000 };
        if matches!(
            alt.record(loop_us, 10_000, false),
            PacingAction::BackOff { .. }
        ) {
            alt_backed_off = true;
            break;
        }
    }
    assert!(alt_backed_off);

    // Zero-`core::fmt` `/v1/vision/pacing` JSON serialization + negative headroom + no `"min"` key.
    let mut over: McuFramePacingAdvisor<8> = McuFramePacingAdvisor::new(cfg, 756);
    for _ in 0..4 {
        let _ = over.record(22_000, 17_000, false);
    }
    let over_snap = over.snapshot();
    assert_eq!(over_snap.verdict, PacingAdvisorVerdict::OverCliff);
    assert_eq!(over_snap.headroom_us, -2_000);
    assert_eq!(over_snap.margin_headroom_us, -3_500);

    let mut json_buf = [0u8; 1024];
    let n = write_frame_pacing_advisor_json(&mut json_buf, &over_snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/vision/pacing\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"verdict\":\"over_cliff\""));
    assert!(s.contains("\"action\":\"back_off\""));
    assert!(s.contains("\"headroom_us\":-2000"));
    assert!(s.contains("\"margin_headroom_us\":-3500"));
    assert!(s.contains("\"vts_floor\":756"));
    assert!(s.contains("\"vts_ceiling\":1260"));
    assert!(s.contains("\"lifetime_max\":22000"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain a min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain a _min key: {s}"
    );

    // Short buffer returns WebFrameError cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(
        write_frame_pacing_advisor_json(&mut tiny, &over_snap),
        Err(WebFrameError)
    );

    // Overflow-free pure-32-bit mean on huge u32 samples + reset().
    over.reset(780);
    assert_eq!(over.snapshot().window_frames, 0);
    assert_eq!(over.snapshot().lifetime_frames, 0);
    assert_eq!(over.snapshot().current_vts, 780);
    let _ = over.record(u32::MAX, u32::MAX, false);
    let _ = over.record(u32::MAX, u32::MAX, false);
    assert_eq!(over.snapshot().loop_us.avg, u32::MAX);

    // Degenerate W = 0 never panics.
    let mut zero_w: McuFramePacingAdvisor<0> = McuFramePacingAdvisor::new(cfg, 780);
    assert_eq!(zero_w.record(15_000, 10_000, false), PacingAction::Hold);
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof across steady-state record + snapshot + JSON.
    let mut hot: McuFramePacingAdvisor<32> = McuFramePacingAdvisor::new(cfg, 780);
    let mut out = [0u8; 1024];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let act = hot.record(15_000 + (i & 7) * 50, 10_000, false);
            if matches!(
                act,
                PacingAction::SpeedUp { .. } | PacingAction::BackOff { .. }
            ) {
                hot.apply_action(act);
            }
        }
        let s = hot.snapshot();
        let len = write_frame_pacing_advisor_json(&mut out, &s).unwrap();
        assert!(len > 100);
    });
    assert_eq!(allocs, 0);
}
