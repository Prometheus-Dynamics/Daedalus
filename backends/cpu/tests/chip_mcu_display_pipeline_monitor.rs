//! Integration tests for `#![no_std]` zero-alloc [`McuDisplayPipelineMonitor`]:
//! - Real-time framebuffer commit & VSYNC accounting (`frames_committed`, `underrun_count`,
//!   `vsync_timeout_count`, `skipped_commits`, `refresh_fps_x10`, `dirty_area_permille`),
//! - Lockstep double-buffered [`LogLinearHist`] distributions for `vsync_wait_us` and `redraw_us`
//!   (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`DisplayVerdict`] (`Smooth -> TearingRisk -> Underrun -> Smooth`) transitions,
//! - Zero-`core::fmt` `/v1/display/health` JSON contract (`write_display_pipeline_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DisplayCommitSample, DisplayPipelineConfig, DisplayVerdict, McuDisplayPipelineMonitor,
    fps_x10_u32, write_display_pipeline_health_json,
};

#[test]
fn display_pipeline_monitor_verdicts_fps_dirty_area_and_recovery() {
    // 50 Hz target (20_000 us), 400_000 px framebuffer (e.g. 800x500).
    let mut cfg = DisplayPipelineConfig::new(20_000, 400_000);
    cfg.window_samples = 10;
    cfg.tearing_redraw_p99_permille = 850; // >= 17_000 us
    cfg.tearing_vsync_timeouts = 1;
    cfg.tearing_skipped_commits = 2;
    cfg.underrun_count_threshold = 1;
    cfg.underrun_vsync_timeouts = 4;
    cfg.underrun_skip_rate_permille = 300; // >= 30%

    let mut mon: McuDisplayPipelineMonitor<16> = McuDisplayPipelineMonitor::new(cfg);
    assert_eq!(mon.verdict(), DisplayVerdict::Smooth);

    // Pure-32-bit FPS x10 helper check: 60 frames in 1_000 ms = 600 (60.0 FPS).
    assert_eq!(fps_x10_u32(60, 1_000), 600);
    assert_eq!(fps_x10_u32(0, 1_000), 0);
    assert_eq!(fps_x10_u32(60, 0), 0);

    // 1. Smooth window: 10 committed frames at 20 ms cadence (200_000 dirty px = 500 permille).
    for i in 0u32..10 {
        let out = mon.record_smooth(1_200 + i * 50, 6_000 + i * 100, 200_000, 1_000 + i * 20);
        assert_eq!(out.dirty_area_permille, 500);
        assert_eq!(out.verdict, DisplayVerdict::Smooth);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, DisplayVerdict::Smooth);
    assert_eq!(s1.frames_committed, 10);
    assert_eq!(s1.underrun_count, 0);
    assert_eq!(s1.vsync_timeout_count, 0);
    assert_eq!(s1.skipped_commits, 0);
    assert_eq!(s1.dirty_area_permille, 500);
    // Window 1 spans 9 * 20 ms = 180 ms -> 10 * 10_000 / 180 = 555 (55.5 FPS).
    assert_eq!(s1.refresh_fps_x10, 555);
    assert_eq!(s1.vsync_wait_us.max, 1_650);
    assert_eq!(s1.redraw_us.max, 6_900);
    assert_eq!(s1.redraw_us.lifetime_max, 6_900);

    // 2. TearingRisk window: full-screen redraws (1000 permille) pushing redraw P99 >= 17_500 us +
    // 1 VSYNC timeout, zero underruns -> TearingRisk!
    let mut t = 1_200u32;
    for i in 0u32..10 {
        let _ = mon.record_commit(DisplayCommitSample {
            vsync_wait_us: 2_500,
            redraw_us: 17_800,
            dirty_pixels: 400_000,
            committed: true,
            underrun: false,
            vsync_timeout: i == 3,
            skipped: false,
            now_ms: t,
        });
        t += 20;
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, DisplayVerdict::TearingRisk);
    assert_eq!(s2.vsync_timeout_count, 1);
    assert_eq!(s2.dirty_area_permille, 1_000);
    // Window 2 spans 1_380 - 1_180 = 200 ms -> exact 50.0 FPS (500)!
    assert_eq!(s2.refresh_fps_x10, 500);
    assert_eq!(s2.redraw_us.lifetime_max, 17_800);

    // 3. Underrun window: 1 FIFO underrun + 2 skipped commits -> Underrun!
    for i in 0u32..10 {
        let _ = mon.record_commit(DisplayCommitSample {
            vsync_wait_us: 4_000,
            redraw_us: 12_000,
            dirty_pixels: 100_000,
            committed: i < 8,
            underrun: i == 5,
            vsync_timeout: false,
            skipped: i >= 8,
            now_ms: t,
        });
        t += 20;
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, DisplayVerdict::Underrun);
    assert_eq!(s3.frames_committed, 8);
    assert_eq!(s3.underrun_count, 1);
    assert_eq!(s3.skipped_commits, 2);
    assert_eq!(s3.dirty_area_permille, 250);
    assert_eq!(s3.refresh_fps_x10, 400); // 8 frames / 200 ms = 40.0 FPS
    assert_eq!(s3.lifetime.underrun_count, 1);
    assert_eq!(s3.lifetime.skipped_commits, 2);

    // 4. Non-latching recovery back to Smooth on a clean partial-redraw window!
    for _ in 0..10 {
        let _ = mon.record_smooth(800, 4_500, 80_000, t);
        t += 20;
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.windows_completed, 4);
    assert_eq!(s4.verdict, DisplayVerdict::Smooth);
    assert_eq!(s4.underrun_count, 0);
    assert_eq!(s4.skipped_commits, 0);
    assert_eq!(s4.dirty_area_permille, 200);
    assert_eq!(s4.refresh_fps_x10, 500);
    assert_eq!(s4.vsync_wait_us.lifetime_max, 4_000);
    assert_eq!(s4.redraw_us.lifetime_max, 17_800);
}

#[test]
fn display_pipeline_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = DisplayPipelineConfig::new(16_667, 100_000);
        cfg.window_samples = 4;
        let mut mon: McuDisplayPipelineMonitor<16> = McuDisplayPipelineMonitor::new(cfg);

        for i in 0u32..4 {
            let _ = mon.record_smooth(900 + i * 100, 3_500 + i * 250, 25_000, 100 + i * 16);
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, DisplayVerdict::Smooth);
        assert_eq!(snap.dirty_area_permille, 250);
        assert_eq!(snap.vsync_wait_us.samples, 4);
        assert_eq!(snap.redraw_us.samples, 4);
        assert_eq!(snap.redraw_us.max, 4_250);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_display_pipeline_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, DisplayVerdict::Smooth);
        assert_eq!(cleared.lifetime.frames_committed, 0);
        assert_eq!(cleared.vsync_wait_us.lifetime_max, 0);
        assert_eq!(cleared.redraw_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"smooth\""));
    assert!(json.contains("\"target_period_us\":16667"));
    assert!(json.contains("\"frames_committed\":4"));
    assert!(json.contains("\"underrun_count\":0"));
    assert!(json.contains("\"vsync_timeout_count\":0"));
    assert!(json.contains("\"skipped_commits\":0"));
    assert!(json.contains("\"refresh_fps_x10\":"));
    assert!(json.contains("\"dirty_area_permille\":250"));
    assert!(json.contains("\"vsync_wait_us\":{\"samples\":4"));
    assert!(json.contains("\"redraw_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":4250"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
