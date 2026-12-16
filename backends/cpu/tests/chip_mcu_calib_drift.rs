//! Integration tests for `#![no_std]` zero-alloc [`McuCalibrationDriftMonitor`]: pure-32-bit
//! `focal_drift_permille`, all 4 non-latching [`CalibrationHealth`] states (`Uncalibrated |
//! Locked | Drifting | RecalibrateRecommended`) driven by drift permille, `reproj_p99_mpx`, and
//! `pose_flip_events`, rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//! `min`) for `reproj_mpx` & `drift_permille`, `write_calib_drift_json`, and `CountingAlloc`
//! zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CalibDriftConfig, CalibDriftSample, CalibrationHealth, McuCalibrationDriftMonitor,
    focal_drift_permille, write_calib_drift_json,
};

#[test]
fn drift_math_health_states_and_non_latching_recovery() {
    // Pure-32-bit focal drift permille checks (including symmetric negative & >100% wrong-lens).
    assert_eq!(focal_drift_permille(8_000, 0), 0);
    assert_eq!(focal_drift_permille(8_000, 8_000), 0);
    assert_eq!(focal_drift_permille(8_400, 8_000), 50); // +5.0%
    assert_eq!(focal_drift_permille(7_600, 8_000), 50); // -5.0%
    assert_eq!(focal_drift_permille(16_000, 8_000), 1_000); // +100%
    assert_eq!(focal_drift_permille(20_000, 8_000), 1_500); // +150%

    // Uncalibrated baseline (0, 0) -> Uncalibrated.
    let mut cfg = CalibDriftConfig::new(0, 0);
    cfg.window_samples = 4;
    let mut mon: McuCalibrationDriftMonitor = McuCalibrationDriftMonitor::new(cfg);
    assert!(!mon.is_calibrated());
    assert_eq!(mon.health(), CalibrationHealth::Uncalibrated);

    // Set factory baseline (800.0 px, 800.0 px) -> Locked.
    mon.set_baseline(8_000, 8_000);
    assert!(mon.is_calibrated());
    assert_eq!(mon.health(), CalibrationHealth::Locked);

    // Window 1: Locked (1% drift, 0.8 px reproj, 0 flips).
    for i in 0..4u32 {
        let out = mon.record_frame(8_080, 7_960, 800 + i * 50, 0);
        assert_eq!(out.fx_drift_permille, 10);
        assert_eq!(out.fy_drift_permille, 5);
        assert_eq!(out.max_drift_permille, 10);
        assert!(!out.high_reproj);
        assert_eq!(out.health, CalibrationHealth::Locked);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), CalibrationHealth::Locked);

    // Window 2: Drifting via fy axis (4.0% = 40 permille >= 30, < 80).
    for _ in 0..4 {
        let out = mon.record_frame(8_000, 8_320, 900, 0);
        assert_eq!(out.fx_drift_permille, 0);
        assert_eq!(out.fy_drift_permille, 40);
        assert_eq!(out.max_drift_permille, 40);
    }
    assert_eq!(mon.health(), CalibrationHealth::Drifting);
    assert_eq!(mon.window_counts().drifted_frames, 4);
    assert_eq!(mon.window_counts().max_fy_drift_permille, 40);

    // Window 3: RecalibrateRecommended via reproj_p99_mpx (> 5000 mpx = 5.0 px).
    for _ in 0..4 {
        let out = mon.record_frame(8_040, 8_020, 6_000, 0);
        assert!(out.high_reproj);
    }
    assert_eq!(mon.health(), CalibrationHealth::RecalibrateRecommended);
    assert_eq!(mon.window_counts().high_reproj_frames, 4);

    // Window 4: Clean Locked window recovers automatically while lifetime preserves history.
    for _ in 0..4 {
        let _ = mon.record_sample(CalibDriftSample {
            live_fx_x10: 8_010,
            live_fy_x10: 7_990,
            reproj_mpx: 700,
            pose_flips: 0,
        });
    }
    assert_eq!(mon.health(), CalibrationHealth::Locked);
    assert_eq!(mon.window_counts().high_reproj_frames, 0);
    assert_eq!(mon.lifetime_counts().high_reproj_frames, 4);
    assert_eq!(mon.reproj_stats().max, 700);
    assert_eq!(mon.reproj_stats().lifetime_max, 6_000);

    // Pose flips: 1 flip -> Drifting; 5 flips -> RecalibrateRecommended via flush_window.
    let _ = mon.record_frame(8_000, 8_000, 700, 1);
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert_eq!(mon.health(), CalibrationHealth::Drifting);

    let _ = mon.record_frame(8_000, 8_000, 700, 4);
    mon.record_pose_flip();
    assert!(mon.flush_window());
    assert_eq!(mon.health(), CalibrationHealth::RecalibrateRecommended);
    assert_eq!(mon.window_counts().pose_flip_events, 5);
    assert_eq!(mon.lifetime_counts().pose_flip_events, 6);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = CalibDriftConfig::new(0, 0);
        cfg.window_samples = 4;
        let mut mon: McuCalibrationDriftMonitor = McuCalibrationDriftMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        mon.set_baseline(10_000, 10_000);
        let _ = mon.record_frame(10_100, 10_050, 900, 0); // 10 pm
        let _ = mon.record_frame(10_200, 10_150, 1_200, 0); // 20 pm
        let _ = mon.record_frame(10_500, 10_400, 3_000, 1); // 50 pm, high reproj
        let _ = mon.record_frame(11_000, 10_800, 4_200, 0); // 100 pm (>= 80 -> recalibrate)

        let rp = mon.reproj_stats();
        assert_eq!(rp.samples, 4);
        assert_eq!(rp.max, 4_200);
        assert!(rp.p50 <= rp.p90 && rp.p90 <= rp.p99 && rp.p99 <= rp.max);

        let dr = mon.drift_stats();
        assert_eq!(dr.samples, 4);
        assert_eq!(dr.max, 100);
        assert!(dr.p50 <= dr.p90 && dr.p90 <= dr.p99 && dr.p99 <= dr.max);

        let mut tiny = [0u8; 32];
        assert_eq!(write_calib_drift_json(&mon, &mut tiny), Err(WebFrameError));
        let f_n = write_calib_drift_json(&mon, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.health(), CalibrationHealth::Locked);
        assert_eq!(mon.lifetime_counts().frames, 0);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuCalibrationDriftMonitor must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"uncalibrated\",\"calibrated\":false"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"health\":\"recalibrate_recommended\",\"calibrated\":true"));
    assert!(full_json.contains("\"ref_fx_x10\":10000,\"ref_fy_x10\":10000"));
    assert!(
        full_json.contains("\"pose_flip_events\":1,\"high_reproj_frames\":2,\"drifted_frames\":2")
    );
    assert!(full_json.contains("\"reproj_mpx\":{\"samples\":4,"));
    assert!(full_json.contains("\"drift_permille\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":100,\"lifetime_max\":100"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
