//! Integration tests for `#![no_std]` zero-alloc [`McuSensorClockMonitor`]:
//! - Pure-32-bit `fps_x10_from_period_us` and signed `period_drift_ppm_i32` (positive & negative),
//! - `record_sof_timestamp_us` (including 32-bit wrap-around) and `record_period_us`,
//! - Missed-SOF `frame_gap_count` (`> 1.5x` target) and truncated `short_frame_count` (`< 0.5x`),
//! - Consecutive `locked_streak` & `max_locked_streak`,
//! - Lockstep double-buffered [`LogLinearHist`] `period_us` and `abs_error_us`
//!   (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`ClockVerdict`] (`Locked -> Drifting -> Unstable -> Locked`) transitions,
//! - Zero-`core::fmt` `/v1/sensor/clock` JSON contract (`write_sensor_clock_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ClockVerdict, McuSensorClockMonitor, SensorClockConfig, fps_x10_from_period_us,
    period_drift_ppm_i32, write_sensor_clock_health_json,
};

#[test]
fn sensor_clock_monitor_drift_ppm_gaps_shorts_and_recovery() {
    // Pure-32-bit math checks.
    assert_eq!(fps_x10_from_period_us(20_000), 500); // 50.0 FPS
    assert_eq!(fps_x10_from_period_us(16_667), 600); // 60.0 FPS
    assert_eq!(fps_x10_from_period_us(0), 0);
    assert_eq!(period_drift_ppm_i32(20_000, 20_000), 0);
    assert_eq!(period_drift_ppm_i32(20_200, 20_000), 10_000); // +1.0% slow
    assert_eq!(period_drift_ppm_i32(19_800, 20_000), -10_000); // -1.0% fast
    assert_eq!(period_drift_ppm_i32(25_123, 20_000), 256_150); // exact bit-accurate u32 split!

    let mut cfg = SensorClockConfig::new(20_000);
    cfg.window_samples = 8;
    let mut mon: McuSensorClockMonitor<16> = McuSensorClockMonitor::new(cfg);
    assert_eq!(mon.verdict(), ClockVerdict::Locked);

    // 1. Locked window via record_sof_timestamp_us across u32::MAX wrap-around!
    let start = u32::MAX - 50_000;
    assert!(mon.record_sof_timestamp_us(start).is_none());
    let mut ts = start;
    for i in 0u32..8 {
        ts = ts.wrapping_add(20_000 + (i & 1) * 40);
        let out = mon.record_sof_timestamp_us(ts).unwrap();
        assert!(out.locked);
        assert!(!out.gap);
        assert!(!out.short_frame);
        assert_eq!(out.locked_streak, i + 1);
        assert_eq!(out.verdict, ClockVerdict::Locked);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, ClockVerdict::Locked);
    assert_eq!(s1.target_fps_x10, 500);
    assert_eq!(s1.actual_fps_x10, 500);
    assert_eq!(s1.frame_gap_count, 0);
    assert_eq!(s1.short_frame_count, 0);
    assert_eq!(s1.locked_streak, 8);
    assert_eq!(s1.max_locked_streak, 8);
    assert_eq!(s1.period_us.max, 20_040);
    assert_eq!(s1.abs_error_us.max, 40);

    // 2. Drifting window: consistent -2.0% fast clock (19_600 us -> -20_000 ppm) -> Drifting!
    for _ in 0..8 {
        let out = mon.record_period_us(19_600);
        assert!(!out.locked);
        assert_eq!(out.drift_ppm, -20_000);
        assert_eq!(out.locked_streak, 0);
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, ClockVerdict::Drifting);
    assert_eq!(s2.period_drift_ppm, -20_000);
    assert_eq!(s2.actual_fps_x10, 510); // ~51.0 FPS
    assert_eq!(s2.max_locked_streak, 8);

    // 3. Unstable window: 2 missed SOFs (40_000 us > 30_000 us) + 1 short frame (5_000 us < 10_000 us)
    // -> Unstable!
    let gap_out = mon.record_period_us(40_000);
    assert!(gap_out.gap);
    assert!(!gap_out.short_frame);
    let _ = mon.record_period_us(40_200);
    let short_out = mon.record_period_us(5_000);
    assert!(short_out.short_frame);
    assert!(!short_out.gap);
    for _ in 0..5 {
        let _ = mon.record_period_us(20_000);
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, ClockVerdict::Unstable);
    assert_eq!(s3.frame_gap_count, 2);
    assert_eq!(s3.short_frame_count, 1);
    assert_eq!(s3.period_us.lifetime_max, 40_200);
    assert_eq!(s3.abs_error_us.lifetime_max, 20_200);
    assert_eq!(s3.locked_streak, 5);

    // 4. Non-latching recovery back to Locked on a clean 50 Hz window!
    for _ in 0..8 {
        let _ = mon.record_period_us(20_010);
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.windows_completed, 4);
    assert_eq!(s4.verdict, ClockVerdict::Locked);
    assert_eq!(s4.frame_gap_count, 0);
    assert_eq!(s4.short_frame_count, 0);
    assert_eq!(s4.locked_streak, 13);
    assert_eq!(s4.max_locked_streak, 13);
    assert_eq!(s4.period_us.lifetime_max, 40_200);
    assert_eq!(s4.lifetime.frame_gap_count, 2);
    assert_eq!(s4.lifetime.short_frame_count, 1);
}

#[test]
fn sensor_clock_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = SensorClockConfig::new(20_000);
        cfg.window_samples = 4;
        let mut mon: McuSensorClockMonitor<16> = McuSensorClockMonitor::new(cfg);

        for p in [19_980u32, 20_000, 20_020, 20_000] {
            let _ = mon.record_period_us(p);
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, ClockVerdict::Locked);
        assert_eq!(snap.period_drift_ppm, 0);
        assert_eq!(snap.locked_streak, 4);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_sensor_clock_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, ClockVerdict::Locked);
        assert_eq!(cleared.lifetime.frames, 0);
        assert_eq!(cleared.locked_streak, 0);
        assert_eq!(cleared.period_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"locked\""));
    assert!(json.contains("\"target_period_us\":20000"));
    assert!(json.contains("\"target_fps_x10\":500"));
    assert!(json.contains("\"actual_fps_x10\":500"));
    assert!(json.contains("\"period_drift_ppm\":0"));
    assert!(json.contains("\"frame_gap_count\":0"));
    assert!(json.contains("\"short_frame_count\":0"));
    assert!(json.contains("\"locked_streak\":4"));
    assert!(json.contains("\"max_locked_streak\":4"));
    assert!(json.contains("\"period_us\":{\"samples\":4"));
    assert!(json.contains("\"abs_error_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
