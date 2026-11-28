//! Integration tests for `#![no_std]` zero-alloc [`McuExposureTelemetryMonitor`]: all 5
//! non-latching [`ExposureHealth`] states (`Nominal | DimHighGain | Clipped | BudgetLimited |
//! Faulted`), budget-limiting / highlight-clipping / high-gain / underexposure detection,
//! rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for
//! `exposure_us` / `gain_q8` / `mean_luma`, `write_exposure_telemetry_json`, and `CountingAlloc`
//! zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ExposureHealth, ExposureTelemetryConfig, ExposureTelemetrySample, McuExposureTelemetryMonitor,
    write_exposure_telemetry_json,
};

#[test]
fn health_states_precedence_and_non_latching_recovery() {
    let mut cfg = ExposureTelemetryConfig::new();
    cfg.window_samples = 4;
    let mut mon: McuExposureTelemetryMonitor = McuExposureTelemetryMonitor::new(cfg);
    assert_eq!(mon.health(), ExposureHealth::Nominal);

    // Window 1: Nominal (8 ms shutter < 33.3 ms budget, 2.0x gain, luma 120, low dark/bright).
    for i in 0..4u32 {
        let out = mon.record_frame(8_000 + i * 500, 512, 120, 50, 20, 33_333);
        assert!(!out.budget_exceeded);
        assert!(!out.clipped);
        assert!(!out.saturated_gain);
        assert!(!out.underexposed);
        assert!(!out.invalid_telemetry);
        assert_eq!(out.health, ExposureHealth::Nominal);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), ExposureHealth::Nominal);

    // Window 2: DimHighGain (gain 10x = 2560 >= 2048 and mean_luma = 20 <= 32).
    for _ in 0..4 {
        let out = mon.record_frame(20_000, 2_560, 20, 850, 0, 33_333);
        assert!(out.saturated_gain);
        assert!(out.underexposed);
        assert!(!out.budget_exceeded);
    }
    assert_eq!(mon.health(), ExposureHealth::DimHighGain);
    assert_eq!(mon.window_counts().saturated_gain_frames, 4);
    assert_eq!(mon.window_counts().underexposed_frames, 4);

    // Window 3: Clipped (bright_permille = 220 >= 150) takes priority over DimHighGain.
    for _ in 0..4 {
        let out = mon.record_frame(4_000, 2_560, 210, 0, 220, 33_333);
        assert!(out.clipped);
        assert!(out.saturated_gain);
    }
    assert_eq!(mon.health(), ExposureHealth::Clipped);
    assert_eq!(mon.window_counts().clipped_frames, 4);

    // Window 4: BudgetLimited (exposure 40 ms >= 33.3 ms budget) outranks Clipped & DimHighGain.
    for _ in 0..4 {
        let out = mon.record_frame(40_000, 3_072, 240, 0, 300, 33_333);
        assert!(out.budget_exceeded);
        assert!(out.clipped);
    }
    assert_eq!(mon.health(), ExposureHealth::BudgetLimited);
    assert_eq!(mon.window_counts().budget_exceeded_frames, 4);

    // Window 5: Invalid zero exposure -> Faulted.
    for i in 0..4u32 {
        let exp = if i == 1 { 0 } else { 8_000 };
        let out = mon.record_frame(exp, 512, 110, 40, 10, 33_333);
        assert_eq!(out.invalid_telemetry, i == 1);
    }
    assert_eq!(mon.health(), ExposureHealth::Faulted);
    assert_eq!(mon.window_counts().fault_frames, 1);

    // Window 6: Clean Nominal window recovers automatically while lifetime counters preserve history.
    for _ in 0..4 {
        let _ = mon.record_sample(ExposureTelemetrySample {
            exposure_us: 6_000,
            gain_q8: 384,
            mean_luma: 128,
            dark_permille: 30,
            bright_permille: 15,
            frame_budget_us: 33_333,
        });
    }
    assert_eq!(mon.health(), ExposureHealth::Nominal);
    assert_eq!(mon.window_counts().fault_frames, 0);
    assert_eq!(mon.lifetime_counts().fault_frames, 1);
    assert_eq!(mon.lifetime_counts().budget_exceeded_frames, 4);
    assert_eq!(mon.exposure_stats().max, 6_000);
    assert_eq!(mon.exposure_stats().lifetime_max, 40_000);

    // Driver fault overrides and clears cleanly without latching.
    mon.set_driver_fault(true);
    assert_eq!(mon.health(), ExposureHealth::Faulted);
    mon.set_driver_fault(false);
    assert_eq!(mon.health(), ExposureHealth::Nominal);

    // Early flush_window promotes active window cleanly.
    let _ = mon.record_frame(35_000, 512, 120, 20, 10, 33_333);
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert_eq!(mon.health(), ExposureHealth::BudgetLimited);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = ExposureTelemetryConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuExposureTelemetryMonitor = McuExposureTelemetryMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        let _ = mon.record_frame(8_000, 256, 110, 40, 10, 16_667);
        let _ = mon.record_frame(12_000, 512, 125, 30, 20, 16_667);
        let _ = mon.record_frame(16_667, 2_048, 130, 20, 160, 16_667); // budget + gain + clip
        let _ = mon.record_frame(20_000, 2_560, 140, 10, 200, 16_667); // budget + gain + clip

        let exp = mon.exposure_stats();
        assert_eq!(exp.samples, 4);
        assert_eq!(exp.max, 20_000);
        assert!(exp.p50 <= exp.p90 && exp.p90 <= exp.p99 && exp.p99 <= exp.max);

        let gain = mon.gain_stats();
        assert_eq!(gain.max, 2_560);
        assert!(gain.p50 <= gain.p90 && gain.p90 <= gain.p99 && gain.p99 <= gain.max);

        let luma = mon.luma_stats();
        assert_eq!(luma.max, 140);
        assert!(luma.p50 <= luma.p90 && luma.p90 <= luma.p99 && luma.p99 <= luma.max);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_exposure_telemetry_json(&mon, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_exposure_telemetry_json(&mon, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.health(), ExposureHealth::Nominal);
        assert_eq!(mon.lifetime_counts().frames, 0);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuExposureTelemetryMonitor must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"nominal\",\"driver_fault\":false"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"health\":\"budget_limited\",\"driver_fault\":false"));
    assert!(
        full_json.contains(
            "\"budget_exceeded_frames\":2,\"clipped_frames\":2,\"saturated_gain_frames\":2"
        )
    );
    assert!(full_json.contains("\"exposure_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"gain_q8\":{\"samples\":4,"));
    assert!(full_json.contains("\"mean_luma\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":20000,\"lifetime_max\":20000"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
