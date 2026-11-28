//! Integration tests for `#![no_std]` zero-alloc [`McuThermalPowerBudget`]: multi-zone
//! `Nominal | Warm | Hot | Critical` hysteresis without setpoint chatter, temperature & rail-power
//! escalation, rolling `AVG / P50 / P90 / P99 / MAX` stats (strictly omitting `min`), signed
//! sub-zero temperatures, time-in-throttle counters, zero-`core::fmt` JSON export, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuThermalPowerBudget, ThermalBudgetPlan, ThermalPowerBudgetConfig, ThermalPowerSample,
    ThermalZone, write_thermal_budget_json,
};

#[test]
fn thermal_power_hysteresis_ladder_stats_json_and_zero_alloc() {
    let mut gov = McuThermalPowerBudget::<16>::new(ThermalPowerBudgetConfig::new());
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        // Initial nominal plan.
        assert_eq!(
            gov.current_plan(),
            ThermalBudgetPlan {
                zone: ThermalZone::Nominal,
                target_fps_cap_x10: 300,
                discovery_stride: 1,
                allow_preview_encode: true,
                led_duty_permille: 1_000,
                fan_duty_permille: 250,
                thermal_throttled: false,
            }
        );

        // Nominal operation below 60.0 C.
        let p = gov.record_sample(ThermalPowerSample::new(450, Some(2_400), Some(250), 100));
        assert_eq!(p.zone, ThermalZone::Nominal);
        assert!(!p.thermal_throttled);

        // Cross into Warm at 60.0 C, then oscillate inside hysteresis deadband (55.1..59.9 C) -> NO chatter!
        let p = gov.record_sample(ThermalPowerSample::new(600, Some(2_800), Some(250), 100));
        assert_eq!(
            p,
            ThermalBudgetPlan {
                zone: ThermalZone::Warm,
                target_fps_cap_x10: 200,
                discovery_stride: 2,
                allow_preview_encode: true,
                led_duty_permille: 700,
                fan_duty_permille: 550,
                thermal_throttled: true,
            }
        );
        for &deadband_t in &[590i16, 560, 551, 595] {
            let hold = gov.record_sample(ThermalPowerSample::new(
                deadband_t,
                Some(2_800),
                Some(250),
                100,
            ));
            assert_eq!(hold.zone, ThermalZone::Warm);
        }

        // Cross into Hot at 72.0 C, hold inside deadband (67.1..71.9 C).
        let p = gov.record_sample(ThermalPowerSample::new(720, Some(3_000), Some(260), 100));
        assert_eq!(
            p,
            ThermalBudgetPlan {
                zone: ThermalZone::Hot,
                target_fps_cap_x10: 120,
                discovery_stride: 4,
                allow_preview_encode: false,
                led_duty_permille: 350,
                fan_duty_permille: 850,
                thermal_throttled: true,
            }
        );
        assert_eq!(
            gov.record_sample(ThermalPowerSample::new(680, None, None, 100))
                .zone,
            ThermalZone::Hot
        );

        // Cross into Critical at 82.0 C, hold inside deadband (76.1..81.9 C).
        let p = gov.record_sample(ThermalPowerSample::new(820, Some(3_100), Some(270), 100));
        assert_eq!(
            p,
            ThermalBudgetPlan {
                zone: ThermalZone::Critical,
                target_fps_cap_x10: 50,
                discovery_stride: 8,
                allow_preview_encode: false,
                led_duty_permille: 0,
                fan_duty_permille: 1_000,
                thermal_throttled: true,
            }
        );
        assert_eq!(
            gov.record_sample(ThermalPowerSample::new(780, None, None, 100))
                .zone,
            ThermalZone::Critical
        );

        // Capture JSON at Critical (verify undersized buffer error too).
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_thermal_budget_json(&gov, &mut tiny),
            Err(WebFrameError)
        );
        let n = write_thermal_budget_json(&gov, &mut json_buf).unwrap();

        // Step down cleanly across exit thresholds: 760 -> Hot, 670 -> Warm, 550 -> Nominal.
        assert_eq!(
            gov.record_sample(ThermalPowerSample::temp_only(760, 100))
                .zone,
            ThermalZone::Hot
        );
        assert_eq!(
            gov.record_sample(ThermalPowerSample::temp_only(670, 100))
                .zone,
            ThermalZone::Warm
        );
        let recovered = gov.record_sample(ThermalPowerSample::temp_only(550, 100));
        assert_eq!(recovered.zone, ThermalZone::Nominal);
        assert!(!recovered.thermal_throttled);

        // Power-driven escalation while SoC temperature is cool (40.0 C, rail power 4600 mW -> Hot).
        let p_pwr = gov.record_sample(ThermalPowerSample::new(400, Some(4_600), Some(240), 100));
        assert_eq!(p_pwr.zone, ThermalZone::Hot);
        assert!(p_pwr.thermal_throttled);
        // None power sample holds power_zone cleanly without bouncing to Nominal.
        assert_eq!(
            gov.record_sample(ThermalPowerSample::new(400, None, None, 100))
                .zone,
            ThermalZone::Hot
        );
        // Power in deadband (4200 mW > 4000 mW) stays Hot; drops to Nominal at 3000 mW.
        assert_eq!(
            gov.record_sample(ThermalPowerSample::new(400, Some(4_200), None, 100))
                .zone,
            ThermalZone::Hot
        );
        assert_eq!(
            gov.record_sample(ThermalPowerSample::new(400, Some(3_000), None, 100))
                .zone,
            ThermalZone::Nominal
        );

        let snap = gov.snapshot();
        assert_eq!(snap.throttle_entries, 2);
        // Transitions: N->W, W->H, H->C, C->H, H->W, W->N, N->H, H->N = 8.
        assert_eq!(snap.zone_transitions, 8);
        // Total samples: 17 * 100 ms = 1700 ms; Nominal had 3 samples (300 ms) -> throttled = 1400 ms.
        assert_eq!(snap.time_in_zone_ms[ThermalZone::Nominal.index()], 300);
        assert_eq!(snap.time_in_throttle_ms, 1_400);
        assert_eq!(snap.thermal_headroom_c_x10, 420); // 820 - 400
        assert_eq!(snap.power_headroom_mw, 2_500); // 5500 - 3000
        assert_eq!(snap.thermal_rise_c_x10, 160); // 400 - 240
        assert_eq!(snap.temp_stats.lifetime_max_c_x10, 820);
        assert_eq!(snap.power_stats.lifetime_max_mw, 4_600);

        n
    });

    assert_eq!(allocs, 0, "McuThermalPowerBudget must allocate zero heap");

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"zone\":\"critical\""));
    assert!(json.contains("\"thermal_throttled\":true"));
    assert!(json.contains("\"target_fps_cap_x10\":50"));
    assert!(json.contains("\"discovery_stride\":8"));
    assert!(json.contains("\"allow_preview_encode\":false"));
    assert!(json.contains("\"led_duty_permille\":0"));
    assert!(json.contains("\"fan_duty_permille\":1000"));
    assert!(json.contains("\"lifetime_max\":820"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_"),
        "JSON must strictly omit any min keys: {json}"
    );
}

#[test]
fn thermal_power_signed_subzero_stats_spike_jump_and_reset() {
    let mut gov = McuThermalPowerBudget::<8>::default();

    // Empty snapshot returns zeros (not biased -32768).
    let empty = gov.snapshot();
    assert_eq!(empty.temp_stats.samples, 0);
    assert_eq!(empty.temp_stats.avg_c_x10, 0);
    assert_eq!(empty.power_stats.samples, 0);

    // Sub-zero outdoor enclosure temperatures (-15.0 C to +5.0 C).
    for &t in &[-150i16, -100, -50, 0, 50] {
        let p = gov.record_sample(ThermalPowerSample::new(t, None, Some(-200), 250));
        assert_eq!(p.zone, ThermalZone::Nominal);
    }
    let ts = gov.temp_stats();
    assert_eq!(ts.samples, 5);
    assert_eq!(ts.last_c_x10, 50);
    assert_eq!(ts.avg_c_x10, -50);
    assert_eq!(ts.p50_c_x10, -50);
    assert_eq!(ts.p90_c_x10, 50);
    assert_eq!(ts.p99_c_x10, 50);
    assert_eq!(ts.max_c_x10, 50);
    assert_eq!(ts.lifetime_max_c_x10, 50);

    // Verify signed negative integers serialize cleanly without core::fmt.
    let mut buf = [0u8; 768];
    let n = write_thermal_budget_json(&gov, &mut buf).unwrap();
    let json = core::str::from_utf8(&buf[..n]).unwrap();
    assert!(json.contains("\"avg\":-50,\"p50\":-50"));

    // Sudden thermal spike jumps directly Nominal -> Critical (no multi-tick lag).
    let spike = gov.record_sample(ThermalPowerSample::temp_only(900, 100));
    assert_eq!(spike.zone, ThermalZone::Critical);
    assert_eq!(gov.snapshot().thermal_headroom_c_x10, -80); // 820 - 900

    // Reset clears everything while preserving config.
    gov.reset();
    assert_eq!(gov.zone(), ThermalZone::Nominal);
    assert_eq!(gov.snapshot().temp_stats.samples, 0);
    assert_eq!(gov.snapshot().time_in_throttle_ms, 0);
}
