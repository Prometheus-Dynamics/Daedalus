//! Integration tests for `#![no_std]` zero-alloc [`McuThermalHeadroomAdvisor`]:
//! - Pure-32-bit thermal slope (`compute_rise_mc_per_s`) & time-to-throttle predictor
//!   (`compute_time_to_throttle_s`), including wrapping `now_ms` timestamps,
//! - Proactive slope-triggered `PreThrottle` + full hysteretic ladder
//!   `Nominal -> PreThrottle -> ThrottleNow -> EmergencyShutdown -> ThrottleNow -> PreThrottle -> Nominal`,
//! - Signed `i32` sliding-window monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max`
//!   (strictly zero `min`), `/v1/platform/thermal-advisor` JSON (`WebFrameError`, zero `min` keys),
//!   and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuThermalHeadroomAdvisor, TIME_TO_THROTTLE_INF_S, ThermalAdvice, ThermalHeadroomConfig,
    ThermalHeadroomSample, compute_rise_mc_per_s, compute_time_to_throttle_s,
    write_thermal_headroom_advisor_json,
};

#[test]
fn slope_predictor_proactive_prethrottle_and_hysteretic_ladder() {
    // Pure-32-bit slope & time-to-throttle checks.
    assert_eq!(compute_rise_mc_per_s(45_000, 50_000, 2_000), 2_500);
    assert_eq!(compute_rise_mc_per_s(50_000, 48_500, 3_000), -500);
    assert_eq!(compute_rise_mc_per_s(50_000, 60_000, 0), 0);
    assert_eq!(compute_rise_mc_per_s(0, 100_000_000, 30_000_000), 3_333);
    assert_eq!(compute_time_to_throttle_s(50_000, 75_000, 2_500), 10);
    assert_eq!(compute_time_to_throttle_s(75_000, 75_000, 2_500), 0);
    assert_eq!(compute_time_to_throttle_s(80_000, 75_000, -500), 0);
    assert_eq!(
        compute_time_to_throttle_s(50_000, 75_000, 0),
        TIME_TO_THROTTLE_INF_S
    );
    assert_eq!(
        compute_time_to_throttle_s(50_000, 75_000, -500),
        TIME_TO_THROTTLE_INF_S
    );

    // Default envelope: warn=65 C, throttle=75 C, crit=85 C, max_rise=1_500 mC/s, hyst=3_000 mC.
    let mut adv: McuThermalHeadroomAdvisor<4> =
        McuThermalHeadroomAdvisor::new(ThermalHeadroomConfig::new());

    // Rapid thermal ramp from 45 C to 50 C over 2_000 ms (wrapping across u32::MAX!) triggers
    // proactive PreThrottle BEFORE reaching warn_temp_mc (65 C).
    assert_eq!(adv.record(45_000, u32::MAX - 999), ThermalAdvice::Nominal);
    assert_eq!(
        adv.record_sample(ThermalHeadroomSample {
            temp_mc: 50_000,
            now_ms: 1_000, // dt = 2_000 ms -> +2_500 mC/s >= 1_500 mC/s
        }),
        ThermalAdvice::PreThrottle
    );
    let pre = adv.snapshot();
    assert_eq!(pre.advice, ThermalAdvice::PreThrottle);
    assert_eq!(pre.rise_mc_per_s, 2_500);
    assert_eq!(pre.headroom_to_throttle_mc, 25_000);
    assert_eq!(pre.time_to_throttle_s, 10);

    // Escalate to ThrottleNow (76 C >= 75 C) and EmergencyShutdown (86 C >= 85 C).
    assert_eq!(adv.record(76_000, 5_000), ThermalAdvice::ThrottleNow);
    assert_eq!(adv.snapshot().time_to_throttle_s, 0);
    assert_eq!(adv.snapshot().headroom_to_throttle_mc, -1_000);

    assert_eq!(adv.record(86_000, 8_000), ThermalAdvice::EmergencyShutdown);
    assert_eq!(adv.snapshot().temp_mc.lifetime_max_mc, 86_000);

    // Hysteresis holds EmergencyShutdown at 83 C (> 85 - 3 = 82 C).
    assert_eq!(adv.record(83_000, 12_000), ThermalAdvice::EmergencyShutdown);
    // Steps down to ThrottleNow at 82 C (<= 82 C, still > 72 C).
    assert_eq!(adv.record(82_000, 16_000), ThermalAdvice::ThrottleNow);
    // Hysteresis holds ThrottleNow at 73 C (> 75 - 3 = 72 C).
    assert_eq!(adv.record(73_000, 20_000), ThermalAdvice::ThrottleNow);
    // Steps down to PreThrottle at 72 C (<= 72 C, still > 62 C).
    assert_eq!(adv.record(72_000, 24_000), ThermalAdvice::PreThrottle);
    // Hysteresis holds PreThrottle at 63 C (> 65 - 3 = 62 C).
    assert_eq!(adv.record(63_000, 28_000), ThermalAdvice::PreThrottle);
    // Steps down cleanly to Nominal at 62 C (<= 62 C) while cooling (rise < 0).
    assert_eq!(adv.record(62_000, 32_000), ThermalAdvice::Nominal);

    let cooled = adv.snapshot();
    assert_eq!(cooled.advice, ThermalAdvice::Nominal);
    assert!(cooled.rise_mc_per_s < 0);
    assert_eq!(cooled.time_to_throttle_s, TIME_TO_THROTTLE_INF_S);
    assert_eq!(cooled.temp_mc.max_mc, 73_000);
    assert_eq!(cooled.temp_mc.lifetime_max_mc, 86_000);
    assert!(cooled.temp_mc.p50_mc <= cooled.temp_mc.p90_mc);
    assert!(cooled.temp_mc.p90_mc <= cooled.temp_mc.p99_mc);
    assert!(cooled.temp_mc.p99_mc <= cooled.temp_mc.max_mc);
    assert!(cooled.temp_mc.avg_mc <= cooled.temp_mc.max_mc);
}

#[test]
fn negative_temps_json_zero_min_keys_reset_and_counting_alloc_zero() {
    // Verify negative temperatures & signed overflow-free mean.
    let mut cold: McuThermalHeadroomAdvisor<8> =
        McuThermalHeadroomAdvisor::new(ThermalHeadroomConfig::new());
    let _ = cold.record(-20_000, 1_000);
    let _ = cold.record(-10_000, 2_000);
    let _ = cold.record(0, 3_000);
    let _ = cold.record(10_000, 4_000);
    let cs = cold.snapshot();
    assert_eq!(cs.temp_mc.avg_mc, -5_000);
    assert_eq!(cs.temp_mc.max_mc, 10_000);
    assert_eq!(cs.temp_mc.lifetime_max_mc, 10_000);
    assert!(cs.temp_mc.p50_mc <= cs.temp_mc.p90_mc);
    assert!(cs.temp_mc.p90_mc <= cs.temp_mc.p99_mc);
    assert!(cs.temp_mc.p99_mc <= cs.temp_mc.max_mc);

    // Extreme i32::MIN / i32::MAX mean without overflow.
    cold.reset();
    let _ = cold.record(i32::MIN, 0);
    let _ = cold.record(i32::MAX, 1_000);
    assert_eq!(cold.snapshot().temp_mc.avg_mc, -1);

    // JSON serialization with rising finite time_to_throttle_s and flat null time_to_throttle_s.
    let mut adv: McuThermalHeadroomAdvisor<16> =
        McuThermalHeadroomAdvisor::new(ThermalHeadroomConfig::new());
    let _ = adv.record(50_000, 1_000);
    let flat_snap = adv.snapshot();
    let mut json_buf = [0u8; 1024];
    let n_flat = write_thermal_headroom_advisor_json(&mut json_buf, &flat_snap).unwrap();
    let s_flat = core::str::from_utf8(&json_buf[..n_flat]).unwrap();
    assert!(
        s_flat.starts_with("{\"endpoint\":\"/v1/platform/thermal-advisor\",\"advice\":\"nominal\"")
    );
    assert!(s_flat.contains("\"time_to_throttle_s\":null"));

    let _ = adv.record(55_000, 3_000); // +2_500 mC/s, headroom 20_000 mC -> 8 s
    let rising_snap = adv.snapshot();
    let n = write_thermal_headroom_advisor_json(&mut json_buf, &rising_snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(
        s.starts_with("{\"endpoint\":\"/v1/platform/thermal-advisor\",\"advice\":\"pre_throttle\"")
    );
    assert!(s.ends_with('}'));
    assert!(s.contains("\"rise_mc_per_s\":2500"));
    assert!(s.contains("\"time_to_throttle_s\":8"));
    assert!(s.contains("\"headroom_to_throttle_mc\":20000"));
    assert!(s.contains("\"lifetime_max\":55000"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 40];
    assert_eq!(
        write_thermal_headroom_advisor_json(&mut tiny, &rising_snap),
        Err(WebFrameError)
    );

    // Degenerate W = 0 never panics.
    let mut zero_w: McuThermalHeadroomAdvisor<0> =
        McuThermalHeadroomAdvisor::new(ThermalHeadroomConfig::new());
    assert_eq!(zero_w.record(78_000, 1_000), ThermalAdvice::ThrottleNow);
    assert_eq!(zero_w.snapshot().window_samples, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuThermalHeadroomAdvisor<32> =
        McuThermalHeadroomAdvisor::new(ThermalHeadroomConfig::new());
    let mut out = [0u8; 1024];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(45_000 + (i as i32) * 200, i * 500);
        }
        let s = hot.snapshot();
        let len = write_thermal_headroom_advisor_json(&mut out, &s).unwrap();
        assert!(len > 150);
    });
    assert_eq!(allocs, 0);
}
