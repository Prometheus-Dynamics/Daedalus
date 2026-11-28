//! Integration tests for `#![no_std]` zero-alloc [`McuPowerThermalGovernor`]:
//! - Deterministic hysteresis throttling (`0=None -> 1=Mild -> 2=Heavy -> 3=Emergency -> 0=None`)
//!   across signed die temperature (`die_temp_c_x10` & `thermal_headroom_c_x10`), power draw
//!   (`power_mw`), and supply-rail brownout (`rail_mv`),
//! - Chatter-free hold inside hysteresis bands, non-latching `Nominal -> Throttled -> Critical ->
//!   Nominal` recovery on window rollover, `brownout_count`, `throttle_transitions`, `reset()`,
//! - Zero-`core::fmt` `/v1/power/thermal` JSON contract (`write_power_thermal_governor_json`,
//!   signed negative headroom formatting, `WebFrameError` on small buffer, strictly zero `min` keys),
//!   and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuPowerThermalGovernor, PowerThermalConfig, PowerThermalSample, PowerThermalVerdict,
    THROTTLE_EMERGENCY, THROTTLE_HEAVY, THROTTLE_MILD, THROTTLE_NONE,
    write_power_thermal_governor_json,
};

#[test]
fn power_thermal_hysteresis_throttling_brownout_and_non_latching_recovery() {
    let mut cfg = PowerThermalConfig::new();
    cfg.window_samples = 4;
    cfg.thermal_limit_c_x10 = 850;
    cfg.mild_temp_c_x10 = 650;
    cfg.heavy_temp_c_x10 = 750;
    cfg.emergency_temp_c_x10 = 850;
    cfg.temp_hysteresis_c_x10 = 30;
    cfg.mild_power_mw = 3_000;
    cfg.heavy_power_mw = 4_500;
    cfg.emergency_power_mw = 6_000;
    cfg.power_hysteresis_mw = 250;
    cfg.rail_warn_mv = 3_100;
    cfg.rail_brownout_mv = 2_950;
    cfg.rail_hysteresis_mv = 50;

    let mut gov: McuPowerThermalGovernor = McuPowerThermalGovernor::new(cfg);
    assert_eq!(gov.verdict(), PowerThermalVerdict::Nominal);
    assert_eq!(gov.throttle_level(), THROTTLE_NONE);

    // 1. Nominal window (45.0 C, 3.30 V, 1800 mW) -> Nominal, headroom = +40.0 C (400).
    for _ in 0..4 {
        assert_eq!(
            gov.record_sample(PowerThermalSample {
                die_temp_c_x10: 450,
                rail_mv: 3_300,
                power_mw: 1_800,
            }),
            PowerThermalVerdict::Nominal
        );
    }
    let s1 = gov.snapshot();
    assert_eq!(s1.verdict, PowerThermalVerdict::Nominal);
    assert_eq!(s1.thermal_headroom_c_x10, 400);
    assert_eq!(s1.throttle_level, THROTTLE_NONE);
    assert_eq!(s1.throttle_transitions, 0);

    // 2. Mild thermal excursion (66.0 C >= 65.0 C) -> Throttled (level 1, transitions = 1).
    assert_eq!(
        gov.record_sample(PowerThermalSample {
            die_temp_c_x10: 660,
            rail_mv: 3_280,
            power_mw: 2_200,
        }),
        PowerThermalVerdict::Throttled
    );
    assert_eq!(gov.throttle_level(), THROTTLE_MILD);

    // Inside hysteresis band (64.0 C > 65.0 - 3.0 = 62.0 C) -> holds Mild with NO chatter!
    assert_eq!(
        gov.record_sample(PowerThermalSample {
            die_temp_c_x10: 640,
            rail_mv: 3_280,
            power_mw: 2_200,
        }),
        PowerThermalVerdict::Throttled
    );
    assert_eq!(gov.throttle_level(), THROTTLE_MILD);
    assert_eq!(gov.snapshot().throttle_transitions, 1);

    // 3. Heavy power spike (4800 mW >= 4500 mW) -> Heavy (level 2, transitions = 2).
    assert_eq!(
        gov.record_sample(PowerThermalSample {
            die_temp_c_x10: 640,
            rail_mv: 3_250,
            power_mw: 4_800,
        }),
        PowerThermalVerdict::Throttled
    );
    assert_eq!(gov.throttle_level(), THROTTLE_HEAVY);

    // 4. Thermal overshoot + rail brownout (87.5 C, 2900 mV) -> Emergency + Critical + brownout!
    assert_eq!(
        gov.record_sample(PowerThermalSample {
            die_temp_c_x10: 875,
            rail_mv: 2_900,
            power_mw: 5_200,
        }),
        PowerThermalVerdict::Critical
    );
    let s2 = gov.snapshot();
    assert_eq!(s2.verdict, PowerThermalVerdict::Critical);
    assert_eq!(s2.throttle_level, THROTTLE_EMERGENCY);
    assert_eq!(s2.thermal_headroom_c_x10, -25);
    assert_eq!(s2.max_die_temp_c_x10, 875);
    assert_eq!(s2.brownout_count, 1);
    assert_eq!(s2.lifetime_brownout_count, 1);
    assert_eq!(s2.throttle_transitions, 3);
    assert_eq!(s2.power_mw_stats.lifetime_max, 5_200);

    // 5. Cool down + rail restored + clean window rolls over -> non-latching recovery to Nominal!
    for _ in 0..4 {
        let _ = gov.record_sample(PowerThermalSample {
            die_temp_c_x10: 500,
            rail_mv: 3_300,
            power_mw: 1_900,
        });
    }
    let s3 = gov.snapshot();
    assert_eq!(s3.verdict, PowerThermalVerdict::Nominal);
    assert_eq!(s3.throttle_level, THROTTLE_NONE);
    assert_eq!(s3.thermal_headroom_c_x10, 350);
    assert_eq!(s3.brownout_count, 0);
    assert_eq!(s3.lifetime_brownout_count, 1);
    assert_eq!(s3.throttle_transitions, 4);
}

#[test]
fn power_thermal_json_contract_signed_headroom_zero_min_and_zero_heap() {
    let mut cfg = PowerThermalConfig::new();
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut gov: McuPowerThermalGovernor = McuPowerThermalGovernor::new(cfg);
        for i in 0..4u32 {
            let _ = gov.record_sample(PowerThermalSample {
                die_temp_c_x10: 870,
                rail_mv: 3_250,
                power_mw: 2_000 + i * 100,
            });
        }
        let snap = gov.snapshot();
        assert_eq!(snap.verdict, PowerThermalVerdict::Critical);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_power_thermal_governor_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = gov.write_json(&mut buf).unwrap();
        gov.reset();
        assert_eq!(gov.verdict(), PowerThermalVerdict::Nominal);
        assert_eq!(gov.snapshot().windows_completed, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"critical\""));
    assert!(json.contains("\"throttle_label\":\"emergency\""));
    assert!(json.contains("\"die_temp_c_x10\":870"));
    assert!(json.contains("\"thermal_headroom_c_x10\":-20"));
    assert!(json.contains("\"rail_mv\":3250"));
    assert!(json.contains("\"power_mw\":2300"));
    assert!(json.contains("\"throttle_level\":3"));
    assert!(json.contains("\"throttle_transitions\":1"));
    assert!(json.contains("\"brownout_count\":0"));
    assert!(json.contains("\"power_mw_stats\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":2300"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
