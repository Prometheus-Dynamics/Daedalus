//! Integration tests for `#![no_std]` zero-alloc [`McuSensorModeGovernor`]: fastest-to-safest
//! profile registration & validation, budget/exposure/thermal step-down hysteresis, anti-oscillation
//! headroom upshift recovery, manual `force_mode`, `write_sensor_mode_gov_json` contract (strictly
//! zero `min` keys), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuSensorModeGovernor, ModeGovernorConfig, ModeGovernorHealth, ModeShiftReason,
    ModeWindowSample, SENSOR_MODE_TEMP_NA, SensorModeError, SensorModeProfile, permille_of_u32,
    write_sensor_mode_gov_json,
};

#[test]
fn permille_of_u32_matches_64bit_reference_exactly() {
    let vals = [0u32, 1, 999, 1_000, 16_667, 33_333, 1_000_000, 200_000_000];
    let pms = [0u16, 1, 500, 750, 800, 999, 1_000];
    for &v in &vals {
        for &p in &pms {
            let expected = ((u64::from(v) * u64::from(p)) / 1_000) as u32;
            assert_eq!(permille_of_u32(v, p), expected, "v={v} p={p}");
        }
    }
}

#[test]
fn hysteresis_downshift_anti_oscillation_and_thermal_exposure_caps() {
    let mut cfg = ModeGovernorConfig::new();
    cfg.downshift_breaches = 2;
    cfg.upshift_clean_windows = 3;
    cfg.upshift_headroom_permille = 800; // <= 80% of target budget/exposure
    cfg.thermal_stepdown_c_x10 = 750; // 75.0 C
    cfg.thermal_recover_c_x10 = 680; // 68.0 C

    let mut gov: McuSensorModeGovernor<3> = McuSensorModeGovernor::new(cfg);

    // Invalid profile rejected.
    assert_eq!(
        gov.register_mode(SensorModeProfile::new("bad", 0, 480, 8_333, 8_000, 4_000)),
        Err(SensorModeError::InvalidProfile)
    );

    // Fastest-to-safest sensor modes: 120 fps -> 60 fps -> 30 fps.
    let m0 = SensorModeProfile::new("640_120", 640, 480, 8_333, 8_000, 6_000);
    let m1 = SensorModeProfile::new("640_60", 640, 480, 16_667, 16_000, 12_000);
    let m2 = SensorModeProfile::new("320_30", 320, 240, 33_333, 32_000, 24_000);
    assert_eq!(m0.nominal_fps_x10(), 1_200);
    assert_eq!(gov.register_mode(m0), Ok(0));
    assert_eq!(gov.register_mode(m1), Ok(1));
    assert_eq!(gov.register_mode(m2), Ok(2));
    assert_eq!(gov.register_mode(m2), Err(SensorModeError::Full));

    // Clean window at mode 0 -> Optimal.
    let d0 = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 6_000,
        exposure_us: 3_000,
        temp_c_x10: 500,
    });
    assert!(!d0.changed);
    assert_eq!(d0.active_mode_idx, 0);
    assert_eq!(d0.health, ModeGovernorHealth::Optimal);

    // 1st budget breach holds (breach_streak == 1 < 2), 2nd consecutive breach steps down 0 -> 1.
    let b1 = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 8_500,
        exposure_us: 3_000,
        temp_c_x10: 520,
    });
    assert!(!b1.changed);
    assert_eq!(b1.active_mode_idx, 0);
    assert_eq!(b1.breach_streak, 1);

    let b2 = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 8_700,
        exposure_us: 3_000,
        temp_c_x10: 520,
    });
    assert!(b2.changed);
    assert_eq!(b2.active_mode_idx, 1);
    assert_eq!(b2.active_tag, *b"640_60\0\0");
    assert_eq!(b2.shift_reason, ModeShiftReason::BudgetBreach);
    assert_eq!(b2.health, ModeGovernorHealth::SteppedDown);

    // Anti-oscillation: loop_max_us = 7_000 us is clean for mode 1 (<= 16_000),
    // but exceeds 80% of mode 0's budget (6_400 us) -> MUST NOT upshift!
    for _ in 0..6 {
        let hold = gov.evaluate_window(ModeWindowSample {
            loop_max_us: 7_000,
            exposure_us: 3_000,
            temp_c_x10: 520,
        });
        assert!(!hold.changed);
        assert_eq!(hold.active_mode_idx, 1);
        assert_eq!(hold.clean_streak, 0);
    }

    // Now provide real headroom (loop_max_us = 6_000 <= 6_400, exposure = 4_000 <= 4_800):
    // 2 clean windows hold, 3rd upshifts 1 -> 0!
    for step in 1..=2 {
        let h = gov.evaluate_window(ModeWindowSample {
            loop_max_us: 6_000,
            exposure_us: 4_000,
            temp_c_x10: 520,
        });
        assert!(!h.changed);
        assert_eq!(h.clean_streak, step);
    }
    let up = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 6_000,
        exposure_us: 4_000,
        temp_c_x10: 520,
    });
    assert!(up.changed);
    assert_eq!(up.active_mode_idx, 0);
    assert_eq!(up.shift_reason, ModeShiftReason::HeadroomRecovered);
    assert_eq!(up.health, ModeGovernorHealth::Optimal);

    // Exposure cap breach on mode 0 (> 6_000 us) -> ExposureCapped step-down 0 -> 1.
    let _ = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 5_000,
        exposure_us: 7_500,
        temp_c_x10: 550,
    });
    let exp_down = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 5_000,
        exposure_us: 7_500,
        temp_c_x10: 550,
    });
    assert!(exp_down.changed);
    assert_eq!(exp_down.active_mode_idx, 1);
    assert_eq!(exp_down.shift_reason, ModeShiftReason::ExposureCap);
    assert_eq!(exp_down.health, ModeGovernorHealth::ExposureCapped);

    // Thermal breach (> 75.0 C) steps down 1 -> 2 -> ThermalCapped!
    let _ = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 5_000,
        exposure_us: 3_000,
        temp_c_x10: 780,
    });
    let therm_down = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 5_000,
        exposure_us: 3_000,
        temp_c_x10: 790,
    });
    assert!(therm_down.changed);
    assert_eq!(therm_down.active_mode_idx, 2);
    assert_eq!(therm_down.shift_reason, ModeShiftReason::ThermalCap);
    assert_eq!(therm_down.health, ModeGovernorHealth::ThermalCapped);

    // Thermal hysteresis: 70.0 C is <= 75.0 C stepdown, but > 68.0 C recover -> stays held!
    for _ in 0..4 {
        let h = gov.evaluate_window(ModeWindowSample {
            loop_max_us: 4_000,
            exposure_us: 2_000,
            temp_c_x10: 700,
        });
        assert!(!h.changed);
        assert_eq!(h.active_mode_idx, 2);
        assert_eq!(h.health, ModeGovernorHealth::ThermalCapped);
    }

    // Cooling to 67.0 C (<= 68.0 C) for 3 windows recovers 2 -> 1!
    for _ in 0..2 {
        let _ = gov.evaluate_window(ModeWindowSample {
            loop_max_us: 4_000,
            exposure_us: 2_000,
            temp_c_x10: 670,
        });
    }
    let rec = gov.evaluate_window(ModeWindowSample {
        loop_max_us: 4_000,
        exposure_us: 2_000,
        temp_c_x10: 670,
    });
    assert!(rec.changed);
    assert_eq!(rec.active_mode_idx, 1);
    assert_eq!(rec.shift_reason, ModeShiftReason::HeadroomRecovered);

    // Manual override & bounds check.
    assert_eq!(gov.force_mode(5), Err(SensorModeError::InvalidIndex));
    let forced = gov.force_mode(0).unwrap();
    assert!(forced.changed);
    assert_eq!(forced.active_mode_idx, 0);
    assert_eq!(forced.shift_reason, ModeShiftReason::Manual);
    assert_eq!(forced.health, ModeGovernorHealth::Optimal);

    let snap = gov.snapshot();
    assert_eq!(snap.downshifts, 3);
    assert_eq!(snap.upshifts, 3);
    assert_eq!(snap.mode_transitions, 6);
    assert_eq!(snap.peak_loop_max_us, 8_700);
    assert_eq!(snap.peak_temp_c_x10, 790);
}

#[test]
fn sensor_mode_gov_json_contract_and_zero_heap() {
    let mut buf = [0u8; 768];

    let (len, allocs) = counted(|| {
        let mut cfg = ModeGovernorConfig::new();
        cfg.downshift_breaches = 1;
        let mut gov: McuSensorModeGovernor = McuSensorModeGovernor::new(cfg);
        let _ = gov.register_mode(SensorModeProfile::new(
            "640_90", 640, 480, 11_111, 10_500, 8_000,
        ));
        let _ = gov.register_mode(SensorModeProfile::new(
            "320_45", 320, 240, 22_222, 21_000, 16_000,
        ));

        let _ = gov.evaluate_window(ModeWindowSample {
            loop_max_us: 12_000,
            exposure_us: 4_000,
            temp_c_x10: SENSOR_MODE_TEMP_NA,
        });
        let snap = gov.snapshot();
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_sensor_mode_gov_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = gov.write_json(&mut buf).unwrap();
        gov.reset();
        assert_eq!(gov.active_mode_idx(), 0);
        assert_eq!(gov.mode_count(), 2);
        n
    });

    assert_eq!(allocs, 0, "McuSensorModeGovernor must allocate zero heap");

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"health\":\"stepped_down\""));
    assert!(json.contains("\"active_mode_idx\":1,\"active_tag\":\"320_45\""));
    assert!(json.contains("\"mode_transitions\":1,\"downshifts\":1,\"upshifts\":0"));
    assert!(json.contains("\"last_shift_reason\":\"budget_breach\""));
    assert!(json.contains("\"last_loop_max_us\":12000"));
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}
