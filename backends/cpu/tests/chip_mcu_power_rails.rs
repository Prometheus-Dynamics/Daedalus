//! Integration tests for `#![no_std]` zero-alloc [`McuPowerRailMonitor`]: multi-rail INA/PMIC
//! voltage/current/power monitoring, pure-32-bit `compute_power_mw`, undervolt/brownout/overvolt/
//! overcurrent hysteresis, observed droop `lowest_mv`, PoE budget utilization permille, direct
//! feed into [`McuThermalPowerBudget`], zero-`core::fmt` JSON export (strictly omitting `min`),
//! and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuPowerRailMonitor, McuThermalPowerBudget, PowerRailConfig, PowerRailError, RailHealthState,
    ThermalPowerBudgetConfig, ThermalPowerSample, ThermalZone, compute_power_mw,
    write_power_rails_json,
};

#[test]
fn power_rails_hysteresis_brownout_budget_thermal_feed_json_and_zero_alloc() {
    // Pure-32-bit power_mw rounding & full u16::MAX range (no u32 overflow, no div64).
    assert_eq!(compute_power_mw(5_000, 600), 3_000);
    assert_eq!(compute_power_mw(3_301, 500), 1_651);
    assert_eq!(compute_power_mw(u16::MAX, u16::MAX), 4_294_836);

    let mut mon = McuPowerRailMonitor::<3, 16>::new(10_000);
    let mut therm = McuThermalPowerBudget::<8>::new(ThermalPowerBudgetConfig::new());
    let mut json_buf = [0u8; 2048];

    let (json_len, allocs) = counted(|| {
        // Validation errors.
        assert_eq!(
            mon.register_rail(PowerRailConfig::new("bad", 0, 0, 0, 0, 0, false)),
            Err(PowerRailError::InvalidThresholds)
        );
        assert_eq!(
            mon.register_rail(PowerRailConfig::new(
                "bad2", 3_300, 3_150, 3_100, 0, 0, false
            )),
            Err(PowerRailError::InvalidThresholds)
        );
        assert_eq!(
            mon.record_reading(0, 3_300, 100),
            Err(PowerRailError::UnknownRail)
        );

        // Register 3 board rails.
        let r_5v = mon
            .register_rail(
                PowerRailConfig::new("5V_IN", 5_000, 4_650, 4_750, 5_450, 2_500, true)
                    .with_brownout_mv(4_400),
            )
            .unwrap();
        let r_3v3 = mon
            .register_rail(
                PowerRailConfig::new("3V3_SOC", 3_300, 3_100, 3_160, 3_550, 1_200, true)
                    .with_brownout_mv(2_950),
            )
            .unwrap();
        let r_cam = mon
            .register_rail(PowerRailConfig::new(
                "2V8\"CAM", 2_800, 2_650, 2_720, 3_050, 500, false,
            ))
            .unwrap();
        assert_eq!(
            mon.register_rail(PowerRailConfig::new(
                "extra", 1_800, 1_700, 1_750, 0, 0, false
            )),
            Err(PowerRailError::RegistryFull)
        );

        // Nominal readings: 5V*600mA=3000mW + 3.3V*400mA=1320mW + 2.8V*100mA=280mW = 4600mW.
        let o0 = mon.record_reading(r_5v, 5_000, 600).unwrap();
        assert_eq!(o0.power_mw, 3_000);
        assert_eq!(o0.health, RailHealthState::Nominal);
        let o1 = mon.record_reading(r_3v3, 3_300, 400).unwrap();
        assert_eq!(o1.power_mw, 1_320);
        let o2 = mon.record_reading(r_cam, 2_800, 100).unwrap();
        assert_eq!(o2.power_mw, 280);
        assert_eq!(o2.total_power_mw, 4_600);
        assert!(!o2.brownout_imminent);

        // Direct integration into McuThermalPowerBudget: 4600 mW (> 4500 mW) escalates to Hot!
        let tp = therm.record_sample(ThermalPowerSample::new(
            420,
            Some(mon.total_power_mw()),
            Some(240),
            100,
        ));
        assert_eq!(tp.zone, ThermalZone::Hot);

        let snap_nom = mon.snapshot();
        assert_eq!(snap_nom.total_power_mw, 4_600);
        assert_eq!(snap_nom.budget_utilization_permille, 460);
        assert_eq!(snap_nom.faulted_rail_mask, 0);

        // Hysteresis on 3V3_SOC: UndervoltWarn (3080) -> holds in deadband (3120) -> clears (3160).
        assert_eq!(
            mon.record_reading(r_3v3, 3_080, 400).unwrap().health,
            RailHealthState::UndervoltWarn
        );
        assert_eq!(
            mon.record_reading(r_3v3, 3_120, 400).unwrap().health,
            RailHealthState::UndervoltWarn
        );
        assert_eq!(
            mon.record_reading(r_3v3, 3_160, 400).unwrap().health,
            RailHealthState::Nominal
        );

        // Severe droop into Brownout (2940 <= 2950) -> brownout_imminent == true!
        let bo = mon.record_reading(r_3v3, 2_940, 450).unwrap();
        assert_eq!(bo.health, RailHealthState::Brownout);
        assert!(bo.brownout_imminent);
        assert_eq!(mon.snapshot().brownout_events, 1);

        // Deadband holds Brownout (2980 < 3025), then 3050 steps up to UndervoltWarn, 3170 -> Nominal.
        assert_eq!(
            mon.record_reading(r_3v3, 2_980, 450).unwrap().health,
            RailHealthState::Brownout
        );
        let step_up = mon.record_reading(r_3v3, 3_050, 420).unwrap();
        assert_eq!(step_up.health, RailHealthState::UndervoltWarn);
        assert!(!step_up.brownout_imminent);
        assert_eq!(
            mon.record_reading(r_3v3, 3_170, 400).unwrap().health,
            RailHealthState::Nominal
        );

        // Overvolt on 5V_IN and Overcurrent on 2V8_CAM -> faulted_rail_mask sets slots 0 & 2.
        assert_eq!(
            mon.record_reading(r_5v, 5_500, 600).unwrap().health,
            RailHealthState::Overvolt
        );
        assert_eq!(
            mon.record_reading(r_cam, 2_800, 520).unwrap().health,
            RailHealthState::Overcurrent
        );
        assert_eq!(mon.faulted_rail_mask(), (1u32 << r_5v) | (1u32 << r_cam));

        // Verify lowest_mv droop nadir on 3V3_SOC persisted cleanly.
        let r3_snap = mon.rail_snapshot(r_3v3).unwrap();
        assert_eq!(r3_snap.lowest_mv, 2_940);
        assert_eq!(r3_snap.peak_mv, 3_300);
        assert!(r3_snap.power_mw.max_us >= r3_snap.power_mw.avg_us);

        // JSON serialization + undersized buffer check.
        let mut tiny = [0u8; 32];
        assert_eq!(write_power_rails_json(&mon, &mut tiny), Err(WebFrameError));
        let n = write_power_rails_json(&mon, &mut json_buf).unwrap();

        mon.reset();
        assert_eq!(mon.registered_rails(), 3);
        assert_eq!(mon.total_power_mw(), 0);
        assert_eq!(mon.rail_snapshot(r_3v3).unwrap().lowest_mv, 0);

        mon.clear_all();
        assert_eq!(mon.registered_rails(), 0);
        n
    });

    assert_eq!(allocs, 0, "McuPowerRailMonitor must allocate zero heap");

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"registered_rails\":3"));
    assert!(json.contains("\"poe_class_budget_mw\":10000"));
    assert!(json.contains("\"name\":\"5V_IN\""));
    assert!(json.contains("\"name\":\"2V8_CAM\""));
    assert!(json.contains("\"health\":\"overvolt\""));
    assert!(json.contains("\"health\":\"overcurrent\""));
    assert!(json.contains("\"lowest_mv\":2940"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_"),
        "JSON must strictly omit any min keys: {json}"
    );
}
