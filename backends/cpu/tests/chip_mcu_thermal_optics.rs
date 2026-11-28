//! Integration tests for `#![no_std]` zero-alloc [`McuThermalOpticsCompensator`]: exact pure-32-bit
//! `mul_ppm_round_u32` equivalence, realistic `25.0 C -> 75.0 C` focal-length & principal-point
//! thermal drift compensation, cold/hot signed transitions, `max_delta_permille` safety clamping,
//! `OutOfRange` / `THERMAL_OPTICS_TEMP_NA` handling, rolling `RollingLogLinearHist` stats
//! (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, zero `min`), `write_thermal_optics_json`
//! contract, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuThermalOpticsCompensator, THERMAL_OPTICS_TEMP_NA, ThermalOpticsConfig, ThermalOpticsHealth,
    mul_ppm_round_u32, write_thermal_optics_json,
};

#[test]
fn mul_ppm_round_u32_matches_64bit_reference_exactly() {
    let bases = [
        0u32, 1, 999, 1_000, 6_000, 6_123, 12_345, 999_999, 1_000_000, 2_345_678, 50_000_000,
    ];
    let ppms = [
        0u32, 1, 499, 500, 999, 1_000, 10_000, 12_345, 50_000, 499_999, 500_000, 999_999, 1_000_000,
    ];
    for &b in &bases {
        for &p in &ppms {
            let expected = ((u64::from(b) * u64::from(p) + 500_000) / 1_000_000) as u32;
            assert_eq!(
                mul_ppm_round_u32(b, p),
                expected,
                "mismatch for base={b}, ppm={p}"
            );
        }
    }
}

#[test]
fn thermal_focal_and_principal_point_compensation_clamping_and_out_of_range() {
    let mut cfg = ThermalOpticsConfig::new(250, 6_000, 6_100, 3_200, 2_400);
    // -200 ppm/C -> -20 ppm per 0.1 C; +100 mpx/C -> +10 mpx per 0.1 C; -60 mpx/C -> -6 mpx/0.1C.
    cfg.df_ppm_per_c_x10 = -20;
    cfg.dcx_mpx_per_c_x10 = 10;
    cfg.dcy_mpx_per_c_x10 = -6;
    cfg.max_delta_permille = 20; // 2.0% safety clamp
    cfg.low_temp_c_x10 = -200; // -20.0 C
    cfg.high_temp_c_x10 = 950; // +95.0 C
    cfg.window_samples = 4;

    let mut comp: McuThermalOpticsCompensator = McuThermalOpticsCompensator::new(cfg);

    // 1. At reference 25.0 C -> Nominal, exact factory intrinsics.
    let c0 = comp.compensate(250);
    assert_eq!(c0.health, ThermalOpticsHealth::Nominal);
    assert_eq!(c0.delta_c_x10, 0);
    assert_eq!(c0.focal_shift_permille, 0);
    assert_eq!(c0.focal_shift_ppm, 0);
    assert!(!c0.clamped);
    assert_eq!(
        (c0.fx_x10, c0.fy_x10, c0.cx_x10, c0.cy_x10),
        (6_000, 6_100, 3_200, 2_400)
    );

    // 2. Hot camera at 75.0 C (+50.0 C -> delta_c_x10 = +500):
    // focal_shift_ppm = -20 * 500 = -10_000 ppm (-10 permille = -1.0%)
    // fx = 6000 - 60 = 5940, fy = 6100 - 61 = 6039
    // dcx = +10 * 500 / 100 = +50 -> cx = 3250; dcy = -6 * 500 / 100 = -30 -> cy = 2370.
    let c1 = comp.compensate(750);
    assert_eq!(c1.health, ThermalOpticsHealth::Compensating);
    assert_eq!(c1.delta_c_x10, 500);
    assert_eq!(c1.focal_shift_ppm, -10_000);
    assert_eq!(c1.focal_shift_permille, -10);
    assert!(!c1.clamped);
    assert_eq!(
        (c1.fx_x10, c1.fy_x10, c1.cx_x10, c1.cy_x10),
        (5_940, 6_039, 3_250, 2_370)
    );

    // 3. Cold camera at 0.0 C (-25.0 C -> delta_c_x10 = -250):
    // focal_shift_ppm = +5_000 ppm (+5 permille = +0.5%)
    // fx = 6000 + 30 = 6030, fy = 6100 + 31 = 6131 (6100 * 5000 / 1e6 = 30.5 -> rounds to 31)
    // dcx = -25 -> cx = 3175, dcy = +15 -> cy = 2415.
    let c2 = comp.compensate(0);
    assert_eq!(c2.health, ThermalOpticsHealth::Compensating);
    assert_eq!(c2.delta_c_x10, -250);
    assert_eq!(c2.focal_shift_ppm, 5_000);
    assert_eq!(c2.focal_shift_permille, 5);
    assert!(!c2.clamped);
    assert_eq!(
        (c2.fx_x10, c2.fy_x10, c2.cx_x10, c2.cy_x10),
        (6_030, 6_131, 3_175, 2_415)
    );

    // 4. Strong coefficient exceeding max_delta_permille (20 permille) -> Clamped!
    cfg.df_ppm_per_c_x10 = -60; // -600 ppm/C -> at 75.0 C raw = -30_000 ppm -> clamped to -20_000.
    comp.set_config(cfg);
    let c3 = comp.compensate(750);
    assert_eq!(c3.health, ThermalOpticsHealth::Clamped);
    assert!(c3.clamped);
    assert_eq!(c3.focal_shift_ppm, -20_000);
    assert_eq!(c3.focal_shift_permille, -20);
    assert_eq!(c3.fx_x10, 5_880); // 6000 * (1 - 0.02)
    assert_eq!(c3.fy_x10, 5_978); // 6100 * (1 - 0.02)

    // Window rolled after 4 samples!
    let snap = comp.snapshot();
    assert_eq!(snap.windows_completed, 1);
    assert_eq!(snap.window.samples, 4);
    assert_eq!(snap.window.nominal, 1);
    assert_eq!(snap.window.compensating, 2);
    assert_eq!(snap.window.clamped, 1);
    assert_eq!(snap.abs_delta_c_x10.samples, 4);
    assert_eq!(snap.abs_delta_c_x10.max, 500);
    assert_eq!(snap.abs_delta_c_x10.lifetime_max, 500);
    assert_eq!(snap.focal_shift_permille.max, 20);
    assert_eq!(snap.focal_shift_permille.lifetime_max, 20);
    assert!(snap.focal_shift_permille.p99 >= snap.focal_shift_permille.p50);

    // 5. Out-of-range temperature (+110.0 C > high_temp_c_x10 = +95.0 C) -> OutOfRange, bounded.
    let c4 = comp.compensate(1_100);
    assert_eq!(c4.health, ThermalOpticsHealth::OutOfRange);
    assert_eq!(c4.delta_c_x10, 850);
    assert_eq!(c4.focal_shift_permille, -20);

    // 6. Unavailable sensor sentinel -> OutOfRange, falls back to exact reference intrinsics.
    let c5 = comp.compensate(THERMAL_OPTICS_TEMP_NA);
    assert_eq!(c5.health, ThermalOpticsHealth::OutOfRange);
    assert_eq!(c5.delta_c_x10, 0);
    assert_eq!(c5.focal_shift_permille, 0);
    assert_eq!(
        (c5.fx_x10, c5.fy_x10, c5.cx_x10, c5.cy_x10),
        (6_000, 6_100, 3_200, 2_400)
    );

    // 7. Non-latching recovery back to Nominal at 26.0 C.
    let c6 = comp.compensate(260);
    assert_eq!(c6.health, ThermalOpticsHealth::Nominal);
    assert_eq!(comp.health(), ThermalOpticsHealth::Nominal);
}

#[test]
fn thermal_optics_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut cfg = ThermalOpticsConfig::new(250, 6_000, 6_000, 3_200, 2_400);
        cfg.df_ppm_per_c_x10 = -20;
        cfg.dcx_mpx_per_c_x10 = 10;
        cfg.dcy_mpx_per_c_x10 = -4;
        cfg.window_samples = 8;

        let mut comp: McuThermalOpticsCompensator = McuThermalOpticsCompensator::new(cfg);
        for temp in [250i16, 400, 550, 750] {
            let _ = comp.compensate(temp);
        }
        let snap = comp.snapshot();

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_thermal_optics_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = comp.write_json(&mut buf).unwrap();
        comp.reset();
        assert_eq!(comp.snapshot().lifetime.samples, 0);
        n
    });

    assert_eq!(
        allocs, 0,
        "McuThermalOpticsCompensator must allocate zero heap"
    );

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"health\":\"compensating\""));
    assert!(json.contains("\"ref_temp_c_x10\":250"));
    assert!(json.contains("\"delta_c_x10\":500"));
    assert!(json.contains("\"fx_x10\":5940"));
    assert!(json.contains("\"cx_x10\":3250"));
    assert!(json.contains("\"cy_x10\":2380"));
    assert!(json.contains("\"focal_shift_permille\":-10"));
    assert!(json.contains("\"abs_delta_c_x10\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":500"));
    assert!(json.contains("\"focal_shift_permille\":{\"samples\":4"));
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}
