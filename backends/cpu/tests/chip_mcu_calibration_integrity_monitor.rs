//! Integration tests for `#![no_std]` zero-alloc [`McuCalibrationIntegrityMonitor`]:
//! - `Converging -> Calibrated -> DriftAlert -> Calibrated` non-latching state machine across
//!   focal-length drift, reprojection error p99, outlier rate, and 48-cell (8x6) spatial coverage,
//! - Pure-32-bit `focal_drift_permille`, `coverage_permille`, `outlier_rate_permille`, upper-bit
//!   masking, `clear_coverage()`, `set_baseline_intrinsics()`, and `reset()`,
//! - Zero-`core::fmt` `/v1/calibration/integrity` JSON contract (`write_calibration_integrity_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CALIB_INTEGRITY_COVERAGE_MASK, CalibIntegrityConfig, CalibIntegritySample,
    CalibIntegrityVerdict, McuCalibrationIntegrityMonitor, calib_grid_cell_bit,
    write_calibration_integrity_json,
};

#[test]
fn calibration_integrity_converging_calibrated_drift_alert_and_non_latching_recovery() {
    assert_eq!(calib_grid_cell_bit(0, 0), 1);
    assert_eq!(calib_grid_cell_bit(7, 5), 1u64 << 47);
    assert_eq!(calib_grid_cell_bit(8, 0), 0);
    assert_eq!(calib_grid_cell_bit(0, 6), 0);

    let mut cfg = CalibIntegrityConfig::new(60_000, 60_000);
    cfg.window_samples = 8;
    cfg.calibrated_samples_target = 16;
    cfg.calibrated_coverage_permille = 500;
    cfg.outlier_eval_floor = 8;

    let mut mon: McuCalibrationIntegrityMonitor = McuCalibrationIntegrityMonitor::new(cfg);
    assert_eq!(mon.verdict(), CalibIntegrityVerdict::Converging);
    assert_eq!(mon.snapshot().covered_cells, 0);

    // Window 1: 8 accepted samples covering 16 cells (333‰ < 500‰) + bogus upper bits masked off.
    for i in 0..8u8 {
        let mask = calib_grid_cell_bit(i, 0) | calib_grid_cell_bit(i, 1) | (0xFFFFu64 << 48);
        let v = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_300,
            live_fy_x100: 59_820,
            reproj_err_x100_px: 45,
            cell_mask: mask,
            accepted: true,
        });
        assert_eq!(v, CalibIntegrityVerdict::Converging);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, CalibIntegrityVerdict::Converging);
    assert_eq!(s1.covered_cells, 16);
    assert_eq!(s1.coverage_permille, 333);
    assert_eq!(s1.coverage_mask & !CALIB_INTEGRITY_COVERAGE_MASK, 0);
    assert_eq!(s1.fx_drift_permille, 5);
    assert_eq!(s1.fy_drift_permille, 3);
    assert_eq!(s1.focal_drift_permille, 5);
    assert_eq!(s1.windows_completed, 1);

    // Window 2: 8 more accepted samples covering row 2 (total 24/48 = 500‰, 16 accepted) -> Calibrated!
    for i in 0..8u8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_300,
            live_fy_x100: 59_820,
            reproj_err_x100_px: 40 + u32::from(i) * 2,
            cell_mask: calib_grid_cell_bit(i, 2),
            accepted: true,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, CalibIntegrityVerdict::Calibrated);
    assert_eq!(s2.covered_cells, 24);
    assert_eq!(s2.coverage_permille, 500);
    assert_eq!(s2.samples_accepted, 8);
    assert_eq!(s2.samples_rejected, 0);
    assert_eq!(s2.outlier_rate_permille, 0);
    assert_eq!(s2.lifetime_accepted, 16);
    assert!(s2.reproj_err_x100_px.p99 < 120);

    // Window 3: focal drift spikes to +70‰ (64_200 vs 60_000 >= 50‰) -> DriftAlert!
    for _ in 0..8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 64_200,
            live_fy_x100: 60_000,
            reproj_err_x100_px: 45,
            cell_mask: 0,
            accepted: true,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, CalibIntegrityVerdict::DriftAlert);
    assert_eq!(s3.focal_drift_permille, 70);
    assert_eq!(s3.lifetime_max_focal_drift_permille, 70);

    // Non-latching recovery: focal re-converges to 60_300 (5‰) -> Calibrated!
    for _ in 0..8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_300,
            live_fy_x100: 60_000,
            reproj_err_x100_px: 45,
            cell_mask: 0,
            accepted: true,
        });
    }
    assert_eq!(mon.verdict(), CalibIntegrityVerdict::Calibrated);

    // High reprojection error window (320 = 3.20 px >= 250) -> DriftAlert!
    for _ in 0..8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_300,
            live_fy_x100: 60_000,
            reproj_err_x100_px: 320,
            cell_mask: 0,
            accepted: true,
        });
    }
    let s5 = mon.snapshot();
    assert_eq!(s5.verdict, CalibIntegrityVerdict::DriftAlert);
    assert_eq!(s5.reproj_err_x100_px.lifetime_max, 320);

    // High outlier rate window (4 rejected / 8 total = 500‰ >= 350‰) -> DriftAlert!
    for i in 0..8u8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 0,
            live_fy_x100: 0,
            reproj_err_x100_px: 40,
            cell_mask: 0,
            accepted: (i & 1) == 0,
        });
    }
    let s6 = mon.snapshot();
    assert_eq!(s6.verdict, CalibIntegrityVerdict::DriftAlert);
    assert_eq!(s6.samples_accepted, 4);
    assert_eq!(s6.samples_rejected, 4);
    assert_eq!(s6.outlier_rate_permille, 500);

    // Clean window rolls over -> recovers non-latchingly back to Calibrated!
    for _ in 0..8 {
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_120,
            live_fy_x100: 59_940,
            reproj_err_x100_px: 42,
            cell_mask: 0,
            accepted: true,
        });
    }
    let s7 = mon.snapshot();
    assert_eq!(s7.verdict, CalibIntegrityVerdict::Calibrated);
    assert_eq!(s7.outlier_rate_permille, 0);
    assert_eq!(s7.focal_drift_permille, 2);

    // clear_coverage() returns to Converging; set_baseline_intrinsics() recomputes drift cleanly.
    mon.clear_coverage();
    assert_eq!(mon.verdict(), CalibIntegrityVerdict::Converging);
    assert_eq!(mon.snapshot().covered_cells, 0);
    mon.set_baseline_intrinsics(50_000, 50_000);
    assert_eq!(mon.verdict(), CalibIntegrityVerdict::DriftAlert);
}

#[test]
fn calibration_integrity_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = CalibIntegrityConfig::new(60_000, 60_000);
    cfg.window_samples = 4;
    cfg.calibrated_samples_target = 4;
    cfg.calibrated_coverage_permille = 500;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuCalibrationIntegrityMonitor = McuCalibrationIntegrityMonitor::new(cfg);
        for row in 0..3u8 {
            let mut row_mask = 0u64;
            for col in 0..8u8 {
                row_mask |= calib_grid_cell_bit(col, row);
            }
            let _ = mon.record_observation(CalibIntegritySample {
                live_fx_x100: 60_120,
                live_fy_x100: 59_940,
                reproj_err_x100_px: 45 + u32::from(row) * 5,
                cell_mask: row_mask,
                accepted: true,
            });
        }
        let _ = mon.record_observation(CalibIntegritySample {
            live_fx_x100: 60_120,
            live_fy_x100: 59_940,
            reproj_err_x100_px: 50,
            cell_mask: 0,
            accepted: true,
        });
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, CalibIntegrityVerdict::Calibrated);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_calibration_integrity_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().lifetime_accepted, 0);
        assert_eq!(mon.snapshot().covered_cells, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"calibrated\""));
    assert!(json.contains("\"baseline_fx_x100\":60000"));
    assert!(json.contains("\"live_fx_x100\":60120"));
    assert!(json.contains("\"focal_drift_permille\":2"));
    assert!(json.contains("\"covered_cells\":24"));
    assert!(json.contains("\"coverage_permille\":500"));
    assert!(json.contains("\"coverage_mask_hex\":\"0x000000ffffff\""));
    assert!(json.contains("\"samples_accepted\":4"));
    assert!(json.contains("\"samples_rejected\":0"));
    assert!(json.contains("\"outlier_rate_permille\":0"));
    assert!(json.contains("\"reproj_err_x100_px\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":55"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
