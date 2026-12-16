//! Integration tests for `#![no_std]` zero-alloc [`McuCalibHealthMonitor`]: focal bounds
//! filtering, debounced `DriftWarning`, noisy-spread commit blocking, `ReadyToCommit(fx_x10)`,
//! `ReprojDegraded` precedence, `acknowledge_commit`, and zero-`core::fmt` JSON export (strictly
//! omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CalibHealthState, FX_X10_LOWER_BOUND, FX_X10_UPPER_BOUND, McuCalibHealthConfig,
    McuCalibHealthMonitor, write_calib_health_json,
};

#[test]
fn calib_health_drift_debounce_convergence_commit_gate_and_zero_alloc() {
    let cfg = McuCalibHealthConfig {
        active_fx_x10: 6_000,
        max_reproj_milli_px: 2_500,
        max_drift_permille: 50,
        max_spread_permille: 25,
        min_samples_for_commit: 12,
        drift_debounce: 4,
    };
    let mut mon = McuCalibHealthMonitor::<16>::new(cfg);
    let mut json_buf = [0u8; 1536];

    let ((commit_fx, json_len), allocs) = counted(|| {
        // Out-of-bounds focal lengths are rejected and never pollute the window.
        assert_eq!(
            mon.record_observation(800, 120, Some(FX_X10_LOWER_BOUND - 1)),
            CalibHealthState::Healthy
        );
        assert_eq!(
            mon.record_observation(820, 110, Some(FX_X10_UPPER_BOUND + 1)),
            CalibHealthState::Healthy
        );
        assert_eq!(mon.fx_accepted(), 0);
        assert_eq!(mon.fx_rejected(), 2);

        // 3 consecutive drifted observations stay Healthy while debouncing.
        for _ in 0..3 {
            assert_eq!(
                mon.record_observation(900, 100, Some(7_500)),
                CalibHealthState::Healthy
            );
        }
        assert_eq!(mon.drift_streak(), 3);

        // 4th drifted observation reaches drift_debounce -> DriftWarning.
        assert_eq!(
            mon.record_observation(910, 105, Some(7_500)),
            CalibHealthState::DriftWarning
        );

        // Reach min_samples_for_commit (12) with high focal spread -> MUST NOT commit yet.
        for i in 0..8u32 {
            let noisy_fx = if i.is_multiple_of(2) { 7_100 } else { 8_300 };
            assert_eq!(
                mon.record_observation(950, 130, Some(noisy_fx)),
                CalibHealthState::DriftWarning
            );
        }
        assert_eq!(mon.fx_accepted(), 12);
        assert!(!mon.summary().converged);

        // Feed 16 tightly converged samples around 7_500 so noisy samples roll out of the
        // 16-sample sliding window -> transitions to ReadyToCommit(recommended_fx_x10).
        let mut last_state = CalibHealthState::Healthy;
        for i in 0..16u32 {
            let fx = 7_490 + (i % 3) * 10; // 7490, 7500, 7510
            last_state = mon.record_observation(850, 95, Some(fx));
        }
        let fx = match last_state {
            CalibHealthState::ReadyToCommit(v) => v,
            other => panic!("expected ReadyToCommit, got {other:?}"),
        };

        let len = write_calib_health_json(&mon, &mut json_buf).expect("json fits");
        (fx, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state calibration health monitoring and JSON export must not allocate"
    );
    assert!((7_490..=7_510).contains(&commit_fx));

    let s = mon.summary();
    assert!(s.converged);
    assert_eq!(s.fx_rejected, 2);
    assert_eq!(s.fx_accepted, 28);
    assert!(s.drift_permille >= 248 && s.drift_permille <= 252);
    assert!(s.p90_spread_permille <= 25);
    assert!(s.max_spread_permille <= 25);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"state\":\"ready_to_commit\",\"recommended_fx_x10\":750"));
    assert!(json.contains("\"converged\":true"));
    assert!(json.contains("\"fx_rejected\":2"));
    assert!(json.contains("\"reproj_milli_px\":{\"samples\":30,"));
    assert!(json.contains("\"ambiguity_milli\":{\"samples\":30,"));
    assert!(json.contains("\"fx_x10\":{\"samples\":28,"));
    assert!(
        !json.contains("min"),
        "calibration health JSON must strictly omit min anywhere: {json}"
    );

    // Persisting and acknowledging the new focal length returns to Healthy without commit spam.
    mon.acknowledge_commit(commit_fx);
    assert_eq!(mon.active_fx_x10(), commit_fx);
    assert_eq!(mon.drift_streak(), 0);
    assert_eq!(mon.state(), CalibHealthState::Healthy);
    for _ in 0..8 {
        assert_eq!(
            mon.record_observation(840, 90, Some(commit_fx)),
            CalibHealthState::Healthy
        );
    }
}

#[test]
fn calib_health_reproj_degraded_blocks_commit_uncalibrated_boot_and_reset() {
    // Uncalibrated boot (active_fx_x10 == 0): commits as soon as 8 tight samples arrive.
    let cfg = McuCalibHealthConfig {
        active_fx_x10: 0,
        max_reproj_milli_px: 2_000,
        max_drift_permille: 50,
        max_spread_permille: 20,
        min_samples_for_commit: 8,
        drift_debounce: 4,
    };
    let mut mon = McuCalibHealthMonitor::<8>::new(cfg);

    // Observations without focal estimate still populate reprojection & ambiguity stats.
    assert_eq!(
        mon.record_observation(1_000, 200, None),
        CalibHealthState::Healthy
    );
    assert_eq!(mon.fx_accepted(), 0);
    assert_eq!(mon.fx_rejected(), 0);
    assert_eq!(mon.reproj_stats().samples, 1);
    assert_eq!(mon.ambiguity_stats().p50_us, 200);

    for _ in 0..7 {
        assert_eq!(
            mon.record_observation(1_100, 180, Some(6_800)),
            CalibHealthState::Healthy
        );
    }
    assert_eq!(
        mon.record_observation(1_100, 180, Some(6_800)),
        CalibHealthState::ReadyToCommit(6_800)
    );
    assert_eq!(mon.state().recommended_fx_x10(), Some(6_800));

    // Degraded reprojection error takes priority and blocks ReadyToCommit even when fx is tight.
    for _ in 0..5 {
        mon.record_observation(4_200, 600, Some(6_800));
    }
    assert_eq!(mon.state(), CalibHealthState::ReprojDegraded);
    assert_eq!(mon.state().recommended_fx_x10(), None);
    assert_eq!(mon.reproj_over_count(), 5);
    assert!(mon.summary().converged);
    assert!(mon.reproj_stats().p50_us > 2_000);

    // Small JSON buffer returns Err(WebFrameError) cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(mon.write_calib_health_json(&mut tiny), Err(WebFrameError));

    // Reset clears all windows and counters while retaining configuration.
    mon.reset();
    assert_eq!(mon.observations(), 0);
    assert_eq!(mon.fx_accepted(), 0);
    assert_eq!(mon.reproj_over_count(), 0);
    assert_eq!(mon.state(), CalibHealthState::Healthy);
    assert_eq!(mon.config(), cfg);
}
