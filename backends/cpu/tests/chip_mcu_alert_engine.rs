//! Integration tests for `#![no_std]` zero-alloc [`McuDiagnosticAlertEngine`],
//! [`evaluate_diagnostics_bundle`], and [`write_alerts_json`]: deterministic severity sorting
//! (`Fatal > Critical > Warning > Info`), truncation preserving highest-severity alerts and full
//! `alert_bitmask`, `healthy_for_production` gating, suppression rules (never silencing `Fatal`),
//! zero-`core::fmt` JSON export (strictly omitting `min`), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AlertCode, AlertPolicyConfig, AlertSeverity, AlertSubsystem, AwbConfig, CAM_FAULT_CSI_TIMEOUT,
    CameraFaultConfig, ConfigSlot, FleetClockConfig, FrameBudgetGovernorConfig, FrameStageCosts,
    McuAwbGainController, McuCameraFaultDetector, McuDiagnosticAlertEngine, McuDiagnosticsBundle,
    McuFleetClockDiscipline, McuFrameBudgetGovernor, McuNvramRingLog, McuOtaRolloutGuard,
    McuStreamRateController, McuThermalPowerBudget, McuWatchdogSupervisor, NVRAM_RECORD_LEN,
    OtaRolloutConfig, StageBudgetHints, StreamRateConfig, ThermalPowerBudgetConfig,
    ThermalPowerSample, WatchdogTaskConfig, evaluate_diagnostics_bundle, write_alerts_json,
};

#[test]
fn alert_engine_prioritization_truncation_health_json_and_zero_alloc() {
    // 1. Build a multi-fault bundle spanning Fatal, Critical, Warning, and Info alerts.
    let mut wdt = McuWatchdogSupervisor::<2, 4>::new();
    let _ = wdt.register_task(WatchdogTaskConfig::new(1, "capture", 100, true), 1_000);
    let _ = wdt.evaluate(1_250); // 150ms overdue -> StarveHardwareWdt (Fatal)
    let wdt_fatal_snap = wdt.snapshot(1_250);

    let mut cam_latched = McuCameraFaultDetector::<4>::new(CameraFaultConfig::new());
    let _ = cam_latched.record_frame(false, 35_000, CAM_FAULT_CSI_TIMEOUT);
    cam_latched.latch_fault(); // LatchedFault (Fatal)
    let cam_latched_snap = cam_latched.snapshot();

    let mut cam_active = McuCameraFaultDetector::<4>::new(CameraFaultConfig::new());
    for _ in 0..3 {
        let _ = cam_active.record_frame(false, 35_000, CAM_FAULT_CSI_TIMEOUT); // Faulted (Critical)
    }
    let cam_active_snap = cam_active.snapshot();

    let mut ota = McuOtaRolloutGuard::new(OtaRolloutConfig::new(), ConfigSlot::A);
    let _ = ota.begin_trial(ConfigSlot::B, 10, 0x1234_5678); // RollbackRequired (Fatal)
    let ota_snap = ota.snapshot();

    let mut therm = McuThermalPowerBudget::<4>::new(ThermalPowerBudgetConfig::new());
    let _ = therm.record_sample(ThermalPowerSample::temp_only(840, 100)); // Critical
    let therm_crit_snap = therm.snapshot();

    let mut fb = McuFrameBudgetGovernor::<4>::new(FrameBudgetGovernorConfig::for_30hz());
    fb.record_frame_costs(FrameStageCosts {
        detect_us: 30_000,
        overlay_us: 4_000,
        encode_us: 6_000,
        io_us: 1_000,
        total_us: 41_000,
    });
    let _ = fb.plan_next_frame(1_000_000, 4, StageBudgetHints::new()); // Overrun (Critical)
    let fb_overrun_snap = fb.snapshot();

    let clk_unlocked_snap = McuFleetClockDiscipline::<4>::new(FleetClockConfig::new()).snapshot();

    let mut rate = McuStreamRateController::<4>::new(StreamRateConfig::new());
    let _ = rate.record_sample(950, 20_000, 100_000, 3, 0); // Shedding (Warning)
    let rate_congested_snap = rate.snapshot();

    let mut corrupt_ram = [0u8; 4 * NVRAM_RECORD_LEN];
    corrupt_ram[0] = b'D';
    corrupt_ram[1] = b'X';
    let nvram_corrupt_snap = McuNvramRingLog::<4>::recover_from_bytes(&corrupt_ram).snapshot();

    let mut awb = McuAwbGainController::new(AwbConfig::new());
    let awb_unsettled = awb.step_rgb_means(10, 10, 10, 10); // held_dark -> Info

    let severe_bundle = McuDiagnosticsBundle {
        frame_budget: Some(&fb_overrun_snap),
        camera_fault: Some(&cam_latched_snap),
        thermal_power: Some(&therm_crit_snap),
        watchdog: Some(&wdt_fatal_snap),
        ota_rollout: Some(&ota_snap),
        fleet_clock: Some(&clk_unlocked_snap),
        stream_rate: Some(&rate_congested_snap),
        nvram_ring: Some(&nvram_corrupt_snap),
        awb: Some(&awb_unsettled),
        calib_session: None,
    };

    let mut json_buf = [0u8; 2048];
    let mut healthy_buf = [0u8; 256];

    let ((sev_len, healthy_len), allocs) = counted(|| {
        let mut engine = McuDiagnosticAlertEngine::<8>::default();

        // Empty bundle is completely healthy.
        let clean = engine.evaluate(&McuDiagnosticsBundle::empty());
        assert!(clean.healthy_for_production);
        assert_eq!(clean.highest_severity, None);
        assert_eq!(clean.alert_count, 0);
        assert_eq!(clean.truncated_count, 0);
        assert_eq!(clean.alert_bitmask, 0);
        let h_n = write_alerts_json(&clean, &mut healthy_buf).unwrap();

        // 9 active alerts evaluated into MAX_ALERTS=8: top 8 kept, Info AwbUnsettled truncated.
        let sum = engine.evaluate(&severe_bundle);
        assert!(!sum.healthy_for_production);
        assert_eq!(sum.highest_severity, Some(AlertSeverity::Fatal));
        assert_eq!(sum.alert_count, 8);
        assert_eq!(sum.truncated_count, 1);

        let active = sum.active_alerts();
        assert_eq!(active[0].code, AlertCode::WatchdogStarved);
        assert_eq!(active[0].severity, AlertSeverity::Fatal);
        assert_eq!(active[0].subsystem, AlertSubsystem::Watchdog);
        assert_eq!(active[0].value_u32, 150);
        assert_eq!(active[1].code, AlertCode::CameraLatchedFault);
        assert_eq!(active[1].severity, AlertSeverity::Fatal);
        assert_eq!(active[2].code, AlertCode::OtaRollbackRequired);
        assert_eq!(active[2].severity, AlertSeverity::Fatal);
        assert_eq!(active[3].code, AlertCode::ThermalCritical);
        assert_eq!(active[3].severity, AlertSeverity::Critical);
        assert_eq!(active[4].code, AlertCode::FrameBudgetOverrun);
        assert_eq!(active[4].severity, AlertSeverity::Critical);
        assert_eq!(active[5].code, AlertCode::ClockUnlocked);
        assert_eq!(active[5].severity, AlertSeverity::Warning);
        assert_eq!(active[6].code, AlertCode::StreamCongested);
        assert_eq!(active[6].severity, AlertSeverity::Warning);
        assert_eq!(active[7].code, AlertCode::NvramCorruptDetected);
        assert_eq!(active[7].severity, AlertSeverity::Warning);

        // Even though AwbUnsettled was truncated from the 8-slot list, its bit is in alert_bitmask!
        assert_ne!(sum.alert_bitmask & AlertCode::AwbUnsettled.bit(), 0);
        assert_eq!(engine.evaluations(), 2);
        assert_eq!(engine.severe_evaluations(), 1);
        assert_eq!(engine.sticky_alert_mask(), sum.alert_bitmask);

        // Tight MAX_ALERTS=3 retains strictly the 3 Fatal alerts and reports truncated_count=6.
        let top3 = evaluate_diagnostics_bundle::<3>(&severe_bundle, AlertPolicyConfig::new());
        assert_eq!(top3.alert_count, 3);
        assert_eq!(top3.truncated_count, 6);
        assert_eq!(top3.active_alerts()[0].code, AlertCode::WatchdogStarved);
        assert_eq!(top3.active_alerts()[1].code, AlertCode::CameraLatchedFault);
        assert_eq!(top3.active_alerts()[2].code, AlertCode::OtaRollbackRequired);

        // Fatal alerts are NEVER silenced by suppressed_mask, while non-fatal alerts can be.
        let suppress_all = AlertPolicyConfig {
            suppressed_mask: u32::MAX,
            ..AlertPolicyConfig::new()
        };
        let fatal_only = evaluate_diagnostics_bundle::<8>(&severe_bundle, suppress_all);
        assert_eq!(fatal_only.alert_count, 3);
        assert_eq!(fatal_only.truncated_count, 0);
        assert!(!fatal_only.healthy_for_production);

        // Non-latched CameraFaultActive -> Critical (unhealthy).
        let cam_only = McuDiagnosticsBundle {
            camera_fault: Some(&cam_active_snap),
            ..McuDiagnosticsBundle::empty()
        };
        let cam_sum = evaluate_diagnostics_bundle::<4>(&cam_only, AlertPolicyConfig::new());
        assert!(!cam_sum.healthy_for_production);
        assert_eq!(
            cam_sum.active_alerts()[0].code,
            AlertCode::CameraFaultActive
        );
        assert_eq!(cam_sum.active_alerts()[0].severity, AlertSeverity::Critical);

        // Warning + Info only bundle -> healthy_for_production == true!
        let mut wdt_warn = McuWatchdogSupervisor::<2, 4>::new();
        let _ = wdt_warn.register_task(WatchdogTaskConfig::new(2, "web", 50, false), 1_000);
        let _ = wdt_warn.evaluate(1_100);
        let wdt_warn_snap = wdt_warn.snapshot(1_100);
        let mut therm_hot = McuThermalPowerBudget::<4>::new(ThermalPowerBudgetConfig::new());
        let _ = therm_hot.record_sample(ThermalPowerSample::temp_only(740, 100));
        let therm_hot_snap = therm_hot.snapshot();

        let warn_bundle = McuDiagnosticsBundle {
            watchdog: Some(&wdt_warn_snap),
            thermal_power: Some(&therm_hot_snap),
            fleet_clock: Some(&clk_unlocked_snap),
            stream_rate: Some(&rate_congested_snap),
            nvram_ring: Some(&nvram_corrupt_snap),
            awb: Some(&awb_unsettled),
            ..McuDiagnosticsBundle::empty()
        };
        let warn_sum = evaluate_diagnostics_bundle::<8>(&warn_bundle, AlertPolicyConfig::new());
        assert!(warn_sum.healthy_for_production);
        assert_eq!(warn_sum.highest_severity, Some(AlertSeverity::Warning));
        assert_eq!(warn_sum.alert_count, 6);
        assert_eq!(warn_sum.active_alerts()[0].code, AlertCode::WatchdogWarn);
        assert_eq!(warn_sum.active_alerts()[1].code, AlertCode::ThermalHot);
        assert_eq!(warn_sum.active_alerts()[5].code, AlertCode::AwbUnsettled);
        assert_eq!(warn_sum.active_alerts()[5].severity, AlertSeverity::Info);

        // JSON serialization + undersized buffer error.
        let mut tiny = [0u8; 32];
        assert_eq!(write_alerts_json(&sum, &mut tiny), Err(WebFrameError));
        let s_n = write_alerts_json(&sum, &mut json_buf).unwrap();
        (s_n, h_n)
    });

    assert_eq!(
        allocs, 0,
        "McuDiagnosticAlertEngine must allocate zero heap"
    );

    let healthy_json = core::str::from_utf8(&healthy_buf[..healthy_len]).unwrap();
    assert_eq!(
        healthy_json,
        "{\"healthy_for_production\":true,\"highest_severity\":null,\"alert_bitmask\":0,\"alert_count\":0,\"truncated_count\":0,\"alerts\":[]}"
    );

    let sev_json = core::str::from_utf8(&json_buf[..sev_len]).unwrap();
    assert!(sev_json.starts_with('{') && sev_json.ends_with('}'));
    assert!(sev_json.contains("\"healthy_for_production\":false,\"highest_severity\":\"fatal\""));
    assert!(sev_json.contains("\"alert_count\":8,\"truncated_count\":1"));
    assert!(sev_json.contains("{\"code\":\"watchdog_starved\",\"severity\":\"fatal\",\"subsystem\":\"watchdog\",\"value\":150}"));
    assert!(sev_json.contains("\"code\":\"thermal_critical\",\"severity\":\"critical\""));
    assert!(
        !sev_json.contains("\"min\"") && !sev_json.contains("min_"),
        "Alert JSON must strictly omit any min keys: {sev_json}"
    );
}
