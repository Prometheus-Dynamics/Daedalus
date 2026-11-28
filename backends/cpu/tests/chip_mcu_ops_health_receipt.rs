//! Integration tests for `#![no_std]` zero-alloc borrowed 4-monitor operations composer
//! [`McuOpsHealthReceipt`]:
//! - Composes live snapshots of `McuCalibrationIntegrityMonitor`, `McuNetworkTimeSyncMonitor`,
//!   `McuNetworkStackMonitor`, and `McuPowerThermalGovernor` across empty, partial, all-Ready,
//!   Degraded, and Critical scenarios,
//! - Verifies `active_monitor_mask` (`0x0F`), `ready / degraded / critical` counts,
//!   `ops_score_permille`, `worst_monitor_str()`, `max_throttle_level`, `total_brownouts`,
//!   `total_net_conflicts`,
//! - Zero-`core::fmt` `/v1/ops/health` JSON contract (`write_ops_health_receipt_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys) and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CalibIntegrityConfig, CalibIntegritySample, McuCalibrationIntegrityMonitor,
    McuNetworkStackMonitor, McuNetworkTimeSyncMonitor, McuOpsHealthReceipt,
    McuPowerThermalGovernor, NetStackPollSample, NetworkStackConfig, NetworkTimeSyncConfig,
    OpsHealthInputs, OpsHealthVerdict, PowerThermalConfig, PowerThermalSample, THROTTLE_EMERGENCY,
    TimeSyncSample, TimeSyncSource, calib_grid_cell_bit, write_ops_health_receipt_json,
};

fn build_ready_monitors() -> (
    McuCalibrationIntegrityMonitor,
    McuNetworkTimeSyncMonitor,
    McuNetworkStackMonitor,
    McuPowerThermalGovernor,
) {
    let mut ccfg = CalibIntegrityConfig::new(60_000, 60_000);
    ccfg.window_samples = 4;
    ccfg.calibrated_samples_target = 4;
    let mut calib = McuCalibrationIntegrityMonitor::new(ccfg);
    for row in 0..3u8 {
        let mut mask = 0u64;
        for col in 0..8u8 {
            mask |= calib_grid_cell_bit(col, row);
        }
        let _ = calib.record_observation(CalibIntegritySample {
            live_fx_x100: 60_120,
            live_fy_x100: 59_940,
            reproj_err_x100_px: 45,
            cell_mask: mask,
            accepted: true,
        });
    }
    let _ = calib.record_observation(CalibIntegritySample {
        live_fx_x100: 60_120,
        live_fy_x100: 59_940,
        reproj_err_x100_px: 45,
        cell_mask: 0,
        accepted: true,
    });

    let mut tcfg = NetworkTimeSyncConfig::new();
    tcfg.window_samples = 4;
    tcfg.lock_streak_target = 3;
    let mut tsync = McuNetworkTimeSyncMonitor::new(tcfg);
    for i in 0..4u32 {
        let _ = tsync.record_sample(TimeSyncSample {
            now_ms: 1_000 + i * 500,
            source: TimeSyncSource::PtpV2,
            offset_us: -15,
            mean_path_delay_us: 40,
            drift_ppm_x10: -25,
            accepted: true,
        });
    }

    let mut ncfg = NetworkStackConfig::new();
    ncfg.window_samples = 4;
    let mut net = McuNetworkStackMonitor::new(ncfg);
    for _ in 0..4 {
        let _ = net.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x00FF,
            poll_us: 180,
            arp_neighbors: 6,
            lldp_neighbors: 2,
            igmp_groups: 3,
            ..NetStackPollSample::default()
        });
    }

    let mut pcfg = PowerThermalConfig::new();
    pcfg.window_samples = 4;
    let mut pwr = McuPowerThermalGovernor::new(pcfg);
    for _ in 0..4 {
        let _ = pwr.record_sample(PowerThermalSample {
            die_temp_c_x10: 460,
            rail_mv: 3_300,
            power_mw: 1_900,
        });
    }

    (calib, tsync, net, pwr)
}

#[test]
fn ops_health_receipt_composes_all_four_monitors_across_verdicts() {
    let composer = McuOpsHealthReceipt::default();

    // 1. Empty inputs -> Ready, mask 0x00, score 1000, worst "none".
    let empty = composer.compose(&OpsHealthInputs::default());
    assert_eq!(empty.overall, OpsHealthVerdict::Ready);
    assert_eq!(empty.active_monitor_mask, 0x00);
    assert_eq!(empty.ops_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");

    // 2. All 4 monitors healthy -> Ready, mask 0x0F, score 1000, worst "none".
    let (mut calib, mut tsync, mut net, mut pwr) = build_ready_monitors();
    let (cs, ts, ns, ps) = (
        calib.snapshot(),
        tsync.snapshot(),
        net.snapshot(),
        pwr.snapshot(),
    );
    let r_ok = composer.compose(&OpsHealthInputs {
        calibration_integrity: Some(&cs),
        network_time_sync: Some(&ts),
        network_stack: Some(&ns),
        power_thermal: Some(&ps),
    });
    assert_eq!(r_ok.overall, OpsHealthVerdict::Ready);
    assert_eq!(r_ok.active_monitor_mask, 0x0F);
    assert_eq!(r_ok.ready_count, 4);
    assert_eq!(r_ok.degraded_count, 0);
    assert_eq!(r_ok.critical_count, 0);
    assert_eq!(r_ok.ops_score_permille, 1_000);
    assert_eq!(r_ok.worst_monitor_str(), "none");
    assert_eq!(r_ok.max_throttle_level, 0);
    assert_eq!(r_ok.total_brownouts, 0);
    assert_eq!(r_ok.total_net_conflicts, 0);

    // 3. Degrade time sync into Holdover -> Degraded, score 800, worst "timesync".
    let _ = tsync.poll(6_000);
    let ts_deg = tsync.snapshot();
    let r_deg = composer.compose(&OpsHealthInputs {
        calibration_integrity: Some(&cs),
        network_time_sync: Some(&ts_deg),
        network_stack: Some(&ns),
        power_thermal: Some(&ps),
    });
    assert_eq!(r_deg.overall, OpsHealthVerdict::Degraded);
    assert_eq!(r_deg.ready_count, 3);
    assert_eq!(r_deg.degraded_count, 1);
    assert_eq!(r_deg.ops_score_permille, 800);
    assert_eq!(r_deg.worst_monitor_str(), "timesync");

    // 4. Push power/thermal into Emergency brownout + net ACD conflict + calib drift -> Critical!
    let _ = pwr.record_sample(PowerThermalSample {
        die_temp_c_x10: 880,
        rail_mv: 2_900,
        power_mw: 5_400,
    });
    for _ in 0..4 {
        let _ = net.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x00FF,
            poll_us: 200,
            acd_conflict_delta: 1,
            ..NetStackPollSample::default()
        });
    }
    calib.clear_coverage();
    let (cs2, ns2, ps2) = (calib.snapshot(), net.snapshot(), pwr.snapshot());
    let r_crit = composer.compose(&OpsHealthInputs {
        calibration_integrity: Some(&cs2),
        network_time_sync: Some(&ts_deg),
        network_stack: Some(&ns2),
        power_thermal: Some(&ps2),
    });
    assert_eq!(r_crit.overall, OpsHealthVerdict::Critical);
    assert_eq!(r_crit.degraded_count, 2);
    assert_eq!(r_crit.critical_count, 2);
    assert_eq!(r_crit.ops_score_permille, 0);
    assert_eq!(r_crit.worst_monitor_str(), "pwrtherm");
    assert_eq!(r_crit.max_throttle_level, THROTTLE_EMERGENCY);
    assert_eq!(r_crit.total_brownouts, 1);
    assert_eq!(r_crit.total_net_conflicts, 4);
}

#[test]
fn ops_health_receipt_json_contract_zero_min_and_zero_heap_proof() {
    let (calib, tsync, net, pwr) = build_ready_monitors();
    let composer = McuOpsHealthReceipt::default();
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let (cs, ts, ns, ps) = (
            calib.snapshot(),
            tsync.snapshot(),
            net.snapshot(),
            pwr.snapshot(),
        );
        let receipt = composer.compose(&OpsHealthInputs {
            calibration_integrity: Some(&cs),
            network_time_sync: Some(&ts),
            network_stack: Some(&ns),
            power_thermal: Some(&ps),
        });
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_ops_health_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        receipt.write_json(&mut buf).unwrap()
    });
    assert_eq!(allocs, 0, "compose + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"ready\""));
    assert!(json.contains("\"worst_monitor\":\"none\""));
    assert!(json.contains("\"active_monitor_mask\":15"));
    assert!(json.contains("\"ready_count\":4"));
    assert!(json.contains("\"ops_score_permille\":1000"));
    assert!(json.contains("\"max_throttle_level\":0"));
    assert!(json.contains("\"total_brownouts\":0"));
    assert!(json.contains("\"total_net_conflicts\":0"));
    assert!(json.contains("\"name\":\"calib\""));
    assert!(json.contains("\"name\":\"timesync\""));
    assert!(json.contains("\"name\":\"netstack\""));
    assert!(json.contains("\"name\":\"pwrtherm\""));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
