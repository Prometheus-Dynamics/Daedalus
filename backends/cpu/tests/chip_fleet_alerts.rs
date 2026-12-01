//! Host SLA / health-check evaluator tests for `FleetAlertEvaluator` and `FleetHealthReport`
//! over both live `FleetTelemetry` snapshots and offline `FleetLog` NDJSON streams.

use std::io::Cursor;

use daedalus_cpu::chip::{DeviceStats, SystemMetrics};
use daedalus_cpu::param_host::{
    AlertRule, AlertSeverity, AlertThresholds, ChipWireFrame, FleetAlertEvaluator, FleetLogWriter,
    FleetTelemetry,
};

#[test]
fn fleet_alert_evaluator_classifies_healthy_warn_crit_over_live_and_log_in_ascii_md_json() {
    let thresholds = AlertThresholds {
        warn_chip_temp_c_x10: Some(650), // 65.0 C
        max_chip_temp_c_x10: Some(750),  // 75.0 C
        warn_min_fps_x10: Some(300),     // 30.0 FPS
        min_fps_x10: Some(200),          // 20.0 FPS
        warn_p99_us: Some(25_000),       // 25.0 ms
        max_p99_us: Some(35_000),        // 35.0 ms
        warn_drop_permille: Some(20),    // 2.0%
        max_drop_permille: Some(50),     // 5.0%
        warn_sram_pct_x10: Some(750),    // 75.0%
        max_sram_pct_x10: Some(850),     // 85.0%
        warn_stale_ms: Some(1_000),      // 1000 ms
        max_stale_ms: Some(2_000),       // 2000 ms
    };
    let eval = FleetAlertEvaluator::new(thresholds);
    assert_eq!(eval.thresholds(), &thresholds);

    let mut fleet = FleetTelemetry::new();
    let mut log = FleetLogWriter::new(Vec::new());

    // 1. board-healthy: 60.0 FPS, 18.0 ms p99, 0 drops, 42.0 C, 50.0% SRAM, fresh (age 500 ms).
    let healthy_ds = DeviceStats {
        fps_x10: 600,
        avg_us: 15_000,
        p50_us: 14_800,
        p90_us: 16_000,
        p99_us: 18_000,
        max_us: 19_000,
        frame_count: 1_000,
        drop_count: 0,
        temp_c_x10: 420,
        ..DeviceStats::EMPTY
    };
    let healthy_sys = SystemMetrics {
        core_count: 2,
        core_permille: [400, 350, 0, 0],
        sram_used_kb: 256,
        sram_total_kb: 512,
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: 420,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };

    // 2. board-warn: temp 70.0 C (Warn), p99 30.0 ms (Warn), SRAM 80.0% (Warn), stale 1500 ms (Warn).
    let warn_ds = DeviceStats {
        fps_x10: 280, // < 30.0 FPS -> Warn
        avg_us: 26_000,
        p50_us: 25_000,
        p90_us: 28_000,
        p99_us: 30_000, // > 25.0 ms -> Warn
        max_us: 32_000,
        frame_count: 970,
        drop_count: 30, // 30 / 1000 = 3.0% -> Warn
        temp_c_x10: 700,
        ..DeviceStats::EMPTY
    };
    let warn_sys = SystemMetrics {
        core_count: 2,
        core_permille: [750, 700, 0, 0],
        sram_used_kb: 410,
        sram_total_kb: 512, // 80.1% -> Warn
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: 700,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };

    // 3. board-crit: breaches all 6 rules at Crit!
    let crit_ds = DeviceStats {
        fps_x10: 150, // < 20.0 -> Crit
        avg_us: 55_000,
        p50_us: 52_000,
        p90_us: 60_000,
        p99_us: 68_000, // > 35.0 ms -> Crit
        max_us: 72_000,
        frame_count: 900,
        drop_count: 100, // 10.0% -> Crit
        temp_c_x10: 825,
        ..DeviceStats::EMPTY
    };
    let crit_sys = SystemMetrics {
        core_count: 2,
        core_permille: [980, 950, 0, 0],
        sram_used_kb: 460,
        sram_total_kb: 512, // 89.8% -> Crit
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: 825, // > 75.0 C -> Crit
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };

    for (device, ts, ds, sys) in [
        ("board-healthy", 4_500u64, healthy_ds, healthy_sys),
        ("board-warn", 3_500u64, warn_ds, warn_sys),
        ("board-crit", 1_000u64, crit_ds, crit_sys),
    ] {
        fleet.ingest(device, ts, ChipWireFrame::DeviceStats(ds));
        fleet.ingest(device, ts, ChipWireFrame::SystemMetrics(sys));
        let mut dbuf = [0u8; DeviceStats::WIRE_LEN];
        let dn = ds.encode(&mut dbuf).unwrap();
        log.record(ts, device, &dbuf[..dn]).unwrap();
        let mut sbuf = [0u8; SystemMetrics::WIRE_LEN];
        let sn = sys.encode(&mut sbuf).unwrap();
        log.record(ts, device, &sbuf[..sn]).unwrap();
    }

    let report = eval.evaluate_fleet(&fleet, 5_000);
    // Log evaluation reproduces the exact same FleetHealthReport!
    let log_report = eval
        .evaluate_log_reader(Cursor::new(log.into_inner()), Some(5_000))
        .unwrap();
    assert_eq!(report, log_report);

    assert_eq!(report.now_ms, 5_000);
    assert_eq!(report.overall, AlertSeverity::Crit);
    assert!(!report.is_healthy());
    assert_eq!(report.healthy_count(), 1);
    assert_eq!(report.warn_count(), 1);
    assert_eq!(report.crit_count(), 1);
    assert_eq!(report.total_violations(), 12); // 0 + 6 + 6

    // Lexicographical device order: board-crit, board-healthy, board-warn.
    assert_eq!(report.devices[0].device_id, "board-crit");
    assert_eq!(report.devices[0].severity, AlertSeverity::Crit);
    assert_eq!(report.devices[0].violations.len(), 6);
    assert_eq!(report.devices[0].violations[0].rule, AlertRule::ChipTemp);
    assert_eq!(report.devices[0].violations[1].rule, AlertRule::MinFps);
    assert_eq!(report.devices[0].violations[2].rule, AlertRule::MaxP99);
    assert_eq!(report.devices[0].violations[3].rule, AlertRule::DropRate);
    assert_eq!(report.devices[0].violations[4].rule, AlertRule::SramUsage);
    assert_eq!(report.devices[0].violations[5].rule, AlertRule::StaleDevice);
    assert!(
        report.devices[0]
            .violations
            .iter()
            .all(|v| v.severity == AlertSeverity::Crit)
    );

    assert_eq!(report.devices[1].device_id, "board-healthy");
    assert_eq!(report.devices[1].severity, AlertSeverity::Healthy);
    assert!(report.devices[1].violations.is_empty());

    assert_eq!(report.devices[2].device_id, "board-warn");
    assert_eq!(report.devices[2].severity, AlertSeverity::Warn);
    assert_eq!(report.devices[2].violations.len(), 6);
    assert!(
        report.devices[2]
            .violations
            .iter()
            .all(|v| v.severity == AlertSeverity::Warn)
    );

    // ASCII table formatting.
    let ascii = report.format_table();
    assert!(ascii.contains("DEVICE"));
    assert!(ascii.contains("SEVERITY"));
    assert!(ascii.contains("board-crit"));
    assert!(ascii.contains("CRIT"));
    assert!(ascii.contains("temp 82.5C > 75.0C"));
    assert!(ascii.contains("fps 15.0 < 20.0"));
    assert!(ascii.contains("p99 68.0ms > 35.0ms"));
    assert!(ascii.contains("drop 10.0% > 5.0%"));
    assert!(ascii.contains("sram 89.8% > 85.0%"));
    assert!(ascii.contains("stale 4000ms > 2000ms"));

    // Markdown table formatting.
    let md = report.format_markdown();
    assert!(md.starts_with("| DEVICE | SEVERITY | VIOLATIONS | DETAILS |\n"));
    assert!(md.contains("| board-healthy | HEALTHY | 0 | - |"));
    assert!(md.contains("| board-warn | WARN | 6 | [WARN] temp 70.0C > 65.0C;"));
    assert!(md.contains("| board-crit | CRIT | 6 | [CRIT] temp 82.5C > 75.0C;"));

    // RFC 8259 JSON formatting.
    let json = report.to_json();
    assert!(json.starts_with("{\"now_ms\":5000,\"overall\":\"CRIT\",\"summary\":{\"healthy\":1,\"warn\":1,\"crit\":1,\"violations\":12},\"devices\":["));
    assert!(json.contains(
        "\"rule\":\"chip_temp\",\"severity\":\"CRIT\",\"observed\":825,\"threshold\":750"
    ));
    assert!(json.contains(
        "\"rule\":\"stale_device\",\"severity\":\"WARN\",\"observed\":1500,\"threshold\":1000"
    ));
    assert!(
        json.contains("\"device_id\":\"board-healthy\",\"severity\":\"HEALTHY\",\"violations\":[]")
    );

    // Empty fleet is cleanly Healthy.
    let empty_rep = eval.evaluate_fleet(&FleetTelemetry::new(), 0);
    assert!(empty_rep.is_healthy());
    assert_eq!(empty_rep.total_violations(), 0);
    assert_eq!(
        empty_rep.to_json(),
        "{\"now_ms\":0,\"overall\":\"HEALTHY\",\"summary\":{\"healthy\":0,\"warn\":0,\"crit\":0,\"violations\":0},\"devices\":[]}"
    );
}
