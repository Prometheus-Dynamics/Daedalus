//! Host tests for deterministic pure-integer fleet anomaly detection (`FleetLog::detect_anomalies`)
//! across FPS drops, P99/MAX latency spikes (omitting `min`), thermal throttle onset, SRAM leak
//! slope, CSI/display drop bursts, reboot/crash/watchdog events, JSON/Markdown/ASCII exporters,
//! and badge markers in `FleetLog::export_html_timeline`.

use std::io::Cursor;

use daedalus_cpu::chip::{BootMetrics, CameraMetrics, DeviceStats, ResetReason, SystemMetrics};
use daedalus_cpu::param_host::{
    AnomalyKind, AnomalySeverity, FleetLog, FleetLogWriter, detect_anomalies,
};

fn enc_stats(fps_x10: u32, p99_us: u32, max_us: u32, temp_c_x10: i16, uptime_s: u32) -> Vec<u8> {
    let stats = DeviceStats {
        fps_x10,
        avg_us: p99_us / 2,
        p50_us: p99_us / 2,
        p90_us: (p99_us * 3) / 4,
        p99_us,
        max_us,
        temp_c_x10,
        uptime_s,
        ..DeviceStats::EMPTY
    };
    let mut buf = [0u8; DeviceStats::WIRE_LEN];
    let n = stats.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

fn enc_sys(sram_used_kb: u32, chip_temp_c_x10: i16) -> Vec<u8> {
    let sys = SystemMetrics {
        core_count: 2,
        core_permille: [400, 350, 0, 0],
        sram_used_kb,
        sram_total_kb: 768,
        psram_used_kb: 1_024,
        psram_total_kb: 32_768,
        chip_temp_c_x10,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };
    let mut buf = [0u8; SystemMetrics::WIRE_LEN];
    let n = sys.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

fn enc_cam(csi_drops: u32, display_underruns: u32) -> Vec<u8> {
    let cam = CameraMetrics {
        width: 1280,
        height: 720,
        sensor_fps_x10: 300,
        mean_luma: 120,
        flags: CameraMetrics::FLAG_AE_LOCKED,
        exposure_us: 8_000,
        gain_q8: 256,
        disp_boost_q8: 256,
        wb_gains_q8: [256, 256, 256],
        csi_drops,
        display_underruns,
    };
    let mut buf = [0u8; CameraMetrics::WIRE_LEN];
    let n = cam.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

fn enc_boot(
    reason: ResetReason,
    boot_count: u32,
    crash_count: u16,
    wdt_count: u16,
    uptime_ms: u64,
) -> Vec<u8> {
    let boot = BootMetrics {
        reset_reason: reason,
        active_slot: 0,
        flags: 0,
        boot_count,
        crash_count,
        wdt_count,
        firmware_version: BootMetrics::pack_version(1, 0, 0),
        firmware_hash: 0x1234_5678,
        uptime_ms,
    };
    let mut buf = [0u8; BootMetrics::WIRE_LEN];
    let n = boot.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

#[test]
fn fleet_log_detect_anomalies_flags_all_classes_exports_json_md_and_marks_html_timeline() {
    // 1. Clean steady-state stream yields zero false positives.
    let mut clean_log = FleetLogWriter::new(Vec::new());
    for i in 0..4u64 {
        let ts = 1_000 + i * 5_000;
        clean_log
            .record(
                ts,
                "steady-board",
                &enc_stats(600, 16_000, 17_500, 420, 10 + i as u32 * 5),
            )
            .unwrap();
        clean_log
            .record(ts + 10, "steady-board", &enc_sys(128, 420))
            .unwrap();
        clean_log
            .record(ts + 20, "steady-board", &enc_cam(0, 0))
            .unwrap();
        clean_log
            .record(
                ts + 30,
                "steady-board",
                &enc_boot(ResetReason::PowerOn, 1, 0, 0, 10_000 + i * 5_000),
            )
            .unwrap();
    }
    let clean_bytes = clean_log.into_inner();
    let clean_rep = FleetLog::detect_anomalies_reader(Cursor::new(clean_bytes.as_slice())).unwrap();
    assert!(clean_rep.is_clean());
    assert_eq!(clean_rep.warn_count(), 0);
    assert_eq!(clean_rep.crit_count(), 0);
    assert!(clean_rep.format_table().contains("(no anomalies detected)"));
    assert!(clean_rep.to_json().contains("\"clean\":true"));

    // 2. Multi-board anomalous stream exercising every detector class + XSS device_id escaping.
    let xss_dev = "<board>&\"a\"";
    let mut log_a = FleetLogWriter::new(Vec::new());
    // Baseline at t=10_000..20_000
    log_a
        .record(10_000, xss_dev, &enc_stats(600, 16_000, 18_000, 450, 10))
        .unwrap();
    log_a.record(10_100, xss_dev, &enc_sys(100, 450)).unwrap();
    log_a.record(10_200, xss_dev, &enc_cam(1, 0)).unwrap();
    log_a
        .record(
            10_300,
            xss_dev,
            &enc_boot(ResetReason::PowerOn, 1, 0, 0, 10_300),
        )
        .unwrap();

    // Steady leak progression + warm temp
    log_a.record(20_000, xss_dev, &enc_sys(130, 720)).unwrap();
    // Thermal throttle onset: temp 72.0C + FPS drop 60.0 -> 30.0 + P99/MAX latency spikes
    log_a
        .record(20_100, xss_dev, &enc_stats(300, 35_000, 42_000, 720, 20))
        .unwrap();
    // CSI capture drop burst (+6) and display underrun burst (+4)
    log_a.record(25_000, xss_dev, &enc_cam(7, 4)).unwrap();
    // Further SRAM rise (100 -> 130 -> 160 KiB over 20s = +180 KiB/min leak slope)
    log_a.record(30_000, xss_dev, &enc_sys(160, 740)).unwrap();
    let bytes_a = log_a.into_inner();

    // Board B: watchdog + panic crash + reboot
    let mut log_b = FleetLogWriter::new(Vec::new());
    log_b
        .record(
            12_000,
            "board-b",
            &enc_boot(ResetReason::PowerOn, 3, 0, 0, 50_000),
        )
        .unwrap();
    log_b
        .record(
            22_000,
            "board-b",
            &enc_boot(ResetReason::Watchdog, 4, 0, 1, 1_200),
        )
        .unwrap();
    log_b
        .record(
            28_000,
            "board-b",
            &enc_boot(ResetReason::Panic, 5, 1, 1, 800),
        )
        .unwrap();
    let bytes_b = log_b.into_inner();

    let rep_ab = FleetLog::detect_anomalies_readers([
        Cursor::new(bytes_a.as_slice()),
        Cursor::new(bytes_b.as_slice()),
    ])
    .unwrap();
    let rep_ba = FleetLog::detect_anomalies_readers([
        Cursor::new(bytes_b.as_slice()),
        Cursor::new(bytes_a.as_slice()),
    ])
    .unwrap();
    assert_eq!(rep_ab, rep_ba);

    let merged = FleetLog::merge_readers([
        Cursor::new(bytes_a.as_slice()),
        Cursor::new(bytes_b.as_slice()),
    ])
    .unwrap();
    assert_eq!(detect_anomalies(&merged).unwrap(), rep_ab);

    assert!(!rep_ab.is_clean());
    assert_eq!(rep_ab.boards_scanned, 2);
    assert_eq!(rep_ab.entries_scanned, 11);

    let kinds: Vec<AnomalyKind> = rep_ab.events.iter().map(|e| e.kind).collect();
    assert!(kinds.contains(&AnomalyKind::FpsDrop));
    assert!(kinds.contains(&AnomalyKind::P99LatencySpike));
    assert!(kinds.contains(&AnomalyKind::MaxLatencySpike));
    assert!(kinds.contains(&AnomalyKind::ThermalThrottle));
    assert!(kinds.contains(&AnomalyKind::SramLeak));
    assert!(kinds.contains(&AnomalyKind::CsiDropBurst));
    assert!(kinds.contains(&AnomalyKind::DisplayUnderrunBurst));
    assert!(kinds.contains(&AnomalyKind::WatchdogEvent));
    assert!(kinds.contains(&AnomalyKind::CrashEvent));
    assert!(kinds.contains(&AnomalyKind::RebootEvent));
    assert!(rep_ab.crit_count() >= 4);
    assert!(
        rep_ab
            .events
            .iter()
            .any(|e| e.kind == AnomalyKind::WatchdogEvent && e.severity == AnomalySeverity::Crit)
    );

    // JSON, Markdown, and ASCII exporters strictly omit `min` and include all events.
    let json = rep_ab.to_json();
    assert!(json.contains("\"clean\":false"));
    assert!(json.contains("\"kind\":\"fps_drop\""));
    assert!(json.contains("\"kind\":\"p99_latency_spike\""));
    assert!(json.contains("\"kind\":\"max_latency_spike\""));
    assert!(json.contains("\"kind\":\"thermal_throttle\""));
    assert!(json.contains("\"kind\":\"sram_leak\""));
    assert!(json.contains("\"kind\":\"csi_drop_burst\""));
    assert!(json.contains("\"kind\":\"display_underrun_burst\""));
    assert!(json.contains("\"kind\":\"watchdog\""));
    assert!(json.contains("\"kind\":\"crash\""));
    assert!(json.contains("\"kind\":\"reboot\""));
    assert!(!json.contains("min_us"));

    let md = rep_ab.format_markdown();
    assert!(md.contains("| TIME_ms | DEVICE | SEV | KIND | OBSERVED | BASELINE | DETAIL |"));
    assert!(md.contains("sram_leak"));
    assert!(md.contains("csi_drop_burst"));
    assert!(!md.contains("min_us"));

    let ascii = rep_ab.format_table();
    assert!(ascii.contains("ANOMALIES:"));
    assert!(ascii.contains("thermal_throttle"));

    // HTML timeline integrates escaped anomaly badge markers + SVG vertical dashed markers!
    let html = FleetLog::export_html_timeline(&merged).unwrap();
    assert!(html.contains("Detected Anomalies"));
    assert!(html.contains("ANOMALIES "));
    assert!(html.contains("class=\"anom-marker\""));
    assert!(html.contains("FPS DROP"));
    assert!(html.contains("P99 SPIKE"));
    assert!(html.contains("MAX SPIKE"));
    assert!(html.contains("THERMAL"));
    assert!(html.contains("SRAM LEAK"));
    assert!(html.contains("CSI DROPS"));
    assert!(html.contains("DISP UNDERRUN"));
    assert!(html.contains("WDT"));
    assert!(html.contains("CRASH"));
    assert!(html.contains("&lt;board&gt;&amp;&quot;a&quot;"));
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));
    assert!(!html.contains("<script"));
    assert!(!html.contains("min_us"));
}
