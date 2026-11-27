//! Host tests for zero-dependency self-contained dark-mode HTML+SVG multi-board time-series
//! chart export (`FleetLog::export_html_timeline`, `export_html_timeline_reader`,
//! `export_html_timeline_readers`).

use std::io::Cursor;

use daedalus_cpu::chip::{DeviceStats, SystemMetrics};
use daedalus_cpu::param_host::{FleetLog, FleetLogWriter, export_html_timeline};

fn encode_stats(fps_x10: u32, avg_us: u32, max_us: u32, temp_c_x10: i16) -> Vec<u8> {
    let stats = DeviceStats {
        fps_x10,
        avg_us,
        p50_us: avg_us.saturating_sub(200),
        p90_us: avg_us + 800,
        p99_us: max_us.saturating_sub(400),
        max_us,
        temp_c_x10,
        ..DeviceStats::EMPTY
    };
    let mut buf = [0u8; DeviceStats::WIRE_LEN];
    let n = stats.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

fn encode_sys(c0: u16, c1: u16, sram_used_kb: u32, temp_c_x10: i16) -> Vec<u8> {
    let sys = SystemMetrics {
        core_count: 2,
        core_permille: [c0, c1, 0, 0],
        sram_used_kb,
        sram_total_kb: 768,
        psram_used_kb: 1_024,
        psram_total_kb: 32_768,
        chip_temp_c_x10: temp_c_x10,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };
    let mut buf = [0u8; SystemMetrics::WIRE_LEN];
    let n = sys.encode(&mut buf).unwrap();
    buf[..n].to_vec()
}

#[test]
fn fleet_log_export_html_timeline_plots_multi_board_series_escaped_and_omits_min() {
    let xss_board = "<script>alert(\"t\")</script>&'node-a";
    let mut log_a = FleetLogWriter::new(Vec::new());
    log_a
        .record(1_000, xss_board, &encode_stats(600, 15_000, 17_200, 410))
        .unwrap();
    log_a
        .record(1_050, xss_board, &encode_sys(640, 400, 128, 415))
        .unwrap();
    log_a
        .record(2_000, xss_board, &encode_stats(585, 16_200, 19_400, 445))
        .unwrap();
    log_a
        .record(2_050, xss_board, &encode_sys(720, 480, 160, 450))
        .unwrap();
    let bytes_a = log_a.into_inner();

    let mut log_b = FleetLogWriter::new(Vec::new());
    log_b
        .record(1_200, "node-b", &encode_stats(1200, 7_800, 9_100, -35))
        .unwrap();
    log_b
        .record(1_250, "node-b", &encode_sys(300, 200, 64, -30))
        .unwrap();
    log_b
        .record(2_200, "node-b", &encode_stats(1180, 8_100, 9_500, 125))
        .unwrap();
    log_b
        .record(2_250, "node-b", &encode_sys(340, 240, 72, 130))
        .unwrap();
    let bytes_b = log_b.into_inner();

    let html_ab = FleetLog::export_html_timeline_readers([
        Cursor::new(bytes_a.as_slice()),
        Cursor::new(bytes_b.as_slice()),
    ])
    .unwrap();
    let html_ba = FleetLog::export_html_timeline_readers([
        Cursor::new(bytes_b.as_slice()),
        Cursor::new(bytes_a.as_slice()),
    ])
    .unwrap();
    assert_eq!(html_ab, html_ba);

    // Direct entry slice & free function match reader merge output identically.
    let merged = FleetLog::merge_readers([
        Cursor::new(bytes_a.as_slice()),
        Cursor::new(bytes_b.as_slice()),
    ])
    .unwrap();
    assert_eq!(export_html_timeline(&merged).unwrap(), html_ab);
    assert!(
        FleetLog::export_html_timeline_reader(Cursor::new(bytes_a.as_slice()))
            .unwrap()
            .contains("BOARDS 1")
    );

    // Self-contained single-file HTML5 + SVG, zero external assets/CDNs/scripts.
    assert!(html_ab.starts_with("<!DOCTYPE html><html lang=\"en\">"));
    assert!(html_ab.ends_with("</html>"));
    assert!(!html_ab.contains("http://"));
    assert!(!html_ab.contains("https://"));
    assert!(!html_ab.contains("<script"));
    assert!(!html_ab.contains("<link "));

    // Strict HTML escaping of device_id.
    assert!(html_ab.contains("&lt;script&gt;alert(&quot;t&quot;)&lt;/script&gt;&amp;&#39;node-a"));

    // Header summary and timeline span (1000..2250ms = 1250ms).
    assert!(html_ab.contains("BOARDS 2"));
    assert!(html_ab.contains("PACKETS 8"));
    assert!(html_ab.contains("span 1000..2250ms (1250ms)"));

    // Multi-board comparison charts present with SVG polylines & data points.
    assert!(html_ab.contains("Sustained FPS Over Time"));
    assert!(html_ab.contains("Fleet Latency Overview (AVG solid / P99 dashed)"));
    assert!(html_ab.contains("CPU Utilization Over Time"));
    assert!(html_ab.contains("Chip Temperature Over Time"));
    assert!(html_ab.contains("Internal SRAM Used Over Time"));
    assert!(html_ab.contains("<svg class=\"chart\" viewBox=\"0 0 520 180\""));
    assert!(html_ab.contains("<polyline "));
    assert!(html_ab.contains("<circle "));

    // Per-board AVG/P50/P90/P99/MAX latency cards, strictly omitting min.
    assert!(html_ab.contains("AVG / P50 / P90 / P99 / MAX (ms)"));
    assert!(html_ab.contains(">AVG<"));
    assert!(html_ab.contains(">P50<"));
    assert!(html_ab.contains(">P90<"));
    assert!(html_ab.contains(">P99<"));
    assert!(html_ab.contains(">MAX<"));
    assert!(!html_ab.contains("min_us"));
    assert!(!html_ab.contains(">MIN<"));
    assert!(!html_ab.contains(">min<"));

    // Negative temperature axis formatting supported cleanly.
    assert!(html_ab.contains("-3.5"));

    // Empty timeline renders clean empty-state HTML.
    let empty = FleetLog::export_html_timeline(&[]).unwrap();
    assert!(empty.contains("BOARDS 0"));
    assert!(empty.contains("No timeline events recorded."));
    assert!(!empty.contains("http://"));
    assert!(!empty.contains("https://"));

    // Single-point timeline does not divide by zero.
    let single = FleetLog::export_html_timeline(&merged[..1]).unwrap();
    assert!(single.contains("PACKETS 1"));
    assert!(single.contains("<circle "));
}
