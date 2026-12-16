//! Host tests for zero-dependency self-contained HTML+SVG fleet report
//! (`FleetTelemetry::render_html_report(now_ms, stale_after_ms)`).

use daedalus_cpu::chip::{
    DeviceStats, LinkMetrics, PowerMetrics, SensorMetrics, StreamInfo, SystemMetrics,
};
use daedalus_cpu::param_host::{ChipWireFrame, FleetTelemetry};

#[test]
fn fleet_html_report_is_self_contained_escaped_deterministic_and_omits_min() {
    let xss_id = "<script>alert(\"xss\")</script>&'board-a";
    let mut fleet_ab = FleetTelemetry::new();
    let mut fleet_ba = FleetTelemetry::new();

    let frames_a = [
        (
            4_500u64,
            ChipWireFrame::StreamInfo(StreamInfo {
                width: 1280,
                height: 720,
                fourcc: *b"RAW8",
                detected_count: 3,
                flags: StreamInfo::FLAG_LIVE_CAMERA,
                tier_met_fps: 0,
            }),
        ),
        (
            4_501,
            ChipWireFrame::DeviceStats(DeviceStats {
                fps_x10: 600,
                avg_us: 15_400,
                p50_us: 15_200,
                p90_us: 16_100,
                p99_us: 17_800,
                max_us: 18_200,
                drop_count: 2,
                cpu_mhz: 400,
                active_cores: 2,
                ..DeviceStats::EMPTY
            }),
        ),
        (
            4_502,
            ChipWireFrame::SystemMetrics(SystemMetrics {
                core_count: 2,
                core_permille: [784, 421, 0, 0],
                sram_used_kb: 128,
                sram_total_kb: 768,
                psram_used_kb: 2_048,
                psram_total_kb: 32_768,
                chip_temp_c_x10: 425,
                sensor_temp_c_x10: 382,
            }),
        ),
        (
            4_503,
            ChipWireFrame::PowerMetrics(PowerMetrics {
                bus_mv: 5_020,
                current_ma: 420,
                power_mw: 2_108,
                energy_uwh: 12_400,
                peak_power_mw: 2_600,
                flags: PowerMetrics::FLAG_CHARGING,
            }),
        ),
        (
            4_504,
            ChipWireFrame::LinkMetrics(LinkMetrics {
                tx_bps: 1_400_000,
                rx_bps: 420_000,
                tx_frames: 2_000,
                rx_frames: 1_000,
                rx_errors: 1,
                busy_drops: 0,
                reconnects: 0,
                flags: LinkMetrics::FLAG_CONNECTED,
                rtt_us: 1_200,
            }),
        ),
        (
            4_505,
            ChipWireFrame::SensorMetrics(
                SensorMetrics::EMPTY
                    .with_euler(-1_245, 342, 9_000)
                    .with_pressure(101_325)
                    .with_humidity(4_850),
            ),
        ),
    ];

    let frames_b = [
        (
            1_000u64,
            ChipWireFrame::StreamInfo(StreamInfo {
                width: 640,
                height: 480,
                fourcc: *b"Y8  ",
                detected_count: 1,
                flags: 0,
                tier_met_fps: 0,
            }),
        ),
        (
            1_001,
            ChipWireFrame::DeviceStats(DeviceStats {
                fps_x10: 150,
                avg_us: 66_000,
                p50_us: 65_000,
                p90_us: 68_000,
                p99_us: 70_000,
                max_us: 72_000,
                temp_c_x10: -45,
                ..DeviceStats::EMPTY
            }),
        ),
    ];

    for (ts, f) in frames_a.clone() {
        fleet_ab.ingest(xss_id, ts, f);
    }
    for (ts, f) in frames_b.clone() {
        fleet_ab.ingest("board-z", ts, f);
    }

    for (ts, f) in frames_b {
        fleet_ba.ingest("board-z", ts, f);
    }
    for (ts, f) in frames_a {
        fleet_ba.ingest(xss_id, ts, f);
    }

    let html = fleet_ab.render_html_report(5_000, 2_000);
    // Deterministic independent of ingestion order.
    assert_eq!(html, fleet_ba.render_html_report(5_000, 2_000));

    // Self-contained HTML5 document with zero external URLs/assets/scripts.
    assert!(html.starts_with("<!DOCTYPE html><html lang=\"en\">"));
    assert!(html.ends_with("</html>"));
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));
    assert!(!html.contains("<script"));
    assert!(!html.contains("<link "));

    // Strict HTML escaping of malicious device_id.
    assert!(html.contains("&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;&amp;&#39;board-a"));

    // Fleet header summary counts.
    assert!(html.contains("TOTAL 2"));
    assert!(html.contains("ONLINE 1"));
    assert!(html.contains("STALE 1"));

    // Cards ordered lexicographically ('<' < 'b').
    let pos_a = html.find("&lt;script&gt;").unwrap();
    let pos_b = html.find("board-z").unwrap();
    assert!(pos_a < pos_b);

    // Inline SVG sparkline + AVG/P50/P90/P99/MAX, strictly omitting min.
    assert!(html.contains("<svg class=\"spark\" viewBox=\"0 0 220 60\""));
    assert!(html.contains("<polyline "));
    assert!(html.contains("<polygon "));
    assert!(html.contains("60.0 FPS"));
    assert!(html.contains(">AVG<"));
    assert!(html.contains(">P50<"));
    assert!(html.contains(">P90<"));
    assert!(html.contains(">P99<"));
    assert!(html.contains(">MAX<"));
    assert!(!html.contains("min_us"));
    assert!(!html.contains(">MIN<"));
    assert!(!html.contains(">min<"));

    // Stretch-Ladder badges (board-a hits 720p@60, board-z at 66ms on 480p misses 30 FPS tier).
    assert!(html.contains("TIER 60 FPS"));
    assert!(html.contains("BELOW TIER"));

    // Per-core CPU, SRAM, PSRAM, and chip/sensor temp bars.
    assert!(html.contains("CPU C0"));
    assert!(html.contains("78.4%"));
    assert!(html.contains("CPU C1"));
    assert!(html.contains("42.1%"));
    assert!(html.contains("SRAM"));
    assert!(html.contains("128/768K"));
    assert!(html.contains("PSRAM"));
    assert!(html.contains("2048/32768K"));
    assert!(html.contains("CHIP T"));
    assert!(html.contains("42.5&deg;C"));
    assert!(html.contains("SENS T"));
    assert!(html.contains("38.2&deg;C"));
    assert!(html.contains("-4.5&deg;C"));

    // Auxiliary telemetry sections (power, link, sensor).
    assert!(html.contains("<b>PWR</b>2108mW (5020mV, 420mA, 12.4mWh) CHG"));
    assert!(html.contains("<b>LNK</b>TX:1.4MB/s RX:420KB/s ERR:1 RTT:1.2ms"));
    assert!(html.contains("<b>SNS</b>R:-12.5 P:3.4 Y:90.0 BARO:1013.3hPa RH:48.5%"));

    // Empty fleet renders a clean self-contained empty state.
    let empty = FleetTelemetry::new().render_html_report(0, 1_000);
    assert!(empty.contains("TOTAL 0"));
    assert!(empty.contains("No devices reported."));
    assert!(!empty.contains("http://"));
    assert!(!empty.contains("https://"));
}
