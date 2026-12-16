//! Host tests for zero-dependency RFC 4180 CSV export on `FleetTelemetry::to_csv()` and
//! `FleetBenchTable::to_csv()`.

use daedalus_cpu::chip::{DeviceStats, PowerMetrics, StreamInfo, SystemMetrics};
use daedalus_cpu::param_host::{ChipWireFrame, FleetBenchTable, FleetTelemetry};

/// Minimal strict RFC 4180 CSV parser handling CRLF, quoted fields, embedded commas/newlines, and
/// doubled `""` quotes.
fn parse_rfc4180(src: &str) -> Vec<Vec<String>> {
    let bytes = src.as_bytes();
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        let mut field = String::new();
        if bytes[i] == b'"' {
            i += 1;
            loop {
                assert!(i < bytes.len(), "unterminated quoted CSV field");
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        field.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = src[i..].chars().next().unwrap();
                    field.push(ch);
                    i += ch.len_utf8();
                }
            }
        } else {
            while i < bytes.len() && bytes[i] != b',' && bytes[i] != b'\r' && bytes[i] != b'\n' {
                let ch = src[i..].chars().next().unwrap();
                field.push(ch);
                i += ch.len_utf8();
            }
        }
        row.push(field);

        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
            if i == bytes.len() {
                row.push(String::new());
            }
        } else if i + 1 < bytes.len() && bytes[i] == b'\r' && bytes[i + 1] == b'\n' {
            i += 2;
            rows.push(core::mem::take(&mut row));
        } else {
            panic!("expected ',' or CRLF at byte {i} in CSV");
        }
    }
    assert!(row.is_empty(), "trailing partial CSV row without CRLF");
    rows
}

#[test]
fn fleet_and_bench_to_csv_follow_rfc4180_quoting_sorting_and_omit_min() {
    let tricky_id = "board, \"alpha\"\nlab";
    let mut fleet = FleetTelemetry::new();

    // Ingest out of alphabetical order to prove deterministic sorting.
    fleet.ingest(
        "board-z",
        1_000,
        ChipWireFrame::StreamInfo(StreamInfo {
            width: 640,
            height: 480,
            fourcc: *b"RAW8",
            detected_count: 1,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 0,
        }),
    );
    fleet.ingest(
        "board-z",
        1_001,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 1250,
            avg_us: 7_800,
            p50_us: 7_600,
            p90_us: 8_100,
            p99_us: 8_500,
            max_us: 9_000,
            heap_used_bytes: 32_768,
            temp_c_x10: -45,
            ..DeviceStats::EMPTY
        }),
    );

    fleet.ingest(
        tricky_id,
        4_500,
        ChipWireFrame::StreamInfo(StreamInfo {
            width: 1280,
            height: 720,
            fourcc: *b"RAW8",
            detected_count: 3,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 0,
        }),
    );
    fleet.ingest(
        tricky_id,
        4_501,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 600,
            avg_us: 15_400,
            p50_us: 15_200,
            p90_us: 16_100,
            p99_us: 17_800,
            max_us: 18_200,
            heap_used_bytes: 65_536,
            temp_c_x10: 415,
            ..DeviceStats::EMPTY
        }),
    );
    fleet.ingest(
        tricky_id,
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
    );
    fleet.ingest(
        tricky_id,
        4_503,
        ChipWireFrame::PowerMetrics(PowerMetrics {
            bus_mv: 5_020,
            current_ma: 420,
            power_mw: 2_108,
            energy_uwh: 12_400,
            peak_power_mw: 2_600,
            flags: 0,
        }),
    );

    // 1. FleetTelemetry::to_csv
    let fleet_csv = fleet.to_csv(5_000, 2_000);
    assert!(!fleet_csv.contains("min_us"));
    assert!(fleet_csv.contains("\"board, \"\"alpha\"\"\nlab\""));

    let f_rows = parse_rfc4180(&fleet_csv);
    assert_eq!(f_rows.len(), 3); // header + 2 devices
    let col_count = f_rows[0].len();
    assert_eq!(col_count, 176);
    assert!(f_rows.iter().all(|r| r.len() == col_count));
    // Strictly AVG/P50/P90/P99/MAX, no min.
    assert_eq!(
        &f_rows[0][7..13],
        &["fps", "avg_us", "p50_us", "p90_us", "p99_us", "max_us"]
    );

    // Row 1: tricky_id sorted before "board-z" (',' < '-').
    assert_eq!(f_rows[1][0], tricky_id);
    assert_eq!(f_rows[1][1], "OK");
    assert_eq!(f_rows[1][2], "497");
    assert_eq!(f_rows[1][3], "1280");
    assert_eq!(f_rows[1][4], "720");
    assert_eq!(f_rows[1][5], "RAW8");
    assert_eq!(f_rows[1][6], "3");
    assert_eq!(f_rows[1][7], "60.0");
    assert_eq!(f_rows[1][8], "15400");
    assert_eq!(f_rows[1][12], "18200");
    assert_eq!(f_rows[1][13], "60.3"); // aggregate (784+421)/2 = 603 -> 60.3%
    assert_eq!(f_rows[1][14], "128");
    assert_eq!(f_rows[1][18], "2108");
    assert_eq!(f_rows[1][19], "12400");
    assert_eq!(f_rows[1][20], ""); // no link_metrics
    assert_eq!(f_rows[1][26], ""); // no sensor_metrics
    assert_eq!(f_rows[1][32], ""); // no boot_metrics
    assert_eq!(f_rows[1][40], ""); // no camera_metrics
    assert_eq!(f_rows[1][52], ""); // no vision_metrics
    assert_eq!(f_rows[1][62], ""); // no stage_timeline
    assert_eq!(f_rows[1][65], ""); // no pose_metrics
    assert_eq!(f_rows[1][76], ""); // no cycle_profile
    assert_eq!(f_rows[1][81], ""); // no flow_metrics
    assert_eq!(f_rows[1][91], ""); // no display_metrics
    assert_eq!(f_rows[1][103], ""); // no stereo_metrics
    assert_eq!(f_rows[1][112], ""); // no color_blob_metrics
    assert_eq!(f_rows[1][121], ""); // no vo_metrics
    assert_eq!(f_rows[1][129], ""); // no camera_3a_metrics
    assert_eq!(f_rows[1][140], ""); // no multi_tag_pose_metrics
    assert_eq!(f_rows[1][151], ""); // no safety_watchdog_metrics
    assert_eq!(f_rows[1][159], ""); // no power_budget_metrics
    assert_eq!(f_rows[1][171], "42.5");

    // Row 2: board-z is STALE (age 3999 > 2000), absent auxiliary columns are empty strings.
    assert_eq!(f_rows[2][0], "board-z");
    assert_eq!(f_rows[2][1], "STALE");
    assert_eq!(f_rows[2][7], "125.0");
    assert_eq!(f_rows[2][14], ""); // no system_metrics
    assert_eq!(f_rows[2][18], ""); // no power_metrics
    assert_eq!(f_rows[2][171], "-4.5");

    // 2. FleetBenchTable::to_csv
    let bench = FleetBenchTable::from_fleet(&fleet);
    let bench_csv = bench.to_csv();
    assert!(!bench_csv.contains("min_us"));

    let b_rows = parse_rfc4180(&bench_csv);
    assert_eq!(b_rows.len(), 3);
    assert_eq!(b_rows[0].len(), 24);
    assert!(b_rows.iter().all(|r| r.len() == 24));
    assert_eq!(
        &b_rows[0][5..12],
        &[
            "fps",
            "avg_us",
            "p50_us",
            "p90_us",
            "p99_us",
            "max_us",
            "tier_met_fps"
        ]
    );
    assert_eq!(b_rows[1][0], tricky_id);
    assert_eq!(b_rows[1][1], "1280");
    assert_eq!(b_rows[1][2], "720");
    assert_eq!(b_rows[1][11], "60"); // 15_400 us <= 16_666 us -> 720p@60
    assert_eq!(b_rows[1][12], "78.4");
    assert_eq!(b_rows[1][13], "42.1");
    assert_eq!(b_rows[1][14], "");
    assert_eq!(b_rows[1][16], "42.5");
    assert_eq!(b_rows[1][17], "38.2");
    assert_eq!(b_rows[1][20], "640"); // 768 - 128 SRAM headroom

    assert_eq!(b_rows[2][0], "board-z");
    assert_eq!(b_rows[2][1], "640");
    assert_eq!(b_rows[2][2], "480");
    assert_eq!(b_rows[2][11], "120"); // 7_800 us <= 8_333 us -> 480p@120
    assert_eq!(b_rows[2][16], "-4.5");

    // Empty exports still emit valid header-only RFC 4180 CSV.
    assert_eq!(
        parse_rfc4180(&FleetTelemetry::new().to_csv(0, 1_000)).len(),
        1
    );
    assert_eq!(parse_rfc4180(&FleetBenchTable::new().to_csv()).len(), 1);
}
