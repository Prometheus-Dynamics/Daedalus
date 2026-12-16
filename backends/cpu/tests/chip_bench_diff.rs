//! Host regression-comparison tests for `FleetBenchTable::diff(&baseline, &current)` over both
//! live `FleetTelemetry` snapshots and offline `FleetLog` NDJSON recordings (ASCII, Markdown, JSON).

use std::io::Cursor;

use daedalus_cpu::chip::{DeviceStats, PerfTier, StreamInfo};
use daedalus_cpu::param_host::{
    BenchDiffStatus, ChipWireFrame, FleetBenchTable, FleetLogWriter, FleetTelemetry, TierChange,
};

fn stats(fps_x10: u32, avg: u32, p50: u32, p90: u32, p99: u32, max: u32) -> DeviceStats {
    DeviceStats {
        fps_x10,
        avg_us: avg,
        p50_us: p50,
        p90_us: p90,
        p99_us: p99,
        max_us: max,
        ..DeviceStats::EMPTY
    }
}

fn stream(width: u16, height: u16, fourcc: [u8; 4]) -> StreamInfo {
    StreamInfo {
        width,
        height,
        fourcc,
        detected_count: 1,
        flags: StreamInfo::FLAG_LIVE_CAMERA,
        tier_met_fps: 0,
    }
}

fn encode_frame_pair(
    log: &mut FleetLogWriter<Vec<u8>>,
    device_id: &str,
    ts_ms: u64,
    st: StreamInfo,
    ds: DeviceStats,
) {
    let mut sbuf = [0u8; StreamInfo::WIRE_LEN];
    let slen = st.encode(&mut sbuf).unwrap();
    log.record(ts_ms, device_id, &sbuf[..slen]).unwrap();
    let mut dbuf = [0u8; DeviceStats::WIRE_LEN];
    let dlen = ds.encode(&mut dbuf).unwrap();
    log.record(ts_ms + 1, device_id, &dbuf[..dlen]).unwrap();
}

#[test]
fn fleet_bench_diff_reports_upgrades_regressions_deltas_in_ascii_markdown_and_json() {
    // Record baseline and current sessions via FleetLog NDJSON (proving end-to-end log -> diff).
    let mut base_log = FleetLogWriter::new(Vec::new());
    // board-alpha 1280x720 RAW8: 25_000 us (meets 30 FPS) -> will UPGRADE to 60 FPS
    encode_frame_pair(
        &mut base_log,
        "board-alpha",
        1_000,
        stream(1280, 720, *b"RAW8"),
        stats(400, 25_000, 24_000, 26_000, 28_000, 30_000),
    );
    // board-beta 640x480 RAW8: 4_000 us (meets 240 FPS) -> will REGRESS to 120 FPS
    encode_frame_pair(
        &mut base_log,
        "board-beta",
        1_000,
        stream(640, 480, *b"RAW8"),
        stats(2500, 4_000, 3_800, 4_200, 4_500, 5_000),
    );
    // board-gamma 1920x1080 RAW8: 30_000 us (meets 30 FPS) -> will stay UNCHANGED at 30 FPS
    encode_frame_pair(
        &mut base_log,
        "board-gamma",
        1_000,
        stream(1920, 1080, *b"RAW8"),
        stats(333, 30_000, 30_000, 31_000, 32_000, 33_000),
    );
    // board-old 1280x720 RAW8: 15_000 us (meets 60 FPS) -> REMOVED in current
    encode_frame_pair(
        &mut base_log,
        "board-old",
        1_000,
        stream(1280, 720, *b"RAW8"),
        stats(666, 15_000, 15_000, 15_500, 16_000, 16_200),
    );
    let base_bytes = base_log.into_inner();

    let mut cur_log = FleetLogWriter::new(Vec::new());
    // board-alpha 1280x720 RAW8: 12_500 us (-50.0% avg, +40.0 FPS -> UP:30->60!)
    encode_frame_pair(
        &mut cur_log,
        "board-alpha",
        2_000,
        stream(1280, 720, *b"RAW8"),
        stats(800, 12_500, 12_000, 13_000, 14_000, 15_000),
    );
    // board-beta 640x480 RAW8: 6_000 us (+50.0% avg, -83.3 FPS -> REG:240->120!)
    encode_frame_pair(
        &mut cur_log,
        "board-beta",
        2_000,
        stream(640, 480, *b"RAW8"),
        stats(1667, 6_000, 5_700, 6_300, 6_750, 7_500),
    );
    // board-gamma 1920x1080 RAW8: 27_000 us (-10.0% avg -> =30)
    encode_frame_pair(
        &mut cur_log,
        "board-gamma",
        2_000,
        stream(1920, 1080, *b"RAW8"),
        stats(370, 27_000, 27_000, 27_900, 28_800, 29_700),
    );
    // board-new 1920x1080 RAW8: 31_000 us (meets 30 FPS) -> ADDED in current
    encode_frame_pair(
        &mut cur_log,
        "board-new",
        2_000,
        stream(1920, 1080, *b"RAW8"),
        stats(322, 31_000, 30_500, 31_500, 32_000, 32_500),
    );
    let cur_bytes = cur_log.into_inner();

    let baseline = FleetBenchTable::from_log_reader(Cursor::new(base_bytes)).unwrap();
    let current = FleetBenchTable::from_log_reader(Cursor::new(cur_bytes)).unwrap();

    let diff = FleetBenchTable::diff(&baseline, &current);
    assert_eq!(diff.len(), 5);
    assert!(!diff.is_empty());
    assert_eq!(diff.compared_count(), 3);
    assert_eq!(diff.added_count(), 1);
    assert_eq!(diff.removed_count(), 1);
    assert_eq!(diff.tier_upgrades(), 1);
    assert_eq!(diff.tier_regressions(), 1);
    assert!(diff.has_tier_regression());

    // Deterministic lexicographical row order: alpha, beta, gamma, new, old.
    let rows = diff.rows();
    assert_eq!(rows[0].device_id, "board-alpha");
    assert_eq!(rows[0].status, BenchDiffStatus::Compared);
    assert_eq!(rows[0].fps_delta_x10, Some(400));
    assert_eq!(rows[0].avg_delta_pct_x10, Some(-500));
    assert_eq!(rows[0].p50_delta_pct_x10, Some(-500));
    assert_eq!(rows[0].p90_delta_pct_x10, Some(-500));
    assert_eq!(rows[0].p99_delta_pct_x10, Some(-500));
    assert_eq!(rows[0].max_delta_pct_x10, Some(-500));
    assert_eq!(
        rows[0].tier_change,
        TierChange::Upgraded {
            from: Some(PerfTier::new(1280, 720, 30)),
            to: PerfTier::new(1280, 720, 60),
        }
    );

    assert_eq!(rows[1].device_id, "board-beta");
    assert_eq!(rows[1].status, BenchDiffStatus::Compared);
    assert_eq!(rows[1].fps_delta_x10, Some(-833));
    assert_eq!(rows[1].avg_delta_pct_x10, Some(500));
    assert_eq!(rows[1].p99_delta_pct_x10, Some(500));
    assert_eq!(
        rows[1].tier_change,
        TierChange::Regressed {
            from: PerfTier::new(640, 480, 240),
            to: Some(PerfTier::new(640, 480, 120)),
        }
    );

    assert_eq!(rows[2].device_id, "board-gamma");
    assert_eq!(rows[2].avg_delta_pct_x10, Some(-100));
    assert_eq!(
        rows[2].tier_change,
        TierChange::Unchanged(Some(PerfTier::new(1920, 1080, 30)))
    );

    assert_eq!(rows[3].device_id, "board-new");
    assert_eq!(rows[3].status, BenchDiffStatus::Added);
    assert_eq!(rows[3].avg_delta_pct_x10, None);
    assert_eq!(
        rows[3].tier_change,
        TierChange::Added(Some(PerfTier::new(1920, 1080, 30)))
    );

    assert_eq!(rows[4].device_id, "board-old");
    assert_eq!(rows[4].status, BenchDiffStatus::Removed);
    assert_eq!(rows[4].avg_delta_pct_x10, None);
    assert_eq!(
        rows[4].tier_change,
        TierChange::Removed(Some(PerfTier::new(1280, 720, 60)))
    );

    // ASCII table output.
    let ascii = diff.format_table();
    assert!(ascii.contains("DEVICE"));
    assert!(ascii.contains("AVG%"));
    assert!(ascii.contains("P50%"));
    assert!(ascii.contains("P90%"));
    assert!(ascii.contains("P99%"));
    assert!(ascii.contains("MAX%"));
    assert!(!ascii.contains("MIN"));
    assert!(ascii.contains("UP:30->60"));
    assert!(ascii.contains("REG:240->120"));
    assert!(ascii.contains("-50.0%"));
    assert!(ascii.contains("+50.0%"));

    // Markdown table output.
    let md = diff.format_markdown();
    assert!(md.starts_with(
        "| DEVICE | RES | FMT | STATUS | FPS_d | AVG% | P50% | P90% | P99% | MAX% | TIER |\n"
    ));
    assert!(md.contains("| board-alpha | 1280x720 | RAW8 | COMPARED | +40.0 | -50.0% | -50.0% | -50.0% | -50.0% | -50.0% | UP:30->60 |"));
    assert!(md.contains("| board-beta | 640x480 | RAW8 | COMPARED | -83.3 | +50.0% | +50.0% | +50.0% | +50.0% | +50.0% | REG:240->120 |"));
    assert!(md.contains("| board-new | 1920x1080 | RAW8 | ADDED | - | - | - | - | - | - | +30 |"));
    assert!(md.contains("| board-old | 1280x720 | RAW8 | REMOVED | - | - | - | - | - | - | -60 |"));

    // RFC 8259 JSON output.
    let json = diff.to_json();
    assert!(json.starts_with("{\"summary\":{\"compared\":3,\"added\":1,\"removed\":1,\"tier_upgrades\":1,\"tier_regressions\":1},\"rows\":["));
    assert!(json.contains("\"device_id\":\"board-alpha\""));
    assert!(json.contains("\"fps_delta_x10\":400"));
    assert!(json.contains("\"avg_delta_pct_x10\":-500"));
    assert!(json.contains("\"tier_change\":{\"kind\":\"UPGRADED\",\"from\":{\"width\":1280,\"height\":720,\"target_fps\":30},\"to\":{\"width\":1280,\"height\":720,\"target_fps\":60}}"));
    assert!(json.contains("\"tier_change\":{\"kind\":\"REGRESSED\",\"from\":{\"width\":640,\"height\":480,\"target_fps\":240},\"to\":{\"width\":640,\"height\":480,\"target_fps\":120}}"));
    assert!(!json.contains("min_us"));

    // Also works directly from two live FleetTelemetry snapshots (no regression case).
    let mut live_a = FleetTelemetry::new();
    live_a.ingest(
        "dev-1",
        100,
        ChipWireFrame::StreamInfo(stream(1280, 720, *b"RAW8")),
    );
    live_a.ingest(
        "dev-1",
        101,
        ChipWireFrame::DeviceStats(stats(200, 50_000, 49_000, 51_000, 52_000, 55_000)),
    );
    let mut live_b = FleetTelemetry::new();
    live_b.ingest(
        "dev-1",
        200,
        ChipWireFrame::StreamInfo(stream(1280, 720, *b"RAW8")),
    );
    live_b.ingest(
        "dev-1",
        201,
        ChipWireFrame::DeviceStats(stats(350, 28_000, 27_500, 29_000, 30_000, 31_000)),
    );
    let live_diff = FleetBenchTable::diff(&live_a.bench_table(), &live_b.bench_table());
    assert!(!live_diff.has_tier_regression());
    assert_eq!(live_diff.tier_upgrades(), 1);
    assert_eq!(
        live_diff.rows()[0].tier_change,
        TierChange::Upgraded {
            from: None,
            to: PerfTier::new(1280, 720, 30),
        }
    );
}
