//! End-to-end tests for `FleetTelemetry::diff_fleet_markdown` / `diff_fleet_json` (strictly
//! omitting `min`) and `FleetWebServer::load_capture_dir` live capture-directory replay over
//! ephemeral loopback `127.0.0.1:0`.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use daedalus_cpu::chip::{DeviceStats, StreamInfo, VisionMetrics};
use daedalus_cpu::param_host::{
    ChipWireFrame, FLEET_CAPTURE_SUMMARY_FILE, FleetDiffStatus, FleetLogError, FleetTelemetry,
    FleetWebServer, SNAPSHOT_ANOMALIES_JSON, SNAPSHOT_DIFF_MD, SNAPSHOT_FLEET_CSV,
    SNAPSHOT_REPORT_HTML, SNAPSHOT_SCORECARD_MD,
};

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(tag: &str) -> Self {
        static CTR: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "daedalus_fleet_diff_{}_{}_{}",
            tag,
            std::process::id(),
            CTR.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn http_get(addr: SocketAddr, req: &str) -> String {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(req.as_bytes()).expect("write req");
    s.flush().unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).expect("read resp");
    resp
}

fn read_sse_event<R: BufRead>(reader: &mut R) -> String {
    let mut frame = String::new();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read sse line");
        assert!(n > 0, "unexpected EOF before SSE event boundary");
        frame.push_str(&line);
        if line == "\n" || line == "\r\n" {
            return frame;
        }
    }
}

#[test]
fn fleet_diff_markdown_and_json_compute_per_board_deltas_and_omit_min() {
    let mut baseline = FleetTelemetry::new();
    let mut candidate = FleetTelemetry::new();

    // board-a: improved FPS, lower latency, lower heap, +1 tag hit.
    baseline.ingest(
        "board-a",
        1_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 500,
            avg_us: 18_000,
            p50_us: 17_500,
            p90_us: 19_000,
            p99_us: 21_000,
            max_us: 23_000,
            heap_used_bytes: 160 * 1024,
            ..DeviceStats::EMPTY
        }),
    );
    baseline.ingest(
        "board-a",
        1_000,
        ChipWireFrame::VisionMetrics(VisionMetrics {
            detected_count: 2,
            ..VisionMetrics::EMPTY
        }),
    );

    candidate.ingest(
        "board-a",
        2_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 625,
            avg_us: 14_200,
            p50_us: 14_000,
            p90_us: 15_100,
            p99_us: 16_000,
            max_us: 17_500,
            heap_used_bytes: 144 * 1024,
            ..DeviceStats::EMPTY
        }),
    );
    candidate.ingest(
        "board-a",
        2_000,
        ChipWireFrame::VisionMetrics(VisionMetrics {
            detected_count: 3,
            ..VisionMetrics::EMPTY
        }),
    );

    // board-b: regressed FPS & higher P99.
    baseline.ingest(
        "board-b",
        1_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 600,
            avg_us: 15_000,
            p50_us: 14_800,
            p90_us: 16_000,
            p99_us: 17_000,
            max_us: 18_000,
            heap_used_bytes: 120 * 1024,
            ..DeviceStats::EMPTY
        }),
    );
    candidate.ingest(
        "board-b",
        2_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 450,
            avg_us: 20_500,
            p50_us: 20_000,
            p90_us: 22_000,
            p99_us: 25_000,
            max_us: 27_000,
            heap_used_bytes: 132 * 1024,
            ..DeviceStats::EMPTY
        }),
    );

    // board-c: removed (baseline only).
    baseline.ingest(
        "board-c",
        1_000,
        ChipWireFrame::StreamInfo(StreamInfo {
            detected_count: 1,
            ..StreamInfo::EMPTY
        }),
    );

    // board-d: added (candidate only).
    candidate.ingest(
        "board-d",
        2_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 300,
            avg_us: 30_000,
            p50_us: 29_500,
            p90_us: 31_000,
            p99_us: 33_000,
            max_us: 35_000,
            heap_used_bytes: 96 * 1024,
            ..DeviceStats::EMPTY
        }),
    );

    let diff = candidate.diff_fleet(&baseline);
    assert_eq!(diff.rows.len(), 4);
    assert_eq!(diff.count_status(FleetDiffStatus::Improved), 1);
    assert_eq!(diff.count_status(FleetDiffStatus::Regressed), 1);
    assert_eq!(diff.count_status(FleetDiffStatus::Added), 1);
    assert_eq!(diff.count_status(FleetDiffStatus::Removed), 1);

    let row_a = &diff.rows[0];
    assert_eq!(row_a.device_id, "board-a");
    assert_eq!(row_a.status, FleetDiffStatus::Improved);
    assert_eq!(row_a.fps_x10.delta, Some(125));
    assert_eq!(row_a.avg_us.delta, Some(-3_800));
    assert_eq!(row_a.p99_us.delta, Some(-5_000));
    assert_eq!(row_a.heap_used_bytes.delta, Some(-16 * 1024));
    assert_eq!(row_a.tag_hits.delta, Some(1));

    let md = candidate.diff_fleet_markdown(&baseline);
    assert!(md.contains("| DEVICE | STATUS | FPS (Δ) | AVGms (Δ) | P50ms (Δ) | P90ms (Δ) | P99ms (Δ) | MAXms (Δ) | HEAP_K (Δ) | TAGS (Δ) |"));
    assert!(md.contains("| board-a | IMPROVED | 62.5 (+12.5) | 14.2 (-3.8) |"));
    assert!(md.contains("| board-b | REGRESSED | 45.0 (-15.0) | 20.5 (+5.5) |"));
    assert!(md.contains("| board-c | REMOVED |"));
    assert!(md.contains("| board-d | ADDED |"));
    assert!(!md.contains("MINms"));
    assert!(!md.contains("min_us"));

    let json = candidate.diff_fleet_json(&baseline);
    assert!(!json.contains('\n'));
    assert!(json.contains(
        "{\"boards\":4,\"improved\":1,\"regressed\":1,\"unchanged\":0,\"added\":1,\"removed\":1,\"rows\":["
    ));
    assert!(json.contains("\"device_id\":\"board-a\",\"status\":\"IMPROVED\""));
    assert!(json.contains("\"fps_x10\":{\"baseline\":500,\"candidate\":625,\"delta\":125}"));
    assert!(json.contains("\"tag_hits\":{\"baseline\":2,\"candidate\":3,\"delta\":1}"));
    assert!(!json.contains("\"min\""));
    assert!(!json.contains("min_us"));
}

#[test]
fn fleet_web_server_load_capture_dir_populates_sparklines_anomalies_and_exports_over_loopback() {
    let dir = TempDirGuard::new("capture_replay");
    let summary = r#"{
  "schema": "fleet-capture/v1",
  "started_ms": 10000,
  "duration_ms": 40000,
  "boards": [
    {"serial": "BOARD-A", "port": "/dev/ttyACM0", "file": "board-a.jsonl"},
    {"serial": "BOARD-B", "port": "/dev/ttyACM1", "file": "board-b.jsonl"}
  ]
}"#;
    fs::write(dir.0.join(FLEET_CAPTURE_SUMMARY_FILE), summary).unwrap();

    // Board A: 5 samples with sustained SRAM growth (+40 KiB per 10s = +240 KiB/min -> sram_leak).
    let board_a_lines = [
        r#"{"ts_ms":10000,"seq":1,"port":"/dev/ttyACM0","serial":"BOARD-A","line":"BENCH 640x480 RAW8 fps=59.5 min=8.0ms avg=14.0ms p50=13.8ms p90=14.9ms p99=15.8ms max=16.5ms sram=100/512KB"}"#,
        r#"{"ts_ms":20000,"seq":2,"port":"/dev/ttyACM0","serial":"BOARD-A","line":"BENCH 640x480 RAW8 fps=60.0 min=8.1ms avg=13.8ms p50=13.5ms p90=14.6ms p99=15.5ms max=16.2ms sram=140/512KB"}"#,
        r#"{"ts_ms":30000,"seq":3,"port":"/dev/ttyACM0","serial":"BOARD-A","line":"BENCH 640x480 RAW8 fps=60.2 min=7.9ms avg=13.6ms p50=13.4ms p90=14.5ms p99=15.4ms max=16.0ms sram=180/512KB"}"#,
        r#"{"ts_ms":40000,"seq":4,"port":"/dev/ttyACM0","serial":"BOARD-A","line":"BENCH 640x480 RAW8 fps=59.8 min=8.0ms avg=13.9ms p50=13.7ms p90=14.8ms p99=15.7ms max=16.4ms sram=220/512KB"}"#,
        r#"{"ts_ms":50000,"seq":5,"port":"/dev/ttyACM0","serial":"BOARD-A","line":"BENCH 640x480 RAW8 fps=60.1 min=8.0ms avg=13.7ms p50=13.5ms p90=14.7ms p99=15.6ms max=16.1ms sram=260/512KB"}"#,
    ]
    .join("\n");
    fs::write(dir.0.join("board-a.jsonl"), board_a_lines).unwrap();

    // Board B: steady healthy 2-sample stream.
    let board_b_lines = [
        r#"{"ts_ms":15000,"seq":1,"port":"/dev/ttyACM1","serial":"BOARD-B","line":"BENCH 320x240 RAW8 fps=120.0 min=3.0ms avg=7.2ms p50=7.1ms p90=7.8ms p99=8.4ms max=9.0ms"}"#,
        r#"{"ts_ms":45000,"seq":2,"port":"/dev/ttyACM1","serial":"BOARD-B","line":"BENCH 320x240 RAW8 fps=121.0 min=3.1ms avg=7.0ms p50=6.9ms p90=7.5ms p99=8.1ms max=8.8ms"}"#,
    ]
    .join("\n");
    fs::write(dir.0.join("board-b.jsonl"), board_b_lines).unwrap();

    let server =
        FleetWebServer::start_loopback(0, FleetTelemetry::new(), 10_000, None).expect("start");
    let addr = server.local_addr();

    // Connect an SSE client before loading the capture directory so we verify the live push!
    let mut sse_stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect sse");
    sse_stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    sse_stream
        .write_all(b"GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    sse_stream.flush().unwrap();
    let mut reader = BufReader::new(sse_stream);
    let mut hline = String::new();
    loop {
        hline.clear();
        reader.read_line(&mut hline).unwrap();
        if hline == "\r\n" || hline == "\n" {
            break;
        }
    }
    let ev1 = read_sse_event(&mut reader);
    assert!(ev1.contains("id: 1\n"));
    assert!(ev1.contains("\"boards\":[]"));

    // Load the multi-board capture directory directly into the live server.
    let ingest = server.load_capture_dir(&dir.0).expect("load capture dir");
    assert_eq!(ingest.files.len(), 2);
    assert_eq!(ingest.fleet.len(), 2);
    assert_eq!(server.event_generation(), 2);

    // Connected SSE client immediately receives both boards + populated history sparkline rings!
    let ev2 = read_sse_event(&mut reader);
    assert!(ev2.contains("id: 2\n"));
    assert!(ev2.contains("\"id\":\"BOARD-A\""));
    assert!(ev2.contains("\"id\":\"BOARD-B\""));
    assert!(ev2.contains("\"history\":{\"fps\":[59.5,60.0,60.2,59.8,60.1]"));
    assert!(ev2.contains("\"history\":{\"fps\":[120.0,121.0]"));
    assert!(!ev2.contains("\"min\""));
    assert!(!ev2.contains("min_us"));

    // /api/anomalies detects the replayed SRAM leak on BOARD-A.
    let anom = http_get(
        addr,
        "GET /api/anomalies HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(anom.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(anom.contains("\"kind\":\"sram_leak\""));
    assert!(anom.contains("\"device_id\":\"BOARD-A\""));

    // Live exports serve both boards and strictly omit min.
    let md = http_get(
        addr,
        "GET /api/export/md HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(md.contains("| BOARD-A |"));
    assert!(md.contains("| BOARD-B |"));
    assert!(!md.contains("MINms"));

    let csv = http_get(
        addr,
        "GET /api/export/csv HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(csv.contains("BOARD-A,"));
    assert!(csv.contains("BOARD-B,"));
    assert!(!csv.contains("min_us"));

    let rep = http_get(
        addr,
        "GET /api/export/report.html HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(rep.contains("BOARD-A"));
    assert!(rep.contains("BOARD-B"));
    assert!(!rep.contains("min_us"));

    // /api/diff & /api/diff.md return 404 before a baseline is installed.
    let diff_uninit = http_get(addr, "GET /api/diff HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(diff_uninit.starts_with("HTTP/1.1 404 Not Found\r\n"));
    let diff_md_uninit = http_get(addr, "GET /api/diff.md HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(diff_md_uninit.starts_with("HTTP/1.1 404 Not Found\r\n"));

    // Snapshot dir export BEFORE baseline: writes 4 files, omits diff.md and min.
    let snap_no_base = dir.0.join("snap_no_base");
    let snap1 = server
        .write_snapshot_dir(&snap_no_base)
        .expect("write snapshot without baseline");
    assert_eq!(
        snap1.report_html.path,
        snap_no_base.join(SNAPSHOT_REPORT_HTML)
    );
    assert_eq!(
        snap1.scorecard_md.path,
        snap_no_base.join(SNAPSHOT_SCORECARD_MD)
    );
    assert_eq!(snap1.fleet_csv.path, snap_no_base.join(SNAPSHOT_FLEET_CSV));
    assert_eq!(
        snap1.anomalies_json.path,
        snap_no_base.join(SNAPSHOT_ANOMALIES_JSON)
    );
    assert!(snap1.diff_md.is_none());
    assert!(!snap_no_base.join(SNAPSHOT_DIFF_MD).exists());
    assert!(snap1.total_bytes() > 0);
    let s1_html = fs::read_to_string(&snap1.report_html.path).unwrap();
    let s1_md = fs::read_to_string(&snap1.scorecard_md.path).unwrap();
    let s1_csv = fs::read_to_string(&snap1.fleet_csv.path).unwrap();
    let s1_anom = fs::read_to_string(&snap1.anomalies_json.path).unwrap();
    assert!(s1_html.contains("BOARD-A") && !s1_html.contains("min_us"));
    assert!(s1_md.contains("| BOARD-A |") && !s1_md.contains("MINms"));
    assert!(s1_csv.contains("BOARD-A,") && !s1_csv.contains("min_us"));
    assert!(s1_anom.contains("\"kind\":\"sram_leak\""));

    // Install a baseline fleet -> /api/diff (JSON) and /api/diff.md (Markdown) serve live deltas.
    let mut base_fleet = FleetTelemetry::new();
    base_fleet.ingest(
        "BOARD-A",
        10_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 500,
            avg_us: 16_000,
            p50_us: 15_800,
            p90_us: 16_800,
            p99_us: 17_600,
            max_us: 18_200,
            ..DeviceStats::EMPTY
        }),
    );
    server.set_baseline(base_fleet);

    // Snapshot dir export AFTER baseline: writes all 5 files including diff.md, omits min.
    let snap_with_base = dir.0.join("snap_with_base");
    let snap2 = server
        .write_snapshot_dir(&snap_with_base)
        .expect("write snapshot with baseline");
    let diff_file = snap2.diff_md.as_ref().expect("diff.md present");
    assert_eq!(diff_file.path, snap_with_base.join(SNAPSHOT_DIFF_MD));
    assert!(snap2.total_bytes() > snap1.total_bytes());
    let s2_diff = fs::read_to_string(&diff_file.path).unwrap();
    assert!(s2_diff.contains("| BOARD-A | IMPROVED | 60.1 (+10.1) |"));
    assert!(s2_diff.contains("| BOARD-B | ADDED |"));
    assert!(!s2_diff.contains("MINms"));
    assert!(!s2_diff.contains("min_us"));

    let diff_json = http_get(addr, "GET /api/diff HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(diff_json.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(diff_json.contains("\"device_id\":\"BOARD-A\",\"status\":\"IMPROVED\""));
    assert!(diff_json.contains("\"fps_x10\":{\"baseline\":500,\"candidate\":601,\"delta\":101}"));
    assert!(diff_json.contains("\"device_id\":\"BOARD-B\",\"status\":\"ADDED\""));
    assert!(!diff_json.contains("\"min\""));
    assert!(!diff_json.contains("min_us"));

    let diff_md = http_get(addr, "GET /api/diff.md HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(
        diff_md.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/markdown; charset=utf-8\r\n")
    );
    assert!(diff_md.contains("| BOARD-A | IMPROVED | 60.1 (+10.1) |"));
    assert!(diff_md.contains("| BOARD-B | ADDED |"));
    assert!(!diff_md.contains("MINms"));

    let diff_bad_method = http_get(addr, "POST /api/diff HTTP/1.1\r\n\r\n");
    assert!(diff_bad_method.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));

    // Fail-closed rejection of path traversal, regular-file out_dir, and symlinks.
    assert!(matches!(
        server.load_capture_dir(dir.0.join("../escape")),
        Err(FleetLogError::Io(_))
    ));
    assert!(matches!(
        server.write_snapshot_dir(dir.0.join("../escape_snap")),
        Err(FleetLogError::Io(_))
    ));
    let reg_file = dir.0.join("not_a_dir.txt");
    fs::write(&reg_file, b"plain").unwrap();
    assert!(matches!(
        server.write_snapshot_dir(&reg_file),
        Err(FleetLogError::Io(_))
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let real_dir = dir.0.join("real_out");
        fs::create_dir_all(&real_dir).unwrap();
        let sym_dir = dir.0.join("sym_out");
        symlink(&real_dir, &sym_dir).unwrap();
        assert!(matches!(
            server.write_snapshot_dir(&sym_dir),
            Err(FleetLogError::Io(_))
        ));

        let trap_dir = dir.0.join("trap_out");
        fs::create_dir_all(&trap_dir).unwrap();
        let victim = dir.0.join("victim.html");
        fs::write(&victim, b"keep").unwrap();
        symlink(&victim, trap_dir.join(SNAPSHOT_REPORT_HTML)).unwrap();
        assert!(matches!(
            server.write_snapshot_dir(&trap_dir),
            Err(FleetLogError::Io(_))
        ));
        assert_eq!(fs::read(&victim).unwrap(), b"keep");
    }

    server.shutdown();
    drop(reader);
}
