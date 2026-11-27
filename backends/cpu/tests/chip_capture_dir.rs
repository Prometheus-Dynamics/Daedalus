//! End-to-end and fail-closed security tests for `FleetLog::ingest_fleet_capture_dir`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use daedalus_cpu::param_host::{AnomalyKind, FLEET_CAPTURE_SUMMARY_FILE, FleetLog, FleetLogError};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "daedalus_capture_dir_{}_{}_{}",
            label,
            std::process::id(),
            n
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp capture dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn ingest_fleet_capture_dir_merges_multi_board_capture_into_log_fleet_anomalies_timeline_and_bench()
{
    let dir = TempDirGuard::new("multi");

    let summary_json = r#"{
  "schema": "fleet-capture-summary.v1",
  "started_at_ms": 1700000000000,
  "duration_ms": 10000,
  "boards": [
    {"serial": "SER-A", "port": "/dev/ttyACM2", "file": "SER-A.jsonl", "lines": 3, "reconnects": 0, "resets": 0},
    {"serial": "SER-B", "port": "/dev/ttyACM3", "file": "SER-B.jsonl", "lines": 4, "reconnects": 0, "resets": 0},
    {"serial": "SER-C", "port": "/dev/ttyACM4", "file": "SER-C.jsonl", "lines": 2, "reconnects": 0, "resets": 0}
  ]
}"#;
    fs::write(dir.path().join(FLEET_CAPTURE_SUMMARY_FILE), summary_json).expect("write summary");

    let ser_a = concat!(
        "{\"ts_ms\":2000,\"seq\":1,\"port\":\"/dev/ttyACM2\",\"serial\":\"SER-A\",\"line\":\"boot banner ok\"}\n",
        "{\"ts_ms\":2500,\"seq\":2,\"port\":\"/dev/ttyACM2\",\"serial\":\"SER-A\",\"line\":\"BENCH 640x480 fps=60.0 min_us=900 avg_us=14200 p50_us=14000 p90_us=15100 p99_us=15800 max_us=16200 cpu=42.5% temp=41.0C sram=180/512K csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:0.8\"}\n",
        "{\"ts_ms\":4000,\"seq\":3,\"port\":\"/dev/ttyACM2\",\"serial\":\"SER-A\",\"line\":\"BENCH 640x480 fps=60.1 min_us=910 avg_us=14100 p50_us=13900 p90_us=15000 p99_us=15600 max_us=16000 cpu=42.0% temp=41.2C sram=180/512K csi:1.2 isp:2.4 det:8.5 ovl:0.8 com:0.4 vs:0.8\"}\n",
    );
    fs::write(dir.path().join("SER-A.jsonl"), ser_a).expect("write SER-A");

    // Board B has interleaved timestamps and a sharp latency spike at ts=4500 to trigger AnomalyReport.
    let ser_b = concat!(
        "{\"ts_ms\":1500,\"seq\":1,\"port\":\"/dev/ttyACM3\",\"serial\":\"SER-B\",\"line\":\"BENCH 320x240 fps=46.9 min_us=500 avg_us=18000 p50_us=17800 p90_us=19000 p99_us=20000 max_us=21000 cpu=55.0% temp=44.5C sram=210/512K\"}\n",
        "{\"ts_ms\":3000,\"seq\":2,\"port\":\"/dev/ttyACM3\",\"serial\":\"SER-B\",\"line\":\"BENCH 320x240 fps=46.8 min_us=510 avg_us=18100 p50_us=17900 p90_us=19200 p99_us=20200 max_us=21200 cpu=55.2% temp=45.0C sram=210/512K\"}\n",
        "{\"ts_ms\":3500,\"seq\":3,\"port\":\"/dev/ttyACM3\",\"serial\":\"SER-B\",\"line\":\"BENCH 320x240 fps=46.7 min_us=505 avg_us=18200 p50_us=18000 p90_us=19300 p99_us=20400 max_us=21500 cpu=55.5% temp=45.5C sram=210/512K\"}\n",
        "{\"ts_ms\":4500,\"seq\":4,\"port\":\"/dev/ttyACM3\",\"serial\":\"SER-B\",\"line\":\"BENCH 320x240 fps=15.0 min_us=400 avg_us=62000 p50_us=60000 p90_us=72000 p99_us=85000 max_us=92000 cpu=89.0% temp=84.5C sram=212/512K\"}\n",
    );
    fs::write(dir.path().join("SER-B.jsonl"), ser_b).expect("write SER-B");

    let ser_c = concat!(
        "{\"ts_ms\":1000,\"seq\":1,\"port\":\"/dev/ttyACM4\",\"serial\":\"SER-C\",\"line\":\"BENCH 160x120 fps=24.6 avg_us=38500 p50_us=38000 p90_us=39500 p99_us=40200 max_us=41000 cpu=31.0% temp=39.0C sram=120/400K\"}\n",
        "{\"ts_ms\":3800,\"seq\":2,\"port\":\"/dev/ttyACM4\",\"serial\":\"SER-C\",\"line\":\"BENCH 160x120 fps=24.7 avg_us=38200 p50_us=37900 p90_us=39200 p99_us=40000 max_us=40800 cpu=30.8% temp=39.2C sram=120/400K\"}\n",
    );
    fs::write(dir.path().join("SER-C.jsonl"), ser_c).expect("write SER-C");

    let ingest = FleetLog::ingest_fleet_capture_dir(dir.path()).expect("ingest capture dir");

    // 1. Summary metadata.
    let summary = ingest.summary.as_ref().expect("parsed summary");
    assert_eq!(summary.schema.as_deref(), Some("fleet-capture-summary.v1"));
    assert_eq!(summary.started_ms, Some(1_700_000_000_000));
    assert_eq!(summary.duration_ms, Some(10_000));
    assert_eq!(summary.boards.len(), 3);
    assert_eq!(summary.boards[0].serial, "SER-A");
    assert_eq!(summary.boards[1].file, "SER-B.jsonl");

    // 2. Deterministic per-file report.
    assert_eq!(ingest.files.len(), 3);
    assert_eq!(ingest.files[0].file_name, "SER-A.jsonl");
    assert_eq!(ingest.files[0].lines_read, 3);
    assert_eq!(ingest.files[0].telemetry_lines, 2); // boot banner skipped
    assert_eq!(ingest.files[1].file_name, "SER-B.jsonl");
    assert_eq!(ingest.files[1].lines_read, 4);
    assert_eq!(ingest.files[2].file_name, "SER-C.jsonl");
    assert_eq!(ingest.files[2].lines_read, 2);
    assert_eq!(ingest.total_lines_read, 9);
    assert_eq!(ingest.total_telemetry_lines, 8);

    // 3. Entries strictly sorted chronologically across all 3 boards.
    assert!(!ingest.entries.is_empty());
    for pair in ingest.entries.windows(2) {
        assert!(
            (pair[0].now_ms, &pair[0].device_id) <= (pair[1].now_ms, &pair[1].device_id),
            "entries out of chronological order: {:?} > {:?}",
            (pair[0].now_ms, &pair[0].device_id),
            (pair[1].now_ms, &pair[1].device_id)
        );
    }
    assert_eq!(ingest.entries.first().unwrap().now_ms, 1_000);
    assert_eq!(ingest.entries.first().unwrap().device_id, "SER-C");
    assert_eq!(ingest.latest_ts_ms(), 4_500);

    // 4. FleetTelemetry populated with all 3 boards.
    assert_eq!(ingest.fleet.len(), 3);
    assert!(
        ingest
            .fleet
            .device("SER-A")
            .unwrap()
            .stage_timeline
            .is_some()
    );
    assert_eq!(
        ingest
            .fleet
            .device("SER-A")
            .unwrap()
            .device_stats
            .unwrap()
            .avg_us,
        14_100
    );
    assert_eq!(
        ingest
            .fleet
            .device("SER-B")
            .unwrap()
            .device_stats
            .unwrap()
            .max_us,
        92_000
    );

    // 5. AnomalyReport caught the SER-B spike / FPS drop / thermal event.
    assert!(
        ingest
            .anomalies
            .events
            .iter()
            .any(|e| e.device_id == "SER-B"
                && matches!(
                    e.kind,
                    AnomalyKind::P99LatencySpike
                        | AnomalyKind::FpsDrop
                        | AnomalyKind::ThermalThrottle
                )),
        "expected SER-B anomaly, got: {:?}",
        ingest.anomalies.events
    );

    // 6. One-call HTML timeline, fleet-bench JSON (strictly omitting min), and HTML status report.
    let timeline_html = ingest.export_html_timeline().expect("export html timeline");
    assert!(timeline_html.contains("SER-A"));
    assert!(timeline_html.contains("SER-B"));
    assert!(timeline_html.contains("SER-C"));
    assert!(timeline_html.contains("<svg"));

    let bench_json = ingest.to_fleet_bench_json();
    assert!(bench_json.contains("SER-A"));
    assert!(bench_json.contains("SER-B"));
    assert!(bench_json.contains("SER-C"));
    assert!(bench_json.contains(
        "\"latency_us\":{\"avg\":14100,\"p50\":13900,\"p90\":15000,\"p99\":15600,\"max\":16000}"
    ));
    assert!(!bench_json.contains("min_us"));
    assert!(!bench_json.contains("\"min\""));

    let status_html = ingest.render_html_report(ingest.latest_ts_ms(), 10_000);
    assert!(status_html.contains("STAGE BREAKDOWN"));
    assert!(status_html.contains("SER-A"));
}

#[test]
fn ingest_fleet_capture_dir_rejects_traversal_missing_refs_and_symlinks() {
    // 1. Path traversal in fleet-capture-summary.json must fail closed.
    let trav = TempDirGuard::new("traversal");
    fs::write(
        trav.path().join("ok.jsonl"),
        "{\"ts_ms\":100,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"B0\",\"line\":\"BENCH fps=30.0 avg_us=33000\"}\n",
    )
    .unwrap();
    fs::write(
        trav.path().join(FLEET_CAPTURE_SUMMARY_FILE),
        r#"{"boards":[{"serial":"EVIL","file":"../escape.jsonl"}]}"#,
    )
    .unwrap();
    assert!(matches!(
        FleetLog::ingest_fleet_capture_dir(trav.path()),
        Err(FleetLogError::Io(_))
    ));

    // 2. Nested path separator in summary file reference must fail closed.
    let nested = TempDirGuard::new("nested");
    fs::write(
        nested.path().join("ok.jsonl"),
        "{\"ts_ms\":100,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"B0\",\"line\":\"BENCH fps=30.0 avg_us=33000\"}\n",
    )
    .unwrap();
    fs::write(
        nested.path().join(FLEET_CAPTURE_SUMMARY_FILE),
        r#"{"boards":[{"serial":"EVIL","file":"sub/ok.jsonl"}]}"#,
    )
    .unwrap();
    assert!(matches!(
        FleetLog::ingest_fleet_capture_dir(nested.path()),
        Err(FleetLogError::Io(_))
    ));

    // 3. Empty capture directory (no *.jsonl) must fail closed.
    let empty = TempDirGuard::new("empty");
    assert!(matches!(
        FleetLog::ingest_fleet_capture_dir(empty.path()),
        Err(FleetLogError::Io(_))
    ));

    // 4. Malformed summary JSON must fail closed.
    let bad_json = TempDirGuard::new("bad_json");
    fs::write(bad_json.path().join("ok.jsonl"), "").unwrap();
    fs::write(bad_json.path().join(FLEET_CAPTURE_SUMMARY_FILE), "{broken").unwrap();
    assert!(matches!(
        FleetLog::ingest_fleet_capture_dir(bad_json.path()),
        Err(FleetLogError::Parse { .. })
    ));

    // 5. Unix symlink rejection: symlinked *.jsonl, symlinked summary, and symlinked root dir.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let outside = TempDirGuard::new("outside");
        let outside_file = outside.path().join("secret.jsonl");
        fs::write(
            &outside_file,
            "{\"ts_ms\":100,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"S\",\"line\":\"BENCH fps=30.0 avg_us=33000\"}\n",
        )
        .unwrap();

        // Symlinked *.jsonl inside capture dir.
        let sym_jsonl = TempDirGuard::new("sym_jsonl");
        symlink(&outside_file, sym_jsonl.path().join("linked.jsonl")).unwrap();
        assert!(matches!(
            FleetLog::ingest_fleet_capture_dir(sym_jsonl.path()),
            Err(FleetLogError::Io(_))
        ));

        // Symlinked fleet-capture-summary.json inside capture dir.
        let outside_sum = outside.path().join(FLEET_CAPTURE_SUMMARY_FILE);
        fs::write(&outside_sum, r#"{"boards":[]}"#).unwrap();
        let sym_sum = TempDirGuard::new("sym_sum");
        fs::write(
            sym_sum.path().join("ok.jsonl"),
            "{\"ts_ms\":100,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"B0\",\"line\":\"BENCH fps=30.0 avg_us=33000\"}\n",
        )
        .unwrap();
        symlink(
            &outside_sum,
            sym_sum.path().join(FLEET_CAPTURE_SUMMARY_FILE),
        )
        .unwrap();
        assert!(matches!(
            FleetLog::ingest_fleet_capture_dir(sym_sum.path()),
            Err(FleetLogError::Io(_))
        ));

        // Symlinked capture root directory.
        let sym_root_parent = TempDirGuard::new("sym_root_parent");
        let sym_root = sym_root_parent.path().join("link_dir");
        symlink(outside.path(), &sym_root).unwrap();
        assert!(matches!(
            FleetLog::ingest_fleet_capture_dir(&sym_root),
            Err(FleetLogError::Io(_))
        ));
    }
}
