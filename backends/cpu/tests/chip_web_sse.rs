//! Tests for real-time web UI JSON (`FleetTelemetry::to_web_status_json`) and Server-Sent Events
//! (`FleetTelemetry::to_sse_frame` / `to_sse_frame_named`).

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use daedalus_cpu::chip::{
    DeviceStats, FlowMetrics, PoseMetrics, StageId, StageTimeline, StreamInfo, SystemMetrics,
};
use daedalus_cpu::param_host::{
    AlertThresholds, ChipWireFrame, DEFAULT_SSE_EVENT, DEFAULT_SSE_RETRY_MS, FleetLogError,
    FleetTelemetry, MAX_LIVE_WEB_APP_BYTES, MAX_WEB_BUNDLE_BYTES, TELEMETRY_HISTORY_CAP,
    WEB_BUNDLE_APP_CSS, WEB_BUNDLE_APP_JS, WEB_BUNDLE_INDEX_HTML, render_live_web_app_html,
};

#[test]
fn fleet_to_web_status_json_and_sse_frame_include_live_metrics_pose_stages_flow_and_alert_badges() {
    let mut fleet = FleetTelemetry::new();

    // Board 1: healthy online board with full stats, system, stream, stage timeline, pose, flow.
    let stats_a = DeviceStats {
        fps_x10: 600,
        avg_us: 14_100,
        p50_us: 13_900,
        p90_us: 15_000,
        p99_us: 15_600,
        max_us: 16_000,
        heap_used_bytes: 180 * 1024,
        heap_free_bytes: 332 * 1024,
        uptime_s: 120,
        frame_count: 7_200,
        drop_count: 0,
        temp_c_x10: 415,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let sys_a = SystemMetrics {
        core_permille: [450, 400, 0, 0],
        core_count: 2,
        sram_used_kb: 180,
        sram_total_kb: 512,
        psram_used_kb: 1024,
        psram_total_kb: 8192,
        chip_temp_c_x10: 415,
        sensor_temp_c_x10: DeviceStats::TEMP_NA,
    };
    let stream_a = StreamInfo {
        width: 640,
        height: 480,
        fourcc: *b"RGB5",
        detected_count: 2,
        ..StreamInfo::EMPTY
    };
    let stages_a = StageTimeline::EMPTY
        .with_stage(StageId::Csi, 1_200)
        .with_stage(StageId::Isp, 2_400)
        .with_stage(StageId::Detect, 8_600)
        .with_stage(StageId::Overlay, 800);
    let pose_a = PoseMetrics {
        tag_id: 7,
        tag_count: 2,
        flags: PoseMetrics::FLAG_LOCKED | PoseMetrics::FLAG_MULTI_TAG,
        tx_mm: -120,
        ty_mm: 45,
        tz_mm: 1_420,
        roll_cdeg: -250,
        pitch_cdeg: 510,
        yaw_cdeg: 17_950,
        reproj_err_x100: 18,
        solve_us: 850,
    };
    let flow_a = FlowMetrics {
        corners_found: 96,
        tracks_ok: 80,
        inliers: 76,
        blobs_found: 2,
        ego_dx_q4: -16,
        ego_dy_q4: 8,
        mad_q4: 6,
        detect_us: 400,
        track_us: 600,
        flags: FlowMetrics::FLAG_FLOW_VALID | FlowMetrics::FLAG_RANSAC_OK,
    };

    fleet.ingest("cam-a", 5_000, ChipWireFrame::DeviceStats(stats_a));
    fleet.ingest("cam-a", 5_000, ChipWireFrame::SystemMetrics(sys_a));
    fleet.ingest("cam-a", 5_000, ChipWireFrame::StreamInfo(stream_a));
    fleet.ingest("cam-a", 5_000, ChipWireFrame::StageTimeline(stages_a));
    fleet.ingest("cam-a", 5_000, ChipWireFrame::PoseMetrics(pose_a));
    fleet.ingest("cam-a", 5_000, ChipWireFrame::FlowMetrics(flow_a));

    // Board 2: hot & slow board triggering CRIT + WARN alert badges, with special chars in ID.
    let stats_b = DeviceStats {
        fps_x10: 150,
        avg_us: 62_000,
        p50_us: 60_000,
        p90_us: 70_000,
        p99_us: 85_000,
        max_us: 92_000,
        heap_used_bytes: 210 * 1024,
        heap_free_bytes: 100 * 1024,
        uptime_s: 30,
        frame_count: 450,
        drop_count: 10,
        temp_c_x10: 845,
        cpu_mhz: 240,
        active_cores: 1,
    };
    fleet.ingest("cam-\"b\"\n", 4_900, ChipWireFrame::DeviceStats(stats_b));

    let thresholds = AlertThresholds {
        warn_chip_temp_c_x10: Some(700),
        max_chip_temp_c_x10: Some(800),
        warn_min_fps_x10: Some(300),
        min_fps_x10: Some(200),
        warn_p99_us: Some(40_000),
        max_p99_us: Some(80_000),
        ..AlertThresholds::default()
    };

    // 1. Compact single-line web status JSON.
    let json = fleet.to_web_status_json(5_100, 2_000, Some(&thresholds));
    assert!(!json.contains('\n'), "web JSON must be single-line for SSE");
    assert!(!json.contains('\r'));
    assert!(json.contains("\"schema_version\":1,\"now_ms\":5100,\"stale_after_ms\":2000"));
    assert!(json.contains(
        "\"summary\":{\"total\":2,\"online\":2,\"stale\":0,\"healthy\":1,\"warn\":0,\"crit\":1}"
    ));

    // Strictly AVG/P50/P90/P99/MAX, never min.
    assert!(json.contains(
        "\"latency_us\":{\"avg\":14100,\"p50\":13900,\"p90\":15000,\"p99\":15600,\"max\":16000}"
    ));
    assert!(!json.contains("min_us"));
    assert!(!json.contains("\"min\""));

    // Live board-a sections.
    assert!(json.contains("\"fps\":60.0"));
    assert!(json.contains("\"cpu_pct\":42.5"));
    assert!(json.contains("\"temp_c\":41.5"));
    assert!(json.contains("\"sram_kb\":{\"used\":180,\"total\":512}"));
    assert!(json.contains("\"psram_kb\":{\"used\":1024,\"total\":8192}"));
    assert!(json.contains("\"stream\":{\"width\":640,\"height\":480,\"fourcc\":\"RGB5\"}"));
    assert!(
        json.contains("\"stages\":{\"total_us\":13000,\"items\":[{\"name\":\"csi\",\"us\":1200")
    );
    assert!(json.contains(
        "\"pose\":{\"tag_id\":7,\"tag_count\":2,\"status\":\"MULTI\",\"locked\":true,\"tx_mm\":-120"
    ));
    assert!(json.contains("\"flow\":{\"corners\":96,\"tracks_ok\":80,\"inliers\":76,\"blobs\":2"));

    // Board-b JSON escaping & alert badges.
    assert!(json.contains("\"id\":\"cam-\\\"b\\\"\\n\""));
    assert!(json.contains("\"level\":\"CRIT\""));
    assert!(json.contains("\"rule\":\"chip_temp\""));
    assert!(json.contains("\"rule\":\"min_fps\""));
    assert!(json.contains("\"rule\":\"max_p99\""));

    // 2. Default SSE frame formatting (RFC 8895 / WHATWG).
    let sse = fleet.to_sse_frame(42, 5_100, 2_000, Some(&thresholds));
    assert!(sse.ends_with("\n\n"));
    let lines: Vec<&str> = sse.strip_suffix("\n\n").unwrap().split('\n').collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0], "id: 42");
    assert_eq!(lines[1], format!("event: {DEFAULT_SSE_EVENT}"));
    assert_eq!(lines[2], format!("retry: {DEFAULT_SSE_RETRY_MS}"));
    assert_eq!(lines[3], format!("data: {json}"));

    // 3. Custom SSE frame sanitizes CR/LF event injection & handles None thresholds (stale=CRIT).
    let sse_custom =
        fleet.to_sse_frame_named("live\r\nInjected: bad", 99, None, 10_000, 2_000, None);
    assert!(sse_custom.ends_with("\n\n"));
    let clines: Vec<&str> = sse_custom
        .strip_suffix("\n\n")
        .unwrap()
        .split('\n')
        .collect();
    assert_eq!(clines.len(), 3); // no retry line
    assert_eq!(clines[0], "id: 99");
    assert_eq!(clines[1], "event: liveInjected: bad");
    assert!(clines[2].starts_with("data: {"));
    assert!(clines[2].contains("\"rule\":\"stale_device\""));
    assert!(clines[2].contains(
        "\"summary\":{\"total\":2,\"online\":0,\"stale\":2,\"healthy\":0,\"warn\":0,\"crit\":2}"
    ));
}

#[test]
fn render_live_web_app_html_is_under_16kib_zero_cdn_sse_wired_xss_safe_and_omits_min() {
    let html = render_live_web_app_html("/api/fleet/events");
    assert_eq!(
        html,
        FleetTelemetry::render_live_web_app_html("/api/fleet/events")
    );

    // Compact size budget (< 16 KiB for embedded flash bundles).
    assert!(
        html.len() < MAX_LIVE_WEB_APP_BYTES,
        "live web app exceeded 16 KiB budget: {} bytes",
        html.len()
    );
    assert!(html.starts_with("<!DOCTYPE html>"));
    assert!(html.ends_with("</html>"));

    // Zero external CDNs or network imports.
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));
    assert!(!html.contains("cdn."));

    // Native EventSource wiring & all live panels present.
    assert!(html.contains("new EventSource(EP)"));
    assert!(html.contains("EP=\"/api/fleet/events\""));
    assert!(html.contains("fleet_status"));
    assert!(html.contains("['AVG',l.avg"));
    assert!(html.contains("['P50',l.p50"));
    assert!(html.contains("['P90',l.p90"));
    assert!(html.contains("['P99',l.p99"));
    assert!(html.contains("['MAX',l.max"));
    assert!(html.contains("STAGES"));
    assert!(html.contains("POSE"));
    assert!(html.contains("DISP"));
    assert!(html.contains("FLOW"));
    assert!(html.contains("href=\"/metrics\""));
    assert!(html.contains("href=\"/api/anomalies\""));
    assert!(html.contains("href=\"/api/export/md\""));
    assert!(html.contains("href=\"/api/export/csv\""));
    assert!(html.contains("href=\"/api/export/report.html\""));
    assert!(html.contains("pollAnom"));
    assert!(html.contains("id=\"diffb\""));
    assert!(html.contains("id=\"diffd\""));
    assert!(html.contains("pollDiff"));
    assert!(html.contains("/api/diff"));
    assert!(html.contains("/api/diff.md"));
    assert!(html.contains("/api/param?id="));
    assert!(html.contains("id=\"psend\""));
    assert!(html.contains("sparkCard"));
    assert!(html.contains("viewBox"));
    assert!(html.contains("polyline"));
    assert!(html.contains("b.history"));

    // Strictly no min latency anywhere and no unsafe innerHTML.
    assert!(!html.contains("min_us"));
    assert!(!html.contains("'MIN'"));
    assert!(!html.contains("\"MIN\""));
    assert!(!html.contains("innerHTML"));

    // Script-breakout / XSS neutralization on untrusted sse_endpoint.
    let hostile = render_live_web_app_html("/ev</script><script>alert(1)</script>");
    assert!(!hostile.contains("</script><script>"));
    assert!(hostile.contains("\\u003c/script\\u003e"));

    // Empty endpoint falls back safely to "/events".
    let fallback = render_live_web_app_html("");
    assert!(fallback.contains("EP=\"/events\""));

    // Syntax-check extracted inline <script> with node --check when node is available.
    if let (Some(start), Some(end)) = (html.find("<script>"), html.rfind("</script>")) {
        let inline_js = &html[start + "<script>".len()..end];
        let tmp_dir = BundleDirGuard::new("inline_js");
        let js_path = tmp_dir.0.join("inline.js");
        fs::write(&js_path, inline_js).unwrap();
        if let Ok(status) = Command::new("node").arg("--check").arg(&js_path).status() {
            assert!(
                status.success(),
                "node --check failed on render_live_web_app_html inline <script>"
            );
        }
    }
}

struct BundleDirGuard(PathBuf);
impl BundleDirGuard {
    fn new(tag: &str) -> Self {
        static CTR: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "daedalus_web_bundle_{}_{}_{}",
            tag,
            std::process::id(),
            CTR.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for BundleDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn write_web_bundle_assets_exports_under_16kib_valid_js_and_rejects_symlinks_and_traversal() {
    let root = BundleDirGuard::new("assets");
    let out_dir = root.0.join("bundle");

    let rep1 = FleetTelemetry::write_web_bundle_assets(&out_dir).expect("write web bundle");
    assert_eq!(rep1.out_dir, out_dir);
    assert_eq!(rep1.index_html.path, out_dir.join(WEB_BUNDLE_INDEX_HTML));
    assert_eq!(rep1.app_css.path, out_dir.join(WEB_BUNDLE_APP_CSS));
    assert_eq!(rep1.app_js.path, out_dir.join(WEB_BUNDLE_APP_JS));
    assert!(
        rep1.total_bytes() < MAX_WEB_BUNDLE_BYTES,
        "web bundle exceeded 16 KiB budget: {} bytes",
        rep1.total_bytes()
    );

    let html = fs::read_to_string(&rep1.index_html.path).unwrap();
    let css = fs::read_to_string(&rep1.app_css.path).unwrap();
    let js = fs::read_to_string(&rep1.app_js.path).unwrap();
    assert_eq!(html.len(), rep1.index_html.bytes);
    assert_eq!(css.len(), rep1.app_css.bytes);
    assert_eq!(js.len(), rep1.app_js.bytes);

    assert!(html.contains("href=\"/assets/app.css\""));
    assert!(html.contains("src=\"/assets/app.js\""));
    assert!(html.contains("data-sse=\"/events\""));
    assert!(html.contains("data-status=\"/api/status\""));
    assert!(html.contains("href=\"/metrics\""));
    assert!(html.contains("href=\"/api/anomalies\""));
    assert!(html.contains("href=\"/api/export/md\""));
    assert!(html.contains("href=\"/api/export/csv\""));
    assert!(html.contains("href=\"/api/export/report.html\""));
    assert!(html.contains("id=\"diffb\""));
    assert!(html.contains("id=\"diffd\""));
    assert!(html.contains("id=\"psend\""));
    assert!(js.contains("new EventSource(sseEp)"));
    assert!(js.contains("pollAnom"));
    assert!(js.contains("pollDiff"));
    assert!(js.contains("/api/diff"));
    assert!(js.contains("/api/diff.md"));
    assert!(js.contains("fetch(stEp)"));
    assert!(js.contains("/api/param?id="));
    assert!(js.contains("sparkCard"));
    assert!(js.contains("viewBox"));
    assert!(js.contains("polyline"));
    assert!(js.contains("b.history"));
    assert!(js.contains("['AVG',l.avg"));
    assert!(js.contains("['MAX',l.max"));

    // Zero CDNs, zero min, zero innerHTML across all three files.
    for blob in [&html, &css, &js] {
        assert!(!blob.contains("http://"));
        assert!(!blob.contains("https://"));
        assert!(!blob.contains("min_us"));
        assert!(!blob.contains("'MIN'"));
        assert!(!blob.contains("innerHTML"));
    }

    // Syntax-check app.js with node --check when node is available on host.
    if let Ok(status) = Command::new("node")
        .arg("--check")
        .arg(&rep1.app_js.path)
        .status()
    {
        assert!(status.success(), "node --check failed on exported app.js");
    }

    // Byte-for-byte deterministic across repeated invocations.
    let rep2 = FleetTelemetry::write_web_bundle_assets(&out_dir).expect("re-write web bundle");
    assert_eq!(rep1, rep2);

    // Custom endpoints are HTML-attribute escaped.
    let custom_dir = root.0.join("custom");
    let crep = FleetTelemetry::write_web_bundle_assets_with_endpoints(
        &custom_dir,
        "/ev?a=1&b=\"x\"",
        "/st/<bad>",
    )
    .expect("custom endpoints");
    let chtml = fs::read_to_string(&crep.index_html.path).unwrap();
    assert!(chtml.contains("data-sse=\"/ev?a=1&amp;b=&quot;x&quot;\""));
    assert!(chtml.contains("data-status=\"/st/&lt;bad&gt;\""));

    // Fail-closed rejection of traversal, regular file out_dir, and symlinks.
    assert!(matches!(
        FleetTelemetry::write_web_bundle_assets(root.0.join("a/../escape")),
        Err(FleetLogError::Io(_))
    ));
    let reg = root.0.join("plain_file");
    fs::write(&reg, "x").unwrap();
    assert!(matches!(
        FleetTelemetry::write_web_bundle_assets(&reg),
        Err(FleetLogError::Io(_))
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let sym_dir = root.0.join("sym_dir");
        symlink(&out_dir, &sym_dir).unwrap();
        assert!(matches!(
            FleetTelemetry::write_web_bundle_assets(&sym_dir),
            Err(FleetLogError::Io(_))
        ));
        assert!(matches!(
            FleetTelemetry::write_web_bundle_assets(sym_dir.join("child")),
            Err(FleetLogError::Io(_))
        ));

        let poisoned = BundleDirGuard::new("poisoned");
        let outside = root.0.join("outside.js");
        fs::write(&outside, "keep").unwrap();
        symlink(&outside, poisoned.0.join(WEB_BUNDLE_APP_JS)).unwrap();
        assert!(matches!(
            FleetTelemetry::write_web_bundle_assets(&poisoned.0),
            Err(FleetLogError::Io(_))
        ));
        assert_eq!(fs::read_to_string(&outside).unwrap(), "keep");
    }
}

#[test]
fn fleet_telemetry_retains_bounded_60_sample_history_ring_in_web_json_without_min() {
    let mut fleet = FleetTelemetry::new();
    for i in 0..(TELEMETRY_HISTORY_CAP + 15) {
        let idx = i as u32;
        fleet.ingest(
            "cam-hist",
            1_000 + u64::from(idx) * 100,
            ChipWireFrame::DeviceStats(DeviceStats {
                fps_x10: 500 + idx,
                avg_us: 10_000 + idx * 10,
                p50_us: 9_900 + idx * 10,
                p90_us: 10_500 + idx * 10,
                p99_us: 12_000 + idx * 20,
                max_us: 13_000 + idx * 20,
                ..DeviceStats::EMPTY
            }),
        );
    }

    let rec = fleet.device("cam-hist").expect("device present");
    assert_eq!(rec.history.len(), TELEMETRY_HISTORY_CAP);
    // Oldest 15 samples evicted -> first retained is idx=15, last is idx=74.
    assert_eq!(rec.history.front().unwrap().fps_x10, 515);
    assert_eq!(rec.history.front().unwrap().avg_us, 10_150);
    assert_eq!(rec.history.front().unwrap().p99_us, 12_300);
    assert_eq!(rec.history.back().unwrap().fps_x10, 574);
    assert_eq!(rec.history.back().unwrap().avg_us, 10_740);
    assert_eq!(rec.history.back().unwrap().p99_us, 13_480);

    let json = fleet.to_web_status_json(9_000, 5_000, None);
    assert!(json.contains("\"history\":{\"fps\":[51.5,"));
    assert!(json.contains(",57.4],\"avg_us\":[10150,"));
    assert!(json.contains(",10740],\"p99_us\":[12300,"));
    assert!(json.contains(",13480]}"));
    assert!(!json.contains("\"min\""));
    assert!(!json.contains("min_us"));
}
