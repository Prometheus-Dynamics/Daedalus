//! End-to-end host tests for `FleetLog::ingest_serial_jsonl`, `parse_serial_jsonl_line`, and
//! `parse_telemetry_line` proving live serial capture JSONL (`{ts_ms, seq, port, serial, line}`)
//! flows straight into `FleetTelemetry`, `FleetLog::detect_anomalies`,
//! `FleetLog::export_html_timeline`, and `FleetBenchTable::from_fleet_telemetry().to_fleet_bench_json()`.

use std::io::Cursor;

use daedalus_cpu::chip::{ResetReason, StageId};
use daedalus_cpu::param_host::{
    AnomalyKind, ChipWireFrame, FleetBenchTable, FleetLog, FleetTelemetry, parse_serial_jsonl_line,
    parse_telemetry_line,
};

#[test]
fn parse_telemetry_line_extracts_bench_heartbeat_stages_and_ignores_min_and_chatter() {
    // Plain boot/debug chatter produces no frames (no error).
    assert!(parse_telemetry_line("I (120) boot: initializing SPI flash...").is_empty());
    assert!(parse_telemetry_line("   ").is_empty());

    // Structured BENCH line with ANSI codes, AVG/P50/P90/P99/MAX (plus a min token to ignore),
    // system metrics, camera/vision, and named stage breakdown.
    let line = "\x1b[32mBENCH\x1b[0m res=1280x720 fourcc=RAW8 tags=3 fps=60.5 min_us=9000 \
                avg_us=14200 p50_us=14000 p90_us=15100 p99_us=16000 max_us=16400 \
                c0=71.2% c1=42.5% sram=128/768K psram=2048/32768K chip_temp=43.5C \
                exp_us=8340 luma=118 csi_drops=1 underruns=0 \
                mode=TRK full_us=14200 trk_us=1800 poses=3 subpx=0.12px \
                stages=csi:1.2,isp:2.4,det:8.6,ovl:0.8,com:0.4,vs:1.0";

    let frames = parse_telemetry_line(line);
    assert_eq!(frames.len(), 6);

    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::StreamInfo(s) if s.width == 1280 && s.height == 720 && s.detected_count == 3
    )));
    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d)
            if d.fps_x10 == 605 && d.avg_us == 14_200 && d.p99_us == 16_000 && d.max_us == 16_400
    )));
    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::SystemMetrics(s)
            if s.core_count == 2
                && s.core_permille[0] == 712
                && s.core_permille[1] == 425
                && s.sram_used_kb == 128
                && s.sram_total_kb == 768
                && s.chip_temp_c_x10 == 435
    )));
    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::CameraMetrics(c)
            if c.width == 1280 && c.exposure_us == 8_340 && c.mean_luma == 118 && c.csi_drops == 1
    )));
    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::VisionMetrics(v)
            if v.is_trk() && v.trk_us == 1_800 && v.pose_count == 3 && v.subpx_err_x100 == 12
    )));
    assert!(frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::StageTimeline(tl)
            if tl.len() == 6
                && tl.stage_ids[0] == StageId::Csi
                && tl.stage_us[0] == 1_200
                && tl.stage_ids[2] == StageId::Detect
                && tl.stage_us[2] == 8_600
                && tl.total_us() == 14_400
    )));

    // Boot / reset heartbeat line
    let boot_frames = parse_telemetry_line(
        "HB boot=7 reset=WDT crash=1 wdt=2 slot=1 fw=1.2.3 hash=A1B2C3D4 uptime_ms=94500 power_mw=2100",
    );
    assert!(boot_frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::BootMetrics(b)
            if b.boot_count == 7
                && b.reset_reason == ResetReason::Watchdog
                && b.crash_count == 1
                && b.wdt_count == 2
                && b.active_slot == 1
                && b.firmware_hash == 0xA1B2_C3D4
                && b.uptime_ms == 94_500
    )));
    assert!(boot_frames.iter().any(|f| matches!(
        f,
        ChipWireFrame::PowerMetrics(p) if p.power_mw == 2_100
    )));
}

#[test]
fn ingest_serial_jsonl_closes_capture_to_anomalies_timeline_and_fleet_bench_json_loop() {
    let rec = parse_serial_jsonl_line(
        r#"{"ts_ms":1000,"seq":1,"port":"/dev/ttyACM0","serial":"BOARD-01","line":"hello \"world\""}"#,
    )
    .unwrap();
    assert_eq!(rec.ts_ms, 1_000);
    assert_eq!(rec.seq, 1);
    assert_eq!(rec.device_id(), "BOARD-01");
    assert_eq!(rec.line, "hello \"world\"");

    let jsonl = concat!(
        "{\"ts_ms\":10000,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"BOARD-A\",\"line\":\"booting runtime...\"}\n",
        "{\"ts_ms\":10100,\"seq\":2,\"port\":\"/dev/ttyACM0\",\"serial\":\"BOARD-A\",\"line\":\"BENCH res=1280x720 fourcc=RAW8 tags=3 fps=60.0 avg_us=14200 p50_us=14000 p90_us=15000 p99_us=15800 max_us=16200 c0=68.0% c1=41.0% sram=120/768K chip_temp=44.0C exp_us=8000 luma=120 csi_drops=0 underruns=0 mode=TRK full_us=14200 trk_us=1800 poses=3 subpx=0.11px csi_us=1200 isp_us=2400 det_us=8600 ovl_us=800 com_us=400 vs_us=1000\"}\n",
        "{\"ts_ms\":20100,\"seq\":3,\"port\":\"/dev/ttyACM0\",\"serial\":\"BOARD-A\",\"line\":\"BENCH res=1280x720 fourcc=RAW8 tags=3 fps=30.0 avg_us=29500 p50_us=29000 p90_us=31000 p99_us=36000 max_us=40000 c0=92.0% c1=85.0% sram=150/768K chip_temp=73.0C csi_drops=6 underruns=0\"}\n",
        "{\"ts_ms\":30100,\"seq\":4,\"port\":\"/dev/ttyACM0\",\"serial\":\"BOARD-A\",\"line\":\"HB sram=180/768K chip_temp=74.0C boot=2 reset=WDT wdt=1 uptime_ms=1200\"}\n",
        "{\"ts_ms\":15000,\"seq\":1,\"port\":\"/dev/ttyACM1\",\"serial\":\"\",\"line\":\"BENCH 640x480 fourcc=RAW8 fps=125.0 avg_us=7800 p50_us=7600 p90_us=8000 p99_us=8200 max_us=8500 c0=50.0% sram=64/512K chip_temp=39.0C\"}\n"
    );

    let mut fleet = FleetTelemetry::new();
    let summary =
        FleetLog::ingest_serial_jsonl(Cursor::new(jsonl.as_bytes()), Some(&mut fleet)).unwrap();

    assert_eq!(summary.lines_read, 5);
    assert_eq!(summary.telemetry_lines, 4);
    assert!(summary.frames_emitted >= 12);
    assert_eq!(fleet.len(), 2);
    assert!(fleet.device("BOARD-A").is_some());
    assert!(fleet.device("/dev/ttyACM1").is_some()); // fallback to port when serial is empty

    // 1. Anomalies detected directly on the captured serial timeline!
    let anomalies = FleetLog::detect_anomalies(&summary.entries).unwrap();
    let kinds: Vec<AnomalyKind> = anomalies.events.iter().map(|e| e.kind).collect();
    assert!(kinds.contains(&AnomalyKind::FpsDrop));
    assert!(kinds.contains(&AnomalyKind::P99LatencySpike));
    assert!(kinds.contains(&AnomalyKind::MaxLatencySpike));
    assert!(kinds.contains(&AnomalyKind::ThermalThrottle));
    assert!(kinds.contains(&AnomalyKind::CsiDropBurst));
    assert!(kinds.contains(&AnomalyKind::SramLeak));
    assert!(kinds.contains(&AnomalyKind::WatchdogEvent));

    // 2. HTML+SVG timeline renders cleanly with anomaly badges and zero min!
    let timeline_html = FleetLog::export_html_timeline(&summary.entries).unwrap();
    assert!(timeline_html.contains("BOARD-A"));
    assert!(timeline_html.contains("/dev/ttyACM1"));
    assert!(timeline_html.contains("Detected Anomalies"));
    assert!(timeline_html.contains("WDT"));
    assert!(!timeline_html.contains("min_us"));
    assert!(!timeline_html.contains("http://"));

    // 3. FleetBenchTable + fleet-bench JSON bridges cleanly from the ingested FleetTelemetry!
    let bench = FleetBenchTable::from_fleet_telemetry(&fleet);
    let bench_json = bench.to_fleet_bench_json();
    assert!(bench_json.contains("\"schema_version\":1"));
    assert!(bench_json.contains("\"device_id\":\"/dev/ttyACM1\""));
    assert!(bench_json.contains("\"badge\":\"PASS 480p@120\""));
    assert!(bench_json.contains("\"device_id\":\"BOARD-A\""));
    assert!(bench_json.contains("\"badge\":\"PASS 720p@30\""));
    assert!(!bench_json.contains("min_us"));
    assert!(!bench_json.contains("\"min\":"));

    // 4. Fleet HTML report renders the stacked stage breakdown bar from serial capture!
    let fleet_html = fleet.render_html_report(31_000, 30_000);
    assert!(fleet_html.contains("STAGE BREAKDOWN"));
    assert!(fleet_html.contains("TOT 14.4ms"));
}

#[test]
fn serial_parser_supports_space_adjacent_and_kv_fps_and_enforces_monotonic_quantiles() {
    // 1. Space-separated "<N> FPS" (real-hardware bench log format), adjacent "<N>FPS",
    //    kv "fps=<N>", and "<W>x<H>@<N>FPS" all decode cleanly and ignore "min".
    let space_fps = parse_telemetry_line(
        "HB 640x480 45.2 FPS min=12.0ms avg=21.5ms p50=21.0ms p90=23.2ms p99=26.4ms max=31.4ms",
    );
    assert!(space_fps.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d)
            if d.fps_x10 == 452
                && d.avg_us == 21_500
                && d.p50_us == 21_000
                && d.p90_us == 23_200
                && d.p99_us == 26_400
                && d.max_us == 31_400
    )));

    let adj_fps = parse_telemetry_line("BENCH 640x480 45.2FPS avg=21.0ms p50=20.5ms p99=24.0ms");
    assert!(adj_fps.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d)
            if d.fps_x10 == 452
                && d.p50_us == 20_500
                && d.p90_us == 20_500
                && d.p99_us == 24_000
                && d.max_us == 24_000
    )));

    let kv_fps = parse_telemetry_line("HB fps=48.7FPS avg_us=19000");
    assert!(kv_fps.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d) if d.fps_x10 == 487 && d.avg_us == 19_000 && d.max_us == 19_000
    )));

    let at_fps = parse_telemetry_line("STREAM 320x240@120.5FPS avg=8.0ms");
    assert!(at_fps.iter().any(|f| matches!(
        f,
        ChipWireFrame::StreamInfo(s) if s.width == 320 && s.height == 240
    )));
    assert!(at_fps.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d) if d.fps_x10 == 1_205 && d.avg_us == 8_000 && d.max_us == 8_000
    )));

    // 2. Single-window noisy/quantized quantiles are normalized so MAX >= P99 >= P90 >= P50.
    let noisy = parse_telemetry_line(
        "HB 45.2 FPS min=5.0ms avg=22.0ms p50=21.0ms p90=20.2ms p99=25.5ms max=23.0ms",
    );
    assert!(noisy.iter().any(|f| matches!(
        f,
        ChipWireFrame::DeviceStats(d)
            if d.p50_us == 21_000
                && d.p90_us == 21_000
                && d.p99_us == 25_500
                && d.max_us == 25_500
                && d.max_us >= d.p99_us
                && d.p99_us >= d.p90_us
                && d.p90_us >= d.p50_us
    )));

    // 3. Multi-window aggregation preserves monotonic global MAX >= P99 >= P90 >= P50 across
    //    both FleetTelemetry and FleetBenchTable (and resets cleanly on device reboot).
    let mut fleet = FleetTelemetry::new();
    let jsonl = concat!(
        "{\"ts_ms\":1000,\"seq\":1,\"port\":\"/dev/ttyACM0\",\"serial\":\"BENCH-01\",\"line\":\"HB 640x480 45.2 FPS up=10s min=10.0ms avg=21.5ms p50=21.0ms p90=23.2ms p99=26.4ms max=31.4ms\"}\n",
        "{\"ts_ms\":2000,\"seq\":2,\"port\":\"/dev/ttyACM0\",\"serial\":\"BENCH-01\",\"line\":\"HB 640x480 46.8FPS up=11s min=9.5ms avg=20.2ms p50=19.8ms p90=21.1ms p99=23.0ms max=24.5ms\"}\n",
        "{\"ts_ms\":3000,\"seq\":3,\"port\":\"/dev/ttyACM0\",\"serial\":\"BENCH-01\",\"line\":\"HB 640x480 fps=47.0 up=12s avg=19.5ms p50=19.2ms p90=18.9ms p99=22.0ms max=21.0ms\"}\n"
    );
    FleetLog::ingest_serial_jsonl(Cursor::new(jsonl.as_bytes()), Some(&mut fleet)).unwrap();

    let ds = fleet.device("BENCH-01").unwrap().device_stats.unwrap();
    assert_eq!(ds.fps_x10, 470);
    assert_eq!(ds.p50_us, 19_200);
    assert_eq!(ds.p90_us, 19_200); // promoted to >= p50
    assert_eq!(ds.p99_us, 22_000);
    assert_eq!(ds.max_us, 31_400); // global high-water max preserved across windows!
    assert!(ds.max_us >= ds.p99_us && ds.p99_us >= ds.p90_us && ds.p90_us >= ds.p50_us);

    let bench = FleetBenchTable::from_fleet_telemetry(&fleet);
    let row = bench.rows().next().unwrap();
    assert_eq!(row.fps_x10, 470);
    assert_eq!(row.max_us, 31_400);
    assert!(row.max_us >= row.p99_us && row.p99_us >= row.p90_us && row.p90_us >= row.p50_us);

    // Reboot (uptime_s decreases from 12s -> 1s) resets global max_us to the new boot's max.
    let reboot_jsonl = "{\"ts_ms\":4000,\"seq\":4,\"port\":\"/dev/ttyACM0\",\"serial\":\"BENCH-01\",\"line\":\"HB 640x480 50.0 FPS up=1s avg=18.0ms p50=17.5ms p90=18.5ms p99=19.5ms max=20.0ms\"}\n";
    FleetLog::ingest_serial_jsonl(Cursor::new(reboot_jsonl.as_bytes()), Some(&mut fleet)).unwrap();
    let ds_reboot = fleet.device("BENCH-01").unwrap().device_stats.unwrap();
    assert_eq!(ds_reboot.fps_x10, 500);
    assert_eq!(ds_reboot.max_us, 20_000);
}
