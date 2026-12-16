//! End-to-end tests for zero-alloc `#![no_std]` `PoseMetrics` (tag `0x10`, `32` B LE) across
//! binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting, and all
//! `FleetTelemetry` host exporters.

use daedalus_cpu::chip::wire::{TAG_POSE_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{ChipTelemetry, DeviceContext, PoseMetrics, StrBuf, TelemetryExtras};

#[test]
fn pose_metrics_0x10_round_trips_32_bytes_computes_range_and_formats_hud() {
    let pose = PoseMetrics {
        tag_id: 7,
        tag_count: 2,
        flags: PoseMetrics::FLAG_LOCKED | PoseMetrics::FLAG_MULTI_TAG | PoseMetrics::FLAG_FILTERED,
        tx_mm: -300,
        ty_mm: 400,
        tz_mm: 1_200,
        roll_cdeg: -350,
        pitch_cdeg: 1_200,
        yaw_cdeg: 17_950,
        reproj_err_x100: 24,
        solve_us: 850,
    };

    assert!(pose.is_locked());
    assert!(pose.is_multi_tag());
    assert!(pose.is_filtered());
    assert!(!pose.is_stale());
    assert!(!pose.is_low_confidence());
    assert_eq!(pose.status_str(), "MULTI");
    assert_eq!(pose.range_mm(), 1_300);

    let mut wire = [0u8; 64];
    let n = pose.encode(&mut wire).expect("encode pose");
    assert_eq!(n, PoseMetrics::WIRE_LEN);
    assert_eq!(n, 32);
    assert_eq!(wire[0], TAG_POSE_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(wire[2], 2);
    assert_eq!(wire[3], pose.flags);
    assert_eq!(PoseMetrics::decode(&wire[..n]), Ok(pose));

    // Malformed / boundary checks.
    assert_eq!(PoseMetrics::decode(&wire[..31]), Err(WireError));
    assert_eq!(PoseMetrics::decode(&wire[..33]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0F;
    assert_eq!(PoseMetrics::decode(&bad_tag[..32]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(PoseMetrics::decode(&bad_ver[..32]), Err(WireError));
    let mut bad_res = wire;
    bad_res[26] = 1;
    assert_eq!(PoseMetrics::decode(&bad_res[..32]), Err(WireError));
    let mut small = [0u8; 31];
    assert_eq!(pose.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting (< 1ms uses us).
    let mut hud = StrBuf::<96>::new();
    assert!(pose.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "#7(2T) T:(-300,400,1200)mm R:(-3.5,12.0,179.5)d E:0.24px 850us"
    );

    // >= 1ms uses ms tenths + STALE suffix.
    let stale = PoseMetrics {
        tag_id: 12,
        tag_count: 1,
        flags: PoseMetrics::FLAG_LOCKED | PoseMetrics::FLAG_STALE,
        tx_mm: 0,
        ty_mm: -50,
        tz_mm: 2_500,
        roll_cdeg: i16::MIN,
        pitch_cdeg: 0,
        yaw_cdeg: i16::MAX,
        reproj_err_x100: 105,
        solve_us: 1_840,
    };
    assert_eq!(stale.status_str(), "STALE");
    let mut hud2 = StrBuf::<96>::new();
    assert!(stale.format_hud(&mut hud2));
    assert_eq!(
        hud2.as_str(),
        "#12 T:(0,-50,2500)mm R:(-327.7,0.0,327.7)d E:1.05px 1.8ms STALE"
    );

    // Unlocked / empty pose emits POSE:-.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(PoseMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "POSE:-");

    // Extreme i32::MIN coordinates do not overflow or panic.
    let extreme = PoseMetrics {
        tx_mm: i32::MIN,
        ty_mm: i32::MIN,
        tz_mm: i32::MIN,
        ..PoseMetrics::EMPTY
    };
    assert!(extreme.range_mm() > 2_000_000_000);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn pose_metrics_0x10_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0).with_pose_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 42,
        temp_c_x10: 415,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let pose = PoseMetrics {
        tag_id: 42,
        tag_count: 3,
        flags: PoseMetrics::FLAG_LOCKED | PoseMetrics::FLAG_MULTI_TAG,
        tx_mm: -120,
        ty_mm: 45,
        tz_mm: 1_420,
        roll_cdeg: -250,
        pitch_cdeg: 510,
        yaw_cdeg: -17_940,
        reproj_err_x100: 18,
        solve_us: 1_260,
    };
    let extras = TelemetryExtras::EMPTY.with_pose(&pose);

    tel.record_stage(0, 4_000);
    tel.record_stage(1, 6_000);
    tel.record_frame(10_000, 33_333);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_pose = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::PoseMetrics(p) = frame {
            assert_eq!(p, pose);
            assert_eq!(named, NamedChipWireFrame::PoseMetrics(pose));
            saw_pose = true;
        }
        log_writer
            .record(1_000, "cam-a", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("cam-a", 1_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_pose);

    // On-demand request + runtime disable.
    tel.request_pose_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested pose");
    assert_eq!(PoseMetrics::decode(&wire[..req_n]).unwrap(), pose);
    tel.set_emit_pose_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_POSE_METRICS {
            saw_after_disable = true;
        }
    }
    assert!(!saw_after_disable);

    // Replay & summarize via FleetLog.
    let log_bytes = log_writer.into_inner();
    let entries = read_fleet_log(log_bytes.as_slice()).expect("read log");
    let summary = summarize(&entries).expect("summarize log");
    assert_eq!(summary.frame_count as usize, entries.len());

    // ASCII & Markdown tables.
    let ascii = fleet.format_table(1_100, 5_000);
    assert!(ascii.contains("POSE"));
    assert!(ascii.contains("#42(3T) T:(-120,45,1420)mm"));
    let md = fleet.format_markdown(1_100, 5_000);
    assert!(md.contains("| POSE |"));
    assert!(md.contains("#42(3T) T:(-120,45,1420)mm"));

    // JSON.
    let json = fleet.to_json(1_100, 5_000);
    assert!(json.contains("\"pose_metrics\":{"));
    assert!(json.contains("\"tag_id\":42"));
    assert!(json.contains("\"tag_count\":3"));
    assert!(json.contains("\"tx_mm\":-120"));
    assert!(json.contains("\"tz_mm\":1420"));
    assert!(json.contains("\"reproj_err_x100\":18"));
    assert!(json.contains("\"solve_us\":1260"));

    // CSV (header & row column counts match, pose columns present).
    let csv = fleet.to_csv(1_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), row.len());
    assert_eq!(header[65], "pose_tag_id");
    assert_eq!(header[75], "pose_solve_us");
    assert_eq!(row[65], "42");
    assert_eq!(row[66], "3");
    assert_eq!(row[68], "-120");
    assert_eq!(row[70], "1420");
    assert_eq!(row[74], "18");
    assert_eq!(row[75], "1260");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_pose_tag_count{device=\"cam-a\",tag_id=\"42\"} 3\n"));
    assert!(om.contains("mcu_pose_translation_mm{device=\"cam-a\",axis=\"x\"} -120\n"));
    assert!(om.contains("mcu_pose_translation_mm{device=\"cam-a\",axis=\"z\"} 1420\n"));
    assert!(om.contains("mcu_pose_orientation_deg{device=\"cam-a\",axis=\"roll\"} -2.50\n"));
    assert!(om.contains("mcu_pose_orientation_deg{device=\"cam-a\",axis=\"yaw\"} -179.40\n"));
    assert!(om.contains("mcu_pose_reproj_err_px{device=\"cam-a\"} 0.18\n"));
    assert!(om.contains("mcu_pose_solve_us{device=\"cam-a\"} 1260\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_pose_solve_us{device=\"cam-a\"} 1260\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard.
    let dash = fleet.render_terminal_dashboard(1_100, 5_000, false);
    assert!(dash.contains("POSE  #42(3T) T:(-120,45,1420)mm"));

    // HTML report.
    let html = fleet.render_html_report(1_100, 5_000);
    assert!(html.contains("<b>POSE</b>#42(3T) T:(-120,45,1420)mm"));
    assert!(html.contains("[MULTI 1425mm]"));
}
