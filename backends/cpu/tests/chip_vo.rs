//! End-to-end tests for zero-alloc `#![no_std]` `VisualOdometryMetrics` (tag `0x16`, `20` B LE)
//! across binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting,
//! on-chip `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_VO_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, StrBuf, TelemetryExtras, VisualOdometryMetrics,
};

#[test]
fn vo_metrics_0x16_round_trips_20_bytes_and_formats_hud() {
    let vo = VisualOdometryMetrics {
        vo_us: 2_400,
        matches: 64,
        inliers: 48,
        dx_q4: 56,     // +3.5 px
        dy_q4: -16,    // -1.0 px
        yaw_cdeg: 125, // +1.25 deg
        scale_q12: VisualOdometryMetrics::SCALE_ONE,
        flags: VisualOdometryMetrics::FLAG_VALID | VisualOdometryMetrics::FLAG_KEYFRAME,
    };

    assert!(vo.is_valid());
    assert!(vo.is_keyframe());
    assert!(!vo.is_low_texture());
    assert!(!vo.is_degenerate());
    assert!(!vo.is_track_lost());
    assert_eq!(vo.inlier_permille(), 750);
    assert_eq!(vo.dx_tenths(), 35);
    assert_eq!(vo.dy_tenths(), -10);
    assert_eq!(vo.scale_x100(), 100);

    let mut wire = [0u8; 40];
    let n = vo.encode(&mut wire).expect("encode vo");
    assert_eq!(n, VisualOdometryMetrics::WIRE_LEN);
    assert_eq!(n, 20);
    assert_eq!(wire[0], TAG_VO_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(VisualOdometryMetrics::decode(&wire[..n]), Ok(vo));

    // Malformed / boundary checks.
    assert_eq!(VisualOdometryMetrics::decode(&wire[..19]), Err(WireError));
    assert_eq!(VisualOdometryMetrics::decode(&wire[..21]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x15;
    assert_eq!(
        VisualOdometryMetrics::decode(&bad_tag[..20]),
        Err(WireError)
    );
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(
        VisualOdometryMetrics::decode(&bad_ver[..20]),
        Err(WireError)
    );
    let mut bad_res = wire;
    bad_res[3] = 1;
    assert_eq!(
        VisualOdometryMetrics::decode(&bad_res[..20]),
        Err(WireError)
    );
    let mut small = [0u8; 19];
    assert_eq!(vo.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(vo.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "I:48/64 2.4ms D:(3.5,-1.0)px Y:1.25deg S:1.00x KF"
    );

    // Track-lost suffix & sub-ms formatting & empty sentinel.
    let lost = VisualOdometryMetrics {
        vo_us: 850,
        yaw_cdeg: -5,
        flags: VisualOdometryMetrics::FLAG_TRACK_LOST,
        ..vo
    };
    let mut lost_hud = StrBuf::<96>::new();
    assert!(lost.format_hud(&mut lost_hud));
    assert!(lost_hud.as_str().contains("850us"));
    assert!(lost_hud.as_str().contains("Y:-0.05deg"));
    assert!(lost_hud.as_str().ends_with(" LOST"));

    let mut empty_hud = StrBuf::<32>::new();
    assert!(VisualOdometryMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "VO:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include vo and strictly omit min.
    let stats = DeviceStats {
        fps_x10: 600,
        avg_us: 16_000,
        p50_us: 15_800,
        p90_us: 16_500,
        p99_us: 17_200,
        max_us: 18_000,
        heap_used_bytes: 96_000,
        heap_free_bytes: 160_000,
        uptime_s: 120,
        frame_count: 7_200,
        drop_count: 1,
        temp_c_x10: 412,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let metrics = StatusMetrics::EMPTY.with_vo(&vo);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"vo\":{\"vo_us\":2400,\"matches\":64,\"inliers\":48,\"dx_q4\":56,\"dy_q4\":-16,\"yaw_cdeg\":125,\"scale_q12\":4096,\"flags\":3}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_vo_us 2400\n"));
    assert!(om_str.contains("mcu_vo_matches 64\n"));
    assert!(om_str.contains("mcu_vo_inliers 48\n"));
    assert!(om_str.contains("mcu_vo_inlier_ratio_pct 75.0\n"));
    assert!(om_str.contains("mcu_vo_yaw_cdeg 125\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn vo_metrics_0x16_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_vo_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 99,
        temp_c_x10: 430,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let vo = VisualOdometryMetrics {
        vo_us: 3_100,
        matches: 80,
        inliers: 60,
        dx_q4: -24,       // -1.5 px
        dy_q4: 32,        // +2.0 px
        yaw_cdeg: -75,    // -0.75 deg
        scale_q12: 4_301, // ~1.05x
        flags: VisualOdometryMetrics::FLAG_VALID,
    };
    let extras = TelemetryExtras::EMPTY.with_vo(&vo);

    tel.record_stage(0, 1_100);
    tel.record_stage(1, 2_000);
    tel.record_frame(3_100, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_vo = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::VisualOdometryMetrics(v) = frame {
            assert_eq!(v, vo);
            assert_eq!(named, NamedChipWireFrame::VisualOdometryMetrics(vo));
            saw_vo = true;
        }
        log_writer
            .record(7_000, "vo-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("vo-1", 7_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_vo);

    // On-demand request + runtime disable.
    tel.request_vo_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested vo");
    assert_eq!(VisualOdometryMetrics::decode(&wire[..req_n]).unwrap(), vo);
    tel.set_emit_vo_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_VO_METRICS {
            saw_after_disable = true;
        }
    }
    assert!(!saw_after_disable);

    // FleetLog replay & summarize.
    let log_bytes = log_writer.into_inner();
    let entries = read_fleet_log(log_bytes.as_slice()).expect("read log");
    let summary = summarize(&entries).expect("summarize log");
    assert_eq!(summary.frame_count as usize, entries.len());

    // ASCII & Markdown tables.
    let ascii = fleet.format_table(7_100, 5_000);
    assert!(ascii.contains("VO"));
    assert!(ascii.contains("I:60/80 3.1ms D:(-1.5,2.0)px Y:-0.75deg S:1.05x"));
    let md = fleet.format_markdown(7_100, 5_000);
    assert!(md.contains("| VO |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(7_100, 5_000);
    assert!(json.contains(
        "\"vo_metrics\":{\"vo_us\":3100,\"matches\":80,\"inliers\":60,\"inlier_permille\":750,\"dx_q4\":-24,\"dy_q4\":32,\"yaw_cdeg\":-75,\"scale_q12\":4301,\"flags\":1,\"valid\":true,\"keyframe\":false,\"low_texture\":false,\"degenerate\":false,\"track_lost\":false}"
    ));
    let web_json = fleet.to_web_status_json(7_100, 5_000, None);
    assert!(web_json.contains(
        "\"vo\":{\"vo_us\":3100,\"matches\":80,\"inliers\":60,\"inlier_permille\":750,\"dx_q4\":-24,\"dy_q4\":32,\"yaw_cdeg\":-75"
    ));

    // CSV (134 columns).
    let csv = fleet.to_csv(7_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 134);
    assert_eq!(row.len(), 134);
    assert_eq!(header[121], "vo_us");
    assert_eq!(header[128], "vo_flags");
    assert_eq!(row[121], "3100");
    assert_eq!(row[122], "80");
    assert_eq!(row[123], "60");
    assert_eq!(row[124], "-24");
    assert_eq!(row[125], "32");
    assert_eq!(row[126], "-75");
    assert_eq!(row[127], "4301");
    assert_eq!(row[128], "1");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_vo_us{device=\"vo-1\"} 3100\n"));
    assert!(om.contains("mcu_vo_matches{device=\"vo-1\"} 80\n"));
    assert!(om.contains("mcu_vo_inliers{device=\"vo-1\"} 60\n"));
    assert!(om.contains("mcu_vo_inlier_ratio_pct{device=\"vo-1\"} 75.0\n"));
    assert!(om.contains("mcu_vo_yaw_cdeg{device=\"vo-1\"} -75\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_vo_inliers{device=\"vo-1\"} 60\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(7_100, 5_000, false);
    assert!(dash.contains("VO    I:60/80 3.1ms D:(-1.5,2.0)px Y:-0.75deg S:1.05x"));
    let html = fleet.render_html_report(7_100, 5_000);
    assert!(html.contains("<b>VO</b>I:60/80 3.1ms D:(-1.5,2.0)px Y:-0.75deg S:1.05x"));
}
