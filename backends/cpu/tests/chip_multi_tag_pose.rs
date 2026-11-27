//! End-to-end tests for zero-alloc `#![no_std]` `MultiTagPoseMetrics` (tag `0x18`, `32` B LE)
//! across binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting,
//! on-chip `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_MULTI_TAG_POSE, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, MultiTagPoseMetrics, StrBuf, TelemetryExtras,
};

#[test]
fn multi_tag_pose_0x18_round_trips_32_bytes_and_formats_hud() {
    let mp = MultiTagPoseMetrics {
        solve_us: 1_200,
        reproj_err_mpix: 350, // 0.35 px
        field_x_mm: 1_250,
        field_y_mm: -420,
        field_z_mm: 680,
        roll_cdeg: -110,
        pitch_cdeg: 240,
        yaw_cdeg: 4_520, // 45.2 deg
        tags_used: 4,
        iterations: 5,
        flags: MultiTagPoseMetrics::FLAG_CONVERGED | MultiTagPoseMetrics::FLAG_MULTI_TAG,
    };

    assert!(mp.is_converged());
    assert!(mp.is_multi_tag());
    assert!(!mp.is_fallback_single());
    assert!(!mp.is_high_reproj());
    assert!(!mp.is_outlier_rejected());
    assert!(!mp.is_stale());
    assert_eq!(mp.reproj_err_x100(), 35);
    assert_eq!(mp.yaw_tenths(), 452);

    let mut wire = [0u8; 48];
    let n = mp.encode(&mut wire).expect("encode multi_tag_pose");
    assert_eq!(n, MultiTagPoseMetrics::WIRE_LEN);
    assert_eq!(n, 32);
    assert_eq!(wire[0], TAG_MULTI_TAG_POSE);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(MultiTagPoseMetrics::decode(&wire[..n]), Ok(mp));

    // Malformed / boundary checks.
    assert_eq!(MultiTagPoseMetrics::decode(&wire[..31]), Err(WireError));
    assert_eq!(MultiTagPoseMetrics::decode(&wire[..33]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x17;
    assert_eq!(MultiTagPoseMetrics::decode(&bad_tag[..32]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(MultiTagPoseMetrics::decode(&bad_ver[..32]), Err(WireError));
    let mut small = [0u8; 31];
    assert_eq!(mp.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(mp.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "4T@5it (1250,-420,680)mm Y:45.2deg E:0.35px 1.2ms"
    );

    // Stale suffix, sub-ms formatting & empty sentinel.
    let stale = MultiTagPoseMetrics {
        solve_us: 640,
        yaw_cdeg: -85,
        flags: MultiTagPoseMetrics::FLAG_STALE,
        ..mp
    };
    let mut stale_hud = StrBuf::<96>::new();
    assert!(stale.format_hud(&mut stale_hud));
    assert!(stale_hud.as_str().contains("640us"));
    assert!(stale_hud.as_str().contains("Y:-0.9deg"));
    assert!(stale_hud.as_str().ends_with(" STALE"));

    let mut empty_hud = StrBuf::<32>::new();
    assert!(MultiTagPoseMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "MPOSE:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include multi_tag_pose and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_multi_tag_pose(&mp);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"multi_tag_pose\":{\"solve_us\":1200,\"reproj_err_mpix\":350,\"field_x_mm\":1250,\"field_y_mm\":-420,\"field_z_mm\":680,\"roll_cdeg\":-110,\"pitch_cdeg\":240,\"yaw_cdeg\":4520,\"tags_used\":4,\"iterations\":5,\"flags\":3}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_multitag_solve_us 1200\n"));
    assert!(om_str.contains("mcu_multitag_reproj_err_mpix 350\n"));
    assert!(om_str.contains("mcu_multitag_tags_used 4\n"));
    assert!(om_str.contains("mcu_multitag_iterations 5\n"));
    assert!(om_str.contains("mcu_multitag_field_mm{axis=\"x\"} 1250\n"));
    assert!(om_str.contains("mcu_multitag_field_mm{axis=\"y\"} -420\n"));
    assert!(om_str.contains("mcu_multitag_field_mm{axis=\"z\"} 680\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn multi_tag_pose_0x18_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_multi_tag_pose_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 130,
        temp_c_x10: 430,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let mp = MultiTagPoseMetrics {
        solve_us: 1_500,
        reproj_err_mpix: 280,
        field_x_mm: 2_400,
        field_y_mm: 1_100,
        field_z_mm: 520,
        roll_cdeg: 50,
        pitch_cdeg: -80,
        yaw_cdeg: -9_000, // -90.0 deg
        tags_used: 3,
        iterations: 4,
        flags: MultiTagPoseMetrics::FLAG_CONVERGED
            | MultiTagPoseMetrics::FLAG_MULTI_TAG
            | MultiTagPoseMetrics::FLAG_OUTLIER_REJECTED,
    };
    let extras = TelemetryExtras::EMPTY.with_multi_tag_pose(&mp);

    tel.record_stage(0, 1_500);
    tel.record_stage(1, 2_500);
    tel.record_frame(4_000, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_mp = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::MultiTagPoseMetrics(m) = frame {
            assert_eq!(m, mp);
            assert_eq!(named, NamedChipWireFrame::MultiTagPoseMetrics(mp));
            saw_mp = true;
        }
        log_writer
            .record(9_000, "pose-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("pose-1", 9_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_mp);

    // On-demand request + runtime disable.
    tel.request_multi_tag_pose_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested multi_tag_pose");
    assert_eq!(MultiTagPoseMetrics::decode(&wire[..req_n]).unwrap(), mp);
    tel.set_emit_multi_tag_pose_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_MULTI_TAG_POSE {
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
    let ascii = fleet.format_table(9_100, 5_000);
    assert!(ascii.contains("MPOSE"));
    assert!(ascii.contains("3T@4it (2400,1100,520)mm Y:-90.0deg E:0.28px 1.5ms"));
    let md = fleet.format_markdown(9_100, 5_000);
    assert!(md.contains("| MPOSE |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(9_100, 5_000);
    assert!(json.contains(
        "\"multi_tag_pose_metrics\":{\"solve_us\":1500,\"reproj_err_mpix\":280,\"field_x_mm\":2400,\"field_y_mm\":1100,\"field_z_mm\":520,\"roll_cdeg\":50,\"pitch_cdeg\":-80,\"yaw_cdeg\":-9000,\"tags_used\":3,\"iterations\":4,\"flags\":19,\"converged\":true,\"multi_tag\":true,\"fallback_single\":false,\"high_reproj\":false,\"outlier_rejected\":true,\"stale\":false}"
    ));
    let web_json = fleet.to_web_status_json(9_100, 5_000, None);
    assert!(web_json.contains(
        "\"multi_tag_pose\":{\"solve_us\":1500,\"reproj_err_mpix\":280,\"field_x_mm\":2400,\"field_y_mm\":1100,\"field_z_mm\":520"
    ));

    // CSV (156 columns).
    let csv = fleet.to_csv(9_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 156);
    assert_eq!(row.len(), 156);
    assert_eq!(header[140], "mp_solve_us");
    assert_eq!(header[150], "mp_flags");
    assert_eq!(row[140], "1500");
    assert_eq!(row[141], "280");
    assert_eq!(row[142], "2400");
    assert_eq!(row[143], "1100");
    assert_eq!(row[144], "520");
    assert_eq!(row[145], "50");
    assert_eq!(row[146], "-80");
    assert_eq!(row[147], "-9000");
    assert_eq!(row[148], "3");
    assert_eq!(row[149], "4");
    assert_eq!(row[150], "19");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_multitag_solve_us{device=\"pose-1\"} 1500\n"));
    assert!(om.contains("mcu_multitag_reproj_err_mpix{device=\"pose-1\"} 280\n"));
    assert!(om.contains("mcu_multitag_tags_used{device=\"pose-1\"} 3\n"));
    assert!(om.contains("mcu_multitag_iterations{device=\"pose-1\"} 4\n"));
    assert!(om.contains("mcu_multitag_field_mm{device=\"pose-1\",axis=\"x\"} 2400\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_multitag_tags_used{device=\"pose-1\"} 3\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(9_100, 5_000, false);
    assert!(dash.contains("MPOSE 3T@4it (2400,1100,520)mm Y:-90.0deg E:0.28px 1.5ms"));
    let html = fleet.render_html_report(9_100, 5_000);
    assert!(html.contains("<b>MPOSE</b>3T@4it (2400,1100,520)mm Y:-90.0deg E:0.28px 1.5ms"));
}
