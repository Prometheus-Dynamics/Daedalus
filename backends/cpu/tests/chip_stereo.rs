//! End-to-end tests for zero-alloc `#![no_std]` `StereoMetrics` (tag `0x14`, `24` B LE) across
//! binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting, on-chip
//! `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_STEREO_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, StereoMetrics, StrBuf, TelemetryExtras,
};

#[test]
fn stereo_metrics_0x14_round_trips_24_bytes_and_formats_hud() {
    let stereo = StereoMetrics {
        disparity_us: 8_400,
        valid_pct_x100: 9_150,
        lrc_rejected_pct_x100: 420,
        nearest_depth_mm: 640,
        nearest_sector_idx: 2,
        max_disparity: 128,
        baseline_um_x10: 6_000, // 60.0 mm
        focal_px: 420,
        flags: StereoMetrics::FLAG_VALID
            | StereoMetrics::FLAG_LRC_ENABLED
            | StereoMetrics::FLAG_SUBPIXEL
            | StereoMetrics::FLAG_RECTIFIED,
    };

    assert!(stereo.is_valid());
    assert!(stereo.is_lrc_enabled());
    assert!(!stereo.is_obstacle_near());
    assert!(stereo.is_subpixel());
    assert!(stereo.is_rectified());
    assert_eq!(stereo.valid_pct_x10(), 915);
    assert_eq!(stereo.lrc_rejected_pct_x10(), 42);
    assert_eq!(stereo.baseline_mm_x10(), 600);

    let mut wire = [0u8; 48];
    let n = stereo.encode(&mut wire).expect("encode stereo");
    assert_eq!(n, StereoMetrics::WIRE_LEN);
    assert_eq!(n, 24);
    assert_eq!(wire[0], TAG_STEREO_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(StereoMetrics::decode(&wire[..n]), Ok(stereo));

    // Malformed / boundary checks.
    assert_eq!(StereoMetrics::decode(&wire[..23]), Err(WireError));
    assert_eq!(StereoMetrics::decode(&wire[..25]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x13;
    assert_eq!(StereoMetrics::decode(&bad_tag[..24]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(StereoMetrics::decode(&bad_ver[..24]), Err(WireError));
    let mut bad_res = wire;
    bad_res[22] = 1;
    assert_eq!(StereoMetrics::decode(&bad_res[..24]), Err(WireError));
    let mut small = [0u8; 23];
    assert_eq!(stereo.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(stereo.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "D:128 8.4ms V:91.5% LRC:4.2% NEAR:640mm@S2 B:60.0mm F:420px"
    );

    // Near-obstacle warning suffix & sub-ms disparity formatting.
    let near = StereoMetrics {
        disparity_us: 750,
        flags: stereo.flags | StereoMetrics::FLAG_OBSTACLE_NEAR,
        ..stereo
    };
    assert!(near.is_obstacle_near());
    let mut near_hud = StrBuf::<96>::new();
    assert!(near.format_hud(&mut near_hud));
    assert!(near_hud.as_str().contains("750us"));
    assert!(near_hud.as_str().ends_with(" OBS!"));

    // Empty emits STEREO:-.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(StereoMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "STEREO:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include stereo and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_stereo(&stereo);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"stereo\":{\"disparity_us\":8400,\"valid_pct_x100\":9150,\"lrc_rejected_pct_x100\":420,\"nearest_depth_mm\":640,\"nearest_sector_idx\":2,\"max_disparity\":128,\"baseline_um_x10\":6000,\"focal_px\":420,\"flags\":27}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_stereo_disparity_us 8400\n"));
    assert!(om_str.contains("mcu_stereo_valid_pct 91.5\n"));
    assert!(om_str.contains("mcu_stereo_lrc_rejected_pct 4.2\n"));
    assert!(om_str.contains("mcu_stereo_nearest_depth_mm 640\n"));
    assert!(om_str.contains("mcu_stereo_max_disparity 128\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn stereo_metrics_0x14_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_stereo_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 77,
        temp_c_x10: 435,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let stereo = StereoMetrics {
        disparity_us: 6_200,
        valid_pct_x100: 8_840,
        lrc_rejected_pct_x100: 510,
        nearest_depth_mm: 480,
        nearest_sector_idx: 4,
        max_disparity: 64,
        baseline_um_x10: 5_500, // 55.0 mm
        focal_px: 380,
        flags: StereoMetrics::FLAG_VALID
            | StereoMetrics::FLAG_LRC_ENABLED
            | StereoMetrics::FLAG_OBSTACLE_NEAR
            | StereoMetrics::FLAG_RECTIFIED,
    };
    let extras = TelemetryExtras::EMPTY.with_stereo(&stereo);

    tel.record_stage(0, 2_000);
    tel.record_stage(1, 4_200);
    tel.record_frame(6_200, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_stereo = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::StereoMetrics(s) = frame {
            assert_eq!(s, stereo);
            assert_eq!(named, NamedChipWireFrame::StereoMetrics(stereo));
            saw_stereo = true;
        }
        log_writer
            .record(5_000, "stereo-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("stereo-1", 5_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_stereo);

    // On-demand request + runtime disable.
    tel.request_stereo_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested stereo");
    assert_eq!(StereoMetrics::decode(&wire[..req_n]).unwrap(), stereo);
    tel.set_emit_stereo_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_STEREO_METRICS {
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
    let ascii = fleet.format_table(5_100, 5_000);
    assert!(ascii.contains("STEREO"));
    assert!(ascii.contains("D:64 6.2ms V:88.4% LRC:5.1% NEAR:480mm@S4 B:55.0mm F:380px OBS!"));
    let md = fleet.format_markdown(5_100, 5_000);
    assert!(md.contains("| STEREO |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(5_100, 5_000);
    assert!(json.contains(
        "\"stereo_metrics\":{\"disparity_us\":6200,\"valid_pct_x100\":8840,\"lrc_rejected_pct_x100\":510,\"nearest_depth_mm\":480,\"nearest_sector_idx\":4,\"max_disparity\":64,\"baseline_um_x10\":5500,\"focal_px\":380,\"flags\":23,\"valid\":true,\"lrc_enabled\":true,\"obstacle_near\":true,\"subpixel\":false,\"rectified\":true}"
    ));
    let web_json = fleet.to_web_status_json(5_100, 5_000, None);
    assert!(web_json.contains(
        "\"stereo\":{\"disparity_us\":6200,\"valid_pct_x100\":8840,\"lrc_rejected_pct_x100\":510,\"nearest_depth_mm\":480"
    ));
    assert!(web_json.contains("\"obstacle_near\":true,\"subpixel\":false,\"rectified\":true"));

    // CSV (117 columns).
    let csv = fleet.to_csv(5_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 117);
    assert_eq!(row.len(), 117);
    assert_eq!(header[103], "stereo_disparity_us");
    assert_eq!(header[111], "stereo_flags");
    assert_eq!(row[103], "6200");
    assert_eq!(row[104], "8840");
    assert_eq!(row[105], "510");
    assert_eq!(row[106], "480");
    assert_eq!(row[107], "4");
    assert_eq!(row[108], "64");
    assert_eq!(row[109], "5500");
    assert_eq!(row[110], "380");
    assert_eq!(row[111], "23");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_stereo_disparity_us{device=\"stereo-1\"} 6200\n"));
    assert!(om.contains("mcu_stereo_valid_pct{device=\"stereo-1\"} 88.4\n"));
    assert!(om.contains("mcu_stereo_lrc_rejected_pct{device=\"stereo-1\"} 5.1\n"));
    assert!(om.contains("mcu_stereo_nearest_depth_mm{device=\"stereo-1\"} 480\n"));
    assert!(om.contains("mcu_stereo_max_disparity{device=\"stereo-1\"} 64\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_stereo_disparity_us{device=\"stereo-1\"} 6200\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(5_100, 5_000, false);
    assert!(dash.contains("STEREO  D:64 6.2ms V:88.4% LRC:5.1% NEAR:480mm@S4"));
    let html = fleet.render_html_report(5_100, 5_000);
    assert!(html.contains("<b>STEREO</b>D:64 6.2ms V:88.4% LRC:5.1% NEAR:480mm@S4"));
}
