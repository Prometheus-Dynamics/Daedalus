//! End-to-end tests for zero-alloc `#![no_std]` `Camera3aMetrics` (tag `0x17`, `32` B LE)
//! across binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting,
//! on-chip `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_CAMERA_3A_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    Camera3aMetrics, ChipTelemetry, DeviceContext, DeviceStats, StrBuf, TelemetryExtras,
};

#[test]
fn camera_3a_metrics_0x17_round_trips_28_bytes_and_formats_hud() {
    let c3a = Camera3aMetrics {
        stats_us: 350,
        exposure_us: 8_300,
        focus_score: 4_820,
        gain_q8: 384,   // 1.5x
        r_gain_q8: 358, // ~1.4x
        g_gain_q8: 256, // 1.0x
        b_gain_q8: 410, // ~1.6x
        shadow_clip_pct_x100: 120,
        highlight_clip_pct_x100: 40,
        mean_luma: 124,
        flags: Camera3aMetrics::FLAG_AE_LOCKED
            | Camera3aMetrics::FLAG_AWB_LOCKED
            | Camera3aMetrics::FLAG_AF_LOCKED,
    };

    assert!(c3a.is_ae_locked());
    assert!(c3a.is_awb_locked());
    assert!(c3a.is_af_locked());
    assert!(!c3a.is_clipping());
    assert!(!c3a.is_low_light());
    assert_eq!(c3a.shadow_clip_pct_x10(), 12);
    assert_eq!(c3a.highlight_clip_pct_x10(), 4);

    let mut wire = [0u8; 48];
    let n = c3a.encode(&mut wire).expect("encode camera_3a");
    assert_eq!(n, Camera3aMetrics::WIRE_LEN);
    assert_eq!(n, 28);
    assert_eq!(wire[0], TAG_CAMERA_3A_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(Camera3aMetrics::decode(&wire[..n]), Ok(c3a));

    // Malformed / boundary checks.
    assert_eq!(Camera3aMetrics::decode(&wire[..27]), Err(WireError));
    assert_eq!(Camera3aMetrics::decode(&wire[..29]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x16;
    assert_eq!(Camera3aMetrics::decode(&bad_tag[..28]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(Camera3aMetrics::decode(&bad_ver[..28]), Err(WireError));
    let mut small = [0u8; 27];
    assert_eq!(c3a.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(c3a.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "Y:124 EXP:8.3ms G:1.5x WB:1.4/1.0/1.6 SH:1.2% HI:0.4% F:4820 350us"
    );

    // Clipping suffix & empty sentinel.
    let clipped = Camera3aMetrics {
        flags: c3a.flags | Camera3aMetrics::FLAG_CLIPPING,
        ..c3a
    };
    let mut clip_hud = StrBuf::<96>::new();
    assert!(clipped.format_hud(&mut clip_hud));
    assert!(clip_hud.as_str().ends_with(" CLIP"));

    let mut empty_hud = StrBuf::<32>::new();
    assert!(Camera3aMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "3A:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include camera_3a and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_camera_3a(&c3a);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"camera_3a\":{\"stats_us\":350,\"mean_luma\":124,\"r_gain_q8\":358,\"g_gain_q8\":256,\"b_gain_q8\":410,\"shadow_clip_pct_x100\":120,\"highlight_clip_pct_x100\":40,\"focus_score\":4820,\"exposure_us\":8300,\"gain_q8\":384,\"flags\":7}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_camera_3a_stats_us 350\n"));
    assert!(om_str.contains("mcu_camera_3a_mean_luma 124\n"));
    assert!(om_str.contains("mcu_camera_3a_exposure_us 8300\n"));
    assert!(om_str.contains("mcu_camera_3a_focus_score 4820\n"));
    assert!(om_str.contains("mcu_camera_3a_clip_pct{end=\"shadow\"} 1.2\n"));
    assert!(om_str.contains("mcu_camera_3a_clip_pct{end=\"highlight\"} 0.4\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn camera_3a_metrics_0x17_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_camera_3a_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 110,
        temp_c_x10: 425,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let c3a = Camera3aMetrics {
        stats_us: 420,
        exposure_us: 10_000,
        focus_score: 6_100,
        gain_q8: 512,   // 2.0x
        r_gain_q8: 333, // ~1.3x
        g_gain_q8: 256, // 1.0x
        b_gain_q8: 384, // 1.5x
        shadow_clip_pct_x100: 85,
        highlight_clip_pct_x100: 15,
        mean_luma: 118,
        flags: Camera3aMetrics::FLAG_AE_LOCKED | Camera3aMetrics::FLAG_AWB_LOCKED,
    };
    let extras = TelemetryExtras::EMPTY.with_camera_3a(&c3a);

    tel.record_stage(0, 420);
    tel.record_stage(1, 2_000);
    tel.record_frame(2_420, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_3a = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::Camera3aMetrics(c) = frame {
            assert_eq!(c, c3a);
            assert_eq!(named, NamedChipWireFrame::Camera3aMetrics(c3a));
            saw_3a = true;
        }
        log_writer
            .record(8_000, "isp-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("isp-1", 8_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_3a);

    // On-demand request + runtime disable.
    tel.request_camera_3a_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested camera_3a");
    assert_eq!(Camera3aMetrics::decode(&wire[..req_n]).unwrap(), c3a);
    tel.set_emit_camera_3a_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_CAMERA_3A_METRICS {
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
    let ascii = fleet.format_table(8_100, 5_000);
    assert!(ascii.contains("3A"));
    assert!(ascii.contains("Y:118 EXP:10.0ms G:2.0x WB:1.3/1.0/1.5 SH:0.9% HI:0.2% F:6100 420us"));
    let md = fleet.format_markdown(8_100, 5_000);
    assert!(md.contains("| 3A |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(8_100, 5_000);
    assert!(json.contains(
        "\"camera_3a_metrics\":{\"stats_us\":420,\"mean_luma\":118,\"r_gain_q8\":333,\"g_gain_q8\":256,\"b_gain_q8\":384,\"shadow_clip_pct_x100\":85,\"highlight_clip_pct_x100\":15,\"focus_score\":6100,\"exposure_us\":10000,\"gain_q8\":512,\"flags\":3,\"ae_locked\":true,\"awb_locked\":true,\"af_locked\":false,\"clipping\":false,\"low_light\":false}"
    ));
    let web_json = fleet.to_web_status_json(8_100, 5_000, None);
    assert!(web_json.contains(
        "\"camera_3a\":{\"stats_us\":420,\"mean_luma\":118,\"r_gain_q8\":333,\"g_gain_q8\":256,\"b_gain_q8\":384"
    ));

    // CSV (145 columns).
    let csv = fleet.to_csv(8_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 145);
    assert_eq!(row.len(), 145);
    assert_eq!(header[129], "c3a_stats_us");
    assert_eq!(header[139], "c3a_flags");
    assert_eq!(row[129], "420");
    assert_eq!(row[130], "118");
    assert_eq!(row[131], "333");
    assert_eq!(row[132], "256");
    assert_eq!(row[133], "384");
    assert_eq!(row[134], "85");
    assert_eq!(row[135], "15");
    assert_eq!(row[136], "6100");
    assert_eq!(row[137], "10000");
    assert_eq!(row[138], "512");
    assert_eq!(row[139], "3");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_camera_3a_stats_us{device=\"isp-1\"} 420\n"));
    assert!(om.contains("mcu_camera_3a_mean_luma{device=\"isp-1\"} 118\n"));
    assert!(om.contains("mcu_camera_3a_exposure_us{device=\"isp-1\"} 10000\n"));
    assert!(om.contains("mcu_camera_3a_focus_score{device=\"isp-1\"} 6100\n"));
    assert!(om.contains("mcu_camera_3a_clip_pct{device=\"isp-1\",end=\"shadow\"} 0.9\n"));
    assert!(om.contains("mcu_camera_3a_clip_pct{device=\"isp-1\",end=\"highlight\"} 0.2\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_camera_3a_focus_score{device=\"isp-1\"} 6100\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(8_100, 5_000, false);
    assert!(dash.contains("3A    Y:118 EXP:10.0ms G:2.0x WB:1.3/1.0/1.5"));
    let html = fleet.render_html_report(8_100, 5_000);
    assert!(html.contains("<b>3A</b>Y:118 EXP:10.0ms G:2.0x WB:1.3/1.0/1.5"));
}
