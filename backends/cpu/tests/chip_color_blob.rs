//! End-to-end tests for zero-alloc `#![no_std]` `ColorBlobMetrics` (tag `0x15`, `28` B LE) across
//! binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting, on-chip
//! `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_COLOR_BLOB_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, ColorBlobMetrics, DeviceContext, DeviceStats, StrBuf, TelemetryExtras,
};

#[test]
fn color_blob_metrics_0x15_round_trips_28_bytes_and_formats_hud() {
    let cb = ColorBlobMetrics {
        mask_us: 400,
        morph_us: 500,
        blob_us: 300,
        largest_area_px: 1_240,
        blob_count: 4,
        largest_cx: 160,
        largest_cy: 120,
        gate_id: 1,
        flags: ColorBlobMetrics::FLAG_LOCKED
            | ColorBlobMetrics::FLAG_MORPH_ERODE
            | ColorBlobMetrics::FLAG_MORPH_DILATE
            | ColorBlobMetrics::FLAG_ROI_ACTIVE,
    };

    assert!(cb.is_locked());
    assert!(cb.is_morph_erode());
    assert!(cb.is_morph_dilate());
    assert!(!cb.is_saturated());
    assert!(cb.is_roi_active());
    assert_eq!(cb.total_us(), 1_200);

    let mut wire = [0u8; 48];
    let n = cb.encode(&mut wire).expect("encode color_blob");
    assert_eq!(n, ColorBlobMetrics::WIRE_LEN);
    assert_eq!(n, 28);
    assert_eq!(wire[0], TAG_COLOR_BLOB_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(ColorBlobMetrics::decode(&wire[..n]), Ok(cb));

    // Malformed / boundary checks.
    assert_eq!(ColorBlobMetrics::decode(&wire[..27]), Err(WireError));
    assert_eq!(ColorBlobMetrics::decode(&wire[..29]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x14;
    assert_eq!(ColorBlobMetrics::decode(&bad_tag[..28]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(ColorBlobMetrics::decode(&bad_ver[..28]), Err(WireError));
    let mut bad_res = wire;
    bad_res[26] = 1;
    assert_eq!(ColorBlobMetrics::decode(&bad_res[..28]), Err(WireError));
    let mut small = [0u8; 27];
    assert_eq!(cb.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(cb.format_hud(&mut hud));
    assert_eq!(hud.as_str(), "G1 4B A:1240px@(160,120) M:0.4 F:0.5 B:0.3ms");

    // Saturated suffix & empty sentinel.
    let sat = ColorBlobMetrics {
        flags: cb.flags | ColorBlobMetrics::FLAG_SATURATED,
        ..cb
    };
    let mut sat_hud = StrBuf::<96>::new();
    assert!(sat.format_hud(&mut sat_hud));
    assert!(sat_hud.as_str().ends_with(" SAT"));

    let mut empty_hud = StrBuf::<32>::new();
    assert!(ColorBlobMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "BLOB:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include color_blob and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_color_blob(&cb);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"color_blob\":{\"mask_us\":400,\"morph_us\":500,\"blob_us\":300,\"blob_count\":4,\"largest_area_px\":1240,\"largest_cx\":160,\"largest_cy\":120,\"gate_id\":1,\"flags\":23}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_color_blob_stage_us{stage=\"mask\"} 400\n"));
    assert!(om_str.contains("mcu_color_blob_stage_us{stage=\"morph\"} 500\n"));
    assert!(om_str.contains("mcu_color_blob_stage_us{stage=\"blob\"} 300\n"));
    assert!(om_str.contains("mcu_color_blob_count 4\n"));
    assert!(om_str.contains("mcu_color_blob_largest_area_px 1240\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn color_blob_metrics_0x15_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_color_blob_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 88,
        temp_c_x10: 440,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let cb = ColorBlobMetrics {
        mask_us: 600,
        morph_us: 800,
        blob_us: 500,
        largest_area_px: 2_048,
        blob_count: 3,
        largest_cx: 95,
        largest_cy: 72,
        gate_id: 2,
        flags: ColorBlobMetrics::FLAG_LOCKED
            | ColorBlobMetrics::FLAG_MORPH_ERODE
            | ColorBlobMetrics::FLAG_MORPH_DILATE,
    };
    let extras = TelemetryExtras::EMPTY.with_color_blob(&cb);

    tel.record_stage(0, 600);
    tel.record_stage(1, 1_300);
    tel.record_frame(1_900, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_cb = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::ColorBlobMetrics(c) = frame {
            assert_eq!(c, cb);
            assert_eq!(named, NamedChipWireFrame::ColorBlobMetrics(cb));
            saw_cb = true;
        }
        log_writer
            .record(6_000, "blob-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("blob-1", 6_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_cb);

    // On-demand request + runtime disable.
    tel.request_color_blob_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested color_blob");
    assert_eq!(ColorBlobMetrics::decode(&wire[..req_n]).unwrap(), cb);
    tel.set_emit_color_blob_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_COLOR_BLOB_METRICS {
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
    let ascii = fleet.format_table(6_100, 5_000);
    assert!(ascii.contains("BLOB"));
    assert!(ascii.contains("G2 3B A:2048px@(95,72) M:0.6 F:0.8 B:0.5ms"));
    let md = fleet.format_markdown(6_100, 5_000);
    assert!(md.contains("| BLOB |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(6_100, 5_000);
    assert!(json.contains(
        "\"color_blob_metrics\":{\"mask_us\":600,\"morph_us\":800,\"blob_us\":500,\"total_us\":1900,\"blob_count\":3,\"largest_area_px\":2048,\"largest_cx\":95,\"largest_cy\":72,\"gate_id\":2,\"flags\":7,\"locked\":true,\"morph_erode\":true,\"morph_dilate\":true,\"saturated\":false,\"roi_active\":false}"
    ));
    let web_json = fleet.to_web_status_json(6_100, 5_000, None);
    assert!(web_json.contains(
        "\"color_blob\":{\"mask_us\":600,\"morph_us\":800,\"blob_us\":500,\"total_us\":1900,\"blob_count\":3,\"largest_area_px\":2048"
    ));
    assert!(web_json.contains("\"locked\":true,\"morph_erode\":true,\"morph_dilate\":true"));

    // CSV (126 columns).
    let csv = fleet.to_csv(6_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 126);
    assert_eq!(row.len(), 126);
    assert_eq!(header[112], "blob_mask_us");
    assert_eq!(header[120], "blob_flags");
    assert_eq!(row[112], "600");
    assert_eq!(row[113], "800");
    assert_eq!(row[114], "500");
    assert_eq!(row[115], "3");
    assert_eq!(row[116], "2048");
    assert_eq!(row[117], "95");
    assert_eq!(row[118], "72");
    assert_eq!(row[119], "2");
    assert_eq!(row[120], "7");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_color_blob_stage_us{device=\"blob-1\",stage=\"mask\"} 600\n"));
    assert!(om.contains("mcu_color_blob_stage_us{device=\"blob-1\",stage=\"morph\"} 800\n"));
    assert!(om.contains("mcu_color_blob_stage_us{device=\"blob-1\",stage=\"blob\"} 500\n"));
    assert!(om.contains("mcu_color_blob_count{device=\"blob-1\"} 3\n"));
    assert!(om.contains("mcu_color_blob_largest_area_px{device=\"blob-1\"} 2048\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_color_blob_count{device=\"blob-1\"} 3\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(6_100, 5_000, false);
    assert!(dash.contains("BLOB  G2 3B A:2048px@(95,72) M:0.6 F:0.8 B:0.5ms"));
    let html = fleet.render_html_report(6_100, 5_000);
    assert!(html.contains("<b>BLOB</b>G2 3B A:2048px@(95,72) M:0.6 F:0.8 B:0.5ms"));
}
