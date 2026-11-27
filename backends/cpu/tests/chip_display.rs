//! End-to-end tests for zero-alloc `#![no_std]` `DisplayMetrics` (tag `0x13`, `32` B LE) across
//! binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting, and all
//! `FleetTelemetry` host exporters (including live web-UI JSON).

use daedalus_cpu::chip::wire::{TAG_DISPLAY_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{ChipTelemetry, DeviceContext, DisplayMetrics, StrBuf, TelemetryExtras};

#[test]
fn display_metrics_0x13_round_trips_32_bytes_and_formats_hud() {
    let disp = DisplayMetrics {
        panel_w: 480,
        panel_h: 800,
        refresh_hz_x10: 600,
        backlight_permille: 800,
        draw_us: 2_100,
        commit_us: 400,
        vsync_wait_us: 800,
        underruns: 1,
        vsync_timeouts: 2,
        touch_x: 240,
        touch_y: 400,
        flags: DisplayMetrics::FLAG_TOUCH_ACTIVE
            | DisplayMetrics::FLAG_TRIPLE_BUF
            | DisplayMetrics::FLAG_VSYNC_LOCKED,
    };

    assert!(disp.is_touch_active());
    assert!(disp.is_triple_buf());
    assert!(disp.is_vsync_locked());
    assert_eq!(disp.total_us(), 3_300);

    let mut wire = [0u8; 64];
    let n = disp.encode(&mut wire).expect("encode display");
    assert_eq!(n, DisplayMetrics::WIRE_LEN);
    assert_eq!(n, 32);
    assert_eq!(wire[0], TAG_DISPLAY_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(DisplayMetrics::decode(&wire[..n]), Ok(disp));

    // Malformed / boundary checks.
    assert_eq!(DisplayMetrics::decode(&wire[..31]), Err(WireError));
    assert_eq!(DisplayMetrics::decode(&wire[..33]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x12;
    assert_eq!(DisplayMetrics::decode(&bad_tag[..32]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(DisplayMetrics::decode(&bad_ver[..32]), Err(WireError));
    let mut small = [0u8; 31];
    assert_eq!(disp.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(disp.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "480x800@60.0Hz BL:80.0% D:2.1 C:0.4 V:0.8ms U:1/2 T:(240,400)"
    );

    // Empty emits DISP:-.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(DisplayMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "DISP:-");
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn display_metrics_0x13_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_display_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 55,
        temp_c_x10: 420,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let disp = DisplayMetrics {
        panel_w: 320,
        panel_h: 240,
        refresh_hz_x10: 600,
        backlight_permille: 750,
        draw_us: 1_500,
        commit_us: 500,
        vsync_wait_us: 300,
        underruns: 0,
        vsync_timeouts: 1,
        touch_x: 160,
        touch_y: 120,
        flags: DisplayMetrics::FLAG_TOUCH_ACTIVE | DisplayMetrics::FLAG_VSYNC_LOCKED,
    };
    let extras = TelemetryExtras::EMPTY.with_display(&disp);

    tel.record_stage(0, 2_000);
    tel.record_stage(1, 3_000);
    tel.record_frame(5_000, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_disp = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::DisplayMetrics(d) = frame {
            assert_eq!(d, disp);
            assert_eq!(named, NamedChipWireFrame::DisplayMetrics(disp));
            saw_disp = true;
        }
        log_writer
            .record(4_000, "panel-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("panel-1", 4_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_disp);

    // On-demand request + runtime disable.
    tel.request_display_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested display");
    assert_eq!(DisplayMetrics::decode(&wire[..req_n]).unwrap(), disp);
    tel.set_emit_display_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_DISPLAY_METRICS {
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
    let ascii = fleet.format_table(4_100, 5_000);
    assert!(ascii.contains("DISP"));
    assert!(ascii.contains("320x240@60.0Hz BL:75.0% D:1.5 C:0.5 V:0.3ms U:0/1 T:(160,120)"));
    let md = fleet.format_markdown(4_100, 5_000);
    assert!(md.contains("| DISP |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(4_100, 5_000);
    assert!(
        json.contains(
            "\"display_metrics\":{\"panel_w\":320,\"panel_h\":240,\"refresh_hz_x10\":600"
        )
    );
    assert!(json.contains("\"touch_x\":160,\"touch_y\":120"));
    let web_json = fleet.to_web_status_json(4_100, 5_000, None);
    assert!(
        web_json.contains("\"display\":{\"panel_w\":320,\"panel_h\":240,\"refresh_hz_x10\":600")
    );
    assert!(web_json.contains("\"touch_active\":true,\"triple_buf\":false,\"vsync_locked\":true"));

    // CSV (108 columns).
    let csv = fleet.to_csv(4_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 108);
    assert_eq!(row.len(), 108);
    assert_eq!(header[91], "disp_panel_w");
    assert_eq!(header[102], "disp_flags");
    assert_eq!(row[91], "320");
    assert_eq!(row[92], "240");
    assert_eq!(row[95], "1500");
    assert_eq!(row[100], "160");
    assert_eq!(row[101], "120");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_display_refresh_hz{device=\"panel-1\"} 60.0\n"));
    assert!(om.contains("mcu_display_backlight_pct{device=\"panel-1\"} 75.0\n"));
    assert!(om.contains("mcu_display_stage_us{device=\"panel-1\",stage=\"draw\"} 1500\n"));
    assert!(om.contains("mcu_display_underruns_total{device=\"panel-1\"} 0\n"));
    assert!(om.contains("mcu_display_vsync_timeouts_total{device=\"panel-1\"} 1\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_display_refresh_hz{device=\"panel-1\"} 60.0\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(4_100, 5_000, false);
    assert!(dash.contains("DISP  320x240@60.0Hz BL:75.0%"));
    let html = fleet.render_html_report(4_100, 5_000);
    assert!(html.contains("<b>DISP</b>320x240@60.0Hz BL:75.0%"));
}
