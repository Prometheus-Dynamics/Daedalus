//! End-to-end tests for zero-alloc `#![no_std]` `FlowMetrics` (tag `0x12`, `28` B LE) across
//! binary wire framing, Q4 fixed-point conversion, `ChipTelemetry` scheduling, zero-`core::fmt`
//! HUD formatting, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::wire::{TAG_FLOW_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{ChipTelemetry, DeviceContext, FlowMetrics, StrBuf, TelemetryExtras};

#[test]
fn flow_metrics_0x12_round_trips_28_bytes_converts_q4_and_formats_hud() {
    let flow = FlowMetrics {
        corners_found: 120,
        tracks_ok: 96,
        inliers: 88,
        blobs_found: 4,
        ego_dx_q4: -56, // -3.5 px
        ego_dy_q4: 20,  // +1.25 -> +1.3 px
        mad_q4: 13,     // 0.8125 -> 0.8 px
        detect_us: 620,
        track_us: 810,
        flags: FlowMetrics::FLAG_FLOW_VALID
            | FlowMetrics::FLAG_PYRAMID_USED
            | FlowMetrics::FLAG_RANSAC_OK
            | FlowMetrics::FLAG_BLOBS_ACTIVE,
    };

    assert!(flow.is_flow_valid());
    assert!(flow.is_pyramid_used());
    assert!(flow.is_ransac_ok());
    assert!(flow.is_blobs_active());
    assert!(!flow.is_low_texture());
    assert!(!flow.is_saturated());
    assert_eq!(flow.total_us(), 1_430);
    assert_eq!(flow.inlier_permille(), 917); // 88 / 96 = 916.67 -> 917 permille
    assert_eq!(flow.ego_dx_tenths_px(), -35);
    assert_eq!(flow.ego_dy_tenths_px(), 13);
    assert_eq!(flow.mad_tenths_px(), 8);

    // 28-byte deterministic LE wire encode/decode.
    let mut wire = [0u8; 64];
    let n = flow.encode(&mut wire).expect("encode flow");
    assert_eq!(n, FlowMetrics::WIRE_LEN);
    assert_eq!(n, 28);
    assert_eq!(wire[0], TAG_FLOW_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(FlowMetrics::decode(&wire[..n]), Ok(flow));

    // Malformed / boundary checks.
    assert_eq!(FlowMetrics::decode(&wire[..27]), Err(WireError));
    assert_eq!(FlowMetrics::decode(&wire[..29]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x11;
    assert_eq!(FlowMetrics::decode(&bad_tag[..28]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(FlowMetrics::decode(&bad_ver[..28]), Err(WireError));
    let mut small = [0u8; 27];
    assert_eq!(flow.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting (>= 1ms uses ms tenths).
    let mut hud = StrBuf::<96>::new();
    assert!(flow.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "C:120 T:96 I:88 B:4 V:(-3.5,1.3)px MAD:0.8px 1.4ms"
    );

    // Empty emits FLOW:-.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(FlowMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "FLOW:-");

    // Extreme i16::MIN Q4 does not overflow or panic.
    let extreme = FlowMetrics {
        ego_dx_q4: i16::MIN,
        ego_dy_q4: i16::MAX,
        mad_q4: u16::MAX,
        detect_us: 300,
        track_us: 200,
        flags: FlowMetrics::FLAG_FLOW_VALID,
        ..FlowMetrics::EMPTY
    };
    assert_eq!(extreme.ego_dx_tenths_px(), -20_480);
    let mut hud2 = StrBuf::<96>::new();
    assert!(extreme.format_hud(&mut hud2));
    assert!(hud2.as_str().ends_with(" 500us"));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn flow_metrics_0x12_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0).with_flow_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 30,
        temp_c_x10: 410,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let flow = FlowMetrics {
        corners_found: 80,
        tracks_ok: 64,
        inliers: 60,
        blobs_found: 3,
        ego_dx_q4: -32, // -2.0 px
        ego_dy_q4: 16,  // +1.0 px
        mad_q4: 8,      // 0.5 px
        detect_us: 450,
        track_us: 750,
        flags: FlowMetrics::FLAG_FLOW_VALID | FlowMetrics::FLAG_RANSAC_OK,
    };
    let extras = TelemetryExtras::EMPTY.with_flow(&flow);

    tel.record_stage(0, 4_000);
    tel.record_stage(1, 6_000);
    tel.record_frame(10_000, 33_333);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_flow = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::FlowMetrics(f) = frame {
            assert_eq!(f, flow);
            assert_eq!(named, NamedChipWireFrame::FlowMetrics(flow));
            saw_flow = true;
        }
        log_writer
            .record(3_000, "tracker-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("tracker-1", 3_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_flow);

    // On-demand request + runtime disable.
    tel.request_flow_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested flow");
    assert_eq!(FlowMetrics::decode(&wire[..req_n]).unwrap(), flow);
    tel.set_emit_flow_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_FLOW_METRICS {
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
    let ascii = fleet.format_table(3_100, 5_000);
    assert!(ascii.contains("FLOW"));
    assert!(ascii.contains("C:80 T:64 I:60 B:3 V:(-2.0,1.0)px MAD:0.5px 1.2ms"));
    let md = fleet.format_markdown(3_100, 5_000);
    assert!(md.contains("| FLOW |"));

    // JSON.
    let json = fleet.to_json(3_100, 5_000);
    assert!(
        json.contains("\"flow_metrics\":{\"corners_found\":80,\"tracks_ok\":64,\"inliers\":60")
    );
    assert!(json.contains("\"ego_dx_q4\":-32,\"ego_dy_q4\":16,\"mad_q4\":8"));
    assert!(json.contains("\"detect_us\":450,\"track_us\":750,\"total_us\":1200"));

    // CSV (header & row counts match, flow columns present).
    let csv = fleet.to_csv(3_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), row.len());
    assert_eq!(header[81], "flow_corners");
    assert_eq!(header[90], "flow_flags");
    assert_eq!(row[81], "80");
    assert_eq!(row[82], "64");
    assert_eq!(row[83], "60");
    assert_eq!(row[84], "3");
    assert_eq!(row[85], "-32");
    assert_eq!(row[88], "450");
    assert_eq!(row[89], "750");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_flow_features{device=\"tracker-1\",kind=\"corners\"} 80\n"));
    assert!(om.contains("mcu_flow_features{device=\"tracker-1\",kind=\"inliers\"} 60\n"));
    assert!(om.contains("mcu_flow_egomotion_px{device=\"tracker-1\",axis=\"dx\"} -2.0\n"));
    assert!(om.contains("mcu_flow_egomotion_px{device=\"tracker-1\",axis=\"dy\"} 1.0\n"));
    assert!(om.contains("mcu_flow_mad_px{device=\"tracker-1\"} 0.5\n"));
    assert!(om.contains("mcu_flow_duration_us{device=\"tracker-1\",stage=\"detect\"} 450\n"));
    assert!(om.contains("mcu_flow_duration_us{device=\"tracker-1\",stage=\"track\"} 750\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_flow_mad_px{device=\"tracker-1\"} 0.5\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(3_100, 5_000, false);
    assert!(dash.contains("FLOW  C:80 T:64 I:60 B:3 V:(-2.0,1.0)px MAD:0.5px 1.2ms"));
    let html = fleet.render_html_report(3_100, 5_000);
    assert!(html.contains("<b>FLOW</b>C:80 T:64 I:60 B:3 V:(-2.0,1.0)px MAD:0.5px 1.2ms"));
}
