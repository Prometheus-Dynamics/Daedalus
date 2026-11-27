//! End-to-end tests for zero-alloc `#![no_std]` `SafetyWatchdogMetrics` (tag `0x19`, `24` B LE)
//! across binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting,
//! on-chip `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_SAFETY_WATCHDOG, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, SafetyWatchdogMetrics, StrBuf, TelemetryExtras,
};

#[test]
fn safety_watchdog_0x19_round_trips_24_bytes_and_formats_hud() {
    let sf = SafetyWatchdogMetrics {
        watchdog_state: SafetyWatchdogMetrics::STATE_OK,
        nearest_sector_idx: 3,
        flags: SafetyWatchdogMetrics::FLAG_POSE_FRESH
            | SafetyWatchdogMetrics::FLAG_RADAR_FRESH
            | SafetyWatchdogMetrics::FLAG_OBSTACLE_WARN,
        nearest_obstacle_mm: 650,
        clear_streak: 12,
        pose_age_us: 4_200,
        radar_age_us: 6_500,
        estop_count: 1,
    };

    assert_eq!(sf.state_str(), "OK");
    assert!(sf.is_pose_fresh());
    assert!(sf.is_radar_fresh());
    assert!(!sf.is_estop_active());
    assert!(!sf.is_manual_override());
    assert!(sf.is_obstacle_warn());

    let mut wire = [0u8; 48];
    let n = sf.encode(&mut wire).expect("encode safety_watchdog");
    assert_eq!(n, SafetyWatchdogMetrics::WIRE_LEN);
    assert_eq!(n, 24);
    assert_eq!(wire[0], TAG_SAFETY_WATCHDOG);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(SafetyWatchdogMetrics::decode(&wire[..n]), Ok(sf));

    // Malformed / boundary checks.
    assert_eq!(SafetyWatchdogMetrics::decode(&wire[..23]), Err(WireError));
    assert_eq!(SafetyWatchdogMetrics::decode(&wire[..25]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x18;
    assert_eq!(
        SafetyWatchdogMetrics::decode(&bad_tag[..24]),
        Err(WireError)
    );
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(
        SafetyWatchdogMetrics::decode(&bad_ver[..24]),
        Err(WireError)
    );
    let mut bad_res = wire;
    bad_res[10] = 1; // reserved u16 non-zero
    assert_eq!(
        SafetyWatchdogMetrics::decode(&bad_res[..24]),
        Err(WireError)
    );
    let mut small = [0u8; 23];
    assert_eq!(sf.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(sf.format_hud(&mut hud));
    assert_eq!(hud.as_str(), "OK OBS:650mm@S3 P:4.2ms R:6.5ms E:1 C:12");

    // E-stop active state & sub-ms formatting & empty sentinel.
    let estop = SafetyWatchdogMetrics {
        watchdog_state: SafetyWatchdogMetrics::STATE_OBSTACLE_ESTOP,
        nearest_sector_idx: SafetyWatchdogMetrics::SECTOR_NONE,
        flags: SafetyWatchdogMetrics::FLAG_ESTOP_ACTIVE,
        nearest_obstacle_mm: 180,
        clear_streak: 0,
        pose_age_us: 850,
        radar_age_us: 900,
        estop_count: 3,
    };
    assert!(estop.is_estop_active());
    assert_eq!(estop.state_str(), "OBS_ESTOP");
    let mut estop_hud = StrBuf::<96>::new();
    assert!(estop.format_hud(&mut estop_hud));
    assert_eq!(
        estop_hud.as_str(),
        "OBS_ESTOP OBS:180mm P:850us R:900us E:3 ESTOP!"
    );

    let mut empty_hud = StrBuf::<32>::new();
    assert!(SafetyWatchdogMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "SAFE:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include safety and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_safety(&sf);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"safety\":{\"watchdog_state\":1,\"state\":\"OK\",\"nearest_sector_idx\":3,\"flags\":19,\"nearest_obstacle_mm\":650,\"clear_streak\":12,\"pose_age_us\":4200,\"radar_age_us\":6500,\"estop_count\":1,\"estop_active\":false}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_safety_watchdog_state 1\n"));
    assert!(om_str.contains("mcu_safety_nearest_obstacle_mm 650\n"));
    assert!(om_str.contains("mcu_safety_pose_age_us 4200\n"));
    assert!(om_str.contains("mcu_safety_radar_age_us 6500\n"));
    assert!(om_str.contains("mcu_safety_clear_streak 12\n"));
    assert!(om_str.contains("mcu_safety_estops_total 1\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn safety_watchdog_0x19_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_safety_watchdog_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 130,
        temp_c_x10: 430,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let sf = SafetyWatchdogMetrics {
        watchdog_state: SafetyWatchdogMetrics::STATE_RECOVERING,
        nearest_sector_idx: 2,
        flags: SafetyWatchdogMetrics::FLAG_POSE_FRESH
            | SafetyWatchdogMetrics::FLAG_RADAR_FRESH
            | SafetyWatchdogMetrics::FLAG_OBSTACLE_WARN,
        nearest_obstacle_mm: 520,
        clear_streak: 7,
        pose_age_us: 3_100,
        radar_age_us: 5_400,
        estop_count: 2,
    };
    let extras = TelemetryExtras::EMPTY.with_safety(&sf);

    tel.record_stage(0, 1_500);
    tel.record_stage(1, 2_500);
    tel.record_frame(4_000, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_sf = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::SafetyWatchdogMetrics(m) = frame {
            assert_eq!(m, sf);
            assert_eq!(named, NamedChipWireFrame::SafetyWatchdogMetrics(sf));
            saw_sf = true;
        }
        log_writer
            .record(9_000, "guard-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("guard-1", 9_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_sf);

    // On-demand request + runtime disable.
    tel.request_safety_watchdog_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested safety_watchdog");
    assert_eq!(SafetyWatchdogMetrics::decode(&wire[..req_n]).unwrap(), sf);
    tel.set_emit_safety_watchdog_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_SAFETY_WATCHDOG {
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
    assert!(ascii.contains("SAFE"));
    assert!(ascii.contains("RECOVER OBS:520mm@S2 P:3.1ms R:5.4ms E:2 C:7"));
    let md = fleet.format_markdown(9_100, 5_000);
    assert!(md.contains("| SAFE |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(9_100, 5_000);
    assert!(json.contains(
        "\"safety_watchdog_metrics\":{\"watchdog_state\":4,\"state\":\"RECOVER\",\"nearest_sector_idx\":2,\"flags\":19,\"nearest_obstacle_mm\":520,\"clear_streak\":7,\"pose_age_us\":3100,\"radar_age_us\":5400,\"estop_count\":2,\"pose_fresh\":true,\"radar_fresh\":true,\"estop_active\":false,\"manual_override\":false,\"obstacle_warn\":true}"
    ));
    let web_json = fleet.to_web_status_json(9_100, 5_000, None);
    assert!(web_json.contains(
        "\"safety\":{\"watchdog_state\":4,\"state\":\"RECOVER\",\"nearest_sector_idx\":2,\"flags\":19,\"nearest_obstacle_mm\":520,\"clear_streak\":7,\"pose_age_us\":3100,\"radar_age_us\":5400,\"estop_count\":2"
    ));

    // CSV (164 columns).
    let csv = fleet.to_csv(9_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 164);
    assert_eq!(row.len(), 164);
    assert_eq!(header[151], "safe_state");
    assert_eq!(header[158], "safe_estop_count");
    assert_eq!(row[151], "4");
    assert_eq!(row[152], "2");
    assert_eq!(row[153], "19");
    assert_eq!(row[154], "520");
    assert_eq!(row[155], "7");
    assert_eq!(row[156], "3100");
    assert_eq!(row[157], "5400");
    assert_eq!(row[158], "2");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_safety_watchdog_state{device=\"guard-1\"} 4\n"));
    assert!(om.contains("mcu_safety_nearest_obstacle_mm{device=\"guard-1\"} 520\n"));
    assert!(om.contains("mcu_safety_pose_age_us{device=\"guard-1\"} 3100\n"));
    assert!(om.contains("mcu_safety_radar_age_us{device=\"guard-1\"} 5400\n"));
    assert!(om.contains("mcu_safety_clear_streak{device=\"guard-1\"} 7\n"));
    assert!(om.contains("mcu_safety_estops_total{device=\"guard-1\"} 2\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_safety_estops_total{device=\"guard-1\"} 2\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(9_100, 5_000, false);
    assert!(dash.contains("SAFE  RECOVER OBS:520mm@S2 P:3.1ms R:5.4ms E:2 C:7"));
    let html = fleet.render_html_report(9_100, 5_000);
    assert!(html.contains("<b>SAFE</b>RECOVER OBS:520mm@S2 P:3.1ms R:5.4ms E:2 C:7"));
}
