//! End-to-end tests for zero-alloc `#![no_std]` `PowerBudgetMetrics` (tag `0x1A`, `24` B LE)
//! across binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt` HUD formatting,
//! on-chip `web_frame` JSON/OpenMetrics writers, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::web_frame::{
    StatusMetrics, write_openmetrics_with_metrics_no_std, write_status_json_with_metrics_no_std,
};
use daedalus_cpu::chip::wire::{TAG_POWER_BUDGET, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, PowerBudgetMetrics, StrBuf, TelemetryExtras,
};

#[test]
fn power_budget_0x1a_round_trips_24_bytes_and_formats_hud() {
    let pb = PowerBudgetMetrics {
        pack_mv: 11_820,
        soc_permille: 825,
        pack_ma: -1_250,
        die_temp_cdeg: 3_850,
        power_tier: PowerBudgetMetrics::TIER_NOMINAL,
        drive_scale_q8: 255,
        preview_hz_cap: 0,
        flags: PowerBudgetMetrics::FLAG_FUEL_GAUGE_OK | PowerBudgetMetrics::FLAG_RAIL_MON_OK,
        brownout_trips: 0,
        rail_mv: [5_010, 3_305, 1_802],
    };

    assert_eq!(pb.tier_str(), "NOMINAL");
    assert_eq!(pb.soc_permille_opt(), Some(825));
    assert_eq!(pb.die_temp_c_x10(), Some(385));
    assert_eq!(pb.drive_scale_pct(), 100);
    assert!(pb.is_fuel_gauge_ok());
    assert!(pb.is_rail_mon_ok());
    assert!(!pb.is_brownout_active());
    assert!(!pb.is_charging());
    assert!(!pb.is_thermal_derate());
    assert!(!pb.is_low_soc());
    assert!(!pb.is_critical());

    let mut wire = [0u8; 48];
    let n = pb.encode(&mut wire).expect("encode power_budget");
    assert_eq!(n, PowerBudgetMetrics::WIRE_LEN);
    assert_eq!(n, 24);
    assert_eq!(wire[0], TAG_POWER_BUDGET);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(PowerBudgetMetrics::decode(&wire[..n]), Ok(pb));

    // Malformed / boundary checks.
    assert_eq!(PowerBudgetMetrics::decode(&wire[..23]), Err(WireError));
    assert_eq!(PowerBudgetMetrics::decode(&wire[..25]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x19;
    assert_eq!(PowerBudgetMetrics::decode(&bad_tag[..24]), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(PowerBudgetMetrics::decode(&bad_ver[..24]), Err(WireError));
    let mut small = [0u8; 23];
    assert_eq!(pb.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let mut hud = StrBuf::<96>::new();
    assert!(pb.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "NOMINAL 11.8V 82.5% -1250mA DRV:100% T:38.5C BO:0"
    );

    // Critical brownout state & preview cap & empty sentinel.
    let crit = PowerBudgetMetrics {
        pack_mv: 9_640,
        soc_permille: PowerBudgetMetrics::SOC_NA,
        pack_ma: -2_400,
        die_temp_cdeg: -460,
        power_tier: PowerBudgetMetrics::TIER_CRITICAL_SHUTDOWN,
        drive_scale_q8: 0,
        preview_hz_cap: 15,
        flags: PowerBudgetMetrics::FLAG_BROWNOUT_ACTIVE | PowerBudgetMetrics::FLAG_LOW_SOC,
        brownout_trips: 3,
        rail_mv: [4_850, 3_210, 0],
    };
    assert!(crit.is_critical());
    assert_eq!(crit.soc_permille_opt(), None);
    assert_eq!(crit.die_temp_c_x10(), Some(-46));
    assert_eq!(crit.drive_scale_pct(), 0);
    let mut crit_hud = StrBuf::<96>::new();
    assert!(crit.format_hud(&mut crit_hud));
    assert_eq!(
        crit_hud.as_str(),
        "CRIT_SD 9.6V -2400mA DRV:0% CAP:15Hz T:-4.6C BO:3 BROWNOUT!"
    );

    let mut empty_hud = StrBuf::<32>::new();
    assert!(PowerBudgetMetrics::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "PBUD:-");

    // Bare-metal web_frame JSON & OpenMetrics writers include power_budget and strictly omit min.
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
    let metrics = StatusMetrics::EMPTY.with_power_budget(&pb);
    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_with_metrics_no_std(&mut json_buf, &stats, &metrics)
        .expect("no_std status json");
    let json_str = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");
    assert!(json_str.contains(
        "\"power_budget\":{\"pack_mv\":11820,\"soc_permille\":825,\"pack_ma\":-1250,\"die_temp_cdeg\":3850,\"power_tier\":0,\"tier\":\"NOMINAL\",\"drive_scale_q8\":255,\"preview_hz_cap\":0,\"flags\":3,\"brownout_trips\":0,\"rail_mv\":[5010,3305,1802],\"brownout_active\":false}"
    ));
    assert!(!json_str.contains("\"min\""));

    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_with_metrics_no_std(&mut om_buf, &stats, &metrics)
        .expect("no_std openmetrics");
    let om_str = core::str::from_utf8(&om_buf[..on]).expect("utf8 om");
    assert!(om_str.contains("mcu_power_budget_pack_mv 11820\n"));
    assert!(om_str.contains("mcu_power_budget_soc_pct 82.5\n"));
    assert!(om_str.contains("mcu_power_budget_pack_ma -1250\n"));
    assert!(om_str.contains("mcu_power_budget_die_temp_c 38.5\n"));
    assert!(om_str.contains("mcu_power_budget_tier 0\n"));
    assert!(om_str.contains("mcu_power_budget_drive_scale_pct 100\n"));
    assert!(om_str.contains("mcu_power_budget_brownout_trips_total 0\n"));
    assert!(om_str.ends_with("# EOF\n"));
    assert!(!om_str.contains("stat=\"min\""));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn power_budget_0x1a_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0).with_power_budget_metrics();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 130,
        temp_c_x10: 430,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let pb = PowerBudgetMetrics {
        pack_mv: 10_950,
        soc_permille: 412,
        pack_ma: -1_840,
        die_temp_cdeg: 5_120,
        power_tier: PowerBudgetMetrics::TIER_THROTTLE_DRIVE,
        drive_scale_q8: 128,
        preview_hz_cap: 20,
        flags: PowerBudgetMetrics::FLAG_FUEL_GAUGE_OK
            | PowerBudgetMetrics::FLAG_RAIL_MON_OK
            | PowerBudgetMetrics::FLAG_THERMAL_DERATE,
        brownout_trips: 1,
        rail_mv: [5_005, 3_300, 1_800],
    };
    let extras = TelemetryExtras::EMPTY.with_power_budget(&pb);

    tel.record_stage(0, 1_500);
    tel.record_stage(1, 2_500);
    tel.record_frame(4_000, 16_667);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_pb = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::PowerBudgetMetrics(m) = frame {
            assert_eq!(m, pb);
            assert_eq!(named, NamedChipWireFrame::PowerBudgetMetrics(pb));
            saw_pb = true;
        }
        log_writer
            .record(9_000, "pwr-1", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("pwr-1", 9_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_pb);

    // On-demand request + runtime disable.
    tel.request_power_budget_metrics();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested power_budget");
    assert_eq!(PowerBudgetMetrics::decode(&wire[..req_n]).unwrap(), pb);
    tel.set_emit_power_budget_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_POWER_BUDGET {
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
    assert!(ascii.contains("PBUD"));
    assert!(ascii.contains("THR_DRV 11.0V 41.2% -1840mA DRV:50% CAP:20Hz T:51.2C BO:1"));
    let md = fleet.format_markdown(9_100, 5_000);
    assert!(md.contains("| PBUD |"));

    // JSON & Web-UI JSON.
    let json = fleet.to_json(9_100, 5_000);
    assert!(json.contains(
        "\"power_budget_metrics\":{\"pack_mv\":10950,\"soc_permille\":412,\"pack_ma\":-1840,\"die_temp_cdeg\":5120,\"power_tier\":2,\"tier\":\"THR_DRV\",\"drive_scale_q8\":128,\"drive_scale_pct\":50,\"preview_hz_cap\":20,\"flags\":19,\"brownout_trips\":1,\"rail_mv\":[5005,3300,1800],\"fuel_gauge_ok\":true,\"rail_mon_ok\":true,\"brownout_active\":false,\"charging\":false,\"thermal_derate\":true,\"low_soc\":false}"
    ));
    let web_json = fleet.to_web_status_json(9_100, 5_000, None);
    assert!(web_json.contains(
        "\"power_budget\":{\"pack_mv\":10950,\"soc_permille\":412,\"pack_ma\":-1840,\"die_temp_cdeg\":5120,\"power_tier\":2,\"tier\":\"THR_DRV\""
    ));

    // CSV (176 columns).
    let csv = fleet.to_csv(9_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), 176);
    assert_eq!(row.len(), 176);
    assert_eq!(header[159], "pbud_pack_mv");
    assert_eq!(header[170], "pbud_rail2_mv");
    assert_eq!(row[159], "10950");
    assert_eq!(row[160], "412");
    assert_eq!(row[161], "-1840");
    assert_eq!(row[162], "5120");
    assert_eq!(row[163], "2");
    assert_eq!(row[164], "128");
    assert_eq!(row[165], "20");
    assert_eq!(row[166], "19");
    assert_eq!(row[167], "1");
    assert_eq!(row[168], "5005");
    assert_eq!(row[169], "3300");
    assert_eq!(row[170], "1800");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_power_budget_pack_mv{device=\"pwr-1\"} 10950\n"));
    assert!(om.contains("mcu_power_budget_soc_pct{device=\"pwr-1\"} 41.2\n"));
    assert!(om.contains("mcu_power_budget_pack_ma{device=\"pwr-1\"} -1840\n"));
    assert!(om.contains("mcu_power_budget_tier{device=\"pwr-1\"} 2\n"));
    assert!(om.contains("mcu_power_budget_drive_scale_pct{device=\"pwr-1\"} 50\n"));
    assert!(om.contains("mcu_power_budget_brownout_trips_total{device=\"pwr-1\"} 1\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_power_budget_brownout_trips_total{device=\"pwr-1\"} 1\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(9_100, 5_000, false);
    assert!(dash.contains("PBUD  THR_DRV 11.0V 41.2% -1840mA DRV:50% CAP:20Hz T:51.2C BO:1"));
    let html = fleet.render_html_report(9_100, 5_000);
    assert!(html.contains("<b>PBUD</b>THR_DRV 11.0V 41.2% -1840mA DRV:50% CAP:20Hz T:51.2C BO:1"));
}
