//! End-to-end tests for zero-alloc `#![no_std]` `CycleProfile` (tag `0x11`, `72` B LE) across
//! hardware cycle conversion, binary wire framing, `ChipTelemetry` scheduling, zero-`core::fmt`
//! HUD formatting, and all `FleetTelemetry` host exporters.

use daedalus_cpu::chip::wire::{TAG_CYCLE_PROFILE, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, CycleEntry, CycleProfile, DeviceContext, StrBuf, TelemetryExtras,
};

#[test]
fn cycle_profile_0x11_round_trips_72_bytes_converts_cycles_and_formats_hud() {
    let profile = CycleProfile::new(360)
        .with_cycles(CycleProfile::STAGE_RELOCK_EDGE, 0, 6_480)
        .with_cycles(CycleProfile::STAGE_DECODE, 0, 15_120)
        .with_cycles(CycleProfile::STAGE_VALIDATE, 0, 4_320)
        .with_cycles(CycleProfile::STAGE_POSE, 1, 12_600)
        .with_entry(CycleProfile::STAGE_ISP, 1, 1_200, 432)
        .with_entry(CycleProfile::STAGE_OVERLAY, 1, 400, 144)
        .with_entry(CycleProfile::STAGE_COMMIT, 0, 200, 72)
        .with_entry(CycleProfile::STAGE_VSYNC, 0, 800, 288);

    assert_eq!(profile.len(), 8);
    assert!(profile.is_multi_core());
    assert!(!profile.is_truncated());
    assert_eq!(profile.entries[0].us, 18);
    assert_eq!(profile.entries[0].cycles_k, 6);
    assert_eq!(profile.entries[1].us, 42);
    assert_eq!(profile.entries[1].cycles_k, 15);
    assert_eq!(profile.entries[2].us, 12);
    assert_eq!(profile.entries[2].cycles_k, 4);
    assert_eq!(profile.entries[3].us, 35);
    assert_eq!(profile.entries[3].cycles_k, 13);
    assert_eq!(
        profile.total_us(),
        18 + 42 + 12 + 35 + 1_200 + 400 + 200 + 800
    );
    assert_eq!(
        profile.total_cycles_k(),
        6 + 15 + 4 + 13 + 432 + 144 + 72 + 288
    );
    assert_eq!(profile.share_permille(4), 443); // 1200 / 2707 = 443 permille

    // 9th entry marks FLAG_TRUNCATED without panicking.
    let overflowed = profile.with_entry(CycleProfile::STAGE_DMA, 0, 50, 18);
    assert!(overflowed.is_truncated());
    assert_eq!(overflowed.len(), 8);

    // 72-byte deterministic LE wire encode/decode.
    let mut wire = [0u8; 96];
    let n = profile.encode(&mut wire).expect("encode cycle profile");
    assert_eq!(n, CycleProfile::WIRE_LEN);
    assert_eq!(n, 72);
    assert_eq!(wire[0], TAG_CYCLE_PROFILE);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(wire[2], 8);
    assert_eq!(CycleProfile::decode(&wire[..n]), Ok(profile));

    // Malformed / boundary checks.
    assert_eq!(CycleProfile::decode(&wire[..71]), Err(WireError));
    assert_eq!(CycleProfile::decode(&wire[..73]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x10;
    assert_eq!(CycleProfile::decode(&bad_tag[..72]), Err(WireError));
    let mut bad_count = wire;
    bad_count[2] = 9;
    assert_eq!(CycleProfile::decode(&bad_count[..72]), Err(WireError));
    let mut bad_res = wire;
    bad_res[6] = 1;
    assert_eq!(CycleProfile::decode(&bad_res[..72]), Err(WireError));
    let mut small = [0u8; 71];
    assert_eq!(profile.encode(&mut small), Err(WireError));

    // Zero-fmt HUD formatting.
    let short = CycleProfile::new(360)
        .with_entry(CycleProfile::STAGE_RELOCK_EDGE, 0, 18, 6)
        .with_entry(CycleProfile::STAGE_DECODE, 0, 42, 15)
        .with_entry(CycleProfile::STAGE_POSE, 1, 35, 13);
    let mut hud = StrBuf::<128>::new();
    assert!(short.format_hud(&mut hud));
    assert_eq!(
        hud.as_str(),
        "redge:18us(6k)@0 dec:42us(15k)@0 pose:35us(13k)@1 TOT:95us 360MHz"
    );

    // Empty profile emits CYC:-.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(CycleProfile::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "CYC:-");

    // In-place push and CycleEntry::from_cycles saturation.
    let mut p = CycleProfile::new(0);
    assert!(p.push(CycleEntry::from_cycles(
        CycleProfile::STAGE_CSI,
        0,
        u32::MAX,
        0
    )));
    assert_eq!(p.entries[0].cycles_k, u16::MAX);
    assert_eq!(p.entries[0].us, 0);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn cycle_profile_0x11_flows_through_chip_telemetry_and_all_fleet_exporters() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetLogWriter, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named, read_fleet_log, summarize,
    };

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0).with_cycle_profile();
    let ctx = DeviceContext {
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 256 * 1024,
        uptime_s: 19,
        temp_c_x10: 425,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let cyc = CycleProfile::new(360)
        .with_entry(CycleProfile::STAGE_RELOCK_EDGE, 0, 18, 6)
        .with_entry(CycleProfile::STAGE_DECODE, 0, 42, 15)
        .with_entry(CycleProfile::STAGE_VALIDATE, 0, 12, 4)
        .with_entry(CycleProfile::STAGE_POSE, 1, 35, 13);
    let extras = TelemetryExtras::EMPTY.with_cycle_profile(&cyc);

    tel.record_stage(0, 4_000);
    tel.record_stage(1, 6_000);
    tel.record_frame(10_000, 33_333);

    let mut fleet = FleetTelemetry::new();
    let mut log_writer = FleetLogWriter::new(Vec::new());
    let mut wire = [0u8; 128];
    let mut saw_cyc = false;
    while let Some(n) = tel.poll_next_device_frame_extras(&ctx, &extras, &mut wire) {
        let frame = decode_chip_frame(&wire[..n]).expect("decode frame");
        let named = decode_chip_frame_named(&[], &wire[..n]).expect("decode named frame");
        if let ChipWireFrame::CycleProfile(c) = frame {
            assert_eq!(c, cyc);
            assert_eq!(named, NamedChipWireFrame::CycleProfile(cyc));
            saw_cyc = true;
        }
        log_writer
            .record(2_000, "node-p4", &wire[..n])
            .expect("log entry");
        fleet
            .ingest_bytes("node-p4", 2_000, &wire[..n])
            .expect("ingest");
    }
    assert!(saw_cyc);

    // On-demand request + runtime disable.
    tel.request_cycle_profile();
    let req_n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .expect("requested cycle profile");
    assert_eq!(CycleProfile::decode(&wire[..req_n]).unwrap(), cyc);
    tel.set_emit_cycle_profile(false);
    tel.request_reconnect_sync();
    let mut saw_after_disable = false;
    while tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut wire)
        .is_some()
    {
        if wire[0] == TAG_CYCLE_PROFILE {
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
    let ascii = fleet.format_table(2_100, 5_000);
    assert!(ascii.contains("CYC"));
    assert!(ascii.contains(
        "redge:18us(6k)@0 dec:42us(15k)@0 val:12us(4k)@0 pose:35us(13k)@1 TOT:107us 360MHz"
    ));
    let md = fleet.format_markdown(2_100, 5_000);
    assert!(md.contains("| CYC |"));
    assert!(md.contains("TOT:107us 360MHz"));

    // JSON.
    let json = fleet.to_json(2_100, 5_000);
    assert!(json.contains("\"cycle_profile\":{\"cpu_mhz\":360,\"count\":4,"));
    assert!(json.contains("\"name\":\"relock_edge\",\"core_id\":0,\"us\":18,\"cycles_k\":6"));
    assert!(json.contains("\"name\":\"pose\",\"core_id\":1,\"us\":35,\"cycles_k\":13"));
    assert!(json.contains("\"total_us\":107,\"total_cycles_k\":38"));

    // CSV (header & row counts match, cycle columns present).
    let csv = fleet.to_csv(2_100, 5_000);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let row: Vec<&str> = lines.next().expect("row").split(',').collect();
    assert_eq!(header.len(), row.len());
    assert_eq!(header[76], "cycle_count");
    assert_eq!(header[80], "cycle_summary");
    assert_eq!(row[76], "4");
    assert_eq!(row[77], "107");
    assert_eq!(row[78], "38");
    assert_eq!(row[79], "360");

    // OpenMetrics & Prometheus.
    let om = fleet.format_openmetrics();
    assert!(
        om.contains("mcu_cycle_stage_us{device=\"node-p4\",stage=\"relock_edge\",core=\"0\"} 18\n")
    );
    assert!(
        om.contains("mcu_cycle_stage_kcycles{device=\"node-p4\",stage=\"pose\",core=\"1\"} 13\n")
    );
    assert!(om.contains("mcu_cycle_total_us{device=\"node-p4\",cpu_mhz=\"360\"} 107\n"));
    assert!(om.ends_with("# EOF\n"));
    let prom = fleet.format_prometheus();
    assert!(prom.contains("mcu_cycle_total_us{device=\"node-p4\",cpu_mhz=\"360\"} 107\n"));
    assert!(!prom.contains("# EOF"));

    // Terminal dashboard & HTML report.
    let dash = fleet.render_terminal_dashboard(2_100, 5_000, false);
    assert!(dash.contains("CYC   redge:18us(6k)@0"));
    let html = fleet.render_html_report(2_100, 5_000);
    assert!(html.contains("<b>CYC</b>redge:18us(6k)@0"));
}
