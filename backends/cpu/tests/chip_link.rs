//! Zero-alloc tests for `LinkMetrics` (`tag = 0x0A`), `ChipTelemetry` opt-in `0x0A` scheduling,
//! and host `FleetTelemetry` table / Markdown / JSON / CSV / OpenMetrics / dashboard integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT,
    TAG_PIPELINE_BUDGET, TAG_POWER_METRICS, TAG_STREAM_INFO, TAG_SYSTEM_METRICS, WIRE_VERSION,
    WireError,
};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics, PowerMetrics, StrBuf, StreamInfo,
    SystemMetrics, TelemetryExtras, ThroughputMeter,
};

#[test]
fn link_metrics_0x0a_round_trips_36_bytes_bridges_throughput_and_formats_hud_zero_alloc() {
    assert_eq!(LinkMetrics::WIRE_LEN, 36);
    assert_eq!(LinkMetrics::EMPTY.rx_error_permille(), 0);
    assert_eq!(LinkMetrics::EMPTY.busy_drop_permille(), 0);

    let mut tx_meter = ThroughputMeter::with_config(1_000_000, 0);
    let mut rx_meter = ThroughputMeter::with_config(1_000_000, 0);
    tx_meter.record_span_us(1_000_000, 1_400_000, 1_000);
    rx_meter.record_span_us(1_000_000, 420_000, 500);

    let mut link = LinkMetrics::from_throughput(&tx_meter, &rx_meter);
    link.rx_errors = 5;
    link.busy_drops = 10;
    link.reconnects = 2;
    link.flags = LinkMetrics::FLAG_CONNECTED | LinkMetrics::FLAG_DEGRADED;
    link.rtt_us = 1_240;

    let mut wire = [0u8; LinkMetrics::WIRE_LEN];
    let mut hud = StrBuf::<80>::new();
    let mut hud_clean = StrBuf::<48>::new();
    let mut hud_short = StrBuf::<8>::new();

    let ((len, decoded, ok_hud, ok_clean, ok_short), allocated) = counted(|| {
        let len = link.encode(&mut wire).unwrap();
        let decoded = LinkMetrics::decode(&wire[..len]).unwrap();
        let ok_hud = link.format_hud(&mut hud);
        let ok_clean =
            LinkMetrics::from_throughput(&tx_meter, &rx_meter).format_hud(&mut hud_clean);
        let ok_short = link.format_hud(&mut hud_short);
        (len, decoded, ok_hud, ok_clean, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, LinkMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_LINK_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, link);
    assert!(decoded.is_connected());
    assert!(decoded.is_degraded());
    assert_eq!(decoded.rx_error_permille(), 10); // 5 / 505 = 9.9‰ -> 10
    assert_eq!(decoded.busy_drop_permille(), 10); // 10 / 1010 = 9.9‰ -> 10

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "TX:1.4MB/s RX:420KB/s ERR:5 DRP:10 RC:2 RTT:1.2ms"
    );
    assert!(ok_clean);
    assert_eq!(hud_clean.as_str(), "TX:1.4MB/s RX:420KB/s");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad reserved frames rejected.
    assert_eq!(LinkMetrics::decode(&wire[..35]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x09;
    assert_eq!(LinkMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_res = wire;
    bad_res[30] = 1;
    assert_eq!(LinkMetrics::decode(&bad_res), Err(WireError));
    assert_eq!(link.encode(&mut [0u8; 32]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_link_metrics_0x0a_in_9_frame_priority_order_with_zero_alloc() {
    use daedalus_cpu::chip::{ParamSpec, ParamTable, Scalar, ScalarKind};

    const SPECS: [ParamSpec; 1] = [ParamSpec {
        kind: ScalarKind::U8,
        min: Scalar::U8(0),
        max: Scalar::U8(100),
    }];
    let mut params = ParamTable::new(&SPECS, [Scalar::U8(5)]);
    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0)
        .with_system_metrics()
        .with_stream_info()
        .with_power_metrics()
        .with_link_metrics();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics {
        tx_bps: 1_400_000,
        rx_bps: 420_000,
        tx_frames: 1_000,
        rx_frames: 500,
        rx_errors: 1,
        busy_drops: 2,
        reconnects: 1,
        flags: LinkMetrics::FLAG_CONNECTED,
        rtt_us: 800,
    };
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link);

    let mut tx = [0u8; 256];
    let mut tags = [0u8; 12];
    let mut emitted = 0usize;

    let ((), allocated) = counted(|| {
        tel.record_stage(0, 4_000);
        tel.record_stage(1, 6_000);
        tel.record_frame(10_000, 33_333);
        tel.record_fault(500, 1, FaultEvent::SEVERITY_WARN, 1, 0);
        params.set(0, 42u8).unwrap();

        while let Some(len) =
            tel.poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        {
            tags[emitted] = tx[0];
            emitted += 1;
            assert!(len >= 4);
        }
    });

    assert_eq!(allocated, 0);
    assert_eq!(emitted, 9);
    assert_eq!(
        &tags[..9],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_SYSTEM_METRICS,
            TAG_STREAM_INFO,
            TAG_POWER_METRICS,
            TAG_LINK_METRICS,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_link_metrics();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(LinkMetrics::decode(&tx[..n]).unwrap(), link);

    tel.set_emit_link_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_link = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_LINK_METRICS {
            saw_link = true;
        }
    }
    assert!(!saw_link);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn link_metrics_0x0a_flows_into_fleet_table_markdown_json_csv_openmetrics_and_dashboard() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let link = LinkMetrics {
        tx_bps: 1_400_000,
        rx_bps: 420_000,
        tx_frames: 2_000,
        rx_frames: 1_000,
        rx_errors: 3,
        busy_drops: 1,
        reconnects: 2,
        flags: LinkMetrics::FLAG_CONNECTED,
        rtt_us: 1_200,
    };
    let mut raw = [0u8; LinkMetrics::WIRE_LEN];
    let n = link.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::LinkMetrics(link)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::LinkMetrics(link)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-link", 1_000, &raw[..n]).unwrap();

    assert_eq!(fleet.device("board-link").unwrap().link_metrics, Some(link));

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("LINK_KB"));
    assert!(ascii.contains("1400/420"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| LINK_KB |"));
    assert!(md.contains("| 1400/420 |"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"link_metrics\":{\"tx_bps\":1400000,\"rx_bps\":420000,\"tx_frames\":2000,\"rx_frames\":1000,\"rx_errors\":3,\"busy_drops\":1,\"reconnects\":2,\"flags\":1,\"rtt_us\":1200,\"connected\":true,\"degraded\":false}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains(
        "link_tx_bps,link_rx_bps,link_rx_errors,link_busy_drops,link_reconnects,link_rtt_us"
    ));
    assert!(csv.contains(",1400000,420000,3,1,2,1200,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_link_tx_bps{device=\"board-link\"} 1400000\n"));
    assert!(om.contains("mcu_link_rx_bps{device=\"board-link\"} 420000\n"));
    assert!(om.contains("mcu_link_rx_errors_total{device=\"board-link\"} 3\n"));
    assert!(om.contains("mcu_link_rtt_us{device=\"board-link\"} 1200\n"));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(dash.contains("LNK  TX:1.4MB/s RX:420KB/s ERR:3 DRP:1 RC:2 RTT:1.2ms"));
}
