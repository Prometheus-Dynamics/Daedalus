//! Zero-alloc tests for `StageTimeline` (`tag = 0x0F`), `StageId`, `ChipTelemetry` opt-in `0x0F`
//! scheduling, and host `FleetTelemetry` ASCII / Markdown / JSON / CSV / OpenMetrics / dashboard /
//! HTML report (stacked stage breakdown bar) integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_BOOT_METRICS, TAG_CAMERA_METRICS, TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS,
    TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET, TAG_POWER_METRICS,
    TAG_SENSOR_METRICS, TAG_STAGE_TIMELINE, TAG_STREAM_INFO, TAG_SYSTEM_METRICS,
    TAG_VISION_METRICS, WIRE_VERSION, WireError,
};
use daedalus_cpu::chip::{
    BootMetrics, CameraMetrics, ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics,
    PowerMetrics, SensorMetrics, StageId, StageTimeline, StrBuf, StreamInfo, SystemMetrics,
    TelemetryExtras, VisionMetrics,
};

#[test]
fn stage_timeline_0x0f_round_trips_36_bytes_computes_shares_and_formats_hud_zero_alloc() {
    assert_eq!(StageTimeline::WIRE_LEN, 36);
    assert_eq!(StageTimeline::MAX_STAGES, 6);
    assert_eq!(StageId::from_name("CSI"), Some(StageId::Csi));
    assert_eq!(StageId::from_name("vsync"), Some(StageId::Vsync));
    assert_eq!(StageId::from_name("nope"), None);

    let tl = StageTimeline::EMPTY
        .with_stage(StageId::Csi, 1_200)
        .with_stage(StageId::Isp, 2_400)
        .with_stage(StageId::Detect, 8_600)
        .with_stage(StageId::Overlay, 800)
        .with_stage(StageId::Commit, 400)
        .with_stage(StageId::Vsync, 1_000);

    let mut overflow = tl;
    assert!(!overflow.record(StageId::Pose, 500));
    assert!(overflow.is_truncated());

    let mut wire = [0u8; StageTimeline::WIRE_LEN];
    let mut hud = StrBuf::<96>::new();
    let mut hud_empty = StrBuf::<16>::new();
    let mut hud_short = StrBuf::<10>::new();

    let ((len, decoded, ok_hud, ok_empty, ok_short), allocated) = counted(|| {
        let len = tl.encode(&mut wire).unwrap();
        let decoded = StageTimeline::decode(&wire[..len]).unwrap();
        let ok_hud = decoded.format_hud(&mut hud);
        let ok_empty = StageTimeline::EMPTY.format_hud(&mut hud_empty);
        let ok_short = decoded.format_hud(&mut hud_short);
        (len, decoded, ok_hud, ok_empty, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, StageTimeline::WIRE_LEN);
    assert_eq!(wire[0], TAG_STAGE_TIMELINE);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, tl);
    assert_eq!(decoded.len(), 6);
    assert_eq!(decoded.total_us(), 14_400);
    assert_eq!(decoded.share_permille(2), 597); // 8600 / 14400 = 597.2‰

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:1.0 TOT:14.4ms"
    );
    assert!(ok_empty);
    assert_eq!(hud_empty.as_str(), "STG:-");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad-count / bad-reserved frames rejected.
    assert_eq!(StageTimeline::decode(&wire[..35]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0E;
    assert_eq!(StageTimeline::decode(&bad_tag), Err(WireError));
    let mut bad_cnt = wire;
    bad_cnt[2] = 7;
    assert_eq!(StageTimeline::decode(&bad_cnt), Err(WireError));
    let mut bad_res = wire;
    bad_res[10] = 1;
    assert_eq!(StageTimeline::decode(&bad_res), Err(WireError));
    assert_eq!(tl.encode(&mut [0u8; 24]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_stage_timeline_0x0f_in_14_frame_priority_order_with_zero_alloc() {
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
        .with_link_metrics()
        .with_sensor_metrics()
        .with_boot_metrics()
        .with_camera_metrics()
        .with_vision_metrics()
        .with_stage_timeline();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics::EMPTY;
    let sensor = SensorMetrics::EMPTY;
    let boot = BootMetrics::EMPTY;
    let cam = CameraMetrics::EMPTY;
    let vis = VisionMetrics::EMPTY;
    let tl = StageTimeline::EMPTY
        .with_stage(StageId::Csi, 1_100)
        .with_stage(StageId::Detect, 7_900);
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link)
        .with_sensor(&sensor)
        .with_boot(&boot)
        .with_camera(&cam)
        .with_vision(&vis)
        .with_stage_timeline(&tl);

    let mut tx = [0u8; 256];
    let mut tags = [0u8; 16];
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
    assert_eq!(emitted, 14);
    assert_eq!(
        &tags[..14],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_SYSTEM_METRICS,
            TAG_STREAM_INFO,
            TAG_POWER_METRICS,
            TAG_LINK_METRICS,
            TAG_SENSOR_METRICS,
            TAG_BOOT_METRICS,
            TAG_CAMERA_METRICS,
            TAG_VISION_METRICS,
            TAG_STAGE_TIMELINE,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_stage_timeline();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(StageTimeline::decode(&tx[..n]).unwrap(), tl);

    tel.set_emit_stage_timeline(false);
    tel.request_reconnect_sync();
    let mut saw_tl = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_STAGE_TIMELINE {
            saw_tl = true;
        }
    }
    assert!(!saw_tl);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn stage_timeline_0x0f_flows_into_all_fleet_exporters_and_stacked_html_bar() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let tl = StageTimeline::EMPTY
        .with_stage(StageId::Csi, 1_200)
        .with_stage(StageId::Isp, 2_400)
        .with_stage(StageId::Detect, 8_600)
        .with_stage(StageId::Overlay, 800)
        .with_stage(StageId::Commit, 400)
        .with_stage(StageId::Vsync, 1_000);
    let mut raw = [0u8; StageTimeline::WIRE_LEN];
    let n = tl.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::StageTimeline(tl)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::StageTimeline(tl)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-stg", 1_000, &raw[..n]).unwrap();
    assert_eq!(fleet.device("board-stg").unwrap().stage_timeline, Some(tl));

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("STG"));
    assert!(ascii.contains("csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:1.0 TOT:14.4ms"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| STG |"));
    assert!(md.contains("TOT:14.4ms"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"stage_timeline\":{\"count\":6,\"flags\":0,\"total_us\":14400,\"overrun\":false,\"truncated\":false,\"stages\":[{\"id\":1,\"name\":\"csi\",\"us\":1200,\"share_permille\":83}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains("stage_count,stage_total_us,stage_summary"));
    assert!(csv.contains(",6,14400,csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:1.0 TOT:14.4ms,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_stage_us{device=\"board-stg\",stage=\"csi\"} 1200\n"));
    assert!(om.contains("mcu_stage_us{device=\"board-stg\",stage=\"det\"} 8600\n"));
    assert!(om.contains("mcu_stage_us{device=\"board-stg\",stage=\"vs\"} 1000\n"));
    assert!(om.contains("mcu_stage_total_us{device=\"board-stg\"} 14400\n"));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(dash.contains("STG  csi:1.2 isp:2.4 det:8.6 ovl:0.8 com:0.4 vs:1.0 TOT:14.4ms"));

    let html = fleet.render_html_report(1_500, 2_000);
    assert!(html.contains("STAGE BREAKDOWN"));
    assert!(html.contains("TOT 14.4ms"));
    assert!(html.contains("class=\"stg-bar\""));
    assert!(html.contains(
        "class=\"stg-seg\" style=\"width:59.7%;background:#d29922\" title=\"det: 8.6ms (59.7%)\""
    ));
    assert!(html.contains("csi:1.2ms"));
    assert!(html.contains("vs:1.0ms"));
}
