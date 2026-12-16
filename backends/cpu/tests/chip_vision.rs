//! Zero-alloc tests for `VisionMetrics` (`tag = 0x0E`), `ChipTelemetry` opt-in `0x0E` scheduling,
//! and host `FleetTelemetry` ASCII / Markdown / JSON / CSV / OpenMetrics / dashboard / HTML report
//! integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_BOOT_METRICS, TAG_CAMERA_METRICS, TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS,
    TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET, TAG_POWER_METRICS,
    TAG_SENSOR_METRICS, TAG_STREAM_INFO, TAG_SYSTEM_METRICS, TAG_VISION_METRICS, WIRE_VERSION,
    WireError,
};
use daedalus_cpu::chip::{
    BootMetrics, CameraMetrics, ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics,
    PowerMetrics, SensorMetrics, StrBuf, StreamInfo, SystemMetrics, TelemetryExtras, VisionMetrics,
};

#[test]
fn vision_metrics_0x0e_round_trips_32_bytes_checks_flags_and_formats_hud_zero_alloc() {
    assert_eq!(VisionMetrics::WIRE_LEN, 32);
    assert_eq!(VisionMetrics::EMPTY.mode_str(), "IDLE");
    assert_eq!(VisionMetrics::EMPTY.active_us(), 0);

    let vis = VisionMetrics {
        width: 1280,
        height: 720,
        full_us: 14_240,
        trk_us: 1_820,
        detected_count: 3,
        relock_hits: 12,
        fallback_count: 1,
        pose_count: 3,
        subpx_err_x100: 12,
        mode_flags: VisionMetrics::MODE_TRK
            | VisionMetrics::MODE_DIRECT_RELOCK
            | VisionMetrics::MODE_POSE_F32,
    };

    let mut wire = [0u8; VisionMetrics::WIRE_LEN];
    let mut hud = StrBuf::<96>::new();
    let mut hud_short = StrBuf::<10>::new();

    let ((len, decoded, ok_hud, ok_short), allocated) = counted(|| {
        let len = vis.encode(&mut wire).unwrap();
        let decoded = VisionMetrics::decode(&wire[..len]).unwrap();
        let ok_hud = decoded.format_hud(&mut hud);
        let ok_short = decoded.format_hud(&mut hud_short);
        (len, decoded, ok_hud, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, VisionMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_VISION_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, vis);
    assert!(!decoded.is_full());
    assert!(decoded.is_trk());
    assert!(!decoded.is_coarse());
    assert!(decoded.is_direct_relock());
    assert!(decoded.is_pose_f32());
    assert_eq!(decoded.mode_str(), "TRK");
    assert_eq!(decoded.active_us(), 1_820);

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "1280x720 TRK 3T FULL:14.2ms TRK:1.8ms P:3 ERR:0.12px RL:12 FB:1"
    );
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad-tag / bad-reserved frames rejected.
    assert_eq!(VisionMetrics::decode(&wire[..31]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0D;
    assert_eq!(VisionMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(VisionMetrics::decode(&bad_ver), Err(WireError));
    let mut bad_res = wire;
    bad_res[14] = 1;
    assert_eq!(VisionMetrics::decode(&bad_res), Err(WireError));
    assert_eq!(vis.encode(&mut [0u8; 24]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_vision_metrics_0x0e_in_13_frame_priority_order_with_zero_alloc() {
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
        .with_vision_metrics();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics::EMPTY;
    let sensor = SensorMetrics::EMPTY;
    let boot = BootMetrics::EMPTY;
    let cam = CameraMetrics::EMPTY;
    let vis = VisionMetrics {
        width: 1280,
        height: 720,
        full_us: 15_000,
        trk_us: 2_100,
        detected_count: 2,
        relock_hits: 5,
        fallback_count: 1,
        pose_count: 2,
        subpx_err_x100: 8,
        mode_flags: VisionMetrics::MODE_FULL | VisionMetrics::MODE_COARSE,
    };
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link)
        .with_sensor(&sensor)
        .with_boot(&boot)
        .with_camera(&cam)
        .with_vision(&vis);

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
    assert_eq!(emitted, 13);
    assert_eq!(
        &tags[..13],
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
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_vision_metrics();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(VisionMetrics::decode(&tx[..n]).unwrap(), vis);

    tel.set_emit_vision_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_vis = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_VISION_METRICS {
            saw_vis = true;
        }
    }
    assert!(!saw_vis);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn vision_metrics_0x0e_flows_into_all_fleet_exporters_and_html_report() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let vis = VisionMetrics {
        width: 1280,
        height: 720,
        full_us: 14_240,
        trk_us: 1_820,
        detected_count: 3,
        relock_hits: 12,
        fallback_count: 1,
        pose_count: 3,
        subpx_err_x100: 12,
        mode_flags: VisionMetrics::MODE_TRK
            | VisionMetrics::MODE_DIRECT_RELOCK
            | VisionMetrics::MODE_POSE_F32,
    };
    let mut raw = [0u8; VisionMetrics::WIRE_LEN];
    let n = vis.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::VisionMetrics(vis)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::VisionMetrics(vis)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-vis", 1_000, &raw[..n]).unwrap();
    assert_eq!(fleet.device("board-vis").unwrap().vision_metrics, Some(vis));

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("VIS"));
    assert!(ascii.contains("TRK/3T/1.8ms"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| VIS |"));
    assert!(md.contains("| TRK/3T/1.8ms |"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"vision_metrics\":{\"width\":1280,\"height\":720,\"full_us\":14240,\"trk_us\":1820,\"detected_count\":3,\"relock_hits\":12,\"fallback_count\":1,\"pose_count\":3,\"subpx_err_x100\":12,\"mode_flags\":26,\"mode\":\"TRK\",\"full\":false,\"trk\":true,\"coarse\":false,\"direct_relock\":true,\"pose_f32\":true}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains(
        "vis_width,vis_height,vis_full_us,vis_trk_us,vis_detected_count,vis_relock_hits,vis_fallback_count,vis_pose_count,vis_subpx_err_x100,vis_mode_flags"
    ));
    assert!(csv.contains(",1280,720,14240,1820,3,12,1,3,12,26,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_vision_full_us{device=\"board-vis\"} 14240\n"));
    assert!(om.contains("mcu_vision_trk_us{device=\"board-vis\"} 1820\n"));
    assert!(om.contains("mcu_vision_detected_count{device=\"board-vis\"} 3\n"));
    assert!(om.contains("mcu_vision_pose_count{device=\"board-vis\"} 3\n"));
    assert!(om.contains("mcu_vision_subpx_err{device=\"board-vis\"} 0.12\n"));
    assert!(om.contains("mcu_vision_relock_hits_total{device=\"board-vis\"} 12\n"));
    assert!(om.contains("mcu_vision_fallback_total{device=\"board-vis\"} 1\n"));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(dash.contains("VIS  1280x720 TRK 3T FULL:14.2ms TRK:1.8ms P:3 ERR:0.12px RL:12 FB:1"));

    let html = fleet.render_html_report(1_500, 2_000);
    assert!(
        html.contains("<b>VIS</b>1280x720 TRK 3T FULL:14.2ms TRK:1.8ms P:3 ERR:0.12px RL:12 FB:1")
    );
}
