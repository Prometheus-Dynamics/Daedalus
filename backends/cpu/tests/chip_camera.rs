//! Zero-alloc tests for `CameraMetrics` (`tag = 0x0D`), `ChipTelemetry` opt-in `0x0D` scheduling,
//! and host `FleetTelemetry` ASCII / Markdown / JSON / CSV / OpenMetrics / dashboard / HTML report
//! integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_BOOT_METRICS, TAG_CAMERA_METRICS, TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS,
    TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET, TAG_POWER_METRICS,
    TAG_SENSOR_METRICS, TAG_STREAM_INFO, TAG_SYSTEM_METRICS, WIRE_VERSION, WireError,
};
use daedalus_cpu::chip::{
    BootMetrics, CameraMetrics, ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics,
    PowerMetrics, SensorMetrics, StrBuf, StreamInfo, SystemMetrics, TelemetryExtras,
};

#[test]
fn camera_metrics_0x0d_round_trips_32_bytes_converts_q8_and_formats_hud_zero_alloc() {
    assert_eq!(CameraMetrics::WIRE_LEN, 32);
    assert_eq!(CameraMetrics::q8_to_tenths(256), 10); // 1.0x
    assert_eq!(CameraMetrics::q8_to_tenths(384), 15); // 1.5x
    assert_eq!(CameraMetrics::q8_to_tenths(512), 20); // 2.0x

    let cam = CameraMetrics {
        width: 1280,
        height: 720,
        sensor_fps_x10: 300,
        mean_luma: 118,
        flags: CameraMetrics::FLAG_AE_LOCKED | CameraMetrics::FLAG_AWB_LOCKED,
        exposure_us: 8_340,
        gain_q8: 512,
        disp_boost_q8: 384,
        wb_gains_q8: [307, 256, 358], // ~1.2x, 1.0x, 1.4x
        csi_drops: 2,
        display_underruns: 1,
    };

    let mut wire = [0u8; CameraMetrics::WIRE_LEN];
    let mut hud = StrBuf::<96>::new();
    let mut hud_short = StrBuf::<10>::new();

    let ((len, decoded, ok_hud, ok_short), allocated) = counted(|| {
        let len = cam.encode(&mut wire).unwrap();
        let decoded = CameraMetrics::decode(&wire[..len]).unwrap();
        let ok_hud = decoded.format_hud(&mut hud);
        let ok_short = decoded.format_hud(&mut hud_short);
        (len, decoded, ok_hud, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, CameraMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_CAMERA_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, cam);
    assert!(decoded.is_ae_locked());
    assert!(decoded.is_awb_locked());
    assert!(!decoded.is_test_pattern());
    assert_eq!(decoded.gain_x10(), 20);
    assert_eq!(decoded.disp_boost_x10(), 15);
    assert_eq!(decoded.wb_gains_x10(), [12, 10, 14]);

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "1280x720@30.0 EXP:8.3ms G:2.0x B:1.5x Y:118 WB:1.2/1.0/1.4 CSI:2 UND:1"
    );
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad-tag / bad-version frames rejected.
    assert_eq!(CameraMetrics::decode(&wire[..31]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0C;
    assert_eq!(CameraMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(CameraMetrics::decode(&bad_ver), Err(WireError));
    assert_eq!(cam.encode(&mut [0u8; 24]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_camera_metrics_0x0d_in_12_frame_priority_order_with_zero_alloc() {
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
        .with_camera_metrics();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics::EMPTY;
    let sensor = SensorMetrics::EMPTY;
    let boot = BootMetrics::EMPTY;
    let cam = CameraMetrics {
        width: 800,
        height: 480,
        sensor_fps_x10: 600,
        mean_luma: 120,
        flags: CameraMetrics::FLAG_AE_LOCKED,
        exposure_us: 4_200,
        gain_q8: 256,
        disp_boost_q8: 256,
        wb_gains_q8: [256, 256, 256],
        csi_drops: 0,
        display_underruns: 0,
    };
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link)
        .with_sensor(&sensor)
        .with_boot(&boot)
        .with_camera(&cam);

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
    assert_eq!(emitted, 12);
    assert_eq!(
        &tags[..12],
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
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_camera_metrics();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(CameraMetrics::decode(&tx[..n]).unwrap(), cam);

    tel.set_emit_camera_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_cam = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_CAMERA_METRICS {
            saw_cam = true;
        }
    }
    assert!(!saw_cam);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn camera_metrics_0x0d_flows_into_all_fleet_exporters_and_html_report() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let cam = CameraMetrics {
        width: 1280,
        height: 720,
        sensor_fps_x10: 300,
        mean_luma: 118,
        flags: CameraMetrics::FLAG_AE_LOCKED,
        exposure_us: 8_340,
        gain_q8: 512,
        disp_boost_q8: 384,
        wb_gains_q8: [307, 256, 358],
        csi_drops: 4,
        display_underruns: 2,
    };
    let mut raw = [0u8; CameraMetrics::WIRE_LEN];
    let n = cam.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::CameraMetrics(cam)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::CameraMetrics(cam)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-cam", 1_000, &raw[..n]).unwrap();
    assert_eq!(fleet.device("board-cam").unwrap().camera_metrics, Some(cam));

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("CAM"));
    assert!(ascii.contains("1280x720@30.0/Y118"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| CAM |"));
    assert!(md.contains("| 1280x720@30.0/Y118 |"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"camera_metrics\":{\"width\":1280,\"height\":720,\"sensor_fps_x10\":300,\"exposure_us\":8340,\"gain_q8\":512,\"disp_boost_q8\":384,\"mean_luma\":118,\"wb_gains_q8\":[307,256,358],\"csi_drops\":4,\"display_underruns\":2,\"flags\":1,\"ae_locked\":true,\"awb_locked\":false,\"test_pattern\":false}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains(
        "cam_width,cam_height,cam_fps,cam_exposure_us,cam_gain_q8,cam_disp_boost_q8,cam_mean_luma,cam_wb_r_q8,cam_wb_g_q8,cam_wb_b_q8,cam_csi_drops,cam_display_underruns"
    ));
    assert!(csv.contains(",1280,720,30.0,8340,512,384,118,307,256,358,4,2,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_camera_sensor_fps{device=\"board-cam\"} 30.0\n"));
    assert!(om.contains("mcu_camera_exposure_us{device=\"board-cam\"} 8340\n"));
    assert!(om.contains("mcu_camera_mean_luma{device=\"board-cam\"} 118\n"));
    assert!(om.contains("mcu_camera_csi_drops_total{device=\"board-cam\"} 4\n"));
    assert!(om.contains("mcu_camera_display_underruns_total{device=\"board-cam\"} 2\n"));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(
        dash.contains(
            "CAM  1280x720@30.0 EXP:8.3ms G:2.0x B:1.5x Y:118 WB:1.2/1.0/1.4 CSI:4 UND:2"
        )
    );

    let html = fleet.render_html_report(1_500, 2_000);
    assert!(html.contains(
        "<b>CAM</b>1280x720@30.0 EXP:8.3ms G:2.0x B:1.5x Y:118 WB:1.2/1.0/1.4 CSI:4 UND:2"
    ));
}
