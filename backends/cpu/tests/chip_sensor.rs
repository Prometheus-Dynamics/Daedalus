//! Zero-alloc tests for `SensorMetrics` (`tag = 0x0B`), `ChipTelemetry` opt-in `0x0B` scheduling,
//! and host `FleetTelemetry` table / Markdown / JSON / CSV / OpenMetrics / dashboard integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT,
    TAG_PIPELINE_BUDGET, TAG_POWER_METRICS, TAG_SENSOR_METRICS, TAG_STREAM_INFO,
    TAG_SYSTEM_METRICS, WIRE_VERSION, WireError,
};
use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics, PowerMetrics, SensorMetrics, StrBuf,
    StreamInfo, SystemMetrics, TelemetryExtras,
};

#[test]
fn sensor_metrics_0x0b_round_trips_20_bytes_honors_bitflags_and_formats_hud_zero_alloc() {
    assert_eq!(SensorMetrics::WIRE_LEN, 20);
    assert!(SensorMetrics::EMPTY.is_empty());
    assert_eq!(SensorMetrics::EMPTY.roll_cdeg(), None);
    assert_eq!(SensorMetrics::EMPTY.pitch_cdeg(), None);
    assert_eq!(SensorMetrics::EMPTY.yaw_cdeg(), None);
    assert_eq!(SensorMetrics::EMPTY.mag_heading_cdeg(), None);
    assert_eq!(SensorMetrics::EMPTY.pressure_pa(), None);
    assert_eq!(SensorMetrics::EMPTY.humidity_pct_x100(), None);

    let full = SensorMetrics::EMPTY
        .with_euler(-1_245, 342, 9_000)
        .with_mag_heading(27_452)
        .with_pressure(101_325)
        .with_humidity(4_852);
    let partial = SensorMetrics::EMPTY
        .with_attitude(-55, 1_205)
        .with_pressure(99_840);

    let mut wire = [0u8; SensorMetrics::WIRE_LEN];
    let mut hud_full = StrBuf::<80>::new();
    let mut hud_partial = StrBuf::<48>::new();
    let mut hud_empty = StrBuf::<16>::new();
    let mut hud_short = StrBuf::<8>::new();

    let ((len, decoded, ok_full, ok_partial, ok_empty, ok_short), allocated) = counted(|| {
        let len = full.encode(&mut wire).unwrap();
        let decoded = SensorMetrics::decode(&wire[..len]).unwrap();
        let ok_full = full.format_hud(&mut hud_full);
        let ok_partial = partial.format_hud(&mut hud_partial);
        let ok_empty = SensorMetrics::EMPTY.format_hud(&mut hud_empty);
        let ok_short = full.format_hud(&mut hud_short);
        (len, decoded, ok_full, ok_partial, ok_empty, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, SensorMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_SENSOR_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, full);
    assert!(!decoded.is_empty());
    assert_eq!(decoded.flags, SensorMetrics::ALL_FLAGS);
    assert_eq!(decoded.roll_cdeg(), Some(-1_245));
    assert_eq!(decoded.pitch_cdeg(), Some(342));
    assert_eq!(decoded.yaw_cdeg(), Some(9_000));
    assert_eq!(decoded.mag_heading_cdeg(), Some(27_452));
    assert_eq!(decoded.pressure_pa(), Some(101_325));
    assert_eq!(decoded.humidity_pct_x100(), Some(4_852));

    assert!(ok_full);
    assert_eq!(
        hud_full.as_str(),
        "R:-12.5 P:3.4 Y:90.0 HDG:274.5 BARO:1013.3hPa RH:48.5%"
    );
    assert!(ok_partial);
    assert_eq!(hud_partial.as_str(), "R:-0.6 P:12.1 BARO:998.4hPa");
    assert!(ok_empty);
    assert_eq!(hud_empty.as_str(), "SENS:-");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad-tag / bad-reserved frames rejected.
    assert_eq!(SensorMetrics::decode(&wire[..19]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0A;
    assert_eq!(SensorMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(SensorMetrics::decode(&bad_ver), Err(WireError));
    let mut bad_res = wire;
    bad_res[18] = 1;
    assert_eq!(SensorMetrics::decode(&bad_res), Err(WireError));
    assert_eq!(full.encode(&mut [0u8; 16]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_sensor_metrics_0x0b_in_10_frame_priority_order_with_zero_alloc() {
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
        .with_sensor_metrics();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics::EMPTY;
    let sensor = SensorMetrics::EMPTY
        .with_euler(-450, 120, 1_800)
        .with_pressure(101_200)
        .with_humidity(5_120);
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link)
        .with_sensor(&sensor);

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
    assert_eq!(emitted, 10);
    assert_eq!(
        &tags[..10],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_SYSTEM_METRICS,
            TAG_STREAM_INFO,
            TAG_POWER_METRICS,
            TAG_LINK_METRICS,
            TAG_SENSOR_METRICS,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_sensor_metrics();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(SensorMetrics::decode(&tx[..n]).unwrap(), sensor);

    tel.set_emit_sensor_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_sensor = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_SENSOR_METRICS {
            saw_sensor = true;
        }
    }
    assert!(!saw_sensor);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn sensor_metrics_0x0b_flows_into_fleet_table_markdown_json_csv_openmetrics_and_dashboard() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let full = SensorMetrics::EMPTY
        .with_euler(-1_245, 342, 9_000)
        .with_mag_heading(27_450)
        .with_pressure(101_325)
        .with_humidity(4_850);
    let mut raw = [0u8; SensorMetrics::WIRE_LEN];
    let n = full.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::SensorMetrics(full)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::SensorMetrics(full)
    );

    let partial = SensorMetrics::EMPTY.with_pressure(100_500);
    let mut raw_partial = [0u8; SensorMetrics::WIRE_LEN];
    let n_partial = partial.encode(&mut raw_partial).unwrap();

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-imu", 1_000, &raw[..n]).unwrap();
    fleet
        .ingest_bytes("board-baro", 1_050, &raw_partial[..n_partial])
        .unwrap();

    assert_eq!(
        fleet.device("board-imu").unwrap().sensor_metrics,
        Some(full)
    );
    assert_eq!(
        fleet.device("board-baro").unwrap().sensor_metrics,
        Some(partial)
    );

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("SENS"));
    assert!(ascii.contains("R:-12.5 P:3.4 Y:90.0 HDG:274.5 BARO:1013.3hPa RH:48.5%"));
    assert!(ascii.contains("BARO:1005.0hPa"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| SENS |"));
    assert!(md.contains("| BARO:1005.0hPa |"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"sensor_metrics\":{\"roll_cdeg\":-1245,\"pitch_cdeg\":342,\"yaw_cdeg\":9000,\"mag_heading_cdeg\":27450,\"pressure_pa\":101325,\"humidity_pct_x100\":4850,\"flags\":31}"));
    assert!(json.contains("\"sensor_metrics\":{\"roll_cdeg\":null,\"pitch_cdeg\":null,\"yaw_cdeg\":null,\"mag_heading_cdeg\":null,\"pressure_pa\":100500,\"humidity_pct_x100\":null,\"flags\":4}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains(
        "sensor_roll_cdeg,sensor_pitch_cdeg,sensor_yaw_cdeg,sensor_mag_heading_cdeg,sensor_pressure_pa,sensor_humidity_pct_x100"
    ));
    assert!(csv.contains(",-1245,342,9000,27450,101325,4850,"));
    assert!(csv.contains(",,,,,100500,,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_sensor_attitude_deg{device=\"board-imu\",axis=\"roll\"} -12.45\n"));
    assert!(om.contains("mcu_sensor_attitude_deg{device=\"board-imu\",axis=\"pitch\"} 3.42\n"));
    assert!(om.contains("mcu_sensor_attitude_deg{device=\"board-imu\",axis=\"yaw\"} 90.00\n"));
    assert!(om.contains("mcu_sensor_mag_heading_deg{device=\"board-imu\"} 274.50\n"));
    assert!(om.contains("mcu_sensor_pressure_pa{device=\"board-imu\"} 101325\n"));
    assert!(om.contains("mcu_sensor_pressure_pa{device=\"board-baro\"} 100500\n"));
    assert!(om.contains("mcu_sensor_humidity_pct{device=\"board-imu\"} 48.50\n"));
    assert!(!om.contains("mcu_sensor_attitude_deg{device=\"board-baro\""));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(dash.contains("SNS  R:-12.5 P:3.4 Y:90.0 HDG:274.5 BARO:1013.3hPa RH:48.5%"));
    assert!(dash.contains("SNS  BARO:1005.0hPa"));
}
