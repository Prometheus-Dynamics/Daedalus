//! Zero-alloc tests for `BootMetrics` (`tag = 0x0C`), `ResetReason`, `ChipTelemetry` opt-in `0x0C`
//! scheduling, and host `FleetTelemetry` ASCII / Markdown / JSON / CSV / OpenMetrics / dashboard /
//! HTML report integration.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_BOOT_METRICS, TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_LINK_METRICS, TAG_PARAM_PATCH,
    TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET, TAG_POWER_METRICS, TAG_SENSOR_METRICS,
    TAG_STREAM_INFO, TAG_SYSTEM_METRICS, WIRE_VERSION, WireError,
};
use daedalus_cpu::chip::{
    BootMetrics, ChipTelemetry, DeviceContext, FaultEvent, LinkMetrics, PowerMetrics, ResetReason,
    SensorMetrics, StrBuf, StreamInfo, SystemMetrics, TelemetryExtras,
};

#[test]
fn boot_metrics_0x0c_round_trips_32_bytes_converts_u64_uptime_and_formats_hud_zero_alloc() {
    assert_eq!(BootMetrics::WIRE_LEN, 32);
    assert_eq!(ResetReason::from_u8(99), ResetReason::Unknown);
    assert!(!ResetReason::PowerOn.is_abnormal());
    assert!(ResetReason::Watchdog.is_abnormal());
    assert!(ResetReason::Brownout.is_abnormal());
    assert!(ResetReason::Panic.is_abnormal());

    let boot = BootMetrics {
        reset_reason: ResetReason::Watchdog,
        active_slot: 1,
        flags: BootMetrics::FLAG_ROLLBACK | BootMetrics::FLAG_PENDING_VERIFY,
        boot_count: 14,
        crash_count: 2,
        wdt_count: 3,
        firmware_version: BootMetrics::pack_version(1, 4, 9),
        firmware_hash: 0xA1B2_C3D4,
        uptime_ms: 5_000_123_456, // > u32::MAX ms (57.87 days), exact 5_000_123 s
    };

    let mut wire = [0u8; BootMetrics::WIRE_LEN];
    let mut hud = StrBuf::<96>::new();
    let mut hud_short = StrBuf::<10>::new();

    let ((len, decoded, uptime_s, ok_hud, ok_short), allocated) = counted(|| {
        let len = boot.encode(&mut wire).unwrap();
        let decoded = BootMetrics::decode(&wire[..len]).unwrap();
        let uptime_s = decoded.uptime_s();
        let ok_hud = decoded.format_hud(&mut hud);
        let ok_short = decoded.format_hud(&mut hud_short);
        (len, decoded, uptime_s, ok_hud, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, BootMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_BOOT_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, boot);
    assert_eq!(decoded.version_major(), 1);
    assert_eq!(decoded.version_minor(), 4);
    assert_eq!(decoded.version_patch(), 9);
    assert!(decoded.is_rollback());
    assert!(decoded.is_pending_verify());
    assert!(!decoded.is_safe_mode());
    assert_eq!(uptime_s, 5_000_123);

    // Extreme u64 uptime saturates cleanly at u32::MAX without overflow or 64-bit div.
    assert_eq!(
        BootMetrics {
            uptime_ms: u64::MAX,
            ..BootMetrics::EMPTY
        }
        .uptime_s(),
        u32::MAX
    );

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "BOOT#14 WDT S1 v1.4.9 #A1B2C3D4 UP:5000123s CR:2 WDT:3 RB PV"
    );
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad-tag / bad-reserved frames rejected.
    assert_eq!(BootMetrics::decode(&wire[..31]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x0B;
    assert_eq!(BootMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = 2;
    assert_eq!(BootMetrics::decode(&bad_ver), Err(WireError));
    let mut bad_res = wire;
    bad_res[10] = 1;
    assert_eq!(BootMetrics::decode(&bad_res), Err(WireError));
    assert_eq!(boot.encode(&mut [0u8; 24]), Err(WireError));
}

#[cfg(feature = "chip-params")]
#[test]
fn chip_telemetry_schedules_boot_metrics_0x0c_in_11_frame_priority_order_with_zero_alloc() {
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
        .with_boot_metrics();
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics::EMPTY;
    let stream = StreamInfo::EMPTY;
    let pwr = PowerMetrics::EMPTY;
    let link = LinkMetrics::EMPTY;
    let sensor = SensorMetrics::EMPTY;
    let boot = BootMetrics {
        reset_reason: ResetReason::PowerOn,
        active_slot: 0,
        flags: 0,
        boot_count: 4,
        crash_count: 0,
        wdt_count: 0,
        firmware_version: BootMetrics::pack_version(2, 0, 1),
        firmware_hash: 0xDEAD_BEEF,
        uptime_ms: 125_000,
    };
    let extras = TelemetryExtras::EMPTY
        .with_system(&sys)
        .with_stream(&stream)
        .with_power(&pwr)
        .with_link(&link)
        .with_sensor(&sensor)
        .with_boot(&boot);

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
    assert_eq!(emitted, 11);
    assert_eq!(
        &tags[..11],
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
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    tel.request_boot_metrics();
    let n = tel
        .poll_next_device_frame_extras(&ctx, &extras, &mut tx)
        .unwrap();
    assert_eq!(BootMetrics::decode(&tx[..n]).unwrap(), boot);

    tel.set_emit_boot_metrics(false);
    tel.request_reconnect_sync();
    let mut saw_boot = false;
    while tel
        .poll_next_wire_frame_extras(&ctx, &extras, Some(&mut params), &mut tx)
        .is_some()
    {
        if tx[0] == TAG_BOOT_METRICS {
            saw_boot = true;
        }
    }
    assert!(!saw_boot);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn boot_metrics_0x0c_flows_into_all_fleet_exporters_and_html_report() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let boot = BootMetrics {
        reset_reason: ResetReason::OtaUpdate,
        active_slot: 1,
        flags: BootMetrics::FLAG_PENDING_VERIFY,
        boot_count: 7,
        crash_count: 1,
        wdt_count: 2,
        firmware_version: BootMetrics::pack_version(1, 2, 3),
        firmware_hash: 0x0123_ABCD,
        uptime_ms: 94_500,
    };
    let mut raw = [0u8; BootMetrics::WIRE_LEN];
    let n = boot.encode(&mut raw).unwrap();
    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::BootMetrics(boot)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::BootMetrics(boot)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-ota", 1_000, &raw[..n]).unwrap();
    assert_eq!(fleet.device("board-ota").unwrap().boot_metrics, Some(boot));

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("BOOT"));
    assert!(ascii.contains("#7/OTA/S1"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.contains("| BOOT |"));
    assert!(md.contains("| #7/OTA/S1 |"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"boot_metrics\":{\"reset_reason\":\"OTA\",\"reset_reason_code\":8,\"active_slot\":1,\"boot_count\":7,\"crash_count\":1,\"wdt_count\":2,\"firmware_version\":66051,\"firmware_version_str\":\"1.2.3\",\"firmware_hash\":19114957,\"firmware_hash_hex\":\"0123ABCD\",\"uptime_ms\":94500,\"flags\":1,\"pending_verify\":true,\"rollback\":false,\"safe_mode\":false}"));

    let csv = fleet.to_csv(1_500, 2_000);
    assert!(csv.contains(
        "boot_count,reset_reason,crash_count,wdt_count,active_slot,firmware_version,firmware_hash,boot_uptime_ms"
    ));
    assert!(csv.contains(",7,OTA,1,2,1,1.2.3,0123ABCD,94500,"));

    let om = fleet.format_openmetrics();
    assert!(om.contains("mcu_boot_count_total{device=\"board-ota\"} 7\n"));
    assert!(om.contains("mcu_crash_count_total{device=\"board-ota\"} 1\n"));
    assert!(om.contains("mcu_wdt_count_total{device=\"board-ota\"} 2\n"));
    assert!(om.contains("mcu_boot_uptime_ms{device=\"board-ota\"} 94500\n"));
    assert!(om.contains(
        "mcu_boot_info{device=\"board-ota\",reason=\"OTA\",slot=\"1\",fw=\"1.2.3\",hash=\"0123ABCD\"} 1\n"
    ));

    let dash = fleet.render_terminal_dashboard(1_500, 2_000, false);
    assert!(dash.contains("BOT  BOOT#7 OTA S1 v1.2.3 #0123ABCD UP:94s CR:1 WDT:2 PV"));

    let html = fleet.render_html_report(1_500, 2_000);
    assert!(html.contains("<b>BOOT</b>BOOT#7 OTA S1 v1.2.3 #0123ABCD UP:94s CR:1 WDT:2 PV"));
}
