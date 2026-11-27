//! Zero-alloc tests for `CoreLoadTracker<CORES>` and `SystemMetrics` (`tag = 0x07`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_SYSTEM_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{CoreLoadTracker, StrBuf, SystemMetrics};

static STATIC_DUAL_CORES: CoreLoadTracker<2> = CoreLoadTracker::new();

#[test]
fn core_load_tracker_tracks_symmetric_and_heterogeneous_cores_with_zero_alloc() {
    assert_eq!(core::mem::size_of::<CoreLoadTracker<2>>(), 24);
    assert_eq!(core::mem::size_of::<CoreLoadTracker<4>>(), 48);
    assert_eq!(STATIC_DUAL_CORES.core_count(), 2);
    assert_eq!(STATIC_DUAL_CORES.aggregate_permille(), 0);
    assert_eq!(STATIC_DUAL_CORES.core_permille(2), None);

    let mut dual = CoreLoadTracker::<2>::new();
    let mut quad = CoreLoadTracker::<4>::new();
    let mut hud2 = StrBuf::<48>::new();
    let mut hud4 = StrBuf::<64>::new();

    let ((c0, c1, agg2, max2, oob, ok2, ok4, agg4), allocated) = counted(|| {
        // Core 0 @ 78.4% (7_840 / 10_000), Core 1 @ 42.1% (4_210 / 10_000).
        let c0 = dual.record_core(0, 7_840, 10_000).unwrap();
        let c1 = dual.record_core(1, 4_210, 10_000).unwrap();
        let oob = dual.record_core(2, 1_000, 10_000);
        let ok2 = dual.format_cores_hud(&mut hud2);
        let agg2 = dual.aggregate_permille();
        let max2 = dual.max_core_permille();

        // Spike Core 1 to 95.0% then verify peak tracks it.
        let _ = dual.record_core(1, 9_500, 10_000);

        // Quad-core heterogeneous load (e.g. 2 HP cores + 2 LP cores).
        let _ = quad.record_core(0, 8_000, 10_000);
        let _ = quad.record_core(1, 6_000, 10_000);
        let _ = quad.record_core(2, 2_000, 10_000);
        let _ = quad.record_core(3, 1_000, 10_000);
        let ok4 = quad.format_cores_hud(&mut hud4);
        let agg4 = quad.aggregate_permille();

        (c0, c1, agg2, max2, oob, ok2, ok4, agg4)
    });

    assert_eq!(allocated, 0);
    assert_eq!(c0, 784);
    assert_eq!(c1, 421);
    assert_eq!(oob, None);
    // Rounded mean of (784 + 421) / 2 = 1205 / 2 -> 603 (60.3%).
    assert_eq!(agg2, 603);
    assert_eq!(max2, 784);
    assert_eq!(dual.peak_core_permille(1), Some(950));
    assert!(ok2);
    assert_eq!(hud2.as_str(), "C0:78.4% C1:42.1%");

    // Quad mean: (800 + 600 + 200 + 100) / 4 = 425 (42.5%).
    assert_eq!(agg4, 425);
    assert!(ok4);
    assert_eq!(hud4.as_str(), "C0:80.0% C1:60.0% C2:20.0% C3:10.0%");

    dual.clear_peaks();
    assert_eq!(dual.peak_core_permille(1), dual.core_permille(1));
    dual.reset();
    assert_eq!(dual.aggregate_permille(), 0);
    assert_eq!(CoreLoadTracker::<0>::new().aggregate_permille(), 0);
}

#[test]
fn system_metrics_tag_0x07_round_trips_32_bytes_formats_hud_and_allocates_nothing() {
    assert_eq!(SystemMetrics::WIRE_LEN, 32);
    assert_eq!(SystemMetrics::EMPTY.chip_temp_c_x10(), None);
    assert_eq!(SystemMetrics::EMPTY.sensor_temp_c_x10(), None);
    assert_eq!(SystemMetrics::EMPTY.aggregate_cpu_permille(), None);

    let mut tracker = CoreLoadTracker::<2>::new();
    let _ = tracker.record_core(0, 7_840, 10_000);
    let _ = tracker.record_core(1, 4_210, 10_000);

    let mut sys = SystemMetrics::from_core_tracker(&tracker);
    sys.sram_used_kb = 128;
    sys.sram_total_kb = 512;
    sys.psram_used_kb = 1_024;
    sys.psram_total_kb = 8_192;
    sys.chip_temp_c_x10 = 415;
    sys.sensor_temp_c_x10 = 382;

    let mut buf = [0u8; SystemMetrics::WIRE_LEN];
    let mut hud = StrBuf::<96>::new();

    let ((len, decoded, hud_ok), allocated) = counted(|| {
        let len = sys.encode(&mut buf).unwrap();
        let decoded = SystemMetrics::decode(&buf[..len]).unwrap();
        let hud_ok = sys.format_hud(&mut hud);
        (len, decoded, hud_ok)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, 32);
    assert_eq!(&buf[..4], &[TAG_SYSTEM_METRICS, WIRE_VERSION, 2, 0]);
    assert_eq!(decoded, sys);
    assert_eq!(decoded.aggregate_cpu_permille(), Some(603));
    assert!(hud_ok);
    assert_eq!(
        hud.as_str(),
        "C0:78.4% C1:42.1% SRAM:128/512K PSRAM:1024/8192K 41.5C S:38.2C"
    );

    // Reject bad tag, bad version, core_count > 4, reserved != 0, truncated, and tiny encode buf.
    let mut bad_tag = buf;
    bad_tag[0] = 0x05;
    assert_eq!(SystemMetrics::decode(&bad_tag), Err(WireError));

    let mut bad_ver = buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(SystemMetrics::decode(&bad_ver), Err(WireError));

    let mut bad_cores = buf;
    bad_cores[2] = 5;
    assert_eq!(SystemMetrics::decode(&bad_cores), Err(WireError));

    let mut bad_res = buf;
    bad_res[3] = 1;
    assert_eq!(SystemMetrics::decode(&bad_res), Err(WireError));

    assert_eq!(SystemMetrics::decode(&buf[..31]), Err(WireError));

    let mut over_cores = sys;
    over_cores.core_count = 5;
    assert_eq!(over_cores.encode(&mut buf), Err(WireError));

    let mut tiny = [0u8; 16];
    assert_eq!(sys.encode(&mut tiny), Err(WireError));

    // Omitting PSRAM and sensor temp keeps HUD clean for SRAM-only boards.
    let sram_only = SystemMetrics {
        core_count: 1,
        core_permille: [350, 0, 0, 0],
        sram_used_kb: 48,
        sram_total_kb: 256,
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: -25,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };
    let mut hud2 = StrBuf::<64>::new();
    assert!(sram_only.format_hud(&mut hud2));
    assert_eq!(hud2.as_str(), "C0:35.0% SRAM:48/256K -2.5C");
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn host_wire_dispatch_and_fleet_telemetry_ingest_system_metrics_table_and_json() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let sys = SystemMetrics {
        core_count: 2,
        core_permille: [784, 421, 0, 0],
        sram_used_kb: 128,
        sram_total_kb: 512,
        psram_used_kb: 2_048,
        psram_total_kb: 8_192,
        chip_temp_c_x10: 415,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };
    let mut buf = [0u8; SystemMetrics::WIRE_LEN];
    let len = sys.encode(&mut buf).unwrap();

    assert_eq!(
        decode_chip_frame(&buf[..len]).unwrap(),
        ChipWireFrame::SystemMetrics(sys)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &buf[..len]).unwrap(),
        NamedChipWireFrame::SystemMetrics(sys)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("dual-mcu", 5_000, &buf[..len]).unwrap();

    let rec = fleet.device("dual-mcu").unwrap();
    assert_eq!(rec.system_metrics, Some(sys));
    assert_eq!(rec.cpu_load_permille(), Some(603));

    let table = fleet.format_table(5_500, 2_000);
    assert!(table.contains("SRAM_K") && table.contains("PSRAM_K") && table.contains("TEMP_C"));
    assert!(
        table.contains("dual-mcu")
            && table.contains("60.3")
            && table.contains("128/512")
            && table.contains("2048/8192")
            && table.contains("41.5")
    );

    let json = fleet.to_json(5_500, 2_000);
    assert!(json.contains("\"system_metrics\":{\"core_count\":2,\"core_permille\":[784,421],\"sram_used_kb\":128,\"sram_total_kb\":512,\"psram_used_kb\":2048,\"psram_total_kb\":8192,\"chip_temp_c_x10\":415,\"sensor_temp_c_x10\":null}"));
    assert_eq!(json, fleet.to_json(5_500, 2_000));
}
