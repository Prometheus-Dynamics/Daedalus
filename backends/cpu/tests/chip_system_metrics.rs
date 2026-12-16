//! Zero-alloc tests for `CoreLoadTracker<CORES>` and `SystemMetrics` (`tag = 0x07`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_STREAM_INFO, TAG_SYSTEM_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    CoreLoadTracker, DeviceContext, MemoryBreakdown, StrBuf, StreamInfo, SystemMetrics,
};

static STATIC_DUAL_CORES: CoreLoadTracker<2> = CoreLoadTracker::new();
static STATIC_MEM: MemoryBreakdown =
    MemoryBreakdown::from_kb(128, 768, 2_048, 32_768).with_stack(3_500, 8_192);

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

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn chip_telemetry_windowed_mode_and_system_metrics_cadence_allocate_nothing() {
    use daedalus_cpu::chip::wire::{
        TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET,
    };
    use daedalus_cpu::chip::{
        ChipTelemetry, DeviceContext, FaultEvent, ParamSpec, ParamTable, Scalar, ScalarKind,
    };

    const SPECS: [ParamSpec; 1] = [ParamSpec::full(ScalarKind::U8)];

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 4, 0)
        .with_window(4)
        .with_system_metrics();
    let mut params = ParamTable::new(&SPECS, [Scalar::U8(10)]);
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics {
        core_count: 2,
        core_permille: [500, 250, 0, 0],
        sram_used_kb: 64,
        sram_total_kb: 256,
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: 400,
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };
    let mut tx = [0u8; 160];
    let mut tags = [0u8; 8];
    let mut emitted = 0usize;

    let ((w1_max, w2_max, lifetime_max), allocated) = counted(|| {
        // Window 1 (4 frames): frame 0 has a 90 ms boot spike, frames 1..3 are clean 10 ms.
        tel.record_frame(90_000, 33_333);
        // Drain overrun + start snapshot frames so window 2 starts clean.
        while tel
            .poll_next_wire_frame_with_sys(&ctx, Some(&sys), Some(&mut params), &mut tx)
            .is_some()
        {}
        for _ in 0..3 {
            tel.record_frame(10_000, 33_333);
        }
        let w1_max = tel.device_stats(&ctx).max_us;

        // Window 2 (4 clean 10 ms frames): boot spike rolls off while lifetime_max keeps 90_000!
        for _ in 0..4 {
            tel.record_frame(10_000, 33_333);
        }
        tel.record_fault(123, 1, FaultEvent::SEVERITY_WARN, 5, 0);
        params.set(0, 20u8).unwrap();
        tel.request_param_snapshot();

        while let Some(len) =
            tel.poll_next_wire_frame_with_sys(&ctx, Some(&sys), Some(&mut params), &mut tx)
        {
            tags[emitted] = tx[0];
            emitted += 1;
            assert!(len >= 4);
        }
        (
            w1_max,
            tel.device_stats(&ctx).max_us,
            tel.rolling_latency().lifetime_max_us(),
        )
    });

    assert_eq!(allocated, 0);
    assert_eq!(w1_max, 90_000);
    assert_eq!(w2_max, 10_000);
    assert_eq!(lifetime_max, 90_000);
    // Exact 6-way priority: 0x06 fault -> 0x04 dirty patch -> 0x05 stats -> 0x07 sys -> 0x02 budget -> 0x03 snapshot.
    assert_eq!(emitted, 6);
    assert_eq!(
        &tags[..6],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_SYSTEM_METRICS,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());
}

#[test]
fn stream_info_tag_0x08_round_trips_16_bytes_formats_hud_and_allocates_nothing() {
    assert_eq!(StreamInfo::WIRE_LEN, 16);
    assert!(!StreamInfo::EMPTY.is_live_camera());
    assert!(!StreamInfo::EMPTY.is_full_search());

    let cam = StreamInfo {
        width: 640,
        height: 480,
        fourcc: *b"RAW8",
        detected_count: 5,
        flags: StreamInfo::FLAG_LIVE_CAMERA,
        tier_met_fps: 60,
    };
    let sim = StreamInfo {
        width: 320,
        height: 240,
        fourcc: *b"R8  ",
        detected_count: 2,
        flags: StreamInfo::FLAG_FULL_SEARCH,
        tier_met_fps: 0,
    };

    let mut buf = [0u8; StreamInfo::WIRE_LEN];
    let mut hud_cam = StrBuf::<64>::new();
    let mut hud_sim = StrBuf::<64>::new();

    let ((len, decoded, ok_cam, ok_sim), allocated) = counted(|| {
        let len = cam.encode(&mut buf).unwrap();
        let decoded = StreamInfo::decode(&buf[..len]).unwrap();
        let ok_cam = cam.format_hud(&mut hud_cam);
        let ok_sim = sim.format_hud(&mut hud_sim);
        (len, decoded, ok_cam, ok_sim)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, 16);
    assert_eq!(
        &buf[..4],
        &[
            TAG_STREAM_INFO,
            WIRE_VERSION,
            StreamInfo::FLAG_LIVE_CAMERA,
            0
        ]
    );
    assert_eq!(decoded, cam);
    assert!(decoded.is_live_camera());
    assert!(!decoded.is_full_search());
    assert!(ok_cam);
    assert_eq!(hud_cam.as_str(), "CAM 640x480 RAW8 5T [60FPS]");
    assert!(ok_sim);
    assert_eq!(hud_sim.as_str(), "SIM 320x240 R8 2T FS");

    // Reject bad tag, bad version, non-zero reserved, truncated, and tiny output buffer.
    let mut bad_tag = buf;
    bad_tag[0] = 0x07;
    assert_eq!(StreamInfo::decode(&bad_tag), Err(WireError));

    let mut bad_ver = buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(StreamInfo::decode(&bad_ver), Err(WireError));

    let mut bad_res = buf;
    bad_res[3] = 1;
    assert_eq!(StreamInfo::decode(&bad_res), Err(WireError));

    assert_eq!(StreamInfo::decode(&buf[..15]), Err(WireError));
    let mut tiny = [0u8; 8];
    assert_eq!(cam.encode(&mut tiny), Err(WireError));
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn host_wire_dispatch_and_fleet_telemetry_ingest_stream_info_table_and_json() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let info = StreamInfo {
        width: 1280,
        height: 720,
        fourcc: *b"RAW8",
        detected_count: 3,
        flags: StreamInfo::FLAG_LIVE_CAMERA | StreamInfo::FLAG_FULL_SEARCH,
        tier_met_fps: 30,
    };
    let mut buf = [0u8; StreamInfo::WIRE_LEN];
    let len = info.encode(&mut buf).unwrap();

    assert_eq!(
        decode_chip_frame(&buf[..len]).unwrap(),
        ChipWireFrame::StreamInfo(info)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &buf[..len]).unwrap(),
        NamedChipWireFrame::StreamInfo(info)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("cam-node", 4_000, &buf[..len]).unwrap();
    assert_eq!(fleet.device("cam-node").unwrap().stream_info, Some(info));

    let table = fleet.format_table(4_200, 2_000);
    assert!(table.contains("STREAM"));
    assert!(table.contains("cam-node") && table.contains("1280x720/3T"));

    let json = fleet.to_json(4_200, 2_000);
    assert!(json.contains("\"stream_info\":{\"width\":1280,\"height\":720,\"fourcc\":\"RAW8\",\"detected_count\":3,\"flags\":3,\"live_camera\":true,\"full_search\":true,\"tier_met_fps\":30}"));
    assert_eq!(json, fleet.to_json(4_200, 2_000));
}

#[test]
fn stage_shares_permille_and_chip_telemetry_all_tags_0x02_to_0x08_allocate_nothing() {
    use daedalus_cpu::chip::{PipelineBudget, StageMetrics};

    let mut metrics = StageMetrics::<4>::new();
    let mut budget = PipelineBudget::<4>::new(20_000);
    let mut unbounded = PipelineBudget::<4>::new(0);

    let ((empty_s, rel_s, last_s, bud_s, unb_s, over_s), allocated) = counted(|| {
        let empty_s = metrics.stage_shares_permille();
        metrics.record_all(&[2_000, 3_000, 4_000, 1_000]); // total = 10_000 -> [200, 300, 400, 100]
        let rel_s = metrics.stage_shares_permille();

        // Update with a new instantaneous frame to distinguish last vs EMA.
        metrics.record_all(&[1_000, 1_000, 6_000, 2_000]); // last total = 10_000 -> [100, 100, 600, 200]
        let last_s = metrics.last_stage_shares_permille();

        // Budget target = 20_000 us, stages = [2_000, 3_000, 4_000, 1_000] -> [100, 150, 200, 50] (50% headroom!).
        budget.record_frame(&[2_000, 3_000, 4_000, 1_000]);
        let bud_s = budget.stage_shares_permille();

        // Target == 0 falls back to normalized shares of total stage EMA time.
        unbounded.record_frame(&[2_000, 3_000, 4_000, 1_000]);
        let unb_s = unbounded.stage_shares_permille();

        // Single over-budget stage clamps cleanly to 1000.
        let mut over = PipelineBudget::<2>::new(10_000);
        over.record_frame(&[15_000, 5_000]);
        let over_s = over.stage_shares_permille();

        (empty_s, rel_s, last_s, bud_s, unb_s, over_s)
    });

    assert_eq!(allocated, 0);
    assert_eq!(empty_s, [0, 0, 0, 0]);
    assert_eq!(rel_s, [200, 300, 400, 100]);
    assert_eq!(last_s, [100, 100, 600, 200]);
    assert_eq!(bud_s, [100, 150, 200, 50]);
    assert_eq!(
        budget.stage_shares_of_total_permille(),
        [200, 300, 400, 100]
    );
    assert_eq!(unb_s, [200, 300, 400, 100]);
    assert_eq!(over_s, [1000, 500]);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn chip_telemetry_full_emits_all_tags_0x02_through_0x08_in_strict_priority_with_zero_alloc() {
    use daedalus_cpu::chip::wire::{
        TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET,
    };
    use daedalus_cpu::chip::{
        ChipTelemetry, DeviceContext, FaultEvent, ParamSpec, ParamTable, Scalar, ScalarKind,
    };

    const SPECS: [ParamSpec; 1] = [ParamSpec::full(ScalarKind::U8)];

    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0)
        .with_system_metrics()
        .with_stream_info();
    let mut params = ParamTable::new(&SPECS, [Scalar::U8(1)]);
    let ctx = DeviceContext::EMPTY;
    let sys = SystemMetrics {
        core_count: 1,
        core_permille: [400, 0, 0, 0],
        sram_used_kb: 32,
        sram_total_kb: 256,
        ..SystemMetrics::EMPTY
    };
    let stream = StreamInfo {
        width: 640,
        height: 480,
        fourcc: *b"RAW8",
        detected_count: 4,
        flags: StreamInfo::FLAG_LIVE_CAMERA,
        tier_met_fps: 60,
    };
    let mut tx = [0u8; 160];
    let mut tags = [0u8; 8];
    let mut emitted = 0usize;

    let ((), allocated) = counted(|| {
        tel.record_stage(0, 4_000);
        tel.record_stage(1, 6_000);
        tel.record_frame(10_000, 33_333);
        tel.record_fault(500, 1, FaultEvent::SEVERITY_WARN, 1, 0);
        params.set(0, 7u8).unwrap();

        while let Some(len) = tel.poll_next_wire_frame_full(
            &ctx,
            Some(&sys),
            Some(&stream),
            Some(&mut params),
            &mut tx,
        ) {
            tags[emitted] = tx[0];
            emitted += 1;
            assert!(len >= 4);
        }
    });

    assert_eq!(allocated, 0);
    assert_eq!(emitted, 7);
    assert_eq!(
        &tags[..7],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_SYSTEM_METRICS,
            TAG_STREAM_INFO,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());
}

#[test]
fn memory_breakdown_tracks_sram_psram_stack_hwm_fills_system_metrics_and_formats_hud_zero_alloc() {
    assert_eq!(core::mem::size_of::<MemoryBreakdown>(), 24);
    assert_eq!(MemoryBreakdown::EMPTY.sram_pct_x10(), 0);
    assert_eq!(MemoryBreakdown::EMPTY.psram_pct_x10(), 0);
    assert_eq!(MemoryBreakdown::EMPTY.stack_pct_x10(), None);
    assert_eq!(MemoryBreakdown::EMPTY.stack_high_water(), None);

    // Const static storage works cleanly.
    assert_eq!(STATIC_MEM.sram_used_kb(), 128);
    assert_eq!(STATIC_MEM.sram_total_kb(), 768);
    assert_eq!(STATIC_MEM.psram_used_kb(), 2_048);
    assert_eq!(STATIC_MEM.psram_total_kb(), 32_768);
    assert_eq!(STATIC_MEM.sram_pct_x10(), 167); // 128/768 = 16.666% -> 16.7%
    assert_eq!(STATIC_MEM.psram_pct_x10(), 63); // 2048/32768 = 6.25% -> 6.3%
    assert_eq!(STATIC_MEM.stack_high_water(), Some(3_500));
    assert_eq!(STATIC_MEM.stack_pct_x10(), Some(427)); // 3500/8192 = 42.72% -> 42.7%

    let mut mem = MemoryBreakdown::EMPTY;
    let mut cores = CoreLoadTracker::<2>::new();
    let _ = cores.record_core(0, 5_000, 10_000);
    let _ = cores.record_core(1, 2_500, 10_000);

    let mut hud_full = StrBuf::<96>::new();
    let mut hud_sram_only = StrBuf::<64>::new();
    let mut hud_stk_no_total = StrBuf::<64>::new();
    let mut hud_trunc = StrBuf::<16>::new();
    let mut wire = [0u8; SystemMetrics::WIRE_LEN];

    let ((sys, ctx, ok_full, ok_sram, ok_stk, ok_trunc, wire_len), allocated) = counted(|| {
        // Allocator free-byte reporting path: 384 KiB free out of 512 KiB SRAM -> 128 KiB used.
        mem.set_sram_from_free(384 * 1024, 512 * 1024);
        // 30 MiB free out of 32 MiB PSRAM -> 2 MiB (2048 KiB) used.
        mem.set_psram_from_free(30 * 1024 * 1024, 32 * 1024 * 1024);
        // Stack high-water mark is monotonic: 3500 stays peak after a lower 1200 observation.
        mem.record_stack_from_free(8_192 - 3_500, 8_192);
        mem.record_stack_bytes(1_200);
        mem.record_stack_from_free(8_192 - 2_000, 8_192);

        let mut sys = SystemMetrics::from_core_tracker(&cores);
        mem.fill_system_metrics(&mut sys);
        assert_eq!(
            sys,
            SystemMetrics::from_core_tracker(&cores).with_memory(&mem)
        );
        sys.chip_temp_c_x10 = 415;
        mem.fill_system_metrics(&mut sys);
        let wire_len = sys.encode(&mut wire).unwrap();

        let mut ctx = DeviceContext::EMPTY;
        mem.fill_device_context(&mut ctx);

        let ok_full = mem.format_hud(&mut hud_full);
        let ok_trunc = mem.format_hud(&mut hud_trunc);

        let sram_only = MemoryBreakdown::from_kb(96, 264, 0, 0);
        let ok_sram = sram_only.format_hud(&mut hud_sram_only);

        let stk_no_budget = MemoryBreakdown::EMPTY.with_stack_high_water(1_536);
        let ok_stk = stk_no_budget.format_hud(&mut hud_stk_no_total);

        (sys, ctx, ok_full, ok_sram, ok_stk, ok_trunc, wire_len)
    });

    assert_eq!(allocated, 0);
    assert_eq!(wire_len, SystemMetrics::WIRE_LEN);
    assert_eq!(SystemMetrics::decode(&wire).unwrap(), sys);
    assert_eq!(sys.sram_used_kb, 128);
    assert_eq!(sys.sram_total_kb, 512);
    assert_eq!(sys.psram_used_kb, 2_048);
    assert_eq!(sys.psram_total_kb, 32_768);
    assert_eq!(sys.core_permille[0], 500);
    assert_eq!(sys.chip_temp_c_x10, 415);

    assert_eq!(ctx.heap_used_bytes, 128 * 1024);
    assert_eq!(ctx.heap_free_bytes, 384 * 1024);
    assert_eq!(mem.sram_free_bytes(), 384 * 1024);
    assert_eq!(mem.psram_free_bytes(), 30 * 1024 * 1024);
    assert_eq!(mem.sram_pct_x10(), 250);
    assert_eq!(mem.psram_pct_x10(), 63);
    assert_eq!(mem.stack_high_water(), Some(3_500));
    assert_eq!(mem.stack_pct_x10(), Some(427));

    assert!(ok_full);
    assert_eq!(
        hud_full.as_str(),
        "SRAM:128/512K(25.0%) PSRAM:2048/32768K(6.3%) STK:3500/8192B(42.7%)"
    );
    assert!(ok_sram);
    assert_eq!(hud_sram_only.as_str(), "SRAM:96/264K(36.4%)");
    assert!(ok_stk);
    assert_eq!(hud_stk_no_total.as_str(), "STK:1536B");
    assert!(!ok_trunc);
    assert!(hud_trunc.is_truncated());

    // Overflow & saturation safety at u32::MAX + clear_stack_high_water.
    let huge = MemoryBreakdown::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX / 2);
    assert_eq!(huge.sram_pct_x10(), 1000);
    assert_eq!(huge.psram_pct_x10(), 1000);
    assert_eq!(huge.to_system_metrics().sram_used_kb, u32::MAX >> 10);

    mem.clear_stack_high_water();
    assert_eq!(mem.stack_high_water(), None);
    assert_eq!(mem.stack_pct_x10(), Some(0));
    mem.set_stack_budget(0);
    assert_eq!(mem.stack_pct_x10(), None);

    // Empty breakdown writes nothing cleanly.
    let mut empty_hud = StrBuf::<32>::new();
    assert!(MemoryBreakdown::EMPTY.format_hud(&mut empty_hud));
    assert_eq!(empty_hud.as_str(), "");
}
