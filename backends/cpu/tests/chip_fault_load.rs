//! Zero-alloc tests for `CpuLoadMeter`, `FaultLog<N>`, and `ChipTelemetry<STAGES, FAULTS>`.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_FAULT_LOG, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    ChipTelemetry, CpuLoadMeter, DeviceContext, FaultEvent, FaultLog, FaultLogReport, StrBuf,
    decode_fault_log, ratio_to_permille,
};

static STATIC_CPU_LOAD: CpuLoadMeter = CpuLoadMeter::new();
static STATIC_FAULT_LOG: FaultLog<8> = FaultLog::new();
static STATIC_TELEMETRY: ChipTelemetry<3, 4> = ChipTelemetry::with_cadence(33_333, 30, 300);

#[test]
fn ratio_to_permille_is_pure_u32_rounded_and_overflow_safe() {
    assert_eq!(ratio_to_permille(0, 0), 0);
    assert_eq!(ratio_to_permille(500, 0), 0);
    assert_eq!(ratio_to_permille(0, 33_333), 0);
    assert_eq!(ratio_to_permille(1, 3), 333);
    assert_eq!(ratio_to_permille(2, 3), 667);
    assert_eq!(ratio_to_permille(21_400, 33_333), 642);
    assert_eq!(ratio_to_permille(33_333, 33_333), 1000);
    assert_eq!(ratio_to_permille(50_000, 33_333), 1000);

    // Boundary right at and above 2^22 us (~4.19 s) and up to u32::MAX (no overflow, no u64 div).
    assert_eq!(ratio_to_permille(2_097_151, 4_194_303), 500);
    assert_eq!(ratio_to_permille(4_194_302, 4_194_303), 1000);
    assert_eq!(ratio_to_permille(2_097_152, 4_194_304), 500);
    assert_eq!(ratio_to_permille(4_194_303, 4_194_304), 1000);
    assert_eq!(ratio_to_permille(u32::MAX / 2, u32::MAX), 500);
    assert_eq!(ratio_to_permille(u32::MAX - 1, u32::MAX), 1000);
    assert_eq!(ratio_to_permille(u32::MAX, u32::MAX), 1000);
}

#[test]
fn cpu_load_meter_is_12_bytes_zero_alloc_converges_and_formats_hud() {
    assert_eq!(core::mem::size_of::<CpuLoadMeter>(), 12);
    assert_eq!(STATIC_CPU_LOAD.busy_permille(), 0);
    assert_eq!(STATIC_CPU_LOAD.headroom_permille(), 1000);

    let mut meter = CpuLoadMeter::new();
    let mut hud = StrBuf::<32>::new();

    let ((first, after_zero, peak_seen, final_load, final_headroom, hud_ok), allocated) =
        counted(|| {
            // 21_400 us active out of 33_333 us (30 FPS) -> 642 permille = 64.2%.
            let first = meter.record(21_400, 33_333);
            // Zero period is ignored without corrupting EMA or sample count.
            let after_zero = meter.record(999, 0);
            assert_eq!(meter.samples(), 1);
            assert_eq!(meter.busy_pct_x10(), 642);
            let hud_ok = meter.format_hud(&mut hud);

            // Spike to 100% (overrun) updates peak_permille to 1000.
            let _ = meter.record(40_000, 33_333);
            let peak_seen = meter.peak_permille();

            // Sustained 25.0% load converges smoothly all the way to 250 without stalling.
            for _ in 0..80 {
                let _ = meter.record(2_500, 10_000);
            }
            (
                first,
                after_zero,
                peak_seen,
                meter.busy_permille(),
                meter.headroom_permille(),
                hud_ok,
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(first, 642);
    assert_eq!(after_zero, 642);
    assert_eq!(peak_seen, 1000);
    assert_eq!(final_load, 250);
    assert_eq!(final_headroom, 750);
    assert!(hud_ok);
    assert_eq!(hud.as_str(), "CPU:64.2%");

    meter.clear_peak();
    assert_eq!(meter.peak_permille(), 250);
    meter.reset();
    assert_eq!(meter.samples(), 0);
    assert_eq!(meter.busy_permille(), 0);
    assert_eq!(meter.peak_permille(), 0);
    assert_eq!(meter.last_permille(), 0);
}

#[test]
fn fault_log_ring_overwrites_oldest_drains_by_mtu_and_allocates_nothing() {
    assert_eq!(core::mem::size_of::<FaultEvent>(), 16);
    assert_eq!(FaultEvent::WIRE_LEN, 16);
    assert_eq!(FaultLog::<4>::HEADER_WIRE_LEN, 12);
    assert_eq!(FaultLog::<4>::MAX_WIRE_LEN, 12 + 4 * 16);
    assert!(STATIC_FAULT_LOG.is_empty());
    assert_eq!(STATIC_FAULT_LOG.capacity(), 8);

    let mut log = FaultLog::<4>::new();
    let mut full_buf = [0u8; FaultLog::<4>::MAX_WIRE_LEN];
    let mut mtu_chunk1 = [0u8; FaultLog::<4>::HEADER_WIRE_LEN + 2 * FaultEvent::WIRE_LEN];
    let mut mtu_chunk2 = [0u8; FaultLog::<4>::HEADER_WIRE_LEN + 2 * FaultEvent::WIRE_LEN];

    let ((snap_len, too_small, c1_len, c2_len, remaining, total, dropped), allocated) =
        counted(|| {
            // Record 6 events into a 4-slot ring -> oldest 2 (seq 1, 2) overwritten, dropped == 2.
            for i in 0..6u32 {
                let ev = log.record(
                    1_000 + i * 50,
                    (i % 3) as u8,
                    FaultEvent::SEVERITY_ERROR,
                    0x0100 + i as u16,
                    0xDEAD_0000 + i,
                );
                assert_eq!(ev.seq, i + 1);
            }
            assert!(log.is_full());
            assert_eq!(log.len(), 4);
            assert_eq!(log.get(0).unwrap().seq, 3);
            assert_eq!(log.latest().unwrap().seq, 6);

            // Non-destructive snapshot encodes all 4 retained events (76 B).
            let snap_len = log.encode(&mut full_buf).unwrap();
            assert_eq!(log.len(), 4);

            // Undersized buffer fails encode_and_clear without losing entries.
            let mut tiny = [0u8; 20];
            let too_small = log.encode_and_clear(&mut tiny);
            assert_eq!(log.len(), 4);

            // MTU-limited drain_into pops 2 oldest events per call across reconnect chunks.
            let c1_len = log.drain_into(&mut mtu_chunk1).unwrap();
            assert_eq!(log.len(), 2);
            let c2_len = log.drain_into(&mut mtu_chunk2).unwrap();
            (
                snap_len,
                too_small,
                c1_len,
                c2_len,
                log.len(),
                log.total_recorded(),
                log.dropped(),
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(snap_len, 12 + 4 * 16);
    assert_eq!(too_small, Err(WireError));
    assert_eq!(c1_len, 12 + 2 * 16);
    assert_eq!(c2_len, 12 + 2 * 16);
    assert_eq!(remaining, 0);
    assert_eq!(total, 6);
    assert_eq!(dropped, 2);

    // Wire header check: tag = 0x06, version = 1, count = 4 LE.
    assert_eq!(full_buf[0], TAG_FAULT_LOG);
    assert_eq!(full_buf[1], WIRE_VERSION);
    assert_eq!(u16::from_le_bytes([full_buf[2], full_buf[3]]), 4);

    // Host decoder recovers full snapshot and both MTU chunks cleanly.
    let snap = decode_fault_log(&full_buf[..snap_len]).unwrap();
    assert_eq!(snap.total_recorded, 6);
    assert_eq!(snap.dropped, 2);
    let seqs: Vec<u32> = snap.events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![3, 4, 5, 6]);

    let d1 = decode_fault_log(&mtu_chunk1[..c1_len]).unwrap();
    let d2 = decode_fault_log(&mtu_chunk2[..c2_len]).unwrap();
    assert_eq!(
        d1.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(
        d2.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![5, 6]
    );

    // Malformed frames are rejected cleanly (bad tag, bad version, inflated count, trailing byte).
    let mut bad_tag = full_buf;
    bad_tag[0] = 0x7f;
    assert_eq!(decode_fault_log(&bad_tag[..snap_len]), Err(WireError));

    let mut bad_ver = full_buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(decode_fault_log(&bad_ver[..snap_len]), Err(WireError));

    let mut inflated = [0u8; 12];
    inflated[0] = TAG_FAULT_LOG;
    inflated[1] = WIRE_VERSION;
    inflated[2..4].copy_from_slice(&u16::MAX.to_le_bytes());
    assert_eq!(decode_fault_log(&inflated), Err(WireError));

    let mut trailing = full_buf[..snap_len].to_vec();
    trailing.push(0);
    assert_eq!(decode_fault_log(&trailing), Err(WireError));

    // Zero-capacity FaultLog<0> counts total & dropped without panicking.
    let mut zero_log = FaultLog::<0>::new();
    let ev = zero_log.record(10, 1, FaultEvent::SEVERITY_WARN, 7, 42);
    assert_eq!(ev.seq, 1);
    assert_eq!(zero_log.total_recorded(), 1);
    assert_eq!(zero_log.dropped(), 1);
    assert!(zero_log.is_empty());
    let mut hdr = [0u8; 12];
    let n = zero_log.encode(&mut hdr).unwrap();
    assert_eq!(n, 12);
    assert_eq!(
        decode_fault_log(&hdr[..n]).unwrap(),
        FaultLogReport {
            total_recorded: 1,
            dropped: 1,
            events: Vec::new(),
        }
    );
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn chip_wire_frame_and_fleet_telemetry_ingest_fault_logs_with_dedup_and_reboot_reset() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let mut log = FaultLog::<4>::new();
    log.record(100, 1, FaultEvent::SEVERITY_WARN, 10, 0x11);
    log.record(200, 2, FaultEvent::SEVERITY_ERROR, 20, 0x22);

    let mut buf1 = [0u8; FaultLog::<4>::MAX_WIRE_LEN];
    let len1 = log.encode(&mut buf1).unwrap();

    // Multiplexed host decoders both recognize tag 0x06.
    let decoded = decode_chip_frame(&buf1[..len1]).unwrap();
    let named = decode_chip_frame_named(&[], &buf1[..len1]).unwrap();
    let ChipWireFrame::FaultLog(ref report) = decoded else {
        panic!("expected FaultLog, got {decoded:?}");
    };
    assert_eq!(report.total_recorded, 2);
    assert_eq!(report.events.len(), 2);
    assert!(matches!(named, NamedChipWireFrame::FaultLog(r) if r == *report));

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("mcu-cam", 1_000, &buf1[..len1]).unwrap();
    // Re-ingesting the same snapshot deduplicates existing seqs (1, 2).
    fleet.ingest_bytes("mcu-cam", 1_100, &buf1[..len1]).unwrap();
    assert_eq!(fleet.device("mcu-cam").unwrap().faults.len(), 2);

    // Drain a third newly recorded fault -> appended cleanly without duplicating 1, 2.
    log.record(300, 3, FaultEvent::SEVERITY_CRITICAL, 30, 0x33);
    let len2 = log.encode_and_clear(&mut buf1).unwrap();
    assert!(log.is_empty());
    fleet.ingest_bytes("mcu-cam", 1_200, &buf1[..len2]).unwrap();

    let rec = fleet.device("mcu-cam").unwrap();
    assert_eq!(rec.fault_total, 3);
    assert_eq!(rec.fault_dropped, 0);
    assert_eq!(
        rec.faults.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let table = fleet.format_table(1_500, 5_000);
    assert!(table.contains("FAULTS"));
    assert!(table.contains("mcu-cam"));

    // Simulated device reboot: total_recorded drops back to 1 -> host clears stale pre-reboot faults.
    log.reset();
    log.record(50, 4, FaultEvent::SEVERITY_INFO, 1, 0x99);
    let len3 = log.encode_and_clear(&mut buf1).unwrap();
    fleet.ingest_bytes("mcu-cam", 2_000, &buf1[..len3]).unwrap();

    let rec_after = fleet.device("mcu-cam").unwrap();
    assert_eq!(rec_after.fault_total, 1);
    assert_eq!(rec_after.faults.len(), 1);
    assert_eq!(rec_after.faults[0].detail, 0x99);
}

#[test]
fn chip_telemetry_record_frame_at_tracks_wraparound_without_params_feature() {
    use daedalus_cpu::chip::wire::{TAG_DEVICE_STATS, TAG_PIPELINE_BUDGET};

    assert_eq!(STATIC_TELEMETRY.budget().target_us(), 33_333);
    let mut tel = ChipTelemetry::<2, 2>::with_cadence(16_667, 2, 0);
    let ctx = DeviceContext::EMPTY;
    let mut tx = [0u8; 128];

    let ((n1, n2, n3, fps, load), allocated) = counted(|| {
        // Frame 1 primes timestamp near u32::MAX; Frame 2 wraps across u32::MAX by 16_667 us.
        let _ = tel.record_frame_at(u32::MAX - 9_999, 8_333);
        let _ = tel.record_frame_at(6_667, 8_333);
        let n1 = tel
            .poll_next_device_frame(&ctx, &mut tx)
            .map(|n| (n, tx[0]));
        let n2 = tel
            .poll_next_device_frame(&ctx, &mut tx)
            .map(|n| (n, tx[0]));
        let n3 = tel.poll_next_device_frame(&ctx, &mut tx);
        (
            n1,
            n2,
            n3,
            tel.fps().fps_x10(),
            tel.cpu_load().busy_permille(),
        )
    });

    assert_eq!(allocated, 0);
    assert_eq!(n1, Some((52, TAG_DEVICE_STATS)));
    assert_eq!(n2, Some((36 + 2 * 20, TAG_PIPELINE_BUDGET)));
    assert_eq!(n3, None);
    assert_eq!(fps, 600);
    assert_eq!(load, 500);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn chip_telemetry_prioritizes_wire_frames_formats_hud_and_allocates_nothing() {
    use daedalus_cpu::chip::TelemetryConfig;
    use daedalus_cpu::chip::wire::{
        TAG_DEVICE_STATS, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET,
    };
    use daedalus_cpu::chip::{ParamSpec, ParamTable, Scalar, ScalarKind};

    const SPECS: [ParamSpec; 2] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U16),
    ];

    assert_eq!(STATIC_TELEMETRY.budget().target_us(), 33_333);
    assert!(STATIC_TELEMETRY.has_pending_frame()); // emit_params_on_start

    let mut tel = ChipTelemetry::<3, 4>::new(33_333, TelemetryConfig::new(1, 0));
    let mut params = ParamTable::new(&SPECS, [Scalar::U8(128), Scalar::U16(500)]);
    let ctx = DeviceContext {
        heap_used_bytes: 65_536,
        heap_free_bytes: 196_608,
        uptime_s: 42,
        temp_c_x10: 420,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let mut hud = StrBuf::<96>::new();
    let mut tx = [0u8; 256];
    let mut tags = [0u8; 6];
    let mut emitted = 0usize;

    let (hud_ok, allocated) = counted(|| {
        assert!(tel.record_stage(0, 6_000));
        assert!(tel.record_stage(1, 10_400));
        assert!(tel.record_stage(2, 5_000));
        let st = tel.record_frame(21_400, 33_333);
        assert!(!st.is_overrun());

        // Trigger all 5 wire frame classes simultaneously:
        // 0x06 faults, 0x04 dirty patch, 0x05 stats, 0x02 budget, 0x03 snapshot.
        tel.record_fault(10_000, 1, FaultEvent::SEVERITY_WARN, 0x01, 7);
        tel.record_fault(10_500, 2, FaultEvent::SEVERITY_ERROR, 0x02, 9);
        params.set(0, 200u8).unwrap();
        let hud_ok = tel.format_hud_line(&ctx, &mut hud);

        while let Some(len) = tel.poll_next_wire_frame(&ctx, Some(&mut params), &mut tx) {
            tags[emitted] = tx[0];
            emitted += 1;
            assert!(len >= 4);
        }
        hud_ok
    });

    assert_eq!(allocated, 0);
    assert!(hud_ok);
    assert_eq!(
        hud.as_str(),
        "30.0 FPS AVG:21.4 P50:32.8 P90:32.8 P99:32.8 MAX:21.4ms HEAP:64K 42.0C CPU:64.2% F:2"
    );
    // Exact priority order: 0x06 fault drain -> 0x04 dirty patch -> 0x05 stats -> 0x02 budget -> 0x03 snapshot.
    assert_eq!(emitted, 5);
    assert_eq!(
        &tags[..5],
        &[
            TAG_FAULT_LOG,
            TAG_PARAM_PATCH,
            TAG_DEVICE_STATS,
            TAG_PIPELINE_BUDGET,
            TAG_PARAM_SNAPSHOT,
        ]
    );
    assert!(!tel.has_pending_frame());

    // Reconnect resync queues stats + budget + param snapshot; device-only poll emits stats & budget.
    tel.request_reconnect_sync();
    let n1 = tel.poll_next_device_frame(&ctx, &mut tx).unwrap();
    assert_eq!(tx[0], TAG_DEVICE_STATS);
    assert_eq!(n1, 52);
    let n2 = tel.poll_next_device_frame(&ctx, &mut tx).unwrap();
    assert_eq!(tx[0], TAG_PIPELINE_BUDGET);
    assert!(n2 > 36);
    assert_eq!(tel.poll_next_device_frame(&ctx, &mut tx), None);
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn three_simulated_mcus_stream_chip_telemetry_and_params_into_fleet_table_at_zero_device_alloc() {
    use daedalus_cpu::chip::{ParamSpec, ParamTable, Scalar, ScalarKind};
    use daedalus_cpu::param_host::FleetTelemetry;

    const ALPHA_SPECS: [ParamSpec; 4] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
        ParamSpec::full(ScalarKind::U16),
    ];
    const BETA_SPECS: [ParamSpec; 3] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U16),
        ParamSpec::full(ScalarKind::Bool),
    ];
    const GAMMA_SPECS: [ParamSpec; 2] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U8),
    ];

    // Fixed-size static-style TX spool on the stack so the entire MCU simulation runs inside
    // `counted()` with zero device heap allocations before the host ingests raw wire slices.
    const MAX_FRAMES: usize = 32;
    const MAX_FRAME_LEN: usize = 160;
    struct WireSpool {
        board: [u8; MAX_FRAMES],
        ts_ms: [u64; MAX_FRAMES],
        lens: [usize; MAX_FRAMES],
        bytes: [[u8; MAX_FRAME_LEN]; MAX_FRAMES],
        count: usize,
    }
    impl WireSpool {
        const fn new() -> Self {
            Self {
                board: [0; MAX_FRAMES],
                ts_ms: [0; MAX_FRAMES],
                lens: [0; MAX_FRAMES],
                bytes: [[0; MAX_FRAME_LEN]; MAX_FRAMES],
                count: 0,
            }
        }
        fn drain_board<const S: usize, const F: usize, const P: usize>(
            &mut self,
            board_idx: u8,
            ts_ms: u64,
            tel: &mut ChipTelemetry<S, F>,
            ctx: &DeviceContext,
            params: &mut ParamTable<P>,
        ) {
            while self.count < MAX_FRAMES {
                let slot = self.count;
                let Some(len) = tel.poll_next_wire_frame(ctx, Some(params), &mut self.bytes[slot])
                else {
                    break;
                };
                self.board[slot] = board_idx;
                self.ts_ms[slot] = ts_ms;
                self.lens[slot] = len;
                self.count += 1;
            }
        }
    }

    let mut alpha_tel = ChipTelemetry::<3, 4>::with_cadence(16_667, 5, 0);
    let mut alpha_params = ParamTable::new(
        &ALPHA_SPECS,
        [
            Scalar::U8(1),
            Scalar::U8(120),
            Scalar::Bool(false),
            Scalar::U16(800),
        ],
    );
    let alpha_ctx = DeviceContext {
        heap_used_bytes: 32_768,
        heap_free_bytes: 229_376,
        uptime_s: 120,
        temp_c_x10: 385,
        cpu_mhz: 240,
        active_cores: 2,
    };

    let mut beta_tel = ChipTelemetry::<3, 4>::with_cadence(33_333, 5, 0);
    let mut beta_params = ParamTable::new(
        &BETA_SPECS,
        [Scalar::U8(2), Scalar::U16(1_500), Scalar::Bool(true)],
    );
    let beta_ctx = DeviceContext {
        heap_used_bytes: 98_304,
        heap_free_bytes: 163_840,
        uptime_s: 95,
        temp_c_x10: 445,
        cpu_mhz: 360,
        active_cores: 2,
    };

    let mut gamma_tel = ChipTelemetry::<2, 4>::with_cadence(66_667, 5, 0);
    let mut gamma_params = ParamTable::new(&GAMMA_SPECS, [Scalar::U8(0), Scalar::U8(64)]);
    let gamma_ctx = DeviceContext {
        heap_used_bytes: 16_384,
        heap_free_bytes: 114_688,
        uptime_s: 60,
        temp_c_x10: 360,
        cpu_mhz: 160,
        active_cores: 1,
    };

    let mut spool = WireSpool::new();
    let mut alpha_hud = StrBuf::<96>::new();
    let mut beta_hud = StrBuf::<96>::new();
    let mut gamma_hud = StrBuf::<96>::new();

    let ((), device_allocated) = counted(|| {
        // Initial snapshot sync on frame 1 + steady-state frames for all 3 boards.
        for f in 0..5u32 {
            // board-alpha: 60 FPS, 5_000 us active (~30.0% CPU), 0 faults.
            alpha_tel.record_stage(0, 1_500);
            alpha_tel.record_stage(1, 2_500);
            alpha_tel.record_stage(2, 1_000);
            alpha_tel.record_frame(5_000, 16_667);

            // board-beta: 30 FPS, 21_400 us active (~64.2% CPU), with 1 overrun on frame 2.
            let beta_active = if f == 2 { 35_000 } else { 21_400 };
            beta_tel.record_stage(0, 6_000);
            beta_tel.record_stage(1, beta_active - 11_000);
            beta_tel.record_stage(2, 5_000);
            beta_tel.record_frame(beta_active, 33_333);

            // board-gamma: 15 FPS, 16_000 us active (~24.0% CPU).
            gamma_tel.record_stage(0, 10_000);
            gamma_tel.record_stage(1, 6_000);
            gamma_tel.record_frame(16_000, 66_667);

            if f == 0 {
                // Drain initial 0x03 snapshots so later knob tweaks emit 0x04 delta patches.
                spool.drain_board(0, 1_000, &mut alpha_tel, &alpha_ctx, &mut alpha_params);
                spool.drain_board(1, 1_000, &mut beta_tel, &beta_ctx, &mut beta_params);
                spool.drain_board(2, 1_000, &mut gamma_tel, &gamma_ctx, &mut gamma_params);
            }
        }

        // Offline faults on beta (2) and gamma (1), plus live param tweaks -> dirty 0x04 patches.
        beta_tel.record_fault(50_000, 1, FaultEvent::SEVERITY_ERROR, 0x0101, 1);
        beta_tel.record_fault(52_000, 2, FaultEvent::SEVERITY_WARN, 0x0202, 2);
        beta_tel.record_drop();
        gamma_tel.record_fault(60_000, 3, FaultEvent::SEVERITY_WARN, 0x0303, 3);

        alpha_params.set(1, 180u8).unwrap();
        alpha_params.set(2, true).unwrap();
        beta_params.set(1, 2_200u16).unwrap();

        // Drain board-gamma earlier (t = 2_000 ms) so it becomes STALE at t = 6_000 ms;
        // drain alpha and beta at t = 5_800 ms so they are OK.
        spool.drain_board(2, 2_000, &mut gamma_tel, &gamma_ctx, &mut gamma_params);
        spool.drain_board(0, 5_800, &mut alpha_tel, &alpha_ctx, &mut alpha_params);
        spool.drain_board(1, 5_800, &mut beta_tel, &beta_ctx, &mut beta_params);

        assert!(alpha_tel.format_hud_line(&alpha_ctx, &mut alpha_hud));
        assert!(beta_tel.format_hud_line(&beta_ctx, &mut beta_hud));
        assert!(gamma_tel.format_hud_line(&gamma_ctx, &mut gamma_hud));
    });

    // Strict zero-alloc proof across all 3 simulated MCUs.
    assert_eq!(device_allocated, 0);
    assert!(alpha_hud.as_str().contains("60.0 FPS") && alpha_hud.as_str().contains("CPU:30.0%"));
    assert!(
        beta_hud.as_str().contains("30.0 FPS")
            && beta_hud.as_str().contains("F:2")
            && beta_hud.as_str().contains("D:1")
    );
    assert!(
        gamma_hud.as_str().contains("15.0 FPS")
            && gamma_hud.as_str().contains("CPU:24.0%")
            && gamma_hud.as_str().contains("F:1")
    );

    // Host ingests every raw wire byte frame straight into FleetTelemetry.
    let names = ["board-alpha", "board-beta", "board-gamma"];
    let mut fleet = FleetTelemetry::new();
    for i in 0..spool.count {
        let board = names[usize::from(spool.board[i])];
        fleet
            .ingest_bytes(board, spool.ts_ms[i], &spool.bytes[i][..spool.lens[i]])
            .unwrap();
    }

    assert_eq!(fleet.len(), 3);
    assert_eq!(fleet.stale_devices(6_000, 2_000), vec!["board-gamma"]);

    // Verify merged snapshots + delta patches, FPS, CPU load, overruns, and drained faults.
    let rec_a = fleet.device("board-alpha").unwrap();
    assert_eq!(rec_a.device_stats.unwrap().fps_x10, 600);
    assert_eq!(rec_a.cpu_load_permille(), Some(300));
    assert_eq!(rec_a.fault_total, 0);
    assert_eq!(rec_a.params.len(), 4);
    assert_eq!(rec_a.params.get(&1), Some(&Scalar::U8(180)));
    assert_eq!(rec_a.params.get(&2), Some(&Scalar::Bool(true)));
    assert_eq!(rec_a.params.get(&3), Some(&Scalar::U16(800)));

    let rec_b = fleet.device("board-beta").unwrap();
    assert_eq!(rec_b.device_stats.unwrap().fps_x10, 300);
    assert_eq!(rec_b.budget.as_ref().unwrap().overruns, 1);
    assert!(rec_b.cpu_load_permille().unwrap() >= 640);
    assert_eq!(rec_b.fault_total, 2);
    assert_eq!(rec_b.faults.len(), 2);
    assert_eq!(rec_b.faults[0].code, 0x0101);
    assert_eq!(rec_b.faults[1].code, 0x0202);
    assert_eq!(rec_b.params.len(), 3);
    assert_eq!(rec_b.params.get(&1), Some(&Scalar::U16(2_200)));

    let rec_g = fleet.device("board-gamma").unwrap();
    assert_eq!(rec_g.device_stats.unwrap().fps_x10, 150);
    assert_eq!(rec_g.cpu_load_permille(), Some(240));
    assert_eq!(rec_g.fault_total, 1);
    assert_eq!(rec_g.faults.len(), 1);
    assert_eq!(rec_g.faults[0].code, 0x0303);
    assert_eq!(rec_g.params.len(), 2);

    let table = fleet.format_table(6_000, 2_000);
    let lines: Vec<&str> = table.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(
        lines[0].contains("CPU%") && lines[0].contains("FAULTS") && lines[0].contains("PARAMS")
    );
    assert!(
        lines[1].starts_with("board-alpha")
            && lines[1].contains("OK")
            && lines[1].contains("60.0")
            && lines[1].contains("30.0")
    );
    assert!(
        lines[2].starts_with("board-beta") && lines[2].contains("OK") && lines[2].contains("30.0")
    );
    assert!(
        lines[3].starts_with("board-gamma")
            && lines[3].contains("STALE")
            && lines[3].contains("15.0")
            && lines[3].contains("24.0")
    );
    assert_eq!(table, fleet.format_table(6_000, 2_000));
}
