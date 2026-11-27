//! Zero-alloc tests for `CpuLoadMeter` (pure 32-bit integer utilization) and `FaultLog<N>`.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_FAULT_LOG, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    CpuLoadMeter, FaultEvent, FaultLog, FaultLogReport, StrBuf, decode_fault_log, ratio_to_permille,
};

static STATIC_CPU_LOAD: CpuLoadMeter = CpuLoadMeter::new();
static STATIC_FAULT_LOG: FaultLog<8> = FaultLog::new();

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
