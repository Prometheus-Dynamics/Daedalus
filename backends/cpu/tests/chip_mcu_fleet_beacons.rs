//! Integration tests for `#![no_std]` zero-alloc [`McuFleetBeaconAggregator`]: raw 64-byte
//! `"DHB1"` CRC-32C ingestion, sequence-gap packet loss & out-of-order tracking, wrap-safe
//! `last_seen_ms` staleness & `prune_stale`, `TableFull` / `ReplacedStale` behavior, fleet-wide
//! health counts & exact `AVG / P50 / P90 / P99 / MAX` (zero `min`) for `loop_max_us` & signed
//! `temp_c_x10`, `write_fleet_beacons_json` contract, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BEACON_TEMP_NA, BeaconDecodeError, BeaconIngestKind, BootLoopConfig, HEALTH_BEACON_LEN,
    HealthBeaconError, HealthBeaconMeta, McuBootLoopGuard, McuCompactHealthBeacon,
    McuFleetBeaconAggregator, McuSystemHealthRollup, ResetCause, SubsystemVerdict,
    SystemHealthInputs, fnv1a_node_id_hash, write_fleet_beacons_json,
};

fn make_packet(
    label: &[u8],
    seq: u32,
    overall_unclean_boots: u32,
    loop_max_us: u32,
    det_max_us: u32,
    temp_c_x10: i16,
) -> [u8; HEALTH_BEACON_LEN] {
    let evaluator = McuSystemHealthRollup::default();
    let mut bl = McuBootLoopGuard::new(BootLoopConfig::new());
    if overall_unclean_boots == 0 {
        let _ = bl.record_boot(ResetCause::PowerOn);
    } else {
        for _ in 0..overall_unclean_boots {
            let _ = bl.record_boot(ResetCause::TaskWdt);
        }
    }
    let bl_snap = bl.snapshot();
    let rollup = evaluator.evaluate(&SystemHealthInputs {
        boot_loop: Some(&bl_snap),
        ..SystemHealthInputs::default()
    });
    let meta = HealthBeaconMeta {
        node_id_hash: fnv1a_node_id_hash(label),
        seq,
        uptime_s: 100 + seq,
        fps_x10: 600,
        det_p50_us: det_max_us / 2,
        det_max_us,
        loop_p50_us: loop_max_us / 2,
        loop_p99_us: (loop_max_us * 9) / 10,
        loop_max_us,
        temp_c_x10,
        sram_util_permille: 450,
        active_tags: 2,
        flags: 0,
    };
    let mut out = [0u8; HEALTH_BEACON_LEN];
    McuCompactHealthBeacon::encode_from_rollup(&rollup, meta, &mut out).unwrap();
    out
}

#[test]
fn ingest_seq_gaps_staleness_wraparound_and_fleet_distributions() {
    let mut agg: McuFleetBeaconAggregator<4> = McuFleetBeaconAggregator::new(5_000);

    // Corrupted packet increments decode_errors.
    assert_eq!(
        agg.ingest_raw(&[0u8; 16], 1_000),
        Err(BeaconDecodeError::Wire(HealthBeaconError::BufferTooSmall))
    );
    let mut bad_crc = make_packet(b"n1", 1, 0, 10_000, 3_000, 400);
    bad_crc[12] ^= 0x04;
    assert_eq!(
        agg.ingest_raw(&bad_crc, 1_000),
        Err(BeaconDecodeError::Wire(HealthBeaconError::BadCrc))
    );

    // 4 nodes: n1 (Ok, 10ms, -5.0C), n2 (Warn, 20ms, 45.0C), n3 (Degraded, 30ms, 65.0C),
    // n4 (Critical, 40ms, 85.0C).
    let p1 = make_packet(b"n1", 1, 0, 10_000, 4_000, -50);
    let p2 = make_packet(b"n2", 10, 1, 20_000, 8_000, 450);
    let p3 = make_packet(b"n3", 20, 2, 30_000, 15_000, 650);
    let p4 = make_packet(b"n4", 30, 4, 40_000, 12_000, 850);

    let base_ms = u32::MAX - 500;
    let e1 = agg.ingest_raw(&p1, base_ms).unwrap();
    assert_eq!(e1.kind, BeaconIngestKind::Inserted);
    let _ = agg.ingest_raw(&p2, base_ms.wrapping_add(100)).unwrap();
    let _ = agg.ingest_raw(&p3, base_ms.wrapping_add(200)).unwrap();
    let _ = agg.ingest_raw(&p4, base_ms.wrapping_add(300)).unwrap();

    // 5th distinct node rejected while all 4 slots are fresh!
    let p5 = make_packet(b"n5", 1, 0, 12_000, 5_000, 500);
    assert_eq!(
        agg.ingest_raw(&p5, base_ms.wrapping_add(400)),
        Err(BeaconDecodeError::TableFull)
    );
    assert_eq!(agg.rejected_full(), 1);

    // Sequence gap on n1: seq 1 -> 5 misses 3 packets (2, 3, 4); then duplicate seq 5 -> out_of_order.
    let p1_gap = make_packet(b"n1", 5, 0, 10_000, 4_000, -50);
    let eg = agg.ingest_raw(&p1_gap, base_ms.wrapping_add(600)).unwrap();
    assert_eq!(eg.kind, BeaconIngestKind::Updated);
    assert_eq!(eg.seq_gap_delta, 3);
    assert!(!eg.out_of_order);

    let eo = agg.ingest_raw(&p1_gap, base_ms.wrapping_add(700)).unwrap();
    assert_eq!(eo.seq_gap_delta, 0);
    assert!(eo.out_of_order);

    // Evaluate fleet snapshot across wrap-around timestamp!
    let snap = agg.snapshot(base_ms.wrapping_add(1_000));
    assert_eq!(snap.online_nodes, 4);
    assert_eq!(snap.stale_nodes, 0);
    assert_eq!(snap.ok_nodes, 1);
    assert_eq!(snap.warn_nodes, 1);
    assert_eq!(snap.degraded_nodes, 1);
    assert_eq!(snap.critical_nodes, 1);
    assert_eq!(snap.worst_overall, SubsystemVerdict::Critical);
    assert_eq!(snap.worst_node_hash, fnv1a_node_id_hash(b"n4"));
    assert_eq!(snap.worst_loop_max_us, 40_000);
    assert_eq!(snap.worst_det_max_us, 15_000);
    // Health scores: Ok=1000, Warn=925, Degraded=800, Critical=600 -> avg = 3325 / 4 = 831.25 -> 831.
    assert_eq!(snap.fleet_health_score_permille, 831);
    assert_eq!(snap.total_beacons_ingested, 6);
    assert_eq!(snap.total_seq_gaps, 3);
    assert_eq!(snap.total_out_of_order, 1);
    assert_eq!(snap.decode_errors, 2);

    // Exact loop_max_us distribution over [10_000, 20_000, 30_000, 40_000].
    assert_eq!(snap.loop_max_us.samples, 4);
    assert_eq!(snap.loop_max_us.avg, 25_000);
    assert_eq!(snap.loop_max_us.p50, 20_000);
    assert_eq!(snap.loop_max_us.p90, 40_000);
    assert_eq!(snap.loop_max_us.p99, 40_000);
    assert_eq!(snap.loop_max_us.max, 40_000);

    // Exact signed temp_c_x10 distribution over [-50, 450, 650, 850] -> avg = 1900 / 4 = 475.
    assert_eq!(snap.temp_c_x10.samples, 4);
    assert_eq!(snap.temp_c_x10.avg, 475);
    assert_eq!(snap.temp_c_x10.p50, 450);
    assert_eq!(snap.temp_c_x10.p90, 850);
    assert_eq!(snap.temp_c_x10.p99, 850);
    assert_eq!(snap.temp_c_x10.max, 850);

    // Advance past stale timeout for n2 (last_seen = base + 100) while refreshing n1/n3/n4.
    let t_later = base_ms.wrapping_add(5_200);
    let _ = agg.ingest_raw(
        &make_packet(b"n1", 6, 0, 10_000, 4_000, BEACON_TEMP_NA),
        t_later,
    );
    let _ = agg.ingest_raw(&make_packet(b"n3", 21, 2, 30_000, 15_000, 650), t_later);
    let _ = agg.ingest_raw(&make_packet(b"n4", 31, 4, 40_000, 12_000, 850), t_later);

    let snap2 = agg.snapshot(t_later);
    assert_eq!(snap2.online_nodes, 3);
    assert_eq!(snap2.stale_nodes, 1);
    assert_eq!(snap2.temp_c_x10.samples, 2); // n1 reported BEACON_TEMP_NA

    // Now n5 automatically replaces the stale n2 slot!
    let e5 = agg.ingest_raw(&p5, t_later).unwrap();
    assert_eq!(e5.kind, BeaconIngestKind::ReplacedStale);
    assert!(agg.get_node(fnv1a_node_id_hash(b"n2")).is_none());
    assert!(agg.get_node(fnv1a_node_id_hash(b"n5")).is_some());

    // Explicit prune_stale clears all remaining silent nodes.
    let evicted = agg.prune_stale(t_later.wrapping_add(10_000), 5_000);
    assert_eq!(evicted, 4);
    let empty_snap = agg.snapshot(t_later.wrapping_add(10_000));
    assert_eq!(empty_snap.online_nodes, 0);
    assert_eq!(empty_snap.fleet_health_score_permille, 1_000);
}

#[test]
fn fleet_beacons_json_contract_and_zero_heap() {
    let p1 = make_packet(b"cam-a", 1, 0, 12_000, 4_500, 480);
    let p2 = make_packet(b"cam-b", 2, 2, 28_000, 9_200, 620);
    let mut json_buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut agg: McuFleetBeaconAggregator<4> = McuFleetBeaconAggregator::new(5_000);
        let _ = agg.ingest_raw(&p1, 1_000).unwrap();
        let _ = agg.ingest_raw(&p2, 1_100).unwrap();

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_fleet_beacons_json(&agg, 1_200, &mut tiny),
            Err(WebFrameError)
        );
        let n = agg.write_json(1_200, &mut json_buf).unwrap();
        agg.reset();
        assert_eq!(agg.snapshot(1_200).online_nodes, 0);
        n
    });

    assert_eq!(
        allocs, 0,
        "McuFleetBeaconAggregator must allocate zero heap"
    );

    let json = core::str::from_utf8(&json_buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"online_nodes\":2,\"stale_nodes\":0"));
    assert!(
        json.contains("\"ok_nodes\":1,\"warn_nodes\":0,\"degraded_nodes\":1,\"critical_nodes\":0")
    );
    assert!(json.contains("\"worst_overall\":\"degraded\""));
    assert!(json.contains("\"worst_loop_max_us\":28000,\"worst_det_max_us\":9200"));
    assert!(json.contains("\"fleet_health_score_permille\":900"));
    assert!(json.contains("\"loop_max_us\":{\"samples\":2,\"avg\":20000"));
    assert!(json.contains("\"temp_c_x10\":{\"samples\":2,\"avg\":550"));
    assert!(json.contains("\"nodes\":[{"));
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}
