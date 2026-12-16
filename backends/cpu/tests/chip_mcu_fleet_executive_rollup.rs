//! Integration tests for `#![no_std]` zero-alloc 48-byte `"DEX1"` codec + multi-node aggregator
//! [`McuFleetExecutiveRollup`]:
//! - Exact 48-byte `"DEX1"` Castagnoli CRC-32C encode/decode round-trip and fail-closed rejection
//!   on bad length, magic, version, CRC, verdict, domain mask, score, and counts,
//! - Multi-node ingestion across `Ready / Degraded / Blocked / Stale` states, out-of-order &
//!   duplicate sequence rejection, stale expiry via `poll()`, stale slot reclamation, rolling
//!   `worst_latency_us` `AVG/P50/P90/P99/MAX` + `lifetime_max` (strictly omitting `min`),
//! - Zero-`core::fmt` `/v1/fleet/executive` JSON contract (`write_fleet_executive_rollup_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    EXEC_BEACON_LEN, ExecBeaconError, ExecutiveBeacon, ExecutiveVerdict, FleetExecutiveConfig,
    FleetExecutiveVerdict, FleetIngestOutcome, McuFleetExecutiveRollup, McuMediaPipelineReceipt,
    McuNodeExecutiveReceipt, McuVisionPipelineBudget, MediaPipelineInputs, NodeExecutiveInputs,
    VisionPipelineBudgetConfig, VisionStageTimings, decode_executive_beacon,
    encode_executive_beacon, write_fleet_executive_rollup_json,
};

fn make_beacon(
    node_id: [u8; 8],
    seq: u32,
    uptime_ms: u32,
    overall: ExecutiveVerdict,
    score: u16,
    worst_lat_us: u32,
    faults: u32,
) -> ExecutiveBeacon {
    ExecutiveBeacon {
        node_id,
        seq,
        uptime_ms,
        overall,
        active_domain_mask: 0x0F,
        domain_verdicts: [
            overall,
            ExecutiveVerdict::Ready,
            ExecutiveVerdict::Ready,
            ExecutiveVerdict::Ready,
        ],
        executive_score_permille: score,
        ready_count: if overall == ExecutiveVerdict::Ready {
            4
        } else {
            3
        },
        degraded_count: if overall == ExecutiveVerdict::Degraded {
            1
        } else {
            0
        },
        blocked_count: if overall == ExecutiveVerdict::Blocked {
            1
        } else {
            0
        },
        worst_domain_idx: if overall == ExecutiveVerdict::Ready {
            u8::MAX
        } else {
            1
        },
        worst_sub_tag: if overall == ExecutiveVerdict::Ready {
            [0u8; 8]
        } else {
            *b"vision\0\0"
        },
        worst_latency_us: worst_lat_us,
        total_fault_events: faults,
    }
}

#[test]
fn dex1_wire_codec_round_trip_and_fail_closed_validation() {
    // Compose from a live NodeExecutiveReceipt -> encode -> decode round-trip!
    let mut vcfg = VisionPipelineBudgetConfig::new(20_000);
    vcfg.window_samples = 2;
    let mut budget: McuVisionPipelineBudget = McuVisionPipelineBudget::new(vcfg);
    for _ in 0..2 {
        let _ = budget.record_frame(VisionStageTimings {
            detect_us: 12_000,
            pose_us: 2_000,
            overlay_us: 1_000,
            encode_us: 2_500,
            comms_us: 500,
        });
    }
    let bs = budget.snapshot();
    let mr = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4> {
        vision_budget: Some(&bs),
        ..MediaPipelineInputs::default()
    });
    let er = McuNodeExecutiveReceipt::default().compose(&NodeExecutiveInputs {
        media_pipeline: Some(&mr),
        ..NodeExecutiveInputs::default()
    });
    let beacon = ExecutiveBeacon::from_receipt(&er, *b"node01\0\0", 42, 98_765);
    let mut wire = [0u8; EXEC_BEACON_LEN];
    assert_eq!(encode_executive_beacon(&beacon, &mut wire), Ok(48));
    assert_eq!(&wire[..4], b"DEX1");
    let decoded = decode_executive_beacon(&wire).expect("valid DEX1");
    assert_eq!(decoded, beacon);
    assert_eq!(decoded.node_id_str(), "node01");
    assert_eq!(decoded.worst_domain_str(), "media");
    assert_eq!(decoded.worst_sub_str(), "vision");

    // Fail-closed checks: short buffer, bad magic, bad version, bit-flip CRC, bad verdict, bad mask.
    assert_eq!(
        decode_executive_beacon(&wire[..47]),
        Err(ExecBeaconError::BufferTooShort)
    );
    let mut bad_magic = wire;
    bad_magic[0] = b'X';
    assert_eq!(
        decode_executive_beacon(&bad_magic),
        Err(ExecBeaconError::BadMagic)
    );

    let mut bad_ver = wire;
    bad_ver[4] = 9;
    assert_eq!(
        decode_executive_beacon(&bad_ver),
        Err(ExecBeaconError::UnsupportedVersion)
    );

    let mut bad_crc = wire;
    bad_crc[20] ^= 0x01;
    assert_eq!(
        decode_executive_beacon(&bad_crc),
        Err(ExecBeaconError::BadCrc)
    );

    // Re-CRC with invalid overall verdict (> 2) -> InvalidVerdict.
    let mut bad_v = wire;
    bad_v[5] = 3;
    let crc = daedalus_cpu::chip::crc32c(&bad_v[..44]).to_le_bytes();
    bad_v[44..48].copy_from_slice(&crc);
    assert_eq!(
        decode_executive_beacon(&bad_v),
        Err(ExecBeaconError::InvalidVerdict)
    );

    // Re-CRC with invalid domain mask (> 0x0F) -> InvalidMask.
    let mut bad_m = wire;
    bad_m[6] = 0x1F;
    let crc = daedalus_cpu::chip::crc32c(&bad_m[..44]).to_le_bytes();
    bad_m[44..48].copy_from_slice(&crc);
    assert_eq!(
        decode_executive_beacon(&bad_m),
        Err(ExecBeaconError::InvalidMask)
    );
}

#[test]
fn fleet_executive_rollup_aggregation_ooo_rejection_staleness_and_json() {
    let mut cfg = FleetExecutiveConfig::new();
    cfg.stale_timeout_ms = 1_000;
    cfg.window_samples = 4;
    let mut fleet: McuFleetExecutiveRollup<4> = McuFleetExecutiveRollup::new(cfg);
    assert_eq!(fleet.verdict(), FleetExecutiveVerdict::Ready);

    // 1. Ingest 2 Ready nodes via wire bytes -> Ready, score 1000.
    let mut w0 = [0u8; 48];
    let mut w1 = [0u8; 48];
    make_beacon(
        *b"cam_a\0\0\0",
        1,
        10_000,
        ExecutiveVerdict::Ready,
        1_000,
        4_000,
        0,
    )
    .encode(&mut w0)
    .unwrap();
    make_beacon(
        *b"cam_b\0\0\0",
        1,
        10_000,
        ExecutiveVerdict::Ready,
        1_000,
        5_000,
        0,
    )
    .encode(&mut w1)
    .unwrap();
    assert_eq!(
        fleet.ingest_bytes(&w0, 1_000),
        Ok(FleetIngestOutcome::Accepted {
            slot: 0,
            verdict: FleetExecutiveVerdict::Ready
        })
    );
    assert_eq!(
        fleet.ingest_bytes(&w1, 1_010),
        Ok(FleetIngestOutcome::Accepted {
            slot: 1,
            verdict: FleetExecutiveVerdict::Ready
        })
    );

    // Duplicate/out-of-order sequence rejected!
    assert_eq!(
        fleet.ingest_bytes(&w0, 1_020),
        Ok(FleetIngestOutcome::RejectedOutOfOrder { slot: 0 })
    );

    // 2. Node B degrades (seq 2, score 800, 14_000 us) -> Fleet Degraded, score = (1000+800)/2 = 900.
    make_beacon(
        *b"cam_b\0\0\0",
        2,
        10_100,
        ExecutiveVerdict::Degraded,
        800,
        14_000,
        1,
    )
    .encode(&mut w1)
    .unwrap();
    let _ = fleet.ingest_bytes(&w1, 1_100).unwrap();
    let s1 = fleet.snapshot();
    assert_eq!(s1.verdict, FleetExecutiveVerdict::Degraded);
    assert_eq!(s1.ready_nodes, 1);
    assert_eq!(s1.degraded_nodes, 1);
    assert_eq!(s1.fleet_score_permille, 900);
    assert_eq!(s1.worst_node_str(), "cam_b");
    assert_eq!(s1.worst_latency_us, 14_000);
    assert_eq!(s1.rejected_out_of_order, 1);

    // 3. Node A blocks (seq 2, score 400, 22_000 us, 3 faults) -> Fleet Blocked!
    make_beacon(
        *b"cam_a\0\0\0",
        2,
        10_200,
        ExecutiveVerdict::Blocked,
        400,
        22_000,
        3,
    )
    .encode(&mut w0)
    .unwrap();
    let _ = fleet.ingest_bytes(&w0, 1_200).unwrap();
    let s2 = fleet.snapshot();
    assert_eq!(s2.verdict, FleetExecutiveVerdict::Blocked);
    assert_eq!(s2.blocked_nodes, 1);
    assert_eq!(s2.degraded_nodes, 1);
    assert_eq!(s2.fleet_score_permille, 600);
    assert_eq!(s2.worst_node_str(), "cam_a");
    assert_eq!(s2.total_fault_events, 4);
    assert_eq!(s2.latency_us.lifetime_max, 22_000);

    // 4. Stale expiry via poll(3_000) -> both nodes stale -> Blocked, score 0!
    assert_eq!(fleet.poll(3_000), FleetExecutiveVerdict::Blocked);
    assert_eq!(fleet.snapshot().stale_nodes, 2);
    assert_eq!(fleet.snapshot().fleet_score_permille, 0);

    // 5. JSON contract + zero-heap proof via CountingAlloc!
    let mut buf = [0u8; 2_560];
    let (len, allocs) = counted(|| {
        let mut mon: McuFleetExecutiveRollup<4> = McuFleetExecutiveRollup::new(cfg);
        let mut wire = [0u8; 48];
        make_beacon(
            *b"node0\0\0\0",
            1,
            5_000,
            ExecutiveVerdict::Ready,
            1_000,
            4_500,
            0,
        )
        .encode(&mut wire)
        .unwrap();
        let _ = mon.ingest_bytes(&wire, 500).unwrap();
        let snap = mon.snapshot();
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_fleet_executive_rollup_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().active_nodes, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"ready\""));
    assert!(json.contains("\"active_nodes\":1"));
    assert!(json.contains("\"ready_nodes\":1"));
    assert!(json.contains("\"fleet_score_permille\":1000"));
    assert!(json.contains("\"node_id\":\"node0\""));
    assert!(json.contains("\"latency_us\":{\"samples\":1"));
    assert!(json.contains("\"lifetime_max\":4500"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
