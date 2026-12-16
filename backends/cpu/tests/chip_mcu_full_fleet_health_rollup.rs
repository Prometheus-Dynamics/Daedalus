//! Integration tests for `#![no_std]` zero-alloc [`McuFullFleetHealthRollup`] + 48-byte `"DFF1"`
//! Castagnoli CRC-32C fleet wire codec:
//! - End-to-end ingestion of live 48-byte `"DFN1"` packets + direct `FullNodeHealthReceipt`
//!   updates across `Nominal -> Degraded -> Faulted`, stale detection, `prune_stale()`, and
//!   deterministic eviction (`EvictedStale` / `EvictedOldest`),
//! - Exact lossless 48-byte `"DFF1"` Castagnoli CRC-32C encode/decode round-trip + fail-closed
//!   corruption matrix (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`,
//!   `InvalidVerdict`, `InvalidMask`, `InvalidScore`, `InvalidCounts`),
//! - Zero-`core::fmt` `/v1/fleet/full-health` JSON contract (`write_full_fleet_health_json`,
//!   `WebFrameError`, strictly zero `min` keys), `reset()`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DFF1_WIRE_LEN, DFN1_WIRE_LEN, Dff1Error, Dfn1Error, FULL_NODE_DOMAIN_MASK_ALL, FullFleetConfig,
    FullFleetIngestOutcome, FullNodeHealthInputs, FullNodeVerdict, I2cBusHealthConfig,
    I2cTxnSample, I2cTxnStatus, McuFullFleetHealthRollup, McuFullNodeHealthReceipt,
    McuI2cBusHealthMonitor, McuMediaPipelineReceipt, McuOpsHealthReceipt,
    McuPeripheralsHealthReceipt, McuPlatformHealthReceipt, McuReliabilityReceipt,
    McuRuntimeAuditReceipt, McuStorageFlashMonitor, McuVisionComplianceReceipt,
    MediaPipelineInputs, OpsHealthInputs, PeripheralsHealthInputs, PlatformHealthInputs,
    ReliabilityInputs, RuntimeAuditInputs, StorageCommitSample, StorageFlashConfig,
    VisionComplianceInputs, crc32c, decode_dff1, encode_dff1, encode_dfn1,
    write_full_fleet_health_json,
};

fn make_nominal_dfn1() -> [u8; DFN1_WIRE_LEN] {
    let r_vis = McuVisionComplianceReceipt::default().evaluate(&VisionComplianceInputs::default());
    let r_med = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4>::default());
    let r_run = McuRuntimeAuditReceipt::default().compose(&RuntimeAuditInputs::<4, 4>::default());
    let r_plt =
        McuPlatformHealthReceipt::default().compose(&PlatformHealthInputs::<4, 8>::default());
    let r_ops = McuOpsHealthReceipt::default().compose(&OpsHealthInputs::default());
    let r_rel = McuReliabilityReceipt::default().compose(&ReliabilityInputs::default());
    let r_per =
        McuPeripheralsHealthReceipt::default().compose(&PeripheralsHealthInputs::<2>::default());
    let full = McuFullNodeHealthReceipt::default().compose(&FullNodeHealthInputs {
        vision: Some(&r_vis),
        media: Some(&r_med),
        runtime: Some(&r_run),
        platform: Some(&r_plt),
        ops: Some(&r_ops),
        reliability: Some(&r_rel),
        peripherals: Some(&r_per),
    });
    let mut wire = [0u8; DFN1_WIRE_LEN];
    encode_dfn1(&full, &mut wire).unwrap();
    wire
}

fn make_degraded_reliability_dfn1() -> [u8; DFN1_WIRE_LEN] {
    let mut scfg = StorageFlashConfig::new(4_096, 100_000);
    scfg.window_samples = 2;
    let mut storage: McuStorageFlashMonitor = McuStorageFlashMonitor::new(scfg);
    storage.set_erase_count(80_000);
    let _ = storage.record_commit(StorageCommitSample {
        partition_used_kib: 1_024,
        erase_delta: 0,
        commit_us: 3_000,
        crc_ok: true,
        rolled_back: false,
    });
    let ss = storage.snapshot();
    let r_rel = McuReliabilityReceipt::default().compose(&ReliabilityInputs {
        storage_flash: Some(&ss),
        ..ReliabilityInputs::default()
    });
    let full = McuFullNodeHealthReceipt::default().compose(&FullNodeHealthInputs {
        reliability: Some(&r_rel),
        ..FullNodeHealthInputs::default()
    });
    let mut wire = [0u8; DFN1_WIRE_LEN];
    encode_dfn1(&full, &mut wire).unwrap();
    wire
}

fn make_faulted_peripherals_dfn1() -> [u8; DFN1_WIRE_LEN] {
    let mut bcfg = I2cBusHealthConfig::new();
    bcfg.window_samples = 2;
    let mut i2c: McuI2cBusHealthMonitor<2> = McuI2cBusHealthMonitor::new(bcfg);
    i2c.register_bus(0, "sccb").unwrap();
    for _ in 0..2 {
        let _ = i2c
            .record_txn(I2cTxnSample {
                bus_idx: 0,
                txn_us: 400,
                status: I2cTxnStatus::Nack,
                bus_recovered: false,
            })
            .unwrap();
    }
    let bs = i2c.snapshot();
    let r_per = McuPeripheralsHealthReceipt::default().compose(&PeripheralsHealthInputs {
        i2c_bus: Some(&bs),
        ..PeripheralsHealthInputs::default()
    });
    let full = McuFullNodeHealthReceipt::default().compose(&FullNodeHealthInputs {
        peripherals: Some(&r_per),
        ..FullNodeHealthInputs::default()
    });
    let mut wire = [0u8; DFN1_WIRE_LEN];
    encode_dfn1(&full, &mut wire).unwrap();
    wire
}

#[test]
fn full_fleet_rollup_dfn1_ingest_eviction_stale_prune_and_dff1_codec() {
    let mut fleet: McuFullFleetHealthRollup<2> = McuFullFleetHealthRollup::new(FullFleetConfig {
        stale_timeout_ms: 1_000,
    });
    let pkt_ok = make_nominal_dfn1();
    let pkt_deg = make_degraded_reliability_dfn1();
    let pkt_flt = make_faulted_peripherals_dfn1();

    // Bad DFN1 packet fails closed and increments rejected counter.
    assert_eq!(
        fleet.ingest_dfn1(*b"bad0\0\0\0\0", &pkt_ok[..10], 100),
        Err(Dfn1Error::BufferTooShort)
    );
    assert_eq!(fleet.rejected_bad_packets(), 1);

    // Insert 2 nodes: cam0 Nominal (all 7 domains), cam1 Degraded (reliability).
    assert_eq!(
        fleet.ingest_dfn1(*b"cam0\0\0\0\0", &pkt_ok, 1_000),
        Ok(FullFleetIngestOutcome::Inserted {
            slot: 0,
            overall: FullNodeVerdict::Nominal
        })
    );
    assert_eq!(
        fleet.ingest_dfn1(*b"cam1\0\0\0\0", &pkt_deg, 1_100),
        Ok(FullFleetIngestOutcome::Inserted {
            slot: 1,
            overall: FullNodeVerdict::Degraded
        })
    );
    let s1 = fleet.summary();
    assert_eq!(s1.overall, FullNodeVerdict::Degraded);
    assert_eq!(s1.total_nodes, 2);
    assert_eq!(s1.nominal_nodes, 1);
    assert_eq!(s1.degraded_nodes, 1);
    assert_eq!(s1.fleet_full_score_permille, 940); // (1000 + 880) / 2
    assert_eq!(s1.worst_node_str(), "cam1");
    assert_eq!(s1.worst_domain_str(), "reliability");
    assert_eq!(s1.union_active_domain_mask, FULL_NODE_DOMAIN_MASK_ALL);

    // Insert 3rd node cam2 (Faulted peripherals) while full -> evicts oldest active slot (cam0).
    assert_eq!(
        fleet.ingest_dfn1(*b"cam2\0\0\0\0", &pkt_flt, 1_200),
        Ok(FullFleetIngestOutcome::EvictedOldest {
            slot: 0,
            overall: FullNodeVerdict::Faulted
        })
    );
    assert_eq!(fleet.evicted_nodes(), 1);
    let s2 = fleet.summary();
    assert_eq!(s2.overall, FullNodeVerdict::Faulted);
    assert_eq!(s2.degraded_nodes, 1);
    assert_eq!(s2.faulted_nodes, 1);
    assert_eq!(s2.worst_node_str(), "cam2");
    assert_eq!(s2.worst_domain_str(), "peripherals");
    assert_eq!(s2.total_fleet_faults, 2);

    // Lossless 48-byte DFF1 round-trip + fail-closed corruption checks.
    let mut dff = [0u8; DFF1_WIRE_LEN];
    assert_eq!(encode_dff1(&s2, &mut dff), Ok(48));
    assert_eq!(&dff[..4], b"DFF1");
    assert_eq!(decode_dff1(&dff), Ok(s2));

    assert_eq!(decode_dff1(&dff[..47]), Err(Dff1Error::BufferTooShort));
    let mut bad = dff;
    bad[0] = b'Z';
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::BadMagic));
    let mut bad = dff;
    bad[4] = 9;
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::UnsupportedVersion));
    let mut bad = dff;
    bad[18] ^= 0x01;
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::BadCrc));

    let mut bad = dff;
    bad[5] = 3;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::InvalidVerdict));

    let mut bad = dff;
    bad[6] = 0x80;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::InvalidMask));

    let mut bad = dff;
    bad[12..14].copy_from_slice(&1_500u16.to_le_bytes());
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::InvalidScore));

    let mut bad = dff;
    bad[7] = 9;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dff1(&bad), Err(Dff1Error::InvalidCounts));

    // Stale expiry + prune_stale().
    assert_eq!(fleet.poll(3_000), FullNodeVerdict::Faulted);
    assert_eq!(fleet.summary().stale_nodes, 2);
    assert_eq!(fleet.prune_stale(3_000), 2);
    assert_eq!(fleet.summary().total_nodes, 0);
    assert_eq!(fleet.summary().overall, FullNodeVerdict::Nominal);
}

#[test]
fn full_fleet_rollup_json_contract_zero_min_and_zero_heap_proof() {
    let pkt_ok = make_nominal_dfn1();
    let mut json_buf = [0u8; 1_024];
    let mut dff = [0u8; DFF1_WIRE_LEN];

    let (len, allocs) = counted(|| {
        let mut fleet: McuFullFleetHealthRollup<4> =
            McuFullFleetHealthRollup::new(FullFleetConfig {
                stale_timeout_ms: 5_000,
            });
        let _ = fleet.ingest_dfn1(*b"node0\0\0\0", &pkt_ok, 1_000).unwrap();
        let _ = fleet.ingest_dfn1(*b"node1\0\0\0", &pkt_ok, 1_050).unwrap();
        let summary = fleet.summary();
        let _ = summary.encode_dff1(&mut dff).unwrap();
        assert_eq!(decode_dff1(&dff), Ok(summary));
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_full_fleet_health_json(&summary, &mut tiny),
            Err(WebFrameError)
        );
        let n = fleet.write_json(&mut json_buf).unwrap();
        fleet.reset();
        assert_eq!(fleet.summary().total_nodes, 0);
        n
    });
    assert_eq!(allocs, 0, "DFN1 ingest + DFF1 + JSON must not allocate");

    let json = core::str::from_utf8(&json_buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"nominal\""));
    assert!(json.contains("\"worst_node_id\":\"none\""));
    assert!(json.contains("\"worst_domain\":\"none\""));
    assert!(json.contains("\"total_nodes\":2"));
    assert!(json.contains("\"nominal_nodes\":2"));
    assert!(json.contains("\"fleet_full_score_permille\":1000"));
    assert!(json.contains("\"total_fleet_faults\":0"));
    assert!(json.contains("\"union_active_domain_mask\":127"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
