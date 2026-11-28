//! Integration tests for `#![no_std]` zero-alloc 7-domain crown composer
//! [`McuFullNodeHealthReceipt`] + 48-byte `"DFN1"` Castagnoli CRC-32C wire codec:
//! - Composes all 7 domain receipts (`vision`, `media`, `runtime`, `platform`, `ops`,
//!   `reliability`, `peripherals`) across empty, all-7 Nominal, Degraded, and Faulted scenarios,
//! - Verifies `active_domain_mask` (`0x7F`), `nominal / degraded / faulted` counts,
//!   `full_score_permille`, `worst_domain_str()` (including 11-byte `"reliability"` &
//!   `"peripherals"`), `total_faults`,
//! - Exact lossless 48-byte `"DFN1"` Castagnoli CRC-32C encode/decode round-trip + fail-closed
//!   corruption matrix (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`,
//!   `InvalidVerdict`, `InvalidMask`, `InvalidScore`, `InvalidCounts`),
//! - Zero-`core::fmt` `/v1/node/full-health` JSON contract (`write_full_node_health_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DFN1_WIRE_LEN, Dfn1Error, FULL_NODE_DOMAIN_MASK_ALL, FullNodeHealthInputs, FullNodeVerdict,
    I2cBusHealthConfig, I2cTxnSample, I2cTxnStatus, McuFullNodeHealthReceipt,
    McuI2cBusHealthMonitor, McuMediaPipelineReceipt, McuOpsHealthReceipt,
    McuPeripheralsHealthReceipt, McuPlatformHealthReceipt, McuReliabilityReceipt,
    McuRuntimeAuditReceipt, McuStorageFlashMonitor, McuVisionComplianceReceipt,
    MediaPipelineInputs, OpsHealthInputs, PeripheralsHealthInputs, PlatformHealthInputs,
    ReliabilityInputs, RuntimeAuditInputs, StorageCommitSample, StorageFlashConfig,
    VisionComplianceInputs, crc32c, decode_dfn1, encode_dfn1, write_full_node_health_receipt_json,
};

#[test]
fn full_node_health_composes_all_seven_domains_and_dfn1_wire_round_trip() {
    let crown = McuFullNodeHealthReceipt::default();

    // 1. Empty inputs -> Nominal, mask 0x00, score 1000, worst "none".
    let empty = crown.compose(&FullNodeHealthInputs::default());
    assert_eq!(empty.overall, FullNodeVerdict::Nominal);
    assert_eq!(empty.active_domain_mask, 0x00);
    assert_eq!(empty.full_score_permille, 1_000);
    assert_eq!(empty.worst_domain_str(), "none");

    // 2. All 7 domains present & nominal -> Nominal, mask 0x7F, score 1000.
    let r_vis = McuVisionComplianceReceipt::default().evaluate(&VisionComplianceInputs::default());
    let r_med = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4>::default());
    let r_run = McuRuntimeAuditReceipt::default().compose(&RuntimeAuditInputs::<4, 4>::default());
    let r_plt =
        McuPlatformHealthReceipt::default().compose(&PlatformHealthInputs::<4, 8>::default());
    let r_ops = McuOpsHealthReceipt::default().compose(&OpsHealthInputs::default());
    let r_rel = McuReliabilityReceipt::default().compose(&ReliabilityInputs::default());
    let r_per =
        McuPeripheralsHealthReceipt::default().compose(&PeripheralsHealthInputs::<2>::default());

    let full_ok = crown.compose(&FullNodeHealthInputs {
        vision: Some(&r_vis),
        media: Some(&r_med),
        runtime: Some(&r_run),
        platform: Some(&r_plt),
        ops: Some(&r_ops),
        reliability: Some(&r_rel),
        peripherals: Some(&r_per),
    });
    assert_eq!(full_ok.overall, FullNodeVerdict::Nominal);
    assert_eq!(full_ok.active_domain_mask, FULL_NODE_DOMAIN_MASK_ALL);
    assert_eq!(full_ok.nominal_count, 7);
    assert_eq!(full_ok.degraded_count, 0);
    assert_eq!(full_ok.faulted_count, 0);
    assert_eq!(full_ok.full_score_permille, 1_000);
    assert_eq!(full_ok.worst_domain_str(), "none");

    // 3. Degrade reliability (storage wear warn) + fault peripherals (I2C NACKs) -> Faulted!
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
    let r_rel_deg = McuReliabilityReceipt::default().compose(&ReliabilityInputs {
        storage_flash: Some(&ss),
        ..ReliabilityInputs::default()
    });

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
    let r_per_flt = McuPeripheralsHealthReceipt::default().compose(&PeripheralsHealthInputs {
        i2c_bus: Some(&bs),
        ..PeripheralsHealthInputs::default()
    });

    let full_flt = crown.compose(&FullNodeHealthInputs {
        vision: Some(&r_vis),
        media: Some(&r_med),
        runtime: Some(&r_run),
        platform: Some(&r_plt),
        ops: Some(&r_ops),
        reliability: Some(&r_rel_deg),
        peripherals: Some(&r_per_flt),
    });
    assert_eq!(full_flt.overall, FullNodeVerdict::Faulted);
    assert_eq!(full_flt.nominal_count, 5);
    assert_eq!(full_flt.degraded_count, 1);
    assert_eq!(full_flt.faulted_count, 1);
    assert_eq!(full_flt.full_score_permille, 530); // 1000 - 120 - 350
    assert_eq!(full_flt.worst_domain_str(), "peripherals");
    assert_eq!(full_flt.total_faults, 2);

    // 4. Lossless 48-byte DFN1 wire round-trip + fail-closed corruption checks.
    let mut wire = [0u8; DFN1_WIRE_LEN];
    assert_eq!(encode_dfn1(&full_flt, &mut wire), Ok(48));
    assert_eq!(&wire[..4], b"DFN1");
    assert_eq!(decode_dfn1(&wire), Ok(full_flt));

    assert_eq!(decode_dfn1(&wire[..47]), Err(Dfn1Error::BufferTooShort));
    let mut bad = wire;
    bad[0] = b'X';
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::BadMagic));
    let mut bad = wire;
    bad[4] = 9;
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::UnsupportedVersion));
    let mut bad = wire;
    bad[15] ^= 0x01;
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::BadCrc));

    // Re-CRC with invalid overall verdict -> InvalidVerdict.
    let mut bad = wire;
    bad[5] = 3;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::InvalidVerdict));

    // Re-CRC with invalid mask (> 0x7F) -> InvalidMask.
    let mut bad = wire;
    bad[6] = 0xFF;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::InvalidMask));

    // Re-CRC with invalid score (> 1000) -> InvalidScore.
    let mut bad = wire;
    bad[12..14].copy_from_slice(&1_500u16.to_le_bytes());
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::InvalidScore));

    // Re-CRC with mismatched counts -> InvalidCounts.
    let mut bad = wire;
    bad[7] = 0;
    let c = crc32c(&bad[..44]).to_le_bytes();
    bad[44..48].copy_from_slice(&c);
    assert_eq!(decode_dfn1(&bad), Err(Dfn1Error::InvalidCounts));
}

#[test]
fn full_node_health_json_contract_zero_min_and_zero_heap_proof() {
    let crown = McuFullNodeHealthReceipt::default();
    let r_vis = McuVisionComplianceReceipt::default().evaluate(&VisionComplianceInputs::default());
    let r_med = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4>::default());
    let r_run = McuRuntimeAuditReceipt::default().compose(&RuntimeAuditInputs::<4, 4>::default());
    let r_plt =
        McuPlatformHealthReceipt::default().compose(&PlatformHealthInputs::<4, 8>::default());
    let r_ops = McuOpsHealthReceipt::default().compose(&OpsHealthInputs::default());
    let r_rel = McuReliabilityReceipt::default().compose(&ReliabilityInputs::default());
    let r_per =
        McuPeripheralsHealthReceipt::default().compose(&PeripheralsHealthInputs::<2>::default());

    let mut json_buf = [0u8; 1_024];
    let mut wire = [0u8; DFN1_WIRE_LEN];
    let (len, allocs) = counted(|| {
        let receipt = crown.compose(&FullNodeHealthInputs {
            vision: Some(&r_vis),
            media: Some(&r_med),
            runtime: Some(&r_run),
            platform: Some(&r_plt),
            ops: Some(&r_ops),
            reliability: Some(&r_rel),
            peripherals: Some(&r_per),
        });
        let _ = receipt.encode_dfn1(&mut wire).unwrap();
        let decoded = decode_dfn1(&wire).unwrap();
        assert_eq!(decoded, receipt);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_full_node_health_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        receipt.write_json(&mut json_buf).unwrap()
    });
    assert_eq!(allocs, 0, "compose + DFN1 + JSON must not allocate");

    let json = core::str::from_utf8(&json_buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"nominal\""));
    assert!(json.contains("\"worst_domain\":\"none\""));
    assert!(json.contains("\"active_domain_mask\":127"));
    assert!(json.contains("\"nominal_count\":7"));
    assert!(json.contains("\"full_score_permille\":1000"));
    assert!(json.contains("\"total_faults\":0"));
    assert!(json.contains("\"name\":\"vision\""));
    assert!(json.contains("\"name\":\"media\""));
    assert!(json.contains("\"name\":\"runtime\""));
    assert!(json.contains("\"name\":\"platform\""));
    assert!(json.contains("\"name\":\"ops\""));
    assert!(json.contains("\"name\":\"reliability\""));
    assert!(json.contains("\"name\":\"peripherals\""));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
