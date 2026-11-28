//! Integration tests for `#![no_std]` zero-alloc [`McuStorageFlashMonitor`]:
//! - `Healthy -> WearWarn -> Faulted -> Healthy` non-latching state transitions across partition
//!   utilization, erase-cycle wear, CRC verify failures, OTA/journal rollbacks, and rolling
//!   `commit_us` `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//! - Pure-32-bit `utilization_permille` & `wear_permille`, persisted `set_erase_count()`, `reset()`,
//! - Zero-`core::fmt` `/v1/storage/health` JSON contract (`write_storage_flash_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuStorageFlashMonitor, StorageCommitSample, StorageFlashConfig, StorageHealthVerdict,
    write_storage_flash_health_json,
};

#[test]
fn storage_flash_wear_crc_rollback_and_non_latching_recovery() {
    let mut cfg = StorageFlashConfig::new(4_096, 100_000);
    cfg.window_samples = 4;

    let mut mon: McuStorageFlashMonitor = McuStorageFlashMonitor::new(cfg);
    assert_eq!(mon.verdict(), StorageHealthVerdict::Healthy);

    // 1. Clean commits at 25% utilization (1024/4096 KiB = 250‰) and low wear -> Healthy.
    for _ in 0..4 {
        assert_eq!(
            mon.record_commit(StorageCommitSample {
                partition_used_kib: 1_024,
                erase_delta: 25,
                commit_us: 4_200,
                crc_ok: true,
                rolled_back: false,
            }),
            StorageHealthVerdict::Healthy
        );
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, StorageHealthVerdict::Healthy);
    assert_eq!(s1.utilization_permille, 250);
    assert_eq!(s1.erase_count, 100);
    assert_eq!(s1.wear_permille, 1);
    assert_eq!(s1.commits_ok, 4);
    assert_eq!(s1.crc_verify_failures, 0);
    assert_eq!(s1.rollback_count, 0);
    assert_eq!(s1.windows_completed, 1);

    // 2. High utilization (85% -> 850‰ >= 800‰) -> WearWarn.
    assert_eq!(
        mon.record_commit(StorageCommitSample {
            partition_used_kib: 3_482,
            erase_delta: 0,
            commit_us: 4_500,
            crc_ok: true,
            rolled_back: false,
        }),
        StorageHealthVerdict::WearWarn
    );

    // 3. Seed high persisted erase wear (80_000 / 100_000 = 800‰ >= 750‰) -> stays WearWarn
    // even after space is compacted back to 1024 KiB!
    mon.set_erase_count(80_000);
    assert_eq!(
        mon.record_commit(StorageCommitSample {
            partition_used_kib: 1_024,
            erase_delta: 0,
            commit_us: 4_100,
            crc_ok: true,
            rolled_back: false,
        }),
        StorageHealthVerdict::WearWarn
    );
    assert_eq!(mon.snapshot().wear_permille, 800);

    // 4. Reset wear counter to healthy & trigger CRC failure + rollback in window -> Faulted!
    mon.set_erase_count(500);
    let _ = mon.record_commit(StorageCommitSample {
        partition_used_kib: 1_024,
        erase_delta: 1,
        commit_us: 32_000,
        crc_ok: false,
        rolled_back: true,
    });
    assert_eq!(
        mon.record_commit(StorageCommitSample {
            partition_used_kib: 1_024,
            erase_delta: 1,
            commit_us: 4_000,
            crc_ok: true,
            rolled_back: false,
        }),
        StorageHealthVerdict::Faulted
    );
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, StorageHealthVerdict::Faulted);
    assert_eq!(s2.crc_verify_failures, 1);
    assert_eq!(s2.rollback_count, 1);
    assert_eq!(s2.commit_us.lifetime_max, 32_000);

    // 5. Roll a clean window -> recovers non-latchingly back to Healthy!
    for _ in 0..4 {
        let _ = mon.record_commit(StorageCommitSample {
            partition_used_kib: 1_024,
            erase_delta: 1,
            commit_us: 3_800,
            crc_ok: true,
            rolled_back: false,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, StorageHealthVerdict::Healthy);
    assert_eq!(s3.commits_ok, 4);
    assert_eq!(s3.crc_verify_failures, 0);
    assert_eq!(s3.rollback_count, 0);
    assert_eq!(s3.lifetime_crc_failures, 1);
    assert_eq!(s3.lifetime_rollbacks, 1);
}

#[test]
fn storage_flash_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = StorageFlashConfig::new(4_096, 100_000);
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuStorageFlashMonitor = McuStorageFlashMonitor::new(cfg);
        mon.set_erase_count(10_000);
        for i in 0..4u32 {
            let _ = mon.record_commit(StorageCommitSample {
                partition_used_kib: 2_048,
                erase_delta: 5,
                commit_us: 3_000 + i * 500,
                crc_ok: true,
                rolled_back: false,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, StorageHealthVerdict::Healthy);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_storage_flash_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().erase_count, 0);
        assert_eq!(mon.snapshot().windows_completed, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"healthy\""));
    assert!(json.contains("\"partition_capacity_kib\":4096"));
    assert!(json.contains("\"partition_used_kib\":2048"));
    assert!(json.contains("\"utilization_permille\":500"));
    assert!(json.contains("\"erase_count\":10020"));
    assert!(json.contains("\"erase_limit\":100000"));
    assert!(json.contains("\"wear_permille\":100"));
    assert!(json.contains("\"commits_ok\":4"));
    assert!(json.contains("\"crc_verify_failures\":0"));
    assert!(json.contains("\"rollback_count\":0"));
    assert!(json.contains("\"commit_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":4500"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
