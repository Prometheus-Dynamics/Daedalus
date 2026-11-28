//! Integration tests for `#![no_std]` zero-alloc borrowed 3-monitor persistence & reliability
//! composer [`McuReliabilityReceipt`]:
//! - Composes live snapshots of `McuStorageFlashMonitor`, `McuOtaUpdateMonitor`, and
//!   `McuWatchdogResetMonitor` across empty, all-Healthy, Degraded, and Faulted scenarios,
//! - Verifies `active_monitor_mask` (`0x07`), `healthy / degraded / faulted` counts,
//!   `reliability_score_permille`, `worst_monitor_str()`, `max_wear_permille`, `total_rollbacks`,
//!   `total_unexpected_resets`,
//! - Zero-`core::fmt` `/v1/reliability/health` JSON contract (`write_reliability_receipt_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys) and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuOtaUpdateMonitor, McuReliabilityReceipt, McuStorageFlashMonitor, McuWatchdogResetMonitor,
    OtaChunkSample, OtaUpdateConfig, ReliabilityInputs, ReliabilityVerdict, StorageCommitSample,
    StorageFlashConfig, WatchdogResetConfig, WdtResetCause, write_reliability_receipt_json,
};

fn build_healthy_monitors() -> (
    McuStorageFlashMonitor,
    McuOtaUpdateMonitor,
    McuWatchdogResetMonitor,
) {
    let mut scfg = StorageFlashConfig::new(4_096, 100_000);
    scfg.window_samples = 4;
    let mut storage = McuStorageFlashMonitor::new(scfg);
    storage.set_erase_count(5_000);
    for _ in 0..4 {
        let _ = storage.record_commit(StorageCommitSample {
            partition_used_kib: 1_024,
            erase_delta: 0,
            commit_us: 3_500,
            crc_ok: true,
            rolled_back: false,
        });
    }

    let mut ocfg = OtaUpdateConfig::new();
    ocfg.window_samples = 4;
    let ota = McuOtaUpdateMonitor::new(ocfg, 0);

    let mut wcfg = WatchdogResetConfig::new(5_000);
    wcfg.window_samples = 4;
    let mut wdt = McuWatchdogResetMonitor::new(wcfg);
    let _ = wdt.record_boot(WdtResetCause::PowerOn, 3, 1);
    for i in 1..=4u32 {
        let _ = wdt.record_feed(i * 1_000);
    }

    (storage, ota, wdt)
}

#[test]
fn reliability_receipt_composes_all_three_monitors_across_verdicts() {
    let composer = McuReliabilityReceipt::default();

    // 1. Empty inputs -> Healthy, mask 0x00, score 1000, worst "none".
    let empty = composer.compose(&ReliabilityInputs::default());
    assert_eq!(empty.overall, ReliabilityVerdict::Healthy);
    assert_eq!(empty.active_monitor_mask, 0x00);
    assert_eq!(empty.reliability_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");

    // 2. All 3 healthy -> Healthy, mask 0x07, score 1000, wear 50‰, unexpected resets 1.
    let (mut storage, mut ota, mut wdt) = build_healthy_monitors();
    let (ss, os, ws) = (storage.snapshot(), ota.snapshot(), wdt.snapshot());
    let r_ok = composer.compose(&ReliabilityInputs {
        storage_flash: Some(&ss),
        ota_update: Some(&os),
        watchdog_reset: Some(&ws),
    });
    assert_eq!(r_ok.overall, ReliabilityVerdict::Healthy);
    assert_eq!(r_ok.active_monitor_mask, 0x07);
    assert_eq!(r_ok.healthy_count, 3);
    assert_eq!(r_ok.degraded_count, 0);
    assert_eq!(r_ok.faulted_count, 0);
    assert_eq!(r_ok.reliability_score_permille, 1_000);
    assert_eq!(r_ok.worst_monitor_str(), "none");
    assert_eq!(r_ok.max_wear_permille, 50);
    assert_eq!(r_ok.total_rollbacks, 0);
    assert_eq!(r_ok.total_unexpected_resets, 1);

    // 3. Start active OTA session -> Degraded, score 800, worst "ota".
    let _ = ota.begin_session(1, 4);
    let _ = ota.record_chunk(OtaChunkSample {
        chunk_bytes: 4_096,
        write_us: 2_500,
        crc_ok: true,
    });
    let os_act = ota.snapshot();
    let r_deg = composer.compose(&ReliabilityInputs {
        storage_flash: Some(&ss),
        ota_update: Some(&os_act),
        watchdog_reset: Some(&ws),
    });
    assert_eq!(r_deg.overall, ReliabilityVerdict::Degraded);
    assert_eq!(r_deg.healthy_count, 2);
    assert_eq!(r_deg.degraded_count, 1);
    assert_eq!(r_deg.reliability_score_permille, 800);
    assert_eq!(r_deg.worst_monitor_str(), "ota");

    // 4. Storage wear warn (800‰) + storage rollback + OTA rollback + WDT unexpected boot -> Faulted!
    storage.set_erase_count(80_000);
    for _ in 0..4 {
        let _ = storage.record_commit(StorageCommitSample {
            partition_used_kib: 1_024,
            erase_delta: 0,
            commit_us: 3_500,
            crc_ok: true,
            rolled_back: true,
        });
    }
    let _ = ota.record_rollback(0);
    let _ = wdt.record_boot(WdtResetCause::Watchdog, 4, 1);
    let (ss2, os2, ws2) = (storage.snapshot(), ota.snapshot(), wdt.snapshot());
    let r_flt = composer.compose(&ReliabilityInputs {
        storage_flash: Some(&ss2),
        ota_update: Some(&os2),
        watchdog_reset: Some(&ws2),
    });
    assert_eq!(r_flt.overall, ReliabilityVerdict::Faulted);
    assert_eq!(r_flt.faulted_count, 3);
    assert_eq!(r_flt.reliability_score_permille, 0);
    assert_eq!(r_flt.max_wear_permille, 800);
    assert_eq!(r_flt.total_rollbacks, 5);
    assert_eq!(r_flt.total_unexpected_resets, 2);
    // All 3 Faulted; tie-break picks largest detail (watchdog p99 = 1000 > storage wear = 800).
    assert_eq!(r_flt.worst_monitor_str(), "watchdog");
}

#[test]
fn reliability_receipt_json_contract_zero_min_and_zero_heap_proof() {
    let (storage, ota, wdt) = build_healthy_monitors();
    let composer = McuReliabilityReceipt::default();
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let (ss, os, ws) = (storage.snapshot(), ota.snapshot(), wdt.snapshot());
        let receipt = composer.compose(&ReliabilityInputs {
            storage_flash: Some(&ss),
            ota_update: Some(&os),
            watchdog_reset: Some(&ws),
        });
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_reliability_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        receipt.write_json(&mut buf).unwrap()
    });
    assert_eq!(allocs, 0, "compose + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"healthy\""));
    assert!(json.contains("\"worst_monitor\":\"none\""));
    assert!(json.contains("\"active_monitor_mask\":7"));
    assert!(json.contains("\"healthy_count\":3"));
    assert!(json.contains("\"reliability_score_permille\":1000"));
    assert!(json.contains("\"max_wear_permille\":50"));
    assert!(json.contains("\"total_rollbacks\":0"));
    assert!(json.contains("\"total_unexpected_resets\":1"));
    assert!(json.contains("\"name\":\"storage\""));
    assert!(json.contains("\"name\":\"ota\""));
    assert!(json.contains("\"name\":\"watchdog\""));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
