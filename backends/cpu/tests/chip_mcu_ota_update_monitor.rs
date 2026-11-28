//! Integration tests for `#![no_std]` zero-alloc [`McuOtaUpdateMonitor`]:
//! - Full OTA staging, verification, reboot-pending, confirmation, rollback, CRC error, and
//!   anti-downgrade rejection lifecycle (`Idle -> Receiving -> Verifying -> PendingReboot ->
//!   Confirmed / RolledBack -> Idle`),
//! - Pure-32-bit `progress_permille`, `bytes_staged_kib`, non-latching `Ready / Active / Faulted`
//!   recovery on clean window rollover, `reset()`,
//! - Zero-`core::fmt` `/v1/ota/health` JSON contract (`write_ota_update_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuOtaUpdateMonitor, OtaChunkSample, OtaHealthVerdict, OtaStage, OtaUpdateConfig,
    write_ota_update_health_json,
};

#[test]
fn ota_update_lifecycle_faults_rollback_and_non_latching_recovery() {
    let mut cfg = OtaUpdateConfig::new();
    cfg.window_samples = 4;

    let mut mon: McuOtaUpdateMonitor = McuOtaUpdateMonitor::new(cfg, 0);
    assert_eq!(mon.verdict(), OtaHealthVerdict::Ready);
    assert_eq!(mon.snapshot().stage, OtaStage::Idle);
    assert_eq!(mon.snapshot().active_slot, 0);

    // 1. Begin OTA session targeting slot 1 with 4 chunks of 4 KiB each (16 KiB total).
    assert_eq!(mon.begin_session(1, 4), OtaHealthVerdict::Active);
    for i in 0..4u32 {
        assert_eq!(
            mon.record_chunk(OtaChunkSample {
                chunk_bytes: 4_096,
                write_us: 2_500 + i * 200,
                crc_ok: true,
            }),
            OtaHealthVerdict::Active
        );
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, OtaHealthVerdict::Active);
    assert_eq!(s1.stage, OtaStage::Receiving);
    assert_eq!(s1.chunks_received, 4);
    assert_eq!(s1.chunks_total, 4);
    assert_eq!(s1.progress_permille, 1_000);
    assert_eq!(s1.bytes_staged_kib, 16);
    assert_eq!(s1.windows_completed, 1);

    // 2. Verify -> PendingReboot -> Confirm boot on slot 1 -> Ready!
    assert_eq!(mon.begin_verify(), OtaHealthVerdict::Active);
    assert_eq!(mon.snapshot().stage, OtaStage::Verifying);
    assert_eq!(mon.mark_pending_reboot(), OtaHealthVerdict::Active);
    assert_eq!(mon.snapshot().stage, OtaStage::PendingReboot);
    assert_eq!(mon.confirm_boot(1), OtaHealthVerdict::Ready);
    let s2 = mon.snapshot();
    assert_eq!(s2.stage, OtaStage::Confirmed);
    assert_eq!(s2.active_slot, 1);

    // 3. Anti-downgrade rejection faults immediately!
    assert_eq!(mon.record_downgrade_reject(), OtaHealthVerdict::Faulted);
    assert_eq!(mon.snapshot().downgrade_reject_count, 1);
    assert_eq!(mon.snapshot().lifetime_downgrade_rejects, 1);

    // 4. New session with a CRC error + rollback -> Faulted!
    let _ = mon.begin_session(0, 4);
    let _ = mon.record_chunk(OtaChunkSample {
        chunk_bytes: 4_096,
        write_us: 3_000,
        crc_ok: false,
    });
    for _ in 0..3 {
        let _ = mon.record_chunk(OtaChunkSample {
            chunk_bytes: 4_096,
            write_us: 3_000,
            crc_ok: true,
        });
    }
    assert_eq!(mon.record_rollback(1), OtaHealthVerdict::Faulted);
    let s3 = mon.snapshot();
    assert_eq!(s3.stage, OtaStage::RolledBack);
    assert_eq!(s3.active_slot, 1);
    assert_eq!(s3.rollback_count, 1);
    assert_eq!(s3.crc_err_count, 1);
    assert_eq!(s3.lifetime_crc_errors, 1);

    // 5. Start a fresh clean session + clean window rolls over -> recovers non-latchingly!
    let _ = mon.begin_session(0, 4);
    for _ in 0..4 {
        let _ = mon.record_chunk(OtaChunkSample {
            chunk_bytes: 4_096,
            write_us: 2_800,
            crc_ok: true,
        });
    }
    assert_eq!(mon.verdict(), OtaHealthVerdict::Active);
    assert_eq!(mon.confirm_boot(0), OtaHealthVerdict::Ready);
    assert_eq!(mon.finish_idle(), OtaHealthVerdict::Ready);
    let s4 = mon.snapshot();
    assert_eq!(s4.stage, OtaStage::Idle);
    assert_eq!(s4.active_slot, 0);
    assert_eq!(s4.crc_err_count, 0);
    assert_eq!(s4.downgrade_reject_count, 0);
    assert_eq!(s4.rollback_count, 1);
}

#[test]
fn ota_update_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = OtaUpdateConfig::new();
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuOtaUpdateMonitor = McuOtaUpdateMonitor::new(cfg, 0);
        let _ = mon.begin_session(1, 8);
        for i in 0..4u32 {
            let _ = mon.record_chunk(OtaChunkSample {
                chunk_bytes: 4_096,
                write_us: 2_000 + i * 300,
                crc_ok: true,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, OtaHealthVerdict::Active);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_ota_update_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().stage, OtaStage::Idle);
        assert_eq!(mon.snapshot().chunks_received, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"active\""));
    assert!(json.contains("\"stage\":\"receiving\""));
    assert!(json.contains("\"active_slot\":0"));
    assert!(json.contains("\"target_slot\":1"));
    assert!(json.contains("\"chunks_received\":4"));
    assert!(json.contains("\"chunks_total\":8"));
    assert!(json.contains("\"progress_permille\":500"));
    assert!(json.contains("\"bytes_staged_kib\":16"));
    assert!(json.contains("\"crc_err_count\":0"));
    assert!(json.contains("\"downgrade_reject_count\":0"));
    assert!(json.contains("\"rollback_count\":0"));
    assert!(json.contains("\"chunk_write_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":2900"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
