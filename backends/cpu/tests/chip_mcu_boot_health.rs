//! Integration tests for `#![no_std]` zero-alloc [`McuBootHealthBlob`] (`64 B` LE `DMBH` v1
//! CRC-32C), [`McuBootHealthAbStore`], and [`McuBootHealthGuard`]: OTA boot-loop automatic
//! rollback, critical-fault streak reset, slot confirmation, power-fail-safe A/B recovery, and
//! zero-`core::fmt` JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BootDecision, BootHealthBlobError, BootResetReason, BootSlotState, ConfigSlot,
    MCU_BOOT_HEALTH_LEN, MCU_BOOT_HEALTH_PAYLOAD_LEN, McuBootHealthAbStore, McuBootHealthBlob,
    McuBootHealthGuard, ResetReason, crc32c, write_boot_health_json,
};

fn write_slot(
    guard: &mut McuBootHealthGuard,
    slot_a: &mut [u8; MCU_BOOT_HEALTH_LEN],
    slot_b: &mut [u8; MCU_BOOT_HEALTH_LEN],
) -> (ConfigSlot, u32) {
    let mut tmp = [0u8; MCU_BOOT_HEALTH_LEN];
    let (target, seq, len) = guard
        .prepare_persist(slot_a, slot_b, &mut tmp)
        .expect("persist valid blob");
    assert_eq!(len, MCU_BOOT_HEALTH_LEN);
    match target {
        ConfigSlot::A => *slot_a = tmp,
        ConfigSlot::B => *slot_b = tmp,
    }
    (target, seq)
}

#[test]
fn boot_health_ota_crash_loop_auto_rollback_ab_recovery_and_zero_alloc() {
    let mut slot_a = [0xFFu8; MCU_BOOT_HEALTH_LEN];
    let mut slot_b = [0xFFu8; MCU_BOOT_HEALTH_LEN];
    let mut json_buf = [0u8; 512];

    let initial = McuBootHealthBlob {
        confirmed_image_crc32c: 0x1122_3344,
        max_boot_attempts: 3,
        stable_frames_required: 5,
        ..McuBootHealthBlob::DEFAULT
    };

    let (json_len, allocs) = counted(|| {
        // Persist initial confirmed Slot A into metadata slot A (seq = 1).
        let mut guard = McuBootHealthGuard::new(initial);
        assert_eq!(
            write_slot(&mut guard, &mut slot_a, &mut slot_b),
            (ConfigSlot::A, 1)
        );

        // Stage broken OTA onto Slot B -> PendingVerify persisted into metadata slot B (seq = 2).
        guard.on_ota_staged(ConfigSlot::B, 0xBAD0_CAFE);
        assert_eq!(guard.state(), BootSlotState::PendingVerify);
        assert_eq!(guard.boot_attempts(), 0);
        assert!(guard.is_dirty());
        assert_eq!(
            write_slot(&mut guard, &mut slot_a, &mut slot_b),
            (ConfigSlot::B, 2)
        );
        assert!(!guard.is_dirty());

        // 3 consecutive boots crash during CSI/ISP init before confirming.
        let reasons = [
            BootResetReason::OtaSwitch,
            BootResetReason::Watchdog,
            BootResetReason::Panic,
        ];
        for (idx, reason) in reasons.iter().enumerate() {
            let (mut boot_guard, sel) =
                McuBootHealthGuard::from_ab_slots(&slot_a, &slot_b, McuBootHealthBlob::DEFAULT);
            assert!(sel.is_some());
            assert_eq!(boot_guard.on_boot(*reason), BootDecision::BootAndVerify);
            assert_eq!(boot_guard.boot_attempts(), (idx + 1) as u8);
            let (_, seq) = write_slot(&mut boot_guard, &mut slot_a, &mut slot_b);
            assert_eq!(seq, (idx + 3) as u32);
        }

        // 4th boot exhausts max_boot_attempts (3) -> automatic rollback to Slot A!
        let (mut rb_guard, _) =
            McuBootHealthGuard::from_ab_slots(&slot_a, &slot_b, McuBootHealthBlob::DEFAULT);
        assert_eq!(
            rb_guard.on_boot(BootResetReason::Watchdog),
            BootDecision::RollbackToSlot(ConfigSlot::A)
        );
        assert_eq!(rb_guard.active_slot(), ConfigSlot::A);
        assert_eq!(rb_guard.state(), BootSlotState::RolledBack);
        assert_eq!(rb_guard.rollback_count(), 1);
        assert_eq!(rb_guard.boot_attempts(), 0);
        let (rb_store_slot, rb_seq) = write_slot(&mut rb_guard, &mut slot_a, &mut slot_b);
        assert_eq!(rb_seq, 6);

        // Simulate power-loss torn write corrupting the opposite metadata slot.
        match rb_store_slot.other() {
            ConfigSlot::A => slot_a[12] ^= 0x55,
            ConfigSlot::B => slot_b[12] ^= 0x55,
        }

        let (mut recovered, sel) =
            McuBootHealthGuard::from_ab_slots(&slot_a, &slot_b, McuBootHealthBlob::DEFAULT);
        let sel = sel.expect("surviving A/B slot recovers");
        assert!(sel.fallback_used);
        assert_eq!(sel.other_slot_error, Some(BootHealthBlobError::BadCrc));
        assert_eq!(sel.store_slot, rb_store_slot);
        assert_eq!(recovered.active_slot(), ConfigSlot::A);
        assert_eq!(recovered.state(), BootSlotState::RolledBack);
        assert_eq!(recovered.rollback_count(), 1);

        // Normal boot on recovered Slot A proceeds directly without re-verifying.
        assert_eq!(
            recovered.on_boot(BootResetReason::PowerOn),
            BootDecision::BootConfirmed
        );

        write_boot_health_json(&recovered, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "boot health A/B persistence, rollback, recovery, and JSON export must not allocate"
    );

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"seq\":6,\"active_slot\":\"A\",\"state\":\"rolled_back\","));
    assert!(json.contains("\"rollback_count\":1"));
    assert!(json.contains("\"confirmed_image_crc32c\":287454020"));
    assert!(json.contains("\"last_reset_reason\":\"power_on\""));
    assert!(
        !json.contains("min"),
        "boot health JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn boot_health_fault_resets_streak_confirms_good_and_validates_blob_errors() {
    let mut guard = McuBootHealthGuard::new(McuBootHealthBlob {
        confirmed_image_crc32c: 0x1000_0001,
        max_boot_attempts: 2,
        stable_frames_required: 4,
        ..McuBootHealthBlob::DEFAULT
    });

    guard.on_ota_staged(ConfigSlot::B, 0xCAFE_BABE);
    assert_eq!(
        guard.on_boot(BootResetReason::OtaSwitch),
        BootDecision::BootAndVerify
    );
    assert_eq!(guard.boot_attempts(), 1);

    // 3 healthy frames, then 1 critical CSI/ISP fault resets the confirmation streak.
    for _ in 0..3 {
        assert_eq!(guard.record_healthy_frame(false), None);
    }
    assert_eq!(guard.healthy_streak(), 3);
    assert_eq!(guard.record_healthy_frame(true), None);
    assert_eq!(guard.healthy_streak(), 0);
    assert_eq!(guard.fault_resets(), 1);
    assert_eq!(guard.state(), BootSlotState::PendingVerify);

    // 4 consecutive healthy frames promote PendingVerify -> Confirmed.
    for _ in 0..3 {
        assert_eq!(guard.record_healthy_frame(false), None);
    }
    assert_eq!(
        guard.record_healthy_frame(false),
        Some(BootDecision::ConfirmSlotGood)
    );
    assert_eq!(guard.state(), BootSlotState::Confirmed);
    assert_eq!(guard.blob().confirmed_image_crc32c, 0xCAFE_BABE);
    assert_eq!(guard.boot_attempts(), 0);
    assert!(guard.is_dirty());

    // Subsequent frames on Confirmed slot do not re-emit ConfirmSlotGood.
    assert_eq!(guard.record_healthy_frame(false), None);

    // Bridge from telemetry ResetReason.
    assert_eq!(
        BootResetReason::from_reset_reason(ResetReason::OtaUpdate),
        BootResetReason::OtaSwitch
    );
    assert!(BootResetReason::Watchdog.is_abnormal());
    assert!(!BootResetReason::PowerOn.is_abnormal());

    // Blob error & validation checks.
    let mut small = [0u8; 32];
    assert_eq!(
        guard.blob().encode(&mut small),
        Err(BootHealthBlobError::BufferTooSmall)
    );
    assert_eq!(
        McuBootHealthBlob::decode(&small),
        Err(BootHealthBlobError::InvalidLength)
    );
    let erased = [0xFFu8; MCU_BOOT_HEALTH_LEN];
    assert_eq!(
        McuBootHealthBlob::decode(&erased),
        Err(BootHealthBlobError::ErasedSlot)
    );
    assert!(McuBootHealthAbStore::select_newest_valid(&erased, &erased).is_none());

    let mut raw = [0u8; MCU_BOOT_HEALTH_LEN];
    guard.blob().encode(&mut raw).expect("encode ok");

    // Flip payload byte -> BadCrc.
    let mut bad_crc = raw;
    bad_crc[10] ^= 1;
    assert_eq!(
        McuBootHealthBlob::decode(&bad_crc),
        Err(BootHealthBlobError::BadCrc)
    );

    // Bad magic with valid CRC -> BadMagic.
    let mut bad_magic = raw;
    bad_magic[0] = b'X';
    let crc = crc32c(&bad_magic[..MCU_BOOT_HEALTH_PAYLOAD_LEN]).to_le_bytes();
    bad_magic[MCU_BOOT_HEALTH_PAYLOAD_LEN..].copy_from_slice(&crc);
    assert_eq!(
        McuBootHealthBlob::decode(&bad_magic),
        Err(BootHealthBlobError::BadMagic)
    );

    // Unsupported version with valid CRC -> UnsupportedVersion.
    let mut bad_ver = raw;
    bad_ver[4] = 2;
    let crc = crc32c(&bad_ver[..MCU_BOOT_HEALTH_PAYLOAD_LEN]).to_le_bytes();
    bad_ver[MCU_BOOT_HEALTH_PAYLOAD_LEN..].copy_from_slice(&crc);
    assert_eq!(
        McuBootHealthBlob::decode(&bad_ver),
        Err(BootHealthBlobError::UnsupportedVersion)
    );

    // InvalidField checks on encode.
    let zero_attempts = McuBootHealthBlob {
        max_boot_attempts: 0,
        ..McuBootHealthBlob::DEFAULT
    };
    assert_eq!(
        zero_attempts.encode(&mut raw),
        Err(BootHealthBlobError::InvalidField)
    );
    let zero_frames = McuBootHealthBlob {
        stable_frames_required: 0,
        ..McuBootHealthBlob::DEFAULT
    };
    assert_eq!(
        zero_frames.encode(&mut raw),
        Err(BootHealthBlobError::InvalidField)
    );

    // Tiny JSON buffer returns Err(WebFrameError).
    let mut tiny_json = [0u8; 24];
    assert_eq!(
        guard.write_boot_health_json(&mut tiny_json),
        Err(WebFrameError)
    );
}
