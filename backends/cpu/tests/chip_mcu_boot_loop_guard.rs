//! Integration tests for `#![no_std]` zero-alloc [`McuBootLoopGuard`]: 48-byte CRC-32C RTC
//! RAM persistence across simulated resets, corrupted-RAM fallback, all [`ResetCause`] variants,
//! [`BootLoopAction`] escalation (`Normal | SafeMode | RollbackOta | HaltDiagnostic` opt-in),
//! `healthy_uptime_s` streak clearing, `write_boot_loop_json`, and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BOOT_LOOP_RECORD_LEN, BootLoopAction, BootLoopConfig, BootLoopError, BootLoopState,
    McuBootLoopGuard, ResetCause, write_boot_loop_json,
};

#[test]
fn rtc_crc_persistence_reset_escalation_and_healthy_recovery() {
    // 1. Uninitialized RTC RAM garbage safely falls back to fresh state.
    let garbage = [0xA5u8; BOOT_LOOP_RECORD_LEN];
    assert_eq!(
        BootLoopState::decode_rtc(&garbage[..16]),
        Err(BootLoopError::BufferTooSmall)
    );
    assert_eq!(
        BootLoopState::decode_rtc(&garbage),
        Err(BootLoopError::BadMagic)
    );

    let mut cfg = BootLoopConfig::new();
    cfg.healthy_uptime_s = 30;
    cfg.safe_mode_streak = 2;
    cfg.rollback_ota_streak = 4;
    // Default halt_diagnostic_streak == 0 (never auto-halts by default).
    assert_eq!(cfg.halt_diagnostic_streak, 0);

    let (mut guard, restored) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&garbage, cfg);
    assert!(!restored);
    assert_eq!(
        guard.record_boot(ResetCause::PowerOn),
        BootLoopAction::Normal
    );
    assert!(!guard.update_uptime_s(6));

    // Persist to RTC buffer, verify 1-bit corruption is caught by CRC-32C.
    let mut rtc = [0u8; BOOT_LOOP_RECORD_LEN];
    assert_eq!(guard.encode_rtc(&mut rtc), Ok(BOOT_LOOP_RECORD_LEN));
    let mut bad_crc = rtc;
    bad_crc[10] ^= 0x01;
    assert_eq!(
        BootLoopState::decode_rtc(&bad_crc),
        Err(BootLoopError::BadCrc)
    );
    let mut bad_ver = rtc;
    bad_ver[4] = 99;
    assert_eq!(
        BootLoopState::decode_rtc(&bad_ver),
        Err(BootLoopError::UnsupportedVersion)
    );

    // 2. Simulate TaskWdt reset after 6 s uptime -> restored from RTC, streak = 1 -> Normal.
    let (mut guard, restored) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&rtc, cfg);
    assert!(restored);
    assert_eq!(
        guard.record_boot(ResetCause::TaskWdt),
        BootLoopAction::Normal
    );
    assert_eq!(guard.state().last_uptime_s, 6);
    assert_eq!(guard.state().wdt_count, 1);
    assert_eq!(guard.state().unclean_reset_streak, 1);
    assert!(!guard.update_uptime_s(3));
    guard.encode_rtc(&mut rtc).unwrap();

    // 3. Simulate Panic reset after 3 s -> streak = 2 -> SafeMode.
    let (mut guard, _) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&rtc, cfg);
    assert_eq!(
        guard.record_boot(ResetCause::Panic),
        BootLoopAction::SafeMode
    );
    assert_eq!(guard.state().last_uptime_s, 3);
    assert_eq!(guard.state().panic_count, 1);
    assert_eq!(guard.state().safe_mode_entries, 1);
    assert!(!guard.update_uptime_s(4));
    guard.encode_rtc(&mut rtc).unwrap();

    // 4. Simulate IntWdt (streak 3) then Brownout (streak 4) -> RollbackOta.
    let (mut guard, _) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&rtc, cfg);
    assert_eq!(
        guard.record_boot(ResetCause::IntWdt),
        BootLoopAction::SafeMode
    );
    assert_eq!(
        guard.record_boot(ResetCause::Brownout),
        BootLoopAction::RollbackOta
    );
    assert_eq!(guard.state().wdt_count, 2);
    assert_eq!(guard.state().brownout_count, 1);
    assert_eq!(guard.state().rollback_requests, 1);
    assert_eq!(guard.state().unclean_reset_streak, 4);

    // Default config never auto-halts even on 5th unclean reset.
    assert_eq!(
        guard.record_boot(ResetCause::Unknown),
        BootLoopAction::RollbackOta
    );

    // Opt-in halt_diagnostic_streak = 5 triggers HaltDiagnostic cleanly.
    let mut halt_cfg = cfg;
    halt_cfg.halt_diagnostic_streak = 5;
    guard.encode_rtc(&mut rtc).unwrap();
    let (mut halt_guard, restored) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&rtc, halt_cfg);
    assert!(restored);
    assert_eq!(halt_guard.action(), BootLoopAction::HaltDiagnostic);

    // Reaching healthy_uptime_s (30 s) clears unclean_reset_streak -> Normal!
    assert!(!halt_guard.update_uptime_s(29));
    assert_eq!(halt_guard.action(), BootLoopAction::HaltDiagnostic);
    assert!(halt_guard.update_uptime_s(30));
    assert!(!halt_guard.update_uptime_s(45)); // transition fires once
    assert!(halt_guard.state().current_boot_healthy);
    assert_eq!(halt_guard.state().unclean_reset_streak, 0);
    assert_eq!(halt_guard.action(), BootLoopAction::Normal);

    // Clean SoftReset preserves 0 streak; OtaUpdate resets streak cleanly.
    assert_eq!(
        halt_guard.record_boot(ResetCause::SoftReset),
        BootLoopAction::Normal
    );
    assert_eq!(halt_guard.state().last_uptime_s, 45);
    assert_eq!(
        halt_guard.record_boot(ResetCause::OtaUpdate),
        BootLoopAction::Normal
    );
}

#[test]
fn zero_heap_and_json_contract() {
    let mut rtc = [0u8; BOOT_LOOP_RECORD_LEN];
    let mut empty_buf = [0u8; 1024];
    let mut full_buf = [0u8; 1024];

    let ((empty_len, full_len), allocs) = counted(|| {
        let cfg = BootLoopConfig::new();
        let mut guard = McuBootLoopGuard::new(cfg);
        let e_n = guard.write_json(&mut empty_buf).unwrap();

        let _ = guard.record_boot(ResetCause::PowerOn);
        let _ = guard.update_uptime_s(12);
        guard.encode_rtc(&mut rtc).unwrap();

        let (mut guard2, ok) = McuBootLoopGuard::from_rtc_bytes_or_fresh(&rtc, cfg);
        assert!(ok);
        let _ = guard2.record_boot(ResetCause::TaskWdt);
        let _ = guard2.record_boot(ResetCause::Brownout);
        assert_eq!(guard2.action(), BootLoopAction::SafeMode);

        let mut tiny = [0u8; 32];
        assert_eq!(write_boot_loop_json(&guard2, &mut tiny), Err(WebFrameError));
        let f_n = write_boot_loop_json(&guard2, &mut full_buf).unwrap();

        guard2.clear_streak();
        assert_eq!(guard2.action(), BootLoopAction::Normal);
        guard2.reset();
        assert_eq!(guard2.state().total_boots, 0);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuBootLoopGuard must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"action\":\"normal\",\"last_reset_cause\":\"power_on\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"action\":\"safe_mode\",\"last_reset_cause\":\"brownout\""));
    assert!(full_json.contains("\"rtc_restored\":true,\"current_boot_healthy\":false"));
    assert!(full_json.contains("\"total_boots\":3,\"unclean_reset_streak\":2,\"brownout_count\":1,\"wdt_count\":1,\"panic_count\":0"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
