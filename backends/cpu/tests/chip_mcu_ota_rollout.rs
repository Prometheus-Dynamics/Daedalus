//! Integration tests for `#![no_std]` zero-alloc [`McuOtaRolloutGuard`]: trial-boot confirmation
//! requiring both `required_healthy_ticks` AND `required_uptime_ms`, all 5 rollback triggers
//! (`BootLoopExhausted`, `CameraLatchedFault`, `SustainedLinkLoss`, `SustainedUnhealthy`,
//! `TrialDeadlineExpired`), `mark_rolled_back`, and zero-`core::fmt` JSON export (omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ConfigSlot, McuOtaRolloutGuard, OtaAction, OtaRolloutConfig, OtaRolloutState, RollbackReason,
    write_ota_rollout_json,
};

#[test]
fn ota_rollout_trial_healthy_gate_confirm_and_is_zero_alloc() {
    let cfg = OtaRolloutConfig {
        max_trial_boots: 3,
        required_uptime_ms: 30_000,
        trial_deadline_ms: 120_000,
        required_healthy_ticks: 5,
        max_unhealthy_ticks: 4,
        fail_on_thermal_throttle: false,
    };
    let mut guard = McuOtaRolloutGuard::new(cfg, ConfigSlot::A);
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        assert_eq!(guard.state(), OtaRolloutState::Confirmed);
        assert_eq!(
            guard.begin_trial(ConfigSlot::B, 1, 0xDEAD_BEEF),
            OtaAction::None
        );
        assert_eq!(guard.state(), OtaRolloutState::TrialPending);

        // 4 healthy ticks before required_healthy_ticks -> stays TrialPending.
        for i in 1..=4u32 {
            assert_eq!(
                guard.record_health_tick(true, true, true, false, i * 5_000),
                OtaAction::None
            );
            assert_eq!(guard.state(), OtaRolloutState::TrialPending);
        }

        // 5th healthy tick at 25s (< required_uptime_ms 30s) -> TrialHealthy, NOT confirmed yet.
        assert_eq!(
            guard.record_health_tick(true, true, true, true, 25_000),
            OtaAction::None
        );
        assert_eq!(guard.state(), OtaRolloutState::TrialHealthy);

        // 1 brief vision fault resets streak back to TrialPending.
        assert_eq!(
            guard.record_health_tick(true, true, false, false, 26_000),
            OtaAction::None
        );
        assert_eq!(guard.state(), OtaRolloutState::TrialPending);

        // 4 more healthy ticks (uptime >= 30s, streak 4 < 5) -> still TrialPending.
        for i in 1..=4u32 {
            assert_eq!(
                guard.record_health_tick(true, true, true, false, 30_000 + i * 1_000),
                OtaAction::None
            );
        }

        // 5th consecutive healthy tick at 35s >= 30s -> ConfirmSlot!
        assert_eq!(
            guard.record_health_tick(true, true, true, false, 35_000),
            OtaAction::ConfirmSlot
        );
        assert_eq!(guard.state(), OtaRolloutState::Confirmed);
        assert_eq!(guard.confirmations(), 1);

        // Subsequent ticks on Confirmed slot are no-ops.
        assert_eq!(
            guard.record_health_tick(false, false, false, true, 40_000),
            OtaAction::None
        );

        write_ota_rollout_json(&guard, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state OTA rollout verification and JSON export must not allocate"
    );

    let snap = guard.snapshot();
    assert_eq!(snap.active_slot, ConfigSlot::B);
    assert_eq!(snap.staged_image_crc32c, 0xDEAD_BEEF);
    assert_eq!(snap.thermal_throttle_ticks, 2);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"state\":\"confirmed\",\"last_action\":\"none\",\"rollback_reason\":\"none\",\"active_slot\":\"B\","
    ));
    assert!(json.contains("\"required_uptime_ms\":30000"));
    assert!(json.contains("\"confirmations\":1,\"rollbacks_completed\":0"));
    assert!(
        !json.contains("min"),
        "OTA rollout JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn ota_rollout_all_rollback_triggers_boot_loop_camera_link_deadline_and_tiny_buf() {
    let cfg = OtaRolloutConfig {
        max_trial_boots: 3,
        required_uptime_ms: 30_000,
        trial_deadline_ms: 120_000,
        required_healthy_ticks: 5,
        max_unhealthy_ticks: 4,
        fail_on_thermal_throttle: false,
    };
    let mut guard = McuOtaRolloutGuard::new(cfg, ConfigSlot::A);

    // 1. BootLoopExhausted (boot_attempt 4 > max_trial_boots 3).
    assert_eq!(
        guard.begin_trial(ConfigSlot::B, 4, 0x1111),
        OtaAction::TriggerRollback(RollbackReason::BootLoopExhausted)
    );
    assert_eq!(guard.state(), OtaRolloutState::RollbackRequired);
    assert_eq!(guard.rollback_reason(), RollbackReason::BootLoopExhausted);
    guard.mark_rolled_back(ConfigSlot::A);
    assert_eq!(guard.state(), OtaRolloutState::RolledBack);
    assert_eq!(guard.active_slot(), ConfigSlot::A);
    assert_eq!(guard.rollbacks_completed(), 1);

    // 2. CameraLatchedFault triggers immediate rollback during trial.
    assert_eq!(guard.begin_trial(ConfigSlot::B, 1, 0x2222), OtaAction::None);
    assert_eq!(
        guard.on_camera_latched_fault(),
        OtaAction::TriggerRollback(RollbackReason::CameraLatchedFault)
    );
    assert_eq!(guard.state(), OtaRolloutState::RollbackRequired);

    // 3. SustainedLinkLoss (4 consecutive !link_healthy ticks).
    assert_eq!(guard.begin_trial(ConfigSlot::B, 1, 0x3333), OtaAction::None);
    for i in 1..=3u32 {
        assert_eq!(
            guard.record_health_tick(true, false, true, false, i * 1_000),
            OtaAction::None
        );
    }
    assert_eq!(
        guard.record_health_tick(true, false, true, false, 4_000),
        OtaAction::TriggerRollback(RollbackReason::SustainedLinkLoss)
    );

    // 4. SustainedUnhealthy (4 consecutive !vision_healthy ticks while link stays up).
    assert_eq!(guard.begin_trial(ConfigSlot::B, 1, 0x4444), OtaAction::None);
    for i in 1..=3u32 {
        assert_eq!(
            guard.record_health_tick(true, true, false, false, i * 1_000),
            OtaAction::None
        );
    }
    assert_eq!(
        guard.record_health_tick(true, true, false, false, 4_000),
        OtaAction::TriggerRollback(RollbackReason::SustainedUnhealthy)
    );

    // 5. TrialDeadlineExpired (reaches 120_000 ms without ever reaching required_healthy_ticks).
    assert_eq!(guard.begin_trial(ConfigSlot::B, 1, 0x5555), OtaAction::None);
    assert_eq!(
        guard.record_health_tick(true, true, true, false, 120_000),
        OtaAction::TriggerRollback(RollbackReason::TrialDeadlineExpired)
    );
    assert_eq!(
        guard.rollback_reason(),
        RollbackReason::TrialDeadlineExpired
    );

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(guard.write_ota_rollout_json(&mut tiny), Err(WebFrameError));
}
