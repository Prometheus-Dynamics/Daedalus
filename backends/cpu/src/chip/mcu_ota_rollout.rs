//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` A/B OTA trial-boot rollout
//! health verifier ([`McuOtaRolloutGuard`]).
//!
//! Pairs with [`McuBootHealthGuard`], [`McuCameraFaultDetector`], and [`McuLinkHealthTracker`] to
//! enforce zero-brick field updates: requires both `required_healthy_ticks` consecutive healthy
//! ticks AND `uptime_ms >= required_uptime_ms` before emitting [`OtaAction::ConfirmSlot`], and
//! immediately emits [`OtaAction::TriggerRollback`] on boot-loop exhaustion, latched camera
//! fault, sustained link/subsystem loss, or trial deadline expiry.

use super::mcu_config_blob::ConfigSlot;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum trial boot attempts permitted before forcing rollback (`3`).
pub const DEFAULT_MAX_TRIAL_BOOTS: u8 = 3;
/// Default required trial soak uptime before slot confirmation (`30,000 ms` = 30 s).
pub const DEFAULT_REQUIRED_UPTIME_MS: u32 = 30_000;
/// Default maximum trial window before unconfirmed slot rolls back (`120,000 ms` = 2 min).
pub const DEFAULT_TRIAL_DEADLINE_MS: u32 = 120_000;
/// Default consecutive healthy ticks required before slot confirmation (`20`).
pub const DEFAULT_REQUIRED_HEALTHY_TICKS: u16 = 20;
/// Default consecutive unhealthy ticks permitted before triggering rollback (`10`).
pub const DEFAULT_MAX_UNHEALTHY_TICKS: u16 = 10;

/// Lifecycle state of an OTA trial rollout tracked by [`McuOtaRolloutGuard`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum OtaRolloutState {
    #[default]
    Confirmed = 0,
    TrialPending = 1,
    TrialHealthy = 2,
    RollbackRequired = 3,
    RolledBack = 4,
}

impl OtaRolloutState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::TrialPending => "trial_pending",
            Self::TrialHealthy => "trial_healthy",
            Self::RollbackRequired => "rollback_required",
            Self::RolledBack => "rolled_back",
        }
    }
}

/// Specific cause recorded when [`OtaAction::TriggerRollback`] fires.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RollbackReason {
    #[default]
    None = 0,
    BootLoopExhausted = 1,
    CameraLatchedFault = 2,
    SustainedLinkLoss = 3,
    SustainedUnhealthy = 4,
    TrialDeadlineExpired = 5,
}

impl RollbackReason {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::BootLoopExhausted => "boot_loop_exhausted",
            Self::CameraLatchedFault => "camera_latched_fault",
            Self::SustainedLinkLoss => "sustained_link_loss",
            Self::SustainedUnhealthy => "sustained_unhealthy",
            Self::TrialDeadlineExpired => "trial_deadline_expired",
        }
    }
}

/// Action returned by [`McuOtaRolloutGuard`] methods.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum OtaAction {
    #[default]
    None,
    /// Trial image met all health & uptime gates; persist confirmation for the active slot.
    ConfirmSlot,
    /// Trial image failed verification; switch back to the peer slot and reboot.
    TriggerRollback(RollbackReason),
}

impl OtaAction {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ConfirmSlot => "confirm_slot",
            Self::TriggerRollback(_) => "trigger_rollback",
        }
    }
}

/// Pure-integer policy configuration for [`McuOtaRolloutGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaRolloutConfig {
    /// Maximum trial boot attempts allowed (`boot_attempt > max_trial_boots` -> rollback).
    pub max_trial_boots: u8,
    /// Minimum soak uptime in milliseconds required alongside healthy ticks to confirm.
    pub required_uptime_ms: u32,
    /// Maximum trial uptime in milliseconds before unconfirmed image triggers rollback (`0` = off).
    pub trial_deadline_ms: u32,
    /// Consecutive healthy ticks required to confirm the trial slot.
    pub required_healthy_ticks: u16,
    /// Consecutive unhealthy ticks that trigger immediate rollback.
    pub max_unhealthy_ticks: u16,
    /// If `true`, `thermal_throttled` counts as unhealthy during trial verification.
    pub fail_on_thermal_throttle: bool,
}

impl Default for OtaRolloutConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl OtaRolloutConfig {
    /// Creates a default field-safe OTA trial verification policy (`const fn`).
    pub const fn new() -> Self {
        Self {
            max_trial_boots: DEFAULT_MAX_TRIAL_BOOTS,
            required_uptime_ms: DEFAULT_REQUIRED_UPTIME_MS,
            trial_deadline_ms: DEFAULT_TRIAL_DEADLINE_MS,
            required_healthy_ticks: DEFAULT_REQUIRED_HEALTHY_TICKS,
            max_unhealthy_ticks: DEFAULT_MAX_UNHEALTHY_TICKS,
            fail_on_thermal_throttle: false,
        }
    }
}

/// Complete telemetry snapshot of [`McuOtaRolloutGuard`] (strictly omitting any `min` keys).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaRolloutSnapshot {
    pub state: OtaRolloutState,
    pub last_action: OtaAction,
    pub rollback_reason: RollbackReason,
    pub active_slot: ConfigSlot,
    pub staged_image_crc32c: u32,
    pub boot_attempt: u8,
    pub uptime_ms: u32,
    pub total_ticks: u32,
    pub consecutive_healthy_ticks: u16,
    pub consecutive_unhealthy_ticks: u16,
    pub consecutive_link_loss_ticks: u16,
    pub thermal_throttle_ticks: u32,
    pub confirmations: u32,
    pub rollbacks_completed: u32,
}

/// Zero-alloc `#![no_std]` A/B OTA trial-boot rollout health guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuOtaRolloutGuard {
    cfg: OtaRolloutConfig,
    state: OtaRolloutState,
    last_action: OtaAction,
    rollback_reason: RollbackReason,
    active_slot: ConfigSlot,
    staged_image_crc32c: u32,
    boot_attempt: u8,
    uptime_ms: u32,
    total_ticks: u32,
    consecutive_healthy_ticks: u16,
    consecutive_unhealthy_ticks: u16,
    consecutive_link_loss_ticks: u16,
    thermal_throttle_ticks: u32,
    confirmations: u32,
    rollbacks_completed: u32,
}

impl Default for McuOtaRolloutGuard {
    fn default() -> Self {
        Self::new(OtaRolloutConfig::new(), ConfigSlot::A)
    }
}

impl McuOtaRolloutGuard {
    /// Creates a rollout guard starting in [`OtaRolloutState::Confirmed`] on `active_slot`
    /// (`const fn` for `static` or stack placement).
    pub const fn new(cfg: OtaRolloutConfig, active_slot: ConfigSlot) -> Self {
        Self {
            cfg,
            state: OtaRolloutState::Confirmed,
            last_action: OtaAction::None,
            rollback_reason: RollbackReason::None,
            active_slot,
            staged_image_crc32c: 0,
            boot_attempt: 0,
            uptime_ms: 0,
            total_ticks: 0,
            consecutive_healthy_ticks: 0,
            consecutive_unhealthy_ticks: 0,
            consecutive_link_loss_ticks: 0,
            thermal_throttle_ticks: 0,
            confirmations: 0,
            rollbacks_completed: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> OtaRolloutConfig {
        self.cfg
    }

    /// Starts trial verification for a freshly flashed OTA slot at `boot_attempt`.
    ///
    /// Immediately returns `OtaAction::TriggerRollback(RollbackReason::BootLoopExhausted)` if
    /// `boot_attempt > max_trial_boots`.
    pub fn begin_trial(
        &mut self,
        slot: ConfigSlot,
        boot_attempt: u8,
        staged_image_crc32c: u32,
    ) -> OtaAction {
        self.active_slot = slot;
        self.boot_attempt = boot_attempt;
        self.staged_image_crc32c = staged_image_crc32c;
        self.uptime_ms = 0;
        self.consecutive_healthy_ticks = 0;
        self.consecutive_unhealthy_ticks = 0;
        self.consecutive_link_loss_ticks = 0;
        self.rollback_reason = RollbackReason::None;

        let max_boots = if self.cfg.max_trial_boots == 0 {
            1
        } else {
            self.cfg.max_trial_boots
        };
        if boot_attempt > max_boots {
            self.state = OtaRolloutState::RollbackRequired;
            self.rollback_reason = RollbackReason::BootLoopExhausted;
            self.last_action = OtaAction::TriggerRollback(RollbackReason::BootLoopExhausted);
            return self.last_action;
        }
        self.state = OtaRolloutState::TrialPending;
        self.last_action = OtaAction::None;
        OtaAction::None
    }

    /// Signals that the camera subsystem entered a latched fault during trial verification,
    /// immediately requesting rollback.
    pub fn on_camera_latched_fault(&mut self) -> OtaAction {
        if matches!(
            self.state,
            OtaRolloutState::TrialPending | OtaRolloutState::TrialHealthy
        ) {
            self.state = OtaRolloutState::RollbackRequired;
            self.rollback_reason = RollbackReason::CameraLatchedFault;
            self.last_action = OtaAction::TriggerRollback(RollbackReason::CameraLatchedFault);
            return self.last_action;
        }
        if self.state == OtaRolloutState::RollbackRequired {
            return OtaAction::TriggerRollback(self.rollback_reason);
        }
        OtaAction::None
    }

    /// Marks that rollback to `fallback_slot` has completed.
    pub fn mark_rolled_back(&mut self, fallback_slot: ConfigSlot) {
        self.active_slot = fallback_slot;
        self.state = OtaRolloutState::RolledBack;
        self.last_action = OtaAction::None;
        self.consecutive_healthy_ticks = 0;
        self.consecutive_unhealthy_ticks = 0;
        self.consecutive_link_loss_ticks = 0;
        self.rollbacks_completed = self.rollbacks_completed.saturating_add(1);
    }

    /// Ingests one periodic subsystem health tick and advances the OTA rollout verification FSM.
    /// Zero allocation, zero float, zero `div64`.
    pub fn record_health_tick(
        &mut self,
        camera_healthy: bool,
        link_healthy: bool,
        vision_healthy: bool,
        thermal_throttled: bool,
        uptime_ms: u32,
    ) -> OtaAction {
        self.total_ticks = self.total_ticks.saturating_add(1);
        self.uptime_ms = uptime_ms;
        if thermal_throttled {
            self.thermal_throttle_ticks = self.thermal_throttle_ticks.saturating_add(1);
        }

        match self.state {
            OtaRolloutState::Confirmed | OtaRolloutState::RolledBack => {
                self.last_action = OtaAction::None;
                return OtaAction::None;
            }
            OtaRolloutState::RollbackRequired => {
                let act = OtaAction::TriggerRollback(self.rollback_reason);
                self.last_action = act;
                return act;
            }
            OtaRolloutState::TrialPending | OtaRolloutState::TrialHealthy => {}
        }

        let max_boots = if self.cfg.max_trial_boots == 0 {
            1
        } else {
            self.cfg.max_trial_boots
        };
        if self.boot_attempt > max_boots {
            return self.trigger_rollback(RollbackReason::BootLoopExhausted);
        }

        let thermal_ok = !thermal_throttled || !self.cfg.fail_on_thermal_throttle;
        let tick_ok = camera_healthy && link_healthy && vision_healthy && thermal_ok;

        if tick_ok {
            self.consecutive_healthy_ticks = self.consecutive_healthy_ticks.saturating_add(1);
            self.consecutive_unhealthy_ticks = 0;
            self.consecutive_link_loss_ticks = 0;

            let req_ticks = self.cfg.required_healthy_ticks.max(1);
            if self.consecutive_healthy_ticks >= req_ticks
                && uptime_ms >= self.cfg.required_uptime_ms
            {
                self.state = OtaRolloutState::Confirmed;
                self.confirmations = self.confirmations.saturating_add(1);
                self.last_action = OtaAction::ConfirmSlot;
                return OtaAction::ConfirmSlot;
            } else if self.consecutive_healthy_ticks >= req_ticks {
                self.state = OtaRolloutState::TrialHealthy;
            } else {
                self.state = OtaRolloutState::TrialPending;
            }
        } else {
            self.consecutive_healthy_ticks = 0;
            self.consecutive_unhealthy_ticks = self.consecutive_unhealthy_ticks.saturating_add(1);
            if !link_healthy {
                self.consecutive_link_loss_ticks =
                    self.consecutive_link_loss_ticks.saturating_add(1);
            } else {
                self.consecutive_link_loss_ticks = 0;
            }
            self.state = OtaRolloutState::TrialPending;

            let max_bad = self.cfg.max_unhealthy_ticks.max(1);
            if self.consecutive_unhealthy_ticks >= max_bad {
                let reason = if self.consecutive_link_loss_ticks >= max_bad {
                    RollbackReason::SustainedLinkLoss
                } else {
                    RollbackReason::SustainedUnhealthy
                };
                return self.trigger_rollback(reason);
            }
        }

        if self.cfg.trial_deadline_ms > 0 && uptime_ms >= self.cfg.trial_deadline_ms {
            return self.trigger_rollback(RollbackReason::TrialDeadlineExpired);
        }

        self.last_action = OtaAction::None;
        OtaAction::None
    }

    #[inline]
    pub const fn state(&self) -> OtaRolloutState {
        self.state
    }

    #[inline]
    pub const fn last_action(&self) -> OtaAction {
        self.last_action
    }

    #[inline]
    pub const fn rollback_reason(&self) -> RollbackReason {
        self.rollback_reason
    }

    #[inline]
    pub const fn active_slot(&self) -> ConfigSlot {
        self.active_slot
    }

    #[inline]
    pub const fn boot_attempt(&self) -> u8 {
        self.boot_attempt
    }

    #[inline]
    pub const fn confirmations(&self) -> u32 {
        self.confirmations
    }

    #[inline]
    pub const fn rollbacks_completed(&self) -> u32 {
        self.rollbacks_completed
    }

    /// Returns a complete rollout snapshot.
    #[inline]
    pub const fn snapshot(&self) -> OtaRolloutSnapshot {
        OtaRolloutSnapshot {
            state: self.state,
            last_action: self.last_action,
            rollback_reason: self.rollback_reason,
            active_slot: self.active_slot,
            staged_image_crc32c: self.staged_image_crc32c,
            boot_attempt: self.boot_attempt,
            uptime_ms: self.uptime_ms,
            total_ticks: self.total_ticks,
            consecutive_healthy_ticks: self.consecutive_healthy_ticks,
            consecutive_unhealthy_ticks: self.consecutive_unhealthy_ticks,
            consecutive_link_loss_ticks: self.consecutive_link_loss_ticks,
            thermal_throttle_ticks: self.thermal_throttle_ticks,
            confirmations: self.confirmations,
            rollbacks_completed: self.rollbacks_completed,
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_ota_rollout_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_ota_rollout_json(self, out)
    }

    #[inline]
    fn trigger_rollback(&mut self, reason: RollbackReason) -> OtaAction {
        self.state = OtaRolloutState::RollbackRequired;
        self.rollback_reason = reason;
        let act = OtaAction::TriggerRollback(reason);
        self.last_action = act;
        act
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuOtaRolloutGuard`]
/// (strictly omitting any `min` keys).
pub fn write_ota_rollout_json(
    guard: &McuOtaRolloutGuard,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = guard.snapshot();
    let cfg = guard.config();

    w.bytes(b"{\"state\":\"")?;
    w.bytes(s.state.as_str().as_bytes())?;
    w.bytes(b"\",\"last_action\":\"")?;
    w.bytes(s.last_action.as_str().as_bytes())?;
    w.bytes(b"\",\"rollback_reason\":\"")?;
    w.bytes(s.rollback_reason.as_str().as_bytes())?;
    w.bytes(b"\",\"active_slot\":\"")?;
    w.bytes(s.active_slot.as_str().as_bytes())?;
    w.bytes(b"\",\"staged_image_crc32c\":")?;
    w.u32(s.staged_image_crc32c)?;
    w.bytes(b",\"boot_attempt\":")?;
    w.u32(u32::from(s.boot_attempt))?;
    w.bytes(b",\"max_trial_boots\":")?;
    w.u32(u32::from(cfg.max_trial_boots))?;
    w.bytes(b",\"uptime_ms\":")?;
    w.u32(s.uptime_ms)?;
    w.bytes(b",\"required_uptime_ms\":")?;
    w.u32(cfg.required_uptime_ms)?;
    w.bytes(b",\"trial_deadline_ms\":")?;
    w.u32(cfg.trial_deadline_ms)?;
    w.bytes(b",\"total_ticks\":")?;
    w.u32(s.total_ticks)?;
    w.bytes(b",\"consecutive_healthy_ticks\":")?;
    w.u32(u32::from(s.consecutive_healthy_ticks))?;
    w.bytes(b",\"required_healthy_ticks\":")?;
    w.u32(u32::from(cfg.required_healthy_ticks))?;
    w.bytes(b",\"consecutive_unhealthy_ticks\":")?;
    w.u32(u32::from(s.consecutive_unhealthy_ticks))?;
    w.bytes(b",\"max_unhealthy_ticks\":")?;
    w.u32(u32::from(cfg.max_unhealthy_ticks))?;
    w.bytes(b",\"consecutive_link_loss_ticks\":")?;
    w.u32(u32::from(s.consecutive_link_loss_ticks))?;
    w.bytes(b",\"thermal_throttle_ticks\":")?;
    w.u32(s.thermal_throttle_ticks)?;
    w.bytes(b",\"confirmations\":")?;
    w.u32(s.confirmations)?;
    w.bytes(b",\"rollbacks_completed\":")?;
    w.u32(s.rollbacks_completed)?;
    w.byte(b'}')?;
    Ok(w.len())
}
