//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` camera/CSI/ISP frame-health
//! fault detector & bounded auto-recovery FSM ([`McuCameraFaultDetector`]).
//!
//! Tracks per-frame capture success, capture duration (`AVG / P50 / P90 / P99 / MAX`, strictly
//! omitting `min`), and a 7-bit hardware/frame fault bitmask (`CsiTimeout`, `BlankZero`,
//! `GreenStall`, `FlatConstant`, `StaticBars`, `BusUnderrun`, `FifoOverflow`). Drives a
//! deterministic hysteresis FSM (`Healthy | Degraded | Faulted | Recovering | LatchedFault`)
//! emitting escalated [`CameraRecoveryAction`] commands (`None | ClearFifo | RestartStream |
//! HardResetSensor | LatchFault`) with exponential backoff capped at `8 s` (and opt-in
//! `LatchedFault` after `max_recovery_attempts`).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth for capture latency statistics (`32` frames).
pub const DEFAULT_CAMERA_FAULT_WINDOW: usize = 32;
/// Hard ceiling on recovery backoff (`8,000,000 us` = `8 s`).
pub const MAX_CAMERA_BACKOFF_US: u32 = 8_000_000;
/// Default initial recovery backoff (`250,000 us` = `250 ms`).
pub const DEFAULT_CAMERA_INITIAL_BACKOFF_US: u32 = 250_000;

/// Fault bit: CSI/VSYNC frame capture timed out.
pub const CAM_FAULT_CSI_TIMEOUT: u16 = 1 << 0;
/// Fault bit: frame buffer was all-zero / blank.
pub const CAM_FAULT_BLANK_ZERO: u16 = 1 << 1;
/// Fault bit: YUV/ISP output stalled in solid green (`Y=0, U=0, V=0` / DMA stall).
pub const CAM_FAULT_GREEN_STALL: u16 = 1 << 2;
/// Fault bit: frame luma variance collapsed to a flat constant pixel value.
pub const CAM_FAULT_FLAT_CONSTANT: u16 = 1 << 3;
/// Fault bit: sensor stuck outputting static test color bars / frozen pattern.
pub const CAM_FAULT_STATIC_BARS: u16 = 1 << 4;
/// Fault bit: DMA / external memory bus underrun during frame write.
pub const CAM_FAULT_BUS_UNDERRUN: u16 = 1 << 5;
/// Fault bit: peripheral receive FIFO overflowed during line burst.
pub const CAM_FAULT_FIFO_OVERFLOW: u16 = 1 << 6;
/// Bitmask covering all 7 recognized camera/frame fault bits.
pub const CAM_FAULT_MASK_ALL: u16 = 0x007F;

const SOFT_FIFO_MASK: u16 = CAM_FAULT_FIFO_OVERFLOW | CAM_FAULT_BUS_UNDERRUN;

/// Operational health state of [`McuCameraFaultDetector`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CameraFaultState {
    #[default]
    Healthy = 0,
    Degraded = 1,
    Faulted = 2,
    Recovering = 3,
    LatchedFault = 4,
}

impl CameraFaultState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
            Self::Recovering => "recovering",
            Self::LatchedFault => "latched_fault",
        }
    }
}

/// Escalated recovery command emitted by [`McuCameraFaultDetector::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CameraRecoveryAction {
    #[default]
    None = 0,
    ClearFifo = 1,
    RestartStream = 2,
    HardResetSensor = 3,
    LatchFault = 4,
}

impl CameraRecoveryAction {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ClearFifo => "clear_fifo",
            Self::RestartStream => "restart_stream",
            Self::HardResetSensor => "hard_reset_sensor",
            Self::LatchFault => "latch_fault",
        }
    }
}

/// Pure-integer threshold & recovery-policy configuration for [`McuCameraFaultDetector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraFaultConfig {
    /// Consecutive fault frames required to enter [`CameraFaultState::Degraded`].
    pub degraded_threshold: u16,
    /// Consecutive fault frames required to enter [`CameraFaultState::Faulted`] and escalate.
    pub fault_threshold: u16,
    /// Consecutive clean frames required to return from `Degraded`/`Recovering` to `Healthy`.
    pub healthy_recovery_frames: u16,
    /// Capture duration ceiling (`us`) above which `CAM_FAULT_CSI_TIMEOUT` is automatically raised
    /// (`0` disables automatic timeout flagging).
    pub max_capture_us: u32,
    /// Initial exponential backoff duration (`us`) on first recovery escalation.
    pub initial_backoff_us: u32,
    /// Backoff ceiling (`us`, hard-capped at [`MAX_CAMERA_BACKOFF_US`] = `8_000_000`).
    pub max_backoff_us: u32,
    /// Number of `RestartStream` cycles before escalating to `HardResetSensor`.
    pub hard_reset_after_restarts: u16,
    /// Opt-in recovery attempt limit before latching [`CameraFaultState::LatchedFault`].
    /// `0` (default) retries indefinitely at `max_backoff_us` (`<= 8 s`) without auto-latching.
    pub max_recovery_attempts: u16,
}

impl Default for CameraFaultConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CameraFaultConfig {
    /// Creates a default camera fault detector configuration (`8 s` backoff cap, no automatic
    /// latch unless opted into via [`Self::with_max_recovery_attempts`]).
    pub const fn new() -> Self {
        Self {
            degraded_threshold: 1,
            fault_threshold: 3,
            healthy_recovery_frames: 5,
            max_capture_us: 100_000,
            initial_backoff_us: DEFAULT_CAMERA_INITIAL_BACKOFF_US,
            max_backoff_us: MAX_CAMERA_BACKOFF_US,
            hard_reset_after_restarts: 2,
            max_recovery_attempts: 0,
        }
    }

    /// Opts into latching [`CameraFaultState::LatchedFault`] after `attempts` failed recovery
    /// cycles (`0` keeps indefinite capped-backoff retries).
    #[inline]
    pub const fn with_max_recovery_attempts(mut self, attempts: u16) -> Self {
        self.max_recovery_attempts = attempts;
        self
    }
}

/// Per-frame result returned by [`McuCameraFaultDetector::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CameraFaultOutcome {
    pub state: CameraFaultState,
    pub action: CameraRecoveryAction,
    /// Bounded backoff delay in microseconds (`<= 8_000_000`) to wait before executing `action`.
    pub backoff_us: u32,
    pub active_faults: u16,
    pub consecutive_faults: u16,
    pub recovery_attempts: u32,
}

/// Complete telemetry snapshot of [`McuCameraFaultDetector`] (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraFaultSnapshot {
    pub state: CameraFaultState,
    pub last_action: CameraRecoveryAction,
    pub frames: u32,
    pub total_fault_frames: u32,
    pub active_faults: u16,
    pub sticky_faults: u16,
    pub consecutive_faults: u16,
    pub healthy_streak: u16,
    pub total_recovery_attempts: u32,
    pub cycle_recovery_attempts: u32,
    pub current_backoff_us: u32,
    pub capture_us: StageWindowStats,
}

/// Zero-alloc `#![no_std]` camera/CSI/ISP fault detector & bounded recovery FSM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCameraFaultDetector<const W: usize = DEFAULT_CAMERA_FAULT_WINDOW> {
    cfg: CameraFaultConfig,
    state: CameraFaultState,
    last_action: CameraRecoveryAction,
    capture_window: StageWindow<W>,
    frames: u32,
    total_fault_frames: u32,
    active_faults: u16,
    sticky_faults: u16,
    consecutive_faults: u16,
    healthy_streak: u16,
    total_recovery_attempts: u32,
    cycle_recovery_attempts: u32,
    stream_restarts_in_cycle: u16,
    current_backoff_us: u32,
}

impl Default for McuCameraFaultDetector<DEFAULT_CAMERA_FAULT_WINDOW> {
    fn default() -> Self {
        Self::new(CameraFaultConfig::new())
    }
}

impl<const W: usize> McuCameraFaultDetector<W> {
    /// Creates a healthy camera fault detector (`const fn` for `static` or stack placement).
    pub const fn new(cfg: CameraFaultConfig) -> Self {
        Self {
            cfg,
            state: CameraFaultState::Healthy,
            last_action: CameraRecoveryAction::None,
            capture_window: StageWindow::new(),
            frames: 0,
            total_fault_frames: 0,
            active_faults: 0,
            sticky_faults: 0,
            consecutive_faults: 0,
            healthy_streak: 0,
            total_recovery_attempts: 0,
            cycle_recovery_attempts: 0,
            stream_restarts_in_cycle: 0,
            current_backoff_us: 0,
        }
    }

    /// Resets all rolling windows, sticky/active fault masks, counters, and FSM state.
    pub fn reset(&mut self) {
        self.state = CameraFaultState::Healthy;
        self.last_action = CameraRecoveryAction::None;
        self.capture_window.reset();
        self.frames = 0;
        self.total_fault_frames = 0;
        self.active_faults = 0;
        self.sticky_faults = 0;
        self.consecutive_faults = 0;
        self.healthy_streak = 0;
        self.total_recovery_attempts = 0;
        self.cycle_recovery_attempts = 0;
        self.stream_restarts_in_cycle = 0;
        self.current_backoff_us = 0;
    }

    #[inline]
    pub const fn config(&self) -> CameraFaultConfig {
        self.cfg
    }

    /// Clears sticky diagnostic fault bits without altering the active FSM state.
    #[inline]
    pub fn clear_sticky_faults(&mut self) {
        self.sticky_faults = 0;
    }

    /// Marks that the caller has begun executing a recovery action, moving `Faulted -> Recovering`.
    #[inline]
    pub fn mark_recovery_started(&mut self) {
        if self.state == CameraFaultState::Faulted {
            self.state = CameraFaultState::Recovering;
        }
    }

    /// Manually latches the sensor into [`CameraFaultState::LatchedFault`].
    #[inline]
    pub fn latch_fault(&mut self) {
        self.state = CameraFaultState::LatchedFault;
        self.last_action = CameraRecoveryAction::LatchFault;
    }

    /// Manually clears [`CameraFaultState::LatchedFault`] back to [`CameraFaultState::Recovering`]
    /// and resets the cycle recovery attempt counter & backoff.
    pub fn clear_latch(&mut self) {
        if self.state == CameraFaultState::LatchedFault {
            self.state = CameraFaultState::Recovering;
            self.last_action = CameraRecoveryAction::None;
            self.consecutive_faults = 0;
            self.healthy_streak = 0;
            self.cycle_recovery_attempts = 0;
            self.stream_restarts_in_cycle = 0;
            self.current_backoff_us = 0;
        }
    }

    /// Ingests one frame's capture result (`capture_ok`, `capture_us`, `frame_flags`) and advances
    /// the deterministic fault/recovery FSM. Zero allocation, zero float, zero `div64`.
    pub fn record_frame(
        &mut self,
        capture_ok: bool,
        capture_us: u32,
        frame_flags: u16,
    ) -> CameraFaultOutcome {
        self.frames = self.frames.saturating_add(1);
        self.capture_window.record(capture_us);

        if self.state == CameraFaultState::LatchedFault {
            self.last_action = CameraRecoveryAction::LatchFault;
            return CameraFaultOutcome {
                state: CameraFaultState::LatchedFault,
                action: CameraRecoveryAction::LatchFault,
                backoff_us: self.current_backoff_us,
                active_faults: self.active_faults,
                consecutive_faults: self.consecutive_faults,
                recovery_attempts: self.total_recovery_attempts,
            };
        }

        let mut faults = frame_flags & CAM_FAULT_MASK_ALL;
        if !capture_ok && faults == 0 {
            faults |= CAM_FAULT_CSI_TIMEOUT;
        }
        if self.cfg.max_capture_us > 0 && capture_us > self.cfg.max_capture_us {
            faults |= CAM_FAULT_CSI_TIMEOUT;
        }
        self.active_faults = faults;
        self.sticky_faults |= faults;

        if capture_ok && faults == 0 {
            self.consecutive_faults = 0;
            self.healthy_streak = self.healthy_streak.saturating_add(1);
            let req = self.cfg.healthy_recovery_frames.max(1);
            if self.state != CameraFaultState::Healthy {
                if self.healthy_streak >= req {
                    self.state = CameraFaultState::Healthy;
                    self.cycle_recovery_attempts = 0;
                    self.stream_restarts_in_cycle = 0;
                    self.current_backoff_us = 0;
                } else {
                    self.state = CameraFaultState::Recovering;
                }
            }
            self.last_action = CameraRecoveryAction::None;
            return CameraFaultOutcome {
                state: self.state,
                action: CameraRecoveryAction::None,
                backoff_us: 0,
                active_faults: 0,
                consecutive_faults: 0,
                recovery_attempts: self.total_recovery_attempts,
            };
        }

        // Fault frame path.
        self.healthy_streak = 0;
        self.total_fault_frames = self.total_fault_frames.saturating_add(1);
        self.consecutive_faults = self.consecutive_faults.saturating_add(1);

        let soft_only = (faults & !SOFT_FIFO_MASK) == 0;
        let deg_lim = self.cfg.degraded_threshold.max(1);
        let fault_lim = if self.cfg.fault_threshold < deg_lim {
            deg_lim
        } else {
            self.cfg.fault_threshold
        };

        let in_recovery_cycle = matches!(
            self.state,
            CameraFaultState::Faulted | CameraFaultState::Recovering
        );
        if !in_recovery_cycle && self.consecutive_faults < fault_lim {
            if self.consecutive_faults >= deg_lim {
                self.state = CameraFaultState::Degraded;
            }
            let action = if soft_only {
                CameraRecoveryAction::ClearFifo
            } else {
                CameraRecoveryAction::None
            };
            self.last_action = action;
            return CameraFaultOutcome {
                state: self.state,
                action,
                backoff_us: 0,
                active_faults: faults,
                consecutive_faults: self.consecutive_faults,
                recovery_attempts: self.total_recovery_attempts,
            };
        }

        // Check opt-in latch exhaustion ceiling.
        if self.cfg.max_recovery_attempts > 0
            && self.cycle_recovery_attempts >= u32::from(self.cfg.max_recovery_attempts)
        {
            self.state = CameraFaultState::LatchedFault;
            self.last_action = CameraRecoveryAction::LatchFault;
            return CameraFaultOutcome {
                state: CameraFaultState::LatchedFault,
                action: CameraRecoveryAction::LatchFault,
                backoff_us: self.current_backoff_us,
                active_faults: faults,
                consecutive_faults: self.consecutive_faults,
                recovery_attempts: self.total_recovery_attempts,
            };
        }

        // Bounded exponential backoff (hard-capped at 8 s).
        let cap = if self.cfg.max_backoff_us == 0 || self.cfg.max_backoff_us > MAX_CAMERA_BACKOFF_US
        {
            MAX_CAMERA_BACKOFF_US
        } else {
            self.cfg.max_backoff_us
        };
        let init = if self.cfg.initial_backoff_us == 0 {
            1
        } else if self.cfg.initial_backoff_us > cap {
            cap
        } else {
            self.cfg.initial_backoff_us
        };
        self.current_backoff_us = if self.current_backoff_us == 0 {
            init
        } else {
            let doubled = self.current_backoff_us.saturating_mul(2);
            if doubled > cap { cap } else { doubled }
        };

        self.state = CameraFaultState::Faulted;
        self.total_recovery_attempts = self.total_recovery_attempts.saturating_add(1);
        self.cycle_recovery_attempts = self.cycle_recovery_attempts.saturating_add(1);

        let action = if soft_only && self.cycle_recovery_attempts == 1 {
            CameraRecoveryAction::ClearFifo
        } else if self.stream_restarts_in_cycle < self.cfg.hard_reset_after_restarts.max(1) {
            self.stream_restarts_in_cycle = self.stream_restarts_in_cycle.saturating_add(1);
            CameraRecoveryAction::RestartStream
        } else {
            CameraRecoveryAction::HardResetSensor
        };
        self.last_action = action;

        CameraFaultOutcome {
            state: self.state,
            action,
            backoff_us: self.current_backoff_us,
            active_faults: faults,
            consecutive_faults: self.consecutive_faults,
            recovery_attempts: self.total_recovery_attempts,
        }
    }

    #[inline]
    pub const fn state(&self) -> CameraFaultState {
        self.state
    }

    #[inline]
    pub const fn last_action(&self) -> CameraRecoveryAction {
        self.last_action
    }

    #[inline]
    pub const fn active_faults(&self) -> u16 {
        self.active_faults
    }

    #[inline]
    pub const fn sticky_faults(&self) -> u16 {
        self.sticky_faults
    }

    #[inline]
    pub const fn consecutive_faults(&self) -> u16 {
        self.consecutive_faults
    }

    #[inline]
    pub const fn total_recovery_attempts(&self) -> u32 {
        self.total_recovery_attempts
    }

    #[inline]
    pub const fn current_backoff_us(&self) -> u32 {
        self.current_backoff_us
    }

    /// Returns a full snapshot of active/sticky masks, counters, and rolling `AVG / P50 / P90 /
    /// P99 / MAX` capture microseconds (strictly omitting `min`).
    pub fn snapshot(&self) -> CameraFaultSnapshot {
        CameraFaultSnapshot {
            state: self.state,
            last_action: self.last_action,
            frames: self.frames,
            total_fault_frames: self.total_fault_frames,
            active_faults: self.active_faults,
            sticky_faults: self.sticky_faults,
            consecutive_faults: self.consecutive_faults,
            healthy_streak: self.healthy_streak,
            total_recovery_attempts: self.total_recovery_attempts,
            cycle_recovery_attempts: self.cycle_recovery_attempts,
            current_backoff_us: self.current_backoff_us,
            capture_us: self.capture_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_fault_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_fault_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuCameraFaultDetector`]
/// (strictly omitting any `min` keys).
pub fn write_fault_json<const W: usize>(
    detector: &McuCameraFaultDetector<W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = detector.snapshot();
    let cfg = detector.config();

    w.bytes(b"{\"state\":\"")?;
    w.bytes(s.state.as_str().as_bytes())?;
    w.bytes(b"\",\"last_action\":\"")?;
    w.bytes(s.last_action.as_str().as_bytes())?;
    w.bytes(b"\",\"frames\":")?;
    w.u32(s.frames)?;
    w.bytes(b",\"total_fault_frames\":")?;
    w.u32(s.total_fault_frames)?;
    w.bytes(b",\"active_faults\":")?;
    w.u32(u32::from(s.active_faults))?;
    w.bytes(b",\"sticky_faults\":")?;
    w.u32(u32::from(s.sticky_faults))?;
    w.bytes(b",\"consecutive_faults\":")?;
    w.u32(u32::from(s.consecutive_faults))?;
    w.bytes(b",\"healthy_streak\":")?;
    w.u32(u32::from(s.healthy_streak))?;
    w.bytes(b",\"total_recovery_attempts\":")?;
    w.u32(s.total_recovery_attempts)?;
    w.bytes(b",\"cycle_recovery_attempts\":")?;
    w.u32(s.cycle_recovery_attempts)?;
    w.bytes(b",\"current_backoff_us\":")?;
    w.u32(s.current_backoff_us)?;
    w.bytes(b",\"max_backoff_us\":")?;
    w.u32(cfg.max_backoff_us.min(MAX_CAMERA_BACKOFF_US))?;
    w.bytes(b",\"max_recovery_attempts\":")?;
    w.u32(u32::from(cfg.max_recovery_attempts))?;
    w.bytes(b",\"capture_us\":")?;
    write_window_stats_json(&mut w, &s.capture_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}
