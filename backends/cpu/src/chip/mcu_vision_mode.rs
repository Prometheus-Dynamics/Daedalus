//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! frame-boundary vision pipeline mode & safety-interlock FSM ([`McuVisionModeController`]).
//!
//! Pairs directly with [`super::McuCommandQueue`]: control-plane requests stage a pending
//! [`VisionMode`] transition via [`McuVisionModeController::request_mode`], and
//! [`McuVisionModeController::commit_frame_boundary`] applies it atomically between frames without
//! mid-frame tears. Enforces safety interlocks (`CalibCapture` requires healthy camera, non-critical
//! thermal zone, and calibration support; `camera_latched_fault` forces `SafeFaultBypass` while
//! preserving `previous_operational_mode` and restores it cleanly once faults clear).

use super::mcu_command_queue::{CmdAckStatus, ControlCmdKind, McuControlCommand};
use super::web_frame::{ByteWriter, WebFrameError};

/// Total number of [`VisionMode`] variants (`7`).
pub const VISION_MODE_COUNT: usize = 7;

/// Active vision pipeline execution mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum VisionMode {
    #[default]
    Idle = 0,
    TagTrack = 1,
    ColorBlob = 2,
    MotionDetect = 3,
    CalibCapture = 4,
    FocusAssist = 5,
    SafeFaultBypass = 6,
}

impl VisionMode {
    #[inline]
    pub const fn from_u8(id: u8) -> Option<Self> {
        match id {
            0 => Some(Self::Idle),
            1 => Some(Self::TagTrack),
            2 => Some(Self::ColorBlob),
            3 => Some(Self::MotionDetect),
            4 => Some(Self::CalibCapture),
            5 => Some(Self::FocusAssist),
            6 => Some(Self::SafeFaultBypass),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn is_operational(self) -> bool {
        !matches!(self, Self::SafeFaultBypass)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::TagTrack => "tag_track",
            Self::ColorBlob => "color_blob",
            Self::MotionDetect => "motion_detect",
            Self::CalibCapture => "calib_capture",
            Self::FocusAssist => "focus_assist",
            Self::SafeFaultBypass => "safe_fault_bypass",
        }
    }
}

/// Real-time safety & capability interlocks sampled at each frame boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ModeInterlocks {
    pub camera_healthy: bool,
    pub camera_latched_fault: bool,
    pub thermal_critical: bool,
    pub calib_supported: bool,
}

impl Default for ModeInterlocks {
    fn default() -> Self {
        Self::healthy()
    }
}

impl ModeInterlocks {
    /// Nominal healthy interlocks with calibration enabled (`const fn`).
    pub const fn healthy() -> Self {
        Self {
            camera_healthy: true,
            camera_latched_fault: false,
            thermal_critical: false,
            calib_supported: true,
        }
    }
}

/// Specific interlock or validation cause when a mode transition is rejected or superseded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u16)]
pub enum ModeRejectReason {
    #[default]
    None = 0,
    CameraLatchedFault = 1,
    CameraUnhealthy = 2,
    ThermalCritical = 3,
    CalibUnsupported = 4,
    UnsupportedModeId = 5,
    SupersededPending = 6,
}

impl ModeRejectReason {
    #[inline]
    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CameraLatchedFault => "camera_latched_fault",
            Self::CameraUnhealthy => "camera_unhealthy",
            Self::ThermalCritical => "thermal_critical",
            Self::CalibUnsupported => "calib_unsupported",
            Self::UnsupportedModeId => "unsupported_mode_id",
            Self::SupersededPending => "superseded_pending",
        }
    }
}

/// Result of one atomic [`McuVisionModeController::commit_frame_boundary`] tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ModeTransitionOutcome {
    pub active_mode: VisionMode,
    pub previous_mode: VisionMode,
    pub transitioned: bool,
    /// Sequence number of the staged command resolved on this frame boundary, if any.
    pub ack_seq: Option<u32>,
    /// Typed ack status (`Applied | Rejected | Busy`) ready for `McuCommandQueue::record_ack_for`.
    pub ack_status: CmdAckStatus,
    pub reject_reason: ModeRejectReason,
    pub fault_bypass_active: bool,
    pub restored_from_bypass: bool,
}

/// Point-in-time snapshot of [`McuVisionModeController`] (strictly omitting any `min` keys).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionModeSnapshot {
    pub active_mode: VisionMode,
    pub previous_operational_mode: VisionMode,
    pub pending_mode: Option<VisionMode>,
    pub pending_seq: Option<u32>,
    pub fault_bypass_active: bool,
    pub last_transition_us: u64,
    pub total_frames: u32,
    pub frames_in_mode: [u32; VISION_MODE_COUNT],
    pub total_transitions: u32,
    pub rejected_requests: u32,
    pub fault_bypass_entries: u32,
    pub fault_bypass_recoveries: u32,
    pub last_reject_reason: ModeRejectReason,
}

/// Zero-alloc `#![no_std]` frame-boundary vision pipeline mode & safety-interlock controller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuVisionModeController {
    active_mode: VisionMode,
    previous_operational_mode: VisionMode,
    pending_mode: Option<VisionMode>,
    pending_seq: Option<u32>,
    fault_bypass_active: bool,
    last_transition_us: u64,
    total_frames: u32,
    frames_in_mode: [u32; VISION_MODE_COUNT],
    total_transitions: u32,
    rejected_requests: u32,
    fault_bypass_entries: u32,
    fault_bypass_recoveries: u32,
    last_reject_reason: ModeRejectReason,
}

impl Default for McuVisionModeController {
    fn default() -> Self {
        Self::new(VisionMode::Idle)
    }
}

impl McuVisionModeController {
    /// Creates a mode controller starting in `initial_mode` (`const fn`).
    pub const fn new(initial_mode: VisionMode) -> Self {
        let prev_op = if initial_mode.is_operational() {
            initial_mode
        } else {
            VisionMode::Idle
        };
        Self {
            active_mode: initial_mode,
            previous_operational_mode: prev_op,
            pending_mode: None,
            pending_seq: None,
            fault_bypass_active: false,
            last_transition_us: 0,
            total_frames: 0,
            frames_in_mode: [0; VISION_MODE_COUNT],
            total_transitions: 0,
            rejected_requests: 0,
            fault_bypass_entries: 0,
            fault_bypass_recoveries: 0,
            last_reject_reason: ModeRejectReason::None,
        }
    }

    #[inline]
    pub const fn active_mode(&self) -> VisionMode {
        self.active_mode
    }

    #[inline]
    pub const fn previous_operational_mode(&self) -> VisionMode {
        self.previous_operational_mode
    }

    #[inline]
    pub const fn pending_mode(&self) -> Option<VisionMode> {
        self.pending_mode
    }

    #[inline]
    pub const fn is_fault_bypass_active(&self) -> bool {
        self.fault_bypass_active
    }

    /// Resets frame/transition counters and clears pending requests while keeping `initial_mode`.
    pub fn reset(&mut self, initial_mode: VisionMode) {
        *self = Self::new(initial_mode);
    }

    /// Stages a mode transition for atomic application on the next [`Self::commit_frame_boundary`].
    ///
    /// If an earlier uncommitted request was already staged in the same frame, returns
    /// `Some((superseded_seq, CmdAckStatus::Busy, ModeRejectReason::SupersededPending))` so the
    /// caller can acknowledge the superseded command immediately without silent drops.
    pub fn request_mode(
        &mut self,
        target_mode: VisionMode,
        seq: u32,
    ) -> Option<(u32, CmdAckStatus, ModeRejectReason)> {
        let superseded = self.pending_seq.map(|prev_seq| {
            (
                prev_seq,
                CmdAckStatus::Busy,
                ModeRejectReason::SupersededPending,
            )
        });
        self.pending_mode = Some(target_mode);
        self.pending_seq = Some(seq);
        superseded
    }

    /// Convenience adapter consuming mode-related commands from [`super::McuCommandQueue`]:
    /// - `SetPipelineMode { mode_id }` -> stages decoded [`VisionMode`] (or returns immediate
    ///   `Some((seq, CmdAckStatus::Unsupported, ModeRejectReason::UnsupportedModeId))`).
    /// - `StartCalibSession` -> stages [`VisionMode::CalibCapture`].
    /// - `ResetCalibSession` -> stages `previous_operational_mode` (or `Idle` if already in calib).
    /// - Other command kinds return `None` (caller handles them in their respective subsystem).
    pub fn stage_control_command(
        &mut self,
        cmd: &McuControlCommand,
    ) -> Option<(u32, CmdAckStatus, ModeRejectReason)> {
        match cmd.kind {
            ControlCmdKind::SetPipelineMode { mode_id } => match VisionMode::from_u8(mode_id) {
                Some(mode) => self.request_mode(mode, cmd.seq),
                None => {
                    self.rejected_requests = self.rejected_requests.saturating_add(1);
                    self.last_reject_reason = ModeRejectReason::UnsupportedModeId;
                    Some((
                        cmd.seq,
                        CmdAckStatus::Unsupported,
                        ModeRejectReason::UnsupportedModeId,
                    ))
                }
            },
            ControlCmdKind::StartCalibSession => {
                self.request_mode(VisionMode::CalibCapture, cmd.seq)
            }
            ControlCmdKind::ResetCalibSession => {
                let target = if matches!(self.previous_operational_mode, VisionMode::CalibCapture) {
                    VisionMode::Idle
                } else {
                    self.previous_operational_mode
                };
                self.request_mode(target, cmd.seq)
            }
            _ => None,
        }
    }

    #[inline]
    const fn check_interlocks(target: VisionMode, interlocks: ModeInterlocks) -> ModeRejectReason {
        if interlocks.camera_latched_fault && !matches!(target, VisionMode::SafeFaultBypass) {
            return ModeRejectReason::CameraLatchedFault;
        }
        match target {
            VisionMode::CalibCapture => {
                if !interlocks.calib_supported {
                    ModeRejectReason::CalibUnsupported
                } else if interlocks.thermal_critical {
                    ModeRejectReason::ThermalCritical
                } else if !interlocks.camera_healthy {
                    ModeRejectReason::CameraUnhealthy
                } else {
                    ModeRejectReason::None
                }
            }
            VisionMode::FocusAssist => {
                if !interlocks.camera_healthy {
                    ModeRejectReason::CameraUnhealthy
                } else {
                    ModeRejectReason::None
                }
            }
            VisionMode::Idle
            | VisionMode::TagTrack
            | VisionMode::ColorBlob
            | VisionMode::MotionDetect
            | VisionMode::SafeFaultBypass => ModeRejectReason::None,
        }
    }

    /// Commits any staged transition atomically at the frame boundary under `interlocks`, updates
    /// per-mode frame counters, and returns a [`ModeTransitionOutcome`] ready for command acks.
    pub fn commit_frame_boundary(
        &mut self,
        now_us: u64,
        interlocks: ModeInterlocks,
    ) -> ModeTransitionOutcome {
        let previous_mode = self.active_mode;
        let staged_mode = self.pending_mode.take();
        let staged_seq = self.pending_seq.take();

        let mut transitioned = false;
        let mut ack_status = CmdAckStatus::Applied;
        let mut reject_reason = ModeRejectReason::None;
        let mut restored_from_bypass = false;

        if interlocks.camera_latched_fault {
            if self.active_mode != VisionMode::SafeFaultBypass {
                if self.active_mode.is_operational() {
                    self.previous_operational_mode = self.active_mode;
                }
                self.active_mode = VisionMode::SafeFaultBypass;
                self.last_transition_us = now_us;
                self.total_transitions = self.total_transitions.saturating_add(1);
                transitioned = true;
            }
            if !self.fault_bypass_active {
                self.fault_bypass_active = true;
                self.fault_bypass_entries = self.fault_bypass_entries.saturating_add(1);
            }
            if let Some(target) = staged_mode {
                let reason = Self::check_interlocks(target, interlocks);
                if reason != ModeRejectReason::None {
                    ack_status = CmdAckStatus::Rejected;
                    reject_reason = reason;
                    self.rejected_requests = self.rejected_requests.saturating_add(1);
                    self.last_reject_reason = reason;
                }
            }
        } else {
            // Fault cleared: exit automatic bypass first.
            let was_fault_bypass = self.fault_bypass_active;
            if was_fault_bypass {
                self.fault_bypass_active = false;
                self.fault_bypass_recoveries = self.fault_bypass_recoveries.saturating_add(1);
                if staged_mode.is_none() {
                    let restore =
                        if Self::check_interlocks(self.previous_operational_mode, interlocks)
                            == ModeRejectReason::None
                        {
                            self.previous_operational_mode
                        } else {
                            VisionMode::Idle
                        };
                    if self.active_mode != restore {
                        self.active_mode = restore;
                        self.last_transition_us = now_us;
                        self.total_transitions = self.total_transitions.saturating_add(1);
                        transitioned = true;
                    }
                    restored_from_bypass = true;
                }
            }

            if let Some(target) = staged_mode {
                let reason = Self::check_interlocks(target, interlocks);
                if reason != ModeRejectReason::None {
                    ack_status = CmdAckStatus::Rejected;
                    reject_reason = reason;
                    self.rejected_requests = self.rejected_requests.saturating_add(1);
                    self.last_reject_reason = reason;
                    // If a fault bypass just cleared while the user's new request was rejected,
                    // still restore the safe previous operational mode.
                    if was_fault_bypass && self.active_mode == VisionMode::SafeFaultBypass {
                        let restore =
                            if Self::check_interlocks(self.previous_operational_mode, interlocks)
                                == ModeRejectReason::None
                            {
                                self.previous_operational_mode
                            } else {
                                VisionMode::Idle
                            };
                        self.active_mode = restore;
                        self.last_transition_us = now_us;
                        self.total_transitions = self.total_transitions.saturating_add(1);
                        transitioned = true;
                        restored_from_bypass = true;
                    }
                } else {
                    if target != self.active_mode {
                        if self.active_mode.is_operational() {
                            self.previous_operational_mode = self.active_mode;
                        }
                        self.active_mode = target;
                        self.last_transition_us = now_us;
                        self.total_transitions = self.total_transitions.saturating_add(1);
                        transitioned = true;
                    }
                    if target.is_operational() {
                        self.previous_operational_mode = target;
                    }
                }
            }
        }

        self.total_frames = self.total_frames.saturating_add(1);
        let idx = self.active_mode.index();
        self.frames_in_mode[idx] = self.frames_in_mode[idx].saturating_add(1);

        ModeTransitionOutcome {
            active_mode: self.active_mode,
            previous_mode,
            transitioned,
            ack_seq: staged_seq,
            ack_status,
            reject_reason,
            fault_bypass_active: self.fault_bypass_active,
            restored_from_bypass,
        }
    }

    pub const fn snapshot(&self) -> VisionModeSnapshot {
        VisionModeSnapshot {
            active_mode: self.active_mode,
            previous_operational_mode: self.previous_operational_mode,
            pending_mode: self.pending_mode,
            pending_seq: self.pending_seq,
            fault_bypass_active: self.fault_bypass_active,
            last_transition_us: self.last_transition_us,
            total_frames: self.total_frames,
            frames_in_mode: self.frames_in_mode,
            total_transitions: self.total_transitions,
            rejected_requests: self.rejected_requests,
            fault_bypass_entries: self.fault_bypass_entries,
            fault_bypass_recoveries: self.fault_bypass_recoveries,
            last_reject_reason: self.last_reject_reason,
        }
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_str(w: &mut ByteWriter<'_>, key: &[u8], val: &str) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.byte(b'"')?;
    w.bytes(val.as_bytes())?;
    w.byte(b'"')
}

#[inline]
fn write_u32_9digits(w: &mut ByteWriter<'_>, mut v: u32) -> Result<(), WebFrameError> {
    let mut digits = [b'0'; 9];
    let mut i = 9;
    while i > 0 {
        i -= 1;
        digits[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    w.bytes(&digits)
}

#[inline]
fn divmod_u64_by_1e9(n: u64) -> (u64, u32) {
    if n < 1_000_000_000 {
        return (0, n as u32);
    }
    let mut q = 0u64;
    let mut r = 0u64;
    let mut bit = 64u32;
    while bit > 0 {
        bit -= 1;
        r = (r << 1) | ((n >> bit) & 1);
        if r >= 1_000_000_000 {
            r -= 1_000_000_000;
            q |= 1u64 << bit;
        }
    }
    (q, r as u32)
}

fn write_u64_no_div64(w: &mut ByteWriter<'_>, mag: u64) -> Result<(), WebFrameError> {
    if mag < 1_000_000_000 {
        return w.u32(mag as u32);
    }
    let (q1, lo) = divmod_u64_by_1e9(mag);
    if q1 < 1_000_000_000 {
        w.u32(q1 as u32)?;
        return write_u32_9digits(w, lo);
    }
    let (hi, mid) = divmod_u64_by_1e9(q1);
    w.u32(hi as u32)?;
    write_u32_9digits(w, mid)?;
    write_u32_9digits(w, lo)
}

/// Serializes [`McuVisionModeController`] state, pending transition, per-mode frame counters,
/// and interlock/fault-bypass counters (strictly omitting any `min` keys) as compact single-line
/// JSON with zero `core::fmt`, zero floats, zero `div64`, and zero heap allocations.
pub fn write_vision_mode_json(
    ctrl: &McuVisionModeController,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = ctrl.snapshot();
    let mut w = ByteWriter::new(out);

    kv_str(&mut w, b"{\"active_mode\":", s.active_mode.as_str())?;
    kv_str(
        &mut w,
        b",\"previous_operational_mode\":",
        s.previous_operational_mode.as_str(),
    )?;
    w.bytes(b",\"pending_mode\":")?;
    match s.pending_mode {
        Some(m) => {
            w.byte(b'"')?;
            w.bytes(m.as_str().as_bytes())?;
            w.byte(b'"')?;
        }
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"pending_seq\":")?;
    match s.pending_seq {
        Some(seq) => w.u32(seq)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"fault_bypass_active\":")?;
    w.bool_lit(s.fault_bypass_active)?;
    w.bytes(b",\"last_transition_us\":")?;
    write_u64_no_div64(&mut w, s.last_transition_us)?;
    kv_u32(&mut w, b",\"total_frames\":", s.total_frames)?;
    kv_u32(&mut w, b",\"total_transitions\":", s.total_transitions)?;
    kv_u32(&mut w, b",\"rejected_requests\":", s.rejected_requests)?;
    kv_u32(
        &mut w,
        b",\"fault_bypass_entries\":",
        s.fault_bypass_entries,
    )?;
    kv_u32(
        &mut w,
        b",\"fault_bypass_recoveries\":",
        s.fault_bypass_recoveries,
    )?;
    kv_str(
        &mut w,
        b",\"last_reject_reason\":",
        s.last_reject_reason.as_str(),
    )?;
    kv_u32(
        &mut w,
        b",\"frames_in_mode\":{\"idle\":",
        s.frames_in_mode[0],
    )?;
    kv_u32(&mut w, b",\"tag_track\":", s.frames_in_mode[1])?;
    kv_u32(&mut w, b",\"color_blob\":", s.frames_in_mode[2])?;
    kv_u32(&mut w, b",\"motion_detect\":", s.frames_in_mode[3])?;
    kv_u32(&mut w, b",\"calib_capture\":", s.frames_in_mode[4])?;
    kv_u32(&mut w, b",\"focus_assist\":", s.frames_in_mode[5])?;
    kv_u32(&mut w, b",\"safe_fault_bypass\":", s.frames_in_mode[6])?;
    w.bytes(b"}}")?;
    Ok(w.len())
}
