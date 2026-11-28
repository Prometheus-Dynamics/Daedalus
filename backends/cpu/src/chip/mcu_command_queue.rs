//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` typed
//! control-plane command & acknowledgement queue ([`McuCommandQueue`]).
//!
//! Bridges asynchronous HTTP / control-plane requests cleanly onto a real-time vision core
//! without heap allocation, locks, or VSYNC stalls. Supports bounded enqueue with setpoint
//! coalescing (`dropped_full` / `coalesced` counters), FIFO dispatch (`pop_next`), rolling
//! `W`-sample command dispatch latency (`AVG / P50 / P90 / P99 / MAX` us, strictly omitting
//! `min`), recent-ack lookup by `seq` (`recent_ack`), and compact zero-`core::fmt` JSON export
//! via [`write_command_queue_json`].

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default pending command ring capacity (`16` commands).
pub const DEFAULT_CMD_QUEUE_CAP: usize = 16;
/// Default rolling acknowledgement & dispatch-latency window depth (`32` acks).
pub const DEFAULT_CMD_ACK_WINDOW: usize = 32;

/// Typed control-plane command payload dispatched onto the real-time core.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ControlCmdKind {
    SetExposure {
        exposure_us: u32,
        gain_q8: u16,
    },
    SetAwbMode {
        mode: u8,
        gains_q8: [u16; 3],
    },
    SetPipelineMode {
        mode_id: u8,
    },
    StartCalibSession,
    ResetCalibSession,
    ConfirmOtaSlot,
    TriggerOtaRollback,
    #[default]
    ClearFaults,
    Custom {
        code: u16,
        arg0: u32,
        arg1: u32,
    },
}

impl ControlCmdKind {
    #[inline]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::SetExposure { .. } => "set_exposure",
            Self::SetAwbMode { .. } => "set_awb_mode",
            Self::SetPipelineMode { .. } => "set_pipeline_mode",
            Self::StartCalibSession => "start_calib_session",
            Self::ResetCalibSession => "reset_calib_session",
            Self::ConfirmOtaSlot => "confirm_ota_slot",
            Self::TriggerOtaRollback => "trigger_ota_rollback",
            Self::ClearFaults => "clear_faults",
            Self::Custom { .. } => "custom",
        }
    }

    /// Returns `true` for latest-wins setpoint commands eligible for in-place coalescing.
    #[inline]
    pub const fn is_coalesceable(&self) -> bool {
        matches!(
            self,
            Self::SetExposure { .. } | Self::SetAwbMode { .. } | Self::SetPipelineMode { .. }
        )
    }

    /// Returns `true` iff `self` and `other` belong to the same coalesceable setpoint family.
    #[inline]
    pub const fn same_setpoint_family(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::SetExposure { .. }, Self::SetExposure { .. })
                | (Self::SetAwbMode { .. }, Self::SetAwbMode { .. })
                | (Self::SetPipelineMode { .. }, Self::SetPipelineMode { .. })
        )
    }
}

/// One queued typed control command with monotonic sequence number and enqueue timestamp.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuControlCommand {
    pub seq: u32,
    pub enqueued_us: u64,
    pub kind: ControlCmdKind,
}

/// Execution outcome recorded by the real-time core for a dispatched command.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CmdAckStatus {
    #[default]
    Applied = 0,
    Clamped = 1,
    Rejected = 2,
    Busy = 3,
    Unsupported = 4,
}

impl CmdAckStatus {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Clamped => "clamped",
            Self::Rejected => "rejected",
            Self::Busy => "busy",
            Self::Unsupported => "unsupported",
        }
    }
}

/// Acknowledgement record retained in the recent-ack ring for asynchronous callers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuCommandAck {
    pub seq: u32,
    pub status: CmdAckStatus,
    pub latency_us: u32,
    pub detail_code: u16,
}

/// Enqueue coalescing & overflow behavior for [`McuCommandQueue`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CmdEnqueuePolicy {
    /// Coalesce duplicate pending setpoint commands immediately (keeps latest slider value).
    #[default]
    CoalesceAlways = 0,
    /// Queue normally while space remains; coalesce matching pending setpoint when full, else drop.
    CoalesceWhenFull = 1,
    /// Strict bounded FIFO without coalescing; drop new commands when full.
    DropWhenFull = 2,
}

/// Result returned by [`McuCommandQueue::push`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum CmdEnqueueOutcome {
    /// Command appended to a free ring slot with assigned `seq`.
    Enqueued { seq: u32 },
    /// Command coalesced in place over an earlier pending setpoint (`replaced_seq`).
    Coalesced { seq: u32, replaced_seq: u32 },
    /// Queue was full and no matching setpoint slot was eligible to coalesce.
    DroppedFull,
}

/// Point-in-time telemetry snapshot of [`McuCommandQueue`] (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandQueueSnapshot {
    pub capacity: u16,
    pub pending: u16,
    pub peak_depth: u16,
    pub next_seq: u32,
    pub enqueued_total: u32,
    pub popped_total: u32,
    pub coalesced: u32,
    pub dropped_full: u32,
    pub acked_total: u32,
    pub status_counts: [u32; 5],
    pub last_ack: Option<McuCommandAck>,
    pub latency_us: StageWindowStats,
}

/// Zero-alloc `#![no_std]` bounded control-plane command & acknowledgement queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCommandQueue<
    const CAP: usize = DEFAULT_CMD_QUEUE_CAP,
    const W: usize = DEFAULT_CMD_ACK_WINDOW,
> {
    policy: CmdEnqueuePolicy,
    queue: [McuControlCommand; CAP],
    q_head: usize,
    q_len: usize,
    peak_depth: u16,
    next_seq: u32,
    enqueued_total: u32,
    popped_total: u32,
    coalesced: u32,
    dropped_full: u32,
    acks: [McuCommandAck; W],
    ack_cursor: usize,
    ack_filled: usize,
    acked_total: u32,
    status_counts: [u32; 5],
    last_ack: Option<McuCommandAck>,
    latency_window: StageWindow<W>,
}

impl<const CAP: usize, const W: usize> Default for McuCommandQueue<CAP, W> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize, const W: usize> McuCommandQueue<CAP, W> {
    /// Creates an empty command queue with [`CmdEnqueuePolicy::CoalesceAlways`] (`const fn`).
    pub const fn new() -> Self {
        Self::with_policy(CmdEnqueuePolicy::CoalesceAlways)
    }

    /// Creates an empty command queue with an explicit [`CmdEnqueuePolicy`] (`const fn`).
    pub const fn with_policy(policy: CmdEnqueuePolicy) -> Self {
        Self {
            policy,
            queue: [McuControlCommand {
                seq: 0,
                enqueued_us: 0,
                kind: ControlCmdKind::ClearFaults,
            }; CAP],
            q_head: 0,
            q_len: 0,
            peak_depth: 0,
            next_seq: 1,
            enqueued_total: 0,
            popped_total: 0,
            coalesced: 0,
            dropped_full: 0,
            acks: [McuCommandAck {
                seq: 0,
                status: CmdAckStatus::Applied,
                latency_us: 0,
                detail_code: 0,
            }; W],
            ack_cursor: 0,
            ack_filled: 0,
            acked_total: 0,
            status_counts: [0; 5],
            last_ack: None,
            latency_window: StageWindow::new(),
        }
    }

    #[inline]
    pub const fn policy(&self) -> CmdEnqueuePolicy {
        self.policy
    }

    #[inline]
    pub fn set_policy(&mut self, policy: CmdEnqueuePolicy) {
        self.policy = policy;
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        CAP
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.q_len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.q_len == 0
    }

    #[inline]
    pub const fn is_full(&self) -> bool {
        self.q_len >= CAP
    }

    /// Clears pending commands, recent acks, counters, and latency window while preserving policy.
    pub fn reset(&mut self) {
        *self = Self::with_policy(self.policy);
    }

    #[inline]
    fn alloc_seq(&mut self) -> u32 {
        let seq = self.next_seq;
        let next = seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        seq
    }

    fn find_matching_setpoint_slot(&self, kind: &ControlCmdKind) -> Option<usize> {
        if CAP == 0 || !kind.is_coalesceable() {
            return None;
        }
        // Scan newest-to-oldest so the latest pending setpoint of the same family is updated.
        let mut offset = self.q_len;
        while offset > 0 {
            offset -= 1;
            let idx = (self.q_head + offset) % CAP;
            if self.queue[idx].kind.same_setpoint_family(kind) {
                return Some(idx);
            }
        }
        None
    }

    /// Enqueues a typed control command according to the active [`CmdEnqueuePolicy`].
    pub fn push(&mut self, kind: ControlCmdKind, enqueued_us: u64) -> CmdEnqueueOutcome {
        if CAP == 0 {
            self.dropped_full = self.dropped_full.saturating_add(1);
            return CmdEnqueueOutcome::DroppedFull;
        }

        let try_coalesce = match self.policy {
            CmdEnqueuePolicy::CoalesceAlways => true,
            CmdEnqueuePolicy::CoalesceWhenFull => self.q_len >= CAP,
            CmdEnqueuePolicy::DropWhenFull => false,
        };

        let coalesce_idx = if try_coalesce {
            self.find_matching_setpoint_slot(&kind)
        } else {
            None
        };
        if let Some(idx) = coalesce_idx {
            let replaced_seq = self.queue[idx].seq;
            let seq = self.alloc_seq();
            self.queue[idx] = McuControlCommand {
                seq,
                enqueued_us,
                kind,
            };
            self.coalesced = self.coalesced.saturating_add(1);
            return CmdEnqueueOutcome::Coalesced { seq, replaced_seq };
        }

        if self.q_len >= CAP {
            self.dropped_full = self.dropped_full.saturating_add(1);
            return CmdEnqueueOutcome::DroppedFull;
        }

        let seq = self.alloc_seq();
        let tail = (self.q_head + self.q_len) % CAP;
        self.queue[tail] = McuControlCommand {
            seq,
            enqueued_us,
            kind,
        };
        self.q_len += 1;
        let depth = self.q_len.min(u16::MAX as usize) as u16;
        if depth > self.peak_depth {
            self.peak_depth = depth;
        }
        self.enqueued_total = self.enqueued_total.saturating_add(1);
        CmdEnqueueOutcome::Enqueued { seq }
    }

    /// Peeks at the next pending FIFO command without removing it.
    #[inline]
    pub const fn peek_next(&self) -> Option<McuControlCommand> {
        if CAP == 0 || self.q_len == 0 {
            None
        } else {
            Some(self.queue[self.q_head])
        }
    }

    /// Pops the next FIFO command for execution on the real-time core (`O(1)`, zero alloc).
    pub fn pop_next(&mut self) -> Option<McuControlCommand> {
        if CAP == 0 || self.q_len == 0 {
            return None;
        }
        let cmd = self.queue[self.q_head];
        self.q_head = (self.q_head + 1) % CAP;
        self.q_len -= 1;
        self.popped_total = self.popped_total.saturating_add(1);
        Some(cmd)
    }

    /// Records a command acknowledgement, updating status counters, the recent-ack ring, and the
    /// rolling `W`-sample dispatch-latency window (`AVG / P50 / P90 / P99 / MAX` us).
    pub fn record_ack(
        &mut self,
        seq: u32,
        status: CmdAckStatus,
        latency_us: u32,
        detail_code: u16,
    ) -> McuCommandAck {
        let ack = McuCommandAck {
            seq,
            status,
            latency_us,
            detail_code,
        };
        self.acked_total = self.acked_total.saturating_add(1);
        let si = status.index();
        self.status_counts[si] = self.status_counts[si].saturating_add(1);
        self.last_ack = Some(ack);
        self.latency_window.record(latency_us);

        if W > 0 {
            self.acks[self.ack_cursor] = ack;
            self.ack_cursor = (self.ack_cursor + 1) % W;
            if self.ack_filled < W {
                self.ack_filled += 1;
            }
        }
        ack
    }

    /// Convenience helper computing `latency_us = now_us.saturating_sub(cmd.enqueued_us)` and
    /// recording the ack for `cmd`.
    #[inline]
    pub fn record_ack_for(
        &mut self,
        cmd: &McuControlCommand,
        status: CmdAckStatus,
        now_us: u64,
        detail_code: u16,
    ) -> McuCommandAck {
        let diff = now_us.saturating_sub(cmd.enqueued_us);
        let lat_us = if diff > u32::MAX as u64 {
            u32::MAX
        } else {
            diff as u32
        };
        self.record_ack(cmd.seq, status, lat_us, detail_code)
    }

    /// Looks up the most recent recorded acknowledgement matching `seq` within the last `W` acks.
    pub fn recent_ack(&self, seq: u32) -> Option<McuCommandAck> {
        if W == 0 || self.ack_filled == 0 {
            return None;
        }
        let mut step = 0;
        while step < self.ack_filled {
            let idx = (self.ack_cursor + W - 1 - step) % W;
            if self.acks[idx].seq == seq {
                return Some(self.acks[idx]);
            }
            step += 1;
        }
        None
    }

    #[inline]
    pub const fn last_ack(&self) -> Option<McuCommandAck> {
        self.last_ack
    }

    /// Rolling `W`-sample command dispatch latency (`AVG / P50 / P90 / P99 / MAX` us, omitting `min`).
    pub fn latency_stats(&self) -> StageWindowStats {
        self.latency_window.summary()
    }

    /// Returns a point-in-time snapshot of queue depth, coalescing/drop counters, and latency stats.
    pub fn snapshot(&self) -> CommandQueueSnapshot {
        CommandQueueSnapshot {
            capacity: CAP.min(u16::MAX as usize) as u16,
            pending: self.q_len.min(u16::MAX as usize) as u16,
            peak_depth: self.peak_depth,
            next_seq: self.next_seq,
            enqueued_total: self.enqueued_total,
            popped_total: self.popped_total,
            coalesced: self.coalesced,
            dropped_full: self.dropped_full,
            acked_total: self.acked_total,
            status_counts: self.status_counts,
            last_ack: self.last_ack,
            latency_us: self.latency_stats(),
        }
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

/// Serializes [`McuCommandQueue`] state, coalescing/drop/status counters, latest ack, and rolling
/// `AVG / P50 / P90 / P99 / MAX` dispatch latency (strictly omitting any `min` keys) as compact
/// single-line JSON with zero `core::fmt`, zero floats, zero `div64`, and zero heap allocations.
pub fn write_command_queue_json<const CAP: usize, const W: usize>(
    q: &McuCommandQueue<CAP, W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = q.snapshot();
    let mut w = ByteWriter::new(out);

    kv_u32(&mut w, b"{\"capacity\":", s.capacity as u32)?;
    kv_u32(&mut w, b",\"pending\":", s.pending as u32)?;
    kv_u32(&mut w, b",\"peak_depth\":", s.peak_depth as u32)?;
    kv_u32(&mut w, b",\"next_seq\":", s.next_seq)?;
    kv_u32(&mut w, b",\"enqueued\":", s.enqueued_total)?;
    kv_u32(&mut w, b",\"popped\":", s.popped_total)?;
    kv_u32(&mut w, b",\"coalesced\":", s.coalesced)?;
    kv_u32(&mut w, b",\"dropped_full\":", s.dropped_full)?;
    kv_u32(&mut w, b",\"acked\":", s.acked_total)?;
    kv_u32(
        &mut w,
        b",\"status_counts\":{\"applied\":",
        s.status_counts[0],
    )?;
    kv_u32(&mut w, b",\"clamped\":", s.status_counts[1])?;
    kv_u32(&mut w, b",\"rejected\":", s.status_counts[2])?;
    kv_u32(&mut w, b",\"busy\":", s.status_counts[3])?;
    kv_u32(&mut w, b",\"unsupported\":", s.status_counts[4])?;
    w.bytes(b"},\"last_ack\":")?;
    match s.last_ack {
        Some(a) => {
            kv_u32(&mut w, b"{\"seq\":", a.seq)?;
            w.bytes(b",\"status\":\"")?;
            w.bytes(a.status.as_str().as_bytes())?;
            kv_u32(&mut w, b"\",\"latency_us\":", a.latency_us)?;
            kv_u32(&mut w, b",\"detail_code\":", a.detail_code as u32)?;
            w.byte(b'}')?;
        }
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"latency_us\":")?;
    write_window_stats_json(&mut w, &s.latency_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}
