//! Zero-alloc, zero-`unsafe`, `#![no_std]` unified frame-loop telemetry pacer and combined status
//! JSON exporter ([`McuTelemetryMux`]).
//!
//! Coordinates [`McuBankRunner`], [`McuFaultWatchdog`], [`McuFrameBudgetGuard`], and
//! [`McuDiagRing`] in a single `O(1)` per-frame call:
//! - Paces routine [`McuStageSnapshot`] (`0x1B`) emissions at a configurable microsecond interval
//!   (default `1_000_000` us = 1 Hz) or frame stride.
//! - Immediately emits [`McuFaultEvent`] (`0x1C`) on edge transitions (new fault, escalation,
//!   fallback trigger, recovery) while rate-limiting unchanged steady-state fault repeats with
//!   exponential backoff capped at `8_000_000` us (8 s) so serial links are never flooded.
//! - Exports one combined zero-`core::fmt` `/v1/metrics` JSON document
//!   ([`write_full_status_json_no_std`]) merging active pipeline stage `AVG / P50 / P90 / P99 / MAX`
//!   (strictly omitting `min`), fault watchdog state, frame-budget headroom/shed counters, flight
//!   recorder summary, and pacer counters.

use super::mcu_diag_ring::McuDiagRing;
use super::mcu_fault_event::{McuCameraFault, McuFaultEvent, McuWatchdogState};
use super::mcu_fault_watchdog::{McuFaultWatchdog, McuWatchdogOutcome};
use super::mcu_frame_budget::McuFrameBudgetGuard;
use super::mcu_pipeline_bank::{McuBankRunner, McuPipelineBank, PIPELINE_SLOT_NONE};
use super::mcu_stage_snapshot::{MAX_SNAPSHOT_STAGES, McuStageSnapshot, McuStageSnapshotEntry};
use super::metrics::StageClock;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::WireError;

/// Default routine `0x1B` stage-snapshot emission interval (`1_000_000` us = 1 Hz).
pub const DEFAULT_SNAPSHOT_INTERVAL_US: u32 = 1_000_000;
/// Default initial repeat-suppression interval for unchanged steady-state faults (`250_000` us).
pub const DEFAULT_FAULT_REPEAT_INITIAL_US: u32 = 250_000;
/// Hard ceiling for steady-state fault repeat backoff (`8_000_000` us = 8 s).
pub const MAX_FAULT_REPEAT_BACKOFF_US: u32 = 8_000_000;
/// Maximum contiguous wire bytes emitted by a single [`TelemetryMuxTick::encode_wire_frames`]
/// call (`48` B `0x1C` fault + `184` B `0x1B` snapshot = `232` B).
pub const MAX_MUX_WIRE_LEN: usize = McuFaultEvent::WIRE_LEN + McuStageSnapshot::WIRE_LEN;

/// Declarative pacing and fault rate-limiting policy for [`McuTelemetryMux`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuTelemetryMuxConfig {
    /// Routine `McuStageSnapshot` (`0x1B`) emission period in microseconds (`0` disables).
    pub snapshot_interval_us: u32,
    /// Optional frame-stride trigger for routine `0x1B` emission (`0` disables).
    pub snapshot_frame_stride: u32,
    /// Emit a `0x1B` snapshot immediately on the first observed frame.
    pub emit_initial_snapshot: bool,
    /// Initial backoff in microseconds before repeating an unchanged steady-state `0x1C` fault.
    pub fault_repeat_initial_us: u32,
    /// Maximum repeat backoff in microseconds (hard-capped at [`MAX_FAULT_REPEAT_BACKOFF_US`]).
    pub fault_repeat_max_us: u32,
    /// Emit a correlated `0x1B` snapshot immediately alongside critical fault/recovery edges.
    pub emit_snapshot_on_critical_edge: bool,
}

impl McuTelemetryMuxConfig {
    /// Default 1 Hz snapshot pacing with 250 ms -> 8 s exponential fault-repeat rate limiting.
    pub const DEFAULT: Self = Self {
        snapshot_interval_us: DEFAULT_SNAPSHOT_INTERVAL_US,
        snapshot_frame_stride: 0,
        emit_initial_snapshot: true,
        fault_repeat_initial_us: DEFAULT_FAULT_REPEAT_INITIAL_US,
        fault_repeat_max_us: MAX_FAULT_REPEAT_BACKOFF_US,
        emit_snapshot_on_critical_edge: true,
    };

    #[inline]
    pub const fn with_snapshot_interval_us(mut self, interval_us: u32) -> Self {
        self.snapshot_interval_us = interval_us;
        self
    }

    #[inline]
    pub const fn with_snapshot_frame_stride(mut self, stride: u32) -> Self {
        self.snapshot_frame_stride = stride;
        self
    }

    #[inline]
    pub const fn with_fault_repeat_backoff(mut self, initial_us: u32, max_us: u32) -> Self {
        self.fault_repeat_initial_us = initial_us;
        self.fault_repeat_max_us = max_us;
        self
    }

    /// Returns a copy with repeat backoff clamped to [`MAX_FAULT_REPEAT_BACKOFF_US`] (`8 s`).
    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.fault_repeat_max_us > MAX_FAULT_REPEAT_BACKOFF_US {
            self.fault_repeat_max_us = MAX_FAULT_REPEAT_BACKOFF_US;
        }
        if self.fault_repeat_initial_us > self.fault_repeat_max_us {
            self.fault_repeat_initial_us = self.fault_repeat_max_us;
        }
        self
    }
}

impl Default for McuTelemetryMuxConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Reason a [`McuStageSnapshot`] (`0x1B`) was emitted on a frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum SnapshotEmitReason {
    #[default]
    None,
    Initial,
    IntervalElapsed,
    FrameStride,
    CriticalFaultEdge,
}

/// Reason a [`McuFaultEvent`] (`0x1C`) was emitted on a frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum FaultEmitReason {
    #[default]
    None,
    NewFault,
    Escalation,
    FallbackTriggered,
    Recovered,
    RepeatBackoffElapsed,
}

/// Wire-ready telemetry frames selected for emission on the current frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TelemetryMuxTick {
    pub snapshot: Option<McuStageSnapshot>,
    pub snapshot_reason: SnapshotEmitReason,
    pub fault: Option<McuFaultEvent>,
    pub fault_reason: FaultEmitReason,
    pub fault_suppressed: bool,
}

impl TelemetryMuxTick {
    /// Returns `true` if either a `0x1C` fault event or a `0x1B` snapshot should be transmitted.
    #[inline]
    pub const fn has_output(&self) -> bool {
        self.fault.is_some() || self.snapshot.is_some()
    }

    /// Encodes any emitted `0x1C` fault event (first, for low latency) and/or `0x1B` stage
    /// snapshot contiguously into `out` (`0`, `48`, `184`, or `232` bytes).
    pub fn encode_wire_frames(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut pos = 0usize;
        if let Some(ev) = self.fault {
            let (_, tail) = out.split_at_mut(pos);
            pos += ev.encode(tail)?;
        }
        if let Some(snap) = self.snapshot {
            let (_, tail) = out.split_at_mut(pos);
            pos += snap.encode(tail)?;
        }
        Ok(pos)
    }
}

/// Zero-alloc `#![no_std]` frame-loop telemetry pacer & fault edge rate-limiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuTelemetryMux {
    config: McuTelemetryMuxConfig,
    has_emitted_snapshot: bool,
    last_snapshot_ts_us: u32,
    frames_since_snapshot: u32,
    has_last_fault: bool,
    last_fault_ts_us: u32,
    last_fault_mask: u8,
    last_fault_state: McuWatchdogState,
    current_repeat_backoff_us: u32,
    snapshots_emitted: u32,
    faults_emitted: u32,
    faults_suppressed: u32,
    frames_processed: u32,
}

impl Default for McuTelemetryMux {
    fn default() -> Self {
        Self::new(McuTelemetryMuxConfig::DEFAULT)
    }
}

impl McuTelemetryMux {
    /// Creates a new telemetry pacer with the given configuration.
    pub const fn new(config: McuTelemetryMuxConfig) -> Self {
        Self {
            config: config.normalized(),
            has_emitted_snapshot: false,
            last_snapshot_ts_us: 0,
            frames_since_snapshot: 0,
            has_last_fault: false,
            last_fault_ts_us: 0,
            last_fault_mask: 0,
            last_fault_state: McuWatchdogState::Healthy,
            current_repeat_backoff_us: 0,
            snapshots_emitted: 0,
            faults_emitted: 0,
            faults_suppressed: 0,
            frames_processed: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> McuTelemetryMuxConfig {
        self.config
    }

    /// Updates pacing/backoff settings without clearing lifetime emission counters.
    #[inline]
    pub fn set_config(&mut self, config: McuTelemetryMuxConfig) {
        self.config = config.normalized();
        if self.current_repeat_backoff_us > self.config.fault_repeat_max_us {
            self.current_repeat_backoff_us = self.config.fault_repeat_max_us;
        }
    }

    /// Resets pacing timers, fault edge tracking, and lifetime emission counters.
    pub fn reset(&mut self) {
        self.has_emitted_snapshot = false;
        self.last_snapshot_ts_us = 0;
        self.frames_since_snapshot = 0;
        self.has_last_fault = false;
        self.last_fault_ts_us = 0;
        self.last_fault_mask = 0;
        self.last_fault_state = McuWatchdogState::Healthy;
        self.current_repeat_backoff_us = 0;
        self.snapshots_emitted = 0;
        self.faults_emitted = 0;
        self.faults_suppressed = 0;
        self.frames_processed = 0;
    }

    #[inline]
    pub const fn snapshots_emitted(&self) -> u32 {
        self.snapshots_emitted
    }

    #[inline]
    pub const fn faults_emitted(&self) -> u32 {
        self.faults_emitted
    }

    #[inline]
    pub const fn faults_suppressed(&self) -> u32 {
        self.faults_suppressed
    }

    #[inline]
    pub const fn frames_processed(&self) -> u32 {
        self.frames_processed
    }

    #[inline]
    pub const fn current_repeat_backoff_us(&self) -> u32 {
        self.current_repeat_backoff_us
    }

    /// Single-call per-frame telemetry coordinator:
    /// 1. Captures a zero-alloc [`McuStageSnapshot`] (`0x1B`) from `runner`/`bank` and records it
    ///    together with `watchdog_outcome` into `diag_ring` (preserving pre-fault history on
    ///    critical freeze).
    /// 2. Immediately emits `0x1C` fault events on edge transitions (new fault, escalation,
    ///    fallback trigger, recovery) while rate-limiting unchanged steady-state repeats with
    ///    exponential backoff capped at `8 s`.
    /// 3. Emits paced `0x1B` stage snapshots on initial frame, interval elapsed, frame stride, or
    ///    critical fault/recovery edge.
    pub fn on_frame<
        const N: usize,
        const STAGES: usize,
        const WINDOW: usize,
        const FAULTS: usize,
        const SNAPSHOTS: usize,
    >(
        &mut self,
        now_us: u32,
        frame_seq: u32,
        runner: &McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        watchdog_outcome: &McuWatchdogOutcome,
        diag_ring: &mut McuDiagRing<FAULTS, SNAPSHOTS>,
    ) -> TelemetryMuxTick {
        let snap = McuStageSnapshot::from_bank_runner(runner, bank, frame_seq);
        self.on_snapshot(now_us, snap, watchdog_outcome, diag_ring)
    }

    /// Single-call per-frame telemetry coordinator taking a pre-built [`McuStageSnapshot`] (`0x1B`)
    /// directly (reused by [`super::McuRuntimeSupervisor`]).
    pub fn on_snapshot<const FAULTS: usize, const SNAPSHOTS: usize>(
        &mut self,
        now_us: u32,
        snap: McuStageSnapshot,
        watchdog_outcome: &McuWatchdogOutcome,
        diag_ring: &mut McuDiagRing<FAULTS, SNAPSHOTS>,
    ) -> TelemetryMuxTick {
        self.frames_processed = self.frames_processed.saturating_add(1);
        self.frames_since_snapshot = self.frames_since_snapshot.saturating_add(1);

        let _ = diag_ring.record_frame(snap, watchdog_outcome);

        let mut tick = TelemetryMuxTick::default();

        // 1) Evaluate fault emission & repeat-backoff rate limiting.
        if let Some(ev) = watchdog_outcome.event {
            let (reason, should_emit) = self.classify_fault(now_us, &ev);
            if should_emit {
                tick.fault = Some(ev);
                tick.fault_reason = reason;
                self.faults_emitted = self.faults_emitted.saturating_add(1);
                self.has_last_fault = true;
                self.last_fault_ts_us = now_us;
                self.last_fault_mask = ev.fault_mask;
                self.last_fault_state = ev.watchdog_state;
                match reason {
                    FaultEmitReason::Recovered => {
                        self.last_fault_mask = 0;
                        self.last_fault_state = McuWatchdogState::Healthy;
                        self.current_repeat_backoff_us = 0;
                    }
                    FaultEmitReason::NewFault
                    | FaultEmitReason::Escalation
                    | FaultEmitReason::FallbackTriggered => {
                        self.current_repeat_backoff_us = self.config.fault_repeat_initial_us;
                    }
                    FaultEmitReason::RepeatBackoffElapsed => {
                        self.advance_repeat_backoff();
                    }
                    FaultEmitReason::None => {}
                }
            } else {
                tick.fault_suppressed = true;
                self.faults_suppressed = self.faults_suppressed.saturating_add(1);
            }
        } else if watchdog_outcome.fault_mask == 0
            && watchdog_outcome.state == McuWatchdogState::Healthy
        {
            self.last_fault_mask = 0;
            self.last_fault_state = McuWatchdogState::Healthy;
            self.current_repeat_backoff_us = 0;
        }

        // 2) Evaluate paced routine or critical-edge 0x1B stage snapshot emission.
        let critical_edge = self.config.emit_snapshot_on_critical_edge
            && matches!(
                tick.fault_reason,
                FaultEmitReason::FallbackTriggered
                    | FaultEmitReason::Escalation
                    | FaultEmitReason::Recovered
            );
        let snap_reason = if critical_edge {
            SnapshotEmitReason::CriticalFaultEdge
        } else if !self.has_emitted_snapshot && self.config.emit_initial_snapshot {
            SnapshotEmitReason::Initial
        } else if self.config.snapshot_interval_us > 0
            && (!self.has_emitted_snapshot
                || now_us.wrapping_sub(self.last_snapshot_ts_us)
                    >= self.config.snapshot_interval_us)
        {
            SnapshotEmitReason::IntervalElapsed
        } else if self.config.snapshot_frame_stride > 0
            && self.frames_since_snapshot >= self.config.snapshot_frame_stride
        {
            SnapshotEmitReason::FrameStride
        } else {
            SnapshotEmitReason::None
        };

        if snap_reason != SnapshotEmitReason::None {
            tick.snapshot = Some(snap);
            tick.snapshot_reason = snap_reason;
            self.has_emitted_snapshot = true;
            self.last_snapshot_ts_us = now_us;
            self.frames_since_snapshot = 0;
            self.snapshots_emitted = self.snapshots_emitted.saturating_add(1);
        }

        tick
    }

    /// Convenience wrapper reading the current timestamp from `clock`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn on_frame_clock<
        const N: usize,
        const STAGES: usize,
        const WINDOW: usize,
        const FAULTS: usize,
        const SNAPSHOTS: usize,
        C: StageClock,
    >(
        &mut self,
        clock: &C,
        frame_seq: u32,
        runner: &McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        watchdog_outcome: &McuWatchdogOutcome,
        diag_ring: &mut McuDiagRing<FAULTS, SNAPSHOTS>,
    ) -> TelemetryMuxTick {
        self.on_frame(
            clock.now_us(),
            frame_seq,
            runner,
            bank,
            watchdog_outcome,
            diag_ring,
        )
    }

    /// Exports one combined zero-`core::fmt` `/v1/metrics` JSON status document into `out`.
    #[allow(clippy::too_many_arguments)]
    pub fn write_full_status_json_no_std<
        const N: usize,
        const STAGES: usize,
        const WINDOW: usize,
        const FAULTS: usize,
        const SNAPSHOTS: usize,
    >(
        &self,
        runner: &McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        watchdog: &McuFaultWatchdog,
        budget: &McuFrameBudgetGuard,
        diag_ring: &McuDiagRing<FAULTS, SNAPSHOTS>,
        frame_seq: u32,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        write_full_status_json_no_std(
            self, runner, bank, watchdog, budget, diag_ring, frame_seq, out,
        )
    }

    #[inline]
    fn classify_fault(&self, now_us: u32, ev: &McuFaultEvent) -> (FaultEmitReason, bool) {
        if (ev.flags & McuFaultEvent::FLAG_RECOVERED) != 0 || ev.fault_mask == 0 {
            return (FaultEmitReason::Recovered, true);
        }
        if (ev.flags & McuFaultEvent::FLAG_FALLBACK_TRIGGERED) != 0 {
            return (FaultEmitReason::FallbackTriggered, true);
        }
        if !self.has_last_fault || self.last_fault_mask == 0 {
            return (FaultEmitReason::NewFault, true);
        }
        let state_escalated = (ev.watchdog_state as u8) > (self.last_fault_state as u8);
        let new_fault_bit = (ev.fault_mask & !self.last_fault_mask) != 0;
        if state_escalated || new_fault_bit {
            return (FaultEmitReason::Escalation, true);
        }
        let elapsed = now_us.wrapping_sub(self.last_fault_ts_us);
        if elapsed >= self.current_repeat_backoff_us {
            (FaultEmitReason::RepeatBackoffElapsed, true)
        } else {
            (FaultEmitReason::None, false)
        }
    }

    #[inline]
    fn advance_repeat_backoff(&mut self) {
        let cap = self.config.fault_repeat_max_us;
        if cap == 0 || self.config.fault_repeat_initial_us == 0 {
            self.current_repeat_backoff_us = 0;
            return;
        }
        let next = if self.current_repeat_backoff_us == 0 {
            self.config.fault_repeat_initial_us
        } else {
            self.current_repeat_backoff_us.saturating_mul(2)
        };
        self.current_repeat_backoff_us = if next > cap { cap } else { next };
    }
}

/// Zero-`core::fmt`, zero-alloc combined `/v1/metrics` JSON exporter merging active pipeline
/// `AVG / P50 / P90 / P99 / MAX` timings (strictly omitting `min`), fault watchdog health,
/// frame-budget headroom/shed counters, diagnostic ring state, and telemetry pacer counters.
#[allow(clippy::too_many_arguments)]
pub fn write_full_status_json_no_std<
    const N: usize,
    const STAGES: usize,
    const WINDOW: usize,
    const FAULTS: usize,
    const SNAPSHOTS: usize,
>(
    mux: &McuTelemetryMux,
    runner: &McuBankRunner<N, STAGES, WINDOW>,
    bank: &McuPipelineBank<N, STAGES>,
    watchdog: &McuFaultWatchdog,
    budget: &McuFrameBudgetGuard,
    diag_ring: &McuDiagRing<FAULTS, SNAPSHOTS>,
    frame_seq: u32,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut pos = 0usize;

    // Section 1: frame_seq + active_pipeline (AVG/P50/P90/P99/MAX, strictly omitting min).
    pos += write_chunk(out, pos, |w| {
        w.bytes(b"{\"frame_seq\":")?;
        w.u32(frame_seq)?;
        w.bytes(b",\"active_pipeline\":")?;
        write_active_pipeline_json(w, runner, bank, frame_seq)?;
        w.bytes(b",\"watchdog\":")
    })?;

    // Section 2: watchdog JSON written directly into remaining slice (zero temp buffer).
    pos += {
        let (_, tail) = out.split_at_mut(pos);
        watchdog.write_health_json_no_std(tail)?
    };

    pos += write_chunk(out, pos, |w| w.bytes(b",\"budget\":"))?;

    // Section 3: frame-budget JSON written directly into remaining slice.
    pos += {
        let (_, tail) = out.split_at_mut(pos);
        budget.write_budget_json_no_std(tail)?
    };

    // Section 4: flight-recorder summary + mux pacer counters.
    pos += write_chunk(out, pos, |w| {
        w.bytes(b",\"diag_ring\":{\"frozen\":")?;
        w.bool_lit(diag_ring.is_frozen())?;
        w.bytes(b",\"freeze_trigger_seq\":")?;
        if let Some(seq) = diag_ring.freeze_trigger_seq() {
            w.u32(seq)?;
        } else {
            w.bytes(b"null")?;
        }
        w.bytes(b",\"freeze_fault\":")?;
        if diag_ring.freeze_reason_fault() == McuCameraFault::None {
            w.bytes(b"null")?;
        } else {
            w.byte(b'"')?;
            w.bytes(diag_ring.freeze_reason_fault().as_str().as_bytes())?;
            w.byte(b'"')?;
        }
        w.bytes(b",\"fault_count\":")?;
        w.u32(diag_ring.fault_len() as u32)?;
        w.bytes(b",\"snapshot_count\":")?;
        w.u32(diag_ring.snapshot_len() as u32)?;
        w.bytes(b",\"dropped_faults_while_frozen\":")?;
        w.u32(diag_ring.dropped_while_frozen_faults())?;
        w.bytes(b",\"dropped_snapshots_while_frozen\":")?;
        w.u32(diag_ring.dropped_while_frozen_snapshots())?;
        w.bytes(b"},\"mux\":{\"frames_processed\":")?;
        w.u32(mux.frames_processed())?;
        w.bytes(b",\"snapshots_emitted\":")?;
        w.u32(mux.snapshots_emitted())?;
        w.bytes(b",\"faults_emitted\":")?;
        w.u32(mux.faults_emitted())?;
        w.bytes(b",\"faults_suppressed\":")?;
        w.u32(mux.faults_suppressed())?;
        w.bytes(b",\"repeat_backoff_us\":")?;
        w.u32(mux.current_repeat_backoff_us())?;
        w.bytes(b"}}")
    })?;

    Ok(pos)
}

#[inline]
fn write_chunk<F>(out: &mut [u8], pos: usize, f: F) -> Result<usize, WebFrameError>
where
    F: FnOnce(&mut ByteWriter<'_>) -> Result<(), WebFrameError>,
{
    if pos > out.len() {
        return Err(WebFrameError);
    }
    let (_, tail) = out.split_at_mut(pos);
    let mut w = ByteWriter::new(tail);
    f(&mut w)?;
    Ok(w.len())
}

fn write_active_pipeline_json<const N: usize, const STAGES: usize, const WINDOW: usize>(
    w: &mut ByteWriter<'_>,
    runner: &McuBankRunner<N, STAGES, WINDOW>,
    bank: &McuPipelineBank<N, STAGES>,
    frame_seq: u32,
) -> Result<(), WebFrameError> {
    let snap = McuStageSnapshot::from_bank_runner(runner, bank, frame_seq);
    if snap.active_slot == PIPELINE_SLOT_NONE {
        return w.bytes(b"null");
    }
    let slot_idx = usize::from(snap.active_slot);
    let name = bank.slot(slot_idx).map_or("", |s| s.slug);

    w.bytes(b"{\"slot\":")?;
    w.u32(u32::from(snap.active_slot))?;
    w.bytes(b",\"id\":")?;
    w.u32(u32::from(snap.pipeline_id))?;
    w.bytes(b",\"name\":\"")?;
    w.bytes(name.as_bytes())?;
    w.bytes(b"\",\"running\":")?;
    w.bool_lit((snap.flags & McuStageSnapshot::FLAG_RUNNING) != 0)?;
    w.bytes(b",\"overrun\":")?;
    w.bool_lit((snap.flags & McuStageSnapshot::FLAG_OVERRUN) != 0)?;
    w.bytes(b",\"config_generation\":")?;
    w.u32(snap.config_generation)?;
    w.bytes(b",\"switch_generation\":")?;
    w.u32(runner.applied_switch_generation())?;
    w.bytes(b",\"switch_count\":")?;
    w.u32(runner.switch_count())?;
    w.bytes(b",\"frames_executed\":")?;
    w.u32(runner.frames_executed())?;
    w.bytes(b",\"frames_idle\":")?;
    w.u32(runner.frames_idle())?;
    w.bytes(b",\"frame\":{\"avg_us\":")?;
    w.u32(snap.frame_avg_us)?;
    w.bytes(b",\"p50_us\":")?;
    w.u32(snap.frame_p50_us)?;
    w.bytes(b",\"p90_us\":")?;
    w.u32(snap.frame_p90_us)?;
    w.bytes(b",\"p99_us\":")?;
    w.u32(snap.frame_p99_us)?;
    w.bytes(b",\"max_us\":")?;
    w.u32(snap.frame_max_us)?;
    w.bytes(b"},\"stages\":[")?;
    let count = usize::from(snap.stage_count).min(MAX_SNAPSHOT_STAGES);
    let mut i = 0;
    while i < count {
        if i > 0 {
            w.byte(b',')?;
        }
        write_stage_json(w, &snap.stages[i])?;
        i += 1;
    }
    w.bytes(b"]}")
}

fn write_stage_json(
    w: &mut ByteWriter<'_>,
    e: &McuStageSnapshotEntry,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"kind\":\"")?;
    w.bytes(e.kind.short_name().as_bytes())?;
    w.bytes(b"\",\"enabled\":")?;
    w.bool_lit(e.is_enabled())?;
    w.bytes(b",\"over_budget\":")?;
    w.bool_lit(e.is_over_budget())?;
    w.bytes(b",\"avg_us\":")?;
    w.u32(e.avg_us)?;
    w.bytes(b",\"p50_us\":")?;
    w.u32(e.p50_us)?;
    w.bytes(b",\"p90_us\":")?;
    w.u32(e.p90_us)?;
    w.bytes(b",\"p99_us\":")?;
    w.u32(e.p99_us)?;
    w.bytes(b",\"max_us\":")?;
    w.u32(e.max_us)?;
    w.byte(b'}')
}
