//! Zero-alloc, zero-`unsafe`, `#![no_std]` flight-recorder diagnostic ring buffer
//! ([`McuDiagRing`]) storing the last `FAULTS` [`McuFaultEvent`] (`0x1C`) and last `SNAPSHOTS`
//! [`McuStageSnapshot`] (`0x1B`) entries with monotonic sequence numbers and freeze-on-critical-fault
//! retention.
//!
//! When a critical fault triggers a freeze, pre-fault and fault-moment stage timings remain locked
//! in the ring during recovery until explicitly released with [`McuDiagRing::unfreeze`] or
//! [`McuDiagRing::clear`].
//!
//! Exports a zero-`core::fmt` JSON diagnostic payload ([`write_diag_ring_json_no_std`]) carrying
//! strictly `AVG / P50 / P90 / P99 / MAX` microsecond timings (omitting `min`) for
//! `GET /v1/diagnostics/ring`.

use super::mcu_fault_event::{
    FAULT_MASK_ALL, McuCameraFault, McuFaultEvent, McuWatchdogState, PIPELINE_ID_NONE,
};
use super::mcu_fault_watchdog::McuWatchdogOutcome;
use super::mcu_pipeline_bank::{McuBankRunner, McuPipelineBank, PIPELINE_SLOT_NONE};
use super::mcu_stage_snapshot::{MAX_SNAPSHOT_STAGES, McuStageSnapshot, McuStageSnapshotEntry};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default fault-event ring capacity (`16` entries).
pub const DEFAULT_DIAG_FAULTS_CAP: usize = 16;
/// Default stage-snapshot ring capacity (`8` entries).
pub const DEFAULT_DIAG_SNAPSHOTS_CAP: usize = 8;

const EMPTY_FAULT_EVENT: McuFaultEvent = McuFaultEvent {
    primary_fault: McuCameraFault::None,
    fault_mask: 0,
    watchdog_state: McuWatchdogState::Healthy,
    active_slot: PIPELINE_SLOT_NONE,
    pipeline_id: PIPELINE_ID_NONE,
    frame_seq: 0,
    capture_elapsed_us: 0,
    isp_error_mask: 0,
    min_luma: 0,
    max_luma: 0,
    luma_variance: 0,
    dma_underrun_count: 0,
    sensor_error_code: 0,
    consecutive_faults: 0,
    consecutive_healthy: 0,
    total_faults: 0,
    backoff_us: 0,
    fallback_pipeline_id: PIPELINE_ID_NONE,
    flags: 0,
};

/// One sequenced [`McuFaultEvent`] (`0x1C`) stored inside [`McuDiagRing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DiagFaultRecord {
    /// Monotonic recorder sequence number (`1, 2, 3, ...`).
    pub seq: u32,
    pub event: McuFaultEvent,
}

impl DiagFaultRecord {
    pub const EMPTY: Self = Self {
        seq: 0,
        event: EMPTY_FAULT_EVENT,
    };
}

impl Default for DiagFaultRecord {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// One sequenced [`McuStageSnapshot`] (`0x1B`) stored inside [`McuDiagRing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DiagSnapshotRecord {
    /// Monotonic recorder sequence number (`1, 2, 3, ...`).
    pub seq: u32,
    pub snapshot: McuStageSnapshot,
}

impl DiagSnapshotRecord {
    pub const EMPTY: Self = Self {
        seq: 0,
        snapshot: McuStageSnapshot::EMPTY,
    };
}

impl Default for DiagSnapshotRecord {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// Declarative freeze-on-critical-fault policy for [`McuDiagRing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DiagFreezePolicy {
    /// Freeze automatically when a recorded fault reaches `Tripped` or `FallbackActive` (or sets
    /// [`McuFaultEvent::FLAG_FALLBACK_TRIGGERED`]). Default: `true`.
    pub freeze_on_trip: bool,
    /// Optional `FAULT_BIT_*` mask that triggers freeze immediately on first occurrence
    /// (default: `0`).
    pub immediate_freeze_mask: u8,
    /// Additional post-trigger snapshots to retain after the freeze trigger before locking
    /// (`0` locks immediately after recording the fault-moment snapshot and fault event).
    pub post_trigger_snapshots: u8,
}

impl DiagFreezePolicy {
    pub const DEFAULT: Self = Self {
        freeze_on_trip: true,
        immediate_freeze_mask: 0,
        post_trigger_snapshots: 0,
    };

    /// Creates a policy that freezes immediately on any fault bit in `mask` as well as on trip.
    #[inline]
    pub const fn with_immediate_mask(mut self, mask: u8) -> Self {
        self.immediate_freeze_mask = mask & FAULT_MASK_ALL;
        self
    }

    /// Configures a post-trigger capture window of `snapshots` frames before locking the ring.
    #[inline]
    pub const fn with_post_trigger_snapshots(mut self, snapshots: u8) -> Self {
        self.post_trigger_snapshots = snapshots;
        self
    }

    /// Evaluates whether `event` is critical under this policy.
    #[inline]
    pub const fn is_critical_fault(&self, event: &McuFaultEvent) -> bool {
        if event.fault_mask == 0 {
            return false;
        }
        if (event.fault_mask & self.immediate_freeze_mask) != 0 {
            return true;
        }
        if self.freeze_on_trip {
            let tripped_or_fb = matches!(
                event.watchdog_state,
                McuWatchdogState::Tripped | McuWatchdogState::FallbackActive
            );
            let triggered = (event.flags & McuFaultEvent::FLAG_FALLBACK_TRIGGERED) != 0;
            return tripped_or_fb || triggered;
        }
        false
    }
}

impl Default for DiagFreezePolicy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Fixed-capacity zero-alloc `#![no_std]` flight-recorder ring holding the last `FAULTS`
/// [`McuFaultEvent`] (`0x1C`) and last `SNAPSHOTS` [`McuStageSnapshot`] (`0x1B`) entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuDiagRing<
    const FAULTS: usize = DEFAULT_DIAG_FAULTS_CAP,
    const SNAPSHOTS: usize = DEFAULT_DIAG_SNAPSHOTS_CAP,
> {
    policy: DiagFreezePolicy,
    faults: [DiagFaultRecord; FAULTS],
    fault_head: usize,
    fault_len: usize,
    fault_seq: u32,
    total_faults: u32,
    dropped_faults_frozen: u32,
    snapshots: [DiagSnapshotRecord; SNAPSHOTS],
    snapshot_head: usize,
    snapshot_len: usize,
    snapshot_seq: u32,
    total_snapshots: u32,
    dropped_snapshots_frozen: u32,
    frozen: bool,
    post_trigger_remaining: u8,
    freeze_trigger_seq: Option<u32>,
    freeze_reason_fault: McuCameraFault,
    freeze_reason_mask: u8,
}

impl<const FAULTS: usize, const SNAPSHOTS: usize> Default for McuDiagRing<FAULTS, SNAPSHOTS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const FAULTS: usize, const SNAPSHOTS: usize> McuDiagRing<FAULTS, SNAPSHOTS> {
    /// Creates an empty flight-recorder ring with [`DiagFreezePolicy::DEFAULT`].
    pub const fn new() -> Self {
        Self::with_policy(DiagFreezePolicy::DEFAULT)
    }

    /// Creates an empty flight-recorder ring with a custom freeze policy.
    pub const fn with_policy(policy: DiagFreezePolicy) -> Self {
        Self {
            policy,
            faults: [DiagFaultRecord::EMPTY; FAULTS],
            fault_head: 0,
            fault_len: 0,
            fault_seq: 0,
            total_faults: 0,
            dropped_faults_frozen: 0,
            snapshots: [DiagSnapshotRecord::EMPTY; SNAPSHOTS],
            snapshot_head: 0,
            snapshot_len: 0,
            snapshot_seq: 0,
            total_snapshots: 0,
            dropped_snapshots_frozen: 0,
            frozen: false,
            post_trigger_remaining: 0,
            freeze_trigger_seq: None,
            freeze_reason_fault: McuCameraFault::None,
            freeze_reason_mask: 0,
        }
    }

    #[inline]
    pub const fn policy(&self) -> DiagFreezePolicy {
        self.policy
    }

    #[inline]
    pub fn set_policy(&mut self, policy: DiagFreezePolicy) {
        self.policy = policy;
    }

    #[inline]
    pub const fn is_frozen(&self) -> bool {
        self.frozen
    }

    /// Returns `true` if a critical fault armed a post-trigger capture countdown or already froze
    /// the ring.
    #[inline]
    pub const fn is_freeze_triggered(&self) -> bool {
        self.frozen || self.post_trigger_remaining > 0
    }

    #[inline]
    pub const fn freeze_trigger_seq(&self) -> Option<u32> {
        self.freeze_trigger_seq
    }

    #[inline]
    pub const fn freeze_reason_fault(&self) -> McuCameraFault {
        self.freeze_reason_fault
    }

    #[inline]
    pub const fn freeze_reason_mask(&self) -> u8 {
        self.freeze_reason_mask
    }

    #[inline]
    pub const fn fault_len(&self) -> usize {
        self.fault_len
    }

    #[inline]
    pub const fn fault_capacity(&self) -> usize {
        FAULTS
    }

    #[inline]
    pub const fn snapshot_len(&self) -> usize {
        self.snapshot_len
    }

    #[inline]
    pub const fn snapshot_capacity(&self) -> usize {
        SNAPSHOTS
    }

    #[inline]
    pub const fn total_faults(&self) -> u32 {
        self.total_faults
    }

    #[inline]
    pub const fn total_snapshots(&self) -> u32 {
        self.total_snapshots
    }

    #[inline]
    pub const fn dropped_while_frozen_faults(&self) -> u32 {
        self.dropped_faults_frozen
    }

    #[inline]
    pub const fn dropped_while_frozen_snapshots(&self) -> u32 {
        self.dropped_snapshots_frozen
    }

    /// Manually freezes the ring immediately so existing entries cannot be overwritten.
    #[inline]
    pub fn freeze(&mut self) {
        self.frozen = true;
        self.post_trigger_remaining = 0;
    }

    /// Releases the freeze latch while keeping previously recorded entries intact.
    #[inline]
    pub fn unfreeze(&mut self) {
        self.frozen = false;
        self.post_trigger_remaining = 0;
        self.freeze_trigger_seq = None;
        self.freeze_reason_fault = McuCameraFault::None;
        self.freeze_reason_mask = 0;
    }

    /// Clears all stored faults and snapshots, resets counters, and unfreezes the ring.
    pub fn clear(&mut self) {
        self.fault_head = 0;
        self.fault_len = 0;
        self.fault_seq = 0;
        self.total_faults = 0;
        self.dropped_faults_frozen = 0;
        self.snapshot_head = 0;
        self.snapshot_len = 0;
        self.snapshot_seq = 0;
        self.total_snapshots = 0;
        self.dropped_snapshots_frozen = 0;
        self.unfreeze();
    }

    /// Appends a [`McuFaultEvent`] (`0x1C`) unless the ring is frozen (or `FAULTS == 0`).
    ///
    /// Automatically freezes (or arms the post-trigger window) when `event` matches
    /// [`DiagFreezePolicy::is_critical_fault`]. Returns `true` if the event was stored.
    pub fn push_fault(&mut self, event: McuFaultEvent) -> bool {
        if self.frozen {
            self.dropped_faults_frozen = self.dropped_faults_frozen.saturating_add(1);
            return false;
        }
        if FAULTS == 0 {
            return false;
        }
        self.fault_seq = self.fault_seq.wrapping_add(1);
        if self.fault_seq == 0 {
            self.fault_seq = 1;
        }
        let seq = self.fault_seq;
        self.faults[self.fault_head] = DiagFaultRecord { seq, event };
        self.fault_head = (self.fault_head + 1) % FAULTS;
        if self.fault_len < FAULTS {
            self.fault_len += 1;
        }
        self.total_faults = self.total_faults.saturating_add(1);

        if !self.is_freeze_triggered() && self.policy.is_critical_fault(&event) {
            self.freeze_trigger_seq = Some(seq);
            self.freeze_reason_fault = event.primary_fault;
            self.freeze_reason_mask = event.fault_mask & FAULT_MASK_ALL;
            if self.policy.post_trigger_snapshots == 0 {
                self.frozen = true;
            } else {
                self.post_trigger_remaining = self.policy.post_trigger_snapshots;
            }
        }
        true
    }

    /// Appends a [`McuStageSnapshot`] (`0x1B`) unless the ring is frozen (or `SNAPSHOTS == 0`).
    /// Returns `true` if the snapshot was stored.
    pub fn push_snapshot(&mut self, snapshot: McuStageSnapshot) -> bool {
        if self.frozen {
            self.dropped_snapshots_frozen = self.dropped_snapshots_frozen.saturating_add(1);
            return false;
        }
        if SNAPSHOTS == 0 {
            return false;
        }
        self.snapshot_seq = self.snapshot_seq.wrapping_add(1);
        if self.snapshot_seq == 0 {
            self.snapshot_seq = 1;
        }
        let seq = self.snapshot_seq;
        self.snapshots[self.snapshot_head] = DiagSnapshotRecord { seq, snapshot };
        self.snapshot_head = (self.snapshot_head + 1) % SNAPSHOTS;
        if self.snapshot_len < SNAPSHOTS {
            self.snapshot_len += 1;
        }
        self.total_snapshots = self.total_snapshots.saturating_add(1);

        if self.post_trigger_remaining > 0 {
            self.post_trigger_remaining -= 1;
            if self.post_trigger_remaining == 0 {
                self.frozen = true;
            }
        }
        true
    }

    /// Records the current frame's [`McuStageSnapshot`] and optional [`McuWatchdogOutcome`] event
    /// in order (snapshot first, then fault) so the fault-moment stage timings are always captured
    /// before a critical-fault freeze locks the ring.
    pub fn record_frame(
        &mut self,
        snapshot: McuStageSnapshot,
        outcome: &McuWatchdogOutcome,
    ) -> bool {
        let snap_ok = self.push_snapshot(snapshot);
        if let Some(ev) = outcome.event {
            let fault_ok = self.push_fault(ev);
            snap_ok || fault_ok
        } else {
            snap_ok
        }
    }

    /// Convenience helper capturing a live [`McuStageSnapshot`] directly from `runner` and `bank`
    /// and recording it alongside `outcome` with zero allocation.
    pub fn record_bank_frame<const N: usize, const STAGES: usize, const WINDOW: usize>(
        &mut self,
        runner: &McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        frame_seq: u32,
        outcome: &McuWatchdogOutcome,
    ) -> bool {
        let snap = McuStageSnapshot::from_bank_runner(runner, bank, frame_seq);
        self.record_frame(snap, outcome)
    }

    /// Returns the `chronological_index`-th oldest stored fault (`0` = oldest, `fault_len - 1` =
    /// newest).
    #[inline]
    pub fn fault_at(&self, chronological_index: usize) -> Option<&DiagFaultRecord> {
        if chronological_index >= self.fault_len || FAULTS == 0 {
            return None;
        }
        let oldest = (self.fault_head + FAULTS - self.fault_len) % FAULTS;
        Some(&self.faults[(oldest + chronological_index) % FAULTS])
    }

    /// Returns the most recently stored fault record, if any.
    #[inline]
    pub fn latest_fault(&self) -> Option<&DiagFaultRecord> {
        if self.fault_len == 0 {
            None
        } else {
            self.fault_at(self.fault_len - 1)
        }
    }

    /// Returns the `chronological_index`-th oldest stored snapshot (`0` = oldest,
    /// `snapshot_len - 1` = newest).
    #[inline]
    pub fn snapshot_at(&self, chronological_index: usize) -> Option<&DiagSnapshotRecord> {
        if chronological_index >= self.snapshot_len || SNAPSHOTS == 0 {
            return None;
        }
        let oldest = (self.snapshot_head + SNAPSHOTS - self.snapshot_len) % SNAPSHOTS;
        Some(&self.snapshots[(oldest + chronological_index) % SNAPSHOTS])
    }

    /// Returns the most recently stored stage snapshot record, if any.
    #[inline]
    pub fn latest_snapshot(&self) -> Option<&DiagSnapshotRecord> {
        if self.snapshot_len == 0 {
            None
        } else {
            self.snapshot_at(self.snapshot_len - 1)
        }
    }

    /// Writes the full flight-recorder JSON object (`GET /v1/diagnostics/ring`) into `out` without
    /// pulling `core::fmt`, strictly emitting `AVG / P50 / P90 / P99 / MAX` (omitting `min`).
    pub fn write_diag_ring_json_no_std(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_diag_ring_json_no_std(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON exporter for `GET /v1/diagnostics/ring`.
///
/// Emits ring freeze metadata, chronological fault events (`0x1C`), and chronological stage timing
/// snapshots (`0x1B`, strictly `avg_us / p50_us / p90_us / p99_us / max_us`, omitting `min`).
pub fn write_diag_ring_json_no_std<const FAULTS: usize, const SNAPSHOTS: usize>(
    ring: &McuDiagRing<FAULTS, SNAPSHOTS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"frozen\":")?;
    w.bool_lit(ring.is_frozen())?;
    w.bytes(b",\"freeze_trigger_seq\":")?;
    if let Some(seq) = ring.freeze_trigger_seq() {
        w.u32(seq)?;
    } else {
        w.bytes(b"null")?;
    }
    w.bytes(b",\"freeze_fault\":")?;
    if ring.freeze_reason_fault() == McuCameraFault::None {
        w.bytes(b"null")?;
    } else {
        w.byte(b'"')?;
        w.bytes(ring.freeze_reason_fault().as_str().as_bytes())?;
        w.byte(b'"')?;
    }
    w.bytes(b",\"freeze_fault_mask\":")?;
    w.u32(u32::from(ring.freeze_reason_mask()))?;
    w.bytes(b",\"fault_capacity\":")?;
    w.u32(ring.fault_capacity() as u32)?;
    w.bytes(b",\"fault_count\":")?;
    w.u32(ring.fault_len() as u32)?;
    w.bytes(b",\"total_faults\":")?;
    w.u32(ring.total_faults())?;
    w.bytes(b",\"dropped_faults_while_frozen\":")?;
    w.u32(ring.dropped_while_frozen_faults())?;
    w.bytes(b",\"snapshot_capacity\":")?;
    w.u32(ring.snapshot_capacity() as u32)?;
    w.bytes(b",\"snapshot_count\":")?;
    w.u32(ring.snapshot_len() as u32)?;
    w.bytes(b",\"total_snapshots\":")?;
    w.u32(ring.total_snapshots())?;
    w.bytes(b",\"dropped_snapshots_while_frozen\":")?;
    w.u32(ring.dropped_while_frozen_snapshots())?;

    w.bytes(b",\"faults\":[")?;
    let mut i = 0;
    while i < ring.fault_len() {
        if i > 0 {
            w.byte(b',')?;
        }
        if let Some(rec) = ring.fault_at(i) {
            write_fault_record_json(&mut w, rec)?;
        }
        i += 1;
    }

    w.bytes(b"],\"snapshots\":[")?;
    let mut j = 0;
    while j < ring.snapshot_len() {
        if j > 0 {
            w.byte(b',')?;
        }
        if let Some(rec) = ring.snapshot_at(j) {
            write_snapshot_record_json(&mut w, rec)?;
        }
        j += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}

fn write_fault_record_json(
    w: &mut ByteWriter<'_>,
    rec: &DiagFaultRecord,
) -> Result<(), WebFrameError> {
    let ev = &rec.event;
    w.bytes(b"{\"seq\":")?;
    w.u32(rec.seq)?;
    w.bytes(b",\"frame_seq\":")?;
    w.u32(ev.frame_seq)?;
    w.bytes(b",\"pipeline_id\":")?;
    if ev.pipeline_id == PIPELINE_ID_NONE {
        w.bytes(b"null")?;
    } else {
        w.u32(u32::from(ev.pipeline_id))?;
    }
    w.bytes(b",\"active_slot\":")?;
    if ev.active_slot == PIPELINE_SLOT_NONE {
        w.bytes(b"null")?;
    } else {
        w.u32(u32::from(ev.active_slot))?;
    }
    w.bytes(b",\"fault\":")?;
    if ev.primary_fault == McuCameraFault::None {
        w.bytes(b"null")?;
    } else {
        w.byte(b'"')?;
        w.bytes(ev.primary_fault.as_str().as_bytes())?;
        w.byte(b'"')?;
    }
    w.bytes(b",\"fault_mask\":")?;
    w.u32(u32::from(ev.fault_mask))?;
    w.bytes(b",\"state\":\"")?;
    w.bytes(ev.watchdog_state.as_str().as_bytes())?;
    w.bytes(b"\",\"capture_us\":")?;
    w.u32(ev.capture_elapsed_us)?;
    w.bytes(b",\"isp_error_mask\":")?;
    w.u32(ev.isp_error_mask)?;
    w.bytes(b",\"luma_min\":")?;
    w.u32(u32::from(ev.min_luma))?;
    w.bytes(b",\"luma_max\":")?;
    w.u32(u32::from(ev.max_luma))?;
    w.bytes(b",\"luma_variance\":")?;
    w.u32(u32::from(ev.luma_variance))?;
    w.bytes(b",\"dma_underrun\":")?;
    w.u32(u32::from(ev.dma_underrun_count))?;
    w.bytes(b",\"sensor_error\":")?;
    w.u32(u32::from(ev.sensor_error_code))?;
    w.bytes(b",\"consecutive_faults\":")?;
    w.u32(u32::from(ev.consecutive_faults))?;
    w.bytes(b",\"consecutive_healthy\":")?;
    w.u32(u32::from(ev.consecutive_healthy))?;
    w.bytes(b",\"total_faults\":")?;
    w.u32(ev.total_faults)?;
    w.bytes(b",\"backoff_us\":")?;
    w.u32(ev.backoff_us)?;
    w.bytes(b",\"fallback_pipeline_id\":")?;
    if ev.fallback_pipeline_id == PIPELINE_ID_NONE {
        w.bytes(b"null")?;
    } else {
        w.u32(u32::from(ev.fallback_pipeline_id))?;
    }
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(ev.flags))?;
    w.byte(b'}')
}

fn write_snapshot_record_json(
    w: &mut ByteWriter<'_>,
    rec: &DiagSnapshotRecord,
) -> Result<(), WebFrameError> {
    let s = &rec.snapshot;
    w.bytes(b"{\"seq\":")?;
    w.u32(rec.seq)?;
    w.bytes(b",\"frame_seq\":")?;
    w.u32(s.frame_seq)?;
    w.bytes(b",\"pipeline_id\":")?;
    w.u32(u32::from(s.pipeline_id))?;
    w.bytes(b",\"active_slot\":")?;
    if s.active_slot == PIPELINE_SLOT_NONE {
        w.bytes(b"null")?;
    } else {
        w.u32(u32::from(s.active_slot))?;
    }
    w.bytes(b",\"config_generation\":")?;
    w.u32(s.config_generation)?;
    w.bytes(b",\"running\":")?;
    w.bool_lit((s.flags & McuStageSnapshot::FLAG_RUNNING) != 0)?;
    w.bytes(b",\"overrun\":")?;
    w.bool_lit((s.flags & McuStageSnapshot::FLAG_OVERRUN) != 0)?;
    w.bytes(b",\"frame\":{\"avg_us\":")?;
    w.u32(s.frame_avg_us)?;
    w.bytes(b",\"p50_us\":")?;
    w.u32(s.frame_p50_us)?;
    w.bytes(b",\"p90_us\":")?;
    w.u32(s.frame_p90_us)?;
    w.bytes(b",\"p99_us\":")?;
    w.u32(s.frame_p99_us)?;
    w.bytes(b",\"max_us\":")?;
    w.u32(s.frame_max_us)?;
    w.bytes(b"},\"stages\":[")?;
    let count = usize::from(s.stage_count).min(MAX_SNAPSHOT_STAGES);
    let mut i = 0;
    while i < count {
        if i > 0 {
            w.byte(b',')?;
        }
        write_stage_entry_json(w, &s.stages[i])?;
        i += 1;
    }
    w.bytes(b"]}")
}

fn write_stage_entry_json(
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
