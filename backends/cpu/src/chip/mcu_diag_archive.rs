//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` compact
//! `DFDA` v1 binary black-box flight-recorder ([`McuFieldDiagnosticArchive`]) for post-mortem
//! field spike and fault replay in `< 4 KiB`.
//!
//! Stores fixed `32`-byte `#[repr(C)]` [`FlightFrameRecord`] slots in a circular buffer with
//! pre+post trigger freeze protection (`freeze_on_trigger` on `Fatal`/`Critical` alerts or
//! latency spikes), encodes a `16`-byte CRC-32C-authenticated `DFDA` v1 wire archive
//! ([`McuFieldDiagnosticArchive::encode_dfda_v1`]), decodes fail-closed via [`decode_dfda_v1`]
//! with rolling `AVG / P50 / P90 / P99 / MAX` `detect_us`, `total_us`, and signed `temp_c_x10`
//! (strictly omitting `min`), and serializes compact JSON via [`write_dfda_summary_json`].

use super::mcu_alert_engine::AlertCode;
use super::mcu_pipeline::write_window_stats_json;
use super::nv_blob::crc32c_update;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default archive capacity (`64` frames = `2,064` bytes encoded with `16 B` header, `< 4 KiB`).
pub const DEFAULT_ARCHIVE_CAP: usize = 64;
/// 4-byte wire magic prefix for `DFDA` archives (`"DFDA"`).
pub const DFDA_MAGIC: [u8; 4] = *b"DFDA";
/// Current `DFDA` wire format version (`1`).
pub const DFDA_VERSION: u8 = 1;
/// Fixed binary header size in bytes (`16`).
pub const DFDA_HEADER_LEN: usize = 16;
/// Fixed binary and struct size of [`FlightFrameRecord`] in bytes (`32`).
pub const FLIGHT_RECORD_LEN: usize = 32;

const HDR_FLAG_FROZEN: u8 = 1 << 0;
const HDR_FLAG_TRIGGERED: u8 = 1 << 1;
const TEMP_BIAS: i32 = 32_768;

/// Default severe alert bitmask (`Fatal | Critical` alerts) that automatically triggers freeze.
pub const DEFAULT_ARCHIVE_ALERT_TRIGGER_MASK: u32 = AlertCode::WatchdogStarved.bit()
    | AlertCode::CameraLatchedFault.bit()
    | AlertCode::OtaRollbackRequired.bit()
    | AlertCode::ThermalCritical.bit()
    | AlertCode::CameraFaultActive.bit()
    | AlertCode::FrameBudgetOverrun.bit();

/// Fixed `32`-byte `#[repr(C)]` black-box per-frame telemetry record (zero padding).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(C)]
pub struct FlightFrameRecord {
    pub seq: u32,
    pub uptime_ms: u32,
    pub detect_us: u32,
    pub total_us: u32,
    pub fps_x10: u16,
    pub temp_c_x10: i16,
    pub active_mode: u8,
    pub tag_count: u8,
    pub camera_fault_mask: u16,
    pub alert_bitmask: u32,
    pub free_sram_kb: u16,
    pub flags: u16,
}

const _: () = assert!(core::mem::size_of::<FlightFrameRecord>() == FLIGHT_RECORD_LEN);

#[inline]
const fn put_u16_le(buf: &mut [u8], off: usize, v: u16) {
    let b = v.to_le_bytes();
    buf[off] = b[0];
    buf[off + 1] = b[1];
}

#[inline]
const fn put_u32_le(buf: &mut [u8], off: usize, v: u32) {
    let b = v.to_le_bytes();
    buf[off] = b[0];
    buf[off + 1] = b[1];
    buf[off + 2] = b[2];
    buf[off + 3] = b[3];
}

#[inline]
const fn get_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline]
const fn get_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

impl FlightFrameRecord {
    pub const EMPTY: Self = Self {
        seq: 0,
        uptime_ms: 0,
        detect_us: 0,
        total_us: 0,
        fps_x10: 0,
        temp_c_x10: 0,
        active_mode: 0,
        tag_count: 0,
        camera_fault_mask: 0,
        alert_bitmask: 0,
        free_sram_kb: 0,
        flags: 0,
    };

    /// Encodes this record into a fixed `32`-byte little-endian wire array (`const fn`).
    pub const fn to_le_bytes(self) -> [u8; FLIGHT_RECORD_LEN] {
        let mut b = [0u8; FLIGHT_RECORD_LEN];
        put_u32_le(&mut b, 0, self.seq);
        put_u32_le(&mut b, 4, self.uptime_ms);
        put_u32_le(&mut b, 8, self.detect_us);
        put_u32_le(&mut b, 12, self.total_us);
        put_u16_le(&mut b, 16, self.fps_x10);
        put_u16_le(&mut b, 18, self.temp_c_x10 as u16);
        b[20] = self.active_mode;
        b[21] = self.tag_count;
        put_u16_le(&mut b, 22, self.camera_fault_mask);
        put_u32_le(&mut b, 24, self.alert_bitmask);
        put_u16_le(&mut b, 28, self.free_sram_kb);
        put_u16_le(&mut b, 30, self.flags);
        b
    }

    /// Decodes a `32`-byte little-endian wire array into [`FlightFrameRecord`] (`const fn`).
    pub const fn from_le_bytes(b: &[u8; FLIGHT_RECORD_LEN]) -> Self {
        Self {
            seq: get_u32_le(b, 0),
            uptime_ms: get_u32_le(b, 4),
            detect_us: get_u32_le(b, 8),
            total_us: get_u32_le(b, 12),
            fps_x10: get_u16_le(b, 16),
            temp_c_x10: get_u16_le(b, 18) as i16,
            active_mode: b[20],
            tag_count: b[21],
            camera_fault_mask: get_u16_le(b, 22),
            alert_bitmask: get_u32_le(b, 24),
            free_sram_kb: get_u16_le(b, 28),
            flags: get_u16_le(b, 30),
        }
    }
}

/// Cause that froze a [`McuFieldDiagnosticArchive`] pre+post trigger window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ArchiveTriggerReason {
    #[default]
    None = 0,
    SevereAlert = 1,
    DetectSpike = 2,
    TotalFrameSpike = 3,
    Manual = 4,
}

impl ArchiveTriggerReason {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SevereAlert => "severe_alert",
            Self::DetectSpike => "detect_spike",
            Self::TotalFrameSpike => "total_frame_spike",
            Self::Manual => "manual",
        }
    }
}

/// Recording lifecycle state of [`McuFieldDiagnosticArchive`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ArchiveState {
    #[default]
    Recording = 0,
    PostTriggerCapture = 1,
    Frozen = 2,
}

/// Outcome returned by [`McuFieldDiagnosticArchive::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ArchiveRecordOutcome {
    Recorded,
    Triggered(ArchiveTriggerReason),
    PostTriggerRecorded { remaining: u16 },
    FrozeNow,
    FrozenIgnored,
}

/// Automatic trigger & post-trigger retention policy for [`McuFieldDiagnosticArchive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchiveTriggerConfig {
    /// Detect-stage duration threshold (`us`) above which freeze triggers (`0` disables).
    pub spike_detect_us: u32,
    /// Whole-frame duration threshold (`us`) above which freeze triggers (`0` disables).
    pub spike_total_us: u32,
    /// Alert bitmask (`AlertCode::bit()`) that triggers freeze when non-zero overlap occurs.
    pub alert_trigger_mask: u32,
    /// Additional frames captured after trigger before freezing (`0` = freeze immediately).
    pub post_trigger_frames: u16,
    /// Master enable for automatic triggers (`false` = manual freeze only).
    pub auto_trigger: bool,
}

impl Default for ArchiveTriggerConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ArchiveTriggerConfig {
    /// Balanced 30 Hz flight-recorder defaults (`const fn`).
    pub const fn new() -> Self {
        Self {
            spike_detect_us: 25_000,
            spike_total_us: 33_333,
            alert_trigger_mask: DEFAULT_ARCHIVE_ALERT_TRIGGER_MASK,
            post_trigger_frames: 4,
            auto_trigger: true,
        }
    }
}

/// Fail-closed decode error returned by [`decode_dfda_v1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum DfdaError {
    TruncatedHeader,
    BadMagic,
    UnsupportedVersion,
    CapacityExceeded,
    TruncatedPayload,
    TrailingBytes,
    BadCrc,
}

/// Rolling signed temperature summary (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveTempStats {
    pub samples: u32,
    pub last_c_x10: i16,
    pub avg_c_x10: i16,
    pub p50_c_x10: i16,
    pub p90_c_x10: i16,
    pub p99_c_x10: i16,
    pub max_c_x10: i16,
    pub lifetime_max_c_x10: i16,
}

impl ArchiveTempStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        last_c_x10: 0,
        avg_c_x10: 0,
        p50_c_x10: 0,
        p90_c_x10: 0,
        p99_c_x10: 0,
        max_c_x10: 0,
        lifetime_max_c_x10: 0,
    };

    #[inline]
    const fn decode(biased: u32) -> i16 {
        (biased as i32 - TEMP_BIAS) as i16
    }

    #[inline]
    const fn from_biased(s: StageWindowStats) -> Self {
        if s.samples == 0 {
            return Self::EMPTY;
        }
        Self {
            samples: s.samples,
            last_c_x10: Self::decode(s.last_us),
            avg_c_x10: Self::decode(s.avg_us),
            p50_c_x10: Self::decode(s.p50_us),
            p90_c_x10: Self::decode(s.p90_us),
            p99_c_x10: Self::decode(s.p99_us),
            max_c_x10: Self::decode(s.max_us),
            lifetime_max_c_x10: Self::decode(s.lifetime_max_us),
        }
    }
}

/// Post-mortem statistical summary of a `DFDA` v1 archive (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DfdaSummary {
    pub version: u8,
    pub record_count: u16,
    pub triggered: bool,
    pub frozen: bool,
    pub triggered_seq: u32,
    pub peak_detect_seq: u32,
    pub peak_total_seq: u32,
    pub combined_alert_mask: u32,
    pub combined_camera_fault_mask: u16,
    pub crc32c: u32,
    pub detect_us: StageWindowStats,
    pub total_us: StageWindowStats,
    pub temp_c_x10: ArchiveTempStats,
}

/// Zero-alloc chronological iterator over retained [`FlightFrameRecord`] entries.
#[derive(Clone, Copy, Debug)]
pub struct ArchiveIter<'a, const CAP: usize> {
    archive: &'a McuFieldDiagnosticArchive<CAP>,
    step: usize,
}

impl<'a, const CAP: usize> Iterator for ArchiveIter<'a, CAP> {
    type Item = FlightFrameRecord;

    fn next(&mut self) -> Option<Self::Item> {
        if CAP == 0 || self.step >= self.archive.len {
            return None;
        }
        let start = if self.archive.len < CAP {
            0
        } else {
            self.archive.write_cursor
        };
        let idx = (start + self.step) % CAP;
        self.step += 1;
        Some(self.archive.records[idx])
    }
}

/// Zero-alloc `#![no_std]` circular `DFDA` v1 black-box flight-recorder archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFieldDiagnosticArchive<const CAP: usize = DEFAULT_ARCHIVE_CAP> {
    cfg: ArchiveTriggerConfig,
    records: [FlightFrameRecord; CAP],
    write_cursor: usize,
    len: usize,
    state: ArchiveState,
    triggered_seq: u32,
    trigger_reason: ArchiveTriggerReason,
    post_remaining: u16,
    dropped_while_frozen: u32,
}

impl<const CAP: usize> Default for McuFieldDiagnosticArchive<CAP> {
    fn default() -> Self {
        Self::new(ArchiveTriggerConfig::new())
    }
}

impl<const CAP: usize> McuFieldDiagnosticArchive<CAP> {
    /// Creates an empty circular flight-recorder archive (`const fn`).
    pub const fn new(cfg: ArchiveTriggerConfig) -> Self {
        Self {
            cfg,
            records: [FlightFrameRecord::EMPTY; CAP],
            write_cursor: 0,
            len: 0,
            state: ArchiveState::Recording,
            triggered_seq: 0,
            trigger_reason: ArchiveTriggerReason::None,
            post_remaining: 0,
            dropped_while_frozen: 0,
        }
    }

    #[inline]
    pub const fn encoded_byte_len(&self) -> usize {
        DFDA_HEADER_LEN + self.len * FLIGHT_RECORD_LEN
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub const fn state(&self) -> ArchiveState {
        self.state
    }

    #[inline]
    pub const fn is_frozen(&self) -> bool {
        matches!(self.state, ArchiveState::Frozen)
    }

    #[inline]
    pub const fn triggered_seq(&self) -> u32 {
        self.triggered_seq
    }

    #[inline]
    pub const fn trigger_reason(&self) -> ArchiveTriggerReason {
        self.trigger_reason
    }

    #[inline]
    pub const fn dropped_while_frozen(&self) -> u32 {
        self.dropped_while_frozen
    }

    /// Clears all retained records, trigger state, and counters while preserving `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Resumes circular recording after a frozen post-mortem capture has been extracted.
    pub fn unfreeze(&mut self) {
        self.state = ArchiveState::Recording;
        self.triggered_seq = 0;
        self.trigger_reason = ArchiveTriggerReason::None;
        self.post_remaining = 0;
    }

    /// Arms a pre+post trigger freeze at `trigger_seq` (freezes immediately if
    /// `post_trigger_frames == 0` or `CAP <= 1`, otherwise retains `post_trigger_frames` more
    /// frames before freezing so the triggering frame is never overwritten).
    pub fn freeze_on_trigger(&mut self, trigger_seq: u32, reason: ArchiveTriggerReason) {
        if matches!(self.state, ArchiveState::Frozen) {
            return;
        }
        self.triggered_seq = trigger_seq;
        self.trigger_reason = reason;
        let max_post = CAP.saturating_sub(1).min(u16::MAX as usize) as u16;
        let post = if self.cfg.post_trigger_frames < max_post {
            self.cfg.post_trigger_frames
        } else {
            max_post
        };
        if post == 0 {
            self.post_remaining = 0;
            self.state = ArchiveState::Frozen;
        } else {
            self.post_remaining = post;
            self.state = ArchiveState::PostTriggerCapture;
        }
    }

    /// Immediately freezes the archive at `trigger_seq` with zero post-trigger frames.
    pub fn freeze_now(&mut self, trigger_seq: u32, reason: ArchiveTriggerReason) {
        self.triggered_seq = trigger_seq;
        self.trigger_reason = reason;
        self.post_remaining = 0;
        self.state = ArchiveState::Frozen;
    }

    fn push_raw(&mut self, rec: FlightFrameRecord) {
        if CAP == 0 {
            return;
        }
        self.records[self.write_cursor] = rec;
        self.write_cursor = (self.write_cursor + 1) % CAP;
        if self.len < CAP {
            self.len += 1;
        }
    }

    /// Records one `32`-byte frame sample, evaluating automatic spike/alert freeze triggers.
    pub fn record_frame(&mut self, rec: FlightFrameRecord) -> ArchiveRecordOutcome {
        if matches!(self.state, ArchiveState::Frozen) {
            self.dropped_while_frozen = self.dropped_while_frozen.saturating_add(1);
            return ArchiveRecordOutcome::FrozenIgnored;
        }

        self.push_raw(rec);

        match self.state {
            ArchiveState::Recording => {
                if self.cfg.auto_trigger {
                    let reason = if (rec.alert_bitmask & self.cfg.alert_trigger_mask) != 0 {
                        Some(ArchiveTriggerReason::SevereAlert)
                    } else if self.cfg.spike_detect_us > 0
                        && rec.detect_us > self.cfg.spike_detect_us
                    {
                        Some(ArchiveTriggerReason::DetectSpike)
                    } else if self.cfg.spike_total_us > 0 && rec.total_us > self.cfg.spike_total_us
                    {
                        Some(ArchiveTriggerReason::TotalFrameSpike)
                    } else {
                        None
                    };
                    if let Some(r) = reason {
                        self.freeze_on_trigger(rec.seq, r);
                        return ArchiveRecordOutcome::Triggered(r);
                    }
                }
                ArchiveRecordOutcome::Recorded
            }
            ArchiveState::PostTriggerCapture => {
                self.post_remaining = self.post_remaining.saturating_sub(1);
                if self.post_remaining == 0 {
                    self.state = ArchiveState::Frozen;
                    ArchiveRecordOutcome::FrozeNow
                } else {
                    ArchiveRecordOutcome::PostTriggerRecorded {
                        remaining: self.post_remaining,
                    }
                }
            }
            ArchiveState::Frozen => ArchiveRecordOutcome::FrozenIgnored,
        }
    }

    /// Iterates retained frames in chronological (oldest-to-newest) order with zero allocation.
    #[inline]
    pub fn iter_chronological(&self) -> ArchiveIter<'_, CAP> {
        ArchiveIter {
            archive: self,
            step: 0,
        }
    }

    /// Encodes a `16`-byte `DFDA` v1 header + chronological `32`-byte frame payloads with a
    /// streaming Castagnoli CRC-32C covering header bytes `0..12` and all payload bytes.
    ///
    /// Returns `None` cleanly if `out` is smaller than `16 + self.len() * 32`.
    pub fn encode_dfda_v1(&self, out: &mut [u8]) -> Option<usize> {
        let total_len = self.encoded_byte_len();
        if out.len() < total_len || self.len > u16::MAX as usize {
            return None;
        }
        let (frame_slice, _) = out.split_at_mut(total_len);
        let (hdr_dst, mut payload_rest) = frame_slice.split_at_mut(DFDA_HEADER_LEN);

        let mut hdr = [0u8; DFDA_HEADER_LEN];
        hdr[0] = DFDA_MAGIC[0];
        hdr[1] = DFDA_MAGIC[1];
        hdr[2] = DFDA_MAGIC[2];
        hdr[3] = DFDA_MAGIC[3];
        hdr[4] = DFDA_VERSION;
        let mut flags = 0u8;
        if matches!(self.state, ArchiveState::Frozen) {
            flags |= HDR_FLAG_FROZEN;
        }
        if self.triggered_seq != 0 || !matches!(self.trigger_reason, ArchiveTriggerReason::None) {
            flags |= HDR_FLAG_TRIGGERED;
        }
        hdr[5] = flags;
        put_u16_le(&mut hdr, 6, self.len as u16);
        put_u32_le(&mut hdr, 8, self.triggered_seq);

        let mut running_crc = crc32c_update(0xFFFF_FFFF, &hdr[..12]);
        for rec in self.iter_chronological() {
            let raw = rec.to_le_bytes();
            running_crc = crc32c_update(running_crc, &raw);
            let (slot, next) = payload_rest.split_at_mut(FLIGHT_RECORD_LEN);
            slot.copy_from_slice(&raw);
            payload_rest = next;
        }
        let final_crc = !running_crc;
        put_u32_le(&mut hdr, 12, final_crc);
        hdr_dst.copy_from_slice(&hdr);

        Some(total_len)
    }

    /// Computes exact rolling `AVG / P50 / P90 / P99 / MAX` `detect_us`, `total_us`, and signed
    /// `temp_c_x10` (strictly omitting `min`) over the retained archive.
    pub fn summary(&self) -> DfdaSummary {
        let mut detect_win = StageWindow::<CAP>::new();
        let mut total_win = StageWindow::<CAP>::new();
        let mut temp_win = StageWindow::<CAP>::new();

        let mut peak_detect_us = 0u32;
        let mut peak_detect_seq = 0u32;
        let mut peak_total_us = 0u32;
        let mut peak_total_seq = 0u32;
        let mut combined_alert_mask = 0u32;
        let mut combined_camera_fault_mask = 0u16;

        let mut hdr = [0u8; 12];
        hdr[0] = DFDA_MAGIC[0];
        hdr[1] = DFDA_MAGIC[1];
        hdr[2] = DFDA_MAGIC[2];
        hdr[3] = DFDA_MAGIC[3];
        hdr[4] = DFDA_VERSION;
        let mut flags = 0u8;
        if matches!(self.state, ArchiveState::Frozen) {
            flags |= HDR_FLAG_FROZEN;
        }
        if self.triggered_seq != 0 || !matches!(self.trigger_reason, ArchiveTriggerReason::None) {
            flags |= HDR_FLAG_TRIGGERED;
        }
        hdr[5] = flags;
        put_u16_le(&mut hdr, 6, self.len.min(u16::MAX as usize) as u16);
        put_u32_le(&mut hdr, 8, self.triggered_seq);

        let mut running_crc = crc32c_update(0xFFFF_FFFF, &hdr);
        let mut first = true;
        for rec in self.iter_chronological() {
            let raw = rec.to_le_bytes();
            running_crc = crc32c_update(running_crc, &raw);

            detect_win.record(rec.detect_us);
            total_win.record(rec.total_us);
            temp_win.record((rec.temp_c_x10 as i32 + TEMP_BIAS) as u32);

            if first || rec.detect_us > peak_detect_us {
                peak_detect_us = rec.detect_us;
                peak_detect_seq = rec.seq;
            }
            if first || rec.total_us > peak_total_us {
                peak_total_us = rec.total_us;
                peak_total_seq = rec.seq;
            }
            first = false;
            combined_alert_mask |= rec.alert_bitmask;
            combined_camera_fault_mask |= rec.camera_fault_mask;
        }

        DfdaSummary {
            version: DFDA_VERSION,
            record_count: self.len.min(u16::MAX as usize) as u16,
            triggered: (flags & HDR_FLAG_TRIGGERED) != 0,
            frozen: (flags & HDR_FLAG_FROZEN) != 0,
            triggered_seq: self.triggered_seq,
            peak_detect_seq,
            peak_total_seq,
            combined_alert_mask,
            combined_camera_fault_mask,
            crc32c: !running_crc,
            detect_us: detect_win.summary(),
            total_us: total_win.summary(),
            temp_c_x10: ArchiveTempStats::from_biased(temp_win.summary()),
        }
    }
}

/// Fail-closed `DFDA` v1 binary archive decoder returning both the validated [`DfdaSummary`]
/// (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`) and the reconstructed
/// [`McuFieldDiagnosticArchive<CAP>`].
pub fn decode_dfda_v1<const CAP: usize>(
    raw: &[u8],
) -> Result<(DfdaSummary, McuFieldDiagnosticArchive<CAP>), DfdaError> {
    if raw.len() < DFDA_HEADER_LEN {
        return Err(DfdaError::TruncatedHeader);
    }
    let (hdr, payload) = raw.split_at(DFDA_HEADER_LEN);
    if hdr[0] != DFDA_MAGIC[0]
        || hdr[1] != DFDA_MAGIC[1]
        || hdr[2] != DFDA_MAGIC[2]
        || hdr[3] != DFDA_MAGIC[3]
    {
        return Err(DfdaError::BadMagic);
    }
    if hdr[4] != DFDA_VERSION {
        return Err(DfdaError::UnsupportedVersion);
    }
    let flags = hdr[5];
    let count = get_u16_le(hdr, 6) as usize;
    if count > CAP {
        return Err(DfdaError::CapacityExceeded);
    }
    let expected_payload = count * FLIGHT_RECORD_LEN;
    if payload.len() < expected_payload {
        return Err(DfdaError::TruncatedPayload);
    }
    if payload.len() > expected_payload {
        return Err(DfdaError::TrailingBytes);
    }
    let triggered_seq = get_u32_le(hdr, 8);
    let stored_crc = get_u32_le(hdr, 12);

    let mut running_crc = crc32c_update(0xFFFF_FFFF, &hdr[..12]);
    running_crc = crc32c_update(running_crc, payload);
    if !running_crc != stored_crc {
        return Err(DfdaError::BadCrc);
    }

    let mut archive = McuFieldDiagnosticArchive::<CAP>::new(ArchiveTriggerConfig::new());
    let mut rest = payload;
    let mut i = 0;
    while i < count {
        let (chunk, next) = rest.split_at(FLIGHT_RECORD_LEN);
        rest = next;
        let mut slot = [0u8; FLIGHT_RECORD_LEN];
        slot.copy_from_slice(chunk);
        archive.push_raw(FlightFrameRecord::from_le_bytes(&slot));
        i += 1;
    }

    archive.triggered_seq = triggered_seq;
    if (flags & HDR_FLAG_TRIGGERED) != 0 {
        archive.trigger_reason = ArchiveTriggerReason::Manual;
    }
    if (flags & HDR_FLAG_FROZEN) != 0 {
        archive.state = ArchiveState::Frozen;
    }

    let mut summary = archive.summary();
    summary.triggered = (flags & HDR_FLAG_TRIGGERED) != 0;
    summary.frozen = (flags & HDR_FLAG_FROZEN) != 0;
    summary.crc32c = stored_crc;
    Ok((summary, archive))
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

#[inline]
fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

fn write_archive_temp_json(
    w: &mut ByteWriter<'_>,
    s: &ArchiveTempStats,
) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", s.samples)?;
    kv_i32(w, b",\"last\":", s.last_c_x10 as i32)?;
    kv_i32(w, b",\"avg\":", s.avg_c_x10 as i32)?;
    kv_i32(w, b",\"p50\":", s.p50_c_x10 as i32)?;
    kv_i32(w, b",\"p90\":", s.p90_c_x10 as i32)?;
    kv_i32(w, b",\"p99\":", s.p99_c_x10 as i32)?;
    kv_i32(w, b",\"max\":", s.max_c_x10 as i32)?;
    kv_i32(w, b",\"lifetime_max\":", s.lifetime_max_c_x10 as i32)?;
    w.byte(b'}')
}

/// Serializes [`DfdaSummary`] (`AVG / P50 / P90 / P99 / MAX` for `detect_us`, `total_us`, and
/// signed `temp_c_x10`, strictly omitting any `min` keys) as compact single-line JSON with zero
/// `core::fmt`, zero floats, zero `div64`, and zero heap allocations.
pub fn write_dfda_summary_json(
    summary: &DfdaSummary,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);

    w.bytes(b"{\"magic\":\"DFDA\",\"version\":")?;
    w.u32(summary.version as u32)?;
    kv_u32(&mut w, b",\"record_count\":", summary.record_count as u32)?;
    kv_bool(&mut w, b",\"triggered\":", summary.triggered)?;
    kv_bool(&mut w, b",\"frozen\":", summary.frozen)?;
    kv_u32(&mut w, b",\"triggered_seq\":", summary.triggered_seq)?;
    kv_u32(&mut w, b",\"peak_detect_seq\":", summary.peak_detect_seq)?;
    kv_u32(&mut w, b",\"peak_total_seq\":", summary.peak_total_seq)?;
    kv_u32(&mut w, b",\"alert_bitmask\":", summary.combined_alert_mask)?;
    kv_u32(
        &mut w,
        b",\"camera_fault_mask\":",
        summary.combined_camera_fault_mask as u32,
    )?;
    kv_u32(&mut w, b",\"crc32c\":", summary.crc32c)?;
    w.bytes(b",\"detect_us\":")?;
    write_window_stats_json(&mut w, &summary.detect_us)?;
    w.bytes(b",\"total_us\":")?;
    write_window_stats_json(&mut w, &summary.total_us)?;
    w.bytes(b",\"temp_c_x10\":")?;
    write_archive_temp_json(&mut w, &summary.temp_c_x10)?;
    w.byte(b'}')?;
    Ok(w.len())
}
