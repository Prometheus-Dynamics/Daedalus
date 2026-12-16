//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! embedded OTA staging, verification, and boot-confirm monitor ([`McuOtaUpdateMonitor`]).
//!
//! Tracks [`OtaStage`] (`Idle`, `Receiving`, `Verifying`, `PendingReboot`, `Confirmed`,
//! `RolledBack`), `chunks_received`, `chunks_total`, pure-32-bit `progress_permille`,
//! `bytes_staged_kib`, `crc_err_count`, `downgrade_reject_count`, `rollback_count`,
//! `active_slot: u8`, lockstep rolling `LogLinearHist` `chunk_write_us` (`AVG/P50/P90/P99/MAX` +
//! `lifetime_max`, strictly omitting `min`), non-latching [`OtaHealthVerdict`], and
//! `/v1/ota/health` JSON via [`write_ota_update_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_OTA_UPDATE_OCTAVES: usize = 16;
pub const DEFAULT_OTA_UPDATE_WINDOW: u32 = 120;
pub const DEFAULT_OTA_FAULT_CHUNK_WRITE_P99_US: u32 = 50_000;
pub const DEFAULT_OTA_FAULT_CRC_ERRORS: u32 = 1;
pub const DEFAULT_OTA_FAULT_DOWNGRADE_REJECTS: u32 = 1;

/// Embedded OTA update lifecycle stage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum OtaStage {
    #[default]
    Idle = 0,
    Receiving = 1,
    Verifying = 2,
    PendingReboot = 3,
    Confirmed = 4,
    RolledBack = 5,
}

impl OtaStage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Receiving => "receiving",
            Self::Verifying => "verifying",
            Self::PendingReboot => "pending_reboot",
            Self::Confirmed => "confirmed",
            Self::RolledBack => "rolled_back",
        }
    }
}

/// Non-latching OTA update subsystem health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum OtaHealthVerdict {
    #[default]
    Ready = 0,
    Active = 1,
    Faulted = 2,
}

impl OtaHealthVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Active => "active",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuOtaUpdateMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaUpdateConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub fault_chunk_write_p99_us: u32,
    pub fault_crc_errors: u32,
    pub fault_downgrade_rejects: u32,
}

impl Default for OtaUpdateConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl OtaUpdateConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_OTA_UPDATE_WINDOW,
            base_shift: 0,
            fault_chunk_write_p99_us: DEFAULT_OTA_FAULT_CHUNK_WRITE_P99_US,
            fault_crc_errors: DEFAULT_OTA_FAULT_CRC_ERRORS,
            fault_downgrade_rejects: DEFAULT_OTA_FAULT_DOWNGRADE_REJECTS,
        }
    }
}

/// One OTA chunk write observation fed into [`McuOtaUpdateMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OtaChunkSample {
    /// Payload bytes staged by this chunk.
    pub chunk_bytes: u32,
    /// Flash staging write duration in microseconds.
    pub write_us: u32,
    /// `true` if chunk integrity CRC matched; `false` on mismatch.
    pub crc_ok: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OtaDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl OtaDistStats {
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Complete point-in-time snapshot of [`McuOtaUpdateMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtaUpdateSnapshot {
    pub verdict: OtaHealthVerdict,
    pub stage: OtaStage,
    pub active_slot: u8,
    pub target_slot: u8,
    pub chunks_received: u32,
    pub chunks_total: u32,
    pub progress_permille: u16,
    pub bytes_staged_kib: u32,
    pub crc_err_count: u32,
    pub downgrade_reject_count: u32,
    pub rollback_count: u32,
    pub lifetime_crc_errors: u32,
    pub lifetime_downgrade_rejects: u32,
    pub windows_completed: u32,
    pub chunk_write_us: OtaDistStats,
}

impl OtaUpdateSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_ota_update_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct OtaWindowErrors {
    samples: u32,
    crc_errors: u32,
    downgrade_rejects: u32,
}

impl OtaWindowErrors {
    const ZERO: Self = Self {
        samples: 0,
        crc_errors: 0,
        downgrade_rejects: 0,
    };
}

/// Zero-alloc `#![no_std]` OTA staging, verification, and boot-confirm monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuOtaUpdateMonitor<const OCTAVES: usize = DEFAULT_OTA_UPDATE_OCTAVES> {
    cfg: OtaUpdateConfig,
    stage: OtaStage,
    active_slot: u8,
    target_slot: u8,
    chunks_received: u32,
    chunks_total: u32,
    bytes_staged: u32,
    rollback_count: u32,
    lifetime_crc_errors: u32,
    lifetime_downgrade_rejects: u32,
    windows_completed: u32,
    write_lifetime_max_us: u32,
    active: OtaWindowErrors,
    published: OtaWindowErrors,
    active_write: LogLinearHist<OCTAVES>,
    published_write: LogLinearHist<OCTAVES>,
}

impl Default for McuOtaUpdateMonitor<DEFAULT_OTA_UPDATE_OCTAVES> {
    fn default() -> Self {
        Self::new(OtaUpdateConfig::default(), 0)
    }
}

impl<const OCTAVES: usize> McuOtaUpdateMonitor<OCTAVES> {
    pub const fn new(cfg: OtaUpdateConfig, active_slot: u8) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            stage: OtaStage::Idle,
            active_slot,
            target_slot: active_slot,
            chunks_received: 0,
            chunks_total: 0,
            bytes_staged: 0,
            rollback_count: 0,
            lifetime_crc_errors: 0,
            lifetime_downgrade_rejects: 0,
            windows_completed: 0,
            write_lifetime_max_us: 0,
            active: OtaWindowErrors::ZERO,
            published: OtaWindowErrors::ZERO,
            active_write: h,
            published_write: h,
        }
    }

    pub const fn config(&self) -> &OtaUpdateConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: OtaUpdateConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn set_active_slot(&mut self, slot: u8) {
        self.active_slot = slot;
    }

    pub fn begin_session(&mut self, target_slot: u8, chunks_total: u32) -> OtaHealthVerdict {
        self.stage = OtaStage::Receiving;
        self.target_slot = target_slot;
        self.chunks_received = 0;
        self.chunks_total = chunks_total;
        self.bytes_staged = 0;
        self.verdict()
    }

    pub fn record_chunk(&mut self, sample: OtaChunkSample) -> OtaHealthVerdict {
        if self.stage == OtaStage::Idle {
            self.stage = OtaStage::Receiving;
        }
        self.active.samples = self.active.samples.saturating_add(1);
        if sample.crc_ok {
            self.chunks_received = self.chunks_received.saturating_add(1);
            self.bytes_staged = self.bytes_staged.saturating_add(sample.chunk_bytes);
        } else {
            self.active.crc_errors = self.active.crc_errors.saturating_add(1);
            self.lifetime_crc_errors = self.lifetime_crc_errors.saturating_add(1);
        }

        self.active_write.record(sample.write_us);
        if sample.write_us > self.write_lifetime_max_us {
            self.write_lifetime_max_us = sample.write_us;
        }

        if self.active.samples >= self.cfg.window_samples {
            self.published = self.active;
            self.published_write = self.active_write;
            self.active = OtaWindowErrors::ZERO;
            self.active_write.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn record_downgrade_reject(&mut self) -> OtaHealthVerdict {
        self.active.downgrade_rejects = self.active.downgrade_rejects.saturating_add(1);
        self.lifetime_downgrade_rejects = self.lifetime_downgrade_rejects.saturating_add(1);
        self.verdict()
    }

    pub fn begin_verify(&mut self) -> OtaHealthVerdict {
        self.stage = OtaStage::Verifying;
        self.verdict()
    }

    pub fn mark_pending_reboot(&mut self) -> OtaHealthVerdict {
        self.stage = OtaStage::PendingReboot;
        self.verdict()
    }

    pub fn confirm_boot(&mut self, new_active_slot: u8) -> OtaHealthVerdict {
        self.active_slot = new_active_slot;
        self.stage = OtaStage::Confirmed;
        self.verdict()
    }

    pub fn record_rollback(&mut self, fallback_slot: u8) -> OtaHealthVerdict {
        self.active_slot = fallback_slot;
        self.stage = OtaStage::RolledBack;
        self.rollback_count = self.rollback_count.saturating_add(1);
        self.verdict()
    }

    pub fn finish_idle(&mut self) -> OtaHealthVerdict {
        self.stage = OtaStage::Idle;
        self.verdict()
    }

    pub fn verdict(&self) -> OtaHealthVerdict {
        let (win, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if self.stage == OtaStage::RolledBack
            || (self.cfg.fault_crc_errors > 0 && win.crc_errors >= self.cfg.fault_crc_errors)
            || (self.cfg.fault_downgrade_rejects > 0
                && (win.downgrade_rejects >= self.cfg.fault_downgrade_rejects
                    || self.active.downgrade_rejects >= self.cfg.fault_downgrade_rejects))
            || (has_hist && p99 >= self.cfg.fault_chunk_write_p99_us)
        {
            return OtaHealthVerdict::Faulted;
        }
        match self.stage {
            OtaStage::Receiving | OtaStage::Verifying | OtaStage::PendingReboot => {
                OtaHealthVerdict::Active
            }
            OtaStage::Idle | OtaStage::Confirmed | OtaStage::RolledBack => OtaHealthVerdict::Ready,
        }
    }

    pub fn snapshot(&self) -> OtaUpdateSnapshot {
        let (win, hist) = self.effective_window();
        OtaUpdateSnapshot {
            verdict: self.verdict(),
            stage: self.stage,
            active_slot: self.active_slot,
            target_slot: self.target_slot,
            chunks_received: self.chunks_received,
            chunks_total: self.chunks_total,
            progress_permille: permille_u32(self.chunks_received, self.chunks_total),
            bytes_staged_kib: self.bytes_staged >> 10,
            crc_err_count: win.crc_errors,
            downgrade_reject_count: win.downgrade_rejects.max(self.active.downgrade_rejects),
            rollback_count: self.rollback_count,
            lifetime_crc_errors: self.lifetime_crc_errors,
            lifetime_downgrade_rejects: self.lifetime_downgrade_rejects,
            windows_completed: self.windows_completed,
            chunk_write_us: OtaDistStats::from_hist(hist, self.write_lifetime_max_us),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg, self.active_slot);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_ota_update_health_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (&OtaWindowErrors, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_write)
        } else {
            (&self.active, &self.active_write)
        }
    }
}

const fn sanitize_config(mut cfg: OtaUpdateConfig) -> OtaUpdateConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= u32::MAX / 1_000 {
        (part * 1_000) / total
    } else if part <= u32::MAX / 100 {
        let p100 = part * 100;
        let q = p100 / total;
        let r = p100 % total;
        q.saturating_mul(10)
            .saturating_add(r.saturating_mul(10) / total)
    } else {
        ((part >> 10) * 1_000) / (total >> 10)
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`OtaUpdateSnapshot`] suitable for `/v1/ota/health` (strictly omitting any `min` keys).
pub fn write_ota_update_health_json(
    snap: &OtaUpdateSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.chunk_write_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"stage\":\"")?;
    w.bytes(snap.stage.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"active_slot\":", u32::from(snap.active_slot)),
            (b",\"target_slot\":", u32::from(snap.target_slot)),
            (b",\"chunks_received\":", snap.chunks_received),
            (b",\"chunks_total\":", snap.chunks_total),
            (
                b",\"progress_permille\":",
                u32::from(snap.progress_permille),
            ),
            (b",\"bytes_staged_kib\":", snap.bytes_staged_kib),
            (b",\"crc_err_count\":", snap.crc_err_count),
            (b",\"downgrade_reject_count\":", snap.downgrade_reject_count),
            (b",\"rollback_count\":", snap.rollback_count),
            (b",\"lifetime_crc_errors\":", snap.lifetime_crc_errors),
            (
                b",\"lifetime_downgrade_rejects\":",
                snap.lifetime_downgrade_rejects,
            ),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"chunk_write_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
