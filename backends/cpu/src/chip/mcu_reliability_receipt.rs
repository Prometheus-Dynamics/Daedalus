//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-monitor persistence & reliability receipt composer ([`McuReliabilityReceipt`],
//! [`ReliabilityReceipt`]).
//!
//! Composes optional live snapshots of `storage_flash` ([`StorageFlashSnapshot`]),
//! `ota_update` ([`OtaUpdateSnapshot`]), and `watchdog_reset` ([`WatchdogResetSnapshot`]) via
//! [`ReliabilityInputs`] into a single deterministic [`ReliabilityReceipt`]:
//! - `overall: ReliabilityVerdict` (`Healthy | Degraded | Faulted`),
//! - `active_monitor_mask: u8` (`0x07` when all 3 monitors are supplied),
//! - `healthy_count`, `degraded_count`, `faulted_count`,
//! - integer `reliability_score_permille` (`0..=1000`),
//! - `worst_monitor_tag: [u8; 8]` (`"storage" | "ota" | "watchdog" | "none"`),
//! - `max_wear_permille`, `total_rollbacks`, `total_unexpected_resets`,
//! - strictly zero `min` fields, and compact `/v1/reliability/health` JSON via
//!   [`write_reliability_receipt_json`].

use super::mcu_ota_update_monitor::{OtaHealthVerdict, OtaUpdateSnapshot};
use super::mcu_storage_flash_monitor::{StorageFlashSnapshot, StorageHealthVerdict};
use super::mcu_watchdog_reset_monitor::{WatchdogResetSnapshot, WatchdogVerdict};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of reliability monitors composed by [`McuReliabilityReceipt`] (`3`).
pub const RELIABILITY_MONITOR_COUNT: usize = 3;
/// Default `reliability_score_permille` penalty per [`ReliabilityVerdict::Degraded`] monitor (`200`).
pub const DEFAULT_RELIABILITY_DEGRADED_PENALTY: u16 = 200;
/// Default `reliability_score_permille` penalty per [`ReliabilityVerdict::Faulted`] monitor (`450`).
pub const DEFAULT_RELIABILITY_FAULTED_PENALTY: u16 = 450;

/// Canonical reliability monitor identifier and bit position inside `active_monitor_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ReliabilityMonitor {
    StorageFlash = 0,
    OtaUpdate = 1,
    WatchdogReset = 2,
}

impl ReliabilityMonitor {
    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StorageFlash => "storage",
            Self::OtaUpdate => "ota",
            Self::WatchdogReset => "watchdog",
        }
    }

    /// Fixed 8-byte NUL-padded ASCII tag matching [`Self::as_str`].
    pub const fn tag(self) -> [u8; 8] {
        let src = self.as_str().as_bytes();
        let mut out = [0u8; 8];
        let mut i = 0;
        while i < src.len() && i < 8 {
            out[i] = src[i];
            i += 1;
        }
        out
    }
}

/// Unified three-level verdict mapped across all 3 reliability monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ReliabilityVerdict {
    #[default]
    Healthy = 0,
    Degraded = 1,
    Faulted = 2,
}

impl ReliabilityVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

/// Scoring penalty configuration for [`McuReliabilityReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReliabilityConfig {
    pub degraded_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for ReliabilityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ReliabilityConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_RELIABILITY_DEGRADED_PENALTY,
            faulted_penalty_permille: DEFAULT_RELIABILITY_FAULTED_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live reliability monitor snapshots.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReliabilityInputs<'a> {
    pub storage_flash: Option<&'a StorageFlashSnapshot>,
    pub ota_update: Option<&'a OtaUpdateSnapshot>,
    pub watchdog_reset: Option<&'a WatchdogResetSnapshot>,
}

/// Per-monitor evaluated entry inside [`ReliabilityReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReliabilityMonitorEntry {
    pub present: bool,
    pub monitor: ReliabilityMonitor,
    pub verdict: ReliabilityVerdict,
    /// Primary triage metric (`wear_permille`, `progress_permille`, or `feed_interval_ms.p99`).
    pub detail: u32,
}

impl ReliabilityMonitorEntry {
    const fn absent(monitor: ReliabilityMonitor) -> Self {
        Self {
            present: false,
            monitor,
            verdict: ReliabilityVerdict::Healthy,
            detail: 0,
        }
    }

    const fn present(
        monitor: ReliabilityMonitor,
        verdict: ReliabilityVerdict,
        detail: u32,
    ) -> Self {
        Self {
            present: true,
            monitor,
            verdict,
            detail,
        }
    }
}

/// Single deterministic persistence & reliability receipt composed from up to 3 live monitors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReliabilityReceipt {
    pub overall: ReliabilityVerdict,
    pub active_monitor_mask: u8,
    pub healthy_count: u8,
    pub degraded_count: u8,
    pub faulted_count: u8,
    pub reliability_score_permille: u16,
    pub worst_monitor_tag: [u8; 8],
    pub max_wear_permille: u16,
    pub total_rollbacks: u32,
    pub total_unexpected_resets: u32,
    pub monitors: [ReliabilityMonitorEntry; RELIABILITY_MONITOR_COUNT],
}

impl ReliabilityReceipt {
    pub fn worst_monitor_str(&self) -> &str {
        let mut len = 0usize;
        while len < self.worst_monitor_tag.len() && self.worst_monitor_tag[len] != 0 {
            len += 1;
        }
        if len == 0 {
            return "none";
        }
        core::str::from_utf8(&self.worst_monitor_tag[..len]).unwrap_or("none")
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_reliability_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 3-monitor persistence & reliability receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuReliabilityReceipt {
    cfg: ReliabilityConfig,
}

impl Default for McuReliabilityReceipt {
    fn default() -> Self {
        Self::new(ReliabilityConfig::default())
    }
}

impl McuReliabilityReceipt {
    pub const fn new(cfg: ReliabilityConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    pub const fn config(&self) -> &ReliabilityConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: ReliabilityConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed reliability snapshots into one deterministic
    /// [`ReliabilityReceipt`].
    pub fn compose(&self, inputs: &ReliabilityInputs<'_>) -> ReliabilityReceipt {
        let mut max_wear_permille = 0u16;
        let mut total_rollbacks = 0u32;
        let mut total_unexpected_resets = 0u32;

        let e_storage = match inputs.storage_flash {
            Some(s) => {
                if s.wear_permille > max_wear_permille {
                    max_wear_permille = s.wear_permille;
                }
                total_rollbacks = total_rollbacks.saturating_add(s.lifetime_rollbacks);
                ReliabilityMonitorEntry::present(
                    ReliabilityMonitor::StorageFlash,
                    map_storage(s.verdict),
                    u32::from(s.wear_permille),
                )
            }
            None => ReliabilityMonitorEntry::absent(ReliabilityMonitor::StorageFlash),
        };

        let e_ota = match inputs.ota_update {
            Some(s) => {
                total_rollbacks = total_rollbacks.saturating_add(s.rollback_count);
                ReliabilityMonitorEntry::present(
                    ReliabilityMonitor::OtaUpdate,
                    map_ota(s.verdict),
                    u32::from(s.progress_permille),
                )
            }
            None => ReliabilityMonitorEntry::absent(ReliabilityMonitor::OtaUpdate),
        };

        let e_wdt = match inputs.watchdog_reset {
            Some(s) => {
                total_unexpected_resets =
                    total_unexpected_resets.saturating_add(s.unexpected_reset_count);
                ReliabilityMonitorEntry::present(
                    ReliabilityMonitor::WatchdogReset,
                    map_wdt(s.verdict),
                    s.feed_interval_ms.p99,
                )
            }
            None => ReliabilityMonitorEntry::absent(ReliabilityMonitor::WatchdogReset),
        };

        let monitors = [e_storage, e_ota, e_wdt];
        let mut active_mask = 0u8;
        let mut healthy = 0u8;
        let mut degraded = 0u8;
        let mut faulted = 0u8;
        let mut score = 1_000u16;
        let mut worst_verdict = ReliabilityVerdict::Healthy;
        let mut worst_detail = 0u32;
        let mut worst_tag = [0u8; 8];

        let mut i = 0;
        while i < RELIABILITY_MONITOR_COUNT {
            let e = monitors[i];
            if e.present {
                active_mask |= e.monitor.bit();
                match e.verdict {
                    ReliabilityVerdict::Healthy => healthy = healthy.saturating_add(1),
                    ReliabilityVerdict::Degraded => {
                        degraded = degraded.saturating_add(1);
                        score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    }
                    ReliabilityVerdict::Faulted => {
                        faulted = faulted.saturating_add(1);
                        score = score.saturating_sub(self.cfg.faulted_penalty_permille);
                    }
                }
                if (e.verdict as u8) > 0
                    && ((e.verdict as u8) > (worst_verdict as u8)
                        || ((e.verdict as u8) == (worst_verdict as u8)
                            && (worst_tag[0] == 0 || e.detail > worst_detail)))
                {
                    worst_verdict = e.verdict;
                    worst_detail = e.detail;
                    worst_tag = e.monitor.tag();
                }
            }
            i += 1;
        }

        let overall = if faulted > 0 {
            ReliabilityVerdict::Faulted
        } else if degraded > 0 {
            ReliabilityVerdict::Degraded
        } else {
            ReliabilityVerdict::Healthy
        };

        ReliabilityReceipt {
            overall,
            active_monitor_mask: active_mask,
            healthy_count: healthy,
            degraded_count: degraded,
            faulted_count: faulted,
            reliability_score_permille: score,
            worst_monitor_tag: worst_tag,
            max_wear_permille,
            total_rollbacks,
            total_unexpected_resets,
            monitors,
        }
    }
}

const fn sanitize_config(mut cfg: ReliabilityConfig) -> ReliabilityConfig {
    if cfg.degraded_penalty_permille > 1_000 {
        cfg.degraded_penalty_permille = 1_000;
    }
    if cfg.faulted_penalty_permille > 1_000 {
        cfg.faulted_penalty_permille = 1_000;
    }
    cfg
}

const fn map_storage(v: StorageHealthVerdict) -> ReliabilityVerdict {
    match v {
        StorageHealthVerdict::Healthy => ReliabilityVerdict::Healthy,
        StorageHealthVerdict::WearWarn => ReliabilityVerdict::Degraded,
        StorageHealthVerdict::Faulted => ReliabilityVerdict::Faulted,
    }
}

const fn map_ota(v: OtaHealthVerdict) -> ReliabilityVerdict {
    match v {
        OtaHealthVerdict::Ready => ReliabilityVerdict::Healthy,
        OtaHealthVerdict::Active => ReliabilityVerdict::Degraded,
        OtaHealthVerdict::Faulted => ReliabilityVerdict::Faulted,
    }
}

const fn map_wdt(v: WatchdogVerdict) -> ReliabilityVerdict {
    match v {
        WatchdogVerdict::Nominal => ReliabilityVerdict::Healthy,
        WatchdogVerdict::NearMiss => ReliabilityVerdict::Degraded,
        WatchdogVerdict::Faulted => ReliabilityVerdict::Faulted,
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`ReliabilityReceipt`] suitable for `/v1/reliability/health` (strictly omitting any `min`
/// keys).
pub fn write_reliability_receipt_json(
    receipt: &ReliabilityReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_monitor\":\"")?;
    w.bytes(receipt.worst_monitor_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"active_monitor_mask\":",
                u32::from(receipt.active_monitor_mask),
            ),
            (b",\"healthy_count\":", u32::from(receipt.healthy_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"faulted_count\":", u32::from(receipt.faulted_count)),
            (
                b",\"reliability_score_permille\":",
                u32::from(receipt.reliability_score_permille),
            ),
            (
                b",\"max_wear_permille\":",
                u32::from(receipt.max_wear_permille),
            ),
            (b",\"total_rollbacks\":", receipt.total_rollbacks),
            (
                b",\"total_unexpected_resets\":",
                receipt.total_unexpected_resets,
            ),
        ],
    )?;
    w.bytes(b",\"monitors\":[")?;
    for (idx, e) in receipt.monitors.iter().enumerate() {
        if idx > 0 {
            w.byte(b',')?;
        }
        w.bytes(b"{\"name\":\"")?;
        w.bytes(e.monitor.as_str().as_bytes())?;
        w.bytes(b"\",\"present\":")?;
        w.bool_lit(e.present)?;
        w.bytes(b",\"verdict\":\"")?;
        w.bytes(e.verdict.as_str().as_bytes())?;
        w.bytes(b"\",\"detail\":")?;
        w.u32(e.detail)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
