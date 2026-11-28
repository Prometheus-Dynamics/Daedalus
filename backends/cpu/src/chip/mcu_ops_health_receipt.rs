//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 4-monitor operations health receipt composer ([`McuOpsHealthReceipt`],
//! [`OpsHealthReceipt`]).
//!
//! Composes optional live snapshots of `calibration_integrity` ([`CalibIntegritySnapshot`]),
//! `network_time_sync` ([`NetworkTimeSyncSnapshot`]), `network_stack` ([`NetworkStackSnapshot`]),
//! and `power_thermal` ([`PowerThermalSnapshot`]) via [`OpsHealthInputs`] into a single
//! deterministic [`OpsHealthReceipt`]:
//! - `overall: OpsHealthVerdict` (`Ready | Degraded | Critical`),
//! - `active_monitor_mask: u8` (`0x0F` when all 4 monitors are supplied),
//! - `ready_count`, `degraded_count`, `critical_count`,
//! - integer `ops_score_permille` (`0..=1000`),
//! - `worst_monitor_tag: [u8; 8]`, `max_throttle_level`, `total_brownouts`,
//!   `total_net_conflicts`,
//! - strictly zero `min` fields, and compact `/v1/ops/health` JSON via
//!   [`write_ops_health_receipt_json`].

use super::mcu_calibration_integrity_monitor::{CalibIntegritySnapshot, CalibIntegrityVerdict};
use super::mcu_network_stack_monitor::{NetStackVerdict, NetworkStackSnapshot};
use super::mcu_network_time_sync_monitor::{NetworkTimeSyncSnapshot, TimeSyncVerdict};
use super::mcu_power_thermal_governor::{PowerThermalSnapshot, PowerThermalVerdict};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of operations monitors composed by [`McuOpsHealthReceipt`] (`4`).
pub const OPS_HEALTH_MONITOR_COUNT: usize = 4;
/// Default `ops_score_permille` penalty per [`OpsHealthVerdict::Degraded`] monitor (`200`).
pub const DEFAULT_OPS_DEGRADED_PENALTY: u16 = 200;
/// Default `ops_score_permille` penalty per [`OpsHealthVerdict::Critical`] monitor (`450`).
pub const DEFAULT_OPS_CRITICAL_PENALTY: u16 = 450;

/// Canonical operations monitor identifier and bit position inside `active_monitor_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum OpsHealthMonitor {
    CalibrationIntegrity = 0,
    NetworkTimeSync = 1,
    NetworkStack = 2,
    PowerThermal = 3,
}

impl OpsHealthMonitor {
    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CalibrationIntegrity => "calib",
            Self::NetworkTimeSync => "timesync",
            Self::NetworkStack => "netstack",
            Self::PowerThermal => "pwrtherm",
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

/// Unified three-level verdict mapped across all 4 operations monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum OpsHealthVerdict {
    #[default]
    Ready = 0,
    Degraded = 1,
    Critical = 2,
}

impl OpsHealthVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Critical => "critical",
        }
    }
}

/// Scoring penalty configuration for [`McuOpsHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpsHealthConfig {
    pub degraded_penalty_permille: u16,
    pub critical_penalty_permille: u16,
}

impl Default for OpsHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl OpsHealthConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_OPS_DEGRADED_PENALTY,
            critical_penalty_permille: DEFAULT_OPS_CRITICAL_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live operations monitor snapshots.
#[derive(Clone, Copy, Debug, Default)]
pub struct OpsHealthInputs<'a> {
    pub calibration_integrity: Option<&'a CalibIntegritySnapshot>,
    pub network_time_sync: Option<&'a NetworkTimeSyncSnapshot>,
    pub network_stack: Option<&'a NetworkStackSnapshot>,
    pub power_thermal: Option<&'a PowerThermalSnapshot>,
}

/// Per-monitor evaluated entry inside [`OpsHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpsMonitorEntry {
    pub present: bool,
    pub monitor: OpsHealthMonitor,
    pub verdict: OpsHealthVerdict,
    /// Primary triage metric (`focal_drift_permille`, `abs_offset_us.p99`, `poll_us.p99`, or
    /// `power_mw`).
    pub detail: u32,
}

impl OpsMonitorEntry {
    const fn absent(monitor: OpsHealthMonitor) -> Self {
        Self {
            present: false,
            monitor,
            verdict: OpsHealthVerdict::Ready,
            detail: 0,
        }
    }

    const fn present(monitor: OpsHealthMonitor, verdict: OpsHealthVerdict, detail: u32) -> Self {
        Self {
            present: true,
            monitor,
            verdict,
            detail,
        }
    }
}

/// Single deterministic operations health receipt composed from up to 4 live monitors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpsHealthReceipt {
    pub overall: OpsHealthVerdict,
    pub active_monitor_mask: u8,
    pub ready_count: u8,
    pub degraded_count: u8,
    pub critical_count: u8,
    pub ops_score_permille: u16,
    pub worst_monitor_tag: [u8; 8],
    pub max_throttle_level: u8,
    pub total_brownouts: u32,
    pub total_net_conflicts: u32,
    pub monitors: [OpsMonitorEntry; OPS_HEALTH_MONITOR_COUNT],
}

impl OpsHealthReceipt {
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
        write_ops_health_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 4-monitor operations health receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuOpsHealthReceipt {
    cfg: OpsHealthConfig,
}

impl Default for McuOpsHealthReceipt {
    fn default() -> Self {
        Self::new(OpsHealthConfig::default())
    }
}

impl McuOpsHealthReceipt {
    pub const fn new(cfg: OpsHealthConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    pub const fn config(&self) -> &OpsHealthConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: OpsHealthConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed operations snapshots into one deterministic
    /// [`OpsHealthReceipt`].
    pub fn compose(&self, inputs: &OpsHealthInputs<'_>) -> OpsHealthReceipt {
        let mut max_throttle_level = 0u8;
        let mut total_brownouts = 0u32;
        let mut total_net_conflicts = 0u32;

        let e_calib = match inputs.calibration_integrity {
            Some(s) => OpsMonitorEntry::present(
                OpsHealthMonitor::CalibrationIntegrity,
                map_calib(s.verdict),
                u32::from(s.focal_drift_permille),
            ),
            None => OpsMonitorEntry::absent(OpsHealthMonitor::CalibrationIntegrity),
        };

        let e_time = match inputs.network_time_sync {
            Some(s) => OpsMonitorEntry::present(
                OpsHealthMonitor::NetworkTimeSync,
                map_time(s.verdict),
                s.abs_offset_us.p99,
            ),
            None => OpsMonitorEntry::absent(OpsHealthMonitor::NetworkTimeSync),
        };

        let e_net = match inputs.network_stack {
            Some(s) => {
                total_net_conflicts = total_net_conflicts.saturating_add(s.lifetime_acd_conflicts);
                OpsMonitorEntry::present(
                    OpsHealthMonitor::NetworkStack,
                    map_net(s.verdict),
                    s.poll_us.p99,
                )
            }
            None => OpsMonitorEntry::absent(OpsHealthMonitor::NetworkStack),
        };

        let e_pwr = match inputs.power_thermal {
            Some(s) => {
                if s.throttle_level > max_throttle_level {
                    max_throttle_level = s.throttle_level;
                }
                total_brownouts = total_brownouts.saturating_add(s.lifetime_brownout_count);
                OpsMonitorEntry::present(
                    OpsHealthMonitor::PowerThermal,
                    map_pwr(s.verdict),
                    s.power_mw,
                )
            }
            None => OpsMonitorEntry::absent(OpsHealthMonitor::PowerThermal),
        };

        let monitors = [e_calib, e_time, e_net, e_pwr];
        let mut active_mask = 0u8;
        let mut ready = 0u8;
        let mut degraded = 0u8;
        let mut critical = 0u8;
        let mut score = 1_000u16;
        let mut worst_verdict = OpsHealthVerdict::Ready;
        let mut worst_detail = 0u32;
        let mut worst_tag = [0u8; 8];

        let mut i = 0;
        while i < OPS_HEALTH_MONITOR_COUNT {
            let e = monitors[i];
            if e.present {
                active_mask |= e.monitor.bit();
                match e.verdict {
                    OpsHealthVerdict::Ready => ready = ready.saturating_add(1),
                    OpsHealthVerdict::Degraded => {
                        degraded = degraded.saturating_add(1);
                        score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    }
                    OpsHealthVerdict::Critical => {
                        critical = critical.saturating_add(1);
                        score = score.saturating_sub(self.cfg.critical_penalty_permille);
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

        let overall = if critical > 0 {
            OpsHealthVerdict::Critical
        } else if degraded > 0 {
            OpsHealthVerdict::Degraded
        } else {
            OpsHealthVerdict::Ready
        };

        OpsHealthReceipt {
            overall,
            active_monitor_mask: active_mask,
            ready_count: ready,
            degraded_count: degraded,
            critical_count: critical,
            ops_score_permille: score,
            worst_monitor_tag: worst_tag,
            max_throttle_level,
            total_brownouts,
            total_net_conflicts,
            monitors,
        }
    }
}

const fn sanitize_config(mut cfg: OpsHealthConfig) -> OpsHealthConfig {
    if cfg.degraded_penalty_permille > 1_000 {
        cfg.degraded_penalty_permille = 1_000;
    }
    if cfg.critical_penalty_permille > 1_000 {
        cfg.critical_penalty_permille = 1_000;
    }
    cfg
}

const fn map_calib(v: CalibIntegrityVerdict) -> OpsHealthVerdict {
    match v {
        CalibIntegrityVerdict::Calibrated => OpsHealthVerdict::Ready,
        CalibIntegrityVerdict::Converging => OpsHealthVerdict::Degraded,
        CalibIntegrityVerdict::DriftAlert => OpsHealthVerdict::Critical,
    }
}

const fn map_time(v: TimeSyncVerdict) -> OpsHealthVerdict {
    match v {
        TimeSyncVerdict::Locked => OpsHealthVerdict::Ready,
        TimeSyncVerdict::Holdover => OpsHealthVerdict::Degraded,
        TimeSyncVerdict::Unlocked => OpsHealthVerdict::Critical,
    }
}

const fn map_net(v: NetStackVerdict) -> OpsHealthVerdict {
    match v {
        NetStackVerdict::Ready => OpsHealthVerdict::Ready,
        NetStackVerdict::Degraded => OpsHealthVerdict::Degraded,
        NetStackVerdict::Faulted => OpsHealthVerdict::Critical,
    }
}

const fn map_pwr(v: PowerThermalVerdict) -> OpsHealthVerdict {
    match v {
        PowerThermalVerdict::Nominal => OpsHealthVerdict::Ready,
        PowerThermalVerdict::Throttled => OpsHealthVerdict::Degraded,
        PowerThermalVerdict::Critical => OpsHealthVerdict::Critical,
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
/// [`OpsHealthReceipt`] suitable for `/v1/ops/health` (strictly omitting any `min` keys).
pub fn write_ops_health_receipt_json(
    receipt: &OpsHealthReceipt,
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
            (b",\"ready_count\":", u32::from(receipt.ready_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"critical_count\":", u32::from(receipt.critical_count)),
            (
                b",\"ops_score_permille\":",
                u32::from(receipt.ops_score_permille),
            ),
            (
                b",\"max_throttle_level\":",
                u32::from(receipt.max_throttle_level),
            ),
            (b",\"total_brownouts\":", receipt.total_brownouts),
            (b",\"total_net_conflicts\":", receipt.total_net_conflicts),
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
