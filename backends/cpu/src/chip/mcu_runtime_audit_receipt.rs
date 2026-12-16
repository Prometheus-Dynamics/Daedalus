//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 4-monitor runtime audit receipt composer ([`McuRuntimeAuditReceipt`],
//! [`RuntimeAuditReceipt`]).
//!
//! Composes optional live snapshots of `stream_encoder` ([`StreamEncoderHealthSnapshot`]),
//! `sensor_clock` ([`SensorClockSnapshot`]), `discovery_schedule`
//! ([`DiscoveryScheduleSnapshot`]), and `tunnel_throughput` ([`TunnelThroughputSnapshot`]) via
//! [`RuntimeAuditInputs`] into a single deterministic [`RuntimeAuditReceipt`]:
//! - `overall: RuntimeAuditVerdict` (`Clean | Degraded | Faulted`),
//! - `active_monitor_mask: u8` (`0x0F` when all 4 monitors are supplied),
//! - `clean_count`, `degraded_count`, `faulted_count`,
//! - integer `runtime_score_permille` (`0..=1000`),
//! - `worst_monitor_tag: [u8; 8]`, `worst_p99_us`, `total_crc_errors`, `total_frame_gaps`,
//! - strictly zero `min` fields, and compact `/v1/runtime/audit` JSON via
//!   [`write_runtime_audit_receipt_json`].

use super::mcu_discovery_schedule_monitor::{
    DEFAULT_DISCOVERY_TIERS, DiscoveryScheduleSnapshot, DiscoveryScheduleVerdict,
};
use super::mcu_sensor_clock_monitor::{ClockVerdict, SensorClockSnapshot};
use super::mcu_stream_encoder_monitor::{
    DEFAULT_ENCODER_STREAMS, EncoderVerdict, StreamEncoderHealthSnapshot,
};
use super::mcu_tunnel_throughput_monitor::{TunnelThroughputSnapshot, TunnelVerdict};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of runtime monitors composed by [`McuRuntimeAuditReceipt`] (`4`).
pub const RUNTIME_AUDIT_MONITOR_COUNT: usize = 4;
/// Default `runtime_score_permille` penalty per [`RuntimeAuditVerdict::Degraded`] monitor (`150`).
pub const DEFAULT_RUNTIME_DEGRADED_PENALTY: u16 = 150;
/// Default `runtime_score_permille` penalty per [`RuntimeAuditVerdict::Faulted`] monitor (`400`).
pub const DEFAULT_RUNTIME_FAULTED_PENALTY: u16 = 400;

/// Canonical runtime audit monitor identifier and bit position inside `active_monitor_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RuntimeAuditMonitor {
    StreamEncoder = 0,
    SensorClock = 1,
    DiscoverySchedule = 2,
    TunnelThroughput = 3,
}

impl RuntimeAuditMonitor {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StreamEncoder => "encoder",
            Self::SensorClock => "clock",
            Self::DiscoverySchedule => "discover",
            Self::TunnelThroughput => "tunnel",
        }
    }

    /// Fixed 8-byte NUL-padded ASCII tag matching [`Self::as_str`].
    #[inline]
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

/// Unified three-level verdict mapped across all 4 runtime monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RuntimeAuditVerdict {
    #[default]
    Clean = 0,
    Degraded = 1,
    Faulted = 2,
}

impl RuntimeAuditVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

/// Scoring penalty configuration for [`McuRuntimeAuditReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeAuditConfig {
    pub degraded_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for RuntimeAuditConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeAuditConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_RUNTIME_DEGRADED_PENALTY,
            faulted_penalty_permille: DEFAULT_RUNTIME_FAULTED_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live runtime monitor snapshots.
#[derive(Clone, Copy, Debug)]
pub struct RuntimeAuditInputs<
    'a,
    const STREAMS: usize = DEFAULT_ENCODER_STREAMS,
    const TIERS: usize = DEFAULT_DISCOVERY_TIERS,
> {
    pub stream_encoder: Option<&'a StreamEncoderHealthSnapshot<STREAMS>>,
    pub sensor_clock: Option<&'a SensorClockSnapshot>,
    pub discovery_schedule: Option<&'a DiscoveryScheduleSnapshot<TIERS>>,
    pub tunnel_throughput: Option<&'a TunnelThroughputSnapshot>,
}

impl<'a, const STREAMS: usize, const TIERS: usize> Default
    for RuntimeAuditInputs<'a, STREAMS, TIERS>
{
    fn default() -> Self {
        Self {
            stream_encoder: None,
            sensor_clock: None,
            discovery_schedule: None,
            tunnel_throughput: None,
        }
    }
}

/// Per-monitor evaluated entry inside [`RuntimeAuditReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeAuditMonitorEntry {
    pub present: bool,
    pub monitor: RuntimeAuditMonitor,
    pub verdict: RuntimeAuditVerdict,
    /// Primary triage metric (`encode_us.p99`, `|period_drift_ppm|`, `tier_skew_x100`, or
    /// `crc_err_rate_permille`).
    pub detail: u32,
}

impl RuntimeAuditMonitorEntry {
    const fn absent(monitor: RuntimeAuditMonitor) -> Self {
        Self {
            present: false,
            monitor,
            verdict: RuntimeAuditVerdict::Clean,
            detail: 0,
        }
    }

    const fn present(
        monitor: RuntimeAuditMonitor,
        verdict: RuntimeAuditVerdict,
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

/// Deterministic composed 4-monitor runtime audit receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeAuditReceipt {
    pub overall: RuntimeAuditVerdict,
    pub active_monitor_mask: u8,
    pub clean_count: u8,
    pub degraded_count: u8,
    pub faulted_count: u8,
    pub runtime_score_permille: u16,
    pub worst_monitor_tag: [u8; 8],
    pub worst_p99_us: u32,
    pub total_crc_errors: u32,
    pub total_frame_gaps: u32,
    pub monitors: [RuntimeAuditMonitorEntry; RUNTIME_AUDIT_MONITOR_COUNT],
}

impl RuntimeAuditReceipt {
    #[inline]
    pub const fn monitor(&self, m: RuntimeAuditMonitor) -> &RuntimeAuditMonitorEntry {
        &self.monitors[m.index()]
    }

    /// Returns `worst_monitor_tag` as a trimmed ASCII string (`"none"` when `overall == Clean`).
    #[inline]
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

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_runtime_audit_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 4-monitor runtime audit receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuRuntimeAuditReceipt {
    cfg: RuntimeAuditConfig,
}

impl Default for McuRuntimeAuditReceipt {
    fn default() -> Self {
        Self::new(RuntimeAuditConfig::default())
    }
}

impl McuRuntimeAuditReceipt {
    pub const fn new(cfg: RuntimeAuditConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    #[inline]
    pub const fn config(&self) -> &RuntimeAuditConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: RuntimeAuditConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed monitor snapshots into one deterministic
    /// [`RuntimeAuditReceipt`].
    pub fn compose<const STREAMS: usize, const TIERS: usize>(
        &self,
        inputs: &RuntimeAuditInputs<'_, STREAMS, TIERS>,
    ) -> RuntimeAuditReceipt {
        let mut worst_p99_us = 0u32;
        let mut total_crc_errors = 0u32;
        let mut total_frame_gaps = 0u32;

        let e_enc = match inputs.stream_encoder {
            Some(s) => {
                if s.encode_us.p99 > worst_p99_us {
                    worst_p99_us = s.encode_us.p99;
                }
                RuntimeAuditMonitorEntry::present(
                    RuntimeAuditMonitor::StreamEncoder,
                    map_encoder(s.verdict),
                    s.encode_us.p99,
                )
            }
            None => RuntimeAuditMonitorEntry::absent(RuntimeAuditMonitor::StreamEncoder),
        };

        let e_clk = match inputs.sensor_clock {
            Some(s) => {
                if s.abs_error_us.p99 > worst_p99_us {
                    worst_p99_us = s.abs_error_us.p99;
                }
                total_frame_gaps = total_frame_gaps.saturating_add(s.frame_gap_count);
                RuntimeAuditMonitorEntry::present(
                    RuntimeAuditMonitor::SensorClock,
                    map_clock(s.verdict),
                    s.period_drift_ppm.unsigned_abs(),
                )
            }
            None => RuntimeAuditMonitorEntry::absent(RuntimeAuditMonitor::SensorClock),
        };

        let e_disc = match inputs.discovery_schedule {
            Some(s) => {
                if s.worst_p99_us > worst_p99_us {
                    worst_p99_us = s.worst_p99_us;
                }
                RuntimeAuditMonitorEntry::present(
                    RuntimeAuditMonitor::DiscoverySchedule,
                    map_discovery(s.verdict),
                    s.tier_skew_x100,
                )
            }
            None => RuntimeAuditMonitorEntry::absent(RuntimeAuditMonitor::DiscoverySchedule),
        };

        let e_tun = match inputs.tunnel_throughput {
            Some(s) => {
                if s.service_us.p99 > worst_p99_us {
                    worst_p99_us = s.service_us.p99;
                }
                total_crc_errors = total_crc_errors.saturating_add(s.crc_err_count);
                RuntimeAuditMonitorEntry::present(
                    RuntimeAuditMonitor::TunnelThroughput,
                    map_tunnel(s.verdict),
                    u32::from(s.crc_err_rate_permille),
                )
            }
            None => RuntimeAuditMonitorEntry::absent(RuntimeAuditMonitor::TunnelThroughput),
        };

        let monitors = [e_enc, e_clk, e_disc, e_tun];
        let mut active_monitor_mask = 0u8;
        let (mut clean_count, mut degraded_count, mut faulted_count) = (0u8, 0u8, 0u8);
        let mut overall = RuntimeAuditVerdict::Clean;
        let mut score = 1_000u16;

        for entry in &monitors {
            if !entry.present {
                continue;
            }
            active_monitor_mask |= entry.monitor.bit();
            match entry.verdict {
                RuntimeAuditVerdict::Clean => clean_count = clean_count.saturating_add(1),
                RuntimeAuditVerdict::Degraded => {
                    degraded_count = degraded_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    if overall < RuntimeAuditVerdict::Degraded {
                        overall = RuntimeAuditVerdict::Degraded;
                    }
                }
                RuntimeAuditVerdict::Faulted => {
                    faulted_count = faulted_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.faulted_penalty_permille);
                    overall = RuntimeAuditVerdict::Faulted;
                }
            }
        }

        let mut worst_monitor_tag = [0u8; 8];
        if overall != RuntimeAuditVerdict::Clean {
            for entry in &monitors {
                if entry.present && entry.verdict == overall {
                    worst_monitor_tag = entry.monitor.tag();
                    break;
                }
            }
        }

        RuntimeAuditReceipt {
            overall,
            active_monitor_mask,
            clean_count,
            degraded_count,
            faulted_count,
            runtime_score_permille: score,
            worst_monitor_tag,
            worst_p99_us,
            total_crc_errors,
            total_frame_gaps,
            monitors,
        }
    }

    /// Composes and directly serializes `/v1/runtime/audit` JSON without `core::fmt`.
    #[inline]
    pub fn write_json<const STREAMS: usize, const TIERS: usize>(
        &self,
        inputs: &RuntimeAuditInputs<'_, STREAMS, TIERS>,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        let receipt = self.compose(inputs);
        write_runtime_audit_receipt_json(&receipt, out)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: RuntimeAuditConfig) -> RuntimeAuditConfig {
    cfg.degraded_penalty_permille = clamp_pm(cfg.degraded_penalty_permille);
    cfg.faulted_penalty_permille = clamp_pm(cfg.faulted_penalty_permille);
    cfg
}

const fn map_encoder(v: EncoderVerdict) -> RuntimeAuditVerdict {
    match v {
        EncoderVerdict::Nominal => RuntimeAuditVerdict::Clean,
        EncoderVerdict::Backpressure => RuntimeAuditVerdict::Degraded,
        EncoderVerdict::Saturated => RuntimeAuditVerdict::Faulted,
    }
}

const fn map_clock(v: ClockVerdict) -> RuntimeAuditVerdict {
    match v {
        ClockVerdict::Locked => RuntimeAuditVerdict::Clean,
        ClockVerdict::Drifting => RuntimeAuditVerdict::Degraded,
        ClockVerdict::Unstable => RuntimeAuditVerdict::Faulted,
    }
}

const fn map_discovery(v: DiscoveryScheduleVerdict) -> RuntimeAuditVerdict {
    match v {
        DiscoveryScheduleVerdict::Balanced => RuntimeAuditVerdict::Clean,
        DiscoveryScheduleVerdict::Skewed => RuntimeAuditVerdict::Degraded,
        DiscoveryScheduleVerdict::Overloaded => RuntimeAuditVerdict::Faulted,
    }
}

const fn map_tunnel(v: TunnelVerdict) -> RuntimeAuditVerdict {
    match v {
        TunnelVerdict::Clean => RuntimeAuditVerdict::Clean,
        TunnelVerdict::Contended => RuntimeAuditVerdict::Degraded,
        TunnelVerdict::Lossy => RuntimeAuditVerdict::Faulted,
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_monitor_entry(
    w: &mut ByteWriter<'_>,
    e: &RuntimeAuditMonitorEntry,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"present\":")?;
    w.bool_lit(e.present)?;
    w.bytes(b",\"verdict\":\"")?;
    w.bytes(e.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"detail\":")?;
    w.u32(e.detail)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`RuntimeAuditReceipt`] suitable for `/v1/runtime/audit` (strictly omitting any `min` keys).
pub fn write_runtime_audit_receipt_json(
    receipt: &RuntimeAuditReceipt,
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
            (b",\"clean_count\":", u32::from(receipt.clean_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"faulted_count\":", u32::from(receipt.faulted_count)),
            (
                b",\"runtime_score_permille\":",
                u32::from(receipt.runtime_score_permille),
            ),
            (b",\"worst_p99_us\":", receipt.worst_p99_us),
            (b",\"total_crc_errors\":", receipt.total_crc_errors),
            (b",\"total_frame_gaps\":", receipt.total_frame_gaps),
        ],
    )?;

    w.bytes(b",\"monitors\":{")?;
    let keys: [&[u8]; RUNTIME_AUDIT_MONITOR_COUNT] = [
        b"\"encoder\":",
        b",\"clock\":",
        b",\"discover\":",
        b",\"tunnel\":",
    ];
    for (k, e) in keys.iter().zip(receipt.monitors.iter()) {
        w.bytes(k)?;
        write_monitor_entry(w, e)?;
    }
    w.bytes(b"}}")?;
    Ok(writer.len())
}
