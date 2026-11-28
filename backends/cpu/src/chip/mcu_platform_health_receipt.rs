//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-monitor hardware-platform health receipt composer ([`McuPlatformHealthReceipt`],
//! [`PlatformHealthReceipt`]).
//!
//! Composes optional live snapshots of `memory_pools` ([`MemoryPoolProfilerSnapshot`]),
//! `isr_latency` ([`IsrLatencySnapshot`]), and `cache_perf` ([`CachePerfSnapshot`]) via
//! [`PlatformHealthInputs`] into a single deterministic [`PlatformHealthReceipt`]:
//! - `overall: PlatformHealthVerdict` (`Healthy | Degraded | Critical`),
//! - `active_monitor_mask: u8` (`0x07` when all 3 monitors are supplied),
//! - `healthy_count`, `degraded_count`, `critical_count`,
//! - integer `platform_score_permille` (`0..=1000`),
//! - `worst_monitor_tag: [u8; 8]`, `worst_stall_p99_us`, `total_alloc_failures`,
//!   `total_isr_overruns`,
//! - strictly zero `min` fields, and compact `/v1/platform/health` JSON via
//!   [`write_platform_health_receipt_json`].

use super::mcu_cache_perf_monitor::{CachePerfSnapshot, CachePerfVerdict};
use super::mcu_isr_latency_monitor::{DEFAULT_ISR_IRQS, IsrLatencySnapshot, IsrVerdict};
use super::mcu_memory_pool_profiler::{
    DEFAULT_MEMORY_POOLS, MemoryPoolProfilerSnapshot, PoolHealthVerdict,
};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of hardware-platform monitors composed by [`McuPlatformHealthReceipt`] (`3`).
pub const PLATFORM_HEALTH_MONITOR_COUNT: usize = 3;
/// Default `platform_score_permille` penalty per [`PlatformHealthVerdict::Degraded`] monitor (`200`).
pub const DEFAULT_PLATFORM_DEGRADED_PENALTY: u16 = 200;
/// Default `platform_score_permille` penalty per [`PlatformHealthVerdict::Critical`] monitor (`450`).
pub const DEFAULT_PLATFORM_CRITICAL_PENALTY: u16 = 450;

/// Canonical hardware-platform monitor identifier and bit position inside `active_monitor_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PlatformHealthMonitor {
    MemoryPools = 0,
    IsrLatency = 1,
    CachePerf = 2,
}

impl PlatformHealthMonitor {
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
            Self::MemoryPools => "memory",
            Self::IsrLatency => "isr",
            Self::CachePerf => "cache",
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

/// Unified three-level verdict mapped across all 3 hardware-platform monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PlatformHealthVerdict {
    #[default]
    Healthy = 0,
    Degraded = 1,
    Critical = 2,
}

impl PlatformHealthVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Critical => "critical",
        }
    }
}

/// Scoring penalty configuration for [`McuPlatformHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlatformHealthConfig {
    pub degraded_penalty_permille: u16,
    pub critical_penalty_permille: u16,
}

impl Default for PlatformHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl PlatformHealthConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_PLATFORM_DEGRADED_PENALTY,
            critical_penalty_permille: DEFAULT_PLATFORM_CRITICAL_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live hardware-platform monitor snapshots.
#[derive(Clone, Copy, Debug)]
pub struct PlatformHealthInputs<
    'a,
    const POOLS: usize = DEFAULT_MEMORY_POOLS,
    const IRQS: usize = DEFAULT_ISR_IRQS,
> {
    pub memory_pools: Option<&'a MemoryPoolProfilerSnapshot<POOLS>>,
    pub isr_latency: Option<&'a IsrLatencySnapshot<IRQS>>,
    pub cache_perf: Option<&'a CachePerfSnapshot>,
}

impl<'a, const POOLS: usize, const IRQS: usize> Default for PlatformHealthInputs<'a, POOLS, IRQS> {
    fn default() -> Self {
        Self {
            memory_pools: None,
            isr_latency: None,
            cache_perf: None,
        }
    }
}

/// Per-monitor evaluated entry inside [`PlatformHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlatformMonitorEntry {
    pub present: bool,
    pub monitor: PlatformHealthMonitor,
    pub verdict: PlatformHealthVerdict,
    /// Primary triage metric (`total_utilization_permille`, `isr_duty_permille`, or max L1
    /// miss-rate permille).
    pub detail: u32,
}

impl PlatformMonitorEntry {
    const fn absent(monitor: PlatformHealthMonitor) -> Self {
        Self {
            present: false,
            monitor,
            verdict: PlatformHealthVerdict::Healthy,
            detail: 0,
        }
    }

    const fn present(
        monitor: PlatformHealthMonitor,
        verdict: PlatformHealthVerdict,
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

/// Deterministic composed 3-monitor hardware-platform health receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlatformHealthReceipt {
    pub overall: PlatformHealthVerdict,
    pub active_monitor_mask: u8,
    pub healthy_count: u8,
    pub degraded_count: u8,
    pub critical_count: u8,
    pub platform_score_permille: u16,
    pub worst_monitor_tag: [u8; 8],
    pub worst_stall_p99_us: u32,
    pub total_alloc_failures: u32,
    pub total_isr_overruns: u32,
    pub monitors: [PlatformMonitorEntry; PLATFORM_HEALTH_MONITOR_COUNT],
}

impl PlatformHealthReceipt {
    #[inline]
    pub const fn monitor(&self, m: PlatformHealthMonitor) -> &PlatformMonitorEntry {
        &self.monitors[m.index()]
    }

    /// Returns `worst_monitor_tag` as a trimmed ASCII string (`"none"` when `overall == Healthy`).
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
        write_platform_health_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 3-monitor hardware-platform health receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPlatformHealthReceipt {
    cfg: PlatformHealthConfig,
}

impl Default for McuPlatformHealthReceipt {
    fn default() -> Self {
        Self::new(PlatformHealthConfig::default())
    }
}

impl McuPlatformHealthReceipt {
    pub const fn new(cfg: PlatformHealthConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    #[inline]
    pub const fn config(&self) -> &PlatformHealthConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: PlatformHealthConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed hardware-platform snapshots into one deterministic
    /// [`PlatformHealthReceipt`].
    pub fn compose<const POOLS: usize, const IRQS: usize>(
        &self,
        inputs: &PlatformHealthInputs<'_, POOLS, IRQS>,
    ) -> PlatformHealthReceipt {
        let mut worst_stall_p99_us = 0u32;
        let mut total_alloc_failures = 0u32;
        let mut total_isr_overruns = 0u32;

        let e_mem = match inputs.memory_pools {
            Some(s) => {
                total_alloc_failures = total_alloc_failures.saturating_add(s.total_alloc_failures);
                PlatformMonitorEntry::present(
                    PlatformHealthMonitor::MemoryPools,
                    map_pool(s.verdict),
                    u32::from(s.total_utilization_permille),
                )
            }
            None => PlatformMonitorEntry::absent(PlatformHealthMonitor::MemoryPools),
        };

        let e_isr = match inputs.isr_latency {
            Some(s) => {
                if s.worst_p99_us > worst_stall_p99_us {
                    worst_stall_p99_us = s.worst_p99_us;
                }
                total_isr_overruns = total_isr_overruns.saturating_add(s.total_overruns);
                PlatformMonitorEntry::present(
                    PlatformHealthMonitor::IsrLatency,
                    map_isr(s.verdict),
                    u32::from(s.isr_duty_permille),
                )
            }
            None => PlatformMonitorEntry::absent(PlatformHealthMonitor::IsrLatency),
        };

        let e_cache = match inputs.cache_perf {
            Some(s) => {
                if s.sync_stall_us.p99 > worst_stall_p99_us {
                    worst_stall_p99_us = s.sync_stall_us.p99;
                }
                let max_miss = if s.l1i_miss_rate_permille >= s.l1d_miss_rate_permille {
                    s.l1i_miss_rate_permille
                } else {
                    s.l1d_miss_rate_permille
                };
                PlatformMonitorEntry::present(
                    PlatformHealthMonitor::CachePerf,
                    map_cache(s.verdict),
                    u32::from(max_miss),
                )
            }
            None => PlatformMonitorEntry::absent(PlatformHealthMonitor::CachePerf),
        };

        let monitors = [e_mem, e_isr, e_cache];
        let mut active_monitor_mask = 0u8;
        let (mut healthy_count, mut degraded_count, mut critical_count) = (0u8, 0u8, 0u8);
        let mut overall = PlatformHealthVerdict::Healthy;
        let mut score = 1_000u16;

        for entry in &monitors {
            if !entry.present {
                continue;
            }
            active_monitor_mask |= entry.monitor.bit();
            match entry.verdict {
                PlatformHealthVerdict::Healthy => healthy_count = healthy_count.saturating_add(1),
                PlatformHealthVerdict::Degraded => {
                    degraded_count = degraded_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    if overall < PlatformHealthVerdict::Degraded {
                        overall = PlatformHealthVerdict::Degraded;
                    }
                }
                PlatformHealthVerdict::Critical => {
                    critical_count = critical_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.critical_penalty_permille);
                    overall = PlatformHealthVerdict::Critical;
                }
            }
        }

        let mut worst_monitor_tag = [0u8; 8];
        if overall != PlatformHealthVerdict::Healthy {
            for entry in &monitors {
                if entry.present && entry.verdict == overall {
                    worst_monitor_tag = entry.monitor.tag();
                    break;
                }
            }
        }

        PlatformHealthReceipt {
            overall,
            active_monitor_mask,
            healthy_count,
            degraded_count,
            critical_count,
            platform_score_permille: score,
            worst_monitor_tag,
            worst_stall_p99_us,
            total_alloc_failures,
            total_isr_overruns,
            monitors,
        }
    }

    /// Composes and directly serializes `/v1/platform/health` JSON without `core::fmt`.
    #[inline]
    pub fn write_json<const POOLS: usize, const IRQS: usize>(
        &self,
        inputs: &PlatformHealthInputs<'_, POOLS, IRQS>,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        let receipt = self.compose(inputs);
        write_platform_health_receipt_json(&receipt, out)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: PlatformHealthConfig) -> PlatformHealthConfig {
    cfg.degraded_penalty_permille = clamp_pm(cfg.degraded_penalty_permille);
    cfg.critical_penalty_permille = clamp_pm(cfg.critical_penalty_permille);
    cfg
}

const fn map_pool(v: PoolHealthVerdict) -> PlatformHealthVerdict {
    match v {
        PoolHealthVerdict::Healthy => PlatformHealthVerdict::Healthy,
        PoolHealthVerdict::Fragmented => PlatformHealthVerdict::Degraded,
        PoolHealthVerdict::Exhausted => PlatformHealthVerdict::Critical,
    }
}

const fn map_isr(v: IsrVerdict) -> PlatformHealthVerdict {
    match v {
        IsrVerdict::Quiet => PlatformHealthVerdict::Healthy,
        IsrVerdict::Busy => PlatformHealthVerdict::Degraded,
        IsrVerdict::Storm => PlatformHealthVerdict::Critical,
    }
}

const fn map_cache(v: CachePerfVerdict) -> PlatformHealthVerdict {
    match v {
        CachePerfVerdict::Warm => PlatformHealthVerdict::Healthy,
        CachePerfVerdict::Thrashing => PlatformHealthVerdict::Degraded,
        CachePerfVerdict::Saturated => PlatformHealthVerdict::Critical,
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
    e: &PlatformMonitorEntry,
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
/// [`PlatformHealthReceipt`] suitable for `/v1/platform/health` (strictly omitting any `min`
/// keys).
pub fn write_platform_health_receipt_json(
    receipt: &PlatformHealthReceipt,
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
            (b",\"critical_count\":", u32::from(receipt.critical_count)),
            (
                b",\"platform_score_permille\":",
                u32::from(receipt.platform_score_permille),
            ),
            (b",\"worst_stall_p99_us\":", receipt.worst_stall_p99_us),
            (b",\"total_alloc_failures\":", receipt.total_alloc_failures),
            (b",\"total_isr_overruns\":", receipt.total_isr_overruns),
        ],
    )?;

    w.bytes(b",\"monitors\":{")?;
    let keys: [&[u8]; PLATFORM_HEALTH_MONITOR_COUNT] =
        [b"\"memory\":", b",\"isr\":", b",\"cache\":"];
    for (k, e) in keys.iter().zip(receipt.monitors.iter()) {
        w.bytes(k)?;
        write_monitor_entry(w, e)?;
    }
    w.bytes(b"}}")?;
    Ok(writer.len())
}
