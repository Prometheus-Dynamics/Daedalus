//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! unified MCU multi-subsystem health rollup ([`McuSystemHealthRollup`], [`SystemHealthRollup`]).
//!
//! Composes optional borrowed snapshots from up to 16 independent MCU health monitors
//! (`power`, `peers`, `stages`, `net`, `pacer`, `memory`, `exposure`, `calib`, `serial`, `vision`,
//! `latency`, `cores`, `dma`, `boot`, `optics`, `mode`) via [`SystemHealthInputs`] into a single
//! deterministic [`SystemHealthRollup`]: maps each present subsystem to a unified
//! [`SubsystemVerdict`] (`Ok | Warn | Degraded | Critical`), computes worst-case `overall`,
//! `warn_count`, `degraded_count`, `critical_count`, `active_subsystem_mask` (full 16-bit
//! `0xFFFF`), `worst_subsystem_tag`, and integer `health_score_permille` (`0..=1000`), and exports
//! compact single-call `/v1/health/rollup` JSON via [`write_health_rollup_json`] (strictly
//! omitting any `min` keys).

use super::mcu_boot_loop_guard::{BootLoopAction, BootLoopSnapshot};
use super::mcu_calib_drift::{CalibDriftSnapshot, CalibrationHealth};
use super::mcu_core_balance::{CoreBalanceHealth, CoreBalanceSnapshot};
use super::mcu_dma_contention::{DmaBusHealth, DmaBusSnapshot};
use super::mcu_exposure_telemetry::{ExposureHealth, ExposureTelemetrySnapshot};
use super::mcu_fleet_peers::FleetPeersSnapshot;
use super::mcu_frame_pacer::{FramePacerSnapshot, FramePacingHealth};
use super::mcu_latency_guard::{LatencyGuardSnapshot, LatencySlaVerdict};
use super::mcu_memory_headroom::{MemoryHeadroomSnapshot, MemoryHealth};
use super::mcu_net_health::{NetHealthSnapshot, NetLinkHealth};
use super::mcu_power_rails::PowerRailsSnapshot;
use super::mcu_sensor_mode_gov::{ModeGovernorHealth, SensorModeGovSnapshot};
use super::mcu_serial_tunnel::{SerialTunnelHealth, SerialTunnelSnapshot};
use super::mcu_stage_profiler::{McuPipelineStageProfiler, STAGE_IDX_NONE};
use super::mcu_thermal_optics::{ThermalOpticsHealth, ThermalOpticsSnapshot};
use super::mcu_vision_session::{VisionSessionSnapshot, VisionTrackingHealth};
use super::web_frame::{ByteWriter, WebFrameError};

/// Compact const-generic-free summary of [`super::McuMaxLatencyGuard`] for [`SystemHealthInputs`].
pub type LatencyGuardSummary = LatencyGuardSnapshot;

/// Total number of subsystems supported by [`McuSystemHealthRollup`] (`16`, full `u16` mask).
pub const ROLLUP_SUBSYSTEM_COUNT: usize = 16;
/// Default health-score penalty deducted per [`SubsystemVerdict::Warn`] subsystem (`75` permille).
pub const DEFAULT_WARN_PENALTY_PERMILLE: u16 = 75;
/// Default health-score penalty deducted per [`SubsystemVerdict::Degraded`] subsystem (`200`).
pub const DEFAULT_DEGRADED_PENALTY_PERMILLE: u16 = 200;
/// Default health-score penalty deducted per [`SubsystemVerdict::Critical`] subsystem (`400`).
pub const DEFAULT_CRITICAL_PENALTY_PERMILLE: u16 = 400;

/// Canonical subsystem identifier and bit position inside `active_subsystem_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RollupSubsystem {
    Power = 0,
    FleetPeers = 1,
    StageProfiler = 2,
    NetHealth = 3,
    FramePacer = 4,
    Memory = 5,
    Exposure = 6,
    CalibDrift = 7,
    SerialTunnel = 8,
    Vision = 9,
    LatencyGuard = 10,
    CoreBalance = 11,
    DmaBus = 12,
    BootLoop = 13,
    ThermalOptics = 14,
    SensorModeGov = 15,
}

impl RollupSubsystem {
    /// Decodes a `0..=15` subsystem index into a [`RollupSubsystem`].
    #[inline]
    pub const fn from_index(idx: u8) -> Option<Self> {
        match idx {
            0 => Some(Self::Power),
            1 => Some(Self::FleetPeers),
            2 => Some(Self::StageProfiler),
            3 => Some(Self::NetHealth),
            4 => Some(Self::FramePacer),
            5 => Some(Self::Memory),
            6 => Some(Self::Exposure),
            7 => Some(Self::CalibDrift),
            8 => Some(Self::SerialTunnel),
            9 => Some(Self::Vision),
            10 => Some(Self::LatencyGuard),
            11 => Some(Self::CoreBalance),
            12 => Some(Self::DmaBus),
            13 => Some(Self::BootLoop),
            14 => Some(Self::ThermalOptics),
            15 => Some(Self::SensorModeGov),
            _ => None,
        }
    }
    /// Fixed slot index (`0..ROLLUP_SUBSYSTEM_COUNT`).
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    /// Single-bit mask `(1u16 << self.index())`.
    #[inline]
    pub const fn bit(self) -> u16 {
        1u16 << (self as u8)
    }

    /// Short JSON/metric name for this subsystem.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Power => "power",
            Self::FleetPeers => "peers",
            Self::StageProfiler => "stages",
            Self::NetHealth => "net",
            Self::FramePacer => "pacer",
            Self::Memory => "memory",
            Self::Exposure => "exposure",
            Self::CalibDrift => "calib",
            Self::SerialTunnel => "serial",
            Self::Vision => "vision",
            Self::LatencyGuard => "latency",
            Self::CoreBalance => "cores",
            Self::DmaBus => "dma",
            Self::BootLoop => "boot",
            Self::ThermalOptics => "optics",
            Self::SensorModeGov => "mode",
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

/// Unified four-level health verdict mapped across all MCU monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SubsystemVerdict {
    #[default]
    Ok = 0,
    Warn = 1,
    Degraded = 2,
    Critical = 3,
}

impl SubsystemVerdict {
    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Ok),
            1 => Some(Self::Warn),
            2 => Some(Self::Degraded),
            3 => Some(Self::Critical),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Degraded => "degraded",
            Self::Critical => "critical",
        }
    }
}

/// Scoring penalty configuration for [`McuSystemHealthRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthRollupConfig {
    /// Permille deducted from `1000` per subsystem at [`SubsystemVerdict::Warn`].
    pub warn_penalty_permille: u16,
    /// Permille deducted from `1000` per subsystem at [`SubsystemVerdict::Degraded`].
    pub degraded_penalty_permille: u16,
    /// Permille deducted from `1000` per subsystem at [`SubsystemVerdict::Critical`].
    pub critical_penalty_permille: u16,
    /// Power budget utilization permille (`>=`) raising [`SubsystemVerdict::Warn`] (`850`).
    pub power_warn_budget_permille: u16,
    /// Stage-profiler spike count (`>=`) raising [`SubsystemVerdict::Critical`] (`3`).
    pub stage_critical_spikes: u32,
}

impl Default for HealthRollupConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl HealthRollupConfig {
    pub const fn new() -> Self {
        Self {
            warn_penalty_permille: DEFAULT_WARN_PENALTY_PERMILLE,
            degraded_penalty_permille: DEFAULT_DEGRADED_PENALTY_PERMILLE,
            critical_penalty_permille: DEFAULT_CRITICAL_PENALTY_PERMILLE,
            power_warn_budget_permille: 850,
            stage_critical_spikes: 3,
        }
    }
}

/// Const-generic-free compact summary of [`McuPipelineStageProfiler`] for [`SystemHealthInputs`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageProfilerSummary {
    pub total_frames: u32,
    pub spike_count: u32,
    pub spike_threshold_us: u32,
    pub total_p99_us: u32,
    pub total_max_us: u32,
    pub worst_dominant_stage: [u8; 8],
}

impl StageProfilerSummary {
    /// Extracts a compact [`StageProfilerSummary`] from any [`McuPipelineStageProfiler`].
    pub fn from_profiler<const MAX_STAGES: usize, const OCTAVES: usize>(
        profiler: &McuPipelineStageProfiler<MAX_STAGES, OCTAVES>,
    ) -> Self {
        let total = profiler.total_stats();
        let worst = profiler.worst_frame();
        let dom = if worst.valid && worst.dominant_stage_idx != STAGE_IDX_NONE {
            profiler
                .stage_tag(usize::from(worst.dominant_stage_idx))
                .unwrap_or([0; 8])
        } else {
            [0; 8]
        };
        Self {
            total_frames: profiler.total_frames(),
            spike_count: profiler.spike_count(),
            spike_threshold_us: profiler.spike_threshold_us(),
            total_p99_us: total.p99_us,
            total_max_us: total.max_us,
            worst_dominant_stage: dom,
        }
    }
}

/// Lightweight borrowed collection of optional subsystem health snapshots.
///
/// Any field may be `None` so constrained MCUs only supply the monitors they instantiate.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemHealthInputs<'a> {
    pub power: Option<&'a PowerRailsSnapshot>,
    pub fleet_peers: Option<&'a FleetPeersSnapshot>,
    pub stage_profiler: Option<&'a StageProfilerSummary>,
    pub net_health: Option<&'a NetHealthSnapshot>,
    pub frame_pacer: Option<&'a FramePacerSnapshot>,
    pub memory: Option<&'a MemoryHeadroomSnapshot>,
    pub exposure: Option<&'a ExposureTelemetrySnapshot>,
    pub calib_drift: Option<&'a CalibDriftSnapshot>,
    pub serial_tunnel: Option<&'a SerialTunnelSnapshot>,
    pub vision: Option<&'a VisionSessionSnapshot>,
    pub latency_guard: Option<&'a LatencyGuardSummary>,
    pub core_balance: Option<&'a CoreBalanceSnapshot>,
    pub dma_bus: Option<&'a DmaBusSnapshot>,
    pub boot_loop: Option<&'a BootLoopSnapshot>,
    pub thermal_optics: Option<&'a ThermalOpticsSnapshot>,
    pub sensor_mode_gov: Option<&'a SensorModeGovSnapshot>,
}

/// Per-subsystem evaluated entry inside [`SystemHealthRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubsystemRollupEntry {
    pub present: bool,
    pub subsystem: RollupSubsystem,
    pub verdict: SubsystemVerdict,
    /// Compact primary diagnostic metric for quick triage (e.g. utilization permille, spike count,
    /// drop permille, or on-time permille).
    pub detail: u32,
}

impl SubsystemRollupEntry {
    const fn absent(subsystem: RollupSubsystem) -> Self {
        Self {
            present: false,
            subsystem,
            verdict: SubsystemVerdict::Ok,
            detail: 0,
        }
    }
}

/// Evaluated deterministic multi-subsystem system health rollup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemHealthRollup {
    pub overall: SubsystemVerdict,
    pub health_score_permille: u16,
    pub active_count: u8,
    pub ok_count: u8,
    pub warn_count: u8,
    pub degraded_count: u8,
    pub critical_count: u8,
    pub active_subsystem_mask: u16,
    pub worst_subsystem: Option<RollupSubsystem>,
    pub worst_subsystem_tag: [u8; 8],
    pub subsystems: [SubsystemRollupEntry; ROLLUP_SUBSYSTEM_COUNT],
}

impl SystemHealthRollup {
    /// Returns the evaluated [`SubsystemRollupEntry`] for `subsystem` if it was supplied.
    #[inline]
    pub const fn get(&self, subsystem: RollupSubsystem) -> Option<&SubsystemRollupEntry> {
        let e = &self.subsystems[subsystem.index()];
        if e.present { Some(e) } else { None }
    }

    /// Serializes this rollup into compact `/v1/health/rollup` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_health_rollup_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` evaluator composing optional MCU monitor snapshots into a unified
/// [`SystemHealthRollup`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuSystemHealthRollup {
    cfg: HealthRollupConfig,
}

impl McuSystemHealthRollup {
    /// Creates a rollup evaluator with `cfg`.
    pub const fn new(cfg: HealthRollupConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &HealthRollupConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: HealthRollupConfig) {
        self.cfg = cfg;
    }

    /// Evaluates all supplied optional monitors into a deterministic [`SystemHealthRollup`].
    pub fn evaluate(&self, inputs: &SystemHealthInputs<'_>) -> SystemHealthRollup {
        let mut entries = [
            SubsystemRollupEntry::absent(RollupSubsystem::Power),
            SubsystemRollupEntry::absent(RollupSubsystem::FleetPeers),
            SubsystemRollupEntry::absent(RollupSubsystem::StageProfiler),
            SubsystemRollupEntry::absent(RollupSubsystem::NetHealth),
            SubsystemRollupEntry::absent(RollupSubsystem::FramePacer),
            SubsystemRollupEntry::absent(RollupSubsystem::Memory),
            SubsystemRollupEntry::absent(RollupSubsystem::Exposure),
            SubsystemRollupEntry::absent(RollupSubsystem::CalibDrift),
            SubsystemRollupEntry::absent(RollupSubsystem::SerialTunnel),
            SubsystemRollupEntry::absent(RollupSubsystem::Vision),
            SubsystemRollupEntry::absent(RollupSubsystem::LatencyGuard),
            SubsystemRollupEntry::absent(RollupSubsystem::CoreBalance),
            SubsystemRollupEntry::absent(RollupSubsystem::DmaBus),
            SubsystemRollupEntry::absent(RollupSubsystem::BootLoop),
            SubsystemRollupEntry::absent(RollupSubsystem::ThermalOptics),
            SubsystemRollupEntry::absent(RollupSubsystem::SensorModeGov),
        ];

        if let Some(p) = inputs.power {
            let (v, d) = eval_power(p, self.cfg.power_warn_budget_permille);
            entries[RollupSubsystem::Power.index()] = present_entry(RollupSubsystem::Power, v, d);
        }
        if let Some(f) = inputs.fleet_peers {
            let (v, d) = eval_fleet_peers(f);
            entries[RollupSubsystem::FleetPeers.index()] =
                present_entry(RollupSubsystem::FleetPeers, v, d);
        }
        if let Some(s) = inputs.stage_profiler {
            let (v, d) = eval_stage_profiler(s, self.cfg.stage_critical_spikes);
            entries[RollupSubsystem::StageProfiler.index()] =
                present_entry(RollupSubsystem::StageProfiler, v, d);
        }
        if let Some(n) = inputs.net_health {
            let (v, d) = eval_net_health(n);
            entries[RollupSubsystem::NetHealth.index()] =
                present_entry(RollupSubsystem::NetHealth, v, d);
        }
        if let Some(fp) = inputs.frame_pacer {
            let (v, d) = eval_frame_pacer(fp);
            entries[RollupSubsystem::FramePacer.index()] =
                present_entry(RollupSubsystem::FramePacer, v, d);
        }
        if let Some(m) = inputs.memory {
            let (v, d) = eval_memory(m);
            entries[RollupSubsystem::Memory.index()] = present_entry(RollupSubsystem::Memory, v, d);
        }
        if let Some(e) = inputs.exposure {
            let (v, d) = eval_exposure(e);
            entries[RollupSubsystem::Exposure.index()] =
                present_entry(RollupSubsystem::Exposure, v, d);
        }
        if let Some(c) = inputs.calib_drift {
            let (v, d) = eval_calib_drift(c);
            entries[RollupSubsystem::CalibDrift.index()] =
                present_entry(RollupSubsystem::CalibDrift, v, d);
        }
        if let Some(st) = inputs.serial_tunnel {
            let (v, d) = eval_serial_tunnel(st);
            entries[RollupSubsystem::SerialTunnel.index()] =
                present_entry(RollupSubsystem::SerialTunnel, v, d);
        }
        if let Some(vis) = inputs.vision {
            let (v, d) = eval_vision(vis);
            entries[RollupSubsystem::Vision.index()] = present_entry(RollupSubsystem::Vision, v, d);
        }
        if let Some(lg) = inputs.latency_guard {
            let (v, d) = eval_latency_guard(lg);
            entries[RollupSubsystem::LatencyGuard.index()] =
                present_entry(RollupSubsystem::LatencyGuard, v, d);
        }
        if let Some(cb) = inputs.core_balance {
            let (v, d) = eval_core_balance(cb);
            entries[RollupSubsystem::CoreBalance.index()] =
                present_entry(RollupSubsystem::CoreBalance, v, d);
        }
        if let Some(dma) = inputs.dma_bus {
            let (v, d) = eval_dma_bus(dma);
            entries[RollupSubsystem::DmaBus.index()] = present_entry(RollupSubsystem::DmaBus, v, d);
        }
        if let Some(bl) = inputs.boot_loop {
            let (v, d) = eval_boot_loop(bl);
            entries[RollupSubsystem::BootLoop.index()] =
                present_entry(RollupSubsystem::BootLoop, v, d);
        }
        if let Some(to) = inputs.thermal_optics {
            let (v, d) = eval_thermal_optics(to);
            entries[RollupSubsystem::ThermalOptics.index()] =
                present_entry(RollupSubsystem::ThermalOptics, v, d);
        }
        if let Some(sm) = inputs.sensor_mode_gov {
            let (v, d) = eval_sensor_mode_gov(sm);
            entries[RollupSubsystem::SensorModeGov.index()] =
                present_entry(RollupSubsystem::SensorModeGov, v, d);
        }

        let mut overall = SubsystemVerdict::Ok;
        let mut active_count = 0u8;
        let mut ok_count = 0u8;
        let mut warn_count = 0u8;
        let mut degraded_count = 0u8;
        let mut critical_count = 0u8;
        let mut active_mask = 0u16;
        let mut worst_sub: Option<RollupSubsystem> = None;
        let mut penalty = 0u16;

        for e in &entries {
            if !e.present {
                continue;
            }
            active_count = active_count.saturating_add(1);
            active_mask |= e.subsystem.bit();
            match e.verdict {
                SubsystemVerdict::Ok => ok_count = ok_count.saturating_add(1),
                SubsystemVerdict::Warn => {
                    warn_count = warn_count.saturating_add(1);
                    penalty = penalty.saturating_add(self.cfg.warn_penalty_permille);
                }
                SubsystemVerdict::Degraded => {
                    degraded_count = degraded_count.saturating_add(1);
                    penalty = penalty.saturating_add(self.cfg.degraded_penalty_permille);
                }
                SubsystemVerdict::Critical => {
                    critical_count = critical_count.saturating_add(1);
                    penalty = penalty.saturating_add(self.cfg.critical_penalty_permille);
                }
            }
            if e.verdict > overall {
                overall = e.verdict;
                worst_sub = Some(e.subsystem);
            }
        }

        let worst_tag = match worst_sub {
            Some(sub) => sub.tag(),
            None => [0; 8],
        };

        SystemHealthRollup {
            overall,
            health_score_permille: 1_000u16.saturating_sub(penalty),
            active_count,
            ok_count,
            warn_count,
            degraded_count,
            critical_count,
            active_subsystem_mask: active_mask,
            worst_subsystem: worst_sub,
            worst_subsystem_tag: worst_tag,
            subsystems: entries,
        }
    }

    /// Evaluates `inputs` and serializes the rollup JSON in one call.
    pub fn evaluate_and_write_json(
        &self,
        inputs: &SystemHealthInputs<'_>,
        out: &mut [u8],
    ) -> Result<(SystemHealthRollup, usize), WebFrameError> {
        let rollup = self.evaluate(inputs);
        let written = write_health_rollup_json(&rollup, out)?;
        Ok((rollup, written))
    }
}

#[inline]
const fn present_entry(
    subsystem: RollupSubsystem,
    verdict: SubsystemVerdict,
    detail: u32,
) -> SubsystemRollupEntry {
    SubsystemRollupEntry {
        present: true,
        subsystem,
        verdict,
        detail,
    }
}

const fn eval_power(p: &PowerRailsSnapshot, warn_budget_pm: u16) -> (SubsystemVerdict, u32) {
    let verdict = if p.brownout_imminent || p.budget_utilization_permille >= 1_000 {
        SubsystemVerdict::Critical
    } else if p.faulted_rail_mask != 0 {
        SubsystemVerdict::Degraded
    } else if warn_budget_pm > 0 && p.budget_utilization_permille >= warn_budget_pm {
        SubsystemVerdict::Warn
    } else {
        SubsystemVerdict::Ok
    };
    (verdict, p.budget_utilization_permille as u32)
}

const fn eval_fleet_peers(f: &FleetPeersSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = if f.online_peers > 0 && f.degraded_peers >= f.online_peers {
        SubsystemVerdict::Critical
    } else if f.degraded_peers > 0 || f.dropped_full > 0 {
        SubsystemVerdict::Degraded
    } else if f.online_peers > 0 && f.coordinator_id.is_none() {
        SubsystemVerdict::Warn
    } else {
        SubsystemVerdict::Ok
    };
    (verdict, f.degraded_peers as u32)
}

const fn eval_stage_profiler(
    s: &StageProfilerSummary,
    critical_spikes: u32,
) -> (SubsystemVerdict, u32) {
    let warn_floor = (s.spike_threshold_us / 5).saturating_mul(4);
    let verdict = if (critical_spikes > 0 && s.spike_count >= critical_spikes)
        || (s.spike_threshold_us > 0 && s.total_p99_us > s.spike_threshold_us)
    {
        SubsystemVerdict::Critical
    } else if s.spike_count > 0 {
        SubsystemVerdict::Degraded
    } else if s.spike_threshold_us > 0 && s.total_max_us >= warn_floor {
        SubsystemVerdict::Warn
    } else {
        SubsystemVerdict::Ok
    };
    (verdict, s.spike_count)
}

const fn eval_net_health(n: &NetHealthSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match n.health {
        NetLinkHealth::Nominal => SubsystemVerdict::Ok,
        NetLinkHealth::AcquiringIp => SubsystemVerdict::Warn,
        NetLinkHealth::Degraded | NetLinkHealth::Flapping => SubsystemVerdict::Degraded,
        NetLinkHealth::Down | NetLinkHealth::Faulted => SubsystemVerdict::Critical,
    };
    (verdict, n.traffic.window_drop_permille as u32)
}

const fn eval_frame_pacer(fp: &FramePacerSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match fp.pacing_verdict {
        FramePacingHealth::Locked => SubsystemVerdict::Ok,
        FramePacingHealth::Jittery => SubsystemVerdict::Warn,
        FramePacingHealth::Slipping => SubsystemVerdict::Degraded,
        FramePacingHealth::Stalled => SubsystemVerdict::Critical,
    };
    (verdict, fp.on_time_permille as u32)
}

const fn eval_memory(m: &MemoryHeadroomSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match m.health {
        MemoryHealth::Nominal => SubsystemVerdict::Ok,
        MemoryHealth::Tight => SubsystemVerdict::Warn,
        MemoryHealth::Critical => SubsystemVerdict::Degraded,
        MemoryHealth::Exhausted => SubsystemVerdict::Critical,
    };
    let sram_u = m.sram.window_max_util_permille;
    let psram_u = m.psram.window_max_util_permille;
    let stack_u = m.stack_window_max_util_permille;
    let max_u = if sram_u >= psram_u && sram_u >= stack_u {
        sram_u
    } else if psram_u >= stack_u {
        psram_u
    } else {
        stack_u
    };
    (verdict, max_u as u32)
}

const fn eval_exposure(e: &ExposureTelemetrySnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match e.health {
        ExposureHealth::Nominal => SubsystemVerdict::Ok,
        ExposureHealth::DimHighGain => SubsystemVerdict::Warn,
        ExposureHealth::Clipped | ExposureHealth::BudgetLimited => SubsystemVerdict::Degraded,
        ExposureHealth::Faulted => SubsystemVerdict::Critical,
    };
    (verdict, e.window.budget_exceeded_permille() as u32)
}

const fn eval_calib_drift(c: &CalibDriftSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match c.health {
        CalibrationHealth::Locked => SubsystemVerdict::Ok,
        CalibrationHealth::Drifting | CalibrationHealth::Uncalibrated => SubsystemVerdict::Warn,
        CalibrationHealth::RecalibrateRecommended => SubsystemVerdict::Degraded,
    };
    (verdict, c.drift_permille.max)
}

const fn eval_serial_tunnel(st: &SerialTunnelSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match st.health {
        SerialTunnelHealth::Idle | SerialTunnelHealth::Nominal => SubsystemVerdict::Ok,
        SerialTunnelHealth::Backpressured | SerialTunnelHealth::Noisy => SubsystemVerdict::Degraded,
        SerialTunnelHealth::Stalled => SubsystemVerdict::Critical,
    };
    (verdict, st.error_permille as u32)
}

const fn eval_vision(v: &VisionSessionSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match v.health {
        VisionTrackingHealth::Locked => SubsystemVerdict::Ok,
        VisionTrackingHealth::Searching => SubsystemVerdict::Warn,
        VisionTrackingHealth::Intermittent => SubsystemVerdict::Degraded,
        VisionTrackingHealth::Blind => SubsystemVerdict::Critical,
    };
    (verdict, v.lock_permille as u32)
}

const fn eval_latency_guard(g: &LatencyGuardSummary) -> (SubsystemVerdict, u32) {
    let verdict = match g.verdict {
        LatencySlaVerdict::Compliant => SubsystemVerdict::Ok,
        LatencySlaVerdict::MarginTight => SubsystemVerdict::Warn,
        LatencySlaVerdict::Breached => SubsystemVerdict::Degraded,
        LatencySlaVerdict::ChronicBreach => SubsystemVerdict::Critical,
    };
    (verdict, g.compliance_permille as u32)
}

const fn eval_core_balance(cb: &CoreBalanceSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match cb.health {
        CoreBalanceHealth::Balanced => SubsystemVerdict::Ok,
        CoreBalanceHealth::Skewed => SubsystemVerdict::Warn,
        CoreBalanceHealth::Starved => SubsystemVerdict::Degraded,
        CoreBalanceHealth::Saturated => SubsystemVerdict::Critical,
    };
    (verdict, cb.parallel_efficiency_permille as u32)
}

const fn eval_dma_bus(d: &DmaBusSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match d.health {
        DmaBusHealth::Clear => SubsystemVerdict::Ok,
        DmaBusHealth::Contended => SubsystemVerdict::Warn,
        DmaBusHealth::Saturated => SubsystemVerdict::Degraded,
        DmaBusHealth::Underrun => SubsystemVerdict::Critical,
    };
    (verdict, d.peak_util_permille as u32)
}

const fn eval_boot_loop(b: &BootLoopSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match b.action {
        BootLoopAction::Normal => {
            if b.state.unclean_reset_streak == 0 {
                SubsystemVerdict::Ok
            } else {
                SubsystemVerdict::Warn
            }
        }
        BootLoopAction::SafeMode => SubsystemVerdict::Degraded,
        BootLoopAction::RollbackOta | BootLoopAction::HaltDiagnostic => SubsystemVerdict::Critical,
    };
    (verdict, b.state.unclean_reset_streak)
}

const fn eval_thermal_optics(t: &ThermalOpticsSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match t.health {
        ThermalOpticsHealth::Nominal => SubsystemVerdict::Ok,
        ThermalOpticsHealth::Compensating => SubsystemVerdict::Warn,
        ThermalOpticsHealth::Clamped => SubsystemVerdict::Degraded,
        ThermalOpticsHealth::OutOfRange => SubsystemVerdict::Critical,
    };
    (verdict, t.last.focal_shift_permille.unsigned_abs() as u32)
}

const fn eval_sensor_mode_gov(m: &SensorModeGovSnapshot) -> (SubsystemVerdict, u32) {
    let verdict = match m.health {
        ModeGovernorHealth::Optimal => SubsystemVerdict::Ok,
        ModeGovernorHealth::SteppedDown => SubsystemVerdict::Warn,
        ModeGovernorHealth::ExposureCapped => SubsystemVerdict::Degraded,
        ModeGovernorHealth::ThermalCapped => SubsystemVerdict::Critical,
    };
    (verdict, m.active_mode_idx as u32)
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_tag(w: &mut ByteWriter<'_>, tag: &[u8; 8]) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(b)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`SystemHealthRollup`] suitable for `/v1/health/rollup` (strictly omitting any `min` keys).
pub fn write_health_rollup_json(
    rollup: &SystemHealthRollup,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"overall\":\"")?;
    w.bytes(rollup.overall.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(
        w,
        b",\"health_score_permille\":",
        u32::from(rollup.health_score_permille),
    )?;
    kv_u32(w, b",\"active_count\":", u32::from(rollup.active_count))?;
    kv_u32(w, b",\"ok_count\":", u32::from(rollup.ok_count))?;
    kv_u32(w, b",\"warn_count\":", u32::from(rollup.warn_count))?;
    kv_u32(w, b",\"degraded_count\":", u32::from(rollup.degraded_count))?;
    kv_u32(w, b",\"critical_count\":", u32::from(rollup.critical_count))?;
    kv_u32(
        w,
        b",\"active_subsystem_mask\":",
        u32::from(rollup.active_subsystem_mask),
    )?;
    w.bytes(b",\"worst_subsystem\":\"")?;
    write_tag(w, &rollup.worst_subsystem_tag)?;
    w.bytes(b"\",\"subsystems\":[")?;

    let mut first = true;
    for e in &rollup.subsystems {
        if !e.present {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        kv_u32(w, b"{\"id\":", e.subsystem.index() as u32)?;
        w.bytes(b",\"name\":\"")?;
        w.bytes(e.subsystem.as_str().as_bytes())?;
        w.bytes(b"\",\"verdict\":\"")?;
        w.bytes(e.verdict.as_str().as_bytes())?;
        kv_u32(w, b"\",\"detail\":", e.detail)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
