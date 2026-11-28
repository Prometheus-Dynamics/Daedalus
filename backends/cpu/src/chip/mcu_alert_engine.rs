//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` fail-loud
//! severity & alert aggregator ([`McuDiagnosticAlertEngine`], [`evaluate_diagnostics_bundle`],
//! [`write_alerts_json`]).
//!
//! Consumes [`McuDiagnosticsBundle`] and produces a deterministic, highest-severity-first
//! (`Fatal > Critical > Warning > Info`) prioritized root-cause alert list (`AlertSummary`),
//! aggregate `alert_bitmask`, `highest_severity`, `truncated_count`, `healthy_for_production`,
//! and compact zero-`core::fmt` JSON (strictly omitting any `min` keys) so MCU HUDs and web UI
//! banners can surface actionable faults in one call.

use super::mcu_camera_fault::CameraFaultState;
use super::mcu_fleet_clock::ClockLockState;
use super::mcu_frame_budget_governor::BudgetPressure;
use super::mcu_ota_rollout::OtaRolloutState;
use super::mcu_stream_rate::CongestionState;
use super::mcu_telemetry_bundle::McuDiagnosticsBundle;
use super::mcu_thermal_power::ThermalZone;
use super::mcu_watchdog::WatchdogAction;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of prioritized active alerts retained in [`AlertSummary`].
pub const DEFAULT_MAX_ALERTS: usize = 8;

const MAX_CANDIDATE_ALERTS: usize = 12;

/// Severity level ordered from lowest (`Info`) to highest (`Fatal`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AlertSeverity {
    Info = 0,
    Warning = 1,
    Critical = 2,
    Fatal = 3,
}

impl AlertSeverity {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Critical => "critical",
            Self::Fatal => "fatal",
        }
    }

    /// Returns `true` for `Critical` or `Fatal` alerts (blocks `healthy_for_production`).
    #[inline]
    pub const fn is_severe(self) -> bool {
        matches!(self, Self::Critical | Self::Fatal)
    }
}

/// Originating MCU diagnostic subsystem for an [`ActiveAlert`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AlertSubsystem {
    #[default]
    Camera = 0,
    Watchdog = 1,
    Thermal = 2,
    Ota = 3,
    FrameBudget = 4,
    Clock = 5,
    Stream = 6,
    Nvram = 7,
    Awb = 8,
    Calib = 9,
}

impl AlertSubsystem {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Camera => "camera",
            Self::Watchdog => "watchdog",
            Self::Thermal => "thermal",
            Self::Ota => "ota",
            Self::FrameBudget => "frame_budget",
            Self::Clock => "clock",
            Self::Stream => "stream",
            Self::Nvram => "nvram",
            Self::Awb => "awb",
            Self::Calib => "calib",
        }
    }
}

/// Deterministic alert code (each variant maps to bit `1u32 << (code as u8)` in `alert_bitmask`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AlertCode {
    #[default]
    WatchdogStarved = 0,
    CameraLatchedFault = 1,
    OtaRollbackRequired = 2,
    ThermalCritical = 3,
    CameraFaultActive = 4,
    FrameBudgetOverrun = 5,
    WatchdogWarn = 6,
    ThermalHot = 7,
    ClockUnlocked = 8,
    StreamCongested = 9,
    NvramCorruptDetected = 10,
    AwbUnsettled = 11,
}

impl AlertCode {
    /// Unique bitmask position (`1u32 << (self as u8)`) for `alert_bitmask` and `suppressed_mask`.
    #[inline]
    pub const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }

    #[inline]
    pub const fn subsystem(self) -> AlertSubsystem {
        match self {
            Self::WatchdogStarved | Self::WatchdogWarn => AlertSubsystem::Watchdog,
            Self::CameraLatchedFault | Self::CameraFaultActive => AlertSubsystem::Camera,
            Self::OtaRollbackRequired => AlertSubsystem::Ota,
            Self::ThermalCritical | Self::ThermalHot => AlertSubsystem::Thermal,
            Self::FrameBudgetOverrun => AlertSubsystem::FrameBudget,
            Self::ClockUnlocked => AlertSubsystem::Clock,
            Self::StreamCongested => AlertSubsystem::Stream,
            Self::NvramCorruptDetected => AlertSubsystem::Nvram,
            Self::AwbUnsettled => AlertSubsystem::Awb,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WatchdogStarved => "watchdog_starved",
            Self::CameraLatchedFault => "camera_latched_fault",
            Self::OtaRollbackRequired => "ota_rollback_required",
            Self::ThermalCritical => "thermal_critical",
            Self::CameraFaultActive => "camera_fault_active",
            Self::FrameBudgetOverrun => "frame_budget_overrun",
            Self::WatchdogWarn => "watchdog_warn",
            Self::ThermalHot => "thermal_hot",
            Self::ClockUnlocked => "clock_unlocked",
            Self::StreamCongested => "stream_congested",
            Self::NvramCorruptDetected => "nvram_corrupt_detected",
            Self::AwbUnsettled => "awb_unsettled",
        }
    }
}

/// Pure-integer policy toggles governing [`evaluate_diagnostics_bundle`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlertPolicyConfig {
    /// Emit `ClockUnlocked` warning when fleet clock is `Unlocked`.
    pub warn_on_clock_unlocked: bool,
    /// Emit `ClockUnlocked` warning when fleet clock is coasting in `Holdover`.
    pub warn_on_clock_holdover: bool,
    /// Emit `StreamCongested` on `Backpressure` as well as `Shedding` (`false` = `Shedding` only).
    pub warn_on_stream_backpressure: bool,
    /// Emit `NvramCorruptDetected` warning when `corrupt_discarded > 0`.
    pub report_nvram_corrupt: bool,
    /// Emit `AwbUnsettled` info alert when AWB has not settled or is held dark.
    pub report_awb_unsettled: bool,
    /// Classify `FrameBudgetOverrun` as `Critical` (`false` downgrades to `Warning`).
    pub overrun_is_critical: bool,
    /// Optional caller-selected bitmask of `AlertCode::bit()` to suppress non-fatal alerts.
    /// (`Fatal` alerts are never silenced by suppression.)
    pub suppressed_mask: u32,
}

impl Default for AlertPolicyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl AlertPolicyConfig {
    /// Creates the default fail-loud production alert policy (`const fn`).
    pub const fn new() -> Self {
        Self {
            warn_on_clock_unlocked: true,
            warn_on_clock_holdover: true,
            warn_on_stream_backpressure: true,
            report_nvram_corrupt: true,
            report_awb_unsettled: true,
            overrun_is_critical: true,
            suppressed_mask: 0,
        }
    }
}

/// One active prioritized diagnostic alert.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ActiveAlert {
    pub code: AlertCode,
    pub severity: AlertSeverity,
    pub subsystem: AlertSubsystem,
    pub value_u32: u32,
}

impl ActiveAlert {
    /// Empty placeholder occupying unused tail slots `alert_count..MAX_ALERTS`.
    pub const EMPTY: Self = Self {
        code: AlertCode::AwbUnsettled,
        severity: AlertSeverity::Info,
        subsystem: AlertSubsystem::Awb,
        value_u32: 0,
    };

    #[inline]
    pub const fn new(code: AlertCode, severity: AlertSeverity, value_u32: u32) -> Self {
        Self {
            code,
            severity,
            subsystem: code.subsystem(),
            value_u32,
        }
    }
}

/// Prioritized alert summary returned by [`evaluate_diagnostics_bundle`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlertSummary<const MAX_ALERTS: usize = DEFAULT_MAX_ALERTS> {
    pub alerts: [ActiveAlert; MAX_ALERTS],
    pub highest_severity: Option<AlertSeverity>,
    pub alert_bitmask: u32,
    pub alert_count: u8,
    pub truncated_count: u8,
    pub healthy_for_production: bool,
}

impl<const MAX_ALERTS: usize> Default for AlertSummary<MAX_ALERTS> {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl<const MAX_ALERTS: usize> AlertSummary<MAX_ALERTS> {
    /// Clean healthy summary with zero active alerts (`const fn`).
    pub const EMPTY: Self = Self {
        alerts: [ActiveAlert::EMPTY; MAX_ALERTS],
        highest_severity: None,
        alert_bitmask: 0,
        alert_count: 0,
        truncated_count: 0,
        healthy_for_production: true,
    };

    /// Slice of populated active alerts sorted highest-severity-first (`len == alert_count`).
    #[inline]
    pub fn active_alerts(&self) -> &[ActiveAlert] {
        let n = (self.alert_count as usize).min(MAX_ALERTS);
        &self.alerts[..n]
    }
}

#[inline]
const fn alert_ranks_before(a: &ActiveAlert, b: &ActiveAlert) -> bool {
    let sa = a.severity as u8;
    let sb = b.severity as u8;
    if sa != sb {
        sa > sb
    } else {
        (a.code as u8) < (b.code as u8)
    }
}

struct CandidateList {
    buf: [ActiveAlert; MAX_CANDIDATE_ALERTS],
    len: usize,
    mask: u32,
    suppressed: u32,
}

impl CandidateList {
    const fn new(suppressed: u32) -> Self {
        Self {
            buf: [ActiveAlert::EMPTY; MAX_CANDIDATE_ALERTS],
            len: 0,
            mask: 0,
            suppressed,
        }
    }

    fn push(&mut self, code: AlertCode, severity: AlertSeverity, value_u32: u32) {
        let bit = code.bit();
        if !matches!(severity, AlertSeverity::Fatal) && (self.suppressed & bit) != 0 {
            return;
        }
        if (self.mask & bit) != 0 || self.len >= MAX_CANDIDATE_ALERTS {
            return;
        }
        self.mask |= bit;
        self.buf[self.len] = ActiveAlert::new(code, severity, value_u32);
        self.len += 1;
    }

    fn sort_prioritized(&mut self) {
        let mut i = 1;
        while i < self.len {
            let item = self.buf[i];
            let mut j = i;
            while j > 0 && alert_ranks_before(&item, &self.buf[j - 1]) {
                self.buf[j] = self.buf[j - 1];
                j -= 1;
            }
            self.buf[j] = item;
            i += 1;
        }
    }
}

/// Evaluates `bundle` under `cfg` and returns a deterministically sorted, highest-severity-first
/// [`AlertSummary`] with zero heap allocation, zero float, and zero `div64`.
pub fn evaluate_diagnostics_bundle<const MAX_ALERTS: usize>(
    bundle: &McuDiagnosticsBundle<'_>,
    cfg: AlertPolicyConfig,
) -> AlertSummary<MAX_ALERTS> {
    let mut list = CandidateList::new(cfg.suppressed_mask);

    if let Some(w) = bundle.watchdog {
        match w.decision.action {
            WatchdogAction::StarveHardwareWdt { overdue_ms, .. } => {
                list.push(AlertCode::WatchdogStarved, AlertSeverity::Fatal, overdue_ms);
            }
            WatchdogAction::WarnNonCritical { overdue_mask } => {
                list.push(
                    AlertCode::WatchdogWarn,
                    AlertSeverity::Warning,
                    overdue_mask,
                );
            }
            WatchdogAction::FeedHardwareWdt => {}
        }
    }

    if let Some(c) = bundle.camera_fault {
        match c.state {
            CameraFaultState::LatchedFault => {
                list.push(
                    AlertCode::CameraLatchedFault,
                    AlertSeverity::Fatal,
                    c.active_faults as u32,
                );
            }
            CameraFaultState::Faulted | CameraFaultState::Recovering => {
                list.push(
                    AlertCode::CameraFaultActive,
                    AlertSeverity::Critical,
                    c.active_faults as u32,
                );
            }
            CameraFaultState::Healthy | CameraFaultState::Degraded => {}
        }
    }

    if let Some(o) = bundle.ota_rollout {
        match o.state {
            OtaRolloutState::RollbackRequired => {
                list.push(
                    AlertCode::OtaRollbackRequired,
                    AlertSeverity::Fatal,
                    o.boot_attempt as u32,
                );
            }
            OtaRolloutState::Confirmed
            | OtaRolloutState::TrialPending
            | OtaRolloutState::TrialHealthy
            | OtaRolloutState::RolledBack => {}
        }
    }

    if let Some(t) = bundle.thermal_power {
        let temp_val = if t.temp_stats.last_c_x10 > 0 {
            t.temp_stats.last_c_x10 as u32
        } else {
            0
        };
        match t.zone {
            ThermalZone::Critical => {
                list.push(
                    AlertCode::ThermalCritical,
                    AlertSeverity::Critical,
                    temp_val,
                );
            }
            ThermalZone::Hot => {
                list.push(AlertCode::ThermalHot, AlertSeverity::Warning, temp_val);
            }
            ThermalZone::Nominal | ThermalZone::Warm => {}
        }
    }

    if let Some(fb) = bundle.frame_budget {
        match fb.pressure {
            BudgetPressure::Overrun => {
                let sev = if cfg.overrun_is_critical {
                    AlertSeverity::Critical
                } else {
                    AlertSeverity::Warning
                };
                list.push(AlertCode::FrameBudgetOverrun, sev, fb.deadline_overruns);
            }
            BudgetPressure::Nominal | BudgetPressure::Tight | BudgetPressure::Shedding => {}
        }
    }

    if let Some(clk) = bundle.fleet_clock {
        let warn = match clk.state {
            ClockLockState::Unlocked => cfg.warn_on_clock_unlocked,
            ClockLockState::Holdover => cfg.warn_on_clock_holdover,
            ClockLockState::Acquiring | ClockLockState::Locked => false,
        };
        if warn {
            list.push(
                AlertCode::ClockUnlocked,
                AlertSeverity::Warning,
                clk.state as u32,
            );
        }
    }

    if let Some(sr) = bundle.stream_rate {
        let congested = match sr.plan.congestion_state {
            CongestionState::Shedding => true,
            CongestionState::Backpressure => cfg.warn_on_stream_backpressure,
            CongestionState::Clear | CongestionState::Mild => false,
        };
        if congested {
            list.push(
                AlertCode::StreamCongested,
                AlertSeverity::Warning,
                sr.backoff_events,
            );
        }
    }

    if let Some(nv) = bundle.nvram_ring {
        let discard = if cfg.report_nvram_corrupt {
            nv.corrupt_discarded
        } else {
            0
        };
        if discard > 0 {
            list.push(
                AlertCode::NvramCorruptDetected,
                AlertSeverity::Warning,
                discard,
            );
        }
    }

    if let Some(awb) = bundle.awb {
        let unsettled = cfg.report_awb_unsettled && (!awb.settled || awb.held_dark);
        if unsettled {
            list.push(
                AlertCode::AwbUnsettled,
                AlertSeverity::Info,
                awb.cct_kelvin_est as u32,
            );
        }
    }

    list.sort_prioritized();

    let mut alerts = [ActiveAlert::EMPTY; MAX_ALERTS];
    let take = if list.len < MAX_ALERTS {
        list.len
    } else {
        MAX_ALERTS
    };
    let mut i = 0;
    while i < take {
        alerts[i] = list.buf[i];
        i += 1;
    }

    let highest_severity = if list.len > 0 {
        Some(list.buf[0].severity)
    } else {
        None
    };
    let healthy_for_production = !matches!(
        highest_severity,
        Some(AlertSeverity::Critical | AlertSeverity::Fatal)
    );

    AlertSummary {
        alerts,
        highest_severity,
        alert_bitmask: list.mask,
        alert_count: take as u8,
        truncated_count: (list.len - take) as u8,
        healthy_for_production,
    }
}

/// Stateful zero-alloc alert engine tracking evaluation counts and sticky seen alert bitmask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuDiagnosticAlertEngine<const MAX_ALERTS: usize = DEFAULT_MAX_ALERTS> {
    cfg: AlertPolicyConfig,
    evaluations: u32,
    severe_evaluations: u32,
    sticky_alert_mask: u32,
    last_summary: AlertSummary<MAX_ALERTS>,
}

impl<const MAX_ALERTS: usize> Default for McuDiagnosticAlertEngine<MAX_ALERTS> {
    fn default() -> Self {
        Self::new(AlertPolicyConfig::new())
    }
}

impl<const MAX_ALERTS: usize> McuDiagnosticAlertEngine<MAX_ALERTS> {
    pub const fn new(cfg: AlertPolicyConfig) -> Self {
        Self {
            cfg,
            evaluations: 0,
            severe_evaluations: 0,
            sticky_alert_mask: 0,
            last_summary: AlertSummary::EMPTY,
        }
    }

    #[inline]
    pub const fn config(&self) -> AlertPolicyConfig {
        self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: AlertPolicyConfig) {
        self.cfg = cfg;
    }

    #[inline]
    pub const fn evaluations(&self) -> u32 {
        self.evaluations
    }

    #[inline]
    pub const fn severe_evaluations(&self) -> u32 {
        self.severe_evaluations
    }

    #[inline]
    pub const fn sticky_alert_mask(&self) -> u32 {
        self.sticky_alert_mask
    }

    #[inline]
    pub const fn last_summary(&self) -> &AlertSummary<MAX_ALERTS> {
        &self.last_summary
    }

    #[inline]
    pub fn clear_sticky(&mut self) {
        self.sticky_alert_mask = 0;
    }

    #[inline]
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Evaluates `bundle`, updates sticky alert bitmask and counters, and returns [`AlertSummary`].
    pub fn evaluate(&mut self, bundle: &McuDiagnosticsBundle<'_>) -> AlertSummary<MAX_ALERTS> {
        let summary = evaluate_diagnostics_bundle::<MAX_ALERTS>(bundle, self.cfg);
        self.evaluations = self.evaluations.saturating_add(1);
        self.sticky_alert_mask |= summary.alert_bitmask;
        if !summary.healthy_for_production {
            self.severe_evaluations = self.severe_evaluations.saturating_add(1);
        }
        self.last_summary = summary;
        summary
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_str(w: &mut ByteWriter<'_>, key: &[u8], val: &str) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.byte(b'"')?;
    w.bytes(val.as_bytes())?;
    w.byte(b'"')
}

/// Serializes [`AlertSummary`] as compact single-line JSON (strictly omitting any `min` keys)
/// with zero `core::fmt`, zero floats, zero `div64`, and zero heap allocations.
pub fn write_alerts_json<const MAX_ALERTS: usize>(
    summary: &AlertSummary<MAX_ALERTS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);

    w.bytes(b"{\"healthy_for_production\":")?;
    w.bool_lit(summary.healthy_for_production)?;
    w.bytes(b",\"highest_severity\":")?;
    match summary.highest_severity {
        Some(sev) => {
            w.byte(b'"')?;
            w.bytes(sev.as_str().as_bytes())?;
            w.byte(b'"')?;
        }
        None => w.bytes(b"null")?,
    }
    kv_u32(&mut w, b",\"alert_bitmask\":", summary.alert_bitmask)?;
    kv_u32(&mut w, b",\"alert_count\":", summary.alert_count as u32)?;
    kv_u32(
        &mut w,
        b",\"truncated_count\":",
        summary.truncated_count as u32,
    )?;
    w.bytes(b",\"alerts\":[")?;

    let active = summary.active_alerts();
    let mut i = 0;
    while i < active.len() {
        if i > 0 {
            w.byte(b',')?;
        }
        let a = active[i];
        kv_str(&mut w, b"{\"code\":", a.code.as_str())?;
        kv_str(&mut w, b",\"severity\":", a.severity.as_str())?;
        kv_str(&mut w, b",\"subsystem\":", a.subsystem.as_str())?;
        kv_u32(&mut w, b",\"value\":", a.value_u32)?;
        w.byte(b'}')?;
        i += 1;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}
