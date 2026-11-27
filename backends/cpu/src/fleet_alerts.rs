//! Declarative host-side SLA / health-check evaluator ([`FleetAlertEvaluator`]) over live
//! [`FleetTelemetry`] snapshots and offline [`crate::fleet_log`] NDJSON streams.
//!
//! Evaluates per-board temperature, frame rate, `P99` latency, drop rate, SRAM utilization, and
//! staleness thresholds into a deterministic [`FleetHealthReport`] (`Healthy` / `Warn` / `Crit`
//! per board + violated rule list) rendered as ASCII, GitHub-Flavored Markdown, or zero-dep
//! RFC 8259 JSON.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;
use std::io::BufRead;

use crate::chip::ratio_to_permille;
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_log::{FleetLogEntry, FleetLogError, read_fleet_log};

/// Per-board and fleet-wide SLA health severity (`Healthy < Warn < Crit`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AlertSeverity {
    Healthy,
    Warn,
    Crit,
}

impl AlertSeverity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "HEALTHY",
            Self::Warn => "WARN",
            Self::Crit => "CRIT",
        }
    }
}

/// Named SLA check evaluated by [`FleetAlertEvaluator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlertRule {
    ChipTemp,
    MinFps,
    MaxP99,
    DropRate,
    SramUsage,
    StaleDevice,
}

impl AlertRule {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChipTemp => "chip_temp",
            Self::MinFps => "min_fps",
            Self::MaxP99 => "max_p99",
            Self::DropRate => "drop_rate",
            Self::SramUsage => "sram_usage",
            Self::StaleDevice => "stale_device",
        }
    }
}

/// Declarative warn / crit thresholds for [`FleetAlertEvaluator`].
///
/// Any `max_*` / `min_*` breach triggers [`AlertSeverity::Crit`]; if the critical threshold is
/// not breached (or unset), breaching the matching `warn_*` threshold triggers
/// [`AlertSeverity::Warn`]. Unset (`None`) thresholds are not evaluated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AlertThresholds {
    /// Warning ceiling on MCU die temperature in tenths of °C (`700` = `70.0 C`).
    pub warn_chip_temp_c_x10: Option<i16>,
    /// Critical ceiling on MCU die temperature in tenths of °C (`800` = `80.0 C`).
    pub max_chip_temp_c_x10: Option<i16>,
    /// Warning floor on frame rate in tenths of FPS (`300` = `30.0 FPS`).
    pub warn_min_fps_x10: Option<u32>,
    /// Critical floor on frame rate in tenths of FPS (`200` = `20.0 FPS`).
    pub min_fps_x10: Option<u32>,
    /// Warning ceiling on 99th-percentile frame latency in microseconds.
    pub warn_p99_us: Option<u32>,
    /// Critical ceiling on 99th-percentile frame latency in microseconds.
    pub max_p99_us: Option<u32>,
    /// Warning ceiling on drop rate in permille (`0..=1000`; `20` = `2.0%`).
    pub warn_drop_permille: Option<u16>,
    /// Critical ceiling on drop rate in permille (`0..=1000`; `50` = `5.0%`).
    pub max_drop_permille: Option<u16>,
    /// Warning ceiling on internal SRAM usage in tenths of percent (`0..=1000`; `750` = `75.0%`).
    pub warn_sram_pct_x10: Option<u16>,
    /// Critical ceiling on internal SRAM usage in tenths of percent (`0..=1000`; `900` = `90.0%`).
    pub max_sram_pct_x10: Option<u16>,
    /// Warning ceiling on telemetry age in milliseconds.
    pub warn_stale_ms: Option<u64>,
    /// Critical ceiling on telemetry age in milliseconds.
    pub max_stale_ms: Option<u64>,
}

/// One violated SLA rule on a board.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlertViolation {
    pub rule: AlertRule,
    pub severity: AlertSeverity,
    pub observed: i64,
    pub threshold: i64,
    pub detail: String,
}

/// Evaluated SLA health status for one remote device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceHealth {
    pub device_id: String,
    pub severity: AlertSeverity,
    pub violations: Vec<AlertViolation>,
}

/// Deterministic fleet-wide SLA evaluation report produced by [`FleetAlertEvaluator`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetHealthReport {
    pub now_ms: u64,
    pub overall: AlertSeverity,
    pub devices: Vec<DeviceHealth>,
}

const HEALTH_HEADERS: [&str; 4] = ["DEVICE", "SEVERITY", "VIOLATIONS", "DETAILS"];

impl FleetHealthReport {
    pub fn is_healthy(&self) -> bool {
        self.overall == AlertSeverity::Healthy
    }

    pub fn healthy_count(&self) -> usize {
        self.devices
            .iter()
            .filter(|d| d.severity == AlertSeverity::Healthy)
            .count()
    }

    pub fn warn_count(&self) -> usize {
        self.devices
            .iter()
            .filter(|d| d.severity == AlertSeverity::Warn)
            .count()
    }

    pub fn crit_count(&self) -> usize {
        self.devices
            .iter()
            .filter(|d| d.severity == AlertSeverity::Crit)
            .count()
    }

    pub fn total_violations(&self) -> usize {
        self.devices.iter().map(|d| d.violations.len()).sum()
    }

    fn formatted_rows(&self) -> Vec<[String; 4]> {
        self.devices
            .iter()
            .map(|d| {
                let details = if d.violations.is_empty() {
                    "-".to_string()
                } else {
                    let mut joined = String::new();
                    for (idx, v) in d.violations.iter().enumerate() {
                        if idx > 0 {
                            joined.push_str("; ");
                        }
                        let _ = write!(joined, "[{}] {}", v.severity.as_str(), v.detail);
                    }
                    joined
                };
                [
                    d.device_id.clone(),
                    d.severity.as_str().to_string(),
                    format!("{}", d.violations.len()),
                    details,
                ]
            })
            .collect()
    }

    /// Renders a deterministic, column-aligned ASCII SLA health table sorted by `device_id`.
    pub fn format_table(&self) -> String {
        let rows = self.formatted_rows();
        let mut widths = HEALTH_HEADERS.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }
        let mut out = String::new();
        write_ascii_row(&mut out, &HEALTH_HEADERS, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_ascii_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown SLA health table sorted by `device_id`.
    pub fn format_markdown(&self) -> String {
        let rows = self.formatted_rows();
        let mut out = String::from(
            "| DEVICE | SEVERITY | VIOLATIONS | DETAILS |\n| --- | --- | ---: | --- |\n",
        );
        for row in &rows {
            out.push('|');
            for cell in row {
                let _ = write!(out, " {cell} |");
            }
            out.push('\n');
        }
        out
    }

    /// Renders a deterministic RFC 8259 JSON SLA health report (zero external crates).
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        let _ = write!(
            out,
            "{{\"now_ms\":{},\"overall\":\"{}\",\"summary\":{{\"healthy\":{},\"warn\":{},\"crit\":{},\"violations\":{}}},\"devices\":[",
            self.now_ms,
            self.overall.as_str(),
            self.healthy_count(),
            self.warn_count(),
            self.crit_count(),
            self.total_violations()
        );
        for (idx, d) in self.devices.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"device_id\":");
            write_json_str(&mut out, &d.device_id);
            let _ = write!(
                out,
                ",\"severity\":\"{}\",\"violations\":[",
                d.severity.as_str()
            );
            for (v_idx, v) in d.violations.iter().enumerate() {
                if v_idx > 0 {
                    out.push(',');
                }
                let _ = write!(
                    out,
                    "{{\"rule\":\"{}\",\"severity\":\"{}\",\"observed\":{},\"threshold\":{},\"detail\":",
                    v.rule.as_str(),
                    v.severity.as_str(),
                    v.observed,
                    v.threshold
                );
                write_json_str(&mut out, &v.detail);
                out.push('}');
            }
            out.push_str("]}");
        }
        out.push_str("]}");
        out
    }
}

/// Concise fleet-wide board health & connectivity rollup produced by
/// [`FleetTelemetry::board_count_summary`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BoardCountSummary {
    pub total: usize,
    pub online: usize,
    pub stale: usize,
    pub healthy: usize,
    pub warn: usize,
    pub crit: usize,
}

impl BoardCountSummary {
    /// Compact single-line summary, e.g. `"total=3 online=2 stale=1 healthy=1 warn=1 crit=1"`.
    pub fn format_line(&self) -> String {
        format!(
            "total={} online={} stale={} healthy={} warn={} crit={}",
            self.total, self.online, self.stale, self.healthy, self.warn, self.crit
        )
    }

    /// Deterministic RFC 8259 JSON representation (zero external crates).
    pub fn to_json(&self) -> String {
        format!(
            "{{\"total\":{},\"online\":{},\"stale\":{},\"healthy\":{},\"warn\":{},\"crit\":{}}}",
            self.total, self.online, self.stale, self.healthy, self.warn, self.crit
        )
    }
}

pub(crate) fn compute_board_count_summary(
    fleet: &FleetTelemetry,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> BoardCountSummary {
    let total = fleet.len();
    let stale = fleet
        .devices()
        .filter(|(_, rec)| rec.is_stale(now_ms, stale_after_ms))
        .count();
    let online = total.saturating_sub(stale);

    let (healthy, warn, crit) = match thresholds {
        Some(t) => {
            let rep = FleetAlertEvaluator::new(*t).evaluate_fleet(fleet, now_ms);
            (rep.healthy_count(), rep.warn_count(), rep.crit_count())
        }
        None => {
            let mut h = 0usize;
            let mut w = 0usize;
            let mut c = 0usize;
            for (_, rec) in fleet.devices() {
                let sev = if rec.is_stale(now_ms, stale_after_ms) {
                    AlertSeverity::Crit
                } else if rec.fault_total > 0 || rec.budget.as_ref().is_some_and(|b| b.overruns > 0)
                {
                    AlertSeverity::Warn
                } else {
                    AlertSeverity::Healthy
                };
                match sev {
                    AlertSeverity::Healthy => h += 1,
                    AlertSeverity::Warn => w += 1,
                    AlertSeverity::Crit => c += 1,
                }
            }
            (h, w, c)
        }
    };

    BoardCountSummary {
        total,
        online,
        stale,
        healthy,
        warn,
        crit,
    }
}

/// Evaluates declarative [`AlertThresholds`] against live [`FleetTelemetry`] snapshots or
/// replayed [`FleetLogEntry`] streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetAlertEvaluator {
    thresholds: AlertThresholds,
}

impl FleetAlertEvaluator {
    pub const fn new(thresholds: AlertThresholds) -> Self {
        Self { thresholds }
    }

    pub const fn thresholds(&self) -> &AlertThresholds {
        &self.thresholds
    }

    /// Evaluates every device in `fleet` at host timestamp `now_ms`.
    pub fn evaluate_fleet(&self, fleet: &FleetTelemetry, now_ms: u64) -> FleetHealthReport {
        let mut devices = Vec::with_capacity(fleet.len());
        let mut overall = AlertSeverity::Healthy;
        for (_, rec) in fleet.devices() {
            let health = self.evaluate_device(rec, now_ms);
            if health.severity > overall {
                overall = health.severity;
            }
            devices.push(health);
        }
        FleetHealthReport {
            now_ms,
            overall,
            devices,
        }
    }

    /// Evaluates a slice of [`FleetLogEntry`] packets by replaying them into a fresh
    /// [`FleetTelemetry`] snapshot. When `now_ms` is `None`, uses the maximum `entry.now_ms` in
    /// `entries` (or `0` when empty).
    pub fn evaluate_log_entries(
        &self,
        entries: &[FleetLogEntry],
        now_ms: Option<u64>,
    ) -> Result<FleetHealthReport, FleetLogError> {
        let mut fleet = FleetTelemetry::new();
        let mut max_ts = 0u64;
        for (idx, entry) in entries.iter().enumerate() {
            max_ts = max_ts.max(entry.now_ms);
            fleet
                .ingest_bytes(&entry.device_id, entry.now_ms, &entry.payload)
                .map_err(|error| FleetLogError::Wire {
                    line: idx + 1,
                    error,
                })?;
        }
        Ok(self.evaluate_fleet(&fleet, now_ms.unwrap_or(max_ts)))
    }

    /// Reads an NDJSON fleet log stream and evaluates its resulting fleet state against
    /// [`Self::thresholds`].
    pub fn evaluate_log_reader<R: BufRead>(
        &self,
        reader: R,
        now_ms: Option<u64>,
    ) -> Result<FleetHealthReport, FleetLogError> {
        let entries = read_fleet_log(reader)?;
        self.evaluate_log_entries(&entries, now_ms)
    }

    pub(crate) fn evaluate_device(&self, rec: &DeviceRecord, now_ms: u64) -> DeviceHealth {
        let mut violations = Vec::new();
        let t = &self.thresholds;

        // 1. Chip temperature (prefer SystemMetrics, fallback to DeviceStats).
        if let Some(temp) = rec
            .system_metrics
            .and_then(|s| s.chip_temp_c_x10())
            .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
        {
            check_max(
                &mut violations,
                AlertRule::ChipTemp,
                i64::from(temp),
                t.warn_chip_temp_c_x10.map(i64::from),
                t.max_chip_temp_c_x10.map(i64::from),
                |obs, lim| {
                    format!(
                        "temp {}C > {}C",
                        fmt_signed_tenths(obs as i32),
                        fmt_signed_tenths(lim as i32)
                    )
                },
            );
        }

        // 2. Minimum FPS floor.
        if let Some(ds) = rec.device_stats {
            check_min(
                &mut violations,
                AlertRule::MinFps,
                i64::from(ds.fps_x10),
                t.warn_min_fps_x10.map(i64::from),
                t.min_fps_x10.map(i64::from),
                |obs, lim| {
                    format!(
                        "fps {} < {}",
                        fmt_tenths(obs as u32),
                        fmt_tenths(lim as u32)
                    )
                },
            );

            // 3. P99 latency ceiling.
            check_max(
                &mut violations,
                AlertRule::MaxP99,
                i64::from(ds.p99_us),
                t.warn_p99_us.map(i64::from),
                t.max_p99_us.map(i64::from),
                |obs, lim| {
                    format!(
                        "p99 {}ms > {}ms",
                        fmt_ms_tenths(obs as u32),
                        fmt_ms_tenths(lim as u32)
                    )
                },
            );

            // 4. Frame drop rate permille ceiling.
            let total_events = ds.frame_count.saturating_add(ds.drop_count);
            if total_events > 0 {
                let drop_pm = ratio_to_permille(ds.drop_count, total_events);
                check_max(
                    &mut violations,
                    AlertRule::DropRate,
                    i64::from(drop_pm),
                    t.warn_drop_permille.map(i64::from),
                    t.max_drop_permille.map(i64::from),
                    |obs, lim| {
                        format!(
                            "drop {}% > {}%",
                            fmt_tenths(obs as u32),
                            fmt_tenths(lim as u32)
                        )
                    },
                );
            }
        }

        // 5. Internal SRAM utilization ceiling.
        if let Some(sys) = rec.system_metrics
            && sys.sram_total_kb > 0
        {
            let sram_pct_x10 = ratio_to_permille(sys.sram_used_kb, sys.sram_total_kb);
            check_max(
                &mut violations,
                AlertRule::SramUsage,
                i64::from(sram_pct_x10),
                t.warn_sram_pct_x10.map(i64::from),
                t.max_sram_pct_x10.map(i64::from),
                |obs, lim| {
                    format!(
                        "sram {}% > {}%",
                        fmt_tenths(obs as u32),
                        fmt_tenths(lim as u32)
                    )
                },
            );
        }

        // 6. Telemetry staleness ceiling.
        let age = rec.age_ms(now_ms).min(i64::MAX as u64) as i64;
        check_max(
            &mut violations,
            AlertRule::StaleDevice,
            age,
            t.warn_stale_ms.map(|v| v.min(i64::MAX as u64) as i64),
            t.max_stale_ms.map(|v| v.min(i64::MAX as u64) as i64),
            |obs, lim| format!("stale {obs}ms > {lim}ms"),
        );

        let severity = violations
            .iter()
            .map(|v| v.severity)
            .max()
            .unwrap_or(AlertSeverity::Healthy);
        DeviceHealth {
            device_id: rec.device_id.clone(),
            severity,
            violations,
        }
    }
}

fn check_max<F: FnOnce(i64, i64) -> String>(
    out: &mut Vec<AlertViolation>,
    rule: AlertRule,
    observed: i64,
    warn: Option<i64>,
    crit: Option<i64>,
    fmt: F,
) {
    if let Some(lim) = crit
        && observed > lim
    {
        out.push(AlertViolation {
            rule,
            severity: AlertSeverity::Crit,
            observed,
            threshold: lim,
            detail: fmt(observed, lim),
        });
    } else if let Some(lim) = warn
        && observed > lim
    {
        out.push(AlertViolation {
            rule,
            severity: AlertSeverity::Warn,
            observed,
            threshold: lim,
            detail: fmt(observed, lim),
        });
    }
}

fn check_min<F: FnOnce(i64, i64) -> String>(
    out: &mut Vec<AlertViolation>,
    rule: AlertRule,
    observed: i64,
    warn: Option<i64>,
    crit: Option<i64>,
    fmt: F,
) {
    if let Some(lim) = crit
        && observed < lim
    {
        out.push(AlertViolation {
            rule,
            severity: AlertSeverity::Crit,
            observed,
            threshold: lim,
            detail: fmt(observed, lim),
        });
    } else if let Some(lim) = warn
        && observed < lim
    {
        out.push(AlertViolation {
            rule,
            severity: AlertSeverity::Warn,
            observed,
            threshold: lim,
            detail: fmt(observed, lim),
        });
    }
}

fn fmt_tenths(v: u32) -> String {
    format!("{}.{}", v / 10, v % 10)
}

fn fmt_signed_tenths(v: i32) -> String {
    if v < 0 {
        let mag = v.unsigned_abs();
        format!("-{}.{}", mag / 10, mag % 10)
    } else {
        fmt_tenths(v as u32)
    }
}

fn fmt_ms_tenths(us: u32) -> String {
    fmt_tenths(us.saturating_add(50) / 100)
}

fn write_ascii_row(out: &mut String, cells: &[&str; 4], widths: &[usize; 4]) {
    for (idx, (&cell, &width)) in cells.iter().zip(widths.iter()).enumerate() {
        if idx > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{cell:<width$}");
    }
    let trimmed = out.trim_end_matches(' ').len();
    out.truncate(trimmed);
    out.push('\n');
}

fn write_json_str(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}
