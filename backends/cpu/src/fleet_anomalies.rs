//! Deterministic pure-integer fleet anomaly detector ([`crate::FleetLog::detect_anomalies`]) over
//! [`crate::fleet_log`] streams.
//!
//! Scans multi-board chronological timelines without floating-point arithmetic or external crates,
//! detecting FPS drops, `P99` / `MAX` latency spikes (strictly omitting `min`), thermal throttle
//! onset, sustained SRAM leak slopes (pure `i128` OLS), CSI/display drop bursts, and
//! reboot/crash/watchdog events into a structured [`AnomalyReport`] with ASCII, Markdown, and
//! RFC 8259 JSON exporters.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::ResetReason;
use crate::fleet_json::write_json_str;
use crate::fleet_log::{FleetLogEntry, FleetLogError};
use crate::param_host::{ChipWireFrame, decode_chip_frame};

/// Severity classification for a detected fleet timeline anomaly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AnomalySeverity {
    Warn,
    Crit,
}

impl AnomalySeverity {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Warn => "WARN",
            Self::Crit => "CRIT",
        }
    }
}

/// Machine-readable anomaly category emitted by [`crate::param_host::detect_anomalies`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AnomalyKind {
    FpsDrop,
    P99LatencySpike,
    MaxLatencySpike,
    ThermalThrottle,
    SramLeak,
    CsiDropBurst,
    DisplayUnderrunBurst,
    RebootEvent,
    CrashEvent,
    WatchdogEvent,
}

impl AnomalyKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FpsDrop => "fps_drop",
            Self::P99LatencySpike => "p99_latency_spike",
            Self::MaxLatencySpike => "max_latency_spike",
            Self::ThermalThrottle => "thermal_throttle",
            Self::SramLeak => "sram_leak",
            Self::CsiDropBurst => "csi_drop_burst",
            Self::DisplayUnderrunBurst => "display_underrun_burst",
            Self::RebootEvent => "reboot",
            Self::CrashEvent => "crash",
            Self::WatchdogEvent => "watchdog",
        }
    }

    /// Short uppercase label for compact dashboard / HTML timeline badge markers.
    #[inline]
    pub const fn badge_label(self) -> &'static str {
        match self {
            Self::FpsDrop => "FPS DROP",
            Self::P99LatencySpike => "P99 SPIKE",
            Self::MaxLatencySpike => "MAX SPIKE",
            Self::ThermalThrottle => "THERMAL",
            Self::SramLeak => "SRAM LEAK",
            Self::CsiDropBurst => "CSI DROPS",
            Self::DisplayUnderrunBurst => "DISP UNDERRUN",
            Self::RebootEvent => "REBOOT",
            Self::CrashEvent => "CRASH",
            Self::WatchdogEvent => "WDT",
        }
    }
}

/// Pure-integer threshold configuration for
/// [`crate::param_host::FleetLog::detect_anomalies_with_config`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnomalyConfig {
    /// Relative FPS drop in permille (`200` = `20.0%` below baseline -> Warn; `2x` -> Crit).
    pub fps_drop_permille: u16,
    /// Relative P99 / MAX latency spike in permille (`500` = `+50.0%` above baseline -> Warn;
    /// `2x` -> Crit).
    pub latency_spike_permille: u16,
    /// Chip temperature warning threshold in tenths of °C (`700` = `70.0°C`) used to identify
    /// thermal throttling when paired with FPS/latency degradation.
    pub thermal_warn_c_x10: i16,
    /// Critical chip temperature threshold in tenths of °C (`800` = `80.0°C`) triggering immediate
    /// critical thermal throttle onset.
    pub thermal_crit_c_x10: i16,
    /// Minimum positive SRAM growth slope in KiB/minute (`64` KiB/min -> Warn; `4x` -> Crit).
    pub sram_leak_kb_per_min: u32,
    /// Minimum net SRAM rise in KiB across the observed timeline to suppress 1-KiB jitter.
    pub sram_leak_min_delta_kb: u32,
    /// Minimum CSI drop or display underrun burst increment per sample (`3` -> Warn; `3x` -> Crit).
    pub drop_burst_threshold: u32,
}

impl AnomalyConfig {
    pub const DEFAULT: Self = Self {
        fps_drop_permille: 200,
        latency_spike_permille: 500,
        thermal_warn_c_x10: 700,
        thermal_crit_c_x10: 800,
        sram_leak_kb_per_min: 64,
        sram_leak_min_delta_kb: 16,
        drop_burst_threshold: 3,
    };
}

impl Default for AnomalyConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// One deterministically detected anomaly event along a fleet timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnomalyEvent {
    pub device_id: String,
    pub now_ms: u64,
    pub kind: AnomalyKind,
    pub severity: AnomalySeverity,
    pub observed: i64,
    pub baseline: i64,
    pub detail: String,
}

/// Structured anomaly report returned by [`crate::param_host::FleetLog::detect_anomalies`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnomalyReport {
    pub entries_scanned: usize,
    pub boards_scanned: usize,
    pub span_ms: u64,
    pub events: Vec<AnomalyEvent>,
}

impl AnomalyReport {
    pub fn is_clean(&self) -> bool {
        self.events.is_empty()
    }

    pub fn warn_count(&self) -> usize {
        self.events
            .iter()
            .filter(|e| e.severity == AnomalySeverity::Warn)
            .count()
    }

    pub fn crit_count(&self) -> usize {
        self.events
            .iter()
            .filter(|e| e.severity == AnomalySeverity::Crit)
            .count()
    }

    pub fn for_device<'a>(&'a self, device_id: &'a str) -> impl Iterator<Item = &'a AnomalyEvent> {
        self.events.iter().filter(move |e| e.device_id == device_id)
    }

    /// Renders a deterministic column-aligned ASCII anomaly report table.
    pub fn format_table(&self) -> String {
        let mut out = format!(
            "ANOMALIES: {} (crit:{} warn:{}) | boards:{} entries:{} span:{}ms\n",
            self.events.len(),
            self.crit_count(),
            self.warn_count(),
            self.boards_scanned,
            self.entries_scanned,
            self.span_ms
        );
        if self.events.is_empty() {
            out.push_str("(no anomalies detected)\n");
            return out;
        }
        let headers = ["TIME_ms", "DEVICE", "SEV", "KIND", "DETAIL"];
        let rows: Vec<[String; 5]> = self
            .events
            .iter()
            .map(|e| {
                [
                    format!("{}", e.now_ms),
                    e.device_id.clone(),
                    e.severity.as_str().to_string(),
                    e.kind.as_str().to_string(),
                    e.detail.clone(),
                ]
            })
            .collect();
        let mut widths = headers.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }
        write_ascii_row(&mut out, &headers, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_ascii_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown anomaly summary and event table.
    pub fn format_markdown(&self) -> String {
        let mut out = format!(
            "**Anomalies:** {} (CRIT: {}, WARN: {}) across {} boards ({} entries, {} ms span)\n\n",
            self.events.len(),
            self.crit_count(),
            self.warn_count(),
            self.boards_scanned,
            self.entries_scanned,
            self.span_ms
        );
        out.push_str("| TIME_ms | DEVICE | SEV | KIND | OBSERVED | BASELINE | DETAIL |\n");
        out.push_str("| ---: | --- | --- | --- | ---: | ---: | --- |\n");
        for e in &self.events {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} |",
                e.now_ms,
                e.device_id,
                e.severity.as_str(),
                e.kind.as_str(),
                e.observed,
                e.baseline,
                e.detail
            );
        }
        out
    }

    /// Serializes a deterministic zero-dependency RFC 8259 JSON anomaly report.
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(128 + self.events.len() * 160);
        let _ = write!(
            out,
            "{{\"entries_scanned\":{},\"boards_scanned\":{},\"span_ms\":{},\"total\":{},\"crit\":{},\"warn\":{},\"clean\":{},\"events\":[",
            self.entries_scanned,
            self.boards_scanned,
            self.span_ms,
            self.events.len(),
            self.crit_count(),
            self.warn_count(),
            self.is_clean()
        );
        for (idx, e) in self.events.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"device_id\":");
            write_json_str(&mut out, &e.device_id);
            let _ = write!(
                out,
                ",\"now_ms\":{},\"kind\":\"{}\",\"severity\":\"{}\",\"observed\":{},\"baseline\":{},\"detail\":",
                e.now_ms,
                e.kind.as_str(),
                e.severity.as_str(),
                e.observed,
                e.baseline
            );
            write_json_str(&mut out, &e.detail);
            out.push('}');
        }
        out.push_str("]}");
        out
    }
}

#[derive(Default)]
struct BoardTracker {
    fps_ema_x10: Option<u32>,
    p99_ema_us: Option<u32>,
    max_ema_us: Option<u32>,
    last_temp_c_x10: Option<i16>,
    in_thermal_crit: bool,
    last_thermal_event_ms: Option<u64>,
    sram_samples: Vec<(u64, u32)>,
    prev_csi_drops: Option<u32>,
    prev_disp_underruns: Option<u32>,
    prev_boot_count: Option<u32>,
    prev_crash_count: Option<u16>,
    prev_wdt_count: Option<u16>,
    prev_boot_uptime_ms: Option<u64>,
    prev_stats_uptime_s: Option<u32>,
    last_reboot_ms: Option<u64>,
}

/// Scans `entries` with `config` and returns a deterministically sorted [`AnomalyReport`].
pub(crate) fn detect_anomalies_with_config(
    entries: &[FleetLogEntry],
    config: &AnomalyConfig,
) -> Result<AnomalyReport, FleetLogError> {
    let already_sorted = entries
        .windows(2)
        .all(|w| (w[0].now_ms, w[0].device_id.as_str()) <= (w[1].now_ms, w[1].device_id.as_str()));
    let sorted_buf: Vec<&FleetLogEntry> = if already_sorted {
        Vec::new()
    } else {
        let mut v: Vec<&FleetLogEntry> = entries.iter().collect();
        v.sort_by(|a, b| (a.now_ms, a.device_id.as_str()).cmp(&(b.now_ms, b.device_id.as_str())));
        v
    };

    let mut trackers: BTreeMap<&str, BoardTracker> = BTreeMap::new();
    let mut events = Vec::new();
    let (mut first_ms, mut last_ms): (Option<u64>, Option<u64>) = (None, None);

    for idx in 0..entries.len() {
        let entry = if already_sorted {
            &entries[idx]
        } else {
            sorted_buf[idx]
        };
        first_ms = Some(first_ms.map_or(entry.now_ms, |v| v.min(entry.now_ms)));
        last_ms = Some(last_ms.map_or(entry.now_ms, |v| v.max(entry.now_ms)));

        let frame = decode_chip_frame(&entry.payload).map_err(|error| FleetLogError::Wire {
            line: idx + 1,
            error,
        })?;
        let device = entry.device_id.as_str();
        let tr = trackers.entry(device).or_default();
        let ts = entry.now_ms;

        match frame {
            ChipWireFrame::DeviceStats(ds) => {
                if let Some(t) = ds.temp_c_x10() {
                    check_thermal_crit(tr, device, ts, t, config, &mut events);
                }

                // Uptime regression reboot detection when BootMetrics wasn't already seen at ts.
                if let Some(prev_up) = tr.prev_stats_uptime_s
                    && ds.uptime_s < prev_up
                    && tr.last_reboot_ms != Some(ts)
                {
                    tr.last_reboot_ms = Some(ts);
                    events.push(ev(
                        device,
                        ts,
                        AnomalyKind::RebootEvent,
                        AnomalySeverity::Warn,
                        i64::from(ds.uptime_s),
                        i64::from(prev_up),
                        format!("uptime regressed from {}s to {}s", prev_up, ds.uptime_s),
                    ));
                }
                if ds.uptime_s > 0 {
                    tr.prev_stats_uptime_s = Some(ds.uptime_s);
                }

                let mut degraded = false;

                // FPS drop check
                if ds.fps_x10 > 0 {
                    if let Some(base) = tr.fps_ema_x10 {
                        if ds.fps_x10 < base && base > 0 {
                            let drop_pm =
                                ((u64::from(base - ds.fps_x10) * 1_000) / u64::from(base)) as u32;
                            if drop_pm >= u32::from(config.fps_drop_permille) {
                                degraded = true;
                                let sev =
                                    sev_if(drop_pm >= u32::from(config.fps_drop_permille) * 2);
                                events.push(ev(
                                    device,
                                    ts,
                                    AnomalyKind::FpsDrop,
                                    sev,
                                    i64::from(ds.fps_x10),
                                    i64::from(base),
                                    format!(
                                        "FPS dropped {}.{} -> {}.{} (-{}.{}%)",
                                        base / 10,
                                        base % 10,
                                        ds.fps_x10 / 10,
                                        ds.fps_x10 % 10,
                                        drop_pm / 10,
                                        drop_pm % 10
                                    ),
                                ));
                            } else {
                                tr.fps_ema_x10 = Some(ema_u32(base, ds.fps_x10));
                            }
                        } else {
                            tr.fps_ema_x10 = Some(ema_u32(base, ds.fps_x10));
                        }
                    } else {
                        tr.fps_ema_x10 = Some(ds.fps_x10);
                    }
                }

                // P99 and MAX latency spike checks (strictly omitting min)
                degraded |= check_latency_spike(
                    &mut tr.p99_ema_us,
                    ds.p99_us,
                    "P99",
                    AnomalyKind::P99LatencySpike,
                    device,
                    ts,
                    config.latency_spike_permille,
                    &mut events,
                );
                degraded |= check_latency_spike(
                    &mut tr.max_ema_us,
                    ds.max_us,
                    "MAX",
                    AnomalyKind::MaxLatencySpike,
                    device,
                    ts,
                    config.latency_spike_permille,
                    &mut events,
                );

                // Thermal throttle onset: warm chip + performance degradation
                if degraded
                    && let Some(temp) = tr.last_temp_c_x10
                    && temp >= config.thermal_warn_c_x10
                    && tr.last_thermal_event_ms != Some(ts)
                {
                    tr.last_thermal_event_ms = Some(ts);
                    let sev = sev_if(temp >= config.thermal_crit_c_x10);
                    events.push(ev(
                        device,
                        ts,
                        AnomalyKind::ThermalThrottle,
                        sev,
                        i64::from(temp),
                        i64::from(config.thermal_warn_c_x10),
                        format!(
                            "thermal throttle onset at {}.{}C with perf degradation",
                            temp / 10,
                            temp.unsigned_abs() % 10
                        ),
                    ));
                }
            }
            ChipWireFrame::SystemMetrics(sys) => {
                if let Some(t) = sys.chip_temp_c_x10() {
                    check_thermal_crit(tr, device, ts, t, config, &mut events);
                }
                if sys.sram_used_kb > 0 || sys.sram_total_kb > 0 {
                    tr.sram_samples.push((ts, sys.sram_used_kb));
                }
            }
            ChipWireFrame::CameraMetrics(cam) => {
                check_drop_burst(
                    &mut tr.prev_csi_drops,
                    cam.csi_drops,
                    "CSI capture drop",
                    AnomalyKind::CsiDropBurst,
                    device,
                    ts,
                    config.drop_burst_threshold,
                    &mut events,
                );
                check_drop_burst(
                    &mut tr.prev_disp_underruns,
                    cam.display_underruns,
                    "display underrun",
                    AnomalyKind::DisplayUnderrunBurst,
                    device,
                    ts,
                    config.drop_burst_threshold,
                    &mut events,
                );
            }
            ChipWireFrame::BootMetrics(boot) => {
                let first_boot = tr.prev_boot_count.is_none();
                let boot_inc = tr.prev_boot_count.is_some_and(|p| boot.boot_count > p);
                let uptime_reg = tr.prev_boot_uptime_ms.is_some_and(|p| boot.uptime_ms < p);
                let new_boot = boot_inc || uptime_reg;

                let crash_inc = tr.prev_crash_count.is_some_and(|p| boot.crash_count > p);
                let wdt_inc = tr.prev_wdt_count.is_some_and(|p| boot.wdt_count > p);

                if wdt_inc
                    || ((first_boot || new_boot) && boot.reset_reason == ResetReason::Watchdog)
                {
                    events.push(ev(
                        device,
                        ts,
                        AnomalyKind::WatchdogEvent,
                        AnomalySeverity::Crit,
                        i64::from(boot.wdt_count),
                        i64::from(tr.prev_wdt_count.unwrap_or(0)),
                        format!(
                            "watchdog reset (boot#{} wdt_count={})",
                            boot.boot_count, boot.wdt_count
                        ),
                    ));
                }
                if crash_inc
                    || ((first_boot || new_boot) && boot.reset_reason == ResetReason::Panic)
                {
                    events.push(ev(
                        device,
                        ts,
                        AnomalyKind::CrashEvent,
                        AnomalySeverity::Crit,
                        i64::from(boot.crash_count),
                        i64::from(tr.prev_crash_count.unwrap_or(0)),
                        format!(
                            "crash/panic reset (boot#{} crash_count={})",
                            boot.boot_count, boot.crash_count
                        ),
                    ));
                }
                if new_boot
                    || (first_boot && (boot.reset_reason.is_abnormal() || boot.is_rollback()))
                {
                    tr.last_reboot_ms = Some(ts);
                    let sev = sev_if(boot.reset_reason.is_abnormal() || boot.is_rollback());
                    let rb = if boot.is_rollback() { " ROLLBACK" } else { "" };
                    events.push(ev(
                        device,
                        ts,
                        AnomalyKind::RebootEvent,
                        sev,
                        i64::from(boot.boot_count),
                        i64::from(tr.prev_boot_count.unwrap_or(0)),
                        format!(
                            "reboot boot#{} reason={}{rb}",
                            boot.boot_count,
                            boot.reset_reason.as_str()
                        ),
                    ));
                }

                tr.prev_boot_count = Some(boot.boot_count);
                tr.prev_crash_count = Some(boot.crash_count);
                tr.prev_wdt_count = Some(boot.wdt_count);
                tr.prev_boot_uptime_ms = Some(boot.uptime_ms);
            }
            _ => {}
        }
    }

    // End-of-stream pure-integer OLS SRAM leak slope detection per board.
    for (device, tr) in &trackers {
        if let Some((ts, slope, net)) = detect_sram_leak_slope(&tr.sram_samples, config) {
            let sev = sev_if(slope >= config.sram_leak_kb_per_min.saturating_mul(4));
            events.push(ev(
                device,
                ts,
                AnomalyKind::SramLeak,
                sev,
                i64::from(slope),
                i64::from(config.sram_leak_kb_per_min),
                format!(
                    "SRAM leak slope +{slope}KiB/min (net +{net}KiB over {} samples)",
                    tr.sram_samples.len()
                ),
            ));
        }
    }

    events.sort_by(|a, b| {
        a.now_ms
            .cmp(&b.now_ms)
            .then_with(|| a.device_id.cmp(&b.device_id))
            .then_with(|| a.kind.cmp(&b.kind))
    });

    let span_ms = match (first_ms, last_ms) {
        (Some(a), Some(b)) => b.saturating_sub(a),
        _ => 0,
    };

    Ok(AnomalyReport {
        entries_scanned: entries.len(),
        boards_scanned: trackers.len(),
        span_ms,
        events,
    })
}

#[allow(clippy::too_many_arguments)]
fn check_latency_spike(
    ema: &mut Option<u32>,
    val_us: u32,
    label: &str,
    kind: AnomalyKind,
    device: &str,
    ts: u64,
    spike_thresh_pm: u16,
    events: &mut Vec<AnomalyEvent>,
) -> bool {
    if val_us == 0 {
        return false;
    }
    let Some(base) = *ema else {
        *ema = Some(val_us);
        return false;
    };
    if val_us > base && base > 0 {
        let spike_pm = ((u64::from(val_us - base) * 1_000) / u64::from(base)) as u32;
        if spike_pm >= u32::from(spike_thresh_pm) {
            let sev = sev_if(spike_pm >= u32::from(spike_thresh_pm) * 2);
            events.push(ev(
                device,
                ts,
                kind,
                sev,
                i64::from(val_us),
                i64::from(base),
                format!(
                    "{label} spiked {base}us -> {val_us}us (+{}.{}%)",
                    spike_pm / 10,
                    spike_pm % 10
                ),
            ));
            return true;
        }
    }
    *ema = Some(ema_u32(base, val_us));
    false
}

#[allow(clippy::too_many_arguments)]
fn check_drop_burst(
    prev_slot: &mut Option<u32>,
    total: u32,
    label: &str,
    kind: AnomalyKind,
    device: &str,
    ts: u64,
    threshold: u32,
    events: &mut Vec<AnomalyEvent>,
) {
    if let Some(prev) = *prev_slot {
        let delta = if total >= prev { total - prev } else { total };
        if delta >= threshold {
            let sev = sev_if(delta >= threshold.saturating_mul(3));
            events.push(ev(
                device,
                ts,
                kind,
                sev,
                i64::from(delta),
                i64::from(threshold),
                format!("{label} burst +{delta} (total {total})"),
            ));
        }
    }
    *prev_slot = Some(total);
}

fn check_thermal_crit(
    tr: &mut BoardTracker,
    device: &str,
    ts: u64,
    temp_c_x10: i16,
    config: &AnomalyConfig,
    events: &mut Vec<AnomalyEvent>,
) {
    tr.last_temp_c_x10 = Some(temp_c_x10);
    if temp_c_x10 >= config.thermal_crit_c_x10 {
        if !tr.in_thermal_crit {
            tr.in_thermal_crit = true;
            tr.last_thermal_event_ms = Some(ts);
            let crit = config.thermal_crit_c_x10;
            events.push(ev(
                device,
                ts,
                AnomalyKind::ThermalThrottle,
                AnomalySeverity::Crit,
                i64::from(temp_c_x10),
                i64::from(crit),
                format!(
                    "chip temperature {}.{}C breached critical threshold {}.{}C",
                    temp_c_x10 / 10,
                    temp_c_x10.unsigned_abs() % 10,
                    crit / 10,
                    crit.unsigned_abs() % 10
                ),
            ));
        }
    } else if temp_c_x10 < config.thermal_warn_c_x10 {
        tr.in_thermal_crit = false;
    }
}

/// Pure `i128` ordinary-least-squares slope in KiB/minute over `(now_ms, sram_used_kb)`.
fn detect_sram_leak_slope(
    samples: &[(u64, u32)],
    config: &AnomalyConfig,
) -> Option<(u64, u32, u32)> {
    if samples.len() < 3 {
        return None;
    }
    let (t0, y0) = samples[0];
    let &(t_last, y_last) = samples.last()?;
    if t_last <= t0 || y_last <= y0 {
        return None;
    }
    let net_delta_kb = y_last - y0;
    if net_delta_kb < config.sram_leak_min_delta_kb {
        return None;
    }

    let mut rises = 0usize;
    for win in samples.windows(2) {
        if win[1].1 > win[0].1 {
            rises += 1;
        }
    }
    if rises * 2 < samples.len() - 1 {
        return None;
    }

    let n = samples.len() as i128;
    let mut sum_x: i128 = 0;
    let mut sum_y: i128 = 0;
    let mut sum_xx: i128 = 0;
    let mut sum_xy: i128 = 0;
    for &(t, y) in samples {
        let x = i128::from(t.saturating_sub(t0));
        let yi = i128::from(y);
        sum_x += x;
        sum_y += yi;
        sum_xx += x * x;
        sum_xy += x * yi;
    }
    let denom = n * sum_xx - sum_x * sum_x;
    let numer = n * sum_xy - sum_x * sum_y;
    if denom <= 0 || numer <= 0 {
        return None;
    }
    let slope_kb_per_min_i128 = (numer * 60_000 + denom / 2) / denom;
    let slope_kb_per_min = u32::try_from(slope_kb_per_min_i128).unwrap_or(u32::MAX);
    if slope_kb_per_min >= config.sram_leak_kb_per_min {
        Some((t_last, slope_kb_per_min, net_delta_kb))
    } else {
        None
    }
}

#[inline]
fn ema_u32(prev: u32, sample: u32) -> u32 {
    let p = u64::from(prev);
    let s = u64::from(sample);
    ((p * 7 + s + 4) >> 3) as u32
}

#[inline]
fn sev_if(is_crit: bool) -> AnomalySeverity {
    if is_crit {
        AnomalySeverity::Crit
    } else {
        AnomalySeverity::Warn
    }
}

fn ev(
    dev: &str,
    now_ms: u64,
    kind: AnomalyKind,
    severity: AnomalySeverity,
    observed: i64,
    baseline: i64,
    detail: String,
) -> AnomalyEvent {
    AnomalyEvent {
        device_id: dev.to_string(),
        now_ms,
        kind,
        severity,
        observed,
        baseline,
        detail,
    }
}

fn write_ascii_row(out: &mut String, cells: &[&str; 5], widths: &[usize; 5]) {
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
