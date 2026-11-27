//! Host-side multi-device telemetry aggregator ([`FleetTelemetry`]) consuming decoded
//! [`ChipWireFrame`] reports (`0x01..=0x0B`) keyed by `device_id`.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{
    DeviceStats, FaultEvent, LinkMetrics, ParamError, PipelineBudgetReport, PowerMetrics, Scalar,
    SensorMetrics, StageMetricsReport, StageStat, StrBuf, StreamInfo, SystemMetrics,
    ratio_to_permille,
};
use crate::fleet_alerts::AlertThresholds;
pub use crate::fleet_alerts::BoardCountSummary;
use crate::param_host::{ChipWireFrame, decode_chip_frame};

/// Latest observed telemetry, parameter state, and drained fault history for one remote device.
#[derive(Clone, Debug, PartialEq)]
pub struct DeviceRecord {
    pub device_id: String,
    pub last_seen_ms: u64,
    pub frames_received: u64,
    pub device_stats: Option<DeviceStats>,
    pub system_metrics: Option<SystemMetrics>,
    pub stream_info: Option<StreamInfo>,
    pub power_metrics: Option<PowerMetrics>,
    pub link_metrics: Option<LinkMetrics>,
    pub sensor_metrics: Option<SensorMetrics>,
    pub budget: Option<PipelineBudgetReport>,
    pub stage_metrics: Option<StageMetricsReport>,
    pub params: BTreeMap<u16, Scalar>,
    pub fault_total: u32,
    pub fault_dropped: u32,
    pub faults: Vec<FaultEvent>,
}

impl DeviceRecord {
    fn new(device_id: &str, now_ms: u64) -> Self {
        Self {
            device_id: device_id.to_string(),
            last_seen_ms: now_ms,
            frames_received: 0,
            device_stats: None,
            system_metrics: None,
            stream_info: None,
            power_metrics: None,
            link_metrics: None,
            sensor_metrics: None,
            budget: None,
            stage_metrics: None,
            params: BTreeMap::new(),
            fault_total: 0,
            fault_dropped: 0,
            faults: Vec::new(),
        }
    }

    /// Returns `true` when `now_ms - last_seen_ms > stale_after_ms`.
    pub fn is_stale(&self, now_ms: u64, stale_after_ms: u64) -> bool {
        now_ms.saturating_sub(self.last_seen_ms) > stale_after_ms
    }

    /// Age in milliseconds since the most recent ingested frame.
    pub fn age_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.last_seen_ms)
    }

    /// Smoothed CPU load in permille (`0..=1000`, e.g. `642` = `64.2%`): prefers aggregate
    /// per-core utilization from tag `0x07` [`SystemMetrics`] when present, falling back to
    /// `0x02` [`PipelineBudgetReport`] (`frame.ema_us / target_us`).
    pub fn cpu_load_permille(&self) -> Option<u16> {
        if let Some(pm) = self.system_metrics.and_then(|s| s.aggregate_cpu_permille()) {
            return Some(pm);
        }
        let budget = self.budget.as_ref()?;
        if budget.target_us == 0 || budget.frame.count == 0 {
            return None;
        }
        Some(ratio_to_permille(budget.frame.ema_us, budget.target_us))
    }
}

/// Deterministic host-side aggregator tracking live telemetry across a fleet of MCU devices.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FleetTelemetry {
    devices: BTreeMap<String, DeviceRecord>,
}

impl FleetTelemetry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.devices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.devices.is_empty()
    }

    pub fn device(&self, device_id: &str) -> Option<&DeviceRecord> {
        self.devices.get(device_id)
    }

    /// Iterates devices in deterministic lexicographical `device_id` order.
    pub fn devices(&self) -> impl Iterator<Item = (&str, &DeviceRecord)> {
        self.devices.iter().map(|(id, rec)| (id.as_str(), rec))
    }

    pub fn remove(&mut self, device_id: &str) -> Option<DeviceRecord> {
        self.devices.remove(device_id)
    }

    /// Records a decoded [`ChipWireFrame`] (`0x01..=0x08`) for `device_id` at host time `now_ms`.
    pub fn ingest(&mut self, device_id: &str, now_ms: u64, frame: ChipWireFrame) {
        let rec = self
            .devices
            .entry(device_id.to_string())
            .or_insert_with(|| DeviceRecord::new(device_id, now_ms));
        rec.last_seen_ms = now_ms;
        rec.frames_received = rec.frames_received.saturating_add(1);
        match frame {
            ChipWireFrame::StageMetrics(report) => rec.stage_metrics = Some(report),
            ChipWireFrame::PipelineBudget(report) => rec.budget = Some(report),
            ChipWireFrame::DeviceStats(stats) => rec.device_stats = Some(stats),
            ChipWireFrame::SystemMetrics(sys) => rec.system_metrics = Some(sys),
            ChipWireFrame::StreamInfo(info) => rec.stream_info = Some(info),
            ChipWireFrame::PowerMetrics(pwr) => rec.power_metrics = Some(pwr),
            ChipWireFrame::LinkMetrics(link) => rec.link_metrics = Some(link),
            ChipWireFrame::SensorMetrics(sens) => rec.sensor_metrics = Some(sens),
            ChipWireFrame::ParamSnapshot(entries) => {
                rec.params.clear();
                for u in entries {
                    rec.params.insert(u.id, u.value);
                }
            }
            ChipWireFrame::ParamPatch(entries) => {
                for u in entries {
                    rec.params.insert(u.id, u.value);
                }
            }
            ChipWireFrame::FaultLog(report) => {
                if report.total_recorded < rec.fault_total {
                    rec.faults.clear();
                }
                rec.fault_total = report.total_recorded;
                rec.fault_dropped = report.dropped;
                for event in report.events {
                    if !rec.faults.iter().any(|seen| seen.seq == event.seq) {
                        rec.faults.push(event);
                    }
                }
            }
        }
    }

    /// Decodes raw wire bytes via [`decode_chip_frame`] and ingests the frame for `device_id`.
    pub fn ingest_bytes(
        &mut self,
        device_id: &str,
        now_ms: u64,
        raw: &[u8],
    ) -> Result<ChipWireFrame, ParamError> {
        let frame = decode_chip_frame(raw)?;
        self.ingest(device_id, now_ms, frame.clone());
        Ok(frame)
    }

    /// Returns sorted `device_id`s whose `last_seen_ms` exceeds `stale_after_ms`.
    pub fn stale_devices(&self, now_ms: u64, stale_after_ms: u64) -> Vec<&str> {
        self.devices
            .iter()
            .filter(|(_, rec)| rec.is_stale(now_ms, stale_after_ms))
            .map(|(id, _)| id.as_str())
            .collect()
    }

    fn table_rows(&self, now_ms: u64, stale_after_ms: u64) -> Vec<[String; 21]> {
        let mut rows: Vec<[String; 21]> = Vec::with_capacity(self.devices.len());
        for (id, rec) in &self.devices {
            let status = if rec.is_stale(now_ms, stale_after_ms) {
                "STALE"
            } else {
                "OK"
            };
            let stream = match rec.stream_info {
                Some(info) => format!("{}x{}/{}T", info.width, info.height, info.detected_count),
                None => "-".to_string(),
            };
            let (fps, avg, p50, p90, p99, max, heap_k) = match rec.device_stats {
                Some(s) => (
                    fmt_tenths(s.fps_x10),
                    fmt_ms_tenths(s.avg_us),
                    fmt_ms_tenths(s.p50_us),
                    fmt_ms_tenths(s.p90_us),
                    fmt_ms_tenths(s.p99_us),
                    fmt_ms_tenths(s.max_us),
                    format!("{}", s.heap_used_bytes.saturating_add(512) >> 10),
                ),
                None => (
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                ),
            };
            let cpu = match rec.cpu_load_permille() {
                Some(pm) => fmt_tenths(u32::from(pm)),
                None => "-".to_string(),
            };
            let (sram_k, psram_k) = match rec.system_metrics {
                Some(sys) => (
                    fmt_mem_kb(sys.sram_used_kb, sys.sram_total_kb),
                    fmt_mem_kb(sys.psram_used_kb, sys.psram_total_kb),
                ),
                None => ("-".to_string(), "-".to_string()),
            };
            let pwr_mw = match rec.power_metrics {
                Some(p) => format!("{}", p.power_mw),
                None => "-".to_string(),
            };
            let link_kb = match rec.link_metrics {
                Some(l) => format!(
                    "{}/{}",
                    l.tx_bps.saturating_add(500) / 1_000,
                    l.rx_bps.saturating_add(500) / 1_000
                ),
                None => "-".to_string(),
            };
            let sens = match rec.sensor_metrics {
                Some(s) if !s.is_empty() => {
                    let mut hud = StrBuf::<64>::new();
                    let _ = s.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                _ => "-".to_string(),
            };
            let temp_c = match rec
                .system_metrics
                .and_then(|s| s.chip_temp_c_x10())
                .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
            {
                Some(t) => fmt_signed_tenths(i32::from(t)),
                None => "-".to_string(),
            };
            let overruns = match &rec.budget {
                Some(b) => format!("{}", b.overruns),
                None => "-".to_string(),
            };
            let faults = format!("{}", rec.fault_total);
            let params = format!("{}", rec.params.len());
            let age = format!("{}", rec.age_ms(now_ms));
            rows.push([
                id.clone(),
                status.to_string(),
                stream,
                fps,
                avg,
                p50,
                p90,
                p99,
                max,
                cpu,
                sram_k,
                psram_k,
                pwr_mw,
                link_kb,
                sens,
                temp_c,
                heap_k,
                overruns,
                faults,
                params,
                age,
            ]);
        }
        rows
    }

    /// Renders a deterministic, column-aligned ASCII status table sorted by `device_id`.
    pub fn format_table(&self, now_ms: u64, stale_after_ms: u64) -> String {
        let rows = self.table_rows(now_ms, stale_after_ms);
        let mut widths = TABLE_HEADERS.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }

        let mut out = String::new();
        write_row(&mut out, &TABLE_HEADERS, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown status table sorted by `device_id`.
    pub fn format_markdown(&self, now_ms: u64, stale_after_ms: u64) -> String {
        let rows = self.table_rows(now_ms, stale_after_ms);
        let mut out = String::new();
        out.push('|');
        for h in TABLE_HEADERS {
            let _ = write!(out, " {h} |");
        }
        out.push_str("\n|");
        for (idx, _) in TABLE_HEADERS.iter().enumerate() {
            if idx < 3 {
                out.push_str(" --- |");
            } else {
                out.push_str(" ---: |");
            }
        }
        out.push('\n');
        for row in &rows {
            out.push('|');
            for cell in row {
                let _ = write!(out, " {cell} |");
            }
            out.push('\n');
        }
        out
    }

    /// Builds a Stretch-Ladder comparison matrix from the current fleet snapshot.
    pub fn bench_table(&self) -> crate::fleet_bench::FleetBenchTable {
        crate::fleet_bench::FleetBenchTable::from_fleet(self)
    }

    /// Renders deterministic OpenMetrics 1.0 text exposition output (sorted by `device_id`,
    /// terminated with `# EOF\n`, zero external crates).
    pub fn format_openmetrics(&self) -> String {
        crate::fleet_openmetrics::format_openmetrics(self)
    }

    /// Renders deterministic Prometheus 0.0.4 text exposition output (sorted by `device_id`,
    /// zero external crates).
    pub fn format_prometheus(&self) -> String {
        crate::fleet_openmetrics::format_prometheus(self)
    }

    /// Renders deterministic RFC 4180 CSV (sorted by `device_id`, CRLF line endings, proper
    /// quoting/escaping, strictly omitting `min` latency).
    pub fn to_csv(&self, now_ms: u64, stale_after_ms: u64) -> String {
        crate::fleet_csv::fleet_to_csv(self, now_ms, stale_after_ms)
    }

    /// Renders a deterministic ANSI / Unicode live terminal dashboard showing per-board health,
    /// inline Unicode progress bars and sparklines (`▁▂▃▄▅▆▇█`), per-core CPU%, chip/sensor
    /// temperatures, SRAM/PSRAM, stream resolution/tier, power draw, and `AVG/P50/P90/P99/MAX`
    /// latency (omitting `min`). Emits zero ANSI escape codes when `use_color` is `false`.
    pub fn render_terminal_dashboard(
        &self,
        now_ms: u64,
        stale_after_ms: u64,
        use_color: bool,
    ) -> String {
        crate::fleet_dashboard::render_terminal_dashboard(self, now_ms, stale_after_ms, use_color)
    }

    /// Renders a self-contained single-file dark-mode HTML+SVG fleet report (zero external
    /// assets/CDNs) with responsive per-board cards, inline SVG latency sparklines, per-core
    /// CPU/SRAM/PSRAM/temperature bars, Stretch-Ladder badges, HTML-escaped identifiers, and
    /// `AVG / P50 / P90 / P99 / MAX` latency (strictly omitting `min`).
    pub fn render_html_report(&self, now_ms: u64, stale_after_ms: u64) -> String {
        crate::fleet_html::render_html_report(self, now_ms, stale_after_ms)
    }

    /// Computes a concise `total / online / stale / healthy / warn / crit` rollup across all
    /// known boards at host timestamp `now_ms`.
    pub fn board_count_summary(
        &self,
        now_ms: u64,
        stale_after_ms: u64,
        thresholds: Option<&AlertThresholds>,
    ) -> BoardCountSummary {
        crate::fleet_alerts::compute_board_count_summary(self, now_ms, stale_after_ms, thresholds)
    }

    /// Serializes a deterministic RFC 8259 JSON snapshot of the entire fleet (`now_ms`,
    /// `stale_after_ms`, and `devices` sorted lexicographically by `device_id`) without external
    /// serialization crates.
    pub fn to_json(&self, now_ms: u64, stale_after_ms: u64) -> String {
        let mut out = String::new();
        let _ = write!(
            out,
            "{{\"now_ms\":{now_ms},\"stale_after_ms\":{stale_after_ms},\"devices\":["
        );
        for (idx, (id, rec)) in self.devices.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            write_device_json(&mut out, id, rec, now_ms, stale_after_ms);
        }
        out.push_str("]}");
        out
    }
}

fn write_device_json(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    let status = if stale { "STALE" } else { "OK" };
    out.push_str("{\"device_id\":");
    write_json_str(out, id);
    let _ = write!(
        out,
        ",\"status\":\"{status}\",\"stale\":{stale},\"last_seen_ms\":{},\"age_ms\":{},\"frames_received\":{},\"cpu_load_permille\":",
        rec.last_seen_ms,
        rec.age_ms(now_ms),
        rec.frames_received
    );
    write_opt_display(out, rec.cpu_load_permille());
    write_opt_obj(
        out,
        ",\"device_stats\":",
        rec.device_stats.as_ref(),
        write_device_stats_json,
    );
    write_opt_obj(
        out,
        ",\"system_metrics\":",
        rec.system_metrics.as_ref(),
        write_system_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"stream_info\":",
        rec.stream_info.as_ref(),
        write_stream_info_json,
    );
    write_opt_obj(
        out,
        ",\"power_metrics\":",
        rec.power_metrics.as_ref(),
        write_power_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"link_metrics\":",
        rec.link_metrics.as_ref(),
        write_link_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"sensor_metrics\":",
        rec.sensor_metrics.as_ref(),
        write_sensor_metrics_json,
    );
    write_opt_obj(out, ",\"budget\":", rec.budget.as_ref(), write_budget_json);
    write_opt_obj(
        out,
        ",\"stage_metrics\":",
        rec.stage_metrics.as_ref(),
        write_stage_metrics_json,
    );
    let _ = write!(
        out,
        ",\"fault_total\":{},\"fault_dropped\":{},\"faults\":[",
        rec.fault_total, rec.fault_dropped
    );
    for (idx, ev) in rec.faults.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_fault_json(out, ev);
    }
    out.push_str("],\"params\":{");
    for (idx, (param_id, val)) in rec.params.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "\"{param_id}\":");
        write_scalar_json(out, *val);
    }
    out.push_str("}}");
}

fn write_device_stats_json(out: &mut String, s: &DeviceStats) {
    let _ = write!(
        out,
        "{{\"fps_x10\":{},\"avg_us\":{},\"p50_us\":{},\"p90_us\":{},\"p99_us\":{},\"max_us\":{},\"heap_used_bytes\":{},\"heap_free_bytes\":{},\"uptime_s\":{},\"frame_count\":{},\"drop_count\":{},\"temp_c_x10\":",
        s.fps_x10,
        s.avg_us,
        s.p50_us,
        s.p90_us,
        s.p99_us,
        s.max_us,
        s.heap_used_bytes,
        s.heap_free_bytes,
        s.uptime_s,
        s.frame_count,
        s.drop_count
    );
    match s.temp_c_x10() {
        Some(t) => {
            let _ = write!(out, "{t}");
        }
        None => out.push_str("null"),
    }
    let _ = write!(
        out,
        ",\"cpu_mhz\":{},\"active_cores\":{}}}",
        s.cpu_mhz, s.active_cores
    );
}

fn write_system_metrics_json(out: &mut String, s: &SystemMetrics) {
    let count = usize::from(s.core_count).min(SystemMetrics::MAX_CORES);
    let _ = write!(out, "{{\"core_count\":{},\"core_permille\":[", count);
    for (idx, &pm) in s.core_permille[..count].iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{pm}");
    }
    let _ = write!(
        out,
        "],\"sram_used_kb\":{},\"sram_total_kb\":{},\"psram_used_kb\":{},\"psram_total_kb\":{},\"chip_temp_c_x10\":",
        s.sram_used_kb, s.sram_total_kb, s.psram_used_kb, s.psram_total_kb
    );
    match s.chip_temp_c_x10() {
        Some(t) => {
            let _ = write!(out, "{t}");
        }
        None => out.push_str("null"),
    }
    out.push_str(",\"sensor_temp_c_x10\":");
    match s.sensor_temp_c_x10() {
        Some(t) => {
            let _ = write!(out, "{t}");
        }
        None => out.push_str("null"),
    }
    out.push('}');
}

fn write_stream_info_json(out: &mut String, info: &StreamInfo) {
    let mut fourcc_len = 4;
    while fourcc_len > 0 && info.fourcc[fourcc_len - 1] == b' ' {
        fourcc_len -= 1;
    }
    let mut fourcc = String::with_capacity(fourcc_len);
    for &b in &info.fourcc[..fourcc_len] {
        fourcc.push(if (0x20..=0x7e).contains(&b) {
            b as char
        } else {
            '?'
        });
    }
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"fourcc\":",
        info.width, info.height
    );
    write_json_str(out, &fourcc);
    let _ = write!(
        out,
        ",\"detected_count\":{},\"flags\":{},\"live_camera\":{},\"full_search\":{},\"tier_met_fps\":{}}}",
        info.detected_count,
        info.flags,
        info.is_live_camera(),
        info.is_full_search(),
        info.tier_met_fps
    );
}

fn write_power_metrics_json(out: &mut String, p: &PowerMetrics) {
    let _ = write!(
        out,
        "{{\"bus_mv\":{},\"current_ma\":{},\"power_mw\":{},\"energy_uwh\":{},\"energy_mwh\":{},\"peak_power_mw\":{},\"flags\":{},\"charging\":{},\"overcurrent\":{},\"undervolt\":{}}}",
        p.bus_mv,
        p.current_ma,
        p.power_mw,
        p.energy_uwh,
        p.energy_mwh(),
        p.peak_power_mw,
        p.flags,
        p.is_charging(),
        p.is_overcurrent(),
        p.is_undervolt()
    );
}

fn write_link_metrics_json(out: &mut String, l: &LinkMetrics) {
    let _ = write!(
        out,
        "{{\"tx_bps\":{},\"rx_bps\":{},\"tx_frames\":{},\"rx_frames\":{},\"rx_errors\":{},\"busy_drops\":{},\"reconnects\":{},\"flags\":{},\"rtt_us\":{},\"connected\":{},\"degraded\":{}}}",
        l.tx_bps,
        l.rx_bps,
        l.tx_frames,
        l.rx_frames,
        l.rx_errors,
        l.busy_drops,
        l.reconnects,
        l.flags,
        l.rtt_us,
        l.is_connected(),
        l.is_degraded()
    );
}

fn write_sensor_metrics_json(out: &mut String, s: &SensorMetrics) {
    out.push_str("{\"roll_cdeg\":");
    write_opt_display(out, s.roll_cdeg());
    out.push_str(",\"pitch_cdeg\":");
    write_opt_display(out, s.pitch_cdeg());
    out.push_str(",\"yaw_cdeg\":");
    write_opt_display(out, s.yaw_cdeg());
    out.push_str(",\"mag_heading_cdeg\":");
    write_opt_display(out, s.mag_heading_cdeg());
    out.push_str(",\"pressure_pa\":");
    write_opt_display(out, s.pressure_pa());
    out.push_str(",\"humidity_pct_x100\":");
    write_opt_display(out, s.humidity_pct_x100());
    let _ = write!(out, ",\"flags\":{}}}", s.flags);
}

fn write_opt_display<T: core::fmt::Display>(out: &mut String, val: Option<T>) {
    match val {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_obj<T>(out: &mut String, key: &str, val: Option<&T>, f: fn(&mut String, &T)) {
    out.push_str(key);
    match val {
        Some(v) => f(out, v),
        None => out.push_str("null"),
    }
}

fn write_stage_stat_json(out: &mut String, s: &StageStat) {
    let _ = write!(
        out,
        "{{\"last_us\":{},\"min_us\":{},\"max_us\":{},\"ema_us\":{},\"count\":{}}}",
        s.last_us, s.min_us, s.max_us, s.ema_us, s.count
    );
}

fn write_budget_json(out: &mut String, b: &PipelineBudgetReport) {
    let _ = write!(
        out,
        "{{\"ema_shift\":{},\"target_us\":{},\"overruns\":{},\"max_overrun_us\":{},\"frame\":",
        b.ema_shift, b.target_us, b.overruns, b.max_overrun_us
    );
    write_stage_stat_json(out, &b.frame);
    out.push_str(",\"stages\":[");
    for (idx, st) in b.stages.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_stage_stat_json(out, st);
    }
    out.push_str("]}");
}

fn write_stage_metrics_json(out: &mut String, m: &StageMetricsReport) {
    let _ = write!(out, "{{\"ema_shift\":{},\"stages\":[", m.ema_shift);
    for (idx, st) in m.stages.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_stage_stat_json(out, st);
    }
    out.push_str("]}");
}

fn write_fault_json(out: &mut String, ev: &FaultEvent) {
    let _ = write!(
        out,
        "{{\"seq\":{},\"timestamp_us\":{},\"subsystem\":{},\"severity\":{},\"code\":{},\"detail\":{}}}",
        ev.seq, ev.timestamp_us, ev.subsystem, ev.severity, ev.code, ev.detail
    );
}

fn write_scalar_json(out: &mut String, value: Scalar) {
    match value {
        Scalar::Bool(v) => out.push_str(if v { "true" } else { "false" }),
        Scalar::I8(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I16(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I32(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I64(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U8(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U16(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U32(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U64(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::F32(v) => {
            if v.is_finite() {
                let _ = write!(out, "{v}");
            } else {
                out.push_str("null");
            }
        }
        Scalar::F64(v) => {
            if v.is_finite() {
                let _ = write!(out, "{v}");
            } else {
                out.push_str("null");
            }
        }
    }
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

fn fmt_tenths(value_x10: u32) -> String {
    format!("{}.{}", value_x10 / 10, value_x10 % 10)
}

fn fmt_signed_tenths(value_x10: i32) -> String {
    if value_x10 < 0 {
        let mag = value_x10.unsigned_abs();
        format!("-{}.{}", mag / 10, mag % 10)
    } else {
        fmt_tenths(value_x10 as u32)
    }
}

fn fmt_mem_kb(used_kb: u32, total_kb: u32) -> String {
    if total_kb > 0 {
        format!("{used_kb}/{total_kb}")
    } else if used_kb > 0 {
        format!("{used_kb}")
    } else {
        "-".to_string()
    }
}

fn fmt_ms_tenths(us: u32) -> String {
    fmt_tenths(us.saturating_add(50) / 100)
}

const TABLE_HEADERS: [&str; 21] = [
    "DEVICE", "STATUS", "STREAM", "FPS", "AVGms", "P50ms", "P90ms", "P99ms", "MAXms", "CPU%",
    "SRAM_K", "PSRAM_K", "PWR_mW", "LINK_KB", "SENS", "TEMP_C", "HEAP_K", "OVERRUNS", "FAULTS",
    "PARAMS", "AGE_ms",
];

fn write_row(out: &mut String, cells: &[&str; 21], widths: &[usize; 21]) {
    for (idx, (&cell, &width)) in cells.iter().zip(widths.iter()).enumerate() {
        if idx > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{cell:<width$}");
    }
    let trimmed_len = out.trim_end_matches(' ').len();
    out.truncate(trimmed_len);
    out.push('\n');
}
