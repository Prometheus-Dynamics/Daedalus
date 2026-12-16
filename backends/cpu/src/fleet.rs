//! Host-side multi-device telemetry aggregator ([`FleetTelemetry`]) consuming decoded
//! [`ChipWireFrame`] reports (`0x01..=0x0C`) keyed by `device_id`.

use alloc::collections::{BTreeMap, VecDeque};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{
    BootMetrics, Camera3aMetrics, CameraMetrics, ColorBlobMetrics, CycleProfile, DeviceStats,
    DisplayMetrics, FaultEvent, FlowMetrics, LinkMetrics, MultiTagPoseMetrics, ParamError,
    PipelineBudgetReport, PoseMetrics, PowerBudgetMetrics, PowerMetrics, SafetyWatchdogMetrics,
    Scalar, SensorMetrics, StageMetricsReport, StageTimeline, StereoMetrics, StrBuf, StreamInfo,
    SystemMetrics, VisionMetrics, VisualOdometryMetrics, ratio_to_permille,
};
use crate::fleet_alerts::AlertThresholds;
pub use crate::fleet_alerts::BoardCountSummary;
use crate::param_host::{ChipWireFrame, decode_chip_frame};

/// Maximum bounded historical telemetry samples retained per board for live sparkline graphs.
pub const TELEMETRY_HISTORY_CAP: usize = 60;

/// Compact historical telemetry sample retained in [`DeviceRecord::history`] for live FPS and
/// `AVG / P99` latency sparkline graphs (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TelemetrySample {
    pub now_ms: u64,
    pub fps_x10: u32,
    pub avg_us: u32,
    pub p99_us: u32,
}

/// Latest observed telemetry, parameter state, and drained fault history for one remote device.
#[derive(Clone, Debug, PartialEq)]
pub struct DeviceRecord {
    pub device_id: String,
    pub last_seen_ms: u64,
    pub frames_received: u64,
    pub device_stats: Option<DeviceStats>,
    pub history: VecDeque<TelemetrySample>,
    pub system_metrics: Option<SystemMetrics>,
    pub stream_info: Option<StreamInfo>,
    pub power_metrics: Option<PowerMetrics>,
    pub link_metrics: Option<LinkMetrics>,
    pub sensor_metrics: Option<SensorMetrics>,
    pub boot_metrics: Option<BootMetrics>,
    pub camera_metrics: Option<CameraMetrics>,
    pub vision_metrics: Option<VisionMetrics>,
    pub stage_timeline: Option<StageTimeline>,
    pub pose_metrics: Option<PoseMetrics>,
    pub cycle_profile: Option<CycleProfile>,
    pub flow_metrics: Option<FlowMetrics>,
    pub display_metrics: Option<DisplayMetrics>,
    pub stereo_metrics: Option<StereoMetrics>,
    pub color_blob_metrics: Option<ColorBlobMetrics>,
    pub vo_metrics: Option<VisualOdometryMetrics>,
    pub camera_3a_metrics: Option<Camera3aMetrics>,
    pub multi_tag_pose_metrics: Option<MultiTagPoseMetrics>,
    pub safety_watchdog_metrics: Option<SafetyWatchdogMetrics>,
    pub power_budget_metrics: Option<PowerBudgetMetrics>,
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
            history: VecDeque::new(),
            system_metrics: None,
            stream_info: None,
            power_metrics: None,
            link_metrics: None,
            sensor_metrics: None,
            boot_metrics: None,
            camera_metrics: None,
            vision_metrics: None,
            stage_timeline: None,
            pose_metrics: None,
            cycle_profile: None,
            flow_metrics: None,
            display_metrics: None,
            stereo_metrics: None,
            color_blob_metrics: None,
            vo_metrics: None,
            camera_3a_metrics: None,
            multi_tag_pose_metrics: None,
            safety_watchdog_metrics: None,
            power_budget_metrics: None,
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
            ChipWireFrame::DeviceStats(mut stats) => {
                crate::fleet_serial_parse::normalize_device_stats_monotonic(&mut stats);
                if let Some(prev) = rec.device_stats {
                    let rebooted =
                        (prev.uptime_s > 0 && stats.uptime_s > 0 && stats.uptime_s < prev.uptime_s)
                            || (prev.frame_count > 0
                                && stats.frame_count > 0
                                && stats.frame_count < prev.frame_count);
                    if !rebooted {
                        stats.max_us = stats.max_us.max(prev.max_us);
                    }
                }
                crate::fleet_serial_parse::normalize_device_stats_monotonic(&mut stats);
                rec.device_stats = Some(stats);
                if rec.history.len() >= TELEMETRY_HISTORY_CAP {
                    rec.history.pop_front();
                }
                rec.history.push_back(TelemetrySample {
                    now_ms,
                    fps_x10: stats.fps_x10,
                    avg_us: stats.avg_us,
                    p99_us: stats.p99_us,
                });
            }
            ChipWireFrame::SystemMetrics(sys) => rec.system_metrics = Some(sys),
            ChipWireFrame::StreamInfo(info) => rec.stream_info = Some(info),
            ChipWireFrame::PowerMetrics(pwr) => rec.power_metrics = Some(pwr),
            ChipWireFrame::LinkMetrics(link) => rec.link_metrics = Some(link),
            ChipWireFrame::SensorMetrics(sens) => rec.sensor_metrics = Some(sens),
            ChipWireFrame::BootMetrics(boot) => rec.boot_metrics = Some(boot),
            ChipWireFrame::CameraMetrics(cam) => rec.camera_metrics = Some(cam),
            ChipWireFrame::VisionMetrics(vis) => rec.vision_metrics = Some(vis),
            ChipWireFrame::StageTimeline(tl) => rec.stage_timeline = Some(tl),
            ChipWireFrame::PoseMetrics(pose) => rec.pose_metrics = Some(pose),
            ChipWireFrame::CycleProfile(cyc) => rec.cycle_profile = Some(cyc),
            ChipWireFrame::FlowMetrics(flow) => rec.flow_metrics = Some(flow),
            ChipWireFrame::DisplayMetrics(disp) => rec.display_metrics = Some(disp),
            ChipWireFrame::StereoMetrics(st) => rec.stereo_metrics = Some(st),
            ChipWireFrame::ColorBlobMetrics(cb) => rec.color_blob_metrics = Some(cb),
            ChipWireFrame::VisualOdometryMetrics(vo) => rec.vo_metrics = Some(vo),
            ChipWireFrame::Camera3aMetrics(c3a) => rec.camera_3a_metrics = Some(c3a),
            ChipWireFrame::MultiTagPoseMetrics(mp) => rec.multi_tag_pose_metrics = Some(mp),
            ChipWireFrame::SafetyWatchdogMetrics(sf) => rec.safety_watchdog_metrics = Some(sf),
            ChipWireFrame::PowerBudgetMetrics(pb) => rec.power_budget_metrics = Some(pb),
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

    fn table_rows(&self, now_ms: u64, stale_after_ms: u64) -> Vec<[String; 36]> {
        let mut rows: Vec<[String; 36]> = Vec::with_capacity(self.devices.len());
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
            let boot = match rec.boot_metrics {
                Some(b) => {
                    if b.active_slot != BootMetrics::SLOT_UNKNOWN {
                        format!(
                            "#{}/{}/S{}",
                            b.boot_count,
                            b.reset_reason.as_str(),
                            b.active_slot
                        )
                    } else {
                        format!("#{}", b.boot_count) + "/" + b.reset_reason.as_str()
                    }
                }
                None => "-".to_string(),
            };
            let cam = match rec.camera_metrics {
                Some(c) => format!(
                    "{}x{}@{}/Y{}",
                    c.width,
                    c.height,
                    fmt_tenths(u32::from(c.sensor_fps_x10)),
                    c.mean_luma
                ),
                None => "-".to_string(),
            };
            let vis = match rec.vision_metrics {
                Some(v) => format!(
                    "{}/{}T/{}ms",
                    v.mode_str(),
                    v.detected_count,
                    fmt_ms_tenths(v.active_us())
                ),
                None => "-".to_string(),
            };
            let stg = match rec.stage_timeline {
                Some(t) if !t.is_empty() => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = t.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                _ => "-".to_string(),
            };
            let pose = match rec.pose_metrics {
                Some(p) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = p.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let cyc = match rec.cycle_profile {
                Some(c) if !c.is_empty() => {
                    let mut hud = StrBuf::<160>::new();
                    let _ = c.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                _ => "-".to_string(),
            };
            let flow = match rec.flow_metrics {
                Some(f) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = f.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let disp = match rec.display_metrics {
                Some(d) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = d.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let stereo = match rec.stereo_metrics {
                Some(s) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = s.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let blob = match rec.color_blob_metrics {
                Some(b) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = b.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let vo = match rec.vo_metrics {
                Some(v) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = v.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let c3a = match rec.camera_3a_metrics {
                Some(c) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = c.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let mpose = match rec.multi_tag_pose_metrics {
                Some(m) => {
                    let mut hud = StrBuf::<96>::new();
                    let _ = m.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let safe = match rec.safety_watchdog_metrics {
                Some(sf) => {
                    let mut hud = StrBuf::<64>::new();
                    let _ = sf.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
            };
            let pbud = match rec.power_budget_metrics {
                Some(pb) => {
                    let mut hud = StrBuf::<80>::new();
                    let _ = pb.format_hud(&mut hud);
                    hud.as_str().to_string()
                }
                None => "-".to_string(),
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
                boot,
                cam,
                vis,
                stg,
                pose,
                cyc,
                flow,
                disp,
                stereo,
                blob,
                vo,
                c3a,
                mpose,
                safe,
                pbud,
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

    /// Computes a deterministic per-board diff comparing `self` (candidate) against `baseline`
    /// across FPS, `AVG / P50 / P90 / P99 / MAX` latency (omitting `min`), heap, and tag hits.
    pub fn diff_fleet(&self, baseline: &FleetTelemetry) -> crate::fleet_diff::FleetDiff {
        crate::fleet_diff::FleetDiff::compare(baseline, self)
    }

    /// Renders a deterministic Markdown per-board diff comparing `self` (candidate) against
    /// `baseline` (strictly omitting `min`).
    pub fn diff_fleet_markdown(&self, baseline: &FleetTelemetry) -> String {
        self.diff_fleet(baseline).to_markdown()
    }

    /// Renders deterministic RFC 8259 JSON per-board deltas comparing `self` (candidate) against
    /// `baseline` (strictly omitting `min`).
    pub fn diff_fleet_json(&self, baseline: &FleetTelemetry) -> String {
        self.diff_fleet(baseline).to_json()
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
        crate::fleet_json::fleet_to_json(self, now_ms, stale_after_ms)
    }

    /// Serializes a compact single-line live web-UI status JSON payload (FPS,
    /// `AVG / P50 / P90 / P99 / MAX` latency strictly omitting `min`, CPU%, temp, SRAM/PSRAM,
    /// stage breakdown, 6-DOF pose, optical flow, and alert badges).
    pub fn to_web_status_json(
        &self,
        now_ms: u64,
        stale_after_ms: u64,
        thresholds: Option<&AlertThresholds>,
    ) -> String {
        crate::fleet_web::to_web_status_json(self, now_ms, stale_after_ms, thresholds)
    }

    /// Serializes a Server-Sent Events (SSE) frame (`id:`, `event: fleet_status`, `retry: 1000`,
    /// `data: <web status JSON>\n\n`) ready to stream directly to web dashboards.
    pub fn to_sse_frame(
        &self,
        event_id: u64,
        now_ms: u64,
        stale_after_ms: u64,
        thresholds: Option<&AlertThresholds>,
    ) -> String {
        crate::fleet_web::to_sse_frame(self, event_id, now_ms, stale_after_ms, thresholds)
    }

    /// Serializes an SSE frame with a custom event name (CR/LF-sanitized) and optional `retry:`
    /// interval in milliseconds.
    pub fn to_sse_frame_named(
        &self,
        event: &str,
        event_id: u64,
        retry_ms: Option<u32>,
        now_ms: u64,
        stale_after_ms: u64,
        thresholds: Option<&AlertThresholds>,
    ) -> String {
        crate::fleet_web::to_sse_frame_named(
            self,
            event,
            event_id,
            retry_ms,
            now_ms,
            stale_after_ms,
            thresholds,
        )
    }

    /// Generates a compact (`< 16 KiB`), zero-dependency, self-contained single-file dark-mode
    /// live web dashboard connecting via native `EventSource(sse_endpoint)` to
    /// [`Self::to_sse_frame`].
    pub fn render_live_web_app_html(sse_endpoint: &str) -> String {
        crate::fleet_web::render_live_web_app_html(sse_endpoint)
    }

    /// Exports a static `< 16 KiB` web-bundle directory (`index.html`, `app.css`, `app.js`) wired
    /// to `/events` and `/api/status`, rejecting symlinks and path traversal.
    pub fn write_web_bundle_assets<P: AsRef<std::path::Path>>(
        out_dir: P,
    ) -> Result<crate::fleet_web_bundle::WebBundleAssetsReport, crate::fleet_log::FleetLogError>
    {
        crate::fleet_web_bundle::write_web_bundle_assets(out_dir)
    }

    /// Exports a static `< 16 KiB` web-bundle directory (`index.html`, `app.css`, `app.js`) with
    /// explicit SSE and JSON status endpoints, rejecting symlinks and path traversal.
    pub fn write_web_bundle_assets_with_endpoints<P: AsRef<std::path::Path>>(
        out_dir: P,
        sse_endpoint: &str,
        status_endpoint: &str,
    ) -> Result<crate::fleet_web_bundle::WebBundleAssetsReport, crate::fleet_log::FleetLogError>
    {
        crate::fleet_web_bundle::write_web_bundle_assets_with_endpoints(
            out_dir,
            sse_endpoint,
            status_endpoint,
        )
    }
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

const TABLE_HEADERS: [&str; 36] = [
    "DEVICE", "STATUS", "STREAM", "FPS", "AVGms", "P50ms", "P90ms", "P99ms", "MAXms", "CPU%",
    "SRAM_K", "PSRAM_K", "PWR_mW", "LINK_KB", "SENS", "BOOT", "CAM", "VIS", "STG", "POSE", "CYC",
    "FLOW", "DISP", "STEREO", "BLOB", "VO", "3A", "MPOSE", "SAFE", "PBUD", "TEMP_C", "HEAP_K",
    "OVERRUNS", "FAULTS", "PARAMS", "AGE_ms",
];

fn write_row(out: &mut String, cells: &[&str; 36], widths: &[usize; 36]) {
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
