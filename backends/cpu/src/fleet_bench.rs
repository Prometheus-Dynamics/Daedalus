//! Stretch-Ladder multi-board benchmark matrix aggregator ([`FleetBenchTable`]) over live
//! [`FleetTelemetry`] snapshots and offline NDJSON [`crate::fleet_log`] recordings.
//!
//! Aggregates telemetry by `(device_id, width, height, fourcc)` into deterministic ASCII,
//! GitHub-Flavored Markdown, and RFC 8259 JSON comparison tables showing first-class
//! `AVG / P50 / P90 / P99 / MAX` latency (no min), `FPS`, met [`PerfTier`], per-core `CPU%`,
//! peak temperatures, and `SRAM / PSRAM` headroom.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;
use std::io::BufRead;

use crate::chip::{CameraMetrics, PerfTier, StreamInfo, VisionMetrics, period_us_to_fps_x10};
use crate::fleet::{DeviceRecord, FleetTelemetry};
pub use crate::fleet_bench_diff::{BenchDiff, BenchDiffRow, BenchDiffStatus, TierChange};
pub use crate::fleet_bench_report::{TierBadge, TierRungResult, evaluate_row_badge};
use crate::fleet_log::{FleetLogError, parse_log_line};
use crate::param_host::ChipWireFrame;

/// Standard Stretch-Ladder resolution and frame-rate targets (`480p@120/240`, `720p@30/60/120`,
/// `1080p@30/60`).
pub const STRETCH_LADDER: [PerfTier; 7] = [
    PerfTier::new(640, 480, 120),
    PerfTier::new(640, 480, 240),
    PerfTier::new(1280, 720, 30),
    PerfTier::new(1280, 720, 60),
    PerfTier::new(1280, 720, 120),
    PerfTier::new(1920, 1080, 30),
    PerfTier::new(1920, 1080, 60),
];

/// Deterministic sort key grouping benchmark rows by board, resolution, and pixel format.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BenchKey {
    pub device_id: String,
    pub width: u16,
    pub height: u16,
    pub fourcc: String,
}

/// Aggregated Stretch-Ladder benchmark row for one `(device_id, width, height, fourcc)` cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BenchRow {
    pub device_id: String,
    pub width: u16,
    pub height: u16,
    pub fourcc: String,
    pub samples: u64,
    pub fps_x10: u32,
    pub avg_us: u32,
    pub p50_us: u32,
    pub p90_us: u32,
    pub p99_us: u32,
    pub max_us: u32,
    pub tier_met: Option<PerfTier>,
    pub core_count: u8,
    pub core_permille: [u16; 4],
    pub peak_chip_temp_c_x10: Option<i16>,
    pub peak_sensor_temp_c_x10: Option<i16>,
    pub sram_used_kb: u32,
    pub sram_total_kb: u32,
    pub sram_headroom_kb: u32,
    pub psram_used_kb: u32,
    pub psram_total_kb: u32,
    pub psram_headroom_kb: u32,
    pub vision_metrics: Option<VisionMetrics>,
    pub camera_metrics: Option<CameraMetrics>,
}

impl BenchRow {
    fn new(key: &BenchKey) -> Self {
        Self {
            device_id: key.device_id.clone(),
            width: key.width,
            height: key.height,
            fourcc: key.fourcc.clone(),
            samples: 0,
            fps_x10: 0,
            avg_us: 0,
            p50_us: 0,
            p90_us: 0,
            p99_us: 0,
            max_us: 0,
            tier_met: None,
            core_count: 0,
            core_permille: [0; 4],
            peak_chip_temp_c_x10: None,
            peak_sensor_temp_c_x10: None,
            sram_used_kb: 0,
            sram_total_kb: 0,
            sram_headroom_kb: 0,
            psram_used_kb: 0,
            psram_total_kb: 0,
            psram_headroom_kb: 0,
            vision_metrics: None,
            camera_metrics: None,
        }
    }

    /// Evaluates this row's Stretch-Ladder PASS/FAIL badge against `tiers`.
    pub fn stretch_ladder_badge(&self, tiers: &[PerfTier]) -> TierBadge {
        evaluate_row_badge(self, tiers)
    }

    fn merge(&mut self, rec: &DeviceRecord, tiers: &[PerfTier]) {
        self.samples = self.samples.saturating_add(1);
        if let Some(stats) = rec.device_stats {
            self.fps_x10 = stats.fps_x10;
            self.avg_us = stats.avg_us;
            self.p50_us = stats.p50_us;
            self.p90_us = stats.p90_us;
            self.p99_us = stats.p99_us;
            if self.p90_us > 0 || self.p50_us > 0 {
                self.p90_us = self.p90_us.max(self.p50_us);
            }
            if self.p99_us > 0 || self.p90_us > 0 {
                self.p99_us = self.p99_us.max(self.p90_us);
            }
            let floor = self
                .avg_us
                .max(self.p50_us)
                .max(self.p90_us)
                .max(self.p99_us)
                .max(stats.max_us);
            if floor > self.max_us {
                self.max_us = floor;
            }
            if let Some(t) = stats.temp_c_x10() {
                self.peak_chip_temp_c_x10 = Some(match self.peak_chip_temp_c_x10 {
                    Some(prev) => prev.max(t),
                    None => t,
                });
            }
        }
        if let Some(vis) = rec.vision_metrics {
            self.vision_metrics = Some(vis);
            if rec.device_stats.is_none() && self.avg_us == 0 {
                let active = vis.active_us();
                if active > 0 {
                    self.avg_us = active;
                    self.p50_us = active;
                    self.p90_us = active;
                    self.p99_us = active;
                    if active > self.max_us {
                        self.max_us = active;
                    }
                    if self.fps_x10 == 0 {
                        self.fps_x10 = period_us_to_fps_x10(active);
                    }
                }
            }
        }
        if let Some(cam) = rec.camera_metrics {
            self.camera_metrics = Some(cam);
            if rec.device_stats.is_none() && self.fps_x10 == 0 && cam.sensor_fps_x10 > 0 {
                self.fps_x10 = u32::from(cam.sensor_fps_x10);
            }
        }
        if let Some(sys) = rec.system_metrics {
            self.core_count = sys.core_count.min(4);
            self.core_permille = sys.core_permille;
            if let Some(t) = sys.chip_temp_c_x10() {
                self.peak_chip_temp_c_x10 = Some(match self.peak_chip_temp_c_x10 {
                    Some(prev) => prev.max(t),
                    None => t,
                });
            }
            if let Some(t) = sys.sensor_temp_c_x10() {
                self.peak_sensor_temp_c_x10 = Some(match self.peak_sensor_temp_c_x10 {
                    Some(prev) => prev.max(t),
                    None => t,
                });
            }
            self.sram_used_kb = sys.sram_used_kb;
            self.sram_total_kb = sys.sram_total_kb;
            self.sram_headroom_kb = sys.sram_total_kb.saturating_sub(sys.sram_used_kb);
            self.psram_used_kb = sys.psram_used_kb;
            self.psram_total_kb = sys.psram_total_kb;
            self.psram_headroom_kb = sys.psram_total_kb.saturating_sub(sys.psram_used_kb);
        }
        if self.width > 0 && self.height > 0 {
            self.tier_met = if self.avg_us > 0 {
                PerfTier::highest_met(tiers, self.width, self.height, self.avg_us)
            } else {
                rec.stream_info.and_then(|s| {
                    (s.tier_met_fps > 0).then(|| PerfTier::new(s.width, s.height, s.tier_met_fps))
                })
            };
        }
    }
}

/// Deterministic Stretch-Ladder multi-board benchmark comparison table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetBenchTable {
    tiers: Vec<PerfTier>,
    rows: BTreeMap<BenchKey, BenchRow>,
}

impl Default for FleetBenchTable {
    fn default() -> Self {
        Self::new()
    }
}

impl FleetBenchTable {
    /// Creates an empty matrix using [`STRETCH_LADDER`].
    pub fn new() -> Self {
        Self::with_tiers(&STRETCH_LADDER)
    }

    /// Creates an empty matrix evaluated against a custom [`PerfTier`] ladder.
    pub fn with_tiers(tiers: &[PerfTier]) -> Self {
        Self {
            tiers: tiers.to_vec(),
            rows: BTreeMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Iterates aggregated rows in deterministic `(device_id, width, height, fourcc)` order.
    pub fn rows(&self) -> impl Iterator<Item = &BenchRow> {
        self.rows.values()
    }

    /// Returns the configured Stretch-Ladder [`PerfTier`] rungs.
    pub fn tiers(&self) -> &[PerfTier] {
        &self.tiers
    }

    pub(crate) fn rows_map(&self) -> &BTreeMap<BenchKey, BenchRow> {
        &self.rows
    }

    /// Compares a `baseline` Stretch-Ladder table against a `current` table, reporting per-board /
    /// per-resolution FPS deltas, `AVG / P50 / P90 / P99 / MAX` latency percentage deltas, and
    /// [`PerfTier`] upgrades or regressions.
    pub fn diff(baseline: &Self, current: &Self) -> BenchDiff {
        BenchDiff::compute(baseline, current)
    }

    /// Looks up one cell by `(device_id, width, height, fourcc)`.
    pub fn get(&self, device_id: &str, width: u16, height: u16, fourcc: &str) -> Option<&BenchRow> {
        let key = BenchKey {
            device_id: device_id.to_string(),
            width,
            height,
            fourcc: fourcc.to_string(),
        };
        self.rows.get(&key)
    }

    /// Merges one [`DeviceRecord`] snapshot into its `(device_id, width, height, fourcc)` cell,
    /// resolving resolution from `StreamInfo` -> `VisionMetrics` -> `CameraMetrics`.
    pub fn ingest_device(&mut self, rec: &DeviceRecord) {
        let (width, height, fourcc) = if let Some(info) = rec.stream_info {
            (info.width, info.height, format_fourcc(&info))
        } else if let Some(vis) = rec.vision_metrics.filter(|v| v.width > 0 && v.height > 0) {
            (vis.width, vis.height, "VIS".to_string())
        } else if let Some(cam) = rec.camera_metrics.filter(|c| c.width > 0 && c.height > 0) {
            (cam.width, cam.height, "CAM".to_string())
        } else {
            (0, 0, String::new())
        };
        let key = BenchKey {
            device_id: rec.device_id.clone(),
            width,
            height,
            fourcc,
        };
        let row = self
            .rows
            .entry(key.clone())
            .or_insert_with(|| BenchRow::new(&key));
        row.merge(rec, &self.tiers);
    }

    /// Builds a Stretch-Ladder matrix from the latest state of every device in `fleet`.
    pub fn from_fleet(fleet: &FleetTelemetry) -> Self {
        Self::from_fleet_with_tiers(fleet, &STRETCH_LADDER)
    }

    /// Bridges live [`FleetTelemetry`] (`DeviceStats` + `VisionMetrics` + `CameraMetrics` +
    /// `SystemMetrics` + `StreamInfo`) directly into a [`FleetBenchTable`] evaluated against
    /// [`STRETCH_LADDER`].
    pub fn from_fleet_telemetry(fleet: &FleetTelemetry) -> Self {
        Self::from_fleet_telemetry_with_tiers(fleet, &STRETCH_LADDER)
    }

    /// Bridges live [`FleetTelemetry`] directly into a [`FleetBenchTable`] evaluated against a
    /// custom [`PerfTier`] ladder.
    pub fn from_fleet_telemetry_with_tiers(fleet: &FleetTelemetry, tiers: &[PerfTier]) -> Self {
        Self::from_fleet_with_tiers(fleet, tiers)
    }

    /// Builds a matrix from `fleet` evaluated against a custom [`PerfTier`] ladder.
    pub fn from_fleet_with_tiers(fleet: &FleetTelemetry, tiers: &[PerfTier]) -> Self {
        let mut table = Self::with_tiers(tiers);
        for (_, rec) in fleet.devices() {
            table.ingest_device(rec);
        }
        table
    }

    /// Replays an NDJSON [`crate::param_host::FleetLogEntry`] stream and aggregates every
    /// `(board, resolution, fourcc)` phase encountered during the session using [`STRETCH_LADDER`].
    pub fn from_log_reader<R: BufRead>(reader: R) -> Result<Self, FleetLogError> {
        Self::from_log_reader_with_tiers(reader, &STRETCH_LADDER)
    }

    /// Replays an NDJSON [`crate::param_host::FleetLogEntry`] stream against a custom [`PerfTier`]
    /// ladder.
    pub fn from_log_reader_with_tiers<R: BufRead>(
        reader: R,
        tiers: &[PerfTier],
    ) -> Result<Self, FleetLogError> {
        let mut table = Self::with_tiers(tiers);
        let mut fleet = FleetTelemetry::new();
        let mut reader = reader;
        let mut line = String::new();
        let mut line_no = 0usize;
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            line_no += 1;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let entry = parse_log_line(trimmed).map_err(|reason| FleetLogError::Parse {
                line: line_no,
                reason,
            })?;
            let frame = fleet
                .ingest_bytes(&entry.device_id, entry.now_ms, &entry.payload)
                .map_err(|error| FleetLogError::Wire {
                    line: line_no,
                    error,
                })?;
            // Snapshot into the bench matrix whenever stats, system metrics, or stream info
            // arrive and the device has an active stream (or stats) to report.
            let should_snapshot = matches!(
                frame,
                ChipWireFrame::DeviceStats(_)
                    | ChipWireFrame::SystemMetrics(_)
                    | ChipWireFrame::StreamInfo(_)
                    | ChipWireFrame::CameraMetrics(_)
                    | ChipWireFrame::VisionMetrics(_)
            );
            if should_snapshot
                && let Some(rec) = fleet.device(&entry.device_id)
                && (rec.device_stats.is_some()
                    || rec.system_metrics.is_some()
                    || rec.vision_metrics.is_some()
                    || rec.camera_metrics.is_some())
            {
                let has_res = rec.stream_info.is_some()
                    || rec
                        .vision_metrics
                        .is_some_and(|v| v.width > 0 && v.height > 0)
                    || rec
                        .camera_metrics
                        .is_some_and(|c| c.width > 0 && c.height > 0);
                if has_res {
                    table.ingest_device(rec);
                }
            }
        }
        // Include any boards that never sent a StreamInfo frame at all so nothing is dropped.
        for (_, rec) in fleet.devices() {
            if rec.stream_info.is_none()
                && (rec.device_stats.is_some() || rec.system_metrics.is_some())
            {
                table.ingest_device(rec);
            }
        }
        Ok(table)
    }

    fn formatted_rows(&self) -> Vec<[String; 13]> {
        let mut out = Vec::with_capacity(self.rows.len());
        for r in self.rows.values() {
            let stream = if r.width > 0 && r.height > 0 {
                if r.fourcc.is_empty() {
                    format!("{}x{}", r.width, r.height)
                } else {
                    format!("{}x{} {}", r.width, r.height, r.fourcc)
                }
            } else {
                "-".to_string()
            };
            let (fps, avg, p50, p90, p99, max) = if r.fps_x10 > 0 || r.max_us > 0 {
                (
                    fmt_tenths(r.fps_x10),
                    fmt_ms_tenths(r.avg_us),
                    fmt_ms_tenths(r.p50_us),
                    fmt_ms_tenths(r.p90_us),
                    fmt_ms_tenths(r.p99_us),
                    fmt_ms_tenths(r.max_us),
                )
            } else {
                (
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                )
            };
            let tier = match r.tier_met {
                Some(t) => format!("{}x{}@{}", t.width, t.height, t.target_fps),
                None => "-".to_string(),
            };
            let cores = fmt_cores(r.core_count, &r.core_permille);
            let peak_c = fmt_peak_temps(r.peak_chip_temp_c_x10, r.peak_sensor_temp_c_x10);
            let sram_free = fmt_headroom(r.sram_headroom_kb, r.sram_total_kb);
            let psram_free = fmt_headroom(r.psram_headroom_kb, r.psram_total_kb);
            out.push([
                r.device_id.clone(),
                stream,
                fps,
                avg,
                p50,
                p90,
                p99,
                max,
                tier,
                cores,
                peak_c,
                sram_free,
                psram_free,
            ]);
        }
        out
    }

    /// Renders a deterministic, column-aligned ASCII Stretch-Ladder comparison table.
    pub fn to_ascii(&self) -> String {
        const HEADERS: [&str; 13] = [
            "BOARD",
            "STREAM",
            "FPS",
            "AVGms",
            "P50ms",
            "P90ms",
            "P99ms",
            "MAXms",
            "TIER",
            "CORES%",
            "PEAK_C",
            "SRAM_FREE_K",
            "PSRAM_FREE_K",
        ];
        let rows = self.formatted_rows();
        let mut widths = HEADERS.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }
        let mut out = String::new();
        write_ascii_row(&mut out, &HEADERS, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_ascii_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown Stretch-Ladder comparison table.
    pub fn to_markdown(&self) -> String {
        const HEADERS: [&str; 13] = [
            "Board",
            "Stream",
            "FPS",
            "AVGms",
            "P50ms",
            "P90ms",
            "P99ms",
            "MAXms",
            "Tier",
            "Cores%",
            "PeakC",
            "SRAM_FreeK",
            "PSRAM_FreeK",
        ];
        let rows = self.formatted_rows();
        let mut out = String::new();
        out.push('|');
        for h in HEADERS {
            let _ = write!(out, " {h} |");
        }
        out.push('\n');
        out.push('|');
        for idx in 0..HEADERS.len() {
            if idx <= 1 || idx == 8 || idx == 9 {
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

    /// Renders a deterministic RFC 4180 CSV Stretch-Ladder snapshot (sorted by `(device_id, width,
    /// height, fourcc)`, CRLF line endings, proper quoting/escaping, strictly omitting `min`).
    pub fn to_csv(&self) -> String {
        crate::fleet_csv::bench_to_csv(self)
    }

    /// Evaluates per-board Stretch-Ladder PASS/FAIL badges across every row in deterministic
    /// order.
    pub fn stretch_ladder_badges(&self) -> Vec<TierBadge> {
        crate::fleet_bench_report::stretch_ladder_badges(self)
    }

    /// Renders a deterministic GitHub-Flavored Markdown table highlighting each board's
    /// Stretch-Ladder PASS/FAIL badge alongside FPS, `AVG / P50 / P90 / P99 / MAX` latency
    /// (strictly omitting `min`), vision, and camera telemetry.
    pub fn format_badges_markdown(&self) -> String {
        crate::fleet_bench_report::format_badges_markdown(self)
    }

    /// Serializes a deterministic fleet-bench-compatible RFC 8259 JSON report (zero external
    /// crates) strictly exposing `AVG / P50 / P90 / P99 / MAX` latency (never `min`),
    /// Stretch-Ladder PASS/FAIL badges, and live vision/camera/system metrics.
    pub fn to_fleet_bench_json(&self) -> String {
        crate::fleet_bench_report::to_fleet_bench_json(self)
    }

    /// Renders a deterministic RFC 8259 JSON Stretch-Ladder snapshot (zero external crates).
    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"rows\":[");
        for (idx, r) in self.rows.values().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"device_id\":");
            write_json_str(&mut out, &r.device_id);
            let _ = write!(
                out,
                ",\"width\":{},\"height\":{},\"fourcc\":",
                r.width, r.height
            );
            write_json_str(&mut out, &r.fourcc);
            let _ = write!(
                out,
                ",\"samples\":{},\"fps_x10\":{},\"avg_us\":{},\"p50_us\":{},\"p90_us\":{},\"p99_us\":{},\"max_us\":{},\"tier_met\":",
                r.samples, r.fps_x10, r.avg_us, r.p50_us, r.p90_us, r.p99_us, r.max_us
            );
            match r.tier_met {
                Some(t) => {
                    let _ = write!(
                        out,
                        "{{\"width\":{},\"height\":{},\"target_fps\":{}}}",
                        t.width, t.height, t.target_fps
                    );
                }
                None => out.push_str("null"),
            }
            let count = usize::from(r.core_count).min(4);
            let _ = write!(out, ",\"core_count\":{},\"core_permille\":[", count);
            for (c_idx, &pm) in r.core_permille[..count].iter().enumerate() {
                if c_idx > 0 {
                    out.push(',');
                }
                let _ = write!(out, "{pm}");
            }
            out.push_str("],\"peak_chip_temp_c_x10\":");
            write_opt_i16(&mut out, r.peak_chip_temp_c_x10);
            out.push_str(",\"peak_sensor_temp_c_x10\":");
            write_opt_i16(&mut out, r.peak_sensor_temp_c_x10);
            let _ = write!(
                out,
                ",\"sram_used_kb\":{},\"sram_total_kb\":{},\"sram_headroom_kb\":{},\"psram_used_kb\":{},\"psram_total_kb\":{},\"psram_headroom_kb\":{}}}",
                r.sram_used_kb,
                r.sram_total_kb,
                r.sram_headroom_kb,
                r.psram_used_kb,
                r.psram_total_kb,
                r.psram_headroom_kb
            );
        }
        out.push_str("]}");
        out
    }
}

fn format_fourcc(info: &StreamInfo) -> String {
    let mut len = 4;
    while len > 0 && info.fourcc[len - 1] == b' ' {
        len -= 1;
    }
    let mut s = String::with_capacity(len);
    for &b in &info.fourcc[..len] {
        s.push(if (0x20..=0x7e).contains(&b) {
            b as char
        } else {
            '?'
        });
    }
    s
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

fn fmt_ms_tenths(us: u32) -> String {
    fmt_tenths(us.saturating_add(50) / 100)
}

fn fmt_cores(core_count: u8, permille: &[u16; 4]) -> String {
    let count = usize::from(core_count).min(4);
    if count == 0 {
        return "-".to_string();
    }
    let mut out = String::new();
    for (idx, &pm) in permille[..count].iter().enumerate() {
        if idx > 0 {
            out.push('/');
        }
        out.push_str(&fmt_tenths(u32::from(pm)));
    }
    out
}

fn fmt_peak_temps(chip: Option<i16>, sensor: Option<i16>) -> String {
    match (chip, sensor) {
        (Some(c), Some(s)) => format!(
            "{}/{}",
            fmt_signed_tenths(i32::from(c)),
            fmt_signed_tenths(i32::from(s))
        ),
        (Some(c), None) => fmt_signed_tenths(i32::from(c)),
        (None, Some(s)) => format!("-/{}", fmt_signed_tenths(i32::from(s))),
        (None, None) => "-".to_string(),
    }
}

fn fmt_headroom(free_kb: u32, total_kb: u32) -> String {
    if total_kb > 0 {
        format!("{free_kb}/{total_kb}")
    } else {
        "-".to_string()
    }
}

fn write_ascii_row(out: &mut String, cells: &[&str; 13], widths: &[usize; 13]) {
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

fn write_opt_i16(out: &mut String, value: Option<i16>) {
    match value {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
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
