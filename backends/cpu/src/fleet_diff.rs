//! Pure-integer baseline-vs-candidate [`FleetTelemetry`] diff engine ([`FleetDiff`]) with
//! deterministic Markdown (`diff_fleet_markdown`) and RFC 8259 JSON (`diff_fleet_json`) exporters.
//!
//! Computes per-board deltas across `FPS`, `AVG / P50 / P90 / P99 / MAX` latency (strictly
//! omitting `min`), heap usage, and target/tag detections.

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_json::write_json_str;

/// High-level change classification for one board between baseline and candidate fleet snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetDiffStatus {
    Added,
    Removed,
    Improved,
    Regressed,
    Unchanged,
}

impl FleetDiffStatus {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Added => "ADDED",
            Self::Removed => "REMOVED",
            Self::Improved => "IMPROVED",
            Self::Regressed => "REGRESSED",
            Self::Unchanged => "UNCHANGED",
        }
    }
}

/// Baseline, candidate, and signed `candidate - baseline` delta for one unsigned metric.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricDelta {
    pub baseline: Option<u32>,
    pub candidate: Option<u32>,
    pub delta: Option<i64>,
}

impl MetricDelta {
    fn from_opts(baseline: Option<u32>, candidate: Option<u32>) -> Self {
        let delta = match (baseline, candidate) {
            (Some(b), Some(c)) => Some(i64::from(c) - i64::from(b)),
            _ => None,
        };
        Self {
            baseline,
            candidate,
            delta,
        }
    }
}

/// Per-board baseline-vs-candidate metric comparison (strictly omitting `min`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetDiffRow {
    pub device_id: String,
    pub status: FleetDiffStatus,
    pub fps_x10: MetricDelta,
    pub avg_us: MetricDelta,
    pub p50_us: MetricDelta,
    pub p90_us: MetricDelta,
    pub p99_us: MetricDelta,
    pub max_us: MetricDelta,
    pub heap_used_bytes: MetricDelta,
    pub tag_hits: MetricDelta,
}

/// Deterministic baseline-vs-candidate diff across all boards in two [`FleetTelemetry`] snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetDiff {
    pub rows: Vec<FleetDiffRow>,
}

impl FleetDiff {
    /// Compares `candidate` against `baseline` across the sorted union of device identifiers.
    pub fn compare(baseline: &FleetTelemetry, candidate: &FleetTelemetry) -> Self {
        let mut ids: BTreeSet<&str> = BTreeSet::new();
        for (id, _) in baseline.devices() {
            ids.insert(id);
        }
        for (id, _) in candidate.devices() {
            ids.insert(id);
        }

        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let b = baseline.device(id);
            let c = candidate.device(id);
            let bs = b.and_then(|r| r.device_stats);
            let cs = c.and_then(|r| r.device_stats);

            let fps_x10 = MetricDelta::from_opts(bs.map(|s| s.fps_x10), cs.map(|s| s.fps_x10));
            let avg_us = MetricDelta::from_opts(bs.map(|s| s.avg_us), cs.map(|s| s.avg_us));
            let p50_us = MetricDelta::from_opts(bs.map(|s| s.p50_us), cs.map(|s| s.p50_us));
            let p90_us = MetricDelta::from_opts(bs.map(|s| s.p90_us), cs.map(|s| s.p90_us));
            let p99_us = MetricDelta::from_opts(bs.map(|s| s.p99_us), cs.map(|s| s.p99_us));
            let max_us = MetricDelta::from_opts(bs.map(|s| s.max_us), cs.map(|s| s.max_us));
            let heap_used_bytes = MetricDelta::from_opts(
                bs.map(|s| s.heap_used_bytes),
                cs.map(|s| s.heap_used_bytes),
            );
            let tag_hits = MetricDelta::from_opts(b.and_then(tag_hits_of), c.and_then(tag_hits_of));

            let status = classify_row(b.is_some(), c.is_some(), fps_x10, avg_us, p99_us, max_us);

            rows.push(FleetDiffRow {
                device_id: id.to_string(),
                status,
                fps_x10,
                avg_us,
                p50_us,
                p90_us,
                p99_us,
                max_us,
                heap_used_bytes,
                tag_hits,
            });
        }
        Self { rows }
    }

    pub fn count_status(&self, status: FleetDiffStatus) -> usize {
        self.rows.iter().filter(|r| r.status == status).count()
    }

    /// Renders a deterministic GitHub-Flavored Markdown comparison table strictly omitting `min`.
    pub fn to_markdown(&self) -> String {
        let mut out = String::from(
            "| DEVICE | STATUS | FPS (Δ) | AVGms (Δ) | P50ms (Δ) | P90ms (Δ) | P99ms (Δ) | MAXms (Δ) | HEAP_K (Δ) | TAGS (Δ) |\n\
             | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n",
        );
        for r in &self.rows {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                r.device_id,
                r.status.as_str(),
                fmt_tenths_cell(r.fps_x10),
                fmt_ms_cell(r.avg_us),
                fmt_ms_cell(r.p50_us),
                fmt_ms_cell(r.p90_us),
                fmt_ms_cell(r.p99_us),
                fmt_ms_cell(r.max_us),
                fmt_kib_cell(r.heap_used_bytes),
                fmt_int_cell(r.tag_hits),
            );
        }
        out
    }

    /// Renders deterministic single-line RFC 8259 JSON strictly omitting `min`.
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        let _ = write!(
            out,
            "{{\"boards\":{},\"improved\":{},\"regressed\":{},\"unchanged\":{},\"added\":{},\"removed\":{},\"rows\":[",
            self.rows.len(),
            self.count_status(FleetDiffStatus::Improved),
            self.count_status(FleetDiffStatus::Regressed),
            self.count_status(FleetDiffStatus::Unchanged),
            self.count_status(FleetDiffStatus::Added),
            self.count_status(FleetDiffStatus::Removed),
        );
        for (idx, r) in self.rows.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"device_id\":");
            write_json_str(&mut out, &r.device_id);
            let _ = write!(out, ",\"status\":\"{}\"", r.status.as_str());
            write_delta_json(&mut out, ",\"fps_x10\":", r.fps_x10);
            write_delta_json(&mut out, ",\"avg_us\":", r.avg_us);
            write_delta_json(&mut out, ",\"p50_us\":", r.p50_us);
            write_delta_json(&mut out, ",\"p90_us\":", r.p90_us);
            write_delta_json(&mut out, ",\"p99_us\":", r.p99_us);
            write_delta_json(&mut out, ",\"max_us\":", r.max_us);
            write_delta_json(&mut out, ",\"heap_used_bytes\":", r.heap_used_bytes);
            write_delta_json(&mut out, ",\"tag_hits\":", r.tag_hits);
            out.push('}');
        }
        out.push_str("]}");
        out
    }
}

fn tag_hits_of(rec: &DeviceRecord) -> Option<u32> {
    if let Some(v) = rec.vision_metrics {
        return Some(u32::from(v.detected_count));
    }
    if let Some(p) = rec.pose_metrics {
        return Some(u32::from(p.tag_count));
    }
    rec.stream_info.map(|s| u32::from(s.detected_count))
}

fn classify_row(
    has_base: bool,
    has_cand: bool,
    fps_x10: MetricDelta,
    avg_us: MetricDelta,
    p99_us: MetricDelta,
    max_us: MetricDelta,
) -> FleetDiffStatus {
    match (has_base, has_cand) {
        (false, true) => FleetDiffStatus::Added,
        (true, false) => FleetDiffStatus::Removed,
        (false, false) => FleetDiffStatus::Unchanged,
        (true, true) => {
            let fps_reg = fps_x10.delta.is_some_and(|d| d < 0);
            let lat_reg = avg_us.delta.is_some_and(|d| d > 0)
                || p99_us.delta.is_some_and(|d| d > 0)
                || max_us.delta.is_some_and(|d| d > 0);
            let fps_imp = fps_x10.delta.is_some_and(|d| d > 0);
            let lat_imp = avg_us.delta.is_some_and(|d| d < 0)
                || p99_us.delta.is_some_and(|d| d < 0)
                || max_us.delta.is_some_and(|d| d < 0);
            if fps_reg || lat_reg {
                FleetDiffStatus::Regressed
            } else if fps_imp || lat_imp {
                FleetDiffStatus::Improved
            } else {
                FleetDiffStatus::Unchanged
            }
        }
    }
}

fn write_delta_json(out: &mut String, key: &str, m: MetricDelta) {
    out.push_str(key);
    out.push_str("{\"baseline\":");
    write_opt_u32(out, m.baseline);
    out.push_str(",\"candidate\":");
    write_opt_u32(out, m.candidate);
    out.push_str(",\"delta\":");
    match m.delta {
        Some(d) => {
            let _ = write!(out, "{d}");
        }
        None => out.push_str("null"),
    }
    out.push('}');
}

fn write_opt_u32(out: &mut String, val: Option<u32>) {
    match val {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
}

fn fmt_tenths_cell(m: MetricDelta) -> String {
    match (m.candidate, m.delta) {
        (Some(c), Some(d)) => format!("{}.{} ({})", c / 10, c % 10, fmt_signed_tenths(d)),
        (Some(c), None) => format!("{}.{}", c / 10, c % 10),
        (None, _) => "-".to_string(),
    }
}

fn fmt_ms_cell(m: MetricDelta) -> String {
    match (m.candidate, m.delta) {
        (Some(c), Some(d)) => {
            let ct = c.saturating_add(50) / 100;
            let dt = if d < 0 {
                -((d.unsigned_abs().saturating_add(50) / 100) as i64)
            } else {
                (d as u64).saturating_add(50) as i64 / 100
            };
            format!("{}.{} ({})", ct / 10, ct % 10, fmt_signed_tenths(dt))
        }
        (Some(c), None) => {
            let ct = c.saturating_add(50) / 100;
            format!("{}.{}", ct / 10, ct % 10)
        }
        (None, _) => "-".to_string(),
    }
}

fn fmt_kib_cell(m: MetricDelta) -> String {
    match (m.candidate, m.delta) {
        (Some(c), Some(d)) => {
            let ck = c.saturating_add(512) >> 10;
            let dk = if d < 0 {
                -((d.unsigned_abs().saturating_add(512) >> 10) as i64)
            } else {
                ((d as u64).saturating_add(512) >> 10) as i64
            };
            format!("{ck} ({dk:+})")
        }
        (Some(c), None) => format!("{}", c.saturating_add(512) >> 10),
        (None, _) => "-".to_string(),
    }
}

fn fmt_int_cell(m: MetricDelta) -> String {
    match (m.candidate, m.delta) {
        (Some(c), Some(d)) => format!("{c} ({d:+})"),
        (Some(c), None) => format!("{c}"),
        (None, _) => "-".to_string(),
    }
}

fn fmt_signed_tenths(val_x10: i64) -> String {
    let mag = val_x10.unsigned_abs();
    let sign = if val_x10 < 0 { "-" } else { "+" };
    format!("{sign}{}.{}", mag / 10, mag % 10)
}
