//! Multi-board Stretch-Ladder regression comparator ([`BenchDiff`]) comparing two
//! [`FleetBenchTable`] snapshots (live or replayed from [`crate::fleet_log`] NDJSON).
//!
//! Computes deterministic per-board / per-resolution `FPS` deltas, integer percentage deltas for
//! `AVG / P50 / P90 / P99 / MAX` latency (no min), and [`PerfTier`] upgrades/regressions in
//! ASCII, GitHub-Flavored Markdown, and RFC 8259 JSON without external serialization crates.

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::PerfTier;
use crate::fleet_bench::{BenchKey, BenchRow, FleetBenchTable};

/// Presence status of one `(device_id, width, height, fourcc)` cell across baseline and current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BenchDiffStatus {
    Compared,
    Added,
    Removed,
}

impl BenchDiffStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compared => "COMPARED",
            Self::Added => "ADDED",
            Self::Removed => "REMOVED",
        }
    }
}

/// Stretch-Ladder [`PerfTier`] transition between baseline and current snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierChange {
    Upgraded {
        from: Option<PerfTier>,
        to: PerfTier,
    },
    Regressed {
        from: PerfTier,
        to: Option<PerfTier>,
    },
    Unchanged(Option<PerfTier>),
    Added(Option<PerfTier>),
    Removed(Option<PerfTier>),
}

impl TierChange {
    pub const fn kind_str(self) -> &'static str {
        match self {
            Self::Upgraded { .. } => "UPGRADED",
            Self::Regressed { .. } => "REGRESSED",
            Self::Unchanged(_) => "UNCHANGED",
            Self::Added(_) => "ADDED",
            Self::Removed(_) => "REMOVED",
        }
    }

    pub const fn is_upgrade(self) -> bool {
        matches!(self, Self::Upgraded { .. })
    }

    pub const fn is_regression(self) -> bool {
        matches!(self, Self::Regressed { .. })
    }

    fn format_short(self) -> String {
        match self {
            Self::Upgraded { from: Some(f), to } => {
                format!("UP:{}->{}", f.target_fps, to.target_fps)
            }
            Self::Upgraded { from: None, to } => format!("UP:none->{}", to.target_fps),
            Self::Regressed { from, to: Some(t) } => {
                format!("REG:{}->{}", from.target_fps, t.target_fps)
            }
            Self::Regressed { from, to: None } => format!("REG:{}->none", from.target_fps),
            Self::Unchanged(Some(t)) => format!("={}", t.target_fps),
            Self::Unchanged(None) => "=none".to_string(),
            Self::Added(Some(t)) => format!("+{}", t.target_fps),
            Self::Added(None) => "+none".to_string(),
            Self::Removed(Some(t)) => format!("-{}", t.target_fps),
            Self::Removed(None) => "-none".to_string(),
        }
    }
}

/// Comparison row for one `(device_id, width, height, fourcc)` Stretch-Ladder cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BenchDiffRow {
    pub device_id: String,
    pub width: u16,
    pub height: u16,
    pub fourcc: String,
    pub status: BenchDiffStatus,
    pub baseline_fps_x10: Option<u32>,
    pub current_fps_x10: Option<u32>,
    /// Signed FPS delta in tenths (`+125` = `+12.5` FPS faster, `-42` = `-4.2` FPS slower).
    pub fps_delta_x10: Option<i32>,
    pub baseline_avg_us: Option<u32>,
    pub current_avg_us: Option<u32>,
    /// Signed rounded latency delta in tenths of a percent (`-250` = `-25.0%` faster).
    pub avg_delta_pct_x10: Option<i32>,
    pub baseline_p50_us: Option<u32>,
    pub current_p50_us: Option<u32>,
    pub p50_delta_pct_x10: Option<i32>,
    pub baseline_p90_us: Option<u32>,
    pub current_p90_us: Option<u32>,
    pub p90_delta_pct_x10: Option<i32>,
    pub baseline_p99_us: Option<u32>,
    pub current_p99_us: Option<u32>,
    pub p99_delta_pct_x10: Option<i32>,
    pub baseline_max_us: Option<u32>,
    pub current_max_us: Option<u32>,
    pub max_delta_pct_x10: Option<i32>,
    pub tier_change: TierChange,
}

/// Deterministic regression comparison between two [`FleetBenchTable`] snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BenchDiff {
    rows: Vec<BenchDiffRow>,
}

const DIFF_HEADERS: [&str; 11] = [
    "DEVICE", "RES", "FMT", "STATUS", "FPS_d", "AVG%", "P50%", "P90%", "P99%", "MAX%", "TIER",
];

impl BenchDiff {
    /// Compares `baseline` against `current` across the sorted union of `(device_id, width,
    /// height, fourcc)` keys.
    pub fn compute(baseline: &FleetBenchTable, current: &FleetBenchTable) -> Self {
        let base_map = baseline.rows_map();
        let cur_map = current.rows_map();
        let mut keys: BTreeSet<&BenchKey> = BTreeSet::new();
        keys.extend(base_map.keys());
        keys.extend(cur_map.keys());

        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            rows.push(build_row(key, base_map.get(key), cur_map.get(key)));
        }
        Self { rows }
    }

    pub fn rows(&self) -> &[BenchDiffRow] {
        &self.rows
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn compared_count(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.status == BenchDiffStatus::Compared)
            .count()
    }

    pub fn added_count(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.status == BenchDiffStatus::Added)
            .count()
    }

    pub fn removed_count(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.status == BenchDiffStatus::Removed)
            .count()
    }

    pub fn tier_upgrades(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.tier_change.is_upgrade())
            .count()
    }

    pub fn tier_regressions(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.tier_change.is_regression())
            .count()
    }

    pub fn has_tier_regression(&self) -> bool {
        self.tier_regressions() > 0
    }

    fn formatted_rows(&self) -> Vec<[String; 11]> {
        self.rows
            .iter()
            .map(|r| {
                let res = if r.width > 0 && r.height > 0 {
                    format!("{}x{}", r.width, r.height)
                } else {
                    "-".to_string()
                };
                let fmt = if r.fourcc.is_empty() {
                    "-".to_string()
                } else {
                    r.fourcc.clone()
                };
                [
                    r.device_id.clone(),
                    res,
                    fmt,
                    r.status.as_str().to_string(),
                    fmt_opt_signed_tenths(r.fps_delta_x10, ""),
                    fmt_opt_signed_tenths(r.avg_delta_pct_x10, "%"),
                    fmt_opt_signed_tenths(r.p50_delta_pct_x10, "%"),
                    fmt_opt_signed_tenths(r.p90_delta_pct_x10, "%"),
                    fmt_opt_signed_tenths(r.p99_delta_pct_x10, "%"),
                    fmt_opt_signed_tenths(r.max_delta_pct_x10, "%"),
                    r.tier_change.format_short(),
                ]
            })
            .collect()
    }

    /// Renders a deterministic, column-aligned ASCII regression comparison table.
    pub fn format_table(&self) -> String {
        let rows = self.formatted_rows();
        let mut widths = DIFF_HEADERS.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }
        let mut out = String::new();
        write_ascii_row(&mut out, &DIFF_HEADERS, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_ascii_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown regression comparison table.
    pub fn format_markdown(&self) -> String {
        let rows = self.formatted_rows();
        let mut out = String::new();
        out.push('|');
        for h in DIFF_HEADERS {
            let _ = write!(out, " {h} |");
        }
        out.push_str("\n|");
        for (idx, _) in DIFF_HEADERS.iter().enumerate() {
            if idx < 4 || idx == 10 {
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

    /// Renders a deterministic RFC 8259 JSON regression report (zero external crates).
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        let _ = write!(
            out,
            "{{\"summary\":{{\"compared\":{},\"added\":{},\"removed\":{},\"tier_upgrades\":{},\"tier_regressions\":{}}},\"rows\":[",
            self.compared_count(),
            self.added_count(),
            self.removed_count(),
            self.tier_upgrades(),
            self.tier_regressions()
        );
        for (idx, r) in self.rows.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            write_diff_row_json(&mut out, r);
        }
        out.push_str("]}");
        out
    }
}

fn build_row(key: &BenchKey, base: Option<&BenchRow>, cur: Option<&BenchRow>) -> BenchDiffRow {
    match (base, cur) {
        (Some(b), Some(c)) => BenchDiffRow {
            device_id: key.device_id.clone(),
            width: key.width,
            height: key.height,
            fourcc: key.fourcc.clone(),
            status: BenchDiffStatus::Compared,
            baseline_fps_x10: Some(b.fps_x10),
            current_fps_x10: Some(c.fps_x10),
            fps_delta_x10: Some(
                (i64::from(c.fps_x10) - i64::from(b.fps_x10))
                    .clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32,
            ),
            baseline_avg_us: Some(b.avg_us),
            current_avg_us: Some(c.avg_us),
            avg_delta_pct_x10: delta_pct_x10(b.avg_us, c.avg_us),
            baseline_p50_us: Some(b.p50_us),
            current_p50_us: Some(c.p50_us),
            p50_delta_pct_x10: delta_pct_x10(b.p50_us, c.p50_us),
            baseline_p90_us: Some(b.p90_us),
            current_p90_us: Some(c.p90_us),
            p90_delta_pct_x10: delta_pct_x10(b.p90_us, c.p90_us),
            baseline_p99_us: Some(b.p99_us),
            current_p99_us: Some(c.p99_us),
            p99_delta_pct_x10: delta_pct_x10(b.p99_us, c.p99_us),
            baseline_max_us: Some(b.max_us),
            current_max_us: Some(c.max_us),
            max_delta_pct_x10: delta_pct_x10(b.max_us, c.max_us),
            tier_change: classify_tier_change(b.tier_met, c.tier_met),
        },
        (None, Some(c)) => BenchDiffRow {
            device_id: key.device_id.clone(),
            width: key.width,
            height: key.height,
            fourcc: key.fourcc.clone(),
            status: BenchDiffStatus::Added,
            baseline_fps_x10: None,
            current_fps_x10: Some(c.fps_x10),
            fps_delta_x10: None,
            baseline_avg_us: None,
            current_avg_us: Some(c.avg_us),
            avg_delta_pct_x10: None,
            baseline_p50_us: None,
            current_p50_us: Some(c.p50_us),
            p50_delta_pct_x10: None,
            baseline_p90_us: None,
            current_p90_us: Some(c.p90_us),
            p90_delta_pct_x10: None,
            baseline_p99_us: None,
            current_p99_us: Some(c.p99_us),
            p99_delta_pct_x10: None,
            baseline_max_us: None,
            current_max_us: Some(c.max_us),
            max_delta_pct_x10: None,
            tier_change: TierChange::Added(c.tier_met),
        },
        (Some(b), None) => BenchDiffRow {
            device_id: key.device_id.clone(),
            width: key.width,
            height: key.height,
            fourcc: key.fourcc.clone(),
            status: BenchDiffStatus::Removed,
            baseline_fps_x10: Some(b.fps_x10),
            current_fps_x10: None,
            fps_delta_x10: None,
            baseline_avg_us: Some(b.avg_us),
            current_avg_us: None,
            avg_delta_pct_x10: None,
            baseline_p50_us: Some(b.p50_us),
            current_p50_us: None,
            p50_delta_pct_x10: None,
            baseline_p90_us: Some(b.p90_us),
            current_p90_us: None,
            p90_delta_pct_x10: None,
            baseline_p99_us: Some(b.p99_us),
            current_p99_us: None,
            p99_delta_pct_x10: None,
            baseline_max_us: Some(b.max_us),
            current_max_us: None,
            max_delta_pct_x10: None,
            tier_change: TierChange::Removed(b.tier_met),
        },
        (None, None) => unreachable!("key came from union of baseline and current"),
    }
}

fn classify_tier_change(base: Option<PerfTier>, cur: Option<PerfTier>) -> TierChange {
    match (base, cur) {
        (None, None) => TierChange::Unchanged(None),
        (None, Some(t)) => TierChange::Upgraded { from: None, to: t },
        (Some(f), None) => TierChange::Regressed { from: f, to: None },
        (Some(f), Some(t)) if t.target_fps > f.target_fps => TierChange::Upgraded {
            from: Some(f),
            to: t,
        },
        (Some(f), Some(t)) if t.target_fps < f.target_fps => TierChange::Regressed {
            from: f,
            to: Some(t),
        },
        (Some(_), Some(t)) => TierChange::Unchanged(Some(t)),
    }
}

fn delta_pct_x10(base: u32, cur: u32) -> Option<i32> {
    if base == 0 {
        return None;
    }
    let diff = i64::from(cur) - i64::from(base);
    let abs_diff = diff.unsigned_abs();
    let b = u64::from(base);
    let mag =
        (abs_diff.saturating_mul(1_000).saturating_add(b / 2) / b).min(i32::MAX as u64) as i32;
    Some(if diff < 0 { -mag } else { mag })
}

fn fmt_opt_signed_tenths(value: Option<i32>, suffix: &str) -> String {
    match value {
        Some(v) => {
            let sign = if v < 0 { "-" } else { "+" };
            let mag = v.unsigned_abs();
            format!("{sign}{}.{}{suffix}", mag / 10, mag % 10)
        }
        None => "-".to_string(),
    }
}

fn write_ascii_row(out: &mut String, cells: &[&str; 11], widths: &[usize; 11]) {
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

fn write_diff_row_json(out: &mut String, r: &BenchDiffRow) {
    out.push_str("{\"device_id\":");
    write_json_str(out, &r.device_id);
    let _ = write!(
        out,
        ",\"width\":{},\"height\":{},\"fourcc\":",
        r.width, r.height
    );
    write_json_str(out, &r.fourcc);
    let _ = write!(
        out,
        ",\"status\":\"{}\",\"baseline_fps_x10\":",
        r.status.as_str()
    );
    write_opt_u32(out, r.baseline_fps_x10);
    out.push_str(",\"current_fps_x10\":");
    write_opt_u32(out, r.current_fps_x10);
    out.push_str(",\"fps_delta_x10\":");
    write_opt_i32(out, r.fps_delta_x10);
    out.push_str(",\"baseline_avg_us\":");
    write_opt_u32(out, r.baseline_avg_us);
    out.push_str(",\"current_avg_us\":");
    write_opt_u32(out, r.current_avg_us);
    out.push_str(",\"avg_delta_pct_x10\":");
    write_opt_i32(out, r.avg_delta_pct_x10);
    out.push_str(",\"baseline_p50_us\":");
    write_opt_u32(out, r.baseline_p50_us);
    out.push_str(",\"current_p50_us\":");
    write_opt_u32(out, r.current_p50_us);
    out.push_str(",\"p50_delta_pct_x10\":");
    write_opt_i32(out, r.p50_delta_pct_x10);
    out.push_str(",\"baseline_p90_us\":");
    write_opt_u32(out, r.baseline_p90_us);
    out.push_str(",\"current_p90_us\":");
    write_opt_u32(out, r.current_p90_us);
    out.push_str(",\"p90_delta_pct_x10\":");
    write_opt_i32(out, r.p90_delta_pct_x10);
    out.push_str(",\"baseline_p99_us\":");
    write_opt_u32(out, r.baseline_p99_us);
    out.push_str(",\"current_p99_us\":");
    write_opt_u32(out, r.current_p99_us);
    out.push_str(",\"p99_delta_pct_x10\":");
    write_opt_i32(out, r.p99_delta_pct_x10);
    out.push_str(",\"baseline_max_us\":");
    write_opt_u32(out, r.baseline_max_us);
    out.push_str(",\"current_max_us\":");
    write_opt_u32(out, r.current_max_us);
    out.push_str(",\"max_delta_pct_x10\":");
    write_opt_i32(out, r.max_delta_pct_x10);
    let _ = write!(
        out,
        ",\"tier_change\":{{\"kind\":\"{}\",\"from\":",
        r.tier_change.kind_str()
    );
    match r.tier_change {
        TierChange::Upgraded { from, to } => {
            write_opt_tier(out, from);
            out.push_str(",\"to\":");
            write_opt_tier(out, Some(to));
        }
        TierChange::Regressed { from, to } => {
            write_opt_tier(out, Some(from));
            out.push_str(",\"to\":");
            write_opt_tier(out, to);
        }
        TierChange::Unchanged(t) => {
            write_opt_tier(out, t);
            out.push_str(",\"to\":");
            write_opt_tier(out, t);
        }
        TierChange::Added(t) => {
            out.push_str("null,\"to\":");
            write_opt_tier(out, t);
        }
        TierChange::Removed(t) => {
            write_opt_tier(out, t);
            out.push_str(",\"to\":null");
        }
    }
    out.push_str("}}");
}

fn write_opt_u32(out: &mut String, value: Option<u32>) {
    match value {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_i32(out: &mut String, value: Option<i32>) {
    match value {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_tier(out: &mut String, tier: Option<PerfTier>) {
    match tier {
        Some(t) => {
            let _ = write!(
                out,
                "{{\"width\":{},\"height\":{},\"target_fps\":{}}}",
                t.width, t.height, t.target_fps
            );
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
