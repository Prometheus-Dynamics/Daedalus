//! Fleet-bench-compatible JSON exporter and Stretch-Ladder PASS/FAIL badge evaluator for
//! [`FleetBenchTable`].
//!
//! Bridges live [`crate::fleet::FleetTelemetry`] (`DeviceStats` + `VisionMetrics` +
//! `CameraMetrics` + `SystemMetrics`) into deterministic zero-dependency RFC 8259 JSON strictly
//! exposing `AVG / P50 / P90 / P99 / MAX` latency (never `min`) plus per-board Stretch-Ladder
//! pass/fail badges for trend tracking and single-file release reports.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{CameraMetrics, PerfTier, VisionMetrics};
use crate::fleet_bench::{BenchRow, FleetBenchTable};
use crate::fleet_json::write_json_str;

/// Evaluation of one Stretch-Ladder target rung for a benchmark row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierRungResult {
    pub width: u16,
    pub height: u16,
    pub target_fps: u16,
    pub budget_us: u32,
    pub passed: bool,
    pub badge: String,
}

/// Aggregated Stretch-Ladder pass/fail badge summary for one benchmark row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierBadge {
    pub device_id: String,
    pub width: u16,
    pub height: u16,
    pub fourcc: String,
    pub passed: bool,
    /// `"PASS"`, `"FAIL"`, or `"N/A"` (when no rung in the configured ladder matches `width x height`).
    pub status: &'static str,
    pub highest_tier: Option<PerfTier>,
    /// Compact badge text, e.g. `"PASS 720p@60"`, `"FAIL 720p@30"`, or `"N/A 320x240"`.
    pub badge: String,
    pub rungs: Vec<TierRungResult>,
}

/// Evaluates `row` against all matching resolution rungs in `tiers`, producing a deterministic
/// [`TierBadge`] with per-rung PASS/FAIL results.
pub fn evaluate_row_badge(row: &BenchRow, tiers: &[PerfTier]) -> TierBadge {
    let mut matching: Vec<PerfTier> = tiers
        .iter()
        .copied()
        .filter(|t| t.width == row.width && t.height == row.height)
        .collect();
    matching.sort_by_key(|t| t.target_fps);

    let res_tag = resolution_short_name(row.width, row.height);
    let mut rungs = Vec::with_capacity(matching.len());
    let mut highest_tier = row.tier_met;

    for tier in &matching {
        let budget_us = tier.budget_us();
        let passed = if row.avg_us > 0 {
            tier.met_by(row.avg_us)
        } else {
            row.tier_met.is_some_and(|m| {
                m.width == tier.width && m.height == tier.height && m.target_fps >= tier.target_fps
            })
        };
        if passed {
            highest_tier = Some(match highest_tier {
                Some(prev) if prev.target_fps >= tier.target_fps => prev,
                _ => *tier,
            });
        }
        let tag = if passed { "PASS" } else { "FAIL" };
        rungs.push(TierRungResult {
            width: tier.width,
            height: tier.height,
            target_fps: tier.target_fps,
            budget_us,
            passed,
            badge: format!("{res_tag}@{} {tag}", tier.target_fps),
        });
    }

    let (status, passed, badge) = if let Some(top) = highest_tier {
        let top_res = resolution_short_name(top.width, top.height);
        ("PASS", true, format!("PASS {top_res}@{}", top.target_fps))
    } else if let Some(first) = matching.first() {
        (
            "FAIL",
            false,
            format!("FAIL {res_tag}@{}", first.target_fps),
        )
    } else {
        ("N/A", false, format!("N/A {res_tag}"))
    };

    TierBadge {
        device_id: row.device_id.clone(),
        width: row.width,
        height: row.height,
        fourcc: row.fourcc.clone(),
        passed,
        status,
        highest_tier,
        badge,
        rungs,
    }
}

/// Evaluates Stretch-Ladder pass/fail badges for every row in `table` in deterministic order.
pub(crate) fn stretch_ladder_badges(table: &FleetBenchTable) -> Vec<TierBadge> {
    let tiers = table.tiers();
    table
        .rows()
        .map(|row| evaluate_row_badge(row, tiers))
        .collect()
}

/// Renders a deterministic GitHub-Flavored Markdown table highlighting each board's Stretch-Ladder
/// PASS/FAIL badge, FPS, `AVG / P50 / P90 / P99 / MAX` latency (strictly omitting `min`), and
/// optional vision/camera counters.
pub(crate) fn format_badges_markdown(table: &FleetBenchTable) -> String {
    let badges = stretch_ladder_badges(table);
    let passed = badges.iter().filter(|b| b.status == "PASS").count();
    let failed = badges.iter().filter(|b| b.status == "FAIL").count();
    let na = badges.iter().filter(|b| b.status == "N/A").count();

    let mut out = format!(
        "**Stretch-Ladder Summary:** {} rows (PASS: {}, FAIL: {}, N/A: {})\n\n",
        badges.len(),
        passed,
        failed,
        na
    );
    out.push_str(
        "| Board | Stream | Badge | FPS | AVGms | P50ms | P90ms | P99ms | MAXms | Vision | Camera |\n",
    );
    out.push_str("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |\n");
    for (row, badge) in table.rows().zip(badges.iter()) {
        let stream = if row.width > 0 && row.height > 0 {
            if row.fourcc.is_empty() {
                format!("{}x{}", row.width, row.height)
            } else {
                format!("{}x{} {}", row.width, row.height, row.fourcc)
            }
        } else {
            "-".to_string()
        };
        let vis = match row.vision_metrics {
            Some(v) => format!("{}/{}T/P{}", v.mode_str(), v.detected_count, v.pose_count),
            None => "-".to_string(),
        };
        let cam = match row.camera_metrics {
            Some(c) => format!(
                "{}.{}FPS/Y{}/D{}+{}",
                c.sensor_fps_x10 / 10,
                c.sensor_fps_x10 % 10,
                c.mean_luma,
                c.csi_drops,
                c.display_underruns
            ),
            None => "-".to_string(),
        };
        let _ = writeln!(
            out,
            "| {} | {} | {} | {}.{} | {} | {} | {} | {} | {} | {} | {} |",
            row.device_id,
            stream,
            badge.badge,
            row.fps_x10 / 10,
            row.fps_x10 % 10,
            fmt_ms_tenths(row.avg_us),
            fmt_ms_tenths(row.p50_us),
            fmt_ms_tenths(row.p90_us),
            fmt_ms_tenths(row.p99_us),
            fmt_ms_tenths(row.max_us),
            vis,
            cam
        );
    }
    out
}

/// Serializes `table` into a deterministic fleet-bench-compatible RFC 8259 JSON report (zero
/// external crates) strictly exposing `AVG / P50 / P90 / P99 / MAX` latency (never `min`),
/// per-rung Stretch-Ladder PASS/FAIL badges, and live vision/camera/system sections.
pub(crate) fn to_fleet_bench_json(table: &FleetBenchTable) -> String {
    let badges = stretch_ladder_badges(table);
    let passed = badges.iter().filter(|b| b.status == "PASS").count();
    let failed = badges.iter().filter(|b| b.status == "FAIL").count();
    let na = badges.iter().filter(|b| b.status == "N/A").count();

    let mut out = String::with_capacity(512 + badges.len() * 512);
    let _ = write!(
        out,
        "{{\"schema_version\":1,\"summary\":{{\"total_boards\":{},\"passed\":{passed},\"failed\":{failed},\"na\":{na}}},\"tiers\":[",
        badges.len()
    );
    for (idx, t) in table.tiers().iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"width\":{},\"height\":{},\"target_fps\":{},\"budget_us\":{}}}",
            t.width,
            t.height,
            t.target_fps,
            t.budget_us()
        );
    }
    out.push_str("],\"boards\":[");

    for (idx, (row, badge)) in table.rows().zip(badges.iter()).enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"device_id\":");
        write_json_str(&mut out, &row.device_id);
        let _ = write!(
            out,
            ",\"width\":{},\"height\":{},\"fourcc\":",
            row.width, row.height
        );
        write_json_str(&mut out, &row.fourcc);
        let _ = write!(
            out,
            ",\"samples\":{},\"fps\":{}.{},\"fps_x10\":{},\"latency_us\":{{\"avg\":{},\"p50\":{},\"p90\":{},\"p99\":{},\"max\":{}}},\"latency_ms\":{{\"avg\":{},\"p50\":{},\"p90\":{},\"p99\":{},\"max\":{}}},\"stretch_ladder\":",
            row.samples,
            row.fps_x10 / 10,
            row.fps_x10 % 10,
            row.fps_x10,
            row.avg_us,
            row.p50_us,
            row.p90_us,
            row.p99_us,
            row.max_us,
            fmt_ms_tenths(row.avg_us),
            fmt_ms_tenths(row.p50_us),
            fmt_ms_tenths(row.p90_us),
            fmt_ms_tenths(row.p99_us),
            fmt_ms_tenths(row.max_us)
        );
        write_badge_json(&mut out, badge);
        out.push_str(",\"vision\":");
        match &row.vision_metrics {
            Some(v) => write_vision_json(&mut out, v),
            None => out.push_str("null"),
        }
        out.push_str(",\"camera\":");
        match &row.camera_metrics {
            Some(c) => write_camera_json(&mut out, c),
            None => out.push_str("null"),
        }
        out.push_str(",\"system\":");
        write_system_json(&mut out, row);
        out.push('}');
    }
    out.push_str("]}");
    out
}

fn write_badge_json(out: &mut String, badge: &TierBadge) {
    let _ = write!(
        out,
        "{{\"status\":\"{}\",\"passed\":{},\"badge\":",
        badge.status, badge.passed
    );
    write_json_str(out, &badge.badge);
    out.push_str(",\"highest_tier\":");
    match badge.highest_tier {
        Some(t) => {
            let _ = write!(
                out,
                "{{\"width\":{},\"height\":{},\"target_fps\":{},\"budget_us\":{}}}",
                t.width,
                t.height,
                t.target_fps,
                t.budget_us()
            );
        }
        None => out.push_str("null"),
    }
    out.push_str(",\"rungs\":[");
    for (idx, r) in badge.rungs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"width\":{},\"height\":{},\"target_fps\":{},\"budget_us\":{},\"passed\":{},\"badge\":",
            r.width, r.height, r.target_fps, r.budget_us, r.passed
        );
        write_json_str(out, &r.badge);
        out.push('}');
    }
    out.push_str("]}");
}

fn write_vision_json(out: &mut String, v: &VisionMetrics) {
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"full_us\":{},\"trk_us\":{},\"detected_count\":{},\"relock_hits\":{},\"fallback_count\":{},\"pose_count\":{},\"subpx_err_x100\":{},\"mode_flags\":{},\"mode\":\"{}\"}}",
        v.width,
        v.height,
        v.full_us,
        v.trk_us,
        v.detected_count,
        v.relock_hits,
        v.fallback_count,
        v.pose_count,
        v.subpx_err_x100,
        v.mode_flags,
        v.mode_str()
    );
}

fn write_camera_json(out: &mut String, c: &CameraMetrics) {
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"sensor_fps_x10\":{},\"exposure_us\":{},\"gain_q8\":{},\"disp_boost_q8\":{},\"mean_luma\":{},\"wb_gains_q8\":[{},{},{}],\"csi_drops\":{},\"display_underruns\":{}}}",
        c.width,
        c.height,
        c.sensor_fps_x10,
        c.exposure_us,
        c.gain_q8,
        c.disp_boost_q8,
        c.mean_luma,
        c.wb_gains_q8[0],
        c.wb_gains_q8[1],
        c.wb_gains_q8[2],
        c.csi_drops,
        c.display_underruns
    );
}

fn write_system_json(out: &mut String, r: &BenchRow) {
    let count = usize::from(r.core_count).min(4);
    let _ = write!(out, "{{\"core_count\":{count},\"core_permille\":[");
    for (idx, &pm) in r.core_permille[..count].iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{pm}");
    }
    out.push_str("],\"peak_chip_temp_c_x10\":");
    match r.peak_chip_temp_c_x10 {
        Some(t) => {
            let _ = write!(out, "{t}");
        }
        None => out.push_str("null"),
    }
    out.push_str(",\"peak_sensor_temp_c_x10\":");
    match r.peak_sensor_temp_c_x10 {
        Some(t) => {
            let _ = write!(out, "{t}");
        }
        None => out.push_str("null"),
    }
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

fn resolution_short_name(width: u16, height: u16) -> String {
    match (width, height) {
        (640, 480) => "480p".to_string(),
        (1280, 720) => "720p".to_string(),
        (1920, 1080) => "1080p".to_string(),
        (w, h) if w > 0 && h > 0 => format!("{w}x{h}"),
        _ => "unknown".to_string(),
    }
}

fn fmt_ms_tenths(us: u32) -> String {
    let tenths = us.saturating_add(50) / 100;
    format!("{}.{}", tenths / 10, tenths % 10)
}
