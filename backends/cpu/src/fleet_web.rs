//! Compact real-time web UI JSON and Server-Sent Events (SSE) serializers for [`FleetTelemetry`].
//!
//! Produces single-line RFC 8259 JSON (`to_web_status_json`) and WHATWG-compliant SSE frames
//! (`to_sse_frame`) carrying live per-board FPS, `AVG / P50 / P90 / P99 / MAX` latency (strictly
//! omitting `min`), CPU%, die temperature, SRAM/PSRAM usage, stage breakdown, 6-DOF pose,
//! optical-flow metrics, and alert badges — zero external serialization dependencies.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{DisplayMetrics, FlowMetrics, PoseMetrics, StageTimeline, StreamInfo};
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_alerts::{
    AlertSeverity, AlertThresholds, FleetAlertEvaluator, compute_board_count_summary,
};
use crate::fleet_json::write_json_str;

/// Default SSE `event:` name emitted by [`FleetTelemetry::to_sse_frame`].
pub const DEFAULT_SSE_EVENT: &str = "fleet_status";
/// Default SSE client reconnect interval (`retry:`) in milliseconds.
pub const DEFAULT_SSE_RETRY_MS: u32 = 1_000;

/// Serializes a compact, single-line RFC 8259 live status snapshot for web dashboards and
/// embedded status pages (strictly exposing `AVG / P50 / P90 / P99 / MAX` latency, never `min`).
pub(crate) fn to_web_status_json(
    fleet: &FleetTelemetry,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    let summary = compute_board_count_summary(fleet, now_ms, stale_after_ms, thresholds);
    let evaluator = thresholds.copied().map(FleetAlertEvaluator::new);

    let mut out = String::with_capacity(256 + fleet.len() * 384);
    let _ = write!(
        out,
        "{{\"schema_version\":1,\"now_ms\":{now_ms},\"stale_after_ms\":{stale_after_ms},\"summary\":{},\"boards\":[",
        summary.to_json()
    );

    for (idx, (id, rec)) in fleet.devices().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_board_status(
            &mut out,
            id,
            rec,
            now_ms,
            stale_after_ms,
            evaluator.as_ref(),
        );
    }

    out.push_str("]}");
    out
}

/// Serializes one RFC 8895 / WHATWG Server-Sent Events (SSE) frame using [`DEFAULT_SSE_EVENT`]
/// and [`DEFAULT_SSE_RETRY_MS`], terminated by `\n\n`.
pub(crate) fn to_sse_frame(
    fleet: &FleetTelemetry,
    event_id: u64,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    to_sse_frame_named(
        fleet,
        DEFAULT_SSE_EVENT,
        event_id,
        Some(DEFAULT_SSE_RETRY_MS),
        now_ms,
        stale_after_ms,
        thresholds,
    )
}

/// Serializes one SSE frame with an explicit `event:` name (sanitized against CR/LF injection)
/// and optional `retry:` hint, terminated by `\n\n`.
pub(crate) fn to_sse_frame_named(
    fleet: &FleetTelemetry,
    event: &str,
    event_id: u64,
    retry_ms: Option<u32>,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    let payload = to_web_status_json(fleet, now_ms, stale_after_ms, thresholds);
    let mut clean_event = String::with_capacity(event.len());
    for ch in event.chars() {
        if ch != '\r' && ch != '\n' {
            clean_event.push(ch);
        }
    }
    let event_name = if clean_event.is_empty() {
        DEFAULT_SSE_EVENT
    } else {
        clean_event.as_str()
    };

    let mut out = String::with_capacity(payload.len() + 64);
    let _ = writeln!(out, "id: {event_id}");
    let _ = writeln!(out, "event: {event_name}");
    if let Some(ms) = retry_ms {
        let _ = writeln!(out, "retry: {ms}");
    }
    out.push_str("data: ");
    out.push_str(&payload);
    out.push_str("\n\n");
    out
}

fn write_board_status(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
    evaluator: Option<&FleetAlertEvaluator>,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    let status = if stale { "STALE" } else { "ONLINE" };
    let age_ms = rec.age_ms(now_ms);

    out.push_str("{\"id\":");
    write_json_str(out, id);
    let _ = write!(
        out,
        ",\"status\":\"{status}\",\"age_ms\":{age_ms},\"alert\":"
    );
    write_alert_badges(out, rec, now_ms, stale, evaluator);

    // FPS & AVG/P50/P90/P99/MAX latency (strictly no min).
    match rec.device_stats {
        Some(s) => {
            out.push_str(",\"fps\":");
            write_tenths(out, s.fps_x10);
            let _ = write!(
                out,
                ",\"latency_us\":{{\"avg\":{},\"p50\":{},\"p90\":{},\"p99\":{},\"max\":{}}}",
                s.avg_us, s.p50_us, s.p90_us, s.p99_us, s.max_us
            );
        }
        None => out.push_str(",\"fps\":null,\"latency_us\":null"),
    }

    // CPU%.
    out.push_str(",\"cpu_pct\":");
    match rec.cpu_load_permille() {
        Some(v) => write_tenths(out, u32::from(v)),
        None => out.push_str("null"),
    }

    // Chip temperature in °C.
    out.push_str(",\"temp_c\":");
    match rec
        .system_metrics
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
    {
        Some(t) => write_signed_tenths(out, i32::from(t)),
        None => out.push_str("null"),
    }

    // SRAM & PSRAM (KiB).
    match rec.system_metrics {
        Some(s) if s.sram_total_kb > 0 || s.sram_used_kb > 0 => {
            let _ = write!(
                out,
                ",\"sram_kb\":{{\"used\":{},\"total\":{}}}",
                s.sram_used_kb, s.sram_total_kb
            );
        }
        _ => out.push_str(",\"sram_kb\":null"),
    }
    match rec.system_metrics {
        Some(s) if s.psram_total_kb > 0 || s.psram_used_kb > 0 => {
            let _ = write!(
                out,
                ",\"psram_kb\":{{\"used\":{},\"total\":{}}}",
                s.psram_used_kb, s.psram_total_kb
            );
        }
        _ => out.push_str(",\"psram_kb\":null"),
    }

    // Stream metadata.
    out.push_str(",\"stream\":");
    match rec.stream_info {
        Some(st) => write_stream(out, &st),
        None => out.push_str("null"),
    }

    // Per-stage breakdown.
    out.push_str(",\"stages\":");
    match rec.stage_timeline {
        Some(tl) if !tl.is_empty() => write_stages(out, &tl),
        _ => out.push_str("null"),
    }

    // 6-DOF pose.
    out.push_str(",\"pose\":");
    match rec.pose_metrics {
        Some(p) => write_pose(out, &p),
        None => out.push_str("null"),
    }

    // Optical flow / corner tracking.
    out.push_str(",\"flow\":");
    match rec.flow_metrics {
        Some(f) => write_flow(out, &f),
        None => out.push_str("null"),
    }

    // Display panel / VSYNC / touch.
    out.push_str(",\"display\":");
    match rec.display_metrics {
        Some(d) => write_display(out, &d),
        None => out.push_str("null"),
    }

    out.push('}');
}

fn write_alert_badges(
    out: &mut String,
    rec: &DeviceRecord,
    now_ms: u64,
    stale: bool,
    evaluator: Option<&FleetAlertEvaluator>,
) {
    if let Some(eval) = evaluator {
        let health = eval.evaluate_device(rec, now_ms);
        let _ = write!(
            out,
            "{{\"level\":\"{}\",\"count\":{},\"badges\":[",
            health.severity.as_str(),
            health.violations.len()
        );
        for (idx, v) in health.violations.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"rule\":\"{}\",\"severity\":\"{}\",\"detail\":",
                v.rule.as_str(),
                v.severity.as_str()
            );
            write_json_str(out, &v.detail);
            out.push('}');
        }
        out.push_str("]}");
        return;
    }

    // Default lightweight alert badges matching compute_board_count_summary when thresholds=None.
    let mut badges: Vec<(&'static str, AlertSeverity, &'static str)> = Vec::new();
    let mut level = AlertSeverity::Healthy;
    if stale {
        level = AlertSeverity::Crit;
        badges.push(("stale_device", AlertSeverity::Crit, "telemetry stale"));
    }
    if rec.fault_total > 0 {
        if level < AlertSeverity::Warn {
            level = AlertSeverity::Warn;
        }
        badges.push(("faults", AlertSeverity::Warn, "device faults recorded"));
    }
    if rec.budget.as_ref().is_some_and(|b| b.overruns > 0) {
        if level < AlertSeverity::Warn {
            level = AlertSeverity::Warn;
        }
        badges.push(("overruns", AlertSeverity::Warn, "frame budget overruns"));
    }

    let _ = write!(
        out,
        "{{\"level\":\"{}\",\"count\":{},\"badges\":[",
        level.as_str(),
        badges.len()
    );
    for (idx, (rule, sev, detail)) in badges.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"rule\":\"{rule}\",\"severity\":\"{}\",\"detail\":\"{detail}\"}}",
            sev.as_str()
        );
    }
    out.push_str("]}");
}

fn write_stream(out: &mut String, st: &StreamInfo) {
    let mut fourcc_len = 4;
    while fourcc_len > 0 && st.fourcc[fourcc_len - 1] == b' ' {
        fourcc_len -= 1;
    }
    let mut fourcc = String::with_capacity(fourcc_len);
    for &b in &st.fourcc[..fourcc_len] {
        fourcc.push(if (0x20..=0x7e).contains(&b) {
            b as char
        } else {
            '?'
        });
    }
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"fourcc\":",
        st.width, st.height
    );
    write_json_str(out, &fourcc);
    out.push('}');
}

fn write_stages(out: &mut String, tl: &StageTimeline) {
    let _ = write!(out, "{{\"total_us\":{},\"items\":[", tl.total_us());
    for i in 0..tl.len() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":\"{}\",\"us\":{},\"share_permille\":{}}}",
            tl.stage_ids[i].as_str(),
            tl.stage_us[i],
            tl.share_permille(i)
        );
    }
    out.push_str("]}");
}

fn write_pose(out: &mut String, p: &PoseMetrics) {
    let _ = write!(
        out,
        "{{\"tag_id\":{},\"tag_count\":{},\"status\":\"{}\",\"locked\":{},\"tx_mm\":{},\"ty_mm\":{},\"tz_mm\":{},\"range_mm\":{},\"roll_cdeg\":{},\"pitch_cdeg\":{},\"yaw_cdeg\":{},\"reproj_err_x100\":{},\"solve_us\":{}}}",
        p.tag_id,
        p.tag_count,
        p.status_str(),
        p.is_locked(),
        p.tx_mm,
        p.ty_mm,
        p.tz_mm,
        p.range_mm(),
        p.roll_cdeg,
        p.pitch_cdeg,
        p.yaw_cdeg,
        p.reproj_err_x100,
        p.solve_us
    );
}

fn write_flow(out: &mut String, f: &FlowMetrics) {
    let _ = write!(
        out,
        "{{\"corners\":{},\"tracks_ok\":{},\"inliers\":{},\"blobs\":{},\"ego_dx_q4\":{},\"ego_dy_q4\":{},\"mad_q4\":{},\"detect_us\":{},\"track_us\":{},\"flags\":{}}}",
        f.corners_found,
        f.tracks_ok,
        f.inliers,
        f.blobs_found,
        f.ego_dx_q4,
        f.ego_dy_q4,
        f.mad_q4,
        f.detect_us,
        f.track_us,
        f.flags
    );
}

fn write_display(out: &mut String, d: &DisplayMetrics) {
    let _ = write!(
        out,
        "{{\"panel_w\":{},\"panel_h\":{},\"refresh_hz_x10\":{},\"backlight_permille\":{},\"draw_us\":{},\"commit_us\":{},\"vsync_wait_us\":{},\"underruns\":{},\"vsync_timeouts\":{},\"touch_x\":{},\"touch_y\":{},\"flags\":{},\"touch_active\":{},\"triple_buf\":{},\"vsync_locked\":{}}}",
        d.panel_w,
        d.panel_h,
        d.refresh_hz_x10,
        d.backlight_permille,
        d.draw_us,
        d.commit_us,
        d.vsync_wait_us,
        d.underruns,
        d.vsync_timeouts,
        d.touch_x,
        d.touch_y,
        d.flags,
        d.is_touch_active(),
        d.is_triple_buf(),
        d.is_vsync_locked()
    );
}

fn write_tenths(out: &mut String, value_x10: u32) {
    let _ = write!(out, "{}.{}", value_x10 / 10, value_x10 % 10);
}

fn write_signed_tenths(out: &mut String, value_x10: i32) {
    if value_x10 < 0 {
        out.push('-');
        write_tenths(out, value_x10.unsigned_abs());
    } else {
        write_tenths(out, value_x10 as u32);
    }
}
