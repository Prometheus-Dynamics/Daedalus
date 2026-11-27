//! Compact real-time web UI JSON and Server-Sent Events (SSE) serializers for [`FleetTelemetry`].
//!
//! Produces single-line RFC 8259 JSON (`to_web_status_json`) and WHATWG-compliant SSE frames
//! (`to_sse_frame`) carrying live per-board FPS, `AVG / P50 / P90 / P99 / MAX` latency (strictly
//! omitting `min`), CPU%, die temperature, SRAM/PSRAM usage, stage breakdown, 6-DOF pose,
//! optical-flow metrics, and alert badges — zero external serialization dependencies.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{
    Camera3aMetrics, ColorBlobMetrics, DisplayMetrics, FlowMetrics, MultiTagPoseMetrics,
    PoseMetrics, PowerBudgetMetrics, SafetyWatchdogMetrics, StageTimeline, StereoMetrics,
    StreamInfo, VisualOdometryMetrics,
};
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_alerts::{
    AlertSeverity, AlertThresholds, FleetAlertEvaluator, compute_board_count_summary,
};
use crate::fleet_json::write_json_str;
pub use crate::fleet_web_bundle::{MAX_LIVE_WEB_APP_BYTES, render_live_web_app_html};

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

    // Stereo disparity / depth / LRC.
    out.push_str(",\"stereo\":");
    match rec.stereo_metrics {
        Some(s) => write_stereo(out, &s),
        None => out.push_str("null"),
    }

    // Color-target segmentation / morph / blob detection.
    out.push_str(",\"color_blob\":");
    match rec.color_blob_metrics {
        Some(b) => write_color_blob(out, &b),
        None => out.push_str("null"),
    }

    // 2D similarity visual odometry.
    out.push_str(",\"vo\":");
    match rec.vo_metrics {
        Some(v) => write_vo(out, &v),
        None => out.push_str("null"),
    }

    // Single-pass camera 3A statistics.
    out.push_str(",\"camera_3a\":");
    match rec.camera_3a_metrics {
        Some(c) => write_camera_3a(out, &c),
        None => out.push_str("null"),
    }

    // Multi-tag 6-DOF field-frame pose.
    out.push_str(",\"multi_tag_pose\":");
    match rec.multi_tag_pose_metrics {
        Some(m) => write_multi_tag_pose(out, &m),
        None => out.push_str("null"),
    }

    // Safety stop watchdog & obstacle radar.
    out.push_str(",\"safety\":");
    match rec.safety_watchdog_metrics {
        Some(sf) => write_safety(out, &sf),
        None => out.push_str("null"),
    }

    // Power-budget, fuel-gauge, rails & brownout governor.
    out.push_str(",\"power_budget\":");
    match rec.power_budget_metrics {
        Some(pb) => write_power_budget(out, &pb),
        None => out.push_str("null"),
    }

    // Bounded history ring (last TELEMETRY_HISTORY_CAP samples: FPS, AVG, P99; strictly no min).
    out.push_str(",\"history\":");
    write_history(out, rec);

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

fn write_stereo(out: &mut String, s: &StereoMetrics) {
    let _ = write!(
        out,
        "{{\"disparity_us\":{},\"valid_pct_x100\":{},\"lrc_rejected_pct_x100\":{},\"nearest_depth_mm\":{},\"nearest_sector_idx\":{},\"max_disparity\":{},\"baseline_um_x10\":{},\"focal_px\":{},\"flags\":{},\"valid\":{},\"lrc_enabled\":{},\"obstacle_near\":{},\"subpixel\":{},\"rectified\":{}}}",
        s.disparity_us,
        s.valid_pct_x100,
        s.lrc_rejected_pct_x100,
        s.nearest_depth_mm,
        s.nearest_sector_idx,
        s.max_disparity,
        s.baseline_um_x10,
        s.focal_px,
        s.flags,
        s.is_valid(),
        s.is_lrc_enabled(),
        s.is_obstacle_near(),
        s.is_subpixel(),
        s.is_rectified()
    );
}

fn write_color_blob(out: &mut String, c: &ColorBlobMetrics) {
    let _ = write!(
        out,
        "{{\"mask_us\":{},\"morph_us\":{},\"blob_us\":{},\"total_us\":{},\"blob_count\":{},\"largest_area_px\":{},\"largest_cx\":{},\"largest_cy\":{},\"gate_id\":{},\"flags\":{},\"locked\":{},\"morph_erode\":{},\"morph_dilate\":{},\"saturated\":{},\"roi_active\":{}}}",
        c.mask_us,
        c.morph_us,
        c.blob_us,
        c.total_us(),
        c.blob_count,
        c.largest_area_px,
        c.largest_cx,
        c.largest_cy,
        c.gate_id,
        c.flags,
        c.is_locked(),
        c.is_morph_erode(),
        c.is_morph_dilate(),
        c.is_saturated(),
        c.is_roi_active()
    );
}

fn write_vo(out: &mut String, v: &VisualOdometryMetrics) {
    let _ = write!(
        out,
        "{{\"vo_us\":{},\"matches\":{},\"inliers\":{},\"inlier_permille\":{},\"dx_q4\":{},\"dy_q4\":{},\"yaw_cdeg\":{},\"scale_q12\":{},\"flags\":{},\"valid\":{},\"keyframe\":{},\"low_texture\":{},\"degenerate\":{},\"track_lost\":{}}}",
        v.vo_us,
        v.matches,
        v.inliers,
        v.inlier_permille(),
        v.dx_q4,
        v.dy_q4,
        v.yaw_cdeg,
        v.scale_q12,
        v.flags,
        v.is_valid(),
        v.is_keyframe(),
        v.is_low_texture(),
        v.is_degenerate(),
        v.is_track_lost()
    );
}

fn write_camera_3a(out: &mut String, c: &Camera3aMetrics) {
    let _ = write!(
        out,
        "{{\"stats_us\":{},\"mean_luma\":{},\"r_gain_q8\":{},\"g_gain_q8\":{},\"b_gain_q8\":{},\"shadow_clip_pct_x100\":{},\"highlight_clip_pct_x100\":{},\"focus_score\":{},\"exposure_us\":{},\"gain_q8\":{},\"flags\":{},\"ae_locked\":{},\"awb_locked\":{},\"af_locked\":{},\"clipping\":{},\"low_light\":{}}}",
        c.stats_us,
        c.mean_luma,
        c.r_gain_q8,
        c.g_gain_q8,
        c.b_gain_q8,
        c.shadow_clip_pct_x100,
        c.highlight_clip_pct_x100,
        c.focus_score,
        c.exposure_us,
        c.gain_q8,
        c.flags,
        c.is_ae_locked(),
        c.is_awb_locked(),
        c.is_af_locked(),
        c.is_clipping(),
        c.is_low_light()
    );
}

fn write_multi_tag_pose(out: &mut String, m: &MultiTagPoseMetrics) {
    let _ = write!(
        out,
        "{{\"solve_us\":{},\"reproj_err_mpix\":{},\"field_x_mm\":{},\"field_y_mm\":{},\"field_z_mm\":{},\"roll_cdeg\":{},\"pitch_cdeg\":{},\"yaw_cdeg\":{},\"tags_used\":{},\"iterations\":{},\"flags\":{},\"converged\":{},\"multi_tag\":{},\"fallback_single\":{},\"high_reproj\":{},\"outlier_rejected\":{},\"stale\":{}}}",
        m.solve_us,
        m.reproj_err_mpix,
        m.field_x_mm,
        m.field_y_mm,
        m.field_z_mm,
        m.roll_cdeg,
        m.pitch_cdeg,
        m.yaw_cdeg,
        m.tags_used,
        m.iterations,
        m.flags,
        m.is_converged(),
        m.is_multi_tag(),
        m.is_fallback_single(),
        m.is_high_reproj(),
        m.is_outlier_rejected(),
        m.is_stale()
    );
}

fn write_safety(out: &mut String, s: &SafetyWatchdogMetrics) {
    let _ = write!(
        out,
        "{{\"watchdog_state\":{},\"state\":\"{}\",\"nearest_sector_idx\":{},\"flags\":{},\"nearest_obstacle_mm\":{},\"clear_streak\":{},\"pose_age_us\":{},\"radar_age_us\":{},\"estop_count\":{},\"pose_fresh\":{},\"radar_fresh\":{},\"estop_active\":{},\"manual_override\":{},\"obstacle_warn\":{}}}",
        s.watchdog_state,
        s.state_str(),
        s.nearest_sector_idx,
        s.flags,
        s.nearest_obstacle_mm,
        s.clear_streak,
        s.pose_age_us,
        s.radar_age_us,
        s.estop_count,
        s.is_pose_fresh(),
        s.is_radar_fresh(),
        s.is_estop_active(),
        s.is_manual_override(),
        s.is_obstacle_warn()
    );
}

fn write_power_budget(out: &mut String, p: &PowerBudgetMetrics) {
    crate::fleet_json_ext::write_power_budget_metrics_json(out, p);
}

fn write_history(out: &mut String, rec: &DeviceRecord) {
    out.push_str("{\"fps\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_tenths(out, sample.fps_x10);
    }
    out.push_str("],\"avg_us\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", sample.avg_us);
    }
    out.push_str("],\"p99_us\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", sample.p99_us);
    }
    out.push_str("]}");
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
