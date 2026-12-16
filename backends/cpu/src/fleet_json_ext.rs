//! Extended auxiliary metric RFC 8259 JSON serializers (`0x14..=0x1A`) for
//! [`crate::fleet_json`].

use alloc::string::String;
use core::fmt::Write as _;

use crate::chip::{
    Camera3aMetrics, ColorBlobMetrics, MultiTagPoseMetrics, PowerBudgetMetrics,
    SafetyWatchdogMetrics, StereoMetrics, VisualOdometryMetrics,
};

pub(crate) fn write_stereo_metrics_json(out: &mut String, s: &StereoMetrics) {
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

pub(crate) fn write_color_blob_metrics_json(out: &mut String, c: &ColorBlobMetrics) {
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

pub(crate) fn write_vo_metrics_json(out: &mut String, v: &VisualOdometryMetrics) {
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

pub(crate) fn write_camera_3a_metrics_json(out: &mut String, c: &Camera3aMetrics) {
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

pub(crate) fn write_multi_tag_pose_metrics_json(out: &mut String, m: &MultiTagPoseMetrics) {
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

pub(crate) fn write_safety_watchdog_metrics_json(out: &mut String, s: &SafetyWatchdogMetrics) {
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

pub(crate) fn write_power_budget_metrics_json(out: &mut String, p: &PowerBudgetMetrics) {
    let _ = write!(out, "{{\"pack_mv\":{},\"soc_permille\":", p.pack_mv);
    match p.soc_permille_opt() {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
    let _ = write!(out, ",\"pack_ma\":{},\"die_temp_cdeg\":", p.pack_ma);
    if p.die_temp_cdeg == PowerBudgetMetrics::TEMP_NA {
        out.push_str("null");
    } else {
        let _ = write!(out, "{}", p.die_temp_cdeg);
    }
    let _ = write!(
        out,
        ",\"power_tier\":{},\"tier\":\"{}\",\"drive_scale_q8\":{},\"drive_scale_pct\":{},\"preview_hz_cap\":{},\"flags\":{},\"brownout_trips\":{},\"rail_mv\":[{},{},{}],\"fuel_gauge_ok\":{},\"rail_mon_ok\":{},\"brownout_active\":{},\"charging\":{},\"thermal_derate\":{},\"low_soc\":{}}}",
        p.power_tier,
        p.tier_str(),
        p.drive_scale_q8,
        p.drive_scale_pct(),
        p.preview_hz_cap,
        p.flags,
        p.brownout_trips,
        p.rail_mv[0],
        p.rail_mv[1],
        p.rail_mv[2],
        p.is_fuel_gauge_ok(),
        p.is_rail_mon_ok(),
        p.is_brownout_active(),
        p.is_charging(),
        p.is_thermal_derate(),
        p.is_low_soc()
    );
}
