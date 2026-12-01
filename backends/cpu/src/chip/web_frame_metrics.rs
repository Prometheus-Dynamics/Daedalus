//! Zero-alloc, zero-`core::fmt`, zero-float OpenMetrics 1.0 text exposition writer
//! ([`write_openmetrics_no_std`]) for bare-metal MCU `/metrics` endpoints.

use super::camera::CameraMetrics;
use super::camera_3a::Camera3aMetrics;
use super::color_blob::ColorBlobMetrics;
use super::display::DisplayMetrics;
use super::multi_tag_pose::MultiTagPoseMetrics;
use super::power_budget::PowerBudgetMetrics;
use super::safety::SafetyWatchdogMetrics;
use super::stats::DeviceStats;
use super::stereo::StereoMetrics;
use super::system_metrics::SystemMetrics;
use super::vision::VisionMetrics;
use super::vo::VisualOdometryMetrics;
use super::web_frame::{ByteWriter, StatusMetrics, WebFrameError};

/// Writes zero-alloc, zero-`core::fmt`, zero-float OpenMetrics 1.0 text exposition directly from
/// on-chip telemetry structs into `out` (strictly exposing `AVG / P50 / P90 / P99 / MAX` latency,
/// omitting `min`, and terminating with `# EOF\n`).
pub fn write_openmetrics_no_std(
    out: &mut [u8],
    stats: &DeviceStats,
    system: Option<&SystemMetrics>,
    camera: Option<&CameraMetrics>,
    vision: Option<&VisionMetrics>,
    display: Option<&DisplayMetrics>,
) -> Result<usize, WebFrameError> {
    write_openmetrics_with_metrics_no_std(
        out,
        stats,
        &StatusMetrics {
            system,
            camera,
            vision,
            display,
            stereo: None,
            color_blob: None,
            vo: None,
            camera_3a: None,
            multi_tag_pose: None,
            safety: None,
            power_budget: None,
        },
    )
}

/// Writes zero-alloc, zero-`core::fmt`, zero-float OpenMetrics 1.0 text exposition directly from
/// on-chip telemetry structs including optional [`super::StereoMetrics`] (`mcu_stereo_*`).
pub fn write_openmetrics_with_metrics_no_std(
    out: &mut [u8],
    stats: &DeviceStats,
    metrics: &StatusMetrics<'_>,
) -> Result<usize, WebFrameError> {
    let system = metrics.system;
    let camera = metrics.camera;
    let vision = metrics.vision;
    let display = metrics.display;
    let mut w = ByteWriter::new(out);
    w.bytes(b"# TYPE mcu_fps gauge\nmcu_fps ")?;
    w.tenths_u32(stats.fps_x10)?;
    w.bytes(b"\n# TYPE mcu_frame_latency_us gauge\nmcu_frame_latency_us{stat=\"avg\"} ")?;
    w.u32(stats.avg_us)?;
    w.bytes(b"\nmcu_frame_latency_us{stat=\"p50\"} ")?;
    w.u32(stats.p50_us)?;
    w.bytes(b"\nmcu_frame_latency_us{stat=\"p90\"} ")?;
    w.u32(stats.p90_us)?;
    w.bytes(b"\nmcu_frame_latency_us{stat=\"p99\"} ")?;
    w.u32(stats.p99_us)?;
    w.bytes(b"\nmcu_frame_latency_us{stat=\"max\"} ")?;
    w.u32(stats.max_us)?;
    w.bytes(b"\n# TYPE mcu_frames counter\nmcu_frames_total ")?;
    w.u32(stats.frame_count)?;
    w.bytes(b"\n# TYPE mcu_drops counter\nmcu_drops_total ")?;
    w.u32(stats.drop_count)?;
    w.bytes(b"\n# TYPE mcu_heap_used_bytes gauge\nmcu_heap_used_bytes ")?;
    w.u32(stats.heap_used_bytes)?;
    w.bytes(b"\n# TYPE mcu_heap_free_bytes gauge\nmcu_heap_free_bytes ")?;
    w.u32(stats.heap_free_bytes)?;
    w.bytes(b"\n# TYPE mcu_uptime_seconds gauge\nmcu_uptime_seconds ")?;
    w.u32(stats.uptime_s)?;
    w.byte(b'\n')?;

    let temp = system
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| stats.temp_c_x10());
    if let Some(t) = temp {
        w.bytes(b"# TYPE mcu_chip_temp_celsius gauge\nmcu_chip_temp_celsius ")?;
        w.signed_tenths(i32::from(t))?;
        w.byte(b'\n')?;
    }

    if let Some(sys) = system {
        let cores = usize::from(sys.core_count).min(SystemMetrics::MAX_CORES);
        if cores > 0 {
            w.bytes(b"# TYPE mcu_core_load_pct gauge\n")?;
            for (i, &permille) in sys.core_permille.iter().take(cores).enumerate() {
                w.bytes(b"mcu_core_load_pct{core=\"")?;
                w.u32(i as u32)?;
                w.bytes(b"\"} ")?;
                w.tenths_u32(u32::from(permille))?;
                w.byte(b'\n')?;
            }
        }
        w.bytes(b"# TYPE mcu_sram_used_kb gauge\nmcu_sram_used_kb ")?;
        w.u32(sys.sram_used_kb)?;
        w.bytes(b"\n# TYPE mcu_sram_total_kb gauge\nmcu_sram_total_kb ")?;
        w.u32(sys.sram_total_kb)?;
        w.bytes(b"\n# TYPE mcu_psram_used_kb gauge\nmcu_psram_used_kb ")?;
        w.u32(sys.psram_used_kb)?;
        w.bytes(b"\n# TYPE mcu_psram_total_kb gauge\nmcu_psram_total_kb ")?;
        w.u32(sys.psram_total_kb)?;
        w.byte(b'\n')?;
    }

    if let Some(cam) = camera {
        w.bytes(b"# TYPE mcu_camera_sensor_fps gauge\nmcu_camera_sensor_fps ")?;
        w.tenths_u32(u32::from(cam.sensor_fps_x10))?;
        w.bytes(b"\n# TYPE mcu_camera_exposure_us gauge\nmcu_camera_exposure_us ")?;
        w.u32(cam.exposure_us)?;
        w.bytes(b"\n# TYPE mcu_camera_mean_luma gauge\nmcu_camera_mean_luma ")?;
        w.u32(u32::from(cam.mean_luma))?;
        w.bytes(b"\n# TYPE mcu_camera_csi_drops counter\nmcu_camera_csi_drops_total ")?;
        w.u32(cam.csi_drops)?;
        w.byte(b'\n')?;
    }

    if let Some(vis) = vision {
        w.bytes(b"# TYPE mcu_vision_full_us gauge\nmcu_vision_full_us ")?;
        w.u32(vis.full_us)?;
        w.bytes(b"\n# TYPE mcu_vision_trk_us gauge\nmcu_vision_trk_us ")?;
        w.u32(vis.trk_us)?;
        w.bytes(b"\n# TYPE mcu_vision_detected gauge\nmcu_vision_detected ")?;
        w.u32(u32::from(vis.detected_count))?;
        w.bytes(b"\n# TYPE mcu_vision_poses gauge\nmcu_vision_poses ")?;
        w.u32(u32::from(vis.pose_count))?;
        w.byte(b'\n')?;
    }

    if let Some(disp) = display {
        w.bytes(b"# TYPE mcu_display_refresh_hz gauge\nmcu_display_refresh_hz ")?;
        w.tenths_u32(u32::from(disp.refresh_hz_x10))?;
        w.bytes(b"\n# TYPE mcu_display_backlight_pct gauge\nmcu_display_backlight_pct ")?;
        w.tenths_u32(u32::from(disp.backlight_permille.min(1_000)))?;
        w.bytes(b"\n# TYPE mcu_display_stage_us gauge\nmcu_display_stage_us{stage=\"draw\"} ")?;
        w.u32(disp.draw_us)?;
        w.bytes(b"\nmcu_display_stage_us{stage=\"commit\"} ")?;
        w.u32(disp.commit_us)?;
        w.bytes(b"\nmcu_display_stage_us{stage=\"vsync_wait\"} ")?;
        w.u32(disp.vsync_wait_us)?;
        w.bytes(b"\n# TYPE mcu_display_underruns counter\nmcu_display_underruns_total ")?;
        w.u32(u32::from(disp.underruns))?;
        w.bytes(b"\n# TYPE mcu_display_vsync_timeouts counter\nmcu_display_vsync_timeouts_total ")?;
        w.u32(u32::from(disp.vsync_timeouts))?;
        w.byte(b'\n')?;
    }

    if let Some(st) = metrics.stereo {
        w.bytes(b"# TYPE mcu_stereo_disparity_us gauge\nmcu_stereo_disparity_us ")?;
        w.u32(st.disparity_us)?;
        w.bytes(b"\n# TYPE mcu_stereo_valid_pct gauge\nmcu_stereo_valid_pct ")?;
        w.tenths_u32(st.valid_pct_x10())?;
        w.bytes(b"\n# TYPE mcu_stereo_lrc_rejected_pct gauge\nmcu_stereo_lrc_rejected_pct ")?;
        w.tenths_u32(st.lrc_rejected_pct_x10())?;
        w.bytes(b"\n# TYPE mcu_stereo_nearest_depth_mm gauge\nmcu_stereo_nearest_depth_mm ")?;
        w.u32(st.nearest_depth_mm)?;
        w.bytes(b"\n# TYPE mcu_stereo_max_disparity gauge\nmcu_stereo_max_disparity ")?;
        w.u32(u32::from(st.max_disparity))?;
        w.byte(b'\n')?;
    }

    if let Some(cb) = metrics.color_blob {
        w.bytes(b"# TYPE mcu_color_blob_stage_us gauge\nmcu_color_blob_stage_us{stage=\"mask\"} ")?;
        w.u32(cb.mask_us)?;
        w.bytes(b"\nmcu_color_blob_stage_us{stage=\"morph\"} ")?;
        w.u32(cb.morph_us)?;
        w.bytes(b"\nmcu_color_blob_stage_us{stage=\"blob\"} ")?;
        w.u32(cb.blob_us)?;
        w.bytes(b"\n# TYPE mcu_color_blob_count gauge\nmcu_color_blob_count ")?;
        w.u32(u32::from(cb.blob_count))?;
        w.bytes(b"\n# TYPE mcu_color_blob_largest_area_px gauge\nmcu_color_blob_largest_area_px ")?;
        w.u32(cb.largest_area_px)?;
        w.byte(b'\n')?;
    }

    if let Some(vo) = metrics.vo {
        w.bytes(b"# TYPE mcu_vo_us gauge\nmcu_vo_us ")?;
        w.u32(vo.vo_us)?;
        w.bytes(b"\n# TYPE mcu_vo_matches gauge\nmcu_vo_matches ")?;
        w.u32(u32::from(vo.matches))?;
        w.bytes(b"\n# TYPE mcu_vo_inliers gauge\nmcu_vo_inliers ")?;
        w.u32(u32::from(vo.inliers))?;
        w.bytes(b"\n# TYPE mcu_vo_inlier_ratio_pct gauge\nmcu_vo_inlier_ratio_pct ")?;
        w.tenths_u32(u32::from(vo.inlier_permille()))?;
        w.bytes(b"\n# TYPE mcu_vo_yaw_cdeg gauge\nmcu_vo_yaw_cdeg ")?;
        w.i32(i32::from(vo.yaw_cdeg))?;
        w.byte(b'\n')?;
    }

    if let Some(c) = metrics.camera_3a {
        w.bytes(b"# TYPE mcu_camera_3a_stats_us gauge\nmcu_camera_3a_stats_us ")?;
        w.u32(c.stats_us)?;
        w.bytes(b"\n# TYPE mcu_camera_3a_mean_luma gauge\nmcu_camera_3a_mean_luma ")?;
        w.u32(u32::from(c.mean_luma))?;
        w.bytes(b"\n# TYPE mcu_camera_3a_exposure_us gauge\nmcu_camera_3a_exposure_us ")?;
        w.u32(c.exposure_us)?;
        w.bytes(b"\n# TYPE mcu_camera_3a_focus_score gauge\nmcu_camera_3a_focus_score ")?;
        w.u32(c.focus_score)?;
        w.bytes(b"\n# TYPE mcu_camera_3a_clip_pct gauge\nmcu_camera_3a_clip_pct{end=\"shadow\"} ")?;
        w.tenths_u32(c.shadow_clip_pct_x10())?;
        w.bytes(b"\nmcu_camera_3a_clip_pct{end=\"highlight\"} ")?;
        w.tenths_u32(c.highlight_clip_pct_x10())?;
        w.byte(b'\n')?;
    }

    if let Some(m) = metrics.multi_tag_pose {
        w.bytes(b"# TYPE mcu_multitag_solve_us gauge\nmcu_multitag_solve_us ")?;
        w.u32(m.solve_us)?;
        w.bytes(b"\n# TYPE mcu_multitag_reproj_err_mpix gauge\nmcu_multitag_reproj_err_mpix ")?;
        w.u32(m.reproj_err_mpix)?;
        w.bytes(b"\n# TYPE mcu_multitag_tags_used gauge\nmcu_multitag_tags_used ")?;
        w.u32(u32::from(m.tags_used))?;
        w.bytes(b"\n# TYPE mcu_multitag_iterations gauge\nmcu_multitag_iterations ")?;
        w.u32(u32::from(m.iterations))?;
        w.bytes(b"\n# TYPE mcu_multitag_field_mm gauge\nmcu_multitag_field_mm{axis=\"x\"} ")?;
        w.i32(m.field_x_mm)?;
        w.bytes(b"\nmcu_multitag_field_mm{axis=\"y\"} ")?;
        w.i32(m.field_y_mm)?;
        w.bytes(b"\nmcu_multitag_field_mm{axis=\"z\"} ")?;
        w.i32(m.field_z_mm)?;
        w.byte(b'\n')?;
    }

    if let Some(sf) = metrics.safety {
        w.bytes(b"# TYPE mcu_safety_watchdog_state gauge\nmcu_safety_watchdog_state ")?;
        w.u32(u32::from(sf.watchdog_state))?;
        w.bytes(b"\n# TYPE mcu_safety_nearest_obstacle_mm gauge\nmcu_safety_nearest_obstacle_mm ")?;
        w.u32(u32::from(sf.nearest_obstacle_mm))?;
        w.bytes(b"\n# TYPE mcu_safety_pose_age_us gauge\nmcu_safety_pose_age_us ")?;
        w.u32(sf.pose_age_us)?;
        w.bytes(b"\n# TYPE mcu_safety_radar_age_us gauge\nmcu_safety_radar_age_us ")?;
        w.u32(sf.radar_age_us)?;
        w.bytes(b"\n# TYPE mcu_safety_clear_streak gauge\nmcu_safety_clear_streak ")?;
        w.u32(u32::from(sf.clear_streak))?;
        w.bytes(b"\n# TYPE mcu_safety_estops counter\nmcu_safety_estops_total ")?;
        w.u32(sf.estop_count)?;
        w.byte(b'\n')?;
    }

    if let Some(pb) = metrics.power_budget {
        w.bytes(b"# TYPE mcu_power_budget_pack_mv gauge\nmcu_power_budget_pack_mv ")?;
        w.u32(u32::from(pb.pack_mv))?;
        if let Some(soc) = pb.soc_permille_opt() {
            w.bytes(b"\n# TYPE mcu_power_budget_soc_pct gauge\nmcu_power_budget_soc_pct ")?;
            w.tenths_u32(u32::from(soc))?;
        }
        w.bytes(b"\n# TYPE mcu_power_budget_pack_ma gauge\nmcu_power_budget_pack_ma ")?;
        w.i32(pb.pack_ma)?;
        if let Some(t) = pb.die_temp_c_x10() {
            w.bytes(b"\n# TYPE mcu_power_budget_die_temp_c gauge\nmcu_power_budget_die_temp_c ")?;
            w.signed_tenths(i32::from(t))?;
        }
        w.bytes(b"\n# TYPE mcu_power_budget_tier gauge\nmcu_power_budget_tier ")?;
        w.u32(u32::from(pb.power_tier))?;
        w.bytes(
            b"\n# TYPE mcu_power_budget_drive_scale_pct gauge\nmcu_power_budget_drive_scale_pct ",
        )?;
        w.u32(u32::from(pb.drive_scale_pct()))?;
        w.bytes(b"\n# TYPE mcu_power_budget_brownout_trips counter\nmcu_power_budget_brownout_trips_total ")?;
        w.u32(u32::from(pb.brownout_trips))?;
        w.byte(b'\n')?;
    }

    w.bytes(b"# EOF\n")?;
    Ok(w.len())
}

pub(super) fn write_system_json(
    w: &mut ByteWriter<'_>,
    s: &SystemMetrics,
) -> Result<(), WebFrameError> {
    let count = usize::from(s.core_count).min(SystemMetrics::MAX_CORES);
    w.bytes(b"{\"core_count\":")?;
    w.u32(count as u32)?;
    w.bytes(b",\"core_permille\":[")?;
    for (i, &permille) in s.core_permille.iter().take(count).enumerate() {
        if i > 0 {
            w.byte(b',')?;
        }
        w.u32(u32::from(permille))?;
    }
    w.bytes(b"],\"sram_used_kb\":")?;
    w.u32(s.sram_used_kb)?;
    w.bytes(b",\"sram_total_kb\":")?;
    w.u32(s.sram_total_kb)?;
    w.bytes(b",\"psram_used_kb\":")?;
    w.u32(s.psram_used_kb)?;
    w.bytes(b",\"psram_total_kb\":")?;
    w.u32(s.psram_total_kb)?;
    w.bytes(b",\"chip_temp_c\":")?;
    match s.chip_temp_c_x10() {
        Some(t) => w.signed_tenths(i32::from(t))?,
        None => w.bytes(b"null")?,
    }
    w.byte(b'}')
}

pub(super) fn write_camera_json(
    w: &mut ByteWriter<'_>,
    c: &CameraMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"width\":")?;
    w.u32(u32::from(c.width))?;
    w.bytes(b",\"height\":")?;
    w.u32(u32::from(c.height))?;
    w.bytes(b",\"fps\":")?;
    w.tenths_u32(u32::from(c.sensor_fps_x10))?;
    w.bytes(b",\"exposure_us\":")?;
    w.u32(c.exposure_us)?;
    w.bytes(b",\"gain_q8\":")?;
    w.u32(u32::from(c.gain_q8))?;
    w.bytes(b",\"mean_luma\":")?;
    w.u32(u32::from(c.mean_luma))?;
    w.bytes(b",\"csi_drops\":")?;
    w.u32(c.csi_drops)?;
    w.bytes(b",\"display_underruns\":")?;
    w.u32(c.display_underruns)?;
    w.byte(b'}')
}

pub(super) fn write_vision_json(
    w: &mut ByteWriter<'_>,
    v: &VisionMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"width\":")?;
    w.u32(u32::from(v.width))?;
    w.bytes(b",\"height\":")?;
    w.u32(u32::from(v.height))?;
    w.bytes(b",\"mode\":\"")?;
    w.bytes(v.mode_str().as_bytes())?;
    w.bytes(b"\",\"full_us\":")?;
    w.u32(v.full_us)?;
    w.bytes(b",\"trk_us\":")?;
    w.u32(v.trk_us)?;
    w.bytes(b",\"detected\":")?;
    w.u32(u32::from(v.detected_count))?;
    w.bytes(b",\"poses\":")?;
    w.u32(u32::from(v.pose_count))?;
    w.bytes(b",\"relock_hits\":")?;
    w.u32(v.relock_hits)?;
    w.bytes(b",\"fallbacks\":")?;
    w.u32(v.fallback_count)?;
    w.bytes(b",\"subpx_err_x100\":")?;
    w.u32(u32::from(v.subpx_err_x100))?;
    w.byte(b'}')
}

pub(super) fn write_display_json(
    w: &mut ByteWriter<'_>,
    d: &DisplayMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"panel_w\":")?;
    w.u32(u32::from(d.panel_w))?;
    w.bytes(b",\"panel_h\":")?;
    w.u32(u32::from(d.panel_h))?;
    w.bytes(b",\"refresh_hz_x10\":")?;
    w.u32(u32::from(d.refresh_hz_x10))?;
    w.bytes(b",\"backlight_permille\":")?;
    w.u32(u32::from(d.backlight_permille))?;
    w.bytes(b",\"draw_us\":")?;
    w.u32(d.draw_us)?;
    w.bytes(b",\"commit_us\":")?;
    w.u32(d.commit_us)?;
    w.bytes(b",\"vsync_wait_us\":")?;
    w.u32(d.vsync_wait_us)?;
    w.bytes(b",\"underruns\":")?;
    w.u32(u32::from(d.underruns))?;
    w.bytes(b",\"vsync_timeouts\":")?;
    w.u32(u32::from(d.vsync_timeouts))?;
    w.bytes(b",\"touch_x\":")?;
    w.u32(u32::from(d.touch_x))?;
    w.bytes(b",\"touch_y\":")?;
    w.u32(u32::from(d.touch_y))?;
    w.bytes(b",\"touch_active\":")?;
    w.bool_lit(d.is_touch_active())?;
    w.bytes(b",\"triple_buf\":")?;
    w.bool_lit(d.is_triple_buf())?;
    w.bytes(b",\"vsync_locked\":")?;
    w.bool_lit(d.is_vsync_locked())?;
    w.byte(b'}')
}

pub(super) fn write_stereo_json(
    w: &mut ByteWriter<'_>,
    s: &StereoMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"disparity_us\":")?;
    w.u32(s.disparity_us)?;
    w.bytes(b",\"valid_pct_x100\":")?;
    w.u32(u32::from(s.valid_pct_x100))?;
    w.bytes(b",\"lrc_rejected_pct_x100\":")?;
    w.u32(u32::from(s.lrc_rejected_pct_x100))?;
    w.bytes(b",\"nearest_depth_mm\":")?;
    w.u32(s.nearest_depth_mm)?;
    w.bytes(b",\"nearest_sector_idx\":")?;
    w.u32(u32::from(s.nearest_sector_idx))?;
    w.bytes(b",\"max_disparity\":")?;
    w.u32(u32::from(s.max_disparity))?;
    w.bytes(b",\"baseline_um_x10\":")?;
    w.u32(u32::from(s.baseline_um_x10))?;
    w.bytes(b",\"focal_px\":")?;
    w.u32(u32::from(s.focal_px))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(s.flags))?;
    w.byte(b'}')
}

pub(super) fn write_color_blob_json(
    w: &mut ByteWriter<'_>,
    c: &ColorBlobMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"mask_us\":")?;
    w.u32(c.mask_us)?;
    w.bytes(b",\"morph_us\":")?;
    w.u32(c.morph_us)?;
    w.bytes(b",\"blob_us\":")?;
    w.u32(c.blob_us)?;
    w.bytes(b",\"blob_count\":")?;
    w.u32(u32::from(c.blob_count))?;
    w.bytes(b",\"largest_area_px\":")?;
    w.u32(c.largest_area_px)?;
    w.bytes(b",\"largest_cx\":")?;
    w.u32(u32::from(c.largest_cx))?;
    w.bytes(b",\"largest_cy\":")?;
    w.u32(u32::from(c.largest_cy))?;
    w.bytes(b",\"gate_id\":")?;
    w.u32(u32::from(c.gate_id))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(c.flags))?;
    w.byte(b'}')
}

pub(super) fn write_vo_json(
    w: &mut ByteWriter<'_>,
    v: &VisualOdometryMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"vo_us\":")?;
    w.u32(v.vo_us)?;
    w.bytes(b",\"matches\":")?;
    w.u32(u32::from(v.matches))?;
    w.bytes(b",\"inliers\":")?;
    w.u32(u32::from(v.inliers))?;
    w.bytes(b",\"dx_q4\":")?;
    w.i32(i32::from(v.dx_q4))?;
    w.bytes(b",\"dy_q4\":")?;
    w.i32(i32::from(v.dy_q4))?;
    w.bytes(b",\"yaw_cdeg\":")?;
    w.i32(i32::from(v.yaw_cdeg))?;
    w.bytes(b",\"scale_q12\":")?;
    w.u32(u32::from(v.scale_q12))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(v.flags))?;
    w.byte(b'}')
}

pub(super) fn write_camera_3a_json(
    w: &mut ByteWriter<'_>,
    c: &Camera3aMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"stats_us\":")?;
    w.u32(c.stats_us)?;
    w.bytes(b",\"mean_luma\":")?;
    w.u32(u32::from(c.mean_luma))?;
    w.bytes(b",\"r_gain_q8\":")?;
    w.u32(u32::from(c.r_gain_q8))?;
    w.bytes(b",\"g_gain_q8\":")?;
    w.u32(u32::from(c.g_gain_q8))?;
    w.bytes(b",\"b_gain_q8\":")?;
    w.u32(u32::from(c.b_gain_q8))?;
    w.bytes(b",\"shadow_clip_pct_x100\":")?;
    w.u32(u32::from(c.shadow_clip_pct_x100))?;
    w.bytes(b",\"highlight_clip_pct_x100\":")?;
    w.u32(u32::from(c.highlight_clip_pct_x100))?;
    w.bytes(b",\"focus_score\":")?;
    w.u32(c.focus_score)?;
    w.bytes(b",\"exposure_us\":")?;
    w.u32(c.exposure_us)?;
    w.bytes(b",\"gain_q8\":")?;
    w.u32(u32::from(c.gain_q8))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(c.flags))?;
    w.byte(b'}')
}

pub(super) fn write_multi_tag_pose_json(
    w: &mut ByteWriter<'_>,
    m: &MultiTagPoseMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"solve_us\":")?;
    w.u32(m.solve_us)?;
    w.bytes(b",\"reproj_err_mpix\":")?;
    w.u32(m.reproj_err_mpix)?;
    w.bytes(b",\"field_x_mm\":")?;
    w.i32(m.field_x_mm)?;
    w.bytes(b",\"field_y_mm\":")?;
    w.i32(m.field_y_mm)?;
    w.bytes(b",\"field_z_mm\":")?;
    w.i32(m.field_z_mm)?;
    w.bytes(b",\"roll_cdeg\":")?;
    w.i32(i32::from(m.roll_cdeg))?;
    w.bytes(b",\"pitch_cdeg\":")?;
    w.i32(i32::from(m.pitch_cdeg))?;
    w.bytes(b",\"yaw_cdeg\":")?;
    w.i32(i32::from(m.yaw_cdeg))?;
    w.bytes(b",\"tags_used\":")?;
    w.u32(u32::from(m.tags_used))?;
    w.bytes(b",\"iterations\":")?;
    w.u32(u32::from(m.iterations))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(m.flags))?;
    w.byte(b'}')
}

pub(super) fn write_safety_json(
    w: &mut ByteWriter<'_>,
    s: &SafetyWatchdogMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"watchdog_state\":")?;
    w.u32(u32::from(s.watchdog_state))?;
    w.bytes(b",\"state\":\"")?;
    w.bytes(s.state_str().as_bytes())?;
    w.bytes(b"\",\"nearest_sector_idx\":")?;
    w.u32(u32::from(s.nearest_sector_idx))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(s.flags))?;
    w.bytes(b",\"nearest_obstacle_mm\":")?;
    w.u32(u32::from(s.nearest_obstacle_mm))?;
    w.bytes(b",\"clear_streak\":")?;
    w.u32(u32::from(s.clear_streak))?;
    w.bytes(b",\"pose_age_us\":")?;
    w.u32(s.pose_age_us)?;
    w.bytes(b",\"radar_age_us\":")?;
    w.u32(s.radar_age_us)?;
    w.bytes(b",\"estop_count\":")?;
    w.u32(s.estop_count)?;
    w.bytes(b",\"estop_active\":")?;
    w.bool_lit(s.is_estop_active())?;
    w.byte(b'}')
}

pub(super) fn write_power_budget_json(
    w: &mut ByteWriter<'_>,
    p: &PowerBudgetMetrics,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"pack_mv\":")?;
    w.u32(u32::from(p.pack_mv))?;
    w.bytes(b",\"soc_permille\":")?;
    match p.soc_permille_opt() {
        Some(v) => w.u32(u32::from(v))?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"pack_ma\":")?;
    w.i32(p.pack_ma)?;
    w.bytes(b",\"die_temp_cdeg\":")?;
    if p.die_temp_cdeg == PowerBudgetMetrics::TEMP_NA {
        w.bytes(b"null")?;
    } else {
        w.i32(i32::from(p.die_temp_cdeg))?;
    }
    w.bytes(b",\"power_tier\":")?;
    w.u32(u32::from(p.power_tier))?;
    w.bytes(b",\"tier\":\"")?;
    w.bytes(p.tier_str().as_bytes())?;
    w.bytes(b"\",\"drive_scale_q8\":")?;
    w.u32(u32::from(p.drive_scale_q8))?;
    w.bytes(b",\"preview_hz_cap\":")?;
    w.u32(u32::from(p.preview_hz_cap))?;
    w.bytes(b",\"flags\":")?;
    w.u32(u32::from(p.flags))?;
    w.bytes(b",\"brownout_trips\":")?;
    w.u32(u32::from(p.brownout_trips))?;
    w.bytes(b",\"rail_mv\":[")?;
    w.u32(u32::from(p.rail_mv[0]))?;
    w.byte(b',')?;
    w.u32(u32::from(p.rail_mv[1]))?;
    w.byte(b',')?;
    w.u32(u32::from(p.rail_mv[2]))?;
    w.bytes(b"],\"brownout_active\":")?;
    w.bool_lit(p.is_brownout_active())?;
    w.byte(b'}')
}
