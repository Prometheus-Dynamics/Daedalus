//! Extended OpenMetrics / Prometheus exposition families (`0x0F..=0x18`: `StageTimeline`,
//! `PoseMetrics`, `CycleProfile`, `FlowMetrics`, `DisplayMetrics`, `StereoMetrics`,
//! `ColorBlobMetrics`, `VisualOdometryMetrics`, `Camera3aMetrics`, and `MultiTagPoseMetrics`).

use alloc::string::String;
use core::fmt::Write as _;

use crate::fleet::DeviceRecord;
use crate::fleet_openmetrics::{
    write_escaped_label, write_hundredths, write_signed_hundredths, write_signed_tenths,
    write_tenths,
};

pub(crate) fn render_ext_families(
    out: &mut String,
    devices: &[(&str, &DeviceRecord)],
    openmetrics: bool,
) {
    // 14. StageTimeline families (emitted only when at least one device reports tag 0x0F)
    if devices
        .iter()
        .any(|(_, r)| r.stage_timeline.is_some_and(|t| !t.is_empty()))
    {
        out.push_str("# HELP mcu_stage_us Per-stage frame duration in microseconds.\n");
        out.push_str("# TYPE mcu_stage_us gauge\n");
        for &(id, rec) in devices {
            if let Some(tl) = rec.stage_timeline {
                for i in 0..tl.len() {
                    out.push_str("mcu_stage_us{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(
                        out,
                        "\",stage=\"{}\"}} {}",
                        tl.stage_ids[i].as_str(),
                        tl.stage_us[i]
                    );
                }
            }
        }
        out.push_str("# HELP mcu_stage_total_us Sum of named stage durations in microseconds.\n");
        out.push_str("# TYPE mcu_stage_total_us gauge\n");
        for &(id, rec) in devices {
            if let Some(tl) = rec.stage_timeline
                && !tl.is_empty()
            {
                out.push_str("mcu_stage_total_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", tl.total_us());
            }
        }
    }

    // 15. PoseMetrics families (emitted only when at least one device reports tag 0x10)
    if devices.iter().any(|(_, r)| r.pose_metrics.is_some()) {
        out.push_str("# HELP mcu_pose_tag_count Visible marker/tag count in current pose.\n");
        out.push_str("# TYPE mcu_pose_tag_count gauge\n");
        for &(id, rec) in devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_tag_count{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\",tag_id=\"{}\"}} {}", p.tag_id, p.tag_count);
            }
        }
        out.push_str("# HELP mcu_pose_translation_mm Camera-frame 6-DOF translation in mm.\n");
        out.push_str("# TYPE mcu_pose_translation_mm gauge\n");
        for &(id, rec) in devices {
            if let Some(p) = rec.pose_metrics {
                for (axis, v) in [("x", p.tx_mm), ("y", p.ty_mm), ("z", p.tz_mm)] {
                    out.push_str("mcu_pose_translation_mm{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",axis=\"{axis}\"}} {v}");
                }
            }
        }
        out.push_str("# HELP mcu_pose_orientation_deg 6-DOF Euler orientation in degrees.\n");
        out.push_str("# TYPE mcu_pose_orientation_deg gauge\n");
        for &(id, rec) in devices {
            if let Some(p) = rec.pose_metrics {
                for (axis, v) in [
                    ("roll", p.roll_cdeg),
                    ("pitch", p.pitch_cdeg),
                    ("yaw", p.yaw_cdeg),
                ] {
                    out.push_str("mcu_pose_orientation_deg{device=\"");
                    write_escaped_label(out, id);
                    let _ = write!(out, "\",axis=\"{axis}\"}} ");
                    write_signed_hundredths(out, i32::from(v));
                    out.push('\n');
                }
            }
        }
        out.push_str("# HELP mcu_pose_reproj_err_px Mean pose reprojection error in pixels.\n");
        out.push_str("# TYPE mcu_pose_reproj_err_px gauge\n");
        for &(id, rec) in devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_reproj_err_px{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_hundredths(out, u32::from(p.reproj_err_x100));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_pose_solve_us Pose solver execution duration in microseconds.\n");
        out.push_str("# TYPE mcu_pose_solve_us gauge\n");
        for &(id, rec) in devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_solve_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", p.solve_us);
            }
        }
    }

    // 16. CycleProfile families (emitted only when at least one device reports tag 0x11)
    if devices
        .iter()
        .any(|(_, r)| r.cycle_profile.is_some_and(|c| !c.is_empty()))
    {
        out.push_str("# HELP mcu_cycle_stage_us Sub-stage duration in microseconds.\n");
        out.push_str("# TYPE mcu_cycle_stage_us gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.cycle_profile {
                for e in c.as_slice() {
                    out.push_str("mcu_cycle_stage_us{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(
                        out,
                        "\",stage=\"{}\",core=\"{}\"}} {}",
                        crate::chip::CycleProfile::stage_name(e.stage_id),
                        e.core_id,
                        e.us
                    );
                }
            }
        }
        out.push_str("# HELP mcu_cycle_stage_kcycles Sub-stage hardware cycle count in kcycles.\n");
        out.push_str("# TYPE mcu_cycle_stage_kcycles gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.cycle_profile {
                for e in c.as_slice() {
                    out.push_str("mcu_cycle_stage_kcycles{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(
                        out,
                        "\",stage=\"{}\",core=\"{}\"}} {}",
                        crate::chip::CycleProfile::stage_name(e.stage_id),
                        e.core_id,
                        e.cycles_k
                    );
                }
            }
        }
        out.push_str("# HELP mcu_cycle_total_us Sum of profiled sub-stage durations in us.\n");
        out.push_str("# TYPE mcu_cycle_total_us gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.cycle_profile
                && !c.is_empty()
            {
                out.push_str("mcu_cycle_total_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\",cpu_mhz=\"{}\"}} {}", c.cpu_mhz, c.total_us());
            }
        }
    }

    // 17. FlowMetrics families (emitted only when at least one device reports tag 0x12)
    if devices.iter().any(|(_, r)| r.flow_metrics.is_some()) {
        out.push_str("# HELP mcu_flow_features Feature counts (corners/tracks/inliers/blobs).\n");
        out.push_str("# TYPE mcu_flow_features gauge\n");
        for &(id, rec) in devices {
            if let Some(f) = rec.flow_metrics {
                for (kind, v) in [
                    ("corners", f.corners_found),
                    ("tracks_ok", f.tracks_ok),
                    ("inliers", f.inliers),
                    ("blobs", f.blobs_found),
                ] {
                    out.push_str("mcu_flow_features{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",kind=\"{kind}\"}} {v}");
                }
            }
        }
        out.push_str("# HELP mcu_flow_egomotion_px Estimated egomotion shift in pixels.\n");
        out.push_str("# TYPE mcu_flow_egomotion_px gauge\n");
        for &(id, rec) in devices {
            if let Some(f) = rec.flow_metrics {
                for (axis, tenths) in [("dx", f.ego_dx_tenths_px()), ("dy", f.ego_dy_tenths_px())] {
                    out.push_str("mcu_flow_egomotion_px{device=\"");
                    write_escaped_label(out, id);
                    let _ = write!(out, "\",axis=\"{axis}\"}} ");
                    write_signed_tenths(out, tenths);
                    out.push('\n');
                }
            }
        }
        out.push_str("# HELP mcu_flow_mad_px Flow residual MAD in pixels.\n");
        out.push_str("# TYPE mcu_flow_mad_px gauge\n");
        for &(id, rec) in devices {
            if let Some(f) = rec.flow_metrics {
                out.push_str("mcu_flow_mad_px{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, f.mad_tenths_px());
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_flow_duration_us Feature detect and track duration in us.\n");
        out.push_str("# TYPE mcu_flow_duration_us gauge\n");
        for &(id, rec) in devices {
            if let Some(f) = rec.flow_metrics {
                for (stage, us) in [("detect", f.detect_us), ("track", f.track_us)] {
                    out.push_str("mcu_flow_duration_us{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",stage=\"{stage}\"}} {us}");
                }
            }
        }
    }

    // 18. DisplayMetrics families (emitted only when at least one device reports tag 0x13)
    if devices.iter().any(|(_, r)| r.display_metrics.is_some()) {
        out.push_str("# HELP mcu_display_refresh_hz Panel refresh rate in Hz.\n");
        out.push_str("# TYPE mcu_display_refresh_hz gauge\n");
        for &(id, rec) in devices {
            if let Some(d) = rec.display_metrics {
                out.push_str("mcu_display_refresh_hz{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, u32::from(d.refresh_hz_x10));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_display_backlight_pct Display backlight duty percentage.\n");
        out.push_str("# TYPE mcu_display_backlight_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(d) = rec.display_metrics {
                out.push_str("mcu_display_backlight_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, u32::from(d.backlight_permille.min(1_000)));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_display_stage_us Display draw/commit/vsync duration in us.\n");
        out.push_str("# TYPE mcu_display_stage_us gauge\n");
        for &(id, rec) in devices {
            if let Some(d) = rec.display_metrics {
                for (stage, us) in [
                    ("draw", d.draw_us),
                    ("commit", d.commit_us),
                    ("vsync_wait", d.vsync_wait_us),
                ] {
                    out.push_str("mcu_display_stage_us{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",stage=\"{stage}\"}} {us}");
                }
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_display_underruns Cumulative display underrun events.\n");
            out.push_str("# TYPE mcu_display_underruns counter\n");
        } else {
            out.push_str(
                "# HELP mcu_display_underruns_total Cumulative display underrun events.\n",
            );
            out.push_str("# TYPE mcu_display_underruns_total counter\n");
        }
        for &(id, rec) in devices {
            if let Some(d) = rec.display_metrics {
                out.push_str("mcu_display_underruns_total{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", d.underruns);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_display_vsync_timeouts Cumulative VSYNC timeout events.\n");
            out.push_str("# TYPE mcu_display_vsync_timeouts counter\n");
        } else {
            out.push_str(
                "# HELP mcu_display_vsync_timeouts_total Cumulative VSYNC timeout events.\n",
            );
            out.push_str("# TYPE mcu_display_vsync_timeouts_total counter\n");
        }
        for &(id, rec) in devices {
            if let Some(d) = rec.display_metrics {
                out.push_str("mcu_display_vsync_timeouts_total{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", d.vsync_timeouts);
            }
        }
    }

    // 19. StereoMetrics families (emitted only when at least one device reports tag 0x14)
    if devices.iter().any(|(_, r)| r.stereo_metrics.is_some()) {
        out.push_str(
            "# HELP mcu_stereo_disparity_us Stereo disparity computation duration in us.\n",
        );
        out.push_str("# TYPE mcu_stereo_disparity_us gauge\n");
        for &(id, rec) in devices {
            if let Some(s) = rec.stereo_metrics {
                out.push_str("mcu_stereo_disparity_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", s.disparity_us);
            }
        }
        out.push_str("# HELP mcu_stereo_valid_pct Percentage of valid disparity pixels.\n");
        out.push_str("# TYPE mcu_stereo_valid_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(s) = rec.stereo_metrics {
                out.push_str("mcu_stereo_valid_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, s.valid_pct_x10());
                out.push('\n');
            }
        }
        out.push_str(
            "# HELP mcu_stereo_lrc_rejected_pct Percentage of pixels rejected by LRC check.\n",
        );
        out.push_str("# TYPE mcu_stereo_lrc_rejected_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(s) = rec.stereo_metrics {
                out.push_str("mcu_stereo_lrc_rejected_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, s.lrc_rejected_pct_x10());
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_stereo_nearest_depth_mm Nearest obstacle depth in millimeters.\n");
        out.push_str("# TYPE mcu_stereo_nearest_depth_mm gauge\n");
        for &(id, rec) in devices {
            if let Some(s) = rec.stereo_metrics {
                out.push_str("mcu_stereo_nearest_depth_mm{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", s.nearest_depth_mm);
            }
        }
        out.push_str("# HELP mcu_stereo_max_disparity Maximum stereo disparity search range.\n");
        out.push_str("# TYPE mcu_stereo_max_disparity gauge\n");
        for &(id, rec) in devices {
            if let Some(s) = rec.stereo_metrics {
                out.push_str("mcu_stereo_max_disparity{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", s.max_disparity);
            }
        }
    }

    // 20. ColorBlobMetrics families (emitted only when at least one device reports tag 0x15)
    if devices.iter().any(|(_, r)| r.color_blob_metrics.is_some()) {
        out.push_str(
            "# HELP mcu_color_blob_stage_us Color-blob mask/morph/blob stage duration in us.\n",
        );
        out.push_str("# TYPE mcu_color_blob_stage_us gauge\n");
        for &(id, rec) in devices {
            if let Some(b) = rec.color_blob_metrics {
                for (stage, us) in [
                    ("mask", b.mask_us),
                    ("morph", b.morph_us),
                    ("blob", b.blob_us),
                ] {
                    out.push_str("mcu_color_blob_stage_us{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",stage=\"{stage}\"}} {us}");
                }
            }
        }
        out.push_str("# HELP mcu_color_blob_count Detected color blob count.\n");
        out.push_str("# TYPE mcu_color_blob_count gauge\n");
        for &(id, rec) in devices {
            if let Some(b) = rec.color_blob_metrics {
                out.push_str("mcu_color_blob_count{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", b.blob_count);
            }
        }
        out.push_str(
            "# HELP mcu_color_blob_largest_area_px Largest detected color blob area in pixels.\n",
        );
        out.push_str("# TYPE mcu_color_blob_largest_area_px gauge\n");
        for &(id, rec) in devices {
            if let Some(b) = rec.color_blob_metrics {
                out.push_str("mcu_color_blob_largest_area_px{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", b.largest_area_px);
            }
        }
    }

    // 21. VisualOdometryMetrics families (emitted only when at least one device reports tag 0x16)
    if devices.iter().any(|(_, r)| r.vo_metrics.is_some()) {
        out.push_str("# HELP mcu_vo_us Visual-odometry front-end duration in us.\n");
        out.push_str("# TYPE mcu_vo_us gauge\n");
        for &(id, rec) in devices {
            if let Some(v) = rec.vo_metrics {
                out.push_str("mcu_vo_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", v.vo_us);
            }
        }
        out.push_str("# HELP mcu_vo_matches Visual-odometry raw descriptor match count.\n");
        out.push_str("# TYPE mcu_vo_matches gauge\n");
        for &(id, rec) in devices {
            if let Some(v) = rec.vo_metrics {
                out.push_str("mcu_vo_matches{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", v.matches);
            }
        }
        out.push_str("# HELP mcu_vo_inliers Visual-odometry RANSAC geometric inlier count.\n");
        out.push_str("# TYPE mcu_vo_inliers gauge\n");
        for &(id, rec) in devices {
            if let Some(v) = rec.vo_metrics {
                out.push_str("mcu_vo_inliers{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", v.inliers);
            }
        }
        out.push_str("# HELP mcu_vo_inlier_ratio_pct Percentage of VO matches surviving RANSAC.\n");
        out.push_str("# TYPE mcu_vo_inlier_ratio_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(v) = rec.vo_metrics {
                out.push_str("mcu_vo_inlier_ratio_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, u32::from(v.inlier_permille()));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_vo_yaw_cdeg Estimated frame-to-frame yaw in centidegrees.\n");
        out.push_str("# TYPE mcu_vo_yaw_cdeg gauge\n");
        for &(id, rec) in devices {
            if let Some(v) = rec.vo_metrics {
                out.push_str("mcu_vo_yaw_cdeg{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", v.yaw_cdeg);
            }
        }
    }

    // 22. Camera3aMetrics families (emitted only when at least one device reports tag 0x17)
    if devices.iter().any(|(_, r)| r.camera_3a_metrics.is_some()) {
        out.push_str("# HELP mcu_camera_3a_stats_us Single-pass 3A statistics duration in us.\n");
        out.push_str("# TYPE mcu_camera_3a_stats_us gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.camera_3a_metrics {
                out.push_str("mcu_camera_3a_stats_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", c.stats_us);
            }
        }
        out.push_str("# HELP mcu_camera_3a_mean_luma Average frame luminance (0-255).\n");
        out.push_str("# TYPE mcu_camera_3a_mean_luma gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.camera_3a_metrics {
                out.push_str("mcu_camera_3a_mean_luma{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", c.mean_luma);
            }
        }
        out.push_str("# HELP mcu_camera_3a_exposure_us Active 3A exposure duration in us.\n");
        out.push_str("# TYPE mcu_camera_3a_exposure_us gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.camera_3a_metrics {
                out.push_str("mcu_camera_3a_exposure_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", c.exposure_us);
            }
        }
        out.push_str("# HELP mcu_camera_3a_focus_score Autofocus contrast sharpness score.\n");
        out.push_str("# TYPE mcu_camera_3a_focus_score gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.camera_3a_metrics {
                out.push_str("mcu_camera_3a_focus_score{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", c.focus_score);
            }
        }
        out.push_str(
            "# HELP mcu_camera_3a_clip_pct Shadow and highlight clipped pixel percentage.\n",
        );
        out.push_str("# TYPE mcu_camera_3a_clip_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(c) = rec.camera_3a_metrics {
                out.push_str("mcu_camera_3a_clip_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\",end=\"shadow\"} ");
                write_tenths(out, c.shadow_clip_pct_x10());
                out.push('\n');
                out.push_str("mcu_camera_3a_clip_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\",end=\"highlight\"} ");
                write_tenths(out, c.highlight_clip_pct_x10());
                out.push('\n');
            }
        }
    }

    // 23. MultiTagPoseMetrics families (emitted only when at least one device reports tag 0x18)
    if devices
        .iter()
        .any(|(_, r)| r.multi_tag_pose_metrics.is_some())
    {
        out.push_str("# HELP mcu_multitag_solve_us Multi-tag 6-DOF pose solve duration in us.\n");
        out.push_str("# TYPE mcu_multitag_solve_us gauge\n");
        for &(id, rec) in devices {
            if let Some(m) = rec.multi_tag_pose_metrics {
                out.push_str("mcu_multitag_solve_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", m.solve_us);
            }
        }
        out.push_str(
            "# HELP mcu_multitag_reproj_err_mpix Multi-tag RMS reprojection error in millipixels.\n",
        );
        out.push_str("# TYPE mcu_multitag_reproj_err_mpix gauge\n");
        for &(id, rec) in devices {
            if let Some(m) = rec.multi_tag_pose_metrics {
                out.push_str("mcu_multitag_reproj_err_mpix{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", m.reproj_err_mpix);
            }
        }
        out.push_str("# HELP mcu_multitag_tags_used Number of fiducial tags fused into pose.\n");
        out.push_str("# TYPE mcu_multitag_tags_used gauge\n");
        for &(id, rec) in devices {
            if let Some(m) = rec.multi_tag_pose_metrics {
                out.push_str("mcu_multitag_tags_used{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", m.tags_used);
            }
        }
        out.push_str("# HELP mcu_multitag_iterations Nonlinear solver iterations executed.\n");
        out.push_str("# TYPE mcu_multitag_iterations gauge\n");
        for &(id, rec) in devices {
            if let Some(m) = rec.multi_tag_pose_metrics {
                out.push_str("mcu_multitag_iterations{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", m.iterations);
            }
        }
        out.push_str("# HELP mcu_multitag_field_mm Field-frame translation coordinates in mm.\n");
        out.push_str("# TYPE mcu_multitag_field_mm gauge\n");
        for &(id, rec) in devices {
            if let Some(m) = rec.multi_tag_pose_metrics {
                for (axis, mm) in [
                    ("x", m.field_x_mm),
                    ("y", m.field_y_mm),
                    ("z", m.field_z_mm),
                ] {
                    out.push_str("mcu_multitag_field_mm{device=\"");
                    write_escaped_label(out, id);
                    let _ = writeln!(out, "\",axis=\"{axis}\"}} {mm}");
                }
            }
        }
    }

    // 24. SafetyWatchdogMetrics families (emitted only when at least one device reports tag 0x19)
    if devices
        .iter()
        .any(|(_, r)| r.safety_watchdog_metrics.is_some())
    {
        out.push_str(
            "# HELP mcu_safety_watchdog_state Safety watchdog state code (0=Armed..4=Recovering).\n",
        );
        out.push_str("# TYPE mcu_safety_watchdog_state gauge\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_watchdog_state{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.watchdog_state);
            }
        }
        out.push_str("# HELP mcu_safety_nearest_obstacle_mm Nearest detected obstacle in mm.\n");
        out.push_str("# TYPE mcu_safety_nearest_obstacle_mm gauge\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_nearest_obstacle_mm{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.nearest_obstacle_mm);
            }
        }
        out.push_str("# HELP mcu_safety_pose_age_us Age of latest pose estimate in us.\n");
        out.push_str("# TYPE mcu_safety_pose_age_us gauge\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_pose_age_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.pose_age_us);
            }
        }
        out.push_str("# HELP mcu_safety_radar_age_us Age of latest obstacle radar frame in us.\n");
        out.push_str("# TYPE mcu_safety_radar_age_us gauge\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_radar_age_us{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.radar_age_us);
            }
        }
        out.push_str("# HELP mcu_safety_clear_streak Consecutive clear frames during recovery.\n");
        out.push_str("# TYPE mcu_safety_clear_streak gauge\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_clear_streak{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.clear_streak);
            }
        }
        out.push_str("# HELP mcu_safety_estops Cumulative safety emergency-stop assertions.\n");
        out.push_str("# TYPE mcu_safety_estops counter\n");
        for &(id, rec) in devices {
            if let Some(sf) = rec.safety_watchdog_metrics {
                out.push_str("mcu_safety_estops_total{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", sf.estop_count);
            }
        }
    }

    // 25. PowerBudgetMetrics families (emitted only when at least one device reports tag 0x1A)
    if devices
        .iter()
        .any(|(_, r)| r.power_budget_metrics.is_some())
    {
        out.push_str("# HELP mcu_power_budget_pack_mv Pack bus voltage in millivolts.\n");
        out.push_str("# TYPE mcu_power_budget_pack_mv gauge\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics {
                out.push_str("mcu_power_budget_pack_mv{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", pb.pack_mv);
            }
        }
        out.push_str("# HELP mcu_power_budget_soc_pct Pack state of charge percentage.\n");
        out.push_str("# TYPE mcu_power_budget_soc_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics
                && let Some(soc) = pb.soc_permille_opt()
            {
                out.push_str("mcu_power_budget_soc_pct{device=\"");
                write_escaped_label(out, id);
                out.push_str("\"} ");
                write_tenths(out, u32::from(soc));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_power_budget_pack_ma Pack current in milliamps.\n");
        out.push_str("# TYPE mcu_power_budget_pack_ma gauge\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics {
                out.push_str("mcu_power_budget_pack_ma{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", pb.pack_ma);
            }
        }
        out.push_str("# HELP mcu_power_budget_tier Power governor tier (0=Nominal..3=Critical).\n");
        out.push_str("# TYPE mcu_power_budget_tier gauge\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics {
                out.push_str("mcu_power_budget_tier{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", pb.power_tier);
            }
        }
        out.push_str("# HELP mcu_power_budget_drive_scale_pct Governor drive scale percentage.\n");
        out.push_str("# TYPE mcu_power_budget_drive_scale_pct gauge\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics {
                out.push_str("mcu_power_budget_drive_scale_pct{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", pb.drive_scale_pct());
            }
        }
        out.push_str(
            "# HELP mcu_power_budget_brownout_trips Cumulative brownout trips since boot.\n",
        );
        out.push_str("# TYPE mcu_power_budget_brownout_trips counter\n");
        for &(id, rec) in devices {
            if let Some(pb) = rec.power_budget_metrics {
                out.push_str("mcu_power_budget_brownout_trips_total{device=\"");
                write_escaped_label(out, id);
                let _ = writeln!(out, "\"}} {}", pb.brownout_trips);
            }
        }
    }
}
