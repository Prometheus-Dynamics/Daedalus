//! Zero-dependency deterministic RFC 8259 JSON serializer for [`FleetTelemetry`].

use alloc::string::String;
use core::fmt::Write as _;

use crate::chip::{
    BootMetrics, Camera3aMetrics, CameraMetrics, ColorBlobMetrics, CycleProfile, DeviceStats,
    DisplayMetrics, FaultEvent, FlowMetrics, LinkMetrics, MultiTagPoseMetrics,
    PipelineBudgetReport, PoseMetrics, PowerMetrics, SafetyWatchdogMetrics, Scalar, SensorMetrics,
    StageMetricsReport, StageStat, StageTimeline, StereoMetrics, StreamInfo, SystemMetrics,
    VisionMetrics, VisualOdometryMetrics,
};
use crate::fleet::{DeviceRecord, FleetTelemetry};

pub(crate) fn fleet_to_json(fleet: &FleetTelemetry, now_ms: u64, stale_after_ms: u64) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"now_ms\":{now_ms},\"stale_after_ms\":{stale_after_ms},\"devices\":["
    );
    for (idx, (id, rec)) in fleet.devices().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_device_json(&mut out, id, rec, now_ms, stale_after_ms);
    }
    out.push_str("]}");
    out
}

fn write_device_json(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    let status = if stale { "STALE" } else { "OK" };
    out.push_str("{\"device_id\":");
    write_json_str(out, id);
    let _ = write!(
        out,
        ",\"status\":\"{status}\",\"stale\":{stale},\"last_seen_ms\":{},\"age_ms\":{},\"frames_received\":{},\"cpu_load_permille\":",
        rec.last_seen_ms,
        rec.age_ms(now_ms),
        rec.frames_received
    );
    write_opt_display(out, rec.cpu_load_permille());
    write_opt_obj(
        out,
        ",\"device_stats\":",
        rec.device_stats.as_ref(),
        write_device_stats_json,
    );
    write_opt_obj(
        out,
        ",\"system_metrics\":",
        rec.system_metrics.as_ref(),
        write_system_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"stream_info\":",
        rec.stream_info.as_ref(),
        write_stream_info_json,
    );
    write_opt_obj(
        out,
        ",\"power_metrics\":",
        rec.power_metrics.as_ref(),
        write_power_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"link_metrics\":",
        rec.link_metrics.as_ref(),
        write_link_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"sensor_metrics\":",
        rec.sensor_metrics.as_ref(),
        write_sensor_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"boot_metrics\":",
        rec.boot_metrics.as_ref(),
        write_boot_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"camera_metrics\":",
        rec.camera_metrics.as_ref(),
        write_camera_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"vision_metrics\":",
        rec.vision_metrics.as_ref(),
        write_vision_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"stage_timeline\":",
        rec.stage_timeline.as_ref(),
        write_stage_timeline_json,
    );
    write_opt_obj(
        out,
        ",\"pose_metrics\":",
        rec.pose_metrics.as_ref(),
        write_pose_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"cycle_profile\":",
        rec.cycle_profile.as_ref(),
        write_cycle_profile_json,
    );
    write_opt_obj(
        out,
        ",\"flow_metrics\":",
        rec.flow_metrics.as_ref(),
        write_flow_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"display_metrics\":",
        rec.display_metrics.as_ref(),
        write_display_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"stereo_metrics\":",
        rec.stereo_metrics.as_ref(),
        write_stereo_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"color_blob_metrics\":",
        rec.color_blob_metrics.as_ref(),
        write_color_blob_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"vo_metrics\":",
        rec.vo_metrics.as_ref(),
        write_vo_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"camera_3a_metrics\":",
        rec.camera_3a_metrics.as_ref(),
        write_camera_3a_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"multi_tag_pose_metrics\":",
        rec.multi_tag_pose_metrics.as_ref(),
        write_multi_tag_pose_metrics_json,
    );
    write_opt_obj(
        out,
        ",\"safety_watchdog_metrics\":",
        rec.safety_watchdog_metrics.as_ref(),
        write_safety_watchdog_metrics_json,
    );
    write_opt_obj(out, ",\"budget\":", rec.budget.as_ref(), write_budget_json);
    write_opt_obj(
        out,
        ",\"stage_metrics\":",
        rec.stage_metrics.as_ref(),
        write_stage_metrics_json,
    );
    let _ = write!(
        out,
        ",\"fault_total\":{},\"fault_dropped\":{},\"faults\":[",
        rec.fault_total, rec.fault_dropped
    );
    for (idx, ev) in rec.faults.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_fault_json(out, ev);
    }
    out.push_str("],\"params\":{");
    for (idx, (param_id, val)) in rec.params.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "\"{param_id}\":");
        write_scalar_json(out, *val);
    }
    out.push_str("}}");
}

fn write_device_stats_json(out: &mut String, s: &DeviceStats) {
    let _ = write!(
        out,
        "{{\"fps_x10\":{},\"avg_us\":{},\"p50_us\":{},\"p90_us\":{},\"p99_us\":{},\"max_us\":{},\"heap_used_bytes\":{},\"heap_free_bytes\":{},\"uptime_s\":{},\"frame_count\":{},\"drop_count\":{},\"temp_c_x10\":",
        s.fps_x10,
        s.avg_us,
        s.p50_us,
        s.p90_us,
        s.p99_us,
        s.max_us,
        s.heap_used_bytes,
        s.heap_free_bytes,
        s.uptime_s,
        s.frame_count,
        s.drop_count
    );
    write_opt_display(out, s.temp_c_x10());
    let _ = write!(
        out,
        ",\"cpu_mhz\":{},\"active_cores\":{}}}",
        s.cpu_mhz, s.active_cores
    );
}

fn write_system_metrics_json(out: &mut String, s: &SystemMetrics) {
    let count = usize::from(s.core_count).min(SystemMetrics::MAX_CORES);
    let _ = write!(out, "{{\"core_count\":{},\"core_permille\":[", count);
    for (idx, &pm) in s.core_permille[..count].iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{pm}");
    }
    let _ = write!(
        out,
        "],\"sram_used_kb\":{},\"sram_total_kb\":{},\"psram_used_kb\":{},\"psram_total_kb\":{},\"chip_temp_c_x10\":",
        s.sram_used_kb, s.sram_total_kb, s.psram_used_kb, s.psram_total_kb
    );
    write_opt_display(out, s.chip_temp_c_x10());
    out.push_str(",\"sensor_temp_c_x10\":");
    write_opt_display(out, s.sensor_temp_c_x10());
    out.push('}');
}

fn write_stream_info_json(out: &mut String, info: &StreamInfo) {
    let mut fourcc_len = 4;
    while fourcc_len > 0 && info.fourcc[fourcc_len - 1] == b' ' {
        fourcc_len -= 1;
    }
    let mut fourcc = String::with_capacity(fourcc_len);
    for &b in &info.fourcc[..fourcc_len] {
        fourcc.push(if (0x20..=0x7e).contains(&b) {
            b as char
        } else {
            '?'
        });
    }
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"fourcc\":",
        info.width, info.height
    );
    write_json_str(out, &fourcc);
    let _ = write!(
        out,
        ",\"detected_count\":{},\"flags\":{},\"live_camera\":{},\"full_search\":{},\"tier_met_fps\":{}}}",
        info.detected_count,
        info.flags,
        info.is_live_camera(),
        info.is_full_search(),
        info.tier_met_fps
    );
}

fn write_power_metrics_json(out: &mut String, p: &PowerMetrics) {
    let _ = write!(
        out,
        "{{\"bus_mv\":{},\"current_ma\":{},\"power_mw\":{},\"energy_uwh\":{},\"energy_mwh\":{},\"peak_power_mw\":{},\"flags\":{},\"charging\":{},\"overcurrent\":{},\"undervolt\":{}}}",
        p.bus_mv,
        p.current_ma,
        p.power_mw,
        p.energy_uwh,
        p.energy_mwh(),
        p.peak_power_mw,
        p.flags,
        p.is_charging(),
        p.is_overcurrent(),
        p.is_undervolt()
    );
}

fn write_link_metrics_json(out: &mut String, l: &LinkMetrics) {
    let _ = write!(
        out,
        "{{\"tx_bps\":{},\"rx_bps\":{},\"tx_frames\":{},\"rx_frames\":{},\"rx_errors\":{},\"busy_drops\":{},\"reconnects\":{},\"flags\":{},\"rtt_us\":{},\"connected\":{},\"degraded\":{}}}",
        l.tx_bps,
        l.rx_bps,
        l.tx_frames,
        l.rx_frames,
        l.rx_errors,
        l.busy_drops,
        l.reconnects,
        l.flags,
        l.rtt_us,
        l.is_connected(),
        l.is_degraded()
    );
}

fn write_sensor_metrics_json(out: &mut String, s: &SensorMetrics) {
    out.push_str("{\"roll_cdeg\":");
    write_opt_display(out, s.roll_cdeg());
    out.push_str(",\"pitch_cdeg\":");
    write_opt_display(out, s.pitch_cdeg());
    out.push_str(",\"yaw_cdeg\":");
    write_opt_display(out, s.yaw_cdeg());
    out.push_str(",\"mag_heading_cdeg\":");
    write_opt_display(out, s.mag_heading_cdeg());
    out.push_str(",\"pressure_pa\":");
    write_opt_display(out, s.pressure_pa());
    out.push_str(",\"humidity_pct_x100\":");
    write_opt_display(out, s.humidity_pct_x100());
    let _ = write!(out, ",\"flags\":{}}}", s.flags);
}

fn write_boot_metrics_json(out: &mut String, b: &BootMetrics) {
    let _ = write!(
        out,
        "{{\"reset_reason\":\"{}\",\"reset_reason_code\":{},\"active_slot\":{},\"boot_count\":{},\"crash_count\":{},\"wdt_count\":{},\"firmware_version\":{},\"firmware_version_str\":\"{}.{}.{}\",\"firmware_hash\":{},\"firmware_hash_hex\":\"{:08X}\",\"uptime_ms\":{},\"flags\":{},\"pending_verify\":{},\"rollback\":{},\"safe_mode\":{}}}",
        b.reset_reason.as_str(),
        b.reset_reason.as_u8(),
        b.active_slot,
        b.boot_count,
        b.crash_count,
        b.wdt_count,
        b.firmware_version,
        b.version_major(),
        b.version_minor(),
        b.version_patch(),
        b.firmware_hash,
        b.firmware_hash,
        b.uptime_ms,
        b.flags,
        b.is_pending_verify(),
        b.is_rollback(),
        b.is_safe_mode()
    );
}

fn write_camera_metrics_json(out: &mut String, c: &CameraMetrics) {
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"sensor_fps_x10\":{},\"exposure_us\":{},\"gain_q8\":{},\"disp_boost_q8\":{},\"mean_luma\":{},\"wb_gains_q8\":[{},{},{}],\"csi_drops\":{},\"display_underruns\":{},\"flags\":{},\"ae_locked\":{},\"awb_locked\":{},\"test_pattern\":{}}}",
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
        c.display_underruns,
        c.flags,
        c.is_ae_locked(),
        c.is_awb_locked(),
        c.is_test_pattern()
    );
}

fn write_vision_metrics_json(out: &mut String, v: &VisionMetrics) {
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"full_us\":{},\"trk_us\":{},\"detected_count\":{},\"relock_hits\":{},\"fallback_count\":{},\"pose_count\":{},\"subpx_err_x100\":{},\"mode_flags\":{},\"mode\":\"{}\",\"full\":{},\"trk\":{},\"coarse\":{},\"direct_relock\":{},\"pose_f32\":{}}}",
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
        v.mode_str(),
        v.is_full(),
        v.is_trk(),
        v.is_coarse(),
        v.is_direct_relock(),
        v.is_pose_f32()
    );
}

fn write_stage_timeline_json(out: &mut String, t: &StageTimeline) {
    let n = t.len();
    let _ = write!(
        out,
        "{{\"count\":{n},\"flags\":{},\"total_us\":{},\"overrun\":{},\"truncated\":{},\"stages\":[",
        t.flags,
        t.total_us(),
        t.is_overrun(),
        t.is_truncated()
    );
    for i in 0..n {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"id\":{},\"name\":\"{}\",\"us\":{},\"share_permille\":{}}}",
            t.stage_ids[i].as_u8(),
            t.stage_ids[i].as_str(),
            t.stage_us[i],
            t.share_permille(i)
        );
    }
    out.push_str("]}");
}

fn write_pose_metrics_json(out: &mut String, p: &PoseMetrics) {
    let _ = write!(
        out,
        "{{\"tag_id\":{},\"tag_count\":{},\"flags\":{},\"status\":\"{}\",\"locked\":{},\"multi_tag\":{},\"filtered\":{},\"stale\":{},\"low_confidence\":{},\"tx_mm\":{},\"ty_mm\":{},\"tz_mm\":{},\"range_mm\":{},\"roll_cdeg\":{},\"pitch_cdeg\":{},\"yaw_cdeg\":{},\"reproj_err_x100\":{},\"solve_us\":{}}}",
        p.tag_id,
        p.tag_count,
        p.flags,
        p.status_str(),
        p.is_locked(),
        p.is_multi_tag(),
        p.is_filtered(),
        p.is_stale(),
        p.is_low_confidence(),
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

fn write_cycle_profile_json(out: &mut String, c: &CycleProfile) {
    let n = c.len();
    let _ = write!(
        out,
        "{{\"cpu_mhz\":{},\"count\":{n},\"flags\":{},\"total_us\":{},\"total_cycles_k\":{},\"multi_core\":{},\"overrun\":{},\"truncated\":{},\"entries\":[",
        c.cpu_mhz,
        c.flags,
        c.total_us(),
        c.total_cycles_k(),
        c.is_multi_core(),
        c.is_overrun(),
        c.is_truncated()
    );
    for (i, e) in c.as_slice().iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"stage_id\":{},\"name\":\"{}\",\"core_id\":{},\"us\":{},\"cycles_k\":{},\"share_permille\":{}}}",
            e.stage_id,
            CycleProfile::stage_name(e.stage_id),
            e.core_id,
            e.us,
            e.cycles_k,
            c.share_permille(i)
        );
    }
    out.push_str("]}");
}

fn write_flow_metrics_json(out: &mut String, f: &FlowMetrics) {
    let _ = write!(
        out,
        "{{\"corners_found\":{},\"tracks_ok\":{},\"inliers\":{},\"inlier_permille\":{},\"blobs_found\":{},\"ego_dx_q4\":{},\"ego_dy_q4\":{},\"mad_q4\":{},\"detect_us\":{},\"track_us\":{},\"total_us\":{},\"flags\":{},\"flow_valid\":{},\"pyramid_used\":{},\"ransac_ok\":{},\"blobs_active\":{},\"low_texture\":{},\"saturated\":{}}}",
        f.corners_found,
        f.tracks_ok,
        f.inliers,
        f.inlier_permille(),
        f.blobs_found,
        f.ego_dx_q4,
        f.ego_dy_q4,
        f.mad_q4,
        f.detect_us,
        f.track_us,
        f.total_us(),
        f.flags,
        f.is_flow_valid(),
        f.is_pyramid_used(),
        f.is_ransac_ok(),
        f.is_blobs_active(),
        f.is_low_texture(),
        f.is_saturated()
    );
}

fn write_display_metrics_json(out: &mut String, d: &DisplayMetrics) {
    let _ = write!(
        out,
        "{{\"panel_w\":{},\"panel_h\":{},\"refresh_hz_x10\":{},\"backlight_permille\":{},\"draw_us\":{},\"commit_us\":{},\"vsync_wait_us\":{},\"total_us\":{},\"underruns\":{},\"vsync_timeouts\":{},\"touch_x\":{},\"touch_y\":{},\"flags\":{},\"touch_active\":{},\"triple_buf\":{},\"vsync_locked\":{}}}",
        d.panel_w,
        d.panel_h,
        d.refresh_hz_x10,
        d.backlight_permille,
        d.draw_us,
        d.commit_us,
        d.vsync_wait_us,
        d.total_us(),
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

fn write_stereo_metrics_json(out: &mut String, s: &StereoMetrics) {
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

fn write_color_blob_metrics_json(out: &mut String, c: &ColorBlobMetrics) {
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

fn write_vo_metrics_json(out: &mut String, v: &VisualOdometryMetrics) {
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

fn write_camera_3a_metrics_json(out: &mut String, c: &Camera3aMetrics) {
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

fn write_multi_tag_pose_metrics_json(out: &mut String, m: &MultiTagPoseMetrics) {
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

fn write_safety_watchdog_metrics_json(out: &mut String, s: &SafetyWatchdogMetrics) {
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

fn write_opt_display<T: core::fmt::Display>(out: &mut String, val: Option<T>) {
    match val {
        Some(v) => {
            let _ = write!(out, "{v}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_obj<T>(out: &mut String, key: &str, val: Option<&T>, f: fn(&mut String, &T)) {
    out.push_str(key);
    match val {
        Some(v) => f(out, v),
        None => out.push_str("null"),
    }
}

fn write_stage_stat_json(out: &mut String, s: &StageStat) {
    let _ = write!(
        out,
        "{{\"last_us\":{},\"min_us\":{},\"max_us\":{},\"ema_us\":{},\"count\":{}}}",
        s.last_us, s.min_us, s.max_us, s.ema_us, s.count
    );
}

fn write_budget_json(out: &mut String, b: &PipelineBudgetReport) {
    let _ = write!(
        out,
        "{{\"ema_shift\":{},\"target_us\":{},\"overruns\":{},\"max_overrun_us\":{},\"frame\":",
        b.ema_shift, b.target_us, b.overruns, b.max_overrun_us
    );
    write_stage_stat_json(out, &b.frame);
    out.push_str(",\"stages\":[");
    for (idx, st) in b.stages.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_stage_stat_json(out, st);
    }
    out.push_str("]}");
}

fn write_stage_metrics_json(out: &mut String, m: &StageMetricsReport) {
    let _ = write!(out, "{{\"ema_shift\":{},\"stages\":[", m.ema_shift);
    for (idx, st) in m.stages.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_stage_stat_json(out, st);
    }
    out.push_str("]}");
}

fn write_fault_json(out: &mut String, ev: &FaultEvent) {
    let _ = write!(
        out,
        "{{\"seq\":{},\"timestamp_us\":{},\"subsystem\":{},\"severity\":{},\"code\":{},\"detail\":{}}}",
        ev.seq, ev.timestamp_us, ev.subsystem, ev.severity, ev.code, ev.detail
    );
}

fn write_scalar_json(out: &mut String, value: Scalar) {
    match value {
        Scalar::Bool(v) => out.push_str(if v { "true" } else { "false" }),
        Scalar::I8(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I16(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I32(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::I64(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U8(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U16(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U32(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::U64(v) => {
            let _ = write!(out, "{v}");
        }
        Scalar::F32(v) => {
            if v.is_finite() {
                let _ = write!(out, "{v}");
            } else {
                out.push_str("null");
            }
        }
        Scalar::F64(v) => {
            if v.is_finite() {
                let _ = write!(out, "{v}");
            } else {
                out.push_str("null");
            }
        }
    }
}

pub(crate) fn write_json_str(out: &mut String, text: &str) {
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
