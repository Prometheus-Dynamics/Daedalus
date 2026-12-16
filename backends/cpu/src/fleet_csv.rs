//! Zero-dependency RFC 4180 CSV exporters for [`FleetTelemetry`] and [`FleetBenchTable`].
//!
//! Uses deterministic board / resolution sorting, strict RFC 4180 quoting (`"..."` with doubled
//! `""` whenever a field contains `,`, `"`, `\r`, or `\n`), CRLF (`\r\n`) record terminators, and
//! exposes first-class `AVG / P50 / P90 / P99 / MAX` latency columns while strictly omitting `min`.

use alloc::string::String;
use core::fmt::Write as _;

use crate::chip::StreamInfo;
use crate::fleet::FleetTelemetry;
use crate::fleet_bench::FleetBenchTable;

const FLEET_CSV_HEADER: &str = "device_id,status,age_ms,stream_width,stream_height,stream_fourcc,detected_count,fps,avg_us,p50_us,p90_us,p99_us,max_us,cpu_pct,sram_used_kb,sram_total_kb,psram_used_kb,psram_total_kb,power_mw,energy_uwh,link_tx_bps,link_rx_bps,link_rx_errors,link_busy_drops,link_reconnects,link_rtt_us,sensor_roll_cdeg,sensor_pitch_cdeg,sensor_yaw_cdeg,sensor_mag_heading_cdeg,sensor_pressure_pa,sensor_humidity_pct_x100,boot_count,reset_reason,crash_count,wdt_count,active_slot,firmware_version,firmware_hash,boot_uptime_ms,cam_width,cam_height,cam_fps,cam_exposure_us,cam_gain_q8,cam_disp_boost_q8,cam_mean_luma,cam_wb_r_q8,cam_wb_g_q8,cam_wb_b_q8,cam_csi_drops,cam_display_underruns,vis_width,vis_height,vis_full_us,vis_trk_us,vis_detected_count,vis_relock_hits,vis_fallback_count,vis_pose_count,vis_subpx_err_x100,vis_mode_flags,stage_count,stage_total_us,stage_summary,pose_tag_id,pose_tag_count,pose_flags,pose_tx_mm,pose_ty_mm,pose_tz_mm,pose_roll_cdeg,pose_pitch_cdeg,pose_yaw_cdeg,pose_reproj_err_x100,pose_solve_us,cycle_count,cycle_total_us,cycle_total_k,cycle_cpu_mhz,cycle_summary,flow_corners,flow_tracks_ok,flow_inliers,flow_blobs,flow_ego_dx_q4,flow_ego_dy_q4,flow_mad_q4,flow_detect_us,flow_track_us,flow_flags,disp_panel_w,disp_panel_h,disp_refresh_hz_x10,disp_backlight_permille,disp_draw_us,disp_commit_us,disp_vsync_wait_us,disp_underruns,disp_vsync_timeouts,disp_touch_x,disp_touch_y,disp_flags,stereo_disparity_us,stereo_valid_pct_x100,stereo_lrc_rejected_pct_x100,stereo_nearest_depth_mm,stereo_nearest_sector_idx,stereo_max_disparity,stereo_baseline_um_x10,stereo_focal_px,stereo_flags,blob_mask_us,blob_morph_us,blob_blob_us,blob_count,blob_largest_area_px,blob_largest_cx,blob_largest_cy,blob_gate_id,blob_flags,vo_us,vo_matches,vo_inliers,vo_dx_q4,vo_dy_q4,vo_yaw_cdeg,vo_scale_q12,vo_flags,c3a_stats_us,c3a_mean_luma,c3a_r_gain_q8,c3a_g_gain_q8,c3a_b_gain_q8,c3a_shadow_clip_pct_x100,c3a_highlight_clip_pct_x100,c3a_focus_score,c3a_exposure_us,c3a_gain_q8,c3a_flags,mp_solve_us,mp_reproj_err_mpix,mp_field_x_mm,mp_field_y_mm,mp_field_z_mm,mp_roll_cdeg,mp_pitch_cdeg,mp_yaw_cdeg,mp_tags_used,mp_iterations,mp_flags,safe_state,safe_sector_idx,safe_flags,safe_nearest_obs_mm,safe_clear_streak,safe_pose_age_us,safe_radar_age_us,safe_estop_count,pbud_pack_mv,pbud_soc_permille,pbud_pack_ma,pbud_die_temp_cdeg,pbud_tier,pbud_drive_scale_q8,pbud_preview_hz_cap,pbud_flags,pbud_brownout_trips,pbud_rail0_mv,pbud_rail1_mv,pbud_rail2_mv,chip_temp_c,heap_used_bytes,overruns,fault_total,param_count\r\n";

const BENCH_CSV_HEADER: &str = "device_id,width,height,fourcc,samples,fps,avg_us,p50_us,p90_us,p99_us,max_us,tier_met_fps,core0_pct,core1_pct,core2_pct,core3_pct,peak_chip_temp_c,peak_sensor_temp_c,sram_used_kb,sram_total_kb,sram_headroom_kb,psram_used_kb,psram_total_kb,psram_headroom_kb\r\n";

/// Renders `fleet` as deterministic RFC 4180 CSV sorted lexicographically by `device_id`.
pub(crate) fn fleet_to_csv(fleet: &FleetTelemetry, now_ms: u64, stale_after_ms: u64) -> String {
    let mut out = String::from(FLEET_CSV_HEADER);
    for (id, rec) in fleet.devices() {
        write_csv_field(&mut out, id);
        let status = if rec.is_stale(now_ms, stale_after_ms) {
            "STALE"
        } else {
            "OK"
        };
        let _ = write!(out, ",{status},{}", rec.age_ms(now_ms));

        match rec.stream_info {
            Some(info) => {
                let _ = write!(out, ",{},{}", info.width, info.height);
                out.push(',');
                write_csv_field(&mut out, &format_fourcc(&info));
                let _ = write!(out, ",{}", info.detected_count);
            }
            None => out.push_str(",,,,"),
        }

        match rec.device_stats {
            Some(ds) => {
                out.push(',');
                write_tenths(&mut out, ds.fps_x10);
                let _ = write!(
                    out,
                    ",{},{},{},{},{}",
                    ds.avg_us, ds.p50_us, ds.p90_us, ds.p99_us, ds.max_us
                );
            }
            None => out.push_str(",,,,,,"),
        }

        out.push(',');
        if let Some(pm) = rec.cpu_load_permille() {
            write_tenths(&mut out, u32::from(pm));
        }

        match rec.system_metrics {
            Some(sys) => {
                let _ = write!(
                    out,
                    ",{},{},{},{}",
                    sys.sram_used_kb, sys.sram_total_kb, sys.psram_used_kb, sys.psram_total_kb
                );
            }
            None => out.push_str(",,,,"),
        }

        match rec.power_metrics {
            Some(pwr) => {
                let _ = write!(out, ",{},{}", pwr.power_mw, pwr.energy_uwh);
            }
            None => out.push_str(",,"),
        }

        match rec.link_metrics {
            Some(l) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{}",
                    l.tx_bps, l.rx_bps, l.rx_errors, l.busy_drops, l.reconnects, l.rtt_us
                );
            }
            None => out.push_str(",,,,,,"),
        }

        match rec.sensor_metrics {
            Some(s) => {
                out.push(',');
                if let Some(v) = s.roll_cdeg() {
                    let _ = write!(out, "{v}");
                }
                out.push(',');
                if let Some(v) = s.pitch_cdeg() {
                    let _ = write!(out, "{v}");
                }
                out.push(',');
                if let Some(v) = s.yaw_cdeg() {
                    let _ = write!(out, "{v}");
                }
                out.push(',');
                if let Some(v) = s.mag_heading_cdeg() {
                    let _ = write!(out, "{v}");
                }
                out.push(',');
                if let Some(v) = s.pressure_pa() {
                    let _ = write!(out, "{v}");
                }
                out.push(',');
                if let Some(v) = s.humidity_pct_x100() {
                    let _ = write!(out, "{v}");
                }
            }
            None => out.push_str(",,,,,,"),
        }

        match rec.boot_metrics {
            Some(b) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{}.{}.{},{:08X},{}",
                    b.boot_count,
                    b.reset_reason.as_str(),
                    b.crash_count,
                    b.wdt_count,
                    b.active_slot,
                    b.version_major(),
                    b.version_minor(),
                    b.version_patch(),
                    b.firmware_hash,
                    b.uptime_ms
                );
            }
            None => out.push_str(",,,,,,,,"),
        }

        match rec.camera_metrics {
            Some(c) => {
                let _ = write!(out, ",{},{}", c.width, c.height);
                out.push(',');
                write_tenths(&mut out, u32::from(c.sensor_fps_x10));
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{}",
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
            None => out.push_str(",,,,,,,,,,,,"),
        }

        match rec.vision_metrics {
            Some(v) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{}",
                    v.width,
                    v.height,
                    v.full_us,
                    v.trk_us,
                    v.detected_count,
                    v.relock_hits,
                    v.fallback_count,
                    v.pose_count,
                    v.subpx_err_x100,
                    v.mode_flags
                );
            }
            None => out.push_str(",,,,,,,,,,"),
        }

        match rec.stage_timeline {
            Some(tl) if !tl.is_empty() => {
                let mut hud = crate::chip::StrBuf::<96>::new();
                let _ = tl.format_hud(&mut hud);
                let _ = write!(out, ",{},{}", tl.len(), tl.total_us());
                out.push(',');
                write_csv_field(&mut out, hud.as_str());
            }
            _ => out.push_str(",,,"),
        }

        match rec.pose_metrics {
            Some(p) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{},{}",
                    p.tag_id,
                    p.tag_count,
                    p.flags,
                    p.tx_mm,
                    p.ty_mm,
                    p.tz_mm,
                    p.roll_cdeg,
                    p.pitch_cdeg,
                    p.yaw_cdeg,
                    p.reproj_err_x100,
                    p.solve_us
                );
            }
            None => out.push_str(",,,,,,,,,,,"),
        }

        match rec.cycle_profile {
            Some(c) if !c.is_empty() => {
                let mut hud = crate::chip::StrBuf::<160>::new();
                let _ = c.format_hud(&mut hud);
                let _ = write!(
                    out,
                    ",{},{},{},{}",
                    c.len(),
                    c.total_us(),
                    c.total_cycles_k(),
                    c.cpu_mhz
                );
                out.push(',');
                write_csv_field(&mut out, hud.as_str());
            }
            _ => out.push_str(",,,,,"),
        }

        match rec.flow_metrics {
            Some(f) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{}",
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
            None => out.push_str(",,,,,,,,,,"),
        }

        match rec.display_metrics {
            Some(d) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{},{},{}",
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
                    d.flags
                );
            }
            None => out.push_str(",,,,,,,,,,,,"),
        }

        match rec.stereo_metrics {
            Some(s) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{}",
                    s.disparity_us,
                    s.valid_pct_x100,
                    s.lrc_rejected_pct_x100,
                    s.nearest_depth_mm,
                    s.nearest_sector_idx,
                    s.max_disparity,
                    s.baseline_um_x10,
                    s.focal_px,
                    s.flags
                );
            }
            None => out.push_str(",,,,,,,,,"),
        }

        match rec.color_blob_metrics {
            Some(b) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{}",
                    b.mask_us,
                    b.morph_us,
                    b.blob_us,
                    b.blob_count,
                    b.largest_area_px,
                    b.largest_cx,
                    b.largest_cy,
                    b.gate_id,
                    b.flags
                );
            }
            None => out.push_str(",,,,,,,,,"),
        }

        match rec.vo_metrics {
            Some(v) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{}",
                    v.vo_us,
                    v.matches,
                    v.inliers,
                    v.dx_q4,
                    v.dy_q4,
                    v.yaw_cdeg,
                    v.scale_q12,
                    v.flags
                );
            }
            None => out.push_str(",,,,,,,,"),
        }

        match rec.camera_3a_metrics {
            Some(c) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{},{}",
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
                    c.flags
                );
            }
            None => out.push_str(",,,,,,,,,,,"),
        }

        match rec.multi_tag_pose_metrics {
            Some(m) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{},{},{},{}",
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
                    m.flags
                );
            }
            None => out.push_str(",,,,,,,,,,,"),
        }

        match rec.safety_watchdog_metrics {
            Some(sf) => {
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{}",
                    sf.watchdog_state,
                    sf.nearest_sector_idx,
                    sf.flags,
                    sf.nearest_obstacle_mm,
                    sf.clear_streak,
                    sf.pose_age_us,
                    sf.radar_age_us,
                    sf.estop_count
                );
            }
            None => out.push_str(",,,,,,,,"),
        }

        match rec.power_budget_metrics {
            Some(pb) => {
                let _ = write!(out, ",{}", pb.pack_mv);
                out.push(',');
                if let Some(soc) = pb.soc_permille_opt() {
                    let _ = write!(out, "{soc}");
                }
                let _ = write!(out, ",{}", pb.pack_ma);
                out.push(',');
                if pb.die_temp_cdeg != crate::chip::PowerBudgetMetrics::TEMP_NA {
                    let _ = write!(out, "{}", pb.die_temp_cdeg);
                }
                let _ = write!(
                    out,
                    ",{},{},{},{},{},{},{},{}",
                    pb.power_tier,
                    pb.drive_scale_q8,
                    pb.preview_hz_cap,
                    pb.flags,
                    pb.brownout_trips,
                    pb.rail_mv[0],
                    pb.rail_mv[1],
                    pb.rail_mv[2]
                );
            }
            None => out.push_str(",,,,,,,,,,,,"),
        }

        out.push(',');
        if let Some(t) = rec
            .system_metrics
            .and_then(|s| s.chip_temp_c_x10())
            .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
        {
            write_signed_tenths(&mut out, i32::from(t));
        }

        out.push(',');
        if let Some(ds) = rec.device_stats {
            let _ = write!(out, "{}", ds.heap_used_bytes);
        }

        out.push(',');
        if let Some(b) = &rec.budget {
            let _ = write!(out, "{}", b.overruns);
        }

        let _ = write!(out, ",{},{}\r\n", rec.fault_total, rec.params.len());
    }
    out
}

/// Renders `table` as deterministic RFC 4180 CSV sorted by `(device_id, width, height, fourcc)`.
pub(crate) fn bench_to_csv(table: &FleetBenchTable) -> String {
    let mut out = String::from(BENCH_CSV_HEADER);
    for r in table.rows() {
        write_csv_field(&mut out, &r.device_id);
        let _ = write!(out, ",{},{}", r.width, r.height);
        out.push(',');
        write_csv_field(&mut out, &r.fourcc);
        let _ = write!(out, ",{}", r.samples);
        out.push(',');
        write_tenths(&mut out, r.fps_x10);
        let _ = write!(
            out,
            ",{},{},{},{},{}",
            r.avg_us, r.p50_us, r.p90_us, r.p99_us, r.max_us
        );

        out.push(',');
        if let Some(t) = r.tier_met {
            let _ = write!(out, "{}", t.target_fps);
        }

        let count = usize::from(r.core_count).min(4);
        for (core_idx, &permille) in r.core_permille.iter().enumerate() {
            out.push(',');
            if core_idx < count {
                write_tenths(&mut out, u32::from(permille));
            }
        }

        out.push(',');
        if let Some(t) = r.peak_chip_temp_c_x10 {
            write_signed_tenths(&mut out, i32::from(t));
        }
        out.push(',');
        if let Some(t) = r.peak_sensor_temp_c_x10 {
            write_signed_tenths(&mut out, i32::from(t));
        }

        let _ = write!(
            out,
            ",{},{},{},{},{},{}\r\n",
            r.sram_used_kb,
            r.sram_total_kb,
            r.sram_headroom_kb,
            r.psram_used_kb,
            r.psram_total_kb,
            r.psram_headroom_kb
        );
    }
    out
}

fn write_csv_field(out: &mut String, field: &str) {
    let needs_quotes = field
        .bytes()
        .any(|b| matches!(b, b',' | b'"' | b'\r' | b'\n'));
    if !needs_quotes {
        out.push_str(field);
        return;
    }
    out.push('"');
    for ch in field.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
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
