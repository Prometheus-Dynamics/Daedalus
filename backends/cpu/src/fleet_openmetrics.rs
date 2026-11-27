//! Zero-dependency OpenMetrics 1.0 and Prometheus 0.0.4 text exposition formatters for
//! [`FleetTelemetry`].
//!
//! Emits deterministic, lexicographically sorted device metrics (`mcu_fps`,
//! `mcu_latency_us{stat="avg|p50|p90|p99|max"}`, `mcu_cpu_core_pct`, `mcu_temp_celsius`,
//! `mcu_sram_used_bytes`, `mcu_psram_used_bytes`, `mcu_power_mw`, `mcu_drops_total`) with
//! spec-compliant label escaping (`\\`, `\"`, `\n`) and zero external dependencies.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::fleet::{DeviceRecord, FleetTelemetry};

/// Renders `fleet` in OpenMetrics 1.0 text exposition format (ending with `# EOF\n`).
pub(crate) fn format_openmetrics(fleet: &FleetTelemetry) -> String {
    render(fleet, true)
}

/// Renders `fleet` in Prometheus 0.0.4 text exposition format.
pub(crate) fn format_prometheus(fleet: &FleetTelemetry) -> String {
    render(fleet, false)
}

fn render(fleet: &FleetTelemetry, openmetrics: bool) -> String {
    let devices: Vec<(&str, &DeviceRecord)> = fleet.devices().collect();
    let mut out = String::new();

    // 1. mcu_fps (gauge)
    if devices.iter().any(|(_, r)| r.device_stats.is_some()) {
        out.push_str("# HELP mcu_fps Sustained pipeline frame rate in frames per second.\n");
        out.push_str("# TYPE mcu_fps gauge\n");
        for &(id, rec) in &devices {
            if let Some(ds) = rec.device_stats {
                out.push_str("mcu_fps{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_tenths(&mut out, ds.fps_x10);
                out.push('\n');
            }
        }
    }

    // 2. mcu_latency_us (gauge; avg/p50/p90/p99/max — strictly omitting min)
    if devices.iter().any(|(_, r)| r.device_stats.is_some()) {
        out.push_str(
            "# HELP mcu_latency_us Pipeline frame latency in microseconds by statistic.\n",
        );
        out.push_str("# TYPE mcu_latency_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(ds) = rec.device_stats {
                for &(stat, val) in &[
                    ("avg", ds.avg_us),
                    ("p50", ds.p50_us),
                    ("p90", ds.p90_us),
                    ("p99", ds.p99_us),
                    ("max", ds.max_us),
                ] {
                    out.push_str("mcu_latency_us{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = writeln!(out, "\",stat=\"{stat}\"}} {val}");
                }
            }
        }
    }

    // 3. mcu_cpu_core_pct (gauge)
    if devices
        .iter()
        .any(|(_, r)| r.system_metrics.is_some_and(|s| s.core_count > 0))
    {
        out.push_str("# HELP mcu_cpu_core_pct Per-core smoothed CPU utilization percentage.\n");
        out.push_str("# TYPE mcu_cpu_core_pct gauge\n");
        for &(id, rec) in &devices {
            if let Some(sys) = rec.system_metrics {
                let count = usize::from(sys.core_count).min(4);
                for (core_idx, &pm) in sys.core_permille[..count].iter().enumerate() {
                    out.push_str("mcu_cpu_core_pct{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = write!(out, "\",core=\"{core_idx}\"}} ");
                    write_tenths(&mut out, u32::from(pm));
                    out.push('\n');
                }
            }
        }
    }

    // 4. mcu_temp_celsius (gauge; chip + optional external sensor, omitting TEMP_NA)
    let has_temp = devices.iter().any(|(_, r)| {
        chip_temp(r).is_some()
            || r.system_metrics
                .and_then(|s| s.sensor_temp_c_x10())
                .is_some()
    });
    if has_temp {
        out.push_str("# HELP mcu_temp_celsius Device and sensor temperature in degrees Celsius.\n");
        out.push_str("# TYPE mcu_temp_celsius gauge\n");
        for &(id, rec) in &devices {
            if let Some(t) = chip_temp(rec) {
                out.push_str("mcu_temp_celsius{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\",sensor=\"chip\"} ");
                write_signed_tenths(&mut out, i32::from(t));
                out.push('\n');
            }
            if let Some(t) = rec.system_metrics.and_then(|s| s.sensor_temp_c_x10()) {
                out.push_str("mcu_temp_celsius{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\",sensor=\"sensor\"} ");
                write_signed_tenths(&mut out, i32::from(t));
                out.push('\n');
            }
        }
    }

    // 5. mcu_sram_used_bytes (gauge)
    if devices.iter().any(|(_, r)| {
        r.system_metrics
            .is_some_and(|s| s.sram_total_kb > 0 || s.sram_used_kb > 0)
    }) {
        out.push_str("# HELP mcu_sram_used_bytes Internal SRAM used in bytes.\n");
        out.push_str("# TYPE mcu_sram_used_bytes gauge\n");
        for &(id, rec) in &devices {
            if let Some(sys) = rec.system_metrics
                && (sys.sram_total_kb > 0 || sys.sram_used_kb > 0)
            {
                let bytes = u64::from(sys.sram_used_kb) * 1024;
                out.push_str("mcu_sram_used_bytes{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {bytes}");
            }
        }
    }

    // 6. mcu_psram_used_bytes (gauge)
    if devices.iter().any(|(_, r)| {
        r.system_metrics
            .is_some_and(|s| s.psram_total_kb > 0 || s.psram_used_kb > 0)
    }) {
        out.push_str("# HELP mcu_psram_used_bytes External PSRAM used in bytes.\n");
        out.push_str("# TYPE mcu_psram_used_bytes gauge\n");
        for &(id, rec) in &devices {
            if let Some(sys) = rec.system_metrics
                && (sys.psram_total_kb > 0 || sys.psram_used_kb > 0)
            {
                let bytes = u64::from(sys.psram_used_kb) * 1024;
                out.push_str("mcu_psram_used_bytes{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {bytes}");
            }
        }
    }

    // 7. mcu_power_mw (gauge)
    if devices.iter().any(|(_, r)| r.power_metrics.is_some()) {
        out.push_str("# HELP mcu_power_mw Instantaneous bus power draw in milliwatts.\n");
        out.push_str("# TYPE mcu_power_mw gauge\n");
        for &(id, rec) in &devices {
            if let Some(pwr) = rec.power_metrics {
                out.push_str("mcu_power_mw{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", pwr.power_mw);
            }
        }
    }

    // 8. mcu_drops_total (counter)
    if devices.iter().any(|(_, r)| r.device_stats.is_some()) {
        if openmetrics {
            out.push_str("# HELP mcu_drops Total dropped pipeline frames.\n");
            out.push_str("# TYPE mcu_drops counter\n");
        } else {
            out.push_str("# HELP mcu_drops_total Total dropped pipeline frames.\n");
            out.push_str("# TYPE mcu_drops_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(ds) = rec.device_stats {
                out.push_str("mcu_drops_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", ds.drop_count);
            }
        }
    }

    // 9. LinkMetrics families (emitted only when at least one device reports tag 0x0A)
    if devices.iter().any(|(_, r)| r.link_metrics.is_some()) {
        out.push_str("# HELP mcu_link_tx_bps Smoothed link transmit throughput in bytes/s.\n");
        out.push_str("# TYPE mcu_link_tx_bps gauge\n");
        for &(id, rec) in &devices {
            if let Some(l) = rec.link_metrics {
                out.push_str("mcu_link_tx_bps{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", l.tx_bps);
            }
        }
        out.push_str("# HELP mcu_link_rx_bps Smoothed link receive throughput in bytes/s.\n");
        out.push_str("# TYPE mcu_link_rx_bps gauge\n");
        for &(id, rec) in &devices {
            if let Some(l) = rec.link_metrics {
                out.push_str("mcu_link_rx_bps{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", l.rx_bps);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_link_rx_errors Total link receive framing/CRC errors.\n");
            out.push_str("# TYPE mcu_link_rx_errors counter\n");
        } else {
            out.push_str(
                "# HELP mcu_link_rx_errors_total Total link receive framing/CRC errors.\n",
            );
            out.push_str("# TYPE mcu_link_rx_errors_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(l) = rec.link_metrics {
                out.push_str("mcu_link_rx_errors_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", l.rx_errors);
            }
        }
        out.push_str("# HELP mcu_link_rtt_us Link round-trip latency in microseconds.\n");
        out.push_str("# TYPE mcu_link_rtt_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(l) = rec.link_metrics {
                out.push_str("mcu_link_rtt_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", l.rtt_us);
            }
        }
    }

    // 10. SensorMetrics families (emitted only when at least one device populates each field)
    if devices.iter().any(|(_, r)| {
        r.sensor_metrics
            .is_some_and(|s| s.has_attitude() || s.has_yaw())
    }) {
        out.push_str("# HELP mcu_sensor_attitude_deg Estimated device attitude in degrees.\n");
        out.push_str("# TYPE mcu_sensor_attitude_deg gauge\n");
        for &(id, rec) in &devices {
            if let Some(s) = rec.sensor_metrics {
                if let Some(roll) = s.roll_cdeg() {
                    out.push_str("mcu_sensor_attitude_deg{device=\"");
                    write_escaped_label(&mut out, id);
                    out.push_str("\",axis=\"roll\"} ");
                    write_signed_hundredths(&mut out, i32::from(roll));
                    out.push('\n');
                }
                if let Some(pitch) = s.pitch_cdeg() {
                    out.push_str("mcu_sensor_attitude_deg{device=\"");
                    write_escaped_label(&mut out, id);
                    out.push_str("\",axis=\"pitch\"} ");
                    write_signed_hundredths(&mut out, i32::from(pitch));
                    out.push('\n');
                }
                if let Some(yaw) = s.yaw_cdeg() {
                    out.push_str("mcu_sensor_attitude_deg{device=\"");
                    write_escaped_label(&mut out, id);
                    out.push_str("\",axis=\"yaw\"} ");
                    write_signed_hundredths(&mut out, i32::from(yaw));
                    out.push('\n');
                }
            }
        }
    }
    if devices
        .iter()
        .any(|(_, r)| r.sensor_metrics.is_some_and(|s| s.has_mag_heading()))
    {
        out.push_str("# HELP mcu_sensor_mag_heading_deg Magnetometer heading in degrees.\n");
        out.push_str("# TYPE mcu_sensor_mag_heading_deg gauge\n");
        for &(id, rec) in &devices {
            if let Some(hdg) = rec.sensor_metrics.and_then(|s| s.mag_heading_cdeg()) {
                out.push_str("mcu_sensor_mag_heading_deg{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_hundredths(&mut out, u32::from(hdg));
                out.push('\n');
            }
        }
    }
    if devices
        .iter()
        .any(|(_, r)| r.sensor_metrics.is_some_and(|s| s.has_pressure()))
    {
        out.push_str("# HELP mcu_sensor_pressure_pa Barometric pressure in Pascals.\n");
        out.push_str("# TYPE mcu_sensor_pressure_pa gauge\n");
        for &(id, rec) in &devices {
            if let Some(pa) = rec.sensor_metrics.and_then(|s| s.pressure_pa()) {
                out.push_str("mcu_sensor_pressure_pa{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {pa}");
            }
        }
    }
    if devices
        .iter()
        .any(|(_, r)| r.sensor_metrics.is_some_and(|s| s.has_humidity()))
    {
        out.push_str("# HELP mcu_sensor_humidity_pct Relative humidity percentage.\n");
        out.push_str("# TYPE mcu_sensor_humidity_pct gauge\n");
        for &(id, rec) in &devices {
            if let Some(rh) = rec.sensor_metrics.and_then(|s| s.humidity_pct_x100()) {
                out.push_str("mcu_sensor_humidity_pct{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_hundredths(&mut out, u32::from(rh));
                out.push('\n');
            }
        }
    }

    // 11. BootMetrics families (emitted only when at least one device reports tag 0x0C)
    if devices.iter().any(|(_, r)| r.boot_metrics.is_some()) {
        if openmetrics {
            out.push_str("# HELP mcu_boot_count Cumulative persisted device boots.\n");
            out.push_str("# TYPE mcu_boot_count counter\n");
        } else {
            out.push_str("# HELP mcu_boot_count_total Cumulative persisted device boots.\n");
            out.push_str("# TYPE mcu_boot_count_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(b) = rec.boot_metrics {
                out.push_str("mcu_boot_count_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", b.boot_count);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_crash_count Cumulative panic/fault crashes.\n");
            out.push_str("# TYPE mcu_crash_count counter\n");
        } else {
            out.push_str("# HELP mcu_crash_count_total Cumulative panic/fault crashes.\n");
            out.push_str("# TYPE mcu_crash_count_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(b) = rec.boot_metrics {
                out.push_str("mcu_crash_count_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", b.crash_count);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_wdt_count Cumulative watchdog resets.\n");
            out.push_str("# TYPE mcu_wdt_count counter\n");
        } else {
            out.push_str("# HELP mcu_wdt_count_total Cumulative watchdog resets.\n");
            out.push_str("# TYPE mcu_wdt_count_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(b) = rec.boot_metrics {
                out.push_str("mcu_wdt_count_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", b.wdt_count);
            }
        }
        out.push_str("# HELP mcu_boot_uptime_ms Monotonic device uptime since boot in ms.\n");
        out.push_str("# TYPE mcu_boot_uptime_ms gauge\n");
        for &(id, rec) in &devices {
            if let Some(b) = rec.boot_metrics {
                out.push_str("mcu_boot_uptime_ms{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", b.uptime_ms);
            }
        }
        out.push_str(
            "# HELP mcu_boot_info Device boot reason, active slot, and firmware identity.\n",
        );
        out.push_str("# TYPE mcu_boot_info gauge\n");
        for &(id, rec) in &devices {
            if let Some(b) = rec.boot_metrics {
                out.push_str("mcu_boot_info{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(
                    out,
                    "\",reason=\"{}\",slot=\"{}\",fw=\"{}.{}.{}\",hash=\"{:08X}\"}} 1",
                    b.reset_reason.as_str(),
                    b.active_slot,
                    b.version_major(),
                    b.version_minor(),
                    b.version_patch(),
                    b.firmware_hash
                );
            }
        }
    }

    // 12. CameraMetrics families (emitted only when at least one device reports tag 0x0D)
    if devices.iter().any(|(_, r)| r.camera_metrics.is_some()) {
        out.push_str("# HELP mcu_camera_sensor_fps Camera sensor capture rate in FPS.\n");
        out.push_str("# TYPE mcu_camera_sensor_fps gauge\n");
        for &(id, rec) in &devices {
            if let Some(c) = rec.camera_metrics {
                out.push_str("mcu_camera_sensor_fps{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_tenths(&mut out, u32::from(c.sensor_fps_x10));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_camera_exposure_us Camera exposure time in microseconds.\n");
        out.push_str("# TYPE mcu_camera_exposure_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(c) = rec.camera_metrics {
                out.push_str("mcu_camera_exposure_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", c.exposure_us);
            }
        }
        out.push_str("# HELP mcu_camera_mean_luma Mean captured frame luminance (0-255).\n");
        out.push_str("# TYPE mcu_camera_mean_luma gauge\n");
        for &(id, rec) in &devices {
            if let Some(c) = rec.camera_metrics {
                out.push_str("mcu_camera_mean_luma{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", c.mean_luma);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_camera_csi_drops Cumulative CSI capture frame drops.\n");
            out.push_str("# TYPE mcu_camera_csi_drops counter\n");
        } else {
            out.push_str("# HELP mcu_camera_csi_drops_total Cumulative CSI capture frame drops.\n");
            out.push_str("# TYPE mcu_camera_csi_drops_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(c) = rec.camera_metrics {
                out.push_str("mcu_camera_csi_drops_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", c.csi_drops);
            }
        }
        if openmetrics {
            out.push_str(
                "# HELP mcu_camera_display_underruns Cumulative display scanout underruns.\n",
            );
            out.push_str("# TYPE mcu_camera_display_underruns counter\n");
        } else {
            out.push_str(
                "# HELP mcu_camera_display_underruns_total Cumulative display scanout underruns.\n",
            );
            out.push_str("# TYPE mcu_camera_display_underruns_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(c) = rec.camera_metrics {
                out.push_str("mcu_camera_display_underruns_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", c.display_underruns);
            }
        }
    }

    // 13. VisionMetrics families (emitted only when at least one device reports tag 0x0E)
    if devices.iter().any(|(_, r)| r.vision_metrics.is_some()) {
        out.push_str("# HELP mcu_vision_full_us Vision full-frame search pass latency in us.\n");
        out.push_str("# TYPE mcu_vision_full_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_full_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.full_us);
            }
        }
        out.push_str("# HELP mcu_vision_trk_us Vision ROI tracking pass latency in us.\n");
        out.push_str("# TYPE mcu_vision_trk_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_trk_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.trk_us);
            }
        }
        out.push_str("# HELP mcu_vision_detected_count Targets detected in latest frame.\n");
        out.push_str("# TYPE mcu_vision_detected_count gauge\n");
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_detected_count{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.detected_count);
            }
        }
        out.push_str("# HELP mcu_vision_pose_count Solved 6-DOF poses in latest frame.\n");
        out.push_str("# TYPE mcu_vision_pose_count gauge\n");
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_pose_count{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.pose_count);
            }
        }
        out.push_str("# HELP mcu_vision_subpx_err Mean subpixel refinement error in pixels.\n");
        out.push_str("# TYPE mcu_vision_subpx_err gauge\n");
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_subpx_err{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_hundredths(&mut out, u32::from(v.subpx_err_x100));
                out.push('\n');
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_vision_relock_hits Cumulative direct relock hits.\n");
            out.push_str("# TYPE mcu_vision_relock_hits counter\n");
        } else {
            out.push_str("# HELP mcu_vision_relock_hits_total Cumulative direct relock hits.\n");
            out.push_str("# TYPE mcu_vision_relock_hits_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_relock_hits_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.relock_hits);
            }
        }
        if openmetrics {
            out.push_str("# HELP mcu_vision_fallback Cumulative tracking fallbacks.\n");
            out.push_str("# TYPE mcu_vision_fallback counter\n");
        } else {
            out.push_str("# HELP mcu_vision_fallback_total Cumulative tracking fallbacks.\n");
            out.push_str("# TYPE mcu_vision_fallback_total counter\n");
        }
        for &(id, rec) in &devices {
            if let Some(v) = rec.vision_metrics {
                out.push_str("mcu_vision_fallback_total{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", v.fallback_count);
            }
        }
    }

    // 14. StageTimeline families (emitted only when at least one device reports tag 0x0F)
    if devices
        .iter()
        .any(|(_, r)| r.stage_timeline.is_some_and(|t| !t.is_empty()))
    {
        out.push_str("# HELP mcu_stage_us Per-stage frame duration in microseconds.\n");
        out.push_str("# TYPE mcu_stage_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(tl) = rec.stage_timeline {
                for i in 0..tl.len() {
                    out.push_str("mcu_stage_us{device=\"");
                    write_escaped_label(&mut out, id);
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
        for &(id, rec) in &devices {
            if let Some(tl) = rec.stage_timeline
                && !tl.is_empty()
            {
                out.push_str("mcu_stage_total_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\"}} {}", tl.total_us());
            }
        }
    }

    // 15. PoseMetrics families (emitted only when at least one device reports tag 0x10)
    if devices.iter().any(|(_, r)| r.pose_metrics.is_some()) {
        out.push_str("# HELP mcu_pose_tag_count Visible marker/tag count in current pose.\n");
        out.push_str("# TYPE mcu_pose_tag_count gauge\n");
        for &(id, rec) in &devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_tag_count{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\",tag_id=\"{}\"}} {}", p.tag_id, p.tag_count);
            }
        }
        out.push_str("# HELP mcu_pose_translation_mm Camera-frame 6-DOF translation in mm.\n");
        out.push_str("# TYPE mcu_pose_translation_mm gauge\n");
        for &(id, rec) in &devices {
            if let Some(p) = rec.pose_metrics {
                for (axis, v) in [("x", p.tx_mm), ("y", p.ty_mm), ("z", p.tz_mm)] {
                    out.push_str("mcu_pose_translation_mm{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = writeln!(out, "\",axis=\"{axis}\"}} {v}");
                }
            }
        }
        out.push_str("# HELP mcu_pose_orientation_deg 6-DOF Euler orientation in degrees.\n");
        out.push_str("# TYPE mcu_pose_orientation_deg gauge\n");
        for &(id, rec) in &devices {
            if let Some(p) = rec.pose_metrics {
                for (axis, v) in [
                    ("roll", p.roll_cdeg),
                    ("pitch", p.pitch_cdeg),
                    ("yaw", p.yaw_cdeg),
                ] {
                    out.push_str("mcu_pose_orientation_deg{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = write!(out, "\",axis=\"{axis}\"}} ");
                    write_signed_hundredths(&mut out, i32::from(v));
                    out.push('\n');
                }
            }
        }
        out.push_str("# HELP mcu_pose_reproj_err_px Mean pose reprojection error in pixels.\n");
        out.push_str("# TYPE mcu_pose_reproj_err_px gauge\n");
        for &(id, rec) in &devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_reproj_err_px{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_hundredths(&mut out, u32::from(p.reproj_err_x100));
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_pose_solve_us Pose solver execution duration in microseconds.\n");
        out.push_str("# TYPE mcu_pose_solve_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(p) = rec.pose_metrics {
                out.push_str("mcu_pose_solve_us{device=\"");
                write_escaped_label(&mut out, id);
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
        for &(id, rec) in &devices {
            if let Some(c) = rec.cycle_profile {
                for e in c.as_slice() {
                    out.push_str("mcu_cycle_stage_us{device=\"");
                    write_escaped_label(&mut out, id);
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
        for &(id, rec) in &devices {
            if let Some(c) = rec.cycle_profile {
                for e in c.as_slice() {
                    out.push_str("mcu_cycle_stage_kcycles{device=\"");
                    write_escaped_label(&mut out, id);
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
        for &(id, rec) in &devices {
            if let Some(c) = rec.cycle_profile
                && !c.is_empty()
            {
                out.push_str("mcu_cycle_total_us{device=\"");
                write_escaped_label(&mut out, id);
                let _ = writeln!(out, "\",cpu_mhz=\"{}\"}} {}", c.cpu_mhz, c.total_us());
            }
        }
    }

    // 17. FlowMetrics families (emitted only when at least one device reports tag 0x12)
    if devices.iter().any(|(_, r)| r.flow_metrics.is_some()) {
        out.push_str("# HELP mcu_flow_features Feature counts (corners/tracks/inliers/blobs).\n");
        out.push_str("# TYPE mcu_flow_features gauge\n");
        for &(id, rec) in &devices {
            if let Some(f) = rec.flow_metrics {
                for (kind, v) in [
                    ("corners", f.corners_found),
                    ("tracks_ok", f.tracks_ok),
                    ("inliers", f.inliers),
                    ("blobs", f.blobs_found),
                ] {
                    out.push_str("mcu_flow_features{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = writeln!(out, "\",kind=\"{kind}\"}} {v}");
                }
            }
        }
        out.push_str("# HELP mcu_flow_egomotion_px Estimated egomotion shift in pixels.\n");
        out.push_str("# TYPE mcu_flow_egomotion_px gauge\n");
        for &(id, rec) in &devices {
            if let Some(f) = rec.flow_metrics {
                for (axis, tenths) in [("dx", f.ego_dx_tenths_px()), ("dy", f.ego_dy_tenths_px())] {
                    out.push_str("mcu_flow_egomotion_px{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = write!(out, "\",axis=\"{axis}\"}} ");
                    write_signed_tenths(&mut out, tenths);
                    out.push('\n');
                }
            }
        }
        out.push_str("# HELP mcu_flow_mad_px Flow residual MAD in pixels.\n");
        out.push_str("# TYPE mcu_flow_mad_px gauge\n");
        for &(id, rec) in &devices {
            if let Some(f) = rec.flow_metrics {
                out.push_str("mcu_flow_mad_px{device=\"");
                write_escaped_label(&mut out, id);
                out.push_str("\"} ");
                write_tenths(&mut out, f.mad_tenths_px());
                out.push('\n');
            }
        }
        out.push_str("# HELP mcu_flow_duration_us Feature detect and track duration in us.\n");
        out.push_str("# TYPE mcu_flow_duration_us gauge\n");
        for &(id, rec) in &devices {
            if let Some(f) = rec.flow_metrics {
                for (stage, us) in [("detect", f.detect_us), ("track", f.track_us)] {
                    out.push_str("mcu_flow_duration_us{device=\"");
                    write_escaped_label(&mut out, id);
                    let _ = writeln!(out, "\",stage=\"{stage}\"}} {us}");
                }
            }
        }
    }

    if openmetrics {
        out.push_str("# EOF\n");
    }
    out
}

fn chip_temp(rec: &DeviceRecord) -> Option<i16> {
    rec.system_metrics
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
}

fn write_escaped_label(out: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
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

fn write_hundredths(out: &mut String, value_x100: u32) {
    let _ = write!(out, "{}.{:02}", value_x100 / 100, value_x100 % 100);
}

fn write_signed_hundredths(out: &mut String, value_x100: i32) {
    if value_x100 < 0 {
        out.push('-');
        write_hundredths(out, value_x100.unsigned_abs());
    } else {
        write_hundredths(out, value_x100 as u32);
    }
}
