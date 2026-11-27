//! Zero-alloc, zero-`core::fmt`, zero-float OpenMetrics 1.0 text exposition writer
//! ([`write_openmetrics_no_std`]) for bare-metal MCU `/metrics` endpoints.

use super::camera::CameraMetrics;
use super::display::DisplayMetrics;
use super::stats::DeviceStats;
use super::system_metrics::SystemMetrics;
use super::vision::VisionMetrics;
use super::web_frame::{ByteWriter, WebFrameError};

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
            for i in 0..cores {
                w.bytes(b"mcu_core_load_pct{core=\"")?;
                w.u32(i as u32)?;
                w.bytes(b"\"} ")?;
                w.tenths_u32(u32::from(sys.core_permille[i]))?;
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

    w.bytes(b"# EOF\n")?;
    Ok(w.len())
}
