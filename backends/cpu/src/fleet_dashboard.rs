//! Zero-dependency ANSI / Unicode terminal fleet dashboard renderer for [`FleetTelemetry`].
//!
//! Renders deterministic per-board health panels with inline Unicode progress bars (`█`/`░`),
//! 8-level sparkline blocks (`▁▂▃▄▅▆▇█`), per-core CPU%, chip & sensor temperatures, SRAM / PSRAM
//! headroom, stream resolution & met [`PerfTier`], power draw (`mW` / `mWh`), and first-class
//! `AVG / P50 / P90 / P99 / MAX` latency (strictly omitting `min`), with optional ANSI color codes
//! (`use_color = true`) or clean plain-text Unicode fallback (`use_color = false`).

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{PerfTier, StreamInfo, ratio_to_permille};
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_bench::STRETCH_LADDER;

const SPARK: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const CYAN: &str = "\x1b[36m";

/// Renders a deterministic live terminal fleet dashboard for `fleet` at host timestamp `now_ms`.
pub(crate) fn render_terminal_dashboard(
    fleet: &FleetTelemetry,
    now_ms: u64,
    stale_after_ms: u64,
    use_color: bool,
) -> String {
    let devices: Vec<(&str, &DeviceRecord)> = fleet.devices().collect();
    let stale_count = devices
        .iter()
        .filter(|(_, r)| r.is_stale(now_ms, stale_after_ms))
        .count();
    let ok_count = devices.len().saturating_sub(stale_count);

    let mut out = String::new();
    push_ansi(&mut out, use_color, BOLD);
    let _ = write!(
        out,
        "FLEET DASHBOARD | boards:{} (ok:{ok_count} stale:{stale_count}) | t={now_ms}ms",
        devices.len()
    );
    push_ansi(&mut out, use_color, RESET);
    out.push('\n');

    if devices.is_empty() {
        out.push_str("(no devices reported)\n");
        return out;
    }

    for (id, rec) in devices {
        out.push_str("────────────────────────────────────────────────────────────────────────\n");
        write_header_line(&mut out, id, rec, now_ms, stale_after_ms, use_color);
        write_latency_line(&mut out, rec, use_color);
        write_cpu_temp_line(&mut out, rec, use_color);
        write_mem_power_line(&mut out, rec, use_color);
        write_link_line(&mut out, rec, use_color);
        write_sensor_line(&mut out, rec, use_color);
        write_boot_line(&mut out, rec, use_color);
        write_camera_line(&mut out, rec, use_color);
        write_vision_line(&mut out, rec, use_color);
        write_stage_timeline_line(&mut out, rec, use_color);
        write_pose_line(&mut out, rec, use_color);
        write_cycle_profile_line(&mut out, rec, use_color);
        write_flow_line(&mut out, rec, use_color);
        write_display_line(&mut out, rec, use_color);
        write_stereo_line(&mut out, rec, use_color);
        write_color_blob_line(&mut out, rec, use_color);
        write_vo_line(&mut out, rec, use_color);
        write_camera_3a_line(&mut out, rec, use_color);
        write_multi_tag_pose_line(&mut out, rec, use_color);
        write_safety_line(&mut out, rec, use_color);
        write_power_budget_line(&mut out, rec, use_color);
    }
    out
}

fn write_header_line(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
    use_color: bool,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    if stale {
        push_ansi(out, use_color, RED);
        out.push_str("[STALE]");
    } else {
        push_ansi(out, use_color, GREEN);
        out.push_str("[OK   ]");
    }
    push_ansi(out, use_color, RESET);
    out.push(' ');
    push_ansi(out, use_color, BOLD);
    out.push_str(id);
    push_ansi(out, use_color, RESET);
    let _ = write!(out, "  age:{}ms", rec.age_ms(now_ms));

    if let Some(info) = rec.stream_info {
        let fourcc = format_fourcc(&info);
        let _ = write!(
            out,
            "  {}x{} {fourcc} ({}T)",
            info.width, info.height, info.detected_count
        );
        let tier_fps = rec
            .device_stats
            .filter(|ds| ds.avg_us > 0)
            .and_then(|ds| {
                PerfTier::highest_met(&STRETCH_LADDER, info.width, info.height, ds.avg_us)
            })
            .map(|t| t.target_fps)
            .or_else(|| (info.tier_met_fps > 0).then_some(info.tier_met_fps));
        if let Some(fps) = tier_fps {
            out.push(' ');
            push_ansi(out, use_color, CYAN);
            let _ = write!(out, "tier:{fps}FPS");
            push_ansi(out, use_color, RESET);
        }
    }
    out.push('\n');
}

fn write_latency_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(ds) = rec.device_stats else {
        return;
    };
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("LAT");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    write_tenths(out, ds.fps_x10);
    out.push_str(" FPS  AVG:");
    write_ms_tenths(out, ds.avg_us);
    out.push_str(" P50:");
    write_ms_tenths(out, ds.p50_us);
    out.push_str(" P90:");
    write_ms_tenths(out, ds.p90_us);
    out.push_str(" P99:");
    write_ms_tenths(out, ds.p99_us);
    out.push_str(" MAX:");
    write_ms_tenths(out, ds.max_us);
    out.push_str("ms  ");
    write_sparkline(
        out,
        &[ds.avg_us, ds.p50_us, ds.p90_us, ds.p99_us, ds.max_us],
    );
    out.push('\n');
}

fn write_cpu_temp_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let sys = rec.system_metrics;
    let core_count = sys.map(|s| usize::from(s.core_count).min(4)).unwrap_or(0);
    let chip_t = sys
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()));
    let sensor_t = sys.and_then(|s| s.sensor_temp_c_x10());
    let fallback_cpu = if core_count == 0 {
        rec.cpu_load_permille()
    } else {
        None
    };

    if core_count == 0 && fallback_cpu.is_none() && chip_t.is_none() && sensor_t.is_none() {
        return;
    }

    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("CPU");
    push_ansi(out, use_color, RESET);

    if let Some(s) = sys
        && core_count > 0
    {
        for (idx, &pm) in s.core_permille[..core_count].iter().enumerate() {
            let _ = write!(out, "  C{idx} ");
            write_bar_colored(out, pm, 8, use_color);
            out.push(' ');
            write_tenths(out, u32::from(pm));
            out.push('%');
        }
    } else if let Some(pm) = fallback_cpu {
        out.push_str("  ALL ");
        write_bar_colored(out, pm, 8, use_color);
        out.push(' ');
        write_tenths(out, u32::from(pm));
        out.push('%');
    }

    if chip_t.is_some() || sensor_t.is_some() {
        out.push_str("  ");
        push_ansi(out, use_color, CYAN);
        out.push_str("TEMP");
        push_ansi(out, use_color, RESET);
        if let Some(t) = chip_t {
            out.push_str(" chip:");
            let color = temp_color(t);
            push_ansi(out, use_color, color);
            write_signed_tenths(out, i32::from(t));
            out.push('C');
            push_ansi(out, use_color, RESET);
        }
        if let Some(t) = sensor_t {
            out.push_str(" sensor:");
            write_signed_tenths(out, i32::from(t));
            out.push('C');
        }
    }
    out.push('\n');
}

fn write_mem_power_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let sys = rec.system_metrics;
    let has_sram = sys.is_some_and(|s| s.sram_total_kb > 0 || s.sram_used_kb > 0);
    let has_psram = sys.is_some_and(|s| s.psram_total_kb > 0 || s.psram_used_kb > 0);
    let pwr = rec.power_metrics;
    let drops = rec.device_stats.map(|s| s.drop_count).unwrap_or(0);
    let faults = rec.fault_total;

    if !has_sram && !has_psram && pwr.is_none() && drops == 0 && faults == 0 {
        return;
    }

    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("SYS");
    push_ansi(out, use_color, RESET);

    if let Some(s) = sys
        && has_sram
    {
        out.push_str("  SRAM ");
        if s.sram_total_kb > 0 {
            let pm = ratio_to_permille(s.sram_used_kb, s.sram_total_kb);
            write_bar_colored(out, pm, 8, use_color);
            let _ = write!(out, " {}/{}K(", s.sram_used_kb, s.sram_total_kb);
            write_tenths(out, u32::from(pm));
            out.push_str("%)");
        } else {
            let _ = write!(out, "{}K", s.sram_used_kb);
        }
    }

    if let Some(s) = sys
        && has_psram
    {
        out.push_str("  PSRAM ");
        if s.psram_total_kb > 0 {
            let pm = ratio_to_permille(s.psram_used_kb, s.psram_total_kb);
            write_bar_colored(out, pm, 8, use_color);
            let _ = write!(out, " {}/{}K(", s.psram_used_kb, s.psram_total_kb);
            write_tenths(out, u32::from(pm));
            out.push_str("%)");
        } else {
            let _ = write!(out, "{}K", s.psram_used_kb);
        }
    }

    if let Some(p) = pwr {
        let _ = write!(out, "  PWR {}mW", p.power_mw);
        if p.energy_uwh > 0 {
            out.push('(');
            write_tenths(out, p.energy_mwh_x10());
            out.push_str("mWh)");
        }
    }

    let _ = writeln!(out, "  D:{drops} F:{faults}");
}

fn write_link_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(l) = rec.link_metrics else {
        return;
    };
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("LNK");
    push_ansi(out, use_color, RESET);
    out.push_str("  TX:");
    write_bps(out, l.tx_bps);
    out.push_str(" RX:");
    write_bps(out, l.rx_bps);
    let _ = write!(
        out,
        " ERR:{} DRP:{} RC:{}",
        l.rx_errors, l.busy_drops, l.reconnects
    );
    if l.rtt_us > 0 {
        out.push_str(" RTT:");
        write_ms_tenths(out, l.rtt_us);
        out.push_str("ms");
    }
    out.push('\n');
}

fn write_sensor_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(s) = rec.sensor_metrics else {
        return;
    };
    if s.is_empty() {
        return;
    }
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = s.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("SNS");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_boot_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(b) = rec.boot_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = b.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("BOT");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_camera_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(c) = rec.camera_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = c.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("CAM");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_vision_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(v) = rec.vision_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = v.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("VIS");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_stage_timeline_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(tl) = rec.stage_timeline else {
        return;
    };
    if tl.is_empty() {
        return;
    }
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = tl.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("STG");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_pose_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(p) = rec.pose_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = p.format_hud(&mut hud);
    let color = if p.is_stale() || p.is_low_confidence() {
        YELLOW
    } else if p.is_locked() {
        GREEN
    } else {
        DIM
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("POSE");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_cycle_profile_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(c) = rec.cycle_profile else {
        return;
    };
    if c.is_empty() {
        return;
    }
    let mut hud = crate::chip::StrBuf::<160>::new();
    let _ = c.format_hud(&mut hud);
    out.push_str("  ");
    push_ansi(out, use_color, CYAN);
    out.push_str("CYC");
    push_ansi(out, use_color, RESET);
    out.push_str("   ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_flow_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(f) = rec.flow_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = f.format_hud(&mut hud);
    let color = if f.is_low_texture() || f.is_saturated() {
        YELLOW
    } else if f.is_flow_valid() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("FLOW");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_display_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(d) = rec.display_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = d.format_hud(&mut hud);
    let color = if d.underruns > 0 || d.vsync_timeouts > 0 {
        YELLOW
    } else if d.is_vsync_locked() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("DISP");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_stereo_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(s) = rec.stereo_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = s.format_hud(&mut hud);
    let color = if s.is_obstacle_near() {
        RED
    } else if s.is_valid() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("STEREO");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_color_blob_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(b) = rec.color_blob_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = b.format_hud(&mut hud);
    let color = if b.is_saturated() {
        YELLOW
    } else if b.is_locked() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("BLOB");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_vo_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(v) = rec.vo_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = v.format_hud(&mut hud);
    let color = if v.is_track_lost() {
        RED
    } else if v.is_low_texture() || v.is_degenerate() {
        YELLOW
    } else if v.is_valid() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("VO");
    push_ansi(out, use_color, RESET);
    out.push_str("    ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_camera_3a_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(c) = rec.camera_3a_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = c.format_hud(&mut hud);
    let color = if c.is_clipping() || c.is_low_light() {
        YELLOW
    } else if c.is_ae_locked() && c.is_awb_locked() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("3A");
    push_ansi(out, use_color, RESET);
    out.push_str("    ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_multi_tag_pose_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(m) = rec.multi_tag_pose_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = m.format_hud(&mut hud);
    let color = if m.is_stale() || m.is_high_reproj() {
        YELLOW
    } else if m.is_converged() && m.is_multi_tag() {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("MPOSE");
    push_ansi(out, use_color, RESET);
    out.push(' ');
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_safety_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(sf) = rec.safety_watchdog_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = sf.format_hud(&mut hud);
    let color = if sf.is_estop_active() {
        RED
    } else if sf.is_obstacle_warn()
        || sf.watchdog_state == crate::chip::SafetyWatchdogMetrics::STATE_RECOVERING
    {
        YELLOW
    } else if sf.watchdog_state == crate::chip::SafetyWatchdogMetrics::STATE_OK {
        GREEN
    } else {
        CYAN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("SAFE");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_power_budget_line(out: &mut String, rec: &DeviceRecord, use_color: bool) {
    let Some(pb) = rec.power_budget_metrics else {
        return;
    };
    let mut hud = crate::chip::StrBuf::<96>::new();
    let _ = pb.format_hud(&mut hud);
    let color = if pb.is_critical() {
        RED
    } else if pb.power_tier > crate::chip::PowerBudgetMetrics::TIER_NOMINAL
        || pb.is_low_soc()
        || pb.is_thermal_derate()
    {
        YELLOW
    } else {
        GREEN
    };
    out.push_str("  ");
    push_ansi(out, use_color, color);
    out.push_str("PBUD");
    push_ansi(out, use_color, RESET);
    out.push_str("  ");
    out.push_str(hud.as_str());
    out.push('\n');
}

fn write_bps(out: &mut String, bps: u32) {
    if bps >= 1_000_000 {
        write_tenths(out, bps.saturating_add(50_000) / 100_000);
        out.push_str("MB/s");
    } else if bps >= 1_000 {
        let kb = bps.saturating_add(500) / 1_000;
        if kb >= 1_000 {
            out.push_str("1.0MB/s");
        } else {
            let _ = write!(out, "{kb}KB/s");
        }
    } else {
        let _ = write!(out, "{bps}B/s");
    }
}

fn write_bar_colored(out: &mut String, permille: u16, width: usize, use_color: bool) {
    let clamped = u32::from(permille.min(1_000));
    let filled = ((clamped * width as u32 + 500) / 1_000) as usize;
    let color = if permille >= 850 {
        RED
    } else if permille >= 650 {
        YELLOW
    } else {
        GREEN
    };
    out.push('[');
    push_ansi(out, use_color, color);
    for _ in 0..filled {
        out.push('█');
    }
    push_ansi(out, use_color, RESET);
    push_ansi(out, use_color, DIM);
    for _ in filled..width {
        out.push('░');
    }
    push_ansi(out, use_color, RESET);
    out.push(']');
}

fn write_sparkline(out: &mut String, values: &[u32]) {
    let max = values.iter().copied().max().unwrap_or(0);
    if max == 0 {
        for _ in values {
            out.push(SPARK[0]);
        }
        return;
    }
    for &v in values {
        let idx = ((u64::from(v) * 7 + u64::from(max) / 2) / u64::from(max)).min(7) as usize;
        out.push(SPARK[idx]);
    }
}

fn temp_color(temp_c_x10: i16) -> &'static str {
    if temp_c_x10 >= 750 {
        RED
    } else if temp_c_x10 >= 650 {
        YELLOW
    } else {
        GREEN
    }
}

fn push_ansi(out: &mut String, use_color: bool, code: &str) {
    if use_color {
        out.push_str(code);
    }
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

fn write_ms_tenths(out: &mut String, us: u32) {
    write_tenths(out, us.saturating_add(50) / 100);
}
