//! Structured firmware `BENCH`, heartbeat, and HUD telemetry line parser
//! ([`parse_telemetry_line`]) converting text status lines into typed [`ChipWireFrame`]s using
//! pure integer fixed-point parsing (strictly ignoring any `min` latency tokens).

use alloc::string::String;
use alloc::vec::Vec;

use crate::chip::{
    BootMetrics, CameraMetrics, DeviceStats, PowerMetrics, ResetReason, StageId, StageTimeline,
    StreamInfo, SystemMetrics, VisionMetrics,
};
use crate::param_host::ChipWireFrame;

#[derive(Default)]
struct LineAcc {
    stats: DeviceStats,
    has_stats: bool,
    sys: SystemMetrics,
    has_sys: bool,
    stream: StreamInfo,
    has_stream: bool,
    pwr: PowerMetrics,
    has_pwr: bool,
    boot: BootMetrics,
    has_boot: bool,
    cam: CameraMetrics,
    has_cam: bool,
    vis: VisionMetrics,
    has_vis: bool,
    timeline: StageTimeline,
    width_hint: u16,
    height_hint: u16,
}

impl LineAcc {
    fn new() -> Self {
        Self {
            stats: DeviceStats::EMPTY,
            has_stats: false,
            sys: SystemMetrics::EMPTY,
            has_sys: false,
            stream: StreamInfo::EMPTY,
            has_stream: false,
            pwr: PowerMetrics::EMPTY,
            has_pwr: false,
            boot: BootMetrics::EMPTY,
            has_boot: false,
            cam: CameraMetrics::EMPTY,
            has_cam: false,
            vis: VisionMetrics::EMPTY,
            has_vis: false,
            timeline: StageTimeline::EMPTY,
            width_hint: 0,
            height_hint: 0,
        }
    }

    fn apply_kv(&mut self, key: &str, val: &str) {
        match key {
            "min" | "min_us" | "min_ms" => {}
            "fps" => set_u32(
                &mut self.stats.fps_x10,
                &mut self.has_stats,
                parse_fps_x10(val),
            ),
            "avg" | "avg_ms" => set_u32(
                &mut self.stats.avg_us,
                &mut self.has_stats,
                parse_time_us(val, true),
            ),
            "avg_us" => set_u32(
                &mut self.stats.avg_us,
                &mut self.has_stats,
                parse_time_us(val, false),
            ),
            "p50" | "p50_ms" => set_u32(
                &mut self.stats.p50_us,
                &mut self.has_stats,
                parse_time_us(val, true),
            ),
            "p50_us" => set_u32(
                &mut self.stats.p50_us,
                &mut self.has_stats,
                parse_time_us(val, false),
            ),
            "p90" | "p90_ms" => set_u32(
                &mut self.stats.p90_us,
                &mut self.has_stats,
                parse_time_us(val, true),
            ),
            "p90_us" => set_u32(
                &mut self.stats.p90_us,
                &mut self.has_stats,
                parse_time_us(val, false),
            ),
            "p99" | "p99_ms" => set_u32(
                &mut self.stats.p99_us,
                &mut self.has_stats,
                parse_time_us(val, true),
            ),
            "p99_us" => set_u32(
                &mut self.stats.p99_us,
                &mut self.has_stats,
                parse_time_us(val, false),
            ),
            "max" | "max_ms" => set_u32(
                &mut self.stats.max_us,
                &mut self.has_stats,
                parse_time_us(val, true),
            ),
            "max_us" => set_u32(
                &mut self.stats.max_us,
                &mut self.has_stats,
                parse_time_us(val, false),
            ),
            "frames" | "frame_count" => set_u32(
                &mut self.stats.frame_count,
                &mut self.has_stats,
                val.parse().ok(),
            ),
            "drops" | "drop_count" => set_u32(
                &mut self.stats.drop_count,
                &mut self.has_stats,
                val.parse().ok(),
            ),
            "uptime_s" | "up" => set_u32(
                &mut self.stats.uptime_s,
                &mut self.has_stats,
                val.trim_end_matches('s').parse().ok(),
            ),
            "heap" | "heap_used" => set_u32(
                &mut self.stats.heap_used_bytes,
                &mut self.has_stats,
                parse_bytes(val),
            ),
            "heap_free" => set_u32(
                &mut self.stats.heap_free_bytes,
                &mut self.has_stats,
                parse_bytes(val),
            ),
            "cpu_mhz" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.stats.cpu_mhz = v;
                    self.has_stats = true;
                }
            }
            "cores" | "active_cores" => {
                if let Ok(v) = val.parse::<u8>() {
                    self.stats.active_cores = v;
                    self.has_stats = true;
                }
            }
            "cpu" | "cpu_pct" => {
                if let Some(pm) = parse_u32_scaled(val.trim_end_matches('%'), 10) {
                    if self.sys.core_count == 0 {
                        self.sys.core_count = 1;
                        self.sys.core_permille[0] = pm.min(1_000) as u16;
                    }
                    self.has_sys = true;
                }
            }
            "c0" | "c1" | "c2" | "c3" => {
                let idx = (key.as_bytes()[1] - b'0') as usize;
                if let Some(pm) = parse_u32_scaled(val.trim_end_matches('%'), 10) {
                    self.sys.core_permille[idx] = pm.min(1_000) as u16;
                    self.sys.core_count = self.sys.core_count.max((idx + 1) as u8);
                    self.has_sys = true;
                }
            }
            "sram" => {
                if let Some((used, total)) = parse_mem_pair_kb(val) {
                    self.sys.sram_used_kb = used;
                    self.sys.sram_total_kb = total;
                    self.has_sys = true;
                }
            }
            "sram_used_kb" => set_u32(
                &mut self.sys.sram_used_kb,
                &mut self.has_sys,
                val.parse().ok(),
            ),
            "sram_total_kb" => set_u32(
                &mut self.sys.sram_total_kb,
                &mut self.has_sys,
                val.parse().ok(),
            ),
            "psram" => {
                if let Some((used, total)) = parse_mem_pair_kb(val) {
                    self.sys.psram_used_kb = used;
                    self.sys.psram_total_kb = total;
                    self.has_sys = true;
                }
            }
            "psram_used_kb" => set_u32(
                &mut self.sys.psram_used_kb,
                &mut self.has_sys,
                val.parse().ok(),
            ),
            "psram_total_kb" => set_u32(
                &mut self.sys.psram_total_kb,
                &mut self.has_sys,
                val.parse().ok(),
            ),
            "temp" | "temp_c" | "chip_temp" => {
                if let Some(t) = parse_i16_scaled(val.trim_end_matches(['C', 'c']), 10) {
                    self.stats.temp_c_x10 = t;
                    self.sys.chip_temp_c_x10 = t;
                    self.has_sys = true;
                }
            }
            "sensor_temp" => {
                if let Some(t) = parse_i16_scaled(val.trim_end_matches(['C', 'c']), 10) {
                    self.sys.sensor_temp_c_x10 = t;
                    self.has_sys = true;
                }
            }
            "res" | "resolution" => {
                if let Some((w, h)) = parse_resolution(val) {
                    self.width_hint = w;
                    self.height_hint = h;
                    self.stream.width = w;
                    self.stream.height = h;
                    self.has_stream = true;
                }
            }
            "fourcc" | "fmt" => {
                let mut fourcc = *b"    ";
                for (dst, src) in fourcc.iter_mut().zip(val.as_bytes().iter()) {
                    *dst = *src;
                }
                self.stream.fourcc = fourcc;
                self.has_stream = true;
            }
            "tags" | "detected" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.stream.detected_count = v;
                    self.vis.detected_count = v;
                    self.has_stream = true;
                }
            }
            "tier" | "tier_fps" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.stream.tier_met_fps = v;
                    self.has_stream = true;
                }
            }
            "power_mw" | "pwr_mw" | "pwr" => {
                set_u32(
                    &mut self.pwr.power_mw,
                    &mut self.has_pwr,
                    val.trim_end_matches("mW").parse().ok(),
                );
            }
            "bus_mv" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.pwr.bus_mv = v;
                    self.has_pwr = true;
                }
            }
            "current_ma" => {
                if let Ok(v) = val.parse::<i32>() {
                    self.pwr.current_ma = v;
                    self.has_pwr = true;
                }
            }
            "energy_uwh" => set_u32(
                &mut self.pwr.energy_uwh,
                &mut self.has_pwr,
                val.parse().ok(),
            ),
            "boot" | "boot_count" => {
                set_u32(
                    &mut self.boot.boot_count,
                    &mut self.has_boot,
                    val.trim_start_matches('#').parse().ok(),
                );
            }
            "reset" | "reset_reason" => {
                self.boot.reset_reason = parse_reset_reason(val);
                self.has_boot = true;
            }
            "crash" | "crash_count" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.boot.crash_count = v;
                    self.has_boot = true;
                }
            }
            "wdt" | "wdt_count" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.boot.wdt_count = v;
                    self.has_boot = true;
                }
            }
            "slot" | "active_slot" => {
                if let Ok(v) = val.trim_start_matches(['S', 's']).parse::<u8>() {
                    self.boot.active_slot = v;
                    self.has_boot = true;
                }
            }
            "fw" | "fw_ver" => set_u32(
                &mut self.boot.firmware_version,
                &mut self.has_boot,
                parse_semver_packed(val),
            ),
            "hash" | "fw_hash" => {
                let hex = val.trim_start_matches('#').trim_start_matches("0x");
                set_u32(
                    &mut self.boot.firmware_hash,
                    &mut self.has_boot,
                    u32::from_str_radix(hex, 16).ok(),
                );
            }
            "uptime_ms" => {
                if let Ok(v) = val.parse::<u64>() {
                    self.boot.uptime_ms = v;
                    self.has_boot = true;
                }
            }
            "sensor_fps" | "cam_fps" => {
                if let Some(v) = parse_u32_scaled(val, 10) {
                    self.cam.sensor_fps_x10 = v.min(u32::from(u16::MAX)) as u16;
                    self.has_cam = true;
                }
            }
            "exp" | "exp_ms" => set_u32(
                &mut self.cam.exposure_us,
                &mut self.has_cam,
                parse_time_us(val, true),
            ),
            "exp_us" => set_u32(
                &mut self.cam.exposure_us,
                &mut self.has_cam,
                parse_time_us(val, false),
            ),
            "gain_q8" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.cam.gain_q8 = v;
                    self.has_cam = true;
                }
            }
            "disp_boost_q8" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.cam.disp_boost_q8 = v;
                    self.has_cam = true;
                }
            }
            "luma" | "mean_luma" => {
                if let Ok(v) = val.parse::<u8>() {
                    self.cam.mean_luma = v;
                    self.has_cam = true;
                }
            }
            "csi_drops" => set_u32(&mut self.cam.csi_drops, &mut self.has_cam, val.parse().ok()),
            "underruns" | "disp_underruns" | "display_underruns" => {
                set_u32(
                    &mut self.cam.display_underruns,
                    &mut self.has_cam,
                    val.parse().ok(),
                );
            }
            "full" | "full_ms" => set_u32(
                &mut self.vis.full_us,
                &mut self.has_vis,
                parse_time_us(val, true),
            ),
            "full_us" => set_u32(
                &mut self.vis.full_us,
                &mut self.has_vis,
                parse_time_us(val, false),
            ),
            "trk" | "trk_ms" => set_u32(
                &mut self.vis.trk_us,
                &mut self.has_vis,
                parse_time_us(val, true),
            ),
            "trk_us" => set_u32(
                &mut self.vis.trk_us,
                &mut self.has_vis,
                parse_time_us(val, false),
            ),
            "relock" | "relock_hits" => set_u32(
                &mut self.vis.relock_hits,
                &mut self.has_vis,
                val.parse().ok(),
            ),
            "fallback" | "fallback_count" => set_u32(
                &mut self.vis.fallback_count,
                &mut self.has_vis,
                val.parse().ok(),
            ),
            "poses" | "pose_count" => {
                if let Ok(v) = val.parse::<u16>() {
                    self.vis.pose_count = v;
                    self.has_vis = true;
                }
            }
            "subpx" | "subpx_err" => {
                if let Some(v) = parse_u32_scaled(val.trim_end_matches("px"), 100) {
                    self.vis.subpx_err_x100 = v.min(u32::from(u16::MAX)) as u16;
                    self.has_vis = true;
                }
            }
            "mode" => {
                if val.eq_ignore_ascii_case("trk") {
                    self.vis.mode_flags |= VisionMetrics::MODE_TRK;
                    self.has_vis = true;
                } else if val.eq_ignore_ascii_case("full") {
                    self.vis.mode_flags |= VisionMetrics::MODE_FULL;
                    self.has_vis = true;
                } else if val.eq_ignore_ascii_case("coarse") {
                    self.vis.mode_flags |= VisionMetrics::MODE_COARSE;
                    self.has_vis = true;
                }
            }
            "stages" => {
                for part in val.split(',') {
                    if let Some((sk, sv)) = part.split_once(':')
                        && let Some(id) = StageId::from_name(sk)
                        && let Some(us) = parse_time_us(sv, true)
                    {
                        let _ = self.timeline.record(id, us);
                    }
                }
            }
            other => {
                if let Some(stem) = other.strip_suffix("_us") {
                    if let Some(id) = StageId::from_name(stem)
                        && let Some(us) = parse_time_us(val, false)
                    {
                        let _ = self.timeline.record(id, us);
                    }
                } else if let Some(stem) = other.strip_suffix("_ms") {
                    if let Some(id) = StageId::from_name(stem)
                        && let Some(us) = parse_time_us(val, true)
                    {
                        let _ = self.timeline.record(id, us);
                    }
                } else if let Some(id) = StageId::from_name(other)
                    && let Some(us) = parse_time_us(val, true)
                {
                    let _ = self.timeline.record(id, us);
                }
            }
        }
    }

    fn finish(mut self) -> Vec<ChipWireFrame> {
        if self.width_hint > 0 && self.height_hint > 0 {
            if self.has_cam && self.cam.width == 0 {
                self.cam.width = self.width_hint;
                self.cam.height = self.height_hint;
            }
            if self.has_vis && self.vis.width == 0 {
                self.vis.width = self.width_hint;
                self.vis.height = self.height_hint;
            }
        }
        let mut frames = Vec::new();
        if self.has_stream {
            frames.push(ChipWireFrame::StreamInfo(self.stream));
        }
        if self.has_stats {
            normalize_device_stats_monotonic(&mut self.stats);
            frames.push(ChipWireFrame::DeviceStats(self.stats));
        }
        if self.has_sys {
            frames.push(ChipWireFrame::SystemMetrics(self.sys));
        }
        if self.has_pwr {
            frames.push(ChipWireFrame::PowerMetrics(self.pwr));
        }
        if self.has_boot {
            frames.push(ChipWireFrame::BootMetrics(self.boot));
        }
        if self.has_cam {
            frames.push(ChipWireFrame::CameraMetrics(self.cam));
        }
        if self.has_vis {
            frames.push(ChipWireFrame::VisionMetrics(self.vis));
        }
        if !self.timeline.is_empty() {
            frames.push(ChipWireFrame::StageTimeline(self.timeline));
        }
        frames
    }
}

/// Parses one firmware `BENCH`, heartbeat, or HUD text line into zero or more typed
/// [`ChipWireFrame`]s using pure integer fixed-point parsing (strictly ignoring any `min` tokens).
pub fn parse_telemetry_line(raw_line: &str) -> Vec<ChipWireFrame> {
    let cleaned = strip_ansi(raw_line);
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let mut acc = LineAcc::new();
    let mut prev_token: Option<&str> = None;

    for raw_tok in trimmed.split_whitespace() {
        let tok =
            raw_tok.trim_matches(|c: char| matches!(c, ',' | ';' | '|' | '(' | ')' | '[' | ']'));
        if tok.is_empty() {
            continue;
        }
        if tok.eq_ignore_ascii_case("fps") {
            if let Some(prev) = prev_token
                && let Some(fps_x10) = parse_fps_x10(prev)
            {
                acc.stats.fps_x10 = fps_x10;
                acc.has_stats = true;
            }
            prev_token = Some(tok);
            continue;
        }
        if !tok.contains('=') && !tok.contains(':') {
            if let Some((res_tok, rate_tok)) = tok.split_once('@')
                && let Some((w, h)) = parse_resolution(res_tok)
            {
                acc.width_hint = w;
                acc.height_hint = h;
                acc.stream.width = w;
                acc.stream.height = h;
                acc.has_stream = true;
                if let Some(fps_x10) = parse_fps_x10(rate_tok) {
                    acc.stats.fps_x10 = fps_x10;
                    acc.has_stats = true;
                }
                prev_token = Some(tok);
                continue;
            }
            if let Some((w, h)) = parse_resolution(tok) {
                acc.width_hint = w;
                acc.height_hint = h;
                acc.stream.width = w;
                acc.stream.height = h;
                acc.has_stream = true;
                prev_token = Some(tok);
                continue;
            }
            if let Some(fps_x10) = parse_suffixed_fps_x10(tok) {
                acc.stats.fps_x10 = fps_x10;
                acc.has_stats = true;
                prev_token = Some(tok);
                continue;
            }
        }
        if let Some((key_raw, val_raw)) = split_kv(tok) {
            let val = val_raw.trim_end_matches(',');
            if !key_raw.bytes().any(|b| b.is_ascii_uppercase()) {
                acc.apply_kv(key_raw, val);
            } else if key_raw.len() <= 32 && key_raw.is_ascii() {
                let mut lower = [0u8; 32];
                for (dst, &src) in lower.iter_mut().zip(key_raw.as_bytes()) {
                    *dst = src.to_ascii_lowercase();
                }
                if let Ok(key) = core::str::from_utf8(&lower[..key_raw.len()]) {
                    acc.apply_kv(key, val);
                }
            } else {
                let key = key_raw.to_ascii_lowercase();
                acc.apply_kv(&key, val);
            }
        }
        prev_token = Some(tok);
    }
    acc.finish()
}

/// Enforces monotonic latency quantiles (`max_us >= p99_us >= p90_us >= p50_us` and
/// `max_us >= avg_us`) whenever latency fields are populated, without disturbing unpopulated
/// zero-latency heartbeats.
pub(crate) fn normalize_device_stats_monotonic(stats: &mut DeviceStats) {
    if stats.p90_us > 0 || stats.p50_us > 0 {
        stats.p90_us = stats.p90_us.max(stats.p50_us);
    }
    if stats.p99_us > 0 || stats.p90_us > 0 {
        stats.p99_us = stats.p99_us.max(stats.p90_us);
    }
    let floor = stats
        .avg_us
        .max(stats.p50_us)
        .max(stats.p90_us)
        .max(stats.p99_us);
    if floor > 0 {
        stats.max_us = stats.max_us.max(floor);
    }
}

fn parse_fps_x10(tok: &str) -> Option<u32> {
    let clean = tok.trim().trim_start_matches('@');
    let num = strip_ascii_suffix_ignore_case(clean, "fps")
        .or_else(|| strip_ascii_suffix_ignore_case(clean, "hz"))
        .unwrap_or(clean);
    parse_u32_scaled(num, 10)
}

fn parse_suffixed_fps_x10(tok: &str) -> Option<u32> {
    let clean = tok.trim().trim_start_matches('@');
    let num = strip_ascii_suffix_ignore_case(clean, "fps")?;
    parse_u32_scaled(num, 10)
}

fn strip_ascii_suffix_ignore_case<'a>(s: &'a str, suffix: &str) -> Option<&'a str> {
    if s.len() <= suffix.len() {
        return None;
    }
    let split = s.len() - suffix.len();
    if s.is_char_boundary(split) && s[split..].eq_ignore_ascii_case(suffix) {
        Some(&s[..split])
    } else {
        None
    }
}

#[inline]
fn set_u32(dst: &mut u32, flag: &mut bool, val: Option<u32>) {
    if let Some(v) = val {
        *dst = v;
        *flag = true;
    }
}

fn strip_ansi(input: &str) -> alloc::borrow::Cow<'_, str> {
    if !input.as_bytes().contains(&0x1b) {
        return alloc::borrow::Cow::Borrowed(input);
    }
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            let _ = chars.next();
            for c in chars.by_ref() {
                if ('@'..='~').contains(&c) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    alloc::borrow::Cow::Owned(out)
}

fn split_kv(tok: &str) -> Option<(&str, &str)> {
    if let Some((k, v)) = tok.split_once('=')
        && !k.is_empty()
        && !v.is_empty()
    {
        return Some((k, v));
    }
    if let Some((k, v)) = tok.split_once(':')
        && !k.is_empty()
        && !v.is_empty()
    {
        return Some((k, v));
    }
    None
}

fn parse_resolution(s: &str) -> Option<(u16, u16)> {
    let (w_s, h_s) = s.split_once('x').or_else(|| s.split_once('X'))?;
    let w: u16 = w_s.parse().ok()?;
    let h: u16 = h_s.parse().ok()?;
    if w >= 16 && h >= 16 {
        Some((w, h))
    } else {
        None
    }
}

fn parse_time_us(val: &str, default_ms: bool) -> Option<u32> {
    if let Some(s) = val.strip_suffix("us") {
        s.parse::<u32>().ok()
    } else if let Some(s) = val.strip_suffix("ms") {
        parse_u32_scaled(s, 1_000)
    } else if default_ms {
        parse_u32_scaled(val, 1_000)
    } else {
        val.parse::<u32>().ok()
    }
}

fn parse_u32_scaled(s: &str, scale: u32) -> Option<u32> {
    let s = s.trim();
    if s.is_empty() || s.starts_with('-') {
        return None;
    }
    let (whole_s, frac_s) = match s.split_once('.') {
        Some((w, f)) => (w, f),
        None => (s, ""),
    };
    let whole: u64 = if whole_s.is_empty() {
        0
    } else {
        whole_s.parse().ok()?
    };
    let mut frac_val: u64 = 0;
    let mut frac_div: u64 = 1;
    for b in frac_s.bytes().take(6) {
        if !b.is_ascii_digit() {
            return None;
        }
        frac_val = frac_val * 10 + u64::from(b - b'0');
        frac_div *= 10;
    }
    let scaled_frac = (frac_val * u64::from(scale) + frac_div / 2) / frac_div;
    let total = whole
        .checked_mul(u64::from(scale))?
        .checked_add(scaled_frac)?;
    u32::try_from(total).ok()
}

fn parse_i16_scaled(s: &str, scale: u32) -> Option<i16> {
    let s = s.trim();
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let mag = parse_u32_scaled(rest, scale)?;
    let signed = if neg { -(mag as i64) } else { mag as i64 };
    i16::try_from(signed).ok()
}

fn parse_bytes(s: &str) -> Option<u32> {
    if let Some(k) = s.strip_suffix(['K', 'k']) {
        k.parse::<u32>().ok()?.checked_mul(1024)
    } else {
        s.parse::<u32>().ok()
    }
}

fn parse_mem_pair_kb(s: &str) -> Option<(u32, u32)> {
    let clean = s.trim_end_matches(['K', 'k', 'B', 'b']);
    if let Some((u, t)) = clean.split_once('/') {
        let used = u.trim_end_matches(['K', 'k']).parse::<u32>().ok()?;
        let total = t.trim_end_matches(['K', 'k']).parse::<u32>().ok()?;
        Some((used, total))
    } else {
        Some((clean.parse::<u32>().ok()?, 0))
    }
}

fn parse_reset_reason(s: &str) -> ResetReason {
    if s.eq_ignore_ascii_case("por") || s.eq_ignore_ascii_case("poweron") {
        ResetReason::PowerOn
    } else if s.eq_ignore_ascii_case("sw") || s.eq_ignore_ascii_case("software") {
        ResetReason::Software
    } else if s.eq_ignore_ascii_case("wdt") || s.eq_ignore_ascii_case("watchdog") {
        ResetReason::Watchdog
    } else if s.eq_ignore_ascii_case("brownout") {
        ResetReason::Brownout
    } else if s.eq_ignore_ascii_case("panic") || s.eq_ignore_ascii_case("crash") {
        ResetReason::Panic
    } else if s.eq_ignore_ascii_case("ext") {
        ResetReason::ExternalPin
    } else if s.eq_ignore_ascii_case("wake") {
        ResetReason::DeepSleepWake
    } else if s.eq_ignore_ascii_case("ota") {
        ResetReason::OtaUpdate
    } else {
        ResetReason::Unknown
    }
}

fn parse_semver_packed(s: &str) -> Option<u32> {
    let mut parts = s.trim_start_matches(['v', 'V']).split('.');
    let major: u16 = parts.next()?.parse().ok()?;
    let minor: u8 = parts.next()?.parse().ok()?;
    let patch: u8 = parts.next()?.parse().ok()?;
    Some(BootMetrics::pack_version(major, minor, patch))
}
