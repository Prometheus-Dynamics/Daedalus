//! Zero-dependency self-contained single-file HTML+SVG fleet report renderer for
//! [`FleetTelemetry`].
//!
//! Produces a dark-mode, responsive single-file HTML5 document with zero external assets, CDNs,
//! stylesheets, or scripts — suitable for direct archiving as a CI artifact. Each board renders as
//! a card with inline `<svg>` latency sparklines (`AVG / P50 / P90 / P99 / MAX`, strictly omitting
//! `min`), per-core CPU / SRAM / PSRAM / temperature progress bars, Stretch-Ladder badges, and
//! HTML-escaped strings.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{PerfTier, StrBuf, StreamInfo, ratio_to_permille};
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_bench::STRETCH_LADDER;

const REPORT_CSS: &str = ":root{--bg:#0d1117;--card:#161b22;--panel:#1c2128;--border:#30363d;\
--text:#e6edf3;--muted:#8b949e;--ok:#3fb950;--warn:#d29922;--crit:#f85149;--accent:#58a6ff}\
*{box-sizing:border-box}body{margin:0;padding:24px;background:var(--bg);color:var(--text);\
font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif}\
header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;\
margin-bottom:20px;padding-bottom:14px;border-bottom:1px solid var(--border)}\
h1{margin:0;font-size:20px;font-weight:600;letter-spacing:.2px}\
.summary{display:flex;flex-wrap:wrap;gap:8px;align-items:center}\
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:16px}\
.card{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:16px;\
display:flex;flex-direction:column;gap:12px}\
.card.stale{border-color:rgba(248,81,73,.55)}\
.card-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:flex-start;gap:8px}\
.dev-id{font:600 15px/1.2 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;word-break:break-all}\
.badges{display:flex;flex-wrap:wrap;gap:6px;align-items:center}\
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600;\
letter-spacing:.3px;border:1px solid var(--border);background:var(--panel);color:var(--text)}\
.badge.ok{color:var(--ok);border-color:rgba(63,185,80,.45)}\
.badge.crit{color:var(--crit);border-color:rgba(248,81,73,.45)}\
.badge.warn{color:var(--warn);border-color:rgba(210,153,34,.45)}\
.badge.tier{color:var(--accent);border-color:rgba(88,166,255,.45)}\
.meta{color:var(--muted);font-size:12px;font-family:ui-monospace,SFMono-Regular,Menlo,monospace}\
.lat-row{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;\
background:var(--panel);border:1px solid var(--border);border-radius:8px;padding:10px}\
.fps{font:700 20px/1.1 ui-monospace,SFMono-Regular,Menlo,monospace;color:var(--accent)}\
.stats{display:grid;grid-template-columns:repeat(5,1fr);gap:6px;width:100%}\
.stat{background:var(--bg);border:1px solid var(--border);border-radius:6px;padding:5px 6px;\
text-align:center}\
.stat-k{display:block;font-size:10px;color:var(--muted);letter-spacing:.4px}\
.stat-v{display:block;font:600 12px/1.3 ui-monospace,SFMono-Regular,Menlo,monospace}\
.spark{width:100%;height:60px;display:block}\
.bars{display:flex;flex-direction:column;gap:6px}\
.bar-row{display:grid;grid-template-columns:68px 1fr 92px;align-items:center;gap:8px;font-size:12px}\
.bar-lbl{color:var(--muted);font-family:ui-monospace,SFMono-Regular,Menlo,monospace}\
.bar-val{text-align:right;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11px}\
.track{height:8px;background:var(--bg);border:1px solid var(--border);border-radius:999px;\
overflow:hidden}\
.fill{height:100%;border-radius:999px}\
.fill.ok{background:var(--ok)}.fill.warn{background:var(--warn)}.fill.crit{background:var(--crit)}\
.aux{background:var(--panel);border:1px solid var(--border);border-radius:6px;padding:7px 10px;\
font:12px/1.4 ui-monospace,SFMono-Regular,Menlo,monospace;color:var(--text);word-break:break-word}\
.aux b{color:var(--accent);margin-right:6px}\
.stg-box{background:var(--panel);border:1px solid var(--border);border-radius:8px;padding:8px 10px;\
display:flex;flex-direction:column;gap:6px}\
.stg-head{display:flex;justify-content:space-between;font:600 11px/1.2 ui-monospace,SFMono-Regular,Menlo,monospace;\
color:var(--muted)}\
.stg-bar{display:flex;height:10px;border-radius:999px;overflow:hidden;background:var(--bg);\
border:1px solid var(--border)}\
.stg-seg{height:100%}\
.stg-leg{display:flex;flex-wrap:wrap;gap:8px;font:11px/1.2 ui-monospace,SFMono-Regular,Menlo,monospace;\
color:var(--text)}\
.stg-dot{display:inline-block;width:8px;height:8px;border-radius:999px;margin-right:4px}\
.foot{display:flex;flex-wrap:wrap;gap:10px;padding-top:8px;border-top:1px solid var(--border);\
color:var(--muted);font:11px/1.3 ui-monospace,SFMono-Regular,Menlo,monospace}\
.empty{background:var(--card);border:1px dashed var(--border);border-radius:10px;padding:32px;\
text-align:center;color:var(--muted)}";

/// Renders `fleet` as a self-contained single-file dark-mode HTML+SVG report.
pub(crate) fn render_html_report(
    fleet: &FleetTelemetry,
    now_ms: u64,
    stale_after_ms: u64,
) -> String {
    let devices: Vec<(&str, &DeviceRecord)> = fleet.devices().collect();
    let stale_count = devices
        .iter()
        .filter(|(_, r)| r.is_stale(now_ms, stale_after_ms))
        .count();
    let online_count = devices.len().saturating_sub(stale_count);

    let mut out = String::with_capacity(4096 + devices.len() * 1536);
    out.push_str("<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">");
    out.push_str("<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">");
    out.push_str("<title>Fleet Telemetry Report</title><style>");
    out.push_str(REPORT_CSS);
    out.push_str("</style></head><body><header><div><h1>Fleet Telemetry Report</h1>");
    let _ = write!(
        out,
        "<div class=\"meta\">t={now_ms}ms &middot; stale_after={stale_after_ms}ms</div></div>"
    );
    let _ = write!(
        out,
        "<div class=\"summary\"><span class=\"badge\">TOTAL {}</span>\
         <span class=\"badge ok\">ONLINE {online_count}</span>\
         <span class=\"badge {}\">STALE {stale_count}</span></div></header>",
        devices.len(),
        if stale_count > 0 { "crit" } else { "ok" }
    );

    if devices.is_empty() {
        out.push_str("<div class=\"empty\">No devices reported.</div></body></html>");
        return out;
    }

    out.push_str("<main class=\"grid\">");
    for (id, rec) in devices {
        write_board_card(&mut out, id, rec, now_ms, stale_after_ms);
    }
    out.push_str("</main></body></html>");
    out
}

fn write_board_card(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    if stale {
        out.push_str("<section class=\"card stale\">");
    } else {
        out.push_str("<section class=\"card\">");
    }

    // Header: device_id + status + Stretch-Ladder badge
    out.push_str("<div class=\"card-head\"><div><div class=\"dev-id\">");
    write_html_escaped(out, id);
    let _ = write!(
        out,
        "</div><div class=\"meta\">age {}ms &middot; frames {}</div></div><div class=\"badges\">",
        rec.age_ms(now_ms),
        rec.frames_received
    );
    if stale {
        out.push_str("<span class=\"badge crit\">STALE</span>");
    } else {
        out.push_str("<span class=\"badge ok\">OK</span>");
    }
    write_stream_and_tier_badges(out, rec);
    out.push_str("</div></div>");

    // Latency card + SVG sparkline (AVG/P50/P90/P99/MAX, strictly omitting min)
    write_latency_section(out, rec);

    // Per-core CPU / SRAM / PSRAM / temperature bars
    write_bars_section(out, rec);

    // Power / Link / Sensor auxiliary telemetry
    write_aux_sections(out, rec);

    // Footer counters
    let drops = rec.device_stats.map(|s| s.drop_count).unwrap_or(0);
    let overruns = rec.budget.as_ref().map(|b| b.overruns).unwrap_or(0);
    let _ = write!(
        out,
        "<div class=\"foot\"><span>DROPS:{drops}</span><span>OVERRUNS:{overruns}</span>\
         <span>FAULTS:{}</span><span>PARAMS:{}</span></div></section>",
        rec.fault_total,
        rec.params.len()
    );
}

fn write_stream_and_tier_badges(out: &mut String, rec: &DeviceRecord) {
    let Some(info) = rec.stream_info else {
        return;
    };
    let fourcc = format_fourcc(&info);
    let _ = write!(out, "<span class=\"badge\">{}x{} ", info.width, info.height);
    write_html_escaped(out, &fourcc);
    let _ = write!(out, " ({}T)</span>", info.detected_count);

    let tier = rec
        .device_stats
        .filter(|ds| ds.avg_us > 0)
        .and_then(|ds| PerfTier::highest_met(&STRETCH_LADDER, info.width, info.height, ds.avg_us))
        .map(|t| t.target_fps)
        .or_else(|| (info.tier_met_fps > 0).then_some(info.tier_met_fps));

    if let Some(fps) = tier {
        let _ = write!(out, "<span class=\"badge tier\">TIER {fps} FPS</span>");
    } else if rec.device_stats.is_some_and(|ds| ds.avg_us > 0) {
        out.push_str("<span class=\"badge warn\">BELOW TIER</span>");
    }
}

fn write_latency_section(out: &mut String, rec: &DeviceRecord) {
    let Some(ds) = rec.device_stats else {
        return;
    };
    out.push_str("<div class=\"lat-row\"><div class=\"fps\">");
    write_tenths(out, ds.fps_x10);
    out.push_str(" FPS</div>");
    if ds.cpu_mhz > 0 {
        let _ = write!(
            out,
            "<div class=\"meta\">{}MHz &middot; {}C</div>",
            ds.cpu_mhz, ds.active_cores
        );
    }
    write_latency_svg(out, [ds.avg_us, ds.p50_us, ds.p90_us, ds.p99_us, ds.max_us]);
    out.push_str("<div class=\"stats\">");
    for (label, us) in [
        ("AVG", ds.avg_us),
        ("P50", ds.p50_us),
        ("P90", ds.p90_us),
        ("P99", ds.p99_us),
        ("MAX", ds.max_us),
    ] {
        let _ = write!(
            out,
            "<div class=\"stat\"><span class=\"stat-k\">{label}</span><span class=\"stat-v\">"
        );
        write_ms_tenths(out, us);
        out.push_str("ms</span></div>");
    }
    out.push_str("</div></div>");
}

fn write_latency_svg(out: &mut String, vals: [u32; 5]) {
    const XS: [u32; 5] = [18, 64, 110, 156, 202];
    const LABELS: [&str; 5] = ["AVG", "P50", "P90", "P99", "MAX"];
    let max = vals.iter().copied().max().unwrap_or(0);
    let mut ys = [42u32; 5];
    if max > 0 {
        for (i, &v) in vals.iter().enumerate() {
            // y=8 is peak, y=42 is baseline (34 px height)
            let h = ((u64::from(v) * 34 + u64::from(max) / 2) / u64::from(max)).min(34) as u32;
            ys[i] = 42 - h;
        }
    }

    out.push_str(
        "<svg class=\"spark\" viewBox=\"0 0 220 60\" role=\"img\" \
         aria-label=\"Latency profile AVG P50 P90 P99 MAX\">",
    );
    out.push_str(
        "<line x1=\"10\" y1=\"8\" x2=\"210\" y2=\"8\" stroke=\"#30363d\" stroke-dasharray=\"2 2\"/>\
         <line x1=\"10\" y1=\"25\" x2=\"210\" y2=\"25\" stroke=\"#30363d\" stroke-dasharray=\"2 2\"/>\
         <line x1=\"10\" y1=\"42\" x2=\"210\" y2=\"42\" stroke=\"#30363d\"/>",
    );

    // Area polygon
    out.push_str("<polygon fill=\"rgba(88,166,255,0.16)\" points=\"");
    let _ = write!(out, "{},42", XS[0]);
    for i in 0..5 {
        let _ = write!(out, " {},{}", XS[i], ys[i]);
    }
    let _ = write!(out, " {},42\"/>", XS[4]);

    // Sparkline polyline
    out.push_str("<polyline fill=\"none\" stroke=\"#58a6ff\" stroke-width=\"2\" points=\"");
    for i in 0..5 {
        if i > 0 {
            out.push(' ');
        }
        let _ = write!(out, "{},{}", XS[i], ys[i]);
    }
    out.push_str("\"/>");

    // Points + labels
    for i in 0..5 {
        let _ = write!(
            out,
            "<circle cx=\"{}\" cy=\"{}\" r=\"3\" fill=\"#58a6ff\"/>\
             <text x=\"{}\" y=\"56\" text-anchor=\"middle\" fill=\"#8b949e\" \
             font-size=\"8\" font-family=\"monospace\">{}</text>",
            XS[i], ys[i], XS[i], LABELS[i]
        );
    }
    out.push_str("</svg>");
}

fn write_bars_section(out: &mut String, rec: &DeviceRecord) {
    let sys = rec.system_metrics;
    let core_count = sys.map(|s| usize::from(s.core_count).min(4)).unwrap_or(0);
    let fallback_cpu = if core_count == 0 {
        rec.cpu_load_permille()
    } else {
        None
    };
    let has_sram = sys.is_some_and(|s| s.sram_total_kb > 0 || s.sram_used_kb > 0);
    let has_psram = sys.is_some_and(|s| s.psram_total_kb > 0 || s.psram_used_kb > 0);
    let chip_t = sys
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()));
    let sensor_t = sys.and_then(|s| s.sensor_temp_c_x10());

    if core_count == 0
        && fallback_cpu.is_none()
        && !has_sram
        && !has_psram
        && chip_t.is_none()
        && sensor_t.is_none()
    {
        return;
    }

    out.push_str("<div class=\"bars\">");
    if let Some(s) = sys
        && core_count > 0
    {
        for (idx, &pm) in s.core_permille[..core_count].iter().enumerate() {
            let mut lbl = String::new();
            let _ = write!(lbl, "CPU C{idx}");
            let mut val = String::new();
            write_tenths(&mut val, u32::from(pm));
            val.push('%');
            write_bar_row(out, &lbl, pm, util_class(pm), &val);
        }
    } else if let Some(pm) = fallback_cpu {
        let mut val = String::new();
        write_tenths(&mut val, u32::from(pm));
        val.push('%');
        write_bar_row(out, "CPU", pm, util_class(pm), &val);
    }

    if let Some(s) = sys
        && has_sram
    {
        let pm = if s.sram_total_kb > 0 {
            ratio_to_permille(s.sram_used_kb, s.sram_total_kb)
        } else {
            0
        };
        let mut val = String::new();
        if s.sram_total_kb > 0 {
            let _ = write!(val, "{}/{}K", s.sram_used_kb, s.sram_total_kb);
        } else {
            let _ = write!(val, "{}K", s.sram_used_kb);
        }
        write_bar_row(out, "SRAM", pm, util_class(pm), &val);
    }

    if let Some(s) = sys
        && has_psram
    {
        let pm = if s.psram_total_kb > 0 {
            ratio_to_permille(s.psram_used_kb, s.psram_total_kb)
        } else {
            0
        };
        let mut val = String::new();
        if s.psram_total_kb > 0 {
            let _ = write!(val, "{}/{}K", s.psram_used_kb, s.psram_total_kb);
        } else {
            let _ = write!(val, "{}K", s.psram_used_kb);
        }
        write_bar_row(out, "PSRAM", pm, util_class(pm), &val);
    }

    if let Some(t) = chip_t {
        let pm = temp_to_permille(t);
        let mut val = String::new();
        write_signed_tenths(&mut val, i32::from(t));
        val.push_str("&deg;C");
        write_bar_row_raw_val(out, "CHIP T", pm, temp_class(t), &val);
    }
    if let Some(t) = sensor_t {
        let pm = temp_to_permille(t);
        let mut val = String::new();
        write_signed_tenths(&mut val, i32::from(t));
        val.push_str("&deg;C");
        write_bar_row_raw_val(out, "SENS T", pm, temp_class(t), &val);
    }
    out.push_str("</div>");
}

fn write_aux_sections(out: &mut String, rec: &DeviceRecord) {
    if let Some(p) = rec.power_metrics {
        let _ = write!(
            out,
            "<div class=\"aux\"><b>PWR</b>{}mW ({}mV, {}mA",
            p.power_mw, p.bus_mv, p.current_ma
        );
        if p.energy_uwh > 0 {
            out.push_str(", ");
            write_tenths(out, p.energy_mwh_x10());
            out.push_str("mWh");
        }
        out.push(')');
        if p.is_charging() {
            out.push_str(" CHG");
        }
        if p.is_overcurrent() {
            out.push_str(" OCP");
        }
        if p.is_undervolt() {
            out.push_str(" UVLO");
        }
        out.push_str("</div>");
    }

    if let Some(l) = rec.link_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = l.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>LNK</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(s) = rec.sensor_metrics
        && !s.is_empty()
    {
        let mut hud = StrBuf::<96>::new();
        let _ = s.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>SNS</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(b) = rec.boot_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = b.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>BOOT</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(c) = rec.camera_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = c.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>CAM</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(v) = rec.vision_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = v.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>VIS</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(tl) = rec.stage_timeline
        && !tl.is_empty()
    {
        const STAGE_COLORS: [&str; 6] = [
            "#58a6ff", "#3fb950", "#d29922", "#a371f7", "#39c5cf", "#f778ba",
        ];
        out.push_str(
            "<div class=\"stg-box\"><div class=\"stg-head\"><span>STAGE BREAKDOWN</span><span>TOT ",
        );
        write_ms_tenths(out, tl.total_us());
        out.push_str("ms</span></div><div class=\"stg-bar\">");
        for i in 0..tl.len() {
            let share = u32::from(tl.share_permille(i));
            let color = STAGE_COLORS[i % STAGE_COLORS.len()];
            let name = tl.stage_ids[i].as_str();
            let _ = write!(
                out,
                "<div class=\"stg-seg\" style=\"width:{}.{}%;background:{color}\" title=\"{name}: ",
                share / 10,
                share % 10
            );
            write_ms_tenths(out, tl.stage_us[i]);
            let _ = write!(out, "ms ({}.{}%)\"></div>", share / 10, share % 10);
        }
        out.push_str("</div><div class=\"stg-leg\">");
        for i in 0..tl.len() {
            let color = STAGE_COLORS[i % STAGE_COLORS.len()];
            let name = tl.stage_ids[i].as_str();
            let _ = write!(
                out,
                "<span><span class=\"stg-dot\" style=\"background:{color}\"></span>{name}:"
            );
            write_ms_tenths(out, tl.stage_us[i]);
            out.push_str("ms</span>");
        }
        out.push_str("</div></div>");
    }

    if let Some(p) = rec.pose_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = p.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>POSE</b>");
        write_html_escaped(out, hud.as_str());
        if p.is_locked() {
            let _ = write!(out, " [{} {}mm]", p.status_str(), p.range_mm());
        }
        out.push_str("</div>");
    }

    if let Some(c) = rec.cycle_profile
        && !c.is_empty()
    {
        let mut hud = StrBuf::<160>::new();
        let _ = c.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>CYC</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(f) = rec.flow_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = f.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>FLOW</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(d) = rec.display_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = d.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>DISP</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(s) = rec.stereo_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = s.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>STEREO</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(b) = rec.color_blob_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = b.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>BLOB</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(v) = rec.vo_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = v.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>VO</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(c) = rec.camera_3a_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = c.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>3A</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(m) = rec.multi_tag_pose_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = m.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>MPOSE</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(sf) = rec.safety_watchdog_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = sf.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>SAFE</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }

    if let Some(pb) = rec.power_budget_metrics {
        let mut hud = StrBuf::<96>::new();
        let _ = pb.format_hud(&mut hud);
        out.push_str("<div class=\"aux\"><b>PBUD</b>");
        write_html_escaped(out, hud.as_str());
        out.push_str("</div>");
    }
}

fn write_bar_row(out: &mut String, label: &str, permille: u16, class: &str, value: &str) {
    let pct_x10 = u32::from(permille.min(1_000));
    let _ = write!(
        out,
        "<div class=\"bar-row\"><span class=\"bar-lbl\">{label}</span>\
         <div class=\"track\"><div class=\"fill {class}\" style=\"width:{}.{}%\"></div></div>\
         <span class=\"bar-val\">",
        pct_x10 / 10,
        pct_x10 % 10
    );
    write_html_escaped(out, value);
    out.push_str("</span></div>");
}

fn write_bar_row_raw_val(
    out: &mut String,
    label: &str,
    permille: u16,
    class: &str,
    value_html: &str,
) {
    let pct_x10 = u32::from(permille.min(1_000));
    let _ = write!(
        out,
        "<div class=\"bar-row\"><span class=\"bar-lbl\">{label}</span>\
         <div class=\"track\"><div class=\"fill {class}\" style=\"width:{}.{}%\"></div></div>\
         <span class=\"bar-val\">{value_html}</span></div>",
        pct_x10 / 10,
        pct_x10 % 10
    );
}

fn util_class(permille: u16) -> &'static str {
    if permille >= 850 {
        "crit"
    } else if permille >= 650 {
        "warn"
    } else {
        "ok"
    }
}

fn temp_class(temp_c_x10: i16) -> &'static str {
    if temp_c_x10 >= 750 {
        "crit"
    } else if temp_c_x10 >= 650 {
        "warn"
    } else {
        "ok"
    }
}

/// Maps `0.0..=100.0 C` (`0..=1000` tenths) into `0..=1000` permille for bar width.
fn temp_to_permille(temp_c_x10: i16) -> u16 {
    if temp_c_x10 <= 0 {
        0
    } else if temp_c_x10 >= 1_000 {
        1_000
    } else {
        temp_c_x10 as u16
    }
}

fn write_html_escaped(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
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
