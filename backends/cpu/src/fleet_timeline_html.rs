//! Zero-dependency self-contained single-file dark-mode HTML+SVG multi-board time-series
//! chart renderer for [`crate::fleet_log`] streams ([`crate::FleetLog::export_html_timeline`]).
//!
//! Plots multi-board FPS, `AVG / P50 / P90 / P99 / MAX` frame latency (strictly omitting `min`),
//! CPU utilization, chip temperature, and internal SRAM over time with zero external assets, CDNs,
//! or scripts, and strict HTML escaping for CI artifact archiving.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::ratio_to_permille;
use crate::fleet_anomalies::{
    AnomalyConfig, AnomalyEvent, AnomalyReport, AnomalySeverity, detect_anomalies_with_config,
};
use crate::fleet_log::{FleetLogEntry, FleetLogError};
use crate::param_host::{ChipWireFrame, decode_chip_frame};

const BOARD_COLORS: [&str; 8] = [
    "#58a6ff", "#3fb950", "#d29922", "#f778ba", "#a371f7", "#39c5cf", "#f0883e", "#f85149",
];

const LATENCY_LABELS: [&str; 5] = ["AVG", "P50", "P90", "P99", "MAX"];
const LATENCY_COLORS: [&str; 5] = ["#58a6ff", "#3fb950", "#d29922", "#f0883e", "#f85149"];

const TIMELINE_CSS: &str = ":root{--bg:#0d1117;--card:#161b22;--panel:#1c2128;--border:#30363d;\
--text:#e6edf3;--muted:#8b949e;--accent:#58a6ff}\
*{box-sizing:border-box}body{margin:0;padding:24px;background:var(--bg);color:var(--text);\
font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif}\
header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;\
margin-bottom:16px;padding-bottom:14px;border-bottom:1px solid var(--border)}\
h1{margin:0;font-size:20px;font-weight:600}h2{margin:0 0 8px;font-size:14px;font-weight:600;\
color:var(--text);display:flex;justify-content:space-between;align-items:center;gap:8px}\
.meta{color:var(--muted);font:12px/1.35 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}\
.badges,.legend{display:flex;flex-wrap:wrap;gap:8px;align-items:center}\
.legend{margin-bottom:18px}\
.badge{display:inline-flex;align-items:center;gap:6px;padding:3px 9px;border-radius:999px;\
font:600 11px/1.2 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;border:1px solid var(--border);\
background:var(--panel);color:var(--text)}\
.badge.ok{color:#3fb950;border-color:rgba(63,185,80,.45)}\
.badge.warn{color:#d29922;border-color:rgba(210,153,34,.45)}\
.badge.crit{color:#f85149;border-color:rgba(248,81,73,.45)}\
.anom-panel{margin-bottom:18px}\
.anom-list{display:flex;flex-wrap:wrap;gap:8px;margin-top:8px}\
.swatch{width:10px;height:10px;border-radius:999px;display:inline-block}\
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(460px,1fr));gap:16px;\
margin-bottom:18px}\
.card{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:14px}\
.chart{width:100%;height:auto;display:block;background:var(--panel);border:1px solid var(--border);\
border-radius:6px}\
.stats{display:grid;grid-template-columns:repeat(5,1fr);gap:6px;margin-top:10px}\
.stat{background:var(--bg);border:1px solid var(--border);border-radius:6px;padding:5px 6px;\
text-align:center}\
.stat-k{display:block;font-size:10px;color:var(--muted);letter-spacing:.4px}\
.stat-v{display:block;font:600 12px/1.3 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}\
.empty{background:var(--card);border:1px dashed var(--border);border-radius:10px;padding:32px;\
text-align:center;color:var(--muted)}";

#[derive(Default)]
struct BoardSeries {
    fps: Vec<(u64, i64)>,          // fps_x10
    latency: Vec<(u64, [u32; 5])>, // [avg_us, p50_us, p90_us, p99_us, max_us]
    cpu: Vec<(u64, i64)>,          // permille (tenths of %)
    temp: Vec<(u64, i64)>,         // temp_c_x10 (signed tenths of C)
    sram: Vec<(u64, i64)>,         // sram_used_kb
}

struct SeriesRef<'a> {
    color: &'a str,
    dashed: bool,
    points: Vec<(u64, i64)>,
}

#[derive(Clone, Copy)]
enum AxisFmt {
    Tenths,
    SignedTenths,
    MsTenths,
    Integer,
}

/// Renders a self-contained single-file dark-mode HTML+SVG multi-board time-series report from
/// `entries`.
pub(crate) fn export_html_timeline(entries: &[FleetLogEntry]) -> Result<String, FleetLogError> {
    let mut sorted: Vec<&FleetLogEntry> = entries.iter().collect();
    sorted.sort_by(|a, b| {
        a.now_ms
            .cmp(&b.now_ms)
            .then_with(|| a.device_id.cmp(&b.device_id))
    });

    let mut boards: BTreeMap<String, BoardSeries> = BTreeMap::new();
    let mut t_start: Option<u64> = None;
    let mut t_end: Option<u64> = None;

    for (idx, entry) in sorted.iter().enumerate() {
        t_start = Some(t_start.map_or(entry.now_ms, |v| v.min(entry.now_ms)));
        t_end = Some(t_end.map_or(entry.now_ms, |v| v.max(entry.now_ms)));

        let frame = decode_chip_frame(&entry.payload).map_err(|error| FleetLogError::Wire {
            line: idx + 1,
            error,
        })?;
        let series = boards.entry(entry.device_id.clone()).or_default();

        match frame {
            ChipWireFrame::DeviceStats(ds) => {
                series.fps.push((entry.now_ms, i64::from(ds.fps_x10)));
                series.latency.push((
                    entry.now_ms,
                    [ds.avg_us, ds.p50_us, ds.p90_us, ds.p99_us, ds.max_us],
                ));
                if let Some(t) = ds.temp_c_x10() {
                    series.temp.push((entry.now_ms, i64::from(t)));
                }
            }
            ChipWireFrame::SystemMetrics(sys) => {
                if let Some(pm) = sys.aggregate_cpu_permille() {
                    series.cpu.push((entry.now_ms, i64::from(pm)));
                }
                if let Some(t) = sys.chip_temp_c_x10() {
                    series.temp.push((entry.now_ms, i64::from(t)));
                }
                if sys.sram_used_kb > 0 || sys.sram_total_kb > 0 {
                    series
                        .sram
                        .push((entry.now_ms, i64::from(sys.sram_used_kb)));
                }
            }
            ChipWireFrame::PipelineBudget(b) if b.target_us > 0 && b.frame.count > 0 => {
                let pm = ratio_to_permille(b.frame.ema_us, b.target_us);
                series.cpu.push((entry.now_ms, i64::from(pm)));
            }
            _ => {}
        }
    }

    let (t0, t1) = match (t_start, t_end) {
        (Some(a), Some(b)) => (a, b),
        _ => (0, 0),
    };
    let span_ms = t1.saturating_sub(t0);
    let anomalies = detect_anomalies_with_config(entries, &AnomalyConfig::DEFAULT)?;
    let anom_class = if anomalies.crit_count() > 0 {
        "crit"
    } else if anomalies.warn_count() > 0 {
        "warn"
    } else {
        "ok"
    };

    let mut out = String::with_capacity(4096 + boards.len() * 2048);
    out.push_str("<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">");
    out.push_str("<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">");
    out.push_str("<title>Fleet Timeline Report</title><style>");
    out.push_str(TIMELINE_CSS);
    out.push_str("</style></head><body><header><div><h1>Fleet Timeline Report</h1>");
    let _ = write!(
        out,
        "<div class=\"meta\">span {t0}..{t1}ms ({span_ms}ms) &middot; packets {}</div></div>",
        sorted.len()
    );
    let _ = write!(
        out,
        "<div class=\"badges\"><span class=\"badge\">BOARDS {}</span>\
         <span class=\"badge\">PACKETS {}</span>\
         <span class=\"badge {anom_class}\">ANOMALIES {}</span></div></header>",
        boards.len(),
        sorted.len(),
        anomalies.events.len()
    );

    if sorted.is_empty() {
        out.push_str("<div class=\"empty\">No timeline events recorded.</div></body></html>");
        return Ok(out);
    }

    // Color-coded board legend
    let board_list: Vec<(&str, &BoardSeries, &'static str)> = boards
        .iter()
        .enumerate()
        .map(|(idx, (id, s))| (id.as_str(), s, BOARD_COLORS[idx % BOARD_COLORS.len()]))
        .collect();

    out.push_str("<div class=\"legend\">");
    for &(id, _, color) in &board_list {
        let _ = write!(
            out,
            "<span class=\"badge\"><span class=\"swatch\" style=\"background:{color}\"></span>"
        );
        write_html_escaped(&mut out, id);
        out.push_str("</span>");
    }
    out.push_str("</div>");

    write_anomaly_panel(&mut out, &anomalies, t0);
    let all_markers: Vec<&AnomalyEvent> = anomalies.events.iter().collect();

    // Multi-board metric comparison charts
    out.push_str("<main class=\"grid\">");

    let fps_series: Vec<SeriesRef<'_>> = board_list
        .iter()
        .filter(|(_, s, _)| !s.fps.is_empty())
        .map(|(_, s, c)| SeriesRef {
            color: c,
            dashed: false,
            points: s.fps.clone(),
        })
        .collect();
    write_chart_card(
        &mut out,
        "Sustained FPS Over Time",
        "FPS",
        &fps_series,
        &all_markers,
        t0,
        t1,
        AxisFmt::Tenths,
        Some((0, None)),
    );

    let lat_overview: Vec<SeriesRef<'_>> = board_list
        .iter()
        .filter(|(_, s, _)| !s.latency.is_empty())
        .flat_map(|(_, s, c)| {
            let avg_pts = s
                .latency
                .iter()
                .map(|&(t, v)| (t, i64::from(v[0])))
                .collect();
            let p99_pts = s
                .latency
                .iter()
                .map(|&(t, v)| (t, i64::from(v[3])))
                .collect();
            [
                SeriesRef {
                    color: c,
                    dashed: false,
                    points: avg_pts,
                },
                SeriesRef {
                    color: c,
                    dashed: true,
                    points: p99_pts,
                },
            ]
        })
        .collect();
    write_chart_card(
        &mut out,
        "Fleet Latency Overview (AVG solid / P99 dashed)",
        "ms",
        &lat_overview,
        &all_markers,
        t0,
        t1,
        AxisFmt::MsTenths,
        Some((0, None)),
    );

    let cpu_series: Vec<SeriesRef<'_>> = board_list
        .iter()
        .filter(|(_, s, _)| !s.cpu.is_empty())
        .map(|(_, s, c)| SeriesRef {
            color: c,
            dashed: false,
            points: s.cpu.clone(),
        })
        .collect();
    write_chart_card(
        &mut out,
        "CPU Utilization Over Time",
        "%",
        &cpu_series,
        &all_markers,
        t0,
        t1,
        AxisFmt::Tenths,
        Some((0, Some(1_000))),
    );

    let temp_series: Vec<SeriesRef<'_>> = board_list
        .iter()
        .filter(|(_, s, _)| !s.temp.is_empty())
        .map(|(_, s, c)| SeriesRef {
            color: c,
            dashed: false,
            points: s.temp.clone(),
        })
        .collect();
    write_chart_card(
        &mut out,
        "Chip Temperature Over Time",
        "C",
        &temp_series,
        &all_markers,
        t0,
        t1,
        AxisFmt::SignedTenths,
        None,
    );

    let sram_series: Vec<SeriesRef<'_>> = board_list
        .iter()
        .filter(|(_, s, _)| !s.sram.is_empty())
        .map(|(_, s, c)| SeriesRef {
            color: c,
            dashed: false,
            points: s.sram.clone(),
        })
        .collect();
    write_chart_card(
        &mut out,
        "Internal SRAM Used Over Time",
        "KiB",
        &sram_series,
        &all_markers,
        t0,
        t1,
        AxisFmt::Integer,
        Some((0, None)),
    );

    out.push_str("</main>");

    // Per-board AVG/P50/P90/P99/MAX latency time-series cards (strictly omitting min)
    let boards_with_lat: Vec<(&str, &BoardSeries)> = board_list
        .iter()
        .filter(|(_, s, _)| !s.latency.is_empty())
        .map(|&(id, s, _)| (id, s))
        .collect();

    if !boards_with_lat.is_empty() {
        out.push_str("<section class=\"grid\">");
        for (id, s) in boards_with_lat {
            let dev_markers: Vec<&AnomalyEvent> = anomalies.for_device(id).collect();
            write_board_latency_card(&mut out, id, &s.latency, &dev_markers, t0, t1);
        }
        out.push_str("</section>");
    }

    out.push_str("</body></html>");
    Ok(out)
}

fn write_anomaly_panel(out: &mut String, report: &AnomalyReport, t0: u64) {
    if report.is_clean() {
        return;
    }
    let _ = write!(
        out,
        "<section class=\"card anom-panel\"><h2><span>Detected Anomalies</span>\
         <span class=\"meta\">CRIT:{} &middot; WARN:{}</span></h2><div class=\"anom-list\">",
        report.crit_count(),
        report.warn_count()
    );
    for ev in &report.events {
        let cls = match ev.severity {
            AnomalySeverity::Crit => "crit",
            AnomalySeverity::Warn => "warn",
        };
        let dt = ev.now_ms.saturating_sub(t0);
        let _ = write!(out, "<span class=\"badge {cls}\" title=\"",);
        write_html_escaped(out, &ev.detail);
        let _ = write!(
            out,
            "\">[{}] {} &middot; ",
            ev.severity.as_str(),
            ev.kind.badge_label()
        );
        write_html_escaped(out, &ev.device_id);
        let _ = write!(out, " (+{dt}ms)</span>");
    }
    out.push_str("</div></section>");
}

#[allow(clippy::too_many_arguments)]
fn write_chart_card(
    out: &mut String,
    title: &str,
    unit: &str,
    series: &[SeriesRef<'_>],
    markers: &[&AnomalyEvent],
    t0: u64,
    t1: u64,
    fmt: AxisFmt,
    bounds_override: Option<(i64, Option<i64>)>,
) {
    out.push_str("<section class=\"card\"><h2><span>");
    write_html_escaped(out, title);
    let _ = write!(out, "</span><span class=\"meta\">{unit}</span></h2>");
    if series.is_empty() {
        out.push_str("<div class=\"meta\">No samples in timeline.</div></section>");
        return;
    }
    write_timeseries_svg(out, title, series, markers, t0, t1, fmt, bounds_override);
    out.push_str("</section>");
}

fn write_board_latency_card(
    out: &mut String,
    id: &str,
    samples: &[(u64, [u32; 5])],
    markers: &[&AnomalyEvent],
    t0: u64,
    t1: u64,
) {
    out.push_str("<section class=\"card\"><h2><span>Latency &middot; ");
    write_html_escaped(out, id);
    out.push_str("</span><span class=\"meta\">AVG / P50 / P90 / P99 / MAX (ms)</span></h2>");

    out.push_str("<div class=\"legend\" style=\"margin-bottom:8px\">");
    for i in 0..5 {
        let _ = write!(
            out,
            "<span class=\"badge\"><span class=\"swatch\" style=\"background:{}\"></span>{}</span>",
            LATENCY_COLORS[i], LATENCY_LABELS[i]
        );
    }
    out.push_str("</div>");

    let mut series = Vec::with_capacity(5);
    for (idx, &color) in LATENCY_COLORS.iter().enumerate() {
        series.push(SeriesRef {
            color,
            dashed: idx >= 3,
            points: samples
                .iter()
                .map(|&(t, vals)| (t, i64::from(vals[idx])))
                .collect(),
        });
    }
    write_timeseries_svg(
        out,
        "Board latency AVG P50 P90 P99 MAX",
        &series,
        markers,
        t0,
        t1,
        AxisFmt::MsTenths,
        Some((0, None)),
    );

    if let Some(&(_, latest)) = samples.last() {
        out.push_str("<div class=\"stats\">");
        for i in 0..5 {
            let _ = write!(
                out,
                "<div class=\"stat\"><span class=\"stat-k\">{}</span><span class=\"stat-v\">",
                LATENCY_LABELS[i]
            );
            write_ms_tenths(out, latest[i]);
            out.push_str("ms</span></div>");
        }
        out.push_str("</div>");
    }
    out.push_str("</section>");
}

#[allow(clippy::too_many_arguments)]
fn write_timeseries_svg(
    out: &mut String,
    aria_label: &str,
    series: &[SeriesRef<'_>],
    markers: &[&AnomalyEvent],
    t0: u64,
    t1: u64,
    fmt: AxisFmt,
    bounds_override: Option<(i64, Option<i64>)>,
) {
    const H: i64 = 180;
    const LEFT: i64 = 54;
    const RIGHT: i64 = 504;
    const TOP: i64 = 14;
    const BOTTOM: i64 = 152;
    const PLOT_W: i64 = RIGHT - LEFT;
    const PLOT_H: i64 = BOTTOM - TOP;

    let mut data_lo = i64::MAX;
    let mut data_hi = i64::MIN;
    for s in series {
        for &(_, y) in &s.points {
            data_lo = data_lo.min(y);
            data_hi = data_hi.max(y);
        }
    }
    if data_lo == i64::MAX {
        data_lo = 0;
        data_hi = 1;
    }
    let (y_lo, mut y_hi) = match bounds_override {
        Some((lo, Some(hi))) => (lo.min(data_lo), hi.max(data_hi)),
        Some((lo, None)) => (lo.min(data_lo), data_hi),
        None => (data_lo, data_hi),
    };
    if y_hi <= y_lo {
        y_hi = y_lo.saturating_add(10);
    }

    out.push_str("<svg class=\"chart\" viewBox=\"0 0 520 180\" role=\"img\" aria-label=\"");
    write_html_escaped(out, aria_label);
    out.push_str("\">");

    // Horizontal grid lines + 3 Y-axis labels (top, mid, bottom)
    let y_mid = y_lo + (y_hi - y_lo) / 2;
    for (gy, val) in [(TOP, y_hi), (TOP + PLOT_H / 2, y_mid), (BOTTOM, y_lo)] {
        let dash = if gy == BOTTOM {
            ""
        } else {
            " stroke-dasharray=\"3 3\""
        };
        let _ = write!(
            out,
            "<line x1=\"{LEFT}\" y1=\"{gy}\" x2=\"{RIGHT}\" y2=\"{gy}\" stroke=\"#30363d\"{dash}/>\
             <text x=\"{}\" y=\"{}\" text-anchor=\"end\" fill=\"#8b949e\" \
             font-size=\"10\" font-family=\"monospace\">",
            LEFT - 6,
            gy + 3
        );
        write_axis_val(out, val, fmt);
        out.push_str("</text>");
    }

    // X-axis labels (+0ms, +mid, +span)
    let span = t1.saturating_sub(t0);
    let _ = write!(
        out,
        "<text x=\"{LEFT}\" y=\"{}\" fill=\"#8b949e\" font-size=\"10\" font-family=\"monospace\">+0ms</text>\
         <text x=\"{}\" y=\"{}\" text-anchor=\"middle\" fill=\"#8b949e\" font-size=\"10\" font-family=\"monospace\">+{}ms</text>\
         <text x=\"{RIGHT}\" y=\"{}\" text-anchor=\"end\" fill=\"#8b949e\" font-size=\"10\" font-family=\"monospace\">+{}ms</text>",
        H - 8,
        LEFT + PLOT_W / 2,
        H - 8,
        span / 2,
        H - 8,
        span
    );

    let y_span = i128::from(y_hi) - i128::from(y_lo);
    let t_span = i128::from(span);

    for s in series {
        if s.points.is_empty() {
            continue;
        }
        let coords: Vec<(i64, i64)> = s
            .points
            .iter()
            .map(|&(t, y)| {
                let x = if t_span == 0 {
                    LEFT + PLOT_W / 2
                } else {
                    let dt = i128::from(t.saturating_sub(t0));
                    LEFT + ((dt * i128::from(PLOT_W) + t_span / 2) / t_span) as i64
                };
                let dy = i128::from(y) - i128::from(y_lo);
                let py = BOTTOM - ((dy * i128::from(PLOT_H) + y_span / 2) / y_span) as i64;
                (x.clamp(LEFT, RIGHT), py.clamp(TOP, BOTTOM))
            })
            .collect();

        if coords.len() >= 2 {
            let dash = if s.dashed {
                " stroke-dasharray=\"5 3\""
            } else {
                ""
            };
            let _ = write!(
                out,
                "<polyline fill=\"none\" stroke=\"{}\" stroke-width=\"2\"{dash} points=\"",
                s.color
            );
            for (i, &(x, y)) in coords.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                let _ = write!(out, "{x},{y}");
            }
            out.push_str("\"/>");
        }
        for &(x, y) in &coords {
            let _ = write!(
                out,
                "<circle cx=\"{x}\" cy=\"{y}\" r=\"2.5\" fill=\"{}\"/>",
                s.color
            );
        }
    }

    // Overlay anomaly vertical dashed markers + badge dots
    for ev in markers {
        let x = if t_span == 0 {
            LEFT + PLOT_W / 2
        } else {
            let dt = i128::from(ev.now_ms.saturating_sub(t0));
            (LEFT + ((dt * i128::from(PLOT_W) + t_span / 2) / t_span) as i64).clamp(LEFT, RIGHT)
        };
        let stroke = match ev.severity {
            AnomalySeverity::Crit => "#f85149",
            AnomalySeverity::Warn => "#d29922",
        };
        let _ = write!(
            out,
            "<line class=\"anom-marker\" x1=\"{x}\" y1=\"{TOP}\" x2=\"{x}\" y2=\"{BOTTOM}\" \
             stroke=\"{stroke}\" stroke-width=\"1\" stroke-dasharray=\"2 2\" opacity=\"0.75\"/>\
             <circle cx=\"{x}\" cy=\"{TOP}\" r=\"3\" fill=\"{stroke}\"/>"
        );
    }

    out.push_str("</svg>");
}

fn write_axis_val(out: &mut String, val: i64, fmt: AxisFmt) {
    match fmt {
        AxisFmt::Tenths => {
            let mag = val.unsigned_abs();
            if val < 0 {
                out.push('-');
            }
            let _ = write!(out, "{}.{}", mag / 10, mag % 10);
        }
        AxisFmt::SignedTenths => {
            let mag = val.unsigned_abs();
            if val < 0 {
                out.push('-');
            }
            let _ = write!(out, "{}.{}", mag / 10, mag % 10);
        }
        AxisFmt::MsTenths => {
            let us = u32::try_from(val.max(0)).unwrap_or(u32::MAX);
            write_ms_tenths(out, us);
        }
        AxisFmt::Integer => {
            let _ = write!(out, "{val}");
        }
    }
}

fn write_ms_tenths(out: &mut String, us: u32) {
    let tenths = us.saturating_add(50) / 100;
    let _ = write!(out, "{}.{}", tenths / 10, tenths % 10);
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
