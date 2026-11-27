//! Compact real-time web UI JSON and Server-Sent Events (SSE) serializers for [`FleetTelemetry`].
//!
//! Produces single-line RFC 8259 JSON (`to_web_status_json`) and WHATWG-compliant SSE frames
//! (`to_sse_frame`) carrying live per-board FPS, `AVG / P50 / P90 / P99 / MAX` latency (strictly
//! omitting `min`), CPU%, die temperature, SRAM/PSRAM usage, stage breakdown, 6-DOF pose,
//! optical-flow metrics, and alert badges — zero external serialization dependencies.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;

use crate::chip::{
    Camera3aMetrics, ColorBlobMetrics, DisplayMetrics, FlowMetrics, MultiTagPoseMetrics,
    PoseMetrics, StageTimeline, StereoMetrics, StreamInfo, VisualOdometryMetrics,
};
use crate::fleet::{DeviceRecord, FleetTelemetry};
use crate::fleet_alerts::{
    AlertSeverity, AlertThresholds, FleetAlertEvaluator, compute_board_count_summary,
};
use crate::fleet_json::write_json_str;

/// Default SSE `event:` name emitted by [`FleetTelemetry::to_sse_frame`].
pub const DEFAULT_SSE_EVENT: &str = "fleet_status";
/// Default SSE client reconnect interval (`retry:`) in milliseconds.
pub const DEFAULT_SSE_RETRY_MS: u32 = 1_000;
/// Maximum byte size budget for [`render_live_web_app_html`] so it fits easily inside embedded
/// MCU flash web bundles.
pub const MAX_LIVE_WEB_APP_BYTES: usize = 16_384;

/// Generates a compact (`< 16 KiB`), zero-dependency, self-contained single-file dark-mode
/// HTML+CSS+vanilla-JS live fleet dashboard that connects via native `EventSource(sse_endpoint)`
/// to [`FleetTelemetry::to_sse_frame`].
///
/// Live-renders fleet rollup counts, per-board FPS, `AVG / P50 / P90 / P99 / MAX` latency bars
/// (strictly omitting `min`), CPU%, die temperature, SRAM/PSRAM bars, stacked stage breakdown,
/// 6-DOF pose, display/touch stats, optical flow, and alert badges with zero external CDNs and
/// safe `textContent`-only DOM rendering.
pub fn render_live_web_app_html(sse_endpoint: &str) -> String {
    let ep = if sse_endpoint.is_empty() {
        "/events"
    } else {
        sse_endpoint
    };
    let mut js_ep = String::with_capacity(ep.len() + 8);
    write_js_string(&mut js_ep, ep);

    let mut out =
        String::with_capacity(LIVE_APP_PREFIX.len() + js_ep.len() + LIVE_APP_SUFFIX.len());
    out.push_str(LIVE_APP_PREFIX);
    out.push_str(&js_ep);
    out.push_str(LIVE_APP_SUFFIX);
    out
}

fn write_js_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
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

const LIVE_APP_PREFIX: &str = concat!(
    "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">",
    "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">",
    "<title>Fleet Live Status</title><style>",
    ":root{--bg:#0d1117;--card:#161b22;--pan:#0f141b;--bd:#30363d;--tx:#e6edf3;--mu:#8b949e;",
    "--ac:#58a6ff;--ok:#3fb950;--wn:#d29922;--cr:#f85149;--cy:#39c5cf}",
    "*{box-sizing:border-box}body{margin:0;padding:14px;background:var(--bg);color:var(--tx);",
    "font:13px/1.4 ui-sans-serif,system-ui,sans-serif}",
    ".top{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;",
    "margin-bottom:14px;padding:10px 14px;background:var(--card);border:1px solid var(--bd);border-radius:10px}",
    ".ttl{font:700 15px/1.2 ui-monospace,monospace}.chips{display:flex;flex-wrap:wrap;gap:6px}",
    ".ch{padding:3px 8px;border-radius:999px;font:600 11px/1.2 ui-monospace,monospace;",
    "background:var(--pan);border:1px solid var(--bd);color:var(--mu)}",
    ".ok{color:var(--ok);border-color:#238636}.wn{color:var(--wn);border-color:#9e6a03}",
    ".cr{color:var(--cr);border-color:#da3633}.ac{color:var(--ac);border-color:#1f6feb}",
    ".grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:12px}",
    ".card{background:var(--card);border:1px solid var(--bd);border-radius:10px;padding:12px;",
    "display:flex;flex-direction:column;gap:8px}",
    ".hd{display:flex;justify-content:space-between;align-items:center;gap:8px}",
    ".bid{font:700 14px/1.2 ui-monospace,monospace;word-break:break-all}",
    ".kpis{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}",
    ".kpi{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:6px 8px}",
    ".kl{font:600 10px/1.1 ui-monospace,monospace;color:var(--mu)}.kv{font:700 14px/1.3 ui-monospace,monospace}",
    ".row{display:flex;align-items:center;gap:6px;font:11px/1.3 ui-monospace,monospace}",
    ".rl{width:44px;color:var(--mu)}.rv{width:68px;text-align:right}",
    ".trk{flex:1;height:7px;background:var(--bg);border:1px solid var(--bd);border-radius:999px;overflow:hidden}",
    ".fil{height:100%;background:var(--ac)}.fil.wn{background:var(--wn)}.fil.cr{background:var(--cr)}.fil.ok{background:var(--ok)}",
    ".stg-bar{display:flex;height:9px;border-radius:999px;overflow:hidden;background:var(--bg);border:1px solid var(--bd)}",
    ".stg-leg{display:flex;flex-wrap:wrap;gap:6px;font:11px/1.2 ui-monospace,monospace;color:var(--mu)}",
    ".dot{display:inline-block;width:7px;height:7px;border-radius:999px;margin-right:3px}",
    ".box{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:6px 8px;",
    "font:11px/1.4 ui-monospace,monospace;word-break:break-word}",
    ".box b{color:var(--ac);margin-right:6px}.bgs{display:flex;flex-wrap:wrap;gap:4px}",
    ".ctrl{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-bottom:12px;padding:8px 12px;",
    "background:var(--card);border:1px solid var(--bd);border-radius:10px;font:12px/1.2 ui-monospace,monospace}",
    ".ctrl input{width:76px;padding:5px 7px;border-radius:6px;border:1px solid var(--bd);background:var(--pan);color:var(--tx);font:inherit}",
    ".btn{padding:5px 9px;border-radius:6px;border:1px solid var(--bd);background:var(--pan);color:var(--tx);font:600 11px/1.2 ui-monospace,monospace;cursor:pointer}",
    ".btn:hover{border-color:var(--ac)}.btn.go{background:#1f6feb;border-color:#388bfd;color:#fff}",
    ".spkg{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}",
    ".spk{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:4px 6px}",
    ".sh{display:flex;justify-content:space-between;font:600 10px/1.1 ui-monospace,monospace;color:var(--mu);margin-bottom:2px}",
    ".spks{display:block;width:100%;height:26px}",
    "a.ch{text-decoration:none}",
    ".empty{padding:28px;text-align:center;color:var(--mu);border:1px dashed var(--bd);border-radius:10px}",
    "</style></head><body><div class=\"top\"><div class=\"ttl\">FLEET LIVE</div>",
    "<div class=\"chips\"><span class=\"chips\" id=\"sum\"><span class=\"ch\" id=\"conn\">WAIT</span></span>",
    "<a class=\"ch\" id=\"anom\" href=\"/api/anomalies\" target=\"_blank\" rel=\"noopener\">ANOM:0</a>",
    "<a class=\"ch ac\" href=\"/api/export/md\" download=\"fleet.md\">MD</a>",
    "<a class=\"ch ac\" href=\"/api/export/csv\" download=\"fleet.csv\">CSV</a>",
    "<a class=\"ch ac\" href=\"/api/export/report.html\" target=\"_blank\" rel=\"noopener\">REPORT</a>",
    "<a class=\"ch ac\" href=\"/metrics\" target=\"_blank\" rel=\"noopener\">METRICS</a></div></div>",
    "<div class=\"ctrl\" id=\"pctrl\"><span>PARAM ID</span><input id=\"pid\" type=\"number\" inputmode=\"numeric\" value=\"0\" aria-label=\"Param ID\">",
    "<span>VAL</span><input id=\"pval\" type=\"number\" inputmode=\"numeric\" value=\"0\" aria-label=\"Param Value\">",
    "<button class=\"btn\" data-d=\"-10\">-10</button><button class=\"btn\" data-d=\"-1\">-1</button>",
    "<button class=\"btn\" data-set=\"0\">0</button><button class=\"btn\" data-d=\"1\">+1</button>",
    "<button class=\"btn\" data-d=\"10\">+10</button><button class=\"btn go\" id=\"psend\">SET</button>",
    "<span class=\"ch\" id=\"pack\">READY</span></div>",
    "<div class=\"grid\" id=\"grid\"><div class=\"empty\">Waiting for SSE telemetry...</div></div>",
    "<script>(function(){const EP=",
);

const LIVE_APP_SUFFIX: &str = concat!(
    ";const SC=[\"#58a6ff\",\"#3fb950\",\"#d29922\",\"#a371f7\",\"#39c5cf\",\"#f778ba\"];",
    "const $=id=>document.getElementById(id);",
    "const el=(t,c,txt)=>{const n=document.createElement(t);if(c)n.className=c;if(txt!==undefined)n.textContent=txt;return n;};",
    "const ms=u=>(u/1000).toFixed(1)+'ms';",
    "function setConn(txt,cls){const c=$('conn');if(!c)return;c.textContent=txt;c.className='ch '+cls;}",
    "function barRow(lbl,pct,val,cls){const r=el('div','row');r.appendChild(el('span','rl',lbl));",
    "const t=el('div','trk'),f=el('div','fil '+(cls||''));f.style.width=Math.max(0,Math.min(100,pct))+'%';",
    "t.appendChild(f);r.appendChild(t);r.appendChild(el('span','rv',val));return r;}",
    "function sparkCard(lbl,arr,col,fmt){const d=el('div','spk'),h=el('div','sh');",
    "h.appendChild(el('span','',lbl));h.appendChild(el('span','',arr.length?fmt(arr[arr.length-1]):'-'));d.appendChild(h);",
    "const ns=['http:','','www.w3.org','2000','svg'].join('/'),svg=document.createElementNS(ns,'svg');",
    "svg.setAttribute('class','spks');svg.setAttribute('viewBox','0 0 120 26');svg.setAttribute('preserveAspectRatio','none');",
    "if(arr.length){let lo=arr[0],hi=arr[0];for(let i=1;i<arr.length;i++){if(arr[i]<lo)lo=arr[i];if(arr[i]>hi)hi=arr[i];}",
    "const sp=Math.max(1e-6,hi-lo),n=arr.length,pts=[];",
    "for(let i=0;i<n;i++){const x=n===1?60:(i*116)/(n-1)+2,y=23-((arr[i]-lo)/sp)*20;pts.push(x.toFixed(1)+','+y.toFixed(1));}",
    "const pl=document.createElementNS(ns,'polyline');pl.setAttribute('fill','none');pl.setAttribute('stroke',col);",
    "pl.setAttribute('stroke-width','1.6');pl.setAttribute('points',pts.join(' '));svg.appendChild(pl);}",
    "d.appendChild(svg);return d;}",
    "function lvlCls(l){return l==='CRIT'?'cr':l==='WARN'?'wn':'ok';}",
    "function render(d){const s=d.summary||{},sum=$('sum');const conn=$('conn');sum.textContent='';sum.appendChild(conn);",
    "[['TOT',s.total||0,'ac'],['ON',s.online||0,'ok'],['STALE',s.stale||0,s.stale?'cr':''],",
    "['OK',s.healthy||0,'ok'],['WARN',s.warn||0,s.warn?'wn':''],['CRIT',s.crit||0,s.crit?'cr':'']].forEach(x=>sum.appendChild(el('span','ch '+x[2],x[0]+':'+x[1])));",
    "const g=$('grid');g.textContent='';const bs=d.boards||[];",
    "if(!bs.length){g.appendChild(el('div','empty','No boards reporting'));return;}",
    "bs.forEach(b=>{const c=el('div','card'),hd=el('div','hd');",
    "hd.appendChild(el('div','bid',b.id));const st=el('div','chips');",
    "st.appendChild(el('span','ch '+(b.status==='ONLINE'?'ok':'cr'),b.status));",
    "if(b.alert)st.appendChild(el('span','ch '+lvlCls(b.alert.level),b.alert.level));",
    "if(b.stream)st.appendChild(el('span','ch',b.stream.width+'x'+b.stream.height+' '+b.stream.fourcc));",
    "hd.appendChild(st);c.appendChild(hd);",
    "if(b.alert&&b.alert.badges&&b.alert.badges.length){const bg=el('div','bgs');",
    "b.alert.badges.forEach(x=>bg.appendChild(el('span','ch '+lvlCls(x.severity),x.rule+': '+x.detail)));c.appendChild(bg);}",
    "const kp=el('div','kpis');",
    "[['FPS',b.fps==null?'-':b.fps.toFixed(1)],['CPU',b.cpu_pct==null?'-':b.cpu_pct.toFixed(1)+'%'],",
    "['TEMP',b.temp_c==null?'-':b.temp_c.toFixed(1)+'C']].forEach(k=>{const x=el('div','kpi');x.appendChild(el('div','kl',k[0]));x.appendChild(el('div','kv',k[1]));kp.appendChild(x);});c.appendChild(kp);",
    "if(b.sram_kb&&b.sram_kb.total)c.appendChild(barRow('SRAM',(100*b.sram_kb.used)/b.sram_kb.total,b.sram_kb.used+'/'+b.sram_kb.total+'K',''));",
    "if(b.psram_kb&&b.psram_kb.total)c.appendChild(barRow('PSRAM',(100*b.psram_kb.used)/b.psram_kb.total,b.psram_kb.used+'/'+b.psram_kb.total+'K',''));",
    "if(b.latency_us){const l=b.latency_us,mx=Math.max(1,l.max||1);",
    "[['AVG',l.avg,'ok'],['P50',l.p50,''],['P90',l.p90,''],['P99',l.p99,'wn'],['MAX',l.max,'cr']].forEach(k=>c.appendChild(barRow(k[0],(100*k[1])/mx,ms(k[1]),k[2])));}",
    "if(b.history&&b.history.fps&&b.history.fps.length){const sg=el('div','spkg');",
    "sg.appendChild(sparkCard('FPS',b.history.fps,'#3fb950',v=>v.toFixed(1)));",
    "sg.appendChild(sparkCard('AVG',b.history.avg_us||[],'#58a6ff',ms));",
    "sg.appendChild(sparkCard('P99',b.history.p99_us||[],'#d29922',ms));c.appendChild(sg);}",
    "if(b.stages&&b.stages.items&&b.stages.items.length){const bx=el('div','box'),bar=el('div','stg-bar'),leg=el('div','stg-leg');",
    "bx.appendChild(el('b','', 'STAGES '+ms(b.stages.total_us)));",
    "b.stages.items.forEach((it,i)=>{const col=SC[i%SC.length],seg=el('div','');seg.style.width=(it.share_permille/10)+'%';seg.style.background=col;bar.appendChild(seg);",
    "const sp=el('span','');const dt=el('span','dot');dt.style.background=col;sp.appendChild(dt);sp.appendChild(document.createTextNode(it.name+':'+ms(it.us)));leg.appendChild(sp);});",
    "bx.appendChild(bar);bx.appendChild(leg);c.appendChild(bx);}",
    "if(b.pose){const p=b.pose,bx=el('div','box');bx.appendChild(el('b','','POSE'));",
    "bx.appendChild(document.createTextNode('#'+p.tag_id+'('+p.tag_count+'T) '+p.status+' T:('+p.tx_mm+','+p.ty_mm+','+p.tz_mm+')mm R:'+p.range_mm+'mm E:'+(p.reproj_err_x100/100).toFixed(2)+'px '+p.solve_us+'us'));c.appendChild(bx);}",
    "if(b.display){const dp=b.display,bx=el('div','box');bx.appendChild(el('b','','DISP'));",
    "let t=dp.panel_w+'x'+dp.panel_h+'@'+(dp.refresh_hz_x10/10).toFixed(1)+'Hz BL:'+(dp.backlight_permille/10).toFixed(1)+'% D:'+ms(dp.draw_us)+' C:'+ms(dp.commit_us)+' V:'+ms(dp.vsync_wait_us)+' U:'+dp.underruns+'/'+dp.vsync_timeouts;",
    "if(dp.touch_active)t+=' T:('+dp.touch_x+','+dp.touch_y+')';bx.appendChild(document.createTextNode(t));c.appendChild(bx);}",
    "if(b.flow){const fl=b.flow,bx=el('div','box');bx.appendChild(el('b','','FLOW'));",
    "bx.appendChild(document.createTextNode('C:'+fl.corners+' T:'+fl.tracks_ok+' I:'+fl.inliers+' B:'+fl.blobs+' V:('+(fl.ego_dx_q4/16).toFixed(1)+','+(fl.ego_dy_q4/16).toFixed(1)+')px MAD:'+(fl.mad_q4/16).toFixed(1)+'px'));c.appendChild(bx);}",
    "g.appendChild(c);});}",
    "const es=new EventSource(EP);es.onopen=()=>setConn('LIVE','ok');es.onerror=()=>setConn('RETRY','wn');",
    "function pollAnom(){if(typeof fetch==='undefined')return;fetch('/api/anomalies').then(r=>r.ok?r.json():null).then(a=>{const n=$('anom');if(!n||!a)return;n.textContent='ANOM:'+(a.total||0);n.className='ch '+(a.crit?'cr':a.warn?'wn':'ok');}).catch(()=>{});}",
    "const onMsg=e=>{try{render(JSON.parse(e.data));setConn('LIVE','ok');pollAnom();}catch(_){}};",
    "es.addEventListener('fleet_status',onMsg);es.onmessage=onMsg;pollAnom();",
    "const pack=$('pack'),pid=$('pid'),pval=$('pval');",
    "const setAck=(t,c)=>{if(!pack)return;pack.textContent=t;pack.className='ch '+c;};",
    "function sendParam(){if(!pid||!pval)return;const id=parseInt(pid.value,10),val=parseInt(pval.value,10);",
    "if(!Number.isInteger(id)||id<0||id>65535||!Number.isInteger(val)){setAck('INVALID','cr');return;}",
    "setAck('SEND...','ac');fetch('/api/param?id='+encodeURIComponent(id)+'&val='+encodeURIComponent(val),{method:'POST'})",
    ".then(r=>r.json().then(j=>({ok:r.ok,st:r.status,j})).catch(()=>({ok:false,st:r.status,j:null})))",
    ".then(x=>{if(x.j&&x.j.ok)setAck('OK #'+x.j.id+'='+x.j.val,'ok');else if(x.j)setAck('ERR '+x.j.error,'wn');else setAck('HTTP '+x.st,'cr');})",
    ".catch(()=>setAck('NET ERR','cr'));}",
    "if($('psend'))$('psend').addEventListener('click',sendParam);",
    "if($('pctrl'))$('pctrl').addEventListener('click',e=>{const b=e.target;if(!b||!b.dataset||!pval)return;",
    "if(b.dataset.d!==undefined){pval.value=(parseInt(pval.value,10)||0)+parseInt(b.dataset.d,10);sendParam();}",
    "else if(b.dataset.set!==undefined){pval.value=b.dataset.set;sendParam();}});",
    "})();</script></body></html>",
);

/// Serializes a compact, single-line RFC 8259 live status snapshot for web dashboards and
/// embedded status pages (strictly exposing `AVG / P50 / P90 / P99 / MAX` latency, never `min`).
pub(crate) fn to_web_status_json(
    fleet: &FleetTelemetry,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    let summary = compute_board_count_summary(fleet, now_ms, stale_after_ms, thresholds);
    let evaluator = thresholds.copied().map(FleetAlertEvaluator::new);

    let mut out = String::with_capacity(256 + fleet.len() * 384);
    let _ = write!(
        out,
        "{{\"schema_version\":1,\"now_ms\":{now_ms},\"stale_after_ms\":{stale_after_ms},\"summary\":{},\"boards\":[",
        summary.to_json()
    );

    for (idx, (id, rec)) in fleet.devices().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_board_status(
            &mut out,
            id,
            rec,
            now_ms,
            stale_after_ms,
            evaluator.as_ref(),
        );
    }

    out.push_str("]}");
    out
}

/// Serializes one RFC 8895 / WHATWG Server-Sent Events (SSE) frame using [`DEFAULT_SSE_EVENT`]
/// and [`DEFAULT_SSE_RETRY_MS`], terminated by `\n\n`.
pub(crate) fn to_sse_frame(
    fleet: &FleetTelemetry,
    event_id: u64,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    to_sse_frame_named(
        fleet,
        DEFAULT_SSE_EVENT,
        event_id,
        Some(DEFAULT_SSE_RETRY_MS),
        now_ms,
        stale_after_ms,
        thresholds,
    )
}

/// Serializes one SSE frame with an explicit `event:` name (sanitized against CR/LF injection)
/// and optional `retry:` hint, terminated by `\n\n`.
pub(crate) fn to_sse_frame_named(
    fleet: &FleetTelemetry,
    event: &str,
    event_id: u64,
    retry_ms: Option<u32>,
    now_ms: u64,
    stale_after_ms: u64,
    thresholds: Option<&AlertThresholds>,
) -> String {
    let payload = to_web_status_json(fleet, now_ms, stale_after_ms, thresholds);
    let mut clean_event = String::with_capacity(event.len());
    for ch in event.chars() {
        if ch != '\r' && ch != '\n' {
            clean_event.push(ch);
        }
    }
    let event_name = if clean_event.is_empty() {
        DEFAULT_SSE_EVENT
    } else {
        clean_event.as_str()
    };

    let mut out = String::with_capacity(payload.len() + 64);
    let _ = writeln!(out, "id: {event_id}");
    let _ = writeln!(out, "event: {event_name}");
    if let Some(ms) = retry_ms {
        let _ = writeln!(out, "retry: {ms}");
    }
    out.push_str("data: ");
    out.push_str(&payload);
    out.push_str("\n\n");
    out
}

fn write_board_status(
    out: &mut String,
    id: &str,
    rec: &DeviceRecord,
    now_ms: u64,
    stale_after_ms: u64,
    evaluator: Option<&FleetAlertEvaluator>,
) {
    let stale = rec.is_stale(now_ms, stale_after_ms);
    let status = if stale { "STALE" } else { "ONLINE" };
    let age_ms = rec.age_ms(now_ms);

    out.push_str("{\"id\":");
    write_json_str(out, id);
    let _ = write!(
        out,
        ",\"status\":\"{status}\",\"age_ms\":{age_ms},\"alert\":"
    );
    write_alert_badges(out, rec, now_ms, stale, evaluator);

    // FPS & AVG/P50/P90/P99/MAX latency (strictly no min).
    match rec.device_stats {
        Some(s) => {
            out.push_str(",\"fps\":");
            write_tenths(out, s.fps_x10);
            let _ = write!(
                out,
                ",\"latency_us\":{{\"avg\":{},\"p50\":{},\"p90\":{},\"p99\":{},\"max\":{}}}",
                s.avg_us, s.p50_us, s.p90_us, s.p99_us, s.max_us
            );
        }
        None => out.push_str(",\"fps\":null,\"latency_us\":null"),
    }

    // CPU%.
    out.push_str(",\"cpu_pct\":");
    match rec.cpu_load_permille() {
        Some(v) => write_tenths(out, u32::from(v)),
        None => out.push_str("null"),
    }

    // Chip temperature in °C.
    out.push_str(",\"temp_c\":");
    match rec
        .system_metrics
        .and_then(|s| s.chip_temp_c_x10())
        .or_else(|| rec.device_stats.and_then(|s| s.temp_c_x10()))
    {
        Some(t) => write_signed_tenths(out, i32::from(t)),
        None => out.push_str("null"),
    }

    // SRAM & PSRAM (KiB).
    match rec.system_metrics {
        Some(s) if s.sram_total_kb > 0 || s.sram_used_kb > 0 => {
            let _ = write!(
                out,
                ",\"sram_kb\":{{\"used\":{},\"total\":{}}}",
                s.sram_used_kb, s.sram_total_kb
            );
        }
        _ => out.push_str(",\"sram_kb\":null"),
    }
    match rec.system_metrics {
        Some(s) if s.psram_total_kb > 0 || s.psram_used_kb > 0 => {
            let _ = write!(
                out,
                ",\"psram_kb\":{{\"used\":{},\"total\":{}}}",
                s.psram_used_kb, s.psram_total_kb
            );
        }
        _ => out.push_str(",\"psram_kb\":null"),
    }

    // Stream metadata.
    out.push_str(",\"stream\":");
    match rec.stream_info {
        Some(st) => write_stream(out, &st),
        None => out.push_str("null"),
    }

    // Per-stage breakdown.
    out.push_str(",\"stages\":");
    match rec.stage_timeline {
        Some(tl) if !tl.is_empty() => write_stages(out, &tl),
        _ => out.push_str("null"),
    }

    // 6-DOF pose.
    out.push_str(",\"pose\":");
    match rec.pose_metrics {
        Some(p) => write_pose(out, &p),
        None => out.push_str("null"),
    }

    // Optical flow / corner tracking.
    out.push_str(",\"flow\":");
    match rec.flow_metrics {
        Some(f) => write_flow(out, &f),
        None => out.push_str("null"),
    }

    // Display panel / VSYNC / touch.
    out.push_str(",\"display\":");
    match rec.display_metrics {
        Some(d) => write_display(out, &d),
        None => out.push_str("null"),
    }

    // Stereo disparity / depth / LRC.
    out.push_str(",\"stereo\":");
    match rec.stereo_metrics {
        Some(s) => write_stereo(out, &s),
        None => out.push_str("null"),
    }

    // Color-target segmentation / morph / blob detection.
    out.push_str(",\"color_blob\":");
    match rec.color_blob_metrics {
        Some(b) => write_color_blob(out, &b),
        None => out.push_str("null"),
    }

    // 2D similarity visual odometry.
    out.push_str(",\"vo\":");
    match rec.vo_metrics {
        Some(v) => write_vo(out, &v),
        None => out.push_str("null"),
    }

    // Single-pass camera 3A statistics.
    out.push_str(",\"camera_3a\":");
    match rec.camera_3a_metrics {
        Some(c) => write_camera_3a(out, &c),
        None => out.push_str("null"),
    }

    // Multi-tag 6-DOF field-frame pose.
    out.push_str(",\"multi_tag_pose\":");
    match rec.multi_tag_pose_metrics {
        Some(m) => write_multi_tag_pose(out, &m),
        None => out.push_str("null"),
    }

    // Bounded history ring (last TELEMETRY_HISTORY_CAP samples: FPS, AVG, P99; strictly no min).
    out.push_str(",\"history\":");
    write_history(out, rec);

    out.push('}');
}

fn write_alert_badges(
    out: &mut String,
    rec: &DeviceRecord,
    now_ms: u64,
    stale: bool,
    evaluator: Option<&FleetAlertEvaluator>,
) {
    if let Some(eval) = evaluator {
        let health = eval.evaluate_device(rec, now_ms);
        let _ = write!(
            out,
            "{{\"level\":\"{}\",\"count\":{},\"badges\":[",
            health.severity.as_str(),
            health.violations.len()
        );
        for (idx, v) in health.violations.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"rule\":\"{}\",\"severity\":\"{}\",\"detail\":",
                v.rule.as_str(),
                v.severity.as_str()
            );
            write_json_str(out, &v.detail);
            out.push('}');
        }
        out.push_str("]}");
        return;
    }

    // Default lightweight alert badges matching compute_board_count_summary when thresholds=None.
    let mut badges: Vec<(&'static str, AlertSeverity, &'static str)> = Vec::new();
    let mut level = AlertSeverity::Healthy;
    if stale {
        level = AlertSeverity::Crit;
        badges.push(("stale_device", AlertSeverity::Crit, "telemetry stale"));
    }
    if rec.fault_total > 0 {
        if level < AlertSeverity::Warn {
            level = AlertSeverity::Warn;
        }
        badges.push(("faults", AlertSeverity::Warn, "device faults recorded"));
    }
    if rec.budget.as_ref().is_some_and(|b| b.overruns > 0) {
        if level < AlertSeverity::Warn {
            level = AlertSeverity::Warn;
        }
        badges.push(("overruns", AlertSeverity::Warn, "frame budget overruns"));
    }

    let _ = write!(
        out,
        "{{\"level\":\"{}\",\"count\":{},\"badges\":[",
        level.as_str(),
        badges.len()
    );
    for (idx, (rule, sev, detail)) in badges.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"rule\":\"{rule}\",\"severity\":\"{}\",\"detail\":\"{detail}\"}}",
            sev.as_str()
        );
    }
    out.push_str("]}");
}

fn write_stream(out: &mut String, st: &StreamInfo) {
    let mut fourcc_len = 4;
    while fourcc_len > 0 && st.fourcc[fourcc_len - 1] == b' ' {
        fourcc_len -= 1;
    }
    let mut fourcc = String::with_capacity(fourcc_len);
    for &b in &st.fourcc[..fourcc_len] {
        fourcc.push(if (0x20..=0x7e).contains(&b) {
            b as char
        } else {
            '?'
        });
    }
    let _ = write!(
        out,
        "{{\"width\":{},\"height\":{},\"fourcc\":",
        st.width, st.height
    );
    write_json_str(out, &fourcc);
    out.push('}');
}

fn write_stages(out: &mut String, tl: &StageTimeline) {
    let _ = write!(out, "{{\"total_us\":{},\"items\":[", tl.total_us());
    for i in 0..tl.len() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":\"{}\",\"us\":{},\"share_permille\":{}}}",
            tl.stage_ids[i].as_str(),
            tl.stage_us[i],
            tl.share_permille(i)
        );
    }
    out.push_str("]}");
}

fn write_pose(out: &mut String, p: &PoseMetrics) {
    let _ = write!(
        out,
        "{{\"tag_id\":{},\"tag_count\":{},\"status\":\"{}\",\"locked\":{},\"tx_mm\":{},\"ty_mm\":{},\"tz_mm\":{},\"range_mm\":{},\"roll_cdeg\":{},\"pitch_cdeg\":{},\"yaw_cdeg\":{},\"reproj_err_x100\":{},\"solve_us\":{}}}",
        p.tag_id,
        p.tag_count,
        p.status_str(),
        p.is_locked(),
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

fn write_flow(out: &mut String, f: &FlowMetrics) {
    let _ = write!(
        out,
        "{{\"corners\":{},\"tracks_ok\":{},\"inliers\":{},\"blobs\":{},\"ego_dx_q4\":{},\"ego_dy_q4\":{},\"mad_q4\":{},\"detect_us\":{},\"track_us\":{},\"flags\":{}}}",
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

fn write_display(out: &mut String, d: &DisplayMetrics) {
    let _ = write!(
        out,
        "{{\"panel_w\":{},\"panel_h\":{},\"refresh_hz_x10\":{},\"backlight_permille\":{},\"draw_us\":{},\"commit_us\":{},\"vsync_wait_us\":{},\"underruns\":{},\"vsync_timeouts\":{},\"touch_x\":{},\"touch_y\":{},\"flags\":{},\"touch_active\":{},\"triple_buf\":{},\"vsync_locked\":{}}}",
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
        d.flags,
        d.is_touch_active(),
        d.is_triple_buf(),
        d.is_vsync_locked()
    );
}

fn write_stereo(out: &mut String, s: &StereoMetrics) {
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

fn write_color_blob(out: &mut String, c: &ColorBlobMetrics) {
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

fn write_vo(out: &mut String, v: &VisualOdometryMetrics) {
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

fn write_camera_3a(out: &mut String, c: &Camera3aMetrics) {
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

fn write_multi_tag_pose(out: &mut String, m: &MultiTagPoseMetrics) {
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

fn write_history(out: &mut String, rec: &DeviceRecord) {
    out.push_str("{\"fps\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_tenths(out, sample.fps_x10);
    }
    out.push_str("],\"avg_us\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", sample.avg_us);
    }
    out.push_str("],\"p99_us\":[");
    for (i, sample) in rec.history.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", sample.p99_us);
    }
    out.push_str("]}");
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
