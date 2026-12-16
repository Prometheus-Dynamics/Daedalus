//! Fail-closed static web-bundle asset exporter (`index.html` + `app.css` + `app.js`, `< 16 KiB`
//! total) ready to pack directly into an embedded MCU flash partition and serve alongside
//! [`crate::chip::web_frame`] (`GET /`, `GET /api/status`, `GET /events`, `GET /assets/<path>`).

use alloc::string::String;
use core::fmt::Write as _;
use std::path::{Path, PathBuf};

use crate::fleet_capture_dir::{ProofArtifactFile, ensure_safe_output_dir, write_checked_artifact};
use crate::fleet_log::FleetLogError;

/// Maximum byte size budget for [`render_live_web_app_html`] so it fits easily inside embedded
/// MCU flash web bundles.
pub const MAX_LIVE_WEB_APP_BYTES: usize = 16_384;

/// Static HTML entry-point filename inside the exported web bundle directory.
pub const WEB_BUNDLE_INDEX_HTML: &str = "index.html";
/// Static stylesheet filename inside the exported web bundle directory.
pub const WEB_BUNDLE_APP_CSS: &str = "app.css";
/// Static vanilla-JS application filename inside the exported web bundle directory.
pub const WEB_BUNDLE_APP_JS: &str = "app.js";
/// Combined size ceiling (`16 KiB`) for `index.html + app.css + app.js`.
pub const MAX_WEB_BUNDLE_BYTES: usize = 16_384;

/// Summary of static web-bundle files written by [`write_web_bundle_assets`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebBundleAssetsReport {
    pub out_dir: PathBuf,
    pub index_html: ProofArtifactFile,
    pub app_css: ProofArtifactFile,
    pub app_js: ProofArtifactFile,
}

impl WebBundleAssetsReport {
    /// Combined uncompressed byte size across `index.html`, `app.css`, and `app.js`.
    pub fn total_bytes(&self) -> usize {
        self.index_html.bytes + self.app_css.bytes + self.app_js.bytes
    }
}

/// Exports a deterministic, zero-CDN, `< 16 KiB` static web-bundle directory (`index.html`,
/// `app.css`, `app.js`) configured for `/events` (SSE) and `/api/status` (JSON), rejecting
/// symlinked or path-traversing output paths.
pub fn write_web_bundle_assets<P: AsRef<Path>>(
    out_dir: P,
) -> Result<WebBundleAssetsReport, FleetLogError> {
    write_web_bundle_assets_with_endpoints(out_dir, "/events", "/api/status")
}

/// Exports a deterministic static web-bundle directory (`index.html`, `app.css`, `app.js`) with
/// explicit SSE and JSON status endpoints, rejecting symlinked or path-traversing output paths.
pub fn write_web_bundle_assets_with_endpoints<P: AsRef<Path>>(
    out_dir: P,
    sse_endpoint: &str,
    status_endpoint: &str,
) -> Result<WebBundleAssetsReport, FleetLogError> {
    let out_dir = out_dir.as_ref();
    ensure_safe_output_dir(out_dir)?;

    let sse = if sse_endpoint.is_empty() {
        "/events"
    } else {
        sse_endpoint
    };
    let status = if status_endpoint.is_empty() {
        "/api/status"
    } else {
        status_endpoint
    };

    let html = render_index_html(sse, status);
    let index_html = write_checked_artifact(out_dir, WEB_BUNDLE_INDEX_HTML, html.as_bytes())?;
    let app_css = write_checked_artifact(out_dir, WEB_BUNDLE_APP_CSS, APP_CSS.as_bytes())?;
    let app_js = write_checked_artifact(out_dir, WEB_BUNDLE_APP_JS, APP_JS.as_bytes())?;

    Ok(WebBundleAssetsReport {
        out_dir: out_dir.to_path_buf(),
        index_html,
        app_css,
        app_js,
    })
}

fn render_index_html(sse_endpoint: &str, status_endpoint: &str) -> String {
    let mut out = String::with_capacity(512 + sse_endpoint.len() + status_endpoint.len());
    out.push_str(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <title>Device & Fleet Live Status</title>\
         <link rel=\"stylesheet\" href=\"/assets/app.css\">\
         <script defer src=\"/assets/app.js\"></script></head><body data-sse=\"",
    );
    write_html_attr(&mut out, sse_endpoint);
    out.push_str("\" data-status=\"");
    write_html_attr(&mut out, status_endpoint);
    out.push_str(
        "\"><div class=\"top\"><div class=\"ttl\">FLEET LIVE</div>\
         <div class=\"chips\"><span class=\"chips\" id=\"sum\"><span class=\"ch\" id=\"conn\">WAIT</span></span>\
         <a class=\"ch\" id=\"anom\" href=\"/api/anomalies\" target=\"_blank\" rel=\"noopener\">ANOM:0</a>\
         <button class=\"ch\" id=\"diffb\" type=\"button\">DIFF:OFF</button>\
         <a class=\"ch ac\" href=\"/api/export/md\" download=\"fleet.md\">MD</a>\
         <a class=\"ch ac\" href=\"/api/export/csv\" download=\"fleet.csv\">CSV</a>\
         <a class=\"ch ac\" href=\"/api/export/report.html\" target=\"_blank\" rel=\"noopener\">REPORT</a>\
         <a class=\"ch ac\" href=\"/metrics\" target=\"_blank\" rel=\"noopener\">METRICS</a></div></div>\
         <div class=\"ctrl\" id=\"pctrl\"><span>PARAM ID</span>\
         <input id=\"pid\" type=\"number\" inputmode=\"numeric\" value=\"0\" aria-label=\"Param ID\">\
         <span>VAL</span><input id=\"pval\" type=\"number\" inputmode=\"numeric\" value=\"0\" aria-label=\"Param Value\">\
         <button class=\"btn\" data-d=\"-10\">-10</button><button class=\"btn\" data-d=\"-1\">-1</button>\
         <button class=\"btn\" data-set=\"0\">0</button><button class=\"btn\" data-d=\"1\">+1</button>\
         <button class=\"btn\" data-d=\"10\">+10</button><button class=\"btn go\" id=\"psend\">SET</button>\
         <span class=\"ch\" id=\"pack\">READY</span></div>\
         <div class=\"diff\" id=\"diffd\" hidden></div>\
         <div class=\"grid\" id=\"grid\"><div class=\"empty\">Connecting to live telemetry...</div></div>\
         </body></html>\n",
    );
    out
}

fn write_html_attr(out: &mut String, text: &str) {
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

const APP_CSS: &str = concat!(
    ":root{--bg:#0d1117;--card:#161b22;--pan:#0f141b;--bd:#30363d;--tx:#e6edf3;--mu:#8b949e;",
    "--ac:#58a6ff;--ok:#3fb950;--wn:#d29922;--cr:#f85149}\n",
    "*{box-sizing:border-box}body{margin:0;padding:14px;background:var(--bg);color:var(--tx);",
    "font:13px/1.4 ui-sans-serif,system-ui,sans-serif}\n",
    ".top{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;",
    "margin-bottom:14px;padding:10px 14px;background:var(--card);border:1px solid var(--bd);border-radius:10px}\n",
    ".ttl{font:700 15px/1.2 ui-monospace,monospace}.chips{display:flex;flex-wrap:wrap;gap:6px}\n",
    ".ch{padding:3px 8px;border-radius:999px;font:600 11px/1.2 ui-monospace,monospace;",
    "background:var(--pan);border:1px solid var(--bd);color:var(--mu)}\n",
    ".ok{color:var(--ok);border-color:#238636}.wn{color:var(--wn);border-color:#9e6a03}",
    ".cr{color:var(--cr);border-color:#da3633}.ac{color:var(--ac);border-color:#1f6feb}\n",
    ".grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:12px}\n",
    ".card{background:var(--card);border:1px solid var(--bd);border-radius:10px;padding:12px;",
    "display:flex;flex-direction:column;gap:8px}\n",
    ".hd{display:flex;justify-content:space-between;align-items:center;gap:8px}",
    ".bid{font:700 14px/1.2 ui-monospace,monospace;word-break:break-all}\n",
    ".kpis{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}",
    ".kpi{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:6px 8px}\n",
    ".kl{font:600 10px/1.1 ui-monospace,monospace;color:var(--mu)}.kv{font:700 14px/1.3 ui-monospace,monospace}\n",
    ".row{display:flex;align-items:center;gap:6px;font:11px/1.3 ui-monospace,monospace}",
    ".rl{width:44px;color:var(--mu)}.rv{width:68px;text-align:right}\n",
    ".trk{flex:1;height:7px;background:var(--bg);border:1px solid var(--bd);border-radius:999px;overflow:hidden}",
    ".fil{height:100%;background:var(--ac)}.fil.wn{background:var(--wn)}.fil.cr{background:var(--cr)}.fil.ok{background:var(--ok)}\n",
    ".stg-bar{display:flex;height:9px;border-radius:999px;overflow:hidden;background:var(--bg);border:1px solid var(--bd)}\n",
    ".stg-leg{display:flex;flex-wrap:wrap;gap:6px;font:11px/1.2 ui-monospace,monospace;color:var(--mu)}",
    ".dot{display:inline-block;width:7px;height:7px;border-radius:999px;margin-right:3px}\n",
    ".box{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:6px 8px;",
    "font:11px/1.4 ui-monospace,monospace;word-break:break-word}.box b{color:var(--ac);margin-right:6px}\n",
    ".bgs{display:flex;flex-wrap:wrap;gap:4px}a.ch{text-decoration:none}button.ch{cursor:pointer}\n",
    ".diff{margin-bottom:12px;padding:8px 12px;background:var(--card);border:1px solid var(--bd);border-radius:10px;font:11px/1.4 ui-monospace,monospace}\n",
    ".diff[hidden]{display:none}.dh{display:flex;justify-content:space-between;align-items:center;margin-bottom:4px}",
    ".dr{display:flex;flex-wrap:wrap;align-items:center;gap:8px;padding:3px 0;border-top:1px solid var(--bd)}\n",
    ".ctrl{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-bottom:12px;padding:8px 12px;",
    "background:var(--card);border:1px solid var(--bd);border-radius:10px;font:12px/1.2 ui-monospace,monospace}\n",
    ".ctrl input{width:76px;padding:5px 7px;border-radius:6px;border:1px solid var(--bd);background:var(--pan);color:var(--tx);font:inherit}\n",
    ".btn{padding:5px 9px;border-radius:6px;border:1px solid var(--bd);background:var(--pan);color:var(--tx);font:600 11px/1.2 ui-monospace,monospace;cursor:pointer}\n",
    ".btn:hover{border-color:var(--ac)}.btn.go{background:#1f6feb;border-color:#388bfd;color:#fff}\n",
    ".spkg{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}",
    ".spk{background:var(--pan);border:1px solid var(--bd);border-radius:6px;padding:4px 6px}\n",
    ".sh{display:flex;justify-content:space-between;font:600 10px/1.1 ui-monospace,monospace;color:var(--mu);margin-bottom:2px}",
    ".spks{display:block;width:100%;height:26px}\n",
    ".empty{padding:28px;text-align:center;color:var(--mu);border:1px dashed var(--bd);border-radius:10px}\n",
);

const APP_JS: &str = concat!(
    "(function(){'use strict';\n",
    "const SC=['#58a6ff','#3fb950','#d29922','#a371f7','#39c5cf','#f778ba'];\n",
    "const $=id=>document.getElementById(id);\n",
    "const el=(t,c,txt)=>{const n=document.createElement(t);if(c)n.className=c;if(txt!==undefined)n.textContent=txt;return n;};\n",
    "const ms=u=>(u/1000).toFixed(1)+'ms';\n",
    "const lvlCls=l=>l==='CRIT'?'cr':l==='WARN'?'wn':'ok';\n",
    "function setConn(txt,cls){const c=$('conn');if(!c)return;c.textContent=txt;c.className='ch '+cls;}\n",
    "function barRow(lbl,pct,val,cls){const r=el('div','row');r.appendChild(el('span','rl',lbl));",
    "const t=el('div','trk'),f=el('div','fil '+(cls||''));f.style.width=Math.max(0,Math.min(100,pct))+'%';",
    "t.appendChild(f);r.appendChild(t);r.appendChild(el('span','rv',val));return r;}\n",
    "function sparkCard(lbl,arr,col,fmt){const d=el('div','spk'),h=el('div','sh');",
    "h.appendChild(el('span','',lbl));h.appendChild(el('span','',arr.length?fmt(arr[arr.length-1]):'-'));d.appendChild(h);",
    "const ns=['http:','','www.w3.org','2000','svg'].join('/'),svg=document.createElementNS(ns,'svg');",
    "svg.setAttribute('class','spks');svg.setAttribute('viewBox','0 0 120 26');svg.setAttribute('preserveAspectRatio','none');",
    "if(arr.length){let lo=arr[0],hi=arr[0];for(let i=1;i<arr.length;i++){if(arr[i]<lo)lo=arr[i];if(arr[i]>hi)hi=arr[i];}",
    "const sp=Math.max(1e-6,hi-lo),n=arr.length,pts=[];",
    "for(let i=0;i<n;i++){const x=n===1?60:(i*116)/(n-1)+2,y=23-((arr[i]-lo)/sp)*20;pts.push(x.toFixed(1)+','+y.toFixed(1));}",
    "const pl=document.createElementNS(ns,'polyline');pl.setAttribute('fill','none');pl.setAttribute('stroke',col);",
    "pl.setAttribute('stroke-width','1.6');pl.setAttribute('points',pts.join(' '));svg.appendChild(pl);}",
    "d.appendChild(svg);return d;}\n",
    "function normalize(d){if(d&&Array.isArray(d.boards))return d;",
    "const sys=d&&d.system?d.system:null;let cpu=null;",
    "if(sys&&sys.core_permille&&sys.core_permille.length){let s=0;sys.core_permille.forEach(v=>{s+=v;});cpu=(s/sys.core_permille.length)/10;}",
    "const b={id:'local-device',status:'ONLINE',alert:{level:'HEALTHY',count:0,badges:[]},",
    "fps:d?d.fps:null,latency_us:d?d.latency_us:null,cpu_pct:cpu,",
    "temp_c:sys&&sys.chip_temp_c!=null?sys.chip_temp_c:(d?d.temp_c:null),",
    "sram_kb:sys?{used:sys.sram_used_kb,total:sys.sram_total_kb}:null,",
    "psram_kb:sys?{used:sys.psram_used_kb,total:sys.psram_total_kb}:null,",
    "camera:d?d.camera:null,vision:d?d.vision:null,display:d?d.display:null};",
    "return {summary:{total:1,online:1,stale:0,healthy:1,warn:0,crit:0},boards:[b]};}\n",
    "function render(raw){const d=normalize(raw),s=d.summary||{},sum=$('sum'),conn=$('conn');",
    "sum.textContent='';sum.appendChild(conn);",
    "[['TOT',s.total||0,'ac'],['ON',s.online||0,'ok'],['STALE',s.stale||0,s.stale?'cr':''],",
    "['OK',s.healthy||0,'ok'],['WARN',s.warn||0,s.warn?'wn':''],['CRIT',s.crit||0,s.crit?'cr':'']]",
    ".forEach(x=>sum.appendChild(el('span','ch '+x[2],x[0]+':'+x[1])));",
    "const g=$('grid');g.textContent='';const bs=d.boards||[];",
    "if(!bs.length){g.appendChild(el('div','empty','No boards reporting'));return;}",
    "bs.forEach(b=>{const c=el('div','card'),hd=el('div','hd');hd.appendChild(el('div','bid',b.id));",
    "const st=el('div','chips');st.appendChild(el('span','ch '+(b.status==='ONLINE'?'ok':'cr'),b.status));",
    "if(b.alert)st.appendChild(el('span','ch '+lvlCls(b.alert.level),b.alert.level));",
    "if(b.stream)st.appendChild(el('span','ch',b.stream.width+'x'+b.stream.height+' '+b.stream.fourcc));",
    "hd.appendChild(st);c.appendChild(hd);",
    "if(b.alert&&b.alert.badges&&b.alert.badges.length){const bg=el('div','bgs');",
    "b.alert.badges.forEach(x=>bg.appendChild(el('span','ch '+lvlCls(x.severity),x.rule+': '+x.detail)));c.appendChild(bg);}",
    "const kp=el('div','kpis');[['FPS',b.fps==null?'-':b.fps.toFixed(1)],['CPU',b.cpu_pct==null?'-':b.cpu_pct.toFixed(1)+'%'],",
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
    "bx.appendChild(el('b','','STAGES '+ms(b.stages.total_us)));",
    "b.stages.items.forEach((it,i)=>{const col=SC[i%SC.length],seg=el('div','');seg.style.width=(it.share_permille/10)+'%';seg.style.background=col;bar.appendChild(seg);",
    "const sp=el('span',''),dt=el('span','dot');dt.style.background=col;sp.appendChild(dt);sp.appendChild(document.createTextNode(it.name+':'+ms(it.us)));leg.appendChild(sp);});",
    "bx.appendChild(bar);bx.appendChild(leg);c.appendChild(bx);}",
    "if(b.pose){const p=b.pose,bx=el('div','box');bx.appendChild(el('b','','POSE'));",
    "bx.appendChild(document.createTextNode('#'+p.tag_id+'('+p.tag_count+'T) '+p.status+' T:('+p.tx_mm+','+p.ty_mm+','+p.tz_mm+')mm R:'+p.range_mm+'mm E:'+(p.reproj_err_x100/100).toFixed(2)+'px '+p.solve_us+'us'));c.appendChild(bx);}",
    "if(b.camera){const cm=b.camera,bx=el('div','box');bx.appendChild(el('b','','CAM'));",
    "bx.appendChild(document.createTextNode(cm.width+'x'+cm.height+'@'+cm.fps.toFixed(1)+'FPS EXP:'+ms(cm.exposure_us)+' Y:'+cm.mean_luma+' D:'+cm.csi_drops+'/'+cm.display_underruns));c.appendChild(bx);}",
    "if(b.vision){const v=b.vision,bx=el('div','box');bx.appendChild(el('b','','VIS'));",
    "bx.appendChild(document.createTextNode(v.width+'x'+v.height+' '+v.mode+' '+v.detected+'T FULL:'+ms(v.full_us)+' TRK:'+ms(v.trk_us)+' P:'+v.poses));c.appendChild(bx);}",
    "if(b.display){const dp=b.display,bx=el('div','box');bx.appendChild(el('b','','DISP'));",
    "let t=dp.panel_w+'x'+dp.panel_h+'@'+(dp.refresh_hz_x10/10).toFixed(1)+'Hz BL:'+(dp.backlight_permille/10).toFixed(1)+'% D:'+ms(dp.draw_us)+' C:'+ms(dp.commit_us)+' V:'+ms(dp.vsync_wait_us)+' U:'+dp.underruns+'/'+dp.vsync_timeouts;",
    "if(dp.touch_active)t+=' T:('+dp.touch_x+','+dp.touch_y+')';bx.appendChild(document.createTextNode(t));c.appendChild(bx);}",
    "if(b.flow){const fl=b.flow,bx=el('div','box');bx.appendChild(el('b','','FLOW'));",
    "bx.appendChild(document.createTextNode('C:'+fl.corners+' T:'+fl.tracks_ok+' I:'+fl.inliers+' B:'+fl.blobs+' V:('+(fl.ego_dx_q4/16).toFixed(1)+','+(fl.ego_dy_q4/16).toFixed(1)+')px MAD:'+(fl.mad_q4/16).toFixed(1)+'px'));c.appendChild(bx);}",
    "g.appendChild(c);});}\n",
    "function pollAnom(){if(typeof fetch==='undefined')return;fetch('/api/anomalies').then(r=>r.ok?r.json():null).then(a=>{const n=$('anom');if(!n||!a)return;n.textContent='ANOM:'+(a.total||0);n.className='ch '+(a.crit?'cr':a.warn?'wn':'ok');}).catch(()=>{});}\n",
    "const sg=(v,d)=>(v>0?'+':'')+(v/d).toFixed(1);\n",
    "const fd=(m,d,u)=>!m||m.candidate==null?'-':(m.candidate/d).toFixed(1)+(m.delta==null?'':'('+sg(m.delta,d)+')')+u;\n",
    "function renderDiff(x){const b=$('diffb'),p=$('diffd');if(!b)return;",
    "b.textContent='DIFF +'+(x.improved||0)+'/-'+(x.regressed||0);b.className='ch '+(x.regressed?'cr':x.improved?'ok':'ac');",
    "if(!p)return;p.textContent='';const h=el('div','dh');h.appendChild(el('b','','DIFF ('+(x.boards||0)+') +'+((x.improved||0))+'/-'+((x.regressed||0))));",
    "const lk=el('a','ch ac','DIFF.MD');lk.href='/api/diff.md';lk.download='diff.md';h.appendChild(lk);p.appendChild(h);",
    "(x.rows||[]).forEach(r=>{const rw=el('div','dr');rw.appendChild(el('b','',r.device_id));",
    "rw.appendChild(el('span','ch '+(r.status==='IMPROVED'?'ok':r.status==='REGRESSED'?'cr':'ac'),r.status));",
    "rw.appendChild(el('span','','FPS:'+fd(r.fps_x10,10,'')+' AVG:'+fd(r.avg_us,1000,'ms')+' P99:'+fd(r.p99_us,1000,'ms')+' MAX:'+fd(r.max_us,1000,'ms')));p.appendChild(rw);});}\n",
    "function pollDiff(){if(typeof fetch==='undefined')return;fetch('/api/diff').then(r=>r.ok?r.json():null).then(x=>{const b=$('diffb'),p=$('diffd');if(!b)return;if(!x){b.textContent='DIFF:OFF';b.className='ch';if(p)p.hidden=true;return;}renderDiff(x);}).catch(()=>{});}\n",
    "if($('diffb'))$('diffb').addEventListener('click',()=>{const p=$('diffd');if(p&&p.childNodes.length)p.hidden=!p.hidden;});\n",
    "const sseEp=document.body.dataset.sse||'/events',stEp=document.body.dataset.status||'/api/status';\n",
    "if(typeof EventSource!=='undefined'){const es=new EventSource(sseEp);es.onopen=()=>setConn('LIVE','ok');es.onerror=()=>setConn('RETRY','wn');",
    "const onMsg=e=>{try{render(JSON.parse(e.data));setConn('LIVE','ok');pollAnom();pollDiff();}catch(_){}};",
    "es.addEventListener('fleet_status',onMsg);es.onmessage=onMsg;}\n",
    "if(typeof fetch!=='undefined'){fetch(stEp).then(r=>r.ok?r.json():null).then(d=>{if(d)render(d);}).catch(()=>{});pollAnom();pollDiff();}\n",
    "const pack=$('pack'),pid=$('pid'),pval=$('pval');\n",
    "const setAck=(t,c)=>{if(!pack)return;pack.textContent=t;pack.className='ch '+c;};\n",
    "function sendParam(){if(!pid||!pval)return;const id=parseInt(pid.value,10),val=parseInt(pval.value,10);",
    "if(!Number.isInteger(id)||id<0||id>65535||!Number.isInteger(val)){setAck('INVALID','cr');return;}",
    "setAck('SEND...','ac');fetch('/api/param?id='+encodeURIComponent(id)+'&val='+encodeURIComponent(val),{method:'POST'})",
    ".then(r=>r.json().then(j=>({ok:r.ok,st:r.status,j})).catch(()=>({ok:false,st:r.status,j:null})))",
    ".then(x=>{if(x.j&&x.j.ok)setAck('OK #'+x.j.id+'='+x.j.val,'ok');else if(x.j)setAck('ERR '+x.j.error,'wn');else setAck('HTTP '+x.st,'cr');})",
    ".catch(()=>setAck('NET ERR','cr'));}\n",
    "if($('psend'))$('psend').addEventListener('click',sendParam);\n",
    "if($('pctrl'))$('pctrl').addEventListener('click',e=>{const b=e.target;if(!b||!b.dataset||!pval)return;",
    "if(b.dataset.d!==undefined){pval.value=(parseInt(pval.value,10)||0)+parseInt(b.dataset.d,10);sendParam();}",
    "else if(b.dataset.set!==undefined){pval.value=b.dataset.set;sendParam();}});\n",
    "})();\n",
);

/// Generates a compact (`< 16 KiB`), zero-dependency, self-contained single-file dark-mode
/// HTML+CSS+vanilla-JS live fleet dashboard that connects via native `EventSource(sse_endpoint)`
/// to [`crate::fleet::FleetTelemetry::to_sse_frame`].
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
    "a.ch{text-decoration:none}button.ch{cursor:pointer}",
    ".diff{margin-bottom:12px;padding:8px 12px;background:var(--card);border:1px solid var(--bd);border-radius:10px;font:11px/1.4 ui-monospace,monospace}",
    ".diff[hidden]{display:none}.dh{display:flex;justify-content:space-between;align-items:center;margin-bottom:4px}",
    ".dr{display:flex;flex-wrap:wrap;align-items:center;gap:8px;padding:3px 0;border-top:1px solid var(--bd)}",
    ".empty{padding:28px;text-align:center;color:var(--mu);border:1px dashed var(--bd);border-radius:10px}",
    "</style></head><body><div class=\"top\"><div class=\"ttl\">FLEET LIVE</div>",
    "<div class=\"chips\"><span class=\"chips\" id=\"sum\"><span class=\"ch\" id=\"conn\">WAIT</span></span>",
    "<a class=\"ch\" id=\"anom\" href=\"/api/anomalies\" target=\"_blank\" rel=\"noopener\">ANOM:0</a>",
    "<button class=\"ch\" id=\"diffb\" type=\"button\">DIFF:OFF</button>",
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
    "<div class=\"diff\" id=\"diffd\" hidden></div>",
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
    "const sg=(v,d)=>(v>0?'+':'')+(v/d).toFixed(1);",
    "const fd=(m,d,u)=>!m||m.candidate==null?'-':(m.candidate/d).toFixed(1)+(m.delta==null?'':'('+sg(m.delta,d)+')')+u;",
    "function renderDiff(x){const b=$('diffb'),p=$('diffd');if(!b)return;",
    "b.textContent='DIFF +'+(x.improved||0)+'/-'+(x.regressed||0);b.className='ch '+(x.regressed?'cr':x.improved?'ok':'ac');",
    "if(!p)return;p.textContent='';const h=el('div','dh');h.appendChild(el('b','','DIFF ('+(x.boards||0)+') +'+(x.improved||0)+'/-'+(x.regressed||0)));",
    "const lk=el('a','ch ac','DIFF.MD');lk.href='/api/diff.md';lk.download='diff.md';h.appendChild(lk);p.appendChild(h);",
    "(x.rows||[]).forEach(r=>{const rw=el('div','dr');rw.appendChild(el('b','',r.device_id));",
    "rw.appendChild(el('span','ch '+(r.status==='IMPROVED'?'ok':r.status==='REGRESSED'?'cr':'ac'),r.status));",
    "rw.appendChild(el('span','','FPS:'+fd(r.fps_x10,10,'')+' AVG:'+fd(r.avg_us,1000,'ms')+' P99:'+fd(r.p99_us,1000,'ms')+' MAX:'+fd(r.max_us,1000,'ms')));p.appendChild(rw);});}",
    "function pollDiff(){if(typeof fetch==='undefined')return;fetch('/api/diff').then(r=>r.ok?r.json():null).then(x=>{const b=$('diffb'),p=$('diffd');if(!b)return;if(!x){b.textContent='DIFF:OFF';b.className='ch';if(p)p.hidden=true;return;}renderDiff(x);}).catch(()=>{});}",
    "if($('diffb'))$('diffb').addEventListener('click',()=>{const p=$('diffd');if(p&&p.childNodes.length)p.hidden=!p.hidden;});",
    "const onMsg=e=>{try{render(JSON.parse(e.data));setConn('LIVE','ok');pollAnom();pollDiff();}catch(_){}};",
    "es.addEventListener('fleet_status',onMsg);es.onmessage=onMsg;pollAnom();pollDiff();",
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
