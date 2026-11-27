//! Host-only HTTP export & anomaly routes and bounded live log-ring helpers for
//! [`crate::fleet_web_server::FleetWebServer`].

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use std::io;
use std::net::TcpStream;

use crate::chip::web_frame::HttpStatus;
use crate::fleet::FleetTelemetry;
use crate::fleet_anomalies::detect_anomalies_with_config;
use crate::fleet_log::FleetLogEntry;
use crate::fleet_web_server::{MAX_LIVE_LOG_ENTRIES, ServerCore, send_response};

pub(crate) fn push_log_entry(
    entries: &mut VecDeque<FleetLogEntry>,
    now_ms: u64,
    device_id: &str,
    payload: Vec<u8>,
) {
    if entries.len() >= MAX_LIVE_LOG_ENTRIES {
        entries.pop_front();
    }
    entries.push_back(FleetLogEntry {
        now_ms,
        device_id: device_id.to_owned(),
        payload,
    });
}

pub(crate) fn seed_log_entries(fleet: &FleetTelemetry) -> VecDeque<FleetLogEntry> {
    let mut entries = VecDeque::new();
    let mut buf = [0u8; 128];
    for (id, rec) in fleet.devices() {
        let ts = rec.last_seen_ms;
        if let Some(s) = rec.device_stats
            && let Ok(n) = s.encode(&mut buf)
        {
            push_log_entry(&mut entries, ts, id, buf[..n].to_vec());
        }
        if let Some(s) = rec.system_metrics
            && let Ok(n) = s.encode(&mut buf)
        {
            push_log_entry(&mut entries, ts, id, buf[..n].to_vec());
        }
        if let Some(c) = rec.camera_metrics
            && let Ok(n) = c.encode(&mut buf)
        {
            push_log_entry(&mut entries, ts, id, buf[..n].to_vec());
        }
        if let Some(b) = rec.boot_metrics
            && let Ok(n) = b.encode(&mut buf)
        {
            push_log_entry(&mut entries, ts, id, buf[..n].to_vec());
        }
    }
    entries
}

pub(crate) fn try_handle_host_route(
    stream: &mut TcpStream,
    core: &ServerCore,
    req: &[u8],
) -> Option<io::Result<()>> {
    let line_end = req.windows(2).position(|w| w == b"\r\n")?;
    let line = core::str::from_utf8(&req[..line_end]).ok()?;
    let mut parts = line.split(' ');
    let method = parts.next()?;
    let target = parts.next()?;
    let path = target.split('?').next().unwrap_or(target);
    let is_host_path = matches!(
        path,
        "/api/anomalies"
            | "/api/diff"
            | "/api/diff.md"
            | "/api/export/md"
            | "/api/export/csv"
            | "/api/export/report.html"
    );
    if !is_host_path {
        return None;
    }
    if method != "GET" {
        return Some(send_response(
            stream,
            HttpStatus::MethodNotAllowed405,
            "text/plain; charset=utf-8",
            b"method not allowed\n",
        ));
    }
    let (status, content_type, body) = {
        let guard = match core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        match path {
            "/api/anomalies" => {
                let slice: Vec<FleetLogEntry> = guard.log_entries.iter().cloned().collect();
                let report =
                    detect_anomalies_with_config(&slice, &core.anomaly_config).unwrap_or_default();
                (HttpStatus::Ok200, "application/json", report.to_json())
            }
            "/api/diff" => match guard.baseline.as_ref() {
                Some(base) => (
                    HttpStatus::Ok200,
                    "application/json",
                    guard.fleet.diff_fleet_json(base),
                ),
                None => (
                    HttpStatus::NotFound404,
                    "application/json",
                    alloc::string::String::from("{\"error\":\"no baseline configured\"}"),
                ),
            },
            "/api/diff.md" => match guard.baseline.as_ref() {
                Some(base) => (
                    HttpStatus::Ok200,
                    "text/markdown; charset=utf-8",
                    guard.fleet.diff_fleet_markdown(base),
                ),
                None => (
                    HttpStatus::NotFound404,
                    "text/plain; charset=utf-8",
                    alloc::string::String::from("no baseline configured\n"),
                ),
            },
            "/api/export/md" => (
                HttpStatus::Ok200,
                "text/markdown; charset=utf-8",
                guard
                    .fleet
                    .format_markdown(guard.now_ms, core.stale_after_ms),
            ),
            "/api/export/csv" => (
                HttpStatus::Ok200,
                "text/csv; charset=utf-8",
                guard.fleet.to_csv(guard.now_ms, core.stale_after_ms),
            ),
            "/api/export/report.html" => (
                HttpStatus::Ok200,
                "text/html; charset=utf-8",
                guard
                    .fleet
                    .render_html_report(guard.now_ms, core.stale_after_ms),
            ),
            _ => unreachable!(),
        }
    };
    Some(send_response(stream, status, content_type, body.as_bytes()))
}
