//! Host-only HTTP export & anomaly routes and bounded live log-ring helpers for
//! [`crate::fleet_web_server::FleetWebServer`].

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use std::io;
use std::net::TcpStream;
use std::path::{Path, PathBuf};

use crate::chip::web_frame::HttpStatus;
use crate::fleet::FleetTelemetry;
use crate::fleet_anomalies::detect_anomalies_with_config;
use crate::fleet_capture_dir::{ProofArtifactFile, ensure_safe_output_dir, write_checked_artifact};
use crate::fleet_log::{FleetLogEntry, FleetLogError};
use crate::fleet_web_server::{MAX_LIVE_LOG_ENTRIES, ServerCore, send_response};

/// Snapshot HTML report filename written by [`crate::fleet_web_server::FleetWebServer::write_snapshot_dir`].
pub const SNAPSHOT_REPORT_HTML: &str = "report.html";
/// Snapshot Markdown scorecard filename written by [`crate::fleet_web_server::FleetWebServer::write_snapshot_dir`].
pub const SNAPSHOT_SCORECARD_MD: &str = "scorecard.md";
/// Snapshot RFC 4180 CSV filename written by [`crate::fleet_web_server::FleetWebServer::write_snapshot_dir`].
pub const SNAPSHOT_FLEET_CSV: &str = "fleet.csv";
/// Snapshot anomaly report JSON filename written by [`crate::fleet_web_server::FleetWebServer::write_snapshot_dir`].
pub const SNAPSHOT_ANOMALIES_JSON: &str = "anomalies.json";
/// Snapshot baseline diff Markdown filename written when a baseline is configured.
pub const SNAPSHOT_DIFF_MD: &str = "diff.md";

/// Summary of proof snapshot files written by
/// [`crate::fleet_web_server::FleetWebServer::write_snapshot_dir`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotDirReport {
    pub out_dir: PathBuf,
    pub report_html: ProofArtifactFile,
    pub scorecard_md: ProofArtifactFile,
    pub fleet_csv: ProofArtifactFile,
    pub anomalies_json: ProofArtifactFile,
    pub diff_md: Option<ProofArtifactFile>,
}

impl SnapshotDirReport {
    /// Combined uncompressed byte size across all written snapshot files.
    pub fn total_bytes(&self) -> usize {
        self.report_html.bytes
            + self.scorecard_md.bytes
            + self.fleet_csv.bytes
            + self.anomalies_json.bytes
            + self.diff_md.as_ref().map_or(0, |f| f.bytes)
    }
}

pub(crate) fn write_snapshot_dir(
    core: &ServerCore,
    out_dir: &Path,
) -> Result<SnapshotDirReport, FleetLogError> {
    ensure_safe_output_dir(out_dir)?;

    let (report_html_s, scorecard_md_s, fleet_csv_s, anomalies_json_s, diff_md_s) = {
        let guard = match core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let now_ms = guard.now_ms;
        let stale_after_ms = core.stale_after_ms;
        let report_html_s = guard.fleet.render_html_report(now_ms, stale_after_ms);
        let scorecard_md_s = guard.fleet.format_markdown(now_ms, stale_after_ms);
        let fleet_csv_s = guard.fleet.to_csv(now_ms, stale_after_ms);
        let slice: Vec<FleetLogEntry> = guard.log_entries.iter().cloned().collect();
        let anomalies_json_s = detect_anomalies_with_config(&slice, &core.anomaly_config)
            .unwrap_or_default()
            .to_json();
        let diff_md_s = guard
            .baseline
            .as_ref()
            .map(|base| guard.fleet.diff_fleet_markdown(base));
        (
            report_html_s,
            scorecard_md_s,
            fleet_csv_s,
            anomalies_json_s,
            diff_md_s,
        )
    };

    let report_html =
        write_checked_artifact(out_dir, SNAPSHOT_REPORT_HTML, report_html_s.as_bytes())?;
    let scorecard_md =
        write_checked_artifact(out_dir, SNAPSHOT_SCORECARD_MD, scorecard_md_s.as_bytes())?;
    let fleet_csv = write_checked_artifact(out_dir, SNAPSHOT_FLEET_CSV, fleet_csv_s.as_bytes())?;
    let anomalies_json = write_checked_artifact(
        out_dir,
        SNAPSHOT_ANOMALIES_JSON,
        anomalies_json_s.as_bytes(),
    )?;
    let diff_md = match diff_md_s {
        Some(md) => Some(write_checked_artifact(
            out_dir,
            SNAPSHOT_DIFF_MD,
            md.as_bytes(),
        )?),
        None => None,
    };

    Ok(SnapshotDirReport {
        out_dir: out_dir.to_path_buf(),
        report_html,
        scorecard_md,
        fleet_csv,
        anomalies_json,
        diff_md,
    })
}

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
