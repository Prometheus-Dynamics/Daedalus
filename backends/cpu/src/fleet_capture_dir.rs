//! Fail-closed directory ingester for multi-board serial fleet capture directories
//! (`fleet-capture-summary.json` + per-serial `*.jsonl` files).
//!
//! Rejects symlinks and path traversal (`..`, absolute paths, directory separators), merges all
//! per-board JSONL capture streams chronologically by `(now_ms, device_id)`, replays the merged
//! wire stream into [`FleetTelemetry`], runs deterministic [`AnomalyReport`] detection, and
//! provides direct one-call bridges to HTML timeline export and fleet-bench JSON.

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Component, Path, PathBuf};

use crate::fleet::FleetTelemetry;
use crate::fleet_anomalies::{AnomalyConfig, AnomalyReport, detect_anomalies_with_config};
use crate::fleet_bench::FleetBenchTable;
use crate::fleet_log::{FleetLogEntry, FleetLogError};
use crate::fleet_serial::{JsonParser, ingest_serial_jsonl};

/// Standard manifest filename inside a multi-board fleet capture directory.
pub const FLEET_CAPTURE_SUMMARY_FILE: &str = "fleet-capture-summary.json";
/// Deterministic fleet-bench JSON proof artifact filename.
pub const PROOF_FLEET_BENCH_JSON: &str = "fleet-bench.json";
/// Deterministic anomaly report JSON proof artifact filename.
pub const PROOF_ANOMALIES_JSON: &str = "anomalies.json";
/// Deterministic dark-mode HTML fleet status report proof artifact filename.
pub const PROOF_FLEET_REPORT_HTML: &str = "fleet-report.html";
/// Deterministic dark-mode HTML+SVG multi-board timeline proof artifact filename.
pub const PROOF_FLEET_TIMELINE_HTML: &str = "fleet-timeline.html";

/// Path and written byte count for one proof artifact emitted by
/// [`FleetCaptureIngest::write_proof_artifacts`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProofArtifactFile {
    pub path: PathBuf,
    pub bytes: usize,
}

/// Summary of the four deterministic proof artifacts written by
/// [`FleetCaptureIngest::write_proof_artifacts`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProofArtifactsReport {
    pub out_dir: PathBuf,
    pub fleet_bench_json: ProofArtifactFile,
    pub anomalies_json: ProofArtifactFile,
    pub fleet_report_html: ProofArtifactFile,
    pub fleet_timeline_html: ProofArtifactFile,
}

impl ProofArtifactsReport {
    /// Total bytes written across all four deterministic proof artifacts.
    pub fn total_bytes(&self) -> usize {
        self.fleet_bench_json.bytes
            + self.anomalies_json.bytes
            + self.fleet_report_html.bytes
            + self.fleet_timeline_html.bytes
    }
}

/// Per-board entry parsed from `fleet-capture-summary.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetCaptureBoardMeta {
    pub serial: String,
    pub port: String,
    pub file: String,
    pub lines: Option<u64>,
    pub reconnects: Option<u64>,
    pub resets: Option<u64>,
}

/// Top-level metadata parsed from `fleet-capture-summary.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetCaptureSummary {
    pub schema: Option<String>,
    pub started_ms: Option<u64>,
    pub duration_ms: Option<u64>,
    pub boards: Vec<FleetCaptureBoardMeta>,
}

/// Ingestion counters for one per-serial `*.jsonl` capture file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetCaptureFileReport {
    pub file_name: String,
    pub lines_read: usize,
    pub telemetry_lines: usize,
    pub frames_emitted: usize,
}

/// Complete chronologically merged output of
/// [`crate::param_host::FleetLog::ingest_fleet_capture_dir`].
#[derive(Clone, Debug)]
pub struct FleetCaptureIngest {
    /// Parsed `fleet-capture-summary.json`, when present in the capture directory.
    pub summary: Option<FleetCaptureSummary>,
    /// Per-file ingestion counters sorted lexicographically by filename.
    pub files: Vec<FleetCaptureFileReport>,
    /// Total non-empty JSONL lines read across all capture files.
    pub total_lines_read: usize,
    /// Total telemetry-bearing lines parsed across all capture files.
    pub total_telemetry_lines: usize,
    /// Chronologically merged `(now_ms, device_id)` canonical wire-encoded log entries.
    pub entries: Vec<FleetLogEntry>,
    /// Aggregated [`FleetTelemetry`] replayed in chronological order across all boards.
    pub fleet: FleetTelemetry,
    /// Deterministic pure-integer anomaly report computed over `entries`.
    pub anomalies: AnomalyReport,
}

impl FleetCaptureIngest {
    /// Renders a self-contained dark-mode HTML+SVG multi-board time-series chart from the merged
    /// capture timeline (strictly omitting `min`).
    pub fn export_html_timeline(&self) -> Result<String, FleetLogError> {
        crate::fleet_timeline_html::export_html_timeline(&self.entries)
    }

    /// Builds a [`FleetBenchTable`] from the ingested live [`FleetTelemetry`].
    pub fn bench_table(&self) -> FleetBenchTable {
        FleetBenchTable::from_fleet_telemetry(&self.fleet)
    }

    /// Exports fleet-bench-compatible JSON (`AVG / P50 / P90 / P99 / MAX`, strictly omitting
    /// `min`) directly from the ingested capture directory.
    pub fn to_fleet_bench_json(&self) -> String {
        self.bench_table().to_fleet_bench_json()
    }

    /// Renders a self-contained dark-mode HTML fleet status report at `now_ms`.
    pub fn render_html_report(&self, now_ms: u64, stale_after_ms: u64) -> String {
        self.fleet.render_html_report(now_ms, stale_after_ms)
    }

    /// Latest host capture timestamp in milliseconds observed across all merged entries (`0` if
    /// no telemetry frames were emitted).
    pub fn latest_ts_ms(&self) -> u64 {
        self.entries.last().map(|e| e.now_ms).unwrap_or(0)
    }

    /// Writes the four deterministic proof artifacts (`fleet-bench.json`, `anomalies.json`,
    /// `fleet-report.html`, and `fleet-timeline.html` — strictly omitting `min`) into `out_dir`,
    /// rejecting symlinked or path-traversing output paths.
    pub fn write_proof_artifacts<P: AsRef<Path>>(
        &self,
        out_dir: P,
    ) -> Result<ProofArtifactsReport, FleetLogError> {
        self.write_proof_artifacts_at(out_dir, self.latest_ts_ms(), 10_000)
    }

    /// Writes the four deterministic proof artifacts into `out_dir` using explicit `now_ms` and
    /// `stale_after_ms` timestamps for `fleet-report.html`, rejecting symlinked or
    /// path-traversing output paths.
    pub fn write_proof_artifacts_at<P: AsRef<Path>>(
        &self,
        out_dir: P,
        now_ms: u64,
        stale_after_ms: u64,
    ) -> Result<ProofArtifactsReport, FleetLogError> {
        let out_dir = out_dir.as_ref();
        ensure_safe_output_dir(out_dir)?;

        let bench_json = self.to_fleet_bench_json();
        let anomalies_json = self.anomalies.to_json();
        let report_html = self.render_html_report(now_ms, stale_after_ms);
        let timeline_html = self.export_html_timeline()?;

        let fleet_bench_json =
            write_checked_artifact(out_dir, PROOF_FLEET_BENCH_JSON, bench_json.as_bytes())?;
        let anomalies_json =
            write_checked_artifact(out_dir, PROOF_ANOMALIES_JSON, anomalies_json.as_bytes())?;
        let fleet_report_html =
            write_checked_artifact(out_dir, PROOF_FLEET_REPORT_HTML, report_html.as_bytes())?;
        let fleet_timeline_html =
            write_checked_artifact(out_dir, PROOF_FLEET_TIMELINE_HTML, timeline_html.as_bytes())?;

        Ok(ProofArtifactsReport {
            out_dir: out_dir.to_path_buf(),
            fleet_bench_json,
            anomalies_json,
            fleet_report_html,
            fleet_timeline_html,
        })
    }
}

pub(crate) fn ensure_safe_output_dir(out_dir: &Path) -> Result<(), FleetLogError> {
    if out_dir.as_os_str().is_empty() {
        return Err(invalid_input("proof artifact output directory is empty"));
    }
    let mut prefix = PathBuf::new();
    for comp in out_dir.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(invalid_input(
                "proof artifact output directory must not contain '..' traversal",
            ));
        }
        prefix.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&prefix)
            && meta.file_type().is_symlink()
        {
            return Err(invalid_input(
                "proof artifact output directory must not traverse a symlink",
            ));
        }
    }
    match fs::symlink_metadata(out_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(invalid_input(
                    "proof artifact output directory must not be a symlink",
                ));
            }
            if !meta.is_dir() {
                return Err(invalid_input(
                    "proof artifact output path exists and is not a directory",
                ));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(out_dir)?;
            let meta = fs::symlink_metadata(out_dir)?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(invalid_input(
                    "created proof artifact output path is not a regular directory",
                ));
            }
        }
        Err(err) => return Err(FleetLogError::Io(err)),
    }
    Ok(())
}

pub(crate) fn write_checked_artifact(
    out_dir: &Path,
    file_name: &str,
    bytes: &[u8],
) -> Result<ProofArtifactFile, FleetLogError> {
    let path = out_dir.join(file_name);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(invalid_input(
                    "proof artifact target path must not be a symlink or directory",
                ));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(FleetLogError::Io(err)),
    }
    fs::write(&path, bytes)?;
    Ok(ProofArtifactFile {
        path,
        bytes: bytes.len(),
    })
}

/// Reads an entire multi-board fleet capture directory (`fleet-capture-summary.json` + all
/// per-serial `*.jsonl` files) in one call using [`AnomalyConfig::DEFAULT`], rejecting symlinks
/// and path traversal.
pub fn ingest_fleet_capture_dir<P: AsRef<Path>>(
    dir: P,
) -> Result<FleetCaptureIngest, FleetLogError> {
    ingest_fleet_capture_dir_with_config(dir, &AnomalyConfig::DEFAULT)
}

/// Reads an entire multi-board fleet capture directory (`fleet-capture-summary.json` + all
/// per-serial `*.jsonl` files) with explicit [`AnomalyConfig`], rejecting symlinks and path
/// traversal.
pub fn ingest_fleet_capture_dir_with_config<P: AsRef<Path>>(
    dir: P,
    anomaly_config: &AnomalyConfig,
) -> Result<FleetCaptureIngest, FleetLogError> {
    let dir = dir.as_ref();
    let dir_meta = fs::symlink_metadata(dir)?;
    if dir_meta.file_type().is_symlink() {
        return Err(invalid_input(
            "fleet capture directory must not be a symlink",
        ));
    }
    if !dir_meta.is_dir() {
        return Err(invalid_input("fleet capture path is not a directory"));
    }

    // 1. Scan top-level entries, fail-closed on any symlink in the capture directory.
    let mut jsonl_files = BTreeSet::new();
    let mut has_summary = false;
    for entry_res in fs::read_dir(dir)? {
        let entry = entry_res?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(invalid_input(
                "symlink rejected inside fleet capture directory",
            ));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid_input("non-UTF-8 filename in fleet capture directory"))?;
        if name == FLEET_CAPTURE_SUMMARY_FILE {
            if !meta.is_file() {
                return Err(invalid_input(
                    "fleet-capture-summary.json must be a regular file",
                ));
            }
            has_summary = true;
        } else if name.ends_with(".jsonl") {
            validate_safe_jsonl_filename(&name)?;
            if !meta.is_file() {
                return Err(invalid_input(
                    "JSONL entry in fleet capture directory must be a regular file",
                ));
            }
            jsonl_files.insert(name);
        }
    }

    // 2. Parse fleet-capture-summary.json if present and verify any referenced JSONL filenames.
    let summary = if has_summary {
        let summary_path = dir.join(FLEET_CAPTURE_SUMMARY_FILE);
        let meta = fs::symlink_metadata(&summary_path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(invalid_input(
                "fleet-capture-summary.json must be a regular non-symlink file",
            ));
        }
        let raw = fs::read_to_string(&summary_path)?;
        let parsed = parse_fleet_capture_summary(&raw)
            .map_err(|reason| FleetLogError::Parse { line: 1, reason })?;
        for board in &parsed.boards {
            if !board.file.is_empty() {
                validate_safe_jsonl_filename(&board.file)?;
                let target = dir.join(&board.file);
                let tmeta = fs::symlink_metadata(&target)?;
                if tmeta.file_type().is_symlink() || !tmeta.is_file() {
                    return Err(invalid_input(
                        "summary-referenced capture file must be a regular non-symlink file",
                    ));
                }
                jsonl_files.insert(board.file.clone());
            }
        }
        Some(parsed)
    } else {
        None
    };

    if jsonl_files.is_empty() {
        return Err(invalid_input(
            "fleet capture directory contains no *.jsonl files",
        ));
    }

    // 3. Ingest each per-serial JSONL capture file in deterministic sorted filename order.
    let mut files = Vec::with_capacity(jsonl_files.len());
    let mut entries = Vec::new();
    let mut total_lines_read = 0usize;
    let mut total_telemetry_lines = 0usize;

    for file_name in jsonl_files {
        let path = dir.join(&file_name);
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(invalid_input(
                "capture file became a symlink or non-regular file",
            ));
        }
        let reader = BufReader::new(File::open(&path)?);
        let ingested = ingest_serial_jsonl(reader, None)?;
        total_lines_read += ingested.lines_read;
        total_telemetry_lines += ingested.telemetry_lines;
        files.push(FleetCaptureFileReport {
            file_name,
            lines_read: ingested.lines_read,
            telemetry_lines: ingested.telemetry_lines,
            frames_emitted: ingested.frames_emitted,
        });
        entries.extend(ingested.entries);
    }

    // 4. Sort chronologically across all boards and replay into FleetTelemetry + AnomalyReport.
    entries.sort_by(|a, b| {
        a.now_ms
            .cmp(&b.now_ms)
            .then_with(|| a.device_id.cmp(&b.device_id))
    });

    let mut fleet = FleetTelemetry::new();
    for entry in &entries {
        fleet
            .ingest_bytes(&entry.device_id, entry.now_ms, &entry.payload)
            .map_err(|_| FleetLogError::Parse {
                line: 1,
                reason: "failed to replay canonical wire frame from capture entry",
            })?;
    }
    let anomalies = detect_anomalies_with_config(&entries, anomaly_config)?;

    Ok(FleetCaptureIngest {
        summary,
        files,
        total_lines_read,
        total_telemetry_lines,
        entries,
        fleet,
        anomalies,
    })
}

fn validate_safe_jsonl_filename(name: &str) -> Result<(), FleetLogError> {
    if name.len() <= ".jsonl".len()
        || !name.ends_with(".jsonl")
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
        || name.contains("..")
    {
        return Err(invalid_input(
            "invalid or path-traversing JSONL capture filename",
        ));
    }
    let mut comps = Path::new(name).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => Err(invalid_input(
            "capture filename must be a single path component",
        )),
    }
}

fn invalid_input(msg: &'static str) -> FleetLogError {
    FleetLogError::Io(io::Error::new(io::ErrorKind::InvalidInput, msg))
}

/// Zero-dependency parser for `fleet-capture-summary.json`.
pub fn parse_fleet_capture_summary(raw: &str) -> Result<FleetCaptureSummary, &'static str> {
    let mut p = JsonParser::new(raw.as_bytes());
    p.skip_ws();
    p.expect_byte(b'{')?;
    p.skip_ws();

    let mut summary = FleetCaptureSummary::default();
    if p.peek() != Some(b'}') {
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.expect_byte(b':')?;
            p.skip_ws();
            match key.as_str() {
                "schema" => summary.schema = p.parse_opt_string()?,
                "started_at_ms" | "started_ms" | "ts_ms" => {
                    summary.started_ms = p.parse_opt_u64()?
                }
                "duration_ms" => summary.duration_ms = p.parse_opt_u64()?,
                "duration_s" => {
                    summary.duration_ms = p.parse_opt_u64()?.map(|s| s.saturating_mul(1_000));
                }
                "boards" | "devices" | "captures" | "targets" | "streams" => {
                    summary.boards = parse_board_array(&mut p)?;
                }
                _ => p.skip_value()?,
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => break,
                _ => return Err("expected ',' or '}' in fleet-capture-summary.json"),
            }
        }
    }
    p.expect_byte(b'}')?;
    p.skip_ws();
    if !p.is_eof() {
        return Err("trailing characters after fleet-capture-summary.json");
    }
    Ok(summary)
}

fn parse_board_array(p: &mut JsonParser<'_>) -> Result<Vec<FleetCaptureBoardMeta>, &'static str> {
    p.skip_ws();
    p.expect_byte(b'[')?;
    p.skip_ws();
    let mut out = Vec::new();
    if p.peek() == Some(b']') {
        p.pos += 1;
        return Ok(out);
    }
    loop {
        p.skip_ws();
        out.push(parse_board_obj(p)?);
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => {
                p.pos += 1;
                return Ok(out);
            }
            _ => return Err("expected ',' or ']' in boards array"),
        }
    }
}

fn parse_board_obj(p: &mut JsonParser<'_>) -> Result<FleetCaptureBoardMeta, &'static str> {
    p.expect_byte(b'{')?;
    p.skip_ws();
    let mut b = FleetCaptureBoardMeta::default();
    if p.peek() != Some(b'}') {
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.expect_byte(b':')?;
            p.skip_ws();
            match key.as_str() {
                "serial" | "device_id" | "id" => {
                    if let Some(s) = p.parse_opt_string()?
                        && b.serial.is_empty()
                    {
                        b.serial = s;
                    }
                }
                "port" => {
                    if let Some(s) = p.parse_opt_string()? {
                        b.port = s;
                    }
                }
                "file" | "jsonl" | "jsonl_file" | "jsonl_path" | "path" | "output" => {
                    if let Some(s) = p.parse_opt_string()? {
                        b.file = s;
                    }
                }
                "lines" | "line_count" | "lines_captured" => b.lines = p.parse_opt_u64()?,
                "reconnects" | "reconnect_count" => b.reconnects = p.parse_opt_u64()?,
                "resets" | "reset_count" => b.resets = p.parse_opt_u64()?,
                _ => p.skip_value()?,
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => break,
                _ => return Err("expected ',' or '}' in board summary entry"),
            }
        }
    }
    p.expect_byte(b'}')?;
    Ok(b)
}
