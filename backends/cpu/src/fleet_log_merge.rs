//! Chronological multi-stream merger ([`FleetLog::merge_readers`]) for per-board NDJSON
//! [`crate::fleet_log`] streams.
//!
//! Combines any number of per-board or per-session NDJSON readers into a single deterministically
//! sorted timeline (`(now_ms, device_id)`, preserving intra-stream packet order on equal keys).

use alloc::string::String;
use alloc::vec::Vec;
use std::io::{BufRead, Write};
use std::path::Path;

use crate::fleet::FleetTelemetry;
use crate::fleet_anomalies::{AnomalyConfig, AnomalyReport};
use crate::fleet_capture_dir::FleetCaptureIngest;
use crate::fleet_log::{FleetLogEntry, FleetLogError, FleetLogWriter, read_fleet_log};
use crate::fleet_serial::SerialIngestSummary;

/// Namespace for multi-stream fleet log timeline operations.
pub struct FleetLog;

impl FleetLog {
    /// Reads all per-board / per-session NDJSON streams from `readers` and merges them into one
    /// chronologically sorted timeline (`(now_ms, device_id)` with stable tie-breaking).
    pub fn merge_readers<R, I>(readers: I) -> Result<Vec<FleetLogEntry>, FleetLogError>
    where
        R: BufRead,
        I: IntoIterator<Item = R>,
    {
        let mut merged = Vec::new();
        for reader in readers {
            let entries = read_fleet_log(reader)?;
            merged.extend(entries);
        }
        sort_timeline(&mut merged);
        Ok(merged)
    }

    /// Merges multiple per-board NDJSON streams from `readers` and writes the sorted timeline
    /// directly into `out`, returning the total number of packets written.
    pub fn merge_readers_to_writer<R, I, W>(
        readers: I,
        out: &mut FleetLogWriter<W>,
    ) -> Result<usize, FleetLogError>
    where
        R: BufRead,
        I: IntoIterator<Item = R>,
        W: Write,
    {
        let entries = Self::merge_readers(readers)?;
        for entry in &entries {
            out.record(entry.now_ms, &entry.device_id, &entry.payload)?;
        }
        Ok(entries.len())
    }

    /// Merges multiple in-memory [`FleetLogEntry`] slices into one chronologically sorted
    /// timeline (`(now_ms, device_id)` with stable tie-breaking).
    pub fn merge_entries(streams: &[&[FleetLogEntry]]) -> Vec<FleetLogEntry> {
        let total: usize = streams.iter().map(|s| s.len()).sum();
        let mut merged = Vec::with_capacity(total);
        for slice in streams {
            merged.extend_from_slice(slice);
        }
        sort_timeline(&mut merged);
        merged
    }

    /// Renders a self-contained single-file dark-mode HTML+SVG multi-board time-series report
    /// (FPS, `AVG / P50 / P90 / P99 / MAX` latency strictly omitting `min`, CPU%, chip
    /// temperature, and SRAM over time; zero external assets/CDNs/scripts).
    pub fn export_html_timeline(entries: &[FleetLogEntry]) -> Result<String, FleetLogError> {
        crate::fleet_timeline_html::export_html_timeline(entries)
    }

    /// Reads an NDJSON fleet log stream from `reader` and renders a self-contained HTML+SVG
    /// multi-board time-series report.
    pub fn export_html_timeline_reader<R: BufRead>(reader: R) -> Result<String, FleetLogError> {
        let entries = read_fleet_log(reader)?;
        Self::export_html_timeline(&entries)
    }

    /// Merges multiple NDJSON streams from `readers` and renders a self-contained HTML+SVG
    /// multi-board time-series report.
    pub fn export_html_timeline_readers<R, I>(readers: I) -> Result<String, FleetLogError>
    where
        R: BufRead,
        I: IntoIterator<Item = R>,
    {
        let entries = Self::merge_readers(readers)?;
        Self::export_html_timeline(&entries)
    }

    /// Scans `entries` with [`AnomalyConfig::DEFAULT`] for deterministic pure-integer anomalies
    /// (FPS drops, P99/MAX latency spikes omitting `min`, thermal throttle onset, SRAM leak slope,
    /// CSI/display drop bursts, and reboot/crash/watchdog events).
    pub fn detect_anomalies(entries: &[FleetLogEntry]) -> Result<AnomalyReport, FleetLogError> {
        Self::detect_anomalies_with_config(entries, &AnomalyConfig::DEFAULT)
    }

    /// Scans `entries` with an explicit [`AnomalyConfig`] and returns a deterministic
    /// [`AnomalyReport`].
    pub fn detect_anomalies_with_config(
        entries: &[FleetLogEntry],
        config: &AnomalyConfig,
    ) -> Result<AnomalyReport, FleetLogError> {
        crate::fleet_anomalies::detect_anomalies_with_config(entries, config)
    }

    /// Reads an NDJSON fleet log stream from `reader` and detects anomalies with default
    /// thresholds.
    pub fn detect_anomalies_reader<R: BufRead>(reader: R) -> Result<AnomalyReport, FleetLogError> {
        let entries = read_fleet_log(reader)?;
        Self::detect_anomalies(&entries)
    }

    /// Merges multiple NDJSON streams from `readers` and detects anomalies across the combined
    /// timeline.
    pub fn detect_anomalies_readers<R, I>(readers: I) -> Result<AnomalyReport, FleetLogError>
    where
        R: BufRead,
        I: IntoIterator<Item = R>,
    {
        let entries = Self::merge_readers(readers)?;
        Self::detect_anomalies(&entries)
    }

    /// Streams serial capture JSONL (`{ts_ms, seq, port, serial, line}`), parses firmware `BENCH`
    /// and heartbeat lines into canonical wire-encoded [`FleetLogEntry`] records, and optionally
    /// updates a live [`FleetTelemetry`] aggregator in one pass.
    pub fn ingest_serial_jsonl<R: BufRead>(
        reader: R,
        fleet: Option<&mut FleetTelemetry>,
    ) -> Result<SerialIngestSummary, FleetLogError> {
        crate::fleet_serial::ingest_serial_jsonl(reader, fleet)
    }

    /// Reads an entire multi-board fleet capture directory (`fleet-capture-summary.json` + all
    /// per-serial `*.jsonl` files) in one call, rejecting symlinks and path traversal, and
    /// returning the chronologically merged log stream, live [`FleetTelemetry`], and
    /// [`AnomalyReport`].
    pub fn ingest_fleet_capture_dir<P: AsRef<Path>>(
        dir: P,
    ) -> Result<FleetCaptureIngest, FleetLogError> {
        crate::fleet_capture_dir::ingest_fleet_capture_dir(dir)
    }

    /// Reads an entire multi-board fleet capture directory with explicit [`AnomalyConfig`],
    /// rejecting symlinks and path traversal.
    pub fn ingest_fleet_capture_dir_with_config<P: AsRef<Path>>(
        dir: P,
        config: &AnomalyConfig,
    ) -> Result<FleetCaptureIngest, FleetLogError> {
        crate::fleet_capture_dir::ingest_fleet_capture_dir_with_config(dir, config)
    }
}

/// Free-function alias for [`FleetLog::merge_readers`].
pub fn merge_readers<R, I>(readers: I) -> Result<Vec<FleetLogEntry>, FleetLogError>
where
    R: BufRead,
    I: IntoIterator<Item = R>,
{
    FleetLog::merge_readers(readers)
}

/// Free-function alias for [`FleetLog::export_html_timeline`].
pub fn export_html_timeline(entries: &[FleetLogEntry]) -> Result<String, FleetLogError> {
    FleetLog::export_html_timeline(entries)
}

/// Free-function alias for [`FleetLog::detect_anomalies`].
pub fn detect_anomalies(entries: &[FleetLogEntry]) -> Result<AnomalyReport, FleetLogError> {
    FleetLog::detect_anomalies(entries)
}

fn sort_timeline(entries: &mut [FleetLogEntry]) {
    entries.sort_by(|a, b| {
        a.now_ms
            .cmp(&b.now_ms)
            .then_with(|| a.device_id.cmp(&b.device_id))
    });
}
