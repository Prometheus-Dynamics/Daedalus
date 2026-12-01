//! Zero-dependency host-side NDJSON session recorder ([`FleetLogWriter`]) and replayer
//! ([`replay_fleet_log`], [`replay_fleet_log_until`], [`read_fleet_log`]) for deterministic
//! offline multi-MCU telemetry replay and regression debugging.
//!
//! Each recorded packet is written as one self-contained RFC 8259 JSON line:
//! `{"now_ms":5800,"device_id":"board-a","payload_hex":"080101008002e0015241573805003c00"}\n`

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt::{self, Write as _};
use std::io::{self, BufRead, Write};

use crate::chip::ParamError;
use crate::fleet::FleetTelemetry;
use crate::param_host::{ChipWireFrame, decode_chip_frame};

/// One recorded wire packet entry from a [`FleetLogWriter`] NDJSON stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetLogEntry {
    pub now_ms: u64,
    pub device_id: String,
    pub payload: Vec<u8>,
}

/// Error returned while recording or replaying an NDJSON fleet telemetry log.
#[derive(Debug)]
pub enum FleetLogError {
    Io(io::Error),
    Parse { line: usize, reason: &'static str },
    Wire { line: usize, error: ParamError },
}

impl fmt::Display for FleetLogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "fleet log I/O error: {err}"),
            Self::Parse { line, reason } => write!(f, "fleet log line {line}: {reason}"),
            Self::Wire { line, error } => write!(f, "fleet log line {line}: wire {error:?}"),
        }
    }
}

impl std::error::Error for FleetLogError {}

impl From<io::Error> for FleetLogError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

/// Formats one deterministic NDJSON packet record (without trailing newline).
pub fn format_log_line(now_ms: u64, device_id: &str, payload: &[u8]) -> String {
    let mut out = String::with_capacity(48 + device_id.len() + payload.len() * 2);
    let _ = write!(out, "{{\"now_ms\":{now_ms},\"device_id\":");
    write_json_str(&mut out, device_id);
    out.push_str(",\"payload_hex\":\"");
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &b in payload {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 0x0f)] as char);
    }
    out.push_str("\"}");
    out
}

/// Parses one NDJSON packet record produced by [`format_log_line`] or [`FleetLogWriter::record`].
pub fn parse_log_line(line: &str) -> Result<FleetLogEntry, &'static str> {
    let mut p = LineParser::new(line);
    p.expect(b'{')?;
    let mut now_ms: Option<u64> = None;
    let mut device_id: Option<String> = None;
    let mut payload: Option<Vec<u8>> = None;

    p.skip_ws();
    if p.peek() == Some(b'}') {
        return Err("empty record");
    }
    loop {
        let key = p.parse_str()?;
        p.expect(b':')?;
        match key.as_str() {
            "now_ms" => {
                if now_ms.is_some() {
                    return Err("duplicate now_ms");
                }
                now_ms = Some(p.parse_u64()?);
            }
            "device_id" => {
                if device_id.is_some() {
                    return Err("duplicate device_id");
                }
                device_id = Some(p.parse_str()?);
            }
            "payload_hex" => {
                if payload.is_some() {
                    return Err("duplicate payload_hex");
                }
                let hex = p.parse_str()?;
                payload = Some(decode_hex(&hex)?);
            }
            _ => return Err("unknown field"),
        }
        p.skip_ws();
        match p.bump() {
            Some(b',') => continue,
            Some(b'}') => break,
            _ => return Err("expected ',' or '}'"),
        }
    }
    p.skip_ws();
    if !p.is_eof() {
        return Err("trailing characters");
    }
    Ok(FleetLogEntry {
        now_ms: now_ms.ok_or("missing now_ms")?,
        device_id: device_id.ok_or("missing device_id")?,
        payload: payload.ok_or("missing payload_hex")?,
    })
}

/// NDJSON session recorder writing `(now_ms, device_id, payload_hex)` lines into any
/// [`std::io::Write`] sink.
pub struct FleetLogWriter<W> {
    writer: W,
    recorded: u64,
}

impl<W: Write> FleetLogWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            recorded: 0,
        }
    }

    /// Writes one NDJSON packet line for `(now_ms, device_id, payload)`.
    pub fn record(&mut self, now_ms: u64, device_id: &str, payload: &[u8]) -> io::Result<()> {
        let line = format_log_line(now_ms, device_id, payload);
        self.writer.write_all(line.as_bytes())?;
        self.writer.write_all(b"\n")?;
        self.recorded = self.recorded.saturating_add(1);
        Ok(())
    }

    /// Live tap: decodes and ingests `payload` into `fleet` AND records the raw packet line if
    /// decoding succeeds.
    pub fn record_and_ingest(
        &mut self,
        fleet: &mut FleetTelemetry,
        now_ms: u64,
        device_id: &str,
        payload: &[u8],
    ) -> Result<ChipWireFrame, FleetLogError> {
        let line_no = usize::try_from(self.recorded.saturating_add(1)).unwrap_or(usize::MAX);
        let frame = fleet
            .ingest_bytes(device_id, now_ms, payload)
            .map_err(|error| FleetLogError::Wire {
                line: line_no,
                error,
            })?;
        self.record(now_ms, device_id, payload)?;
        Ok(frame)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }

    pub fn recorded_count(&self) -> u64 {
        self.recorded
    }

    pub fn into_inner(self) -> W {
        self.writer
    }
}

/// Reads and parses all non-empty NDJSON packet records from `reader`.
pub fn read_fleet_log<R: BufRead>(reader: R) -> Result<Vec<FleetLogEntry>, FleetLogError> {
    let mut entries = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res?;
        if line.trim().is_empty() {
            continue;
        }
        let entry = parse_log_line(&line).map_err(|reason| FleetLogError::Parse {
            line: idx + 1,
            reason,
        })?;
        entries.push(entry);
    }
    Ok(entries)
}

/// Replays every non-empty NDJSON packet record from `reader` into `fleet`, returning the number
/// of frames ingested.
pub fn replay_fleet_log<R: BufRead>(
    reader: R,
    fleet: &mut FleetTelemetry,
) -> Result<usize, FleetLogError> {
    replay_fleet_log_until(reader, fleet, u64::MAX)
}

/// Time-travel replayer: replays non-empty NDJSON packet records with `entry.now_ms <= max_ms`
/// from `reader` into `fleet`, returning the number of frames ingested.
pub fn replay_fleet_log_until<R: BufRead>(
    reader: R,
    fleet: &mut FleetTelemetry,
    max_ms: u64,
) -> Result<usize, FleetLogError> {
    let mut replayed = 0usize;
    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res?;
        if line.trim().is_empty() {
            continue;
        }
        let line_no = idx + 1;
        let entry = parse_log_line(&line).map_err(|reason| FleetLogError::Parse {
            line: line_no,
            reason,
        })?;
        if entry.now_ms > max_ms {
            continue;
        }
        fleet
            .ingest_bytes(&entry.device_id, entry.now_ms, &entry.payload)
            .map_err(|error| FleetLogError::Wire {
                line: line_no,
                error,
            })?;
        replayed += 1;
    }
    Ok(replayed)
}

/// Filters log entries to those belonging to `device_id`, preserving chronological order.
pub fn filter_by_device(entries: &[FleetLogEntry], device_id: &str) -> Vec<FleetLogEntry> {
    entries
        .iter()
        .filter(|e| e.device_id == device_id)
        .cloned()
        .collect()
}

/// Slices log entries whose `now_ms` falls within the inclusive `[start_ms, end_ms]` window.
pub fn slice_time_range(
    entries: &[FleetLogEntry],
    start_ms: u64,
    end_ms: u64,
) -> Vec<FleetLogEntry> {
    entries
        .iter()
        .filter(|e| e.now_ms >= start_ms && e.now_ms <= end_ms)
        .cloned()
        .collect()
}

/// Per-device telemetry summary extracted from a [`FleetLogEntry`] sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceLogSummary {
    pub device_id: String,
    pub frame_count: u64,
    pub first_ms: u64,
    pub last_ms: u64,
    pub duration_ms: u64,
    /// Map from wire tag byte (`0x01..=0x09`) to frame count observed for this device.
    pub tags_seen: BTreeMap<u8, u64>,
    pub peak_chip_temp_c_x10: Option<i16>,
    pub peak_sensor_temp_c_x10: Option<i16>,
    pub peak_power_mw: Option<u32>,
    pub max_energy_uwh: Option<u32>,
    pub total_drops: u64,
    pub total_faults: u64,
}

/// Aggregated multi-device summary over an NDJSON fleet telemetry log.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetLogSummary {
    pub frame_count: u64,
    pub first_ms: Option<u64>,
    pub last_ms: Option<u64>,
    pub duration_ms: u64,
    pub devices: BTreeMap<String, DeviceLogSummary>,
    pub total_drops: u64,
    pub total_faults: u64,
    pub peak_chip_temp_c_x10: Option<i16>,
    pub peak_power_mw: Option<u32>,
}

/// Summarizes an in-memory slice of [`FleetLogEntry`] packets (for example after
/// [`filter_by_device`] or [`slice_time_range`]) into a deterministic [`FleetLogSummary`].
pub fn summarize(entries: &[FleetLogEntry]) -> Result<FleetLogSummary, FleetLogError> {
    let mut summary = FleetLogSummary::default();
    let mut prev_drops: BTreeMap<String, u32> = BTreeMap::new();
    let mut prev_faults: BTreeMap<String, u32> = BTreeMap::new();

    for (idx, entry) in entries.iter().enumerate() {
        let frame = decode_chip_frame(&entry.payload).map_err(|error| FleetLogError::Wire {
            line: idx + 1,
            error,
        })?;
        let tag = entry.payload[0];

        summary.frame_count = summary.frame_count.saturating_add(1);
        summary.first_ms = Some(match summary.first_ms {
            Some(prev) => prev.min(entry.now_ms),
            None => entry.now_ms,
        });
        summary.last_ms = Some(match summary.last_ms {
            Some(prev) => prev.max(entry.now_ms),
            None => entry.now_ms,
        });

        let device = summary
            .devices
            .entry(entry.device_id.clone())
            .or_insert_with(|| DeviceLogSummary {
                device_id: entry.device_id.clone(),
                frame_count: 0,
                first_ms: entry.now_ms,
                last_ms: entry.now_ms,
                duration_ms: 0,
                tags_seen: BTreeMap::new(),
                peak_chip_temp_c_x10: None,
                peak_sensor_temp_c_x10: None,
                peak_power_mw: None,
                max_energy_uwh: None,
                total_drops: 0,
                total_faults: 0,
            });
        device.frame_count = device.frame_count.saturating_add(1);
        device.first_ms = device.first_ms.min(entry.now_ms);
        device.last_ms = device.last_ms.max(entry.now_ms);
        device.duration_ms = device.last_ms.saturating_sub(device.first_ms);
        *device.tags_seen.entry(tag).or_insert(0) += 1;

        match frame {
            ChipWireFrame::DeviceStats(s) => {
                if let Some(t) = s.temp_c_x10() {
                    update_peak_i16(&mut device.peak_chip_temp_c_x10, t);
                    update_peak_i16(&mut summary.peak_chip_temp_c_x10, t);
                }
                let delta = reboot_aware_delta(&mut prev_drops, &entry.device_id, s.drop_count);
                device.total_drops = device.total_drops.saturating_add(delta);
                summary.total_drops = summary.total_drops.saturating_add(delta);
            }
            ChipWireFrame::SystemMetrics(sys) => {
                if let Some(t) = sys.chip_temp_c_x10() {
                    update_peak_i16(&mut device.peak_chip_temp_c_x10, t);
                    update_peak_i16(&mut summary.peak_chip_temp_c_x10, t);
                }
                if let Some(t) = sys.sensor_temp_c_x10() {
                    update_peak_i16(&mut device.peak_sensor_temp_c_x10, t);
                }
            }
            ChipWireFrame::PowerMetrics(pwr) => {
                let peak = pwr.power_mw.max(pwr.peak_power_mw);
                update_peak_u32(&mut device.peak_power_mw, peak);
                update_peak_u32(&mut summary.peak_power_mw, peak);
                update_peak_u32(&mut device.max_energy_uwh, pwr.energy_uwh);
            }
            ChipWireFrame::FaultLog(rep) => {
                let delta =
                    reboot_aware_delta(&mut prev_faults, &entry.device_id, rep.total_recorded);
                device.total_faults = device.total_faults.saturating_add(delta);
                summary.total_faults = summary.total_faults.saturating_add(delta);
            }
            ChipWireFrame::StageMetrics(_)
            | ChipWireFrame::PipelineBudget(_)
            | ChipWireFrame::ParamSnapshot(_)
            | ChipWireFrame::ParamPatch(_)
            | ChipWireFrame::StreamInfo(_)
            | ChipWireFrame::LinkMetrics(_)
            | ChipWireFrame::SensorMetrics(_)
            | ChipWireFrame::BootMetrics(_)
            | ChipWireFrame::CameraMetrics(_)
            | ChipWireFrame::VisionMetrics(_)
            | ChipWireFrame::StageTimeline(_)
            | ChipWireFrame::PoseMetrics(_)
            | ChipWireFrame::CycleProfile(_)
            | ChipWireFrame::FlowMetrics(_)
            | ChipWireFrame::DisplayMetrics(_)
            | ChipWireFrame::StereoMetrics(_)
            | ChipWireFrame::ColorBlobMetrics(_)
            | ChipWireFrame::VisualOdometryMetrics(_)
            | ChipWireFrame::Camera3aMetrics(_)
            | ChipWireFrame::MultiTagPoseMetrics(_)
            | ChipWireFrame::SafetyWatchdogMetrics(_)
            | ChipWireFrame::PowerBudgetMetrics(_) => {}
        }
    }

    if let (Some(first), Some(last)) = (summary.first_ms, summary.last_ms) {
        summary.duration_ms = last.saturating_sub(first);
    }
    Ok(summary)
}

/// Reads and summarizes an NDJSON fleet log stream directly into a [`FleetLogSummary`].
pub fn summarize_reader<R: BufRead>(reader: R) -> Result<FleetLogSummary, FleetLogError> {
    let entries = read_fleet_log(reader)?;
    summarize(&entries)
}

const SUMMARY_HEADERS: [&str; 8] = [
    "DEVICE", "FRAMES", "DUR_ms", "TAGS", "PEAK_T_C", "PEAK_mW", "DROPS", "FAULTS",
];

impl FleetLogSummary {
    fn formatted_rows(&self) -> Vec<[String; 8]> {
        self.devices
            .values()
            .map(|d| {
                let tags = fmt_tags(&d.tags_seen);
                let peak_t = match d.peak_chip_temp_c_x10 {
                    Some(t) => fmt_signed_tenths(i32::from(t)),
                    None => "-".to_string(),
                };
                let peak_mw = match d.peak_power_mw {
                    Some(p) => format!("{p}"),
                    None => "-".to_string(),
                };
                [
                    d.device_id.clone(),
                    format!("{}", d.frame_count),
                    format!("{}", d.duration_ms),
                    tags,
                    peak_t,
                    peak_mw,
                    format!("{}", d.total_drops),
                    format!("{}", d.total_faults),
                ]
            })
            .collect()
    }

    /// Renders a deterministic, column-aligned ASCII summary table sorted by `device_id`.
    pub fn format_table(&self) -> String {
        let rows = self.formatted_rows();
        let mut widths = SUMMARY_HEADERS.map(str::len);
        for row in &rows {
            for (w, cell) in widths.iter_mut().zip(row.iter()) {
                *w = (*w).max(cell.len());
            }
        }
        let mut out = String::new();
        write_summary_ascii_row(&mut out, &SUMMARY_HEADERS, &widths);
        for row in &rows {
            let refs = core::array::from_fn(|i| row[i].as_str());
            write_summary_ascii_row(&mut out, &refs, &widths);
        }
        out
    }

    /// Renders a deterministic GitHub-Flavored Markdown summary table sorted by `device_id`.
    pub fn format_markdown(&self) -> String {
        let rows = self.formatted_rows();
        let mut out = String::new();
        out.push('|');
        for h in SUMMARY_HEADERS {
            let _ = write!(out, " {h} |");
        }
        out.push_str("\n| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |\n");
        for row in &rows {
            out.push('|');
            for cell in row {
                let _ = write!(out, " {cell} |");
            }
            out.push('\n');
        }
        out
    }

    /// Renders a deterministic RFC 8259 JSON summary (zero external crates).
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        let _ = write!(out, "{{\"frame_count\":{},\"first_ms\":", self.frame_count);
        write_opt_u64(&mut out, self.first_ms);
        out.push_str(",\"last_ms\":");
        write_opt_u64(&mut out, self.last_ms);
        let _ = write!(
            out,
            ",\"duration_ms\":{},\"total_drops\":{},\"total_faults\":{},\"peak_chip_temp_c_x10\":",
            self.duration_ms, self.total_drops, self.total_faults
        );
        write_opt_i16(&mut out, self.peak_chip_temp_c_x10);
        out.push_str(",\"peak_power_mw\":");
        write_opt_u32(&mut out, self.peak_power_mw);
        out.push_str(",\"devices\":[");
        for (idx, d) in self.devices.values().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"device_id\":");
            write_json_str(&mut out, &d.device_id);
            let _ = write!(
                out,
                ",\"frame_count\":{},\"first_ms\":{},\"last_ms\":{},\"duration_ms\":{},\"tags_seen\":{{",
                d.frame_count, d.first_ms, d.last_ms, d.duration_ms
            );
            for (t_idx, (&tag, &cnt)) in d.tags_seen.iter().enumerate() {
                if t_idx > 0 {
                    out.push(',');
                }
                let _ = write!(out, "\"0x{tag:02x}\":{cnt}");
            }
            out.push_str("},\"peak_chip_temp_c_x10\":");
            write_opt_i16(&mut out, d.peak_chip_temp_c_x10);
            out.push_str(",\"peak_sensor_temp_c_x10\":");
            write_opt_i16(&mut out, d.peak_sensor_temp_c_x10);
            out.push_str(",\"peak_power_mw\":");
            write_opt_u32(&mut out, d.peak_power_mw);
            out.push_str(",\"max_energy_uwh\":");
            write_opt_u32(&mut out, d.max_energy_uwh);
            let _ = write!(
                out,
                ",\"total_drops\":{},\"total_faults\":{}}}",
                d.total_drops, d.total_faults
            );
        }
        out.push_str("]}");
        out
    }
}

fn reboot_aware_delta(prev: &mut BTreeMap<String, u32>, device_id: &str, cur: u32) -> u64 {
    let delta = match prev.get(device_id).copied() {
        Some(p) if cur >= p => u64::from(cur - p),
        Some(_) => u64::from(cur),
        None => u64::from(cur),
    };
    prev.insert(device_id.to_string(), cur);
    delta
}

fn update_peak_i16(slot: &mut Option<i16>, value: i16) {
    *slot = Some(match *slot {
        Some(prev) => prev.max(value),
        None => value,
    });
}

fn update_peak_u32(slot: &mut Option<u32>, value: u32) {
    *slot = Some(match *slot {
        Some(prev) => prev.max(value),
        None => value,
    });
}

fn fmt_tags(tags: &BTreeMap<u8, u64>) -> String {
    let mut out = String::new();
    for (idx, &tag) in tags.keys().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "0x{tag:02x}");
    }
    out
}

fn fmt_signed_tenths(value_x10: i32) -> String {
    if value_x10 < 0 {
        let mag = value_x10.unsigned_abs();
        format!("-{}.{}", mag / 10, mag % 10)
    } else {
        format!("{}.{}", value_x10 / 10, value_x10 % 10)
    }
}

fn write_summary_ascii_row(out: &mut String, cells: &[&str; 8], widths: &[usize; 8]) {
    for (idx, (&cell, &width)) in cells.iter().zip(widths.iter()).enumerate() {
        if idx > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{cell:<width$}");
    }
    let trimmed = out.trim_end_matches(' ').len();
    out.truncate(trimmed);
    out.push('\n');
}

fn write_opt_u64(out: &mut String, v: Option<u64>) {
    match v {
        Some(n) => {
            let _ = write!(out, "{n}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_u32(out: &mut String, v: Option<u32>) {
    match v {
        Some(n) => {
            let _ = write!(out, "{n}");
        }
        None => out.push_str("null"),
    }
}

fn write_opt_i16(out: &mut String, v: Option<i16>) {
    match v {
        Some(n) => {
            let _ = write!(out, "{n}");
        }
        None => out.push_str("null"),
    }
}

fn write_json_str(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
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

fn hex_nibble(b: u8) -> Result<u8, &'static str> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err("invalid hex digit"),
    }
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err("odd hex length");
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

struct LineParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> LineParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, expected: u8) -> Result<(), &'static str> {
        self.skip_ws();
        match self.bump() {
            Some(b) if b == expected => Ok(()),
            _ => Err("unexpected token"),
        }
    }

    fn parse_u64(&mut self) -> Result<u64, &'static str> {
        self.skip_ws();
        let start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == start {
            return Err("expected unsigned integer");
        }
        let s = core::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| "invalid utf8")?;
        s.parse::<u64>().map_err(|_| "u64 overflow")
    }

    fn parse_str(&mut self) -> Result<String, &'static str> {
        self.expect(b'"')?;
        let mut out = String::new();
        while let Some(b) = self.bump() {
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self.bump().ok_or("truncated escape")?;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hex = self
                                .bytes
                                .get(self.pos..self.pos + 4)
                                .ok_or("truncated unicode escape")?;
                            self.pos += 4;
                            let hex_str = core::str::from_utf8(hex).map_err(|_| "invalid utf8")?;
                            let code = u32::from_str_radix(hex_str, 16)
                                .map_err(|_| "invalid unicode escape")?;
                            let ch = char::from_u32(code).ok_or("invalid unicode scalar")?;
                            out.push(ch);
                        }
                        _ => return Err("invalid string escape"),
                    }
                }
                c if c < 0x20 => return Err("unescaped control byte"),
                c => {
                    // Advance through multi-byte UTF-8 safely by checking remaining slice.
                    if c.is_ascii() {
                        out.push(c as char);
                    } else {
                        let start = self.pos - 1;
                        let tail = core::str::from_utf8(&self.bytes[start..])
                            .map_err(|_| "invalid utf8")?;
                        let ch = tail.chars().next().ok_or("invalid utf8")?;
                        self.pos = start + ch.len_utf8();
                        out.push(ch);
                    }
                }
            }
        }
        Err("unterminated string")
    }
}
