//! Zero-dependency serial capture JSONL envelope parser and ingestion pipeline bridging live
//! UART capture streams (`{ts_ms, seq, port, serial, line}`) directly into [`FleetTelemetry`],
//! [`FleetLogEntry`] streams, anomaly detection, HTML timelines, and
//! [`crate::fleet_bench::FleetBenchTable`].

use alloc::string::{String, ToString};
use alloc::vec::Vec;
use std::io::BufRead;

use crate::fleet::FleetTelemetry;
use crate::fleet_log::{FleetLogEntry, FleetLogError};
pub use crate::fleet_serial_parse::parse_telemetry_line;
use crate::param_host::ChipWireFrame;

/// One decoded JSONL record from a host serial capture tool (`{ts_ms, seq, port, serial, line}`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerialCaptureRecord {
    pub ts_ms: u64,
    pub seq: u64,
    pub port: String,
    pub serial: String,
    pub device_id_override: Option<String>,
    pub line: String,
}

impl SerialCaptureRecord {
    /// Deterministic board identifier: explicit `device_id` -> non-empty `serial` -> non-empty
    /// `port` -> `"serial-0"`.
    pub fn device_id(&self) -> &str {
        if let Some(id) = self.device_id_override.as_deref()
            && !id.is_empty()
        {
            return id;
        }
        if !self.serial.is_empty() {
            return &self.serial;
        }
        if !self.port.is_empty() {
            return &self.port;
        }
        "serial-0"
    }
}

/// Summary and canonical wire-encoded [`FleetLogEntry`] stream produced by
/// [`crate::param_host::FleetLog::ingest_serial_jsonl`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SerialIngestSummary {
    pub lines_read: usize,
    pub telemetry_lines: usize,
    pub frames_emitted: usize,
    pub entries: Vec<FleetLogEntry>,
}

/// Parses one JSONL serial capture envelope (`{"ts_ms":...,"seq":...,"port":...,"serial":...,"line":...}`)
/// without external JSON crates.
pub fn parse_serial_jsonl_line(raw: &str) -> Result<SerialCaptureRecord, &'static str> {
    let mut p = JsonParser::new(raw.as_bytes());
    p.skip_ws();
    p.expect_byte(b'{')?;
    p.skip_ws();

    let mut ts_ms: Option<u64> = None;
    let mut seq: u64 = 0;
    let mut port = String::new();
    let mut serial = String::new();
    let mut device_id_override: Option<String> = None;
    let mut line: Option<String> = None;

    if p.peek() != Some(b'}') {
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.expect_byte(b':')?;
            p.skip_ws();
            match key.as_str() {
                "ts_ms" => ts_ms = Some(p.parse_u64()?),
                "seq" => seq = p.parse_u64()?,
                "port" => port = p.parse_string()?,
                "serial" => serial = p.parse_string()?,
                "device_id" => device_id_override = Some(p.parse_string()?),
                "line" => line = Some(p.parse_string()?),
                _ => p.skip_value()?,
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => break,
                _ => return Err("expected ',' or '}' in serial JSONL record"),
            }
        }
    }
    p.expect_byte(b'}')?;
    p.skip_ws();
    if p.pos != p.buf.len() {
        return Err("trailing characters after JSONL object");
    }
    Ok(SerialCaptureRecord {
        ts_ms: ts_ms.ok_or("missing required ts_ms field")?,
        seq,
        port,
        serial,
        device_id_override,
        line: line.ok_or("missing required line field")?,
    })
}

/// Streams a serial capture JSONL reader (`{ts_ms, seq, port, serial, line}`), parses firmware
/// telemetry lines into canonical wire-encoded [`FleetLogEntry`] records, and optionally ingests
/// every decoded frame into a live [`FleetTelemetry`] aggregator.
pub fn ingest_serial_jsonl<R: BufRead>(
    reader: R,
    mut fleet: Option<&mut FleetTelemetry>,
) -> Result<SerialIngestSummary, FleetLogError> {
    let mut summary = SerialIngestSummary::default();
    let mut scratch = [0u8; 128];

    for (idx, line_res) in reader.lines().enumerate() {
        let raw = line_res?;
        if raw.trim().is_empty() {
            continue;
        }
        summary.lines_read += 1;
        let rec = parse_serial_jsonl_line(&raw).map_err(|reason| FleetLogError::Parse {
            line: idx + 1,
            reason,
        })?;
        let frames = parse_telemetry_line(&rec.line);
        if frames.is_empty() {
            continue;
        }
        summary.telemetry_lines += 1;
        let dev_id = rec.device_id().to_string();

        for frame in frames {
            if let Some(len) = encode_frame(&frame, &mut scratch) {
                summary.entries.push(FleetLogEntry {
                    now_ms: rec.ts_ms,
                    device_id: dev_id.clone(),
                    payload: scratch[..len].to_vec(),
                });
                summary.frames_emitted += 1;
            }
            if let Some(f) = fleet.as_deref_mut() {
                f.ingest(&dev_id, rec.ts_ms, frame);
            }
        }
    }
    Ok(summary)
}

pub(crate) fn encode_frame(frame: &ChipWireFrame, buf: &mut [u8]) -> Option<usize> {
    match frame {
        ChipWireFrame::DeviceStats(s) => s.encode(buf).ok(),
        ChipWireFrame::SystemMetrics(s) => s.encode(buf).ok(),
        ChipWireFrame::StreamInfo(s) => s.encode(buf).ok(),
        ChipWireFrame::PowerMetrics(p) => p.encode(buf).ok(),
        ChipWireFrame::BootMetrics(b) => b.encode(buf).ok(),
        ChipWireFrame::CameraMetrics(c) => c.encode(buf).ok(),
        ChipWireFrame::VisionMetrics(v) => v.encode(buf).ok(),
        ChipWireFrame::StageTimeline(t) => t.encode(buf).ok(),
        ChipWireFrame::PoseMetrics(p) => p.encode(buf).ok(),
        ChipWireFrame::CycleProfile(c) => c.encode(buf).ok(),
        ChipWireFrame::FlowMetrics(f) => f.encode(buf).ok(),
        ChipWireFrame::DisplayMetrics(d) => d.encode(buf).ok(),
        ChipWireFrame::StereoMetrics(s) => s.encode(buf).ok(),
        ChipWireFrame::ColorBlobMetrics(c) => c.encode(buf).ok(),
        ChipWireFrame::VisualOdometryMetrics(v) => v.encode(buf).ok(),
        ChipWireFrame::Camera3aMetrics(c) => c.encode(buf).ok(),
        ChipWireFrame::MultiTagPoseMetrics(m) => m.encode(buf).ok(),
        ChipWireFrame::SafetyWatchdogMetrics(s) => s.encode(buf).ok(),
        ChipWireFrame::PowerBudgetMetrics(p) => p.encode(buf).ok(),
        _ => None,
    }
}

pub(crate) struct JsonParser<'a> {
    buf: &'a [u8],
    pub(crate) pos: usize,
}

impl<'a> JsonParser<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn is_eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    pub(crate) fn peek(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }

    pub(crate) fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    pub(crate) fn expect_byte(&mut self, expected: u8) -> Result<(), &'static str> {
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            Err("unexpected JSON token")
        }
    }

    pub(crate) fn parse_u64(&mut self) -> Result<u64, &'static str> {
        let start = self.pos;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == start {
            return Err("expected unsigned integer in JSON");
        }
        let s = core::str::from_utf8(&self.buf[start..self.pos]).map_err(|_| "invalid utf8")?;
        s.parse::<u64>().map_err(|_| "integer overflow in JSON")
    }

    pub(crate) fn parse_opt_u64(&mut self) -> Result<Option<u64>, &'static str> {
        self.skip_ws();
        if self.buf[self.pos..].starts_with(b"null") {
            self.pos += 4;
            return Ok(None);
        }
        self.parse_u64().map(Some)
    }

    pub(crate) fn parse_opt_string(&mut self) -> Result<Option<String>, &'static str> {
        self.skip_ws();
        if self.buf[self.pos..].starts_with(b"null") {
            self.pos += 4;
            return Ok(None);
        }
        self.parse_string().map(Some)
    }

    pub(crate) fn parse_string(&mut self) -> Result<String, &'static str> {
        self.expect_byte(b'"')?;
        let mut out = String::new();
        while self.pos < self.buf.len() {
            let b = self.buf[self.pos];
            self.pos += 1;
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    if self.pos >= self.buf.len() {
                        return Err("unterminated escape in JSON string");
                    }
                    let esc = self.buf[self.pos];
                    self.pos += 1;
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
                            if self.pos + 4 > self.buf.len() {
                                return Err("short unicode escape");
                            }
                            let hex = core::str::from_utf8(&self.buf[self.pos..self.pos + 4])
                                .map_err(|_| "invalid utf8")?;
                            let code = u32::from_str_radix(hex, 16)
                                .map_err(|_| "invalid unicode escape")?;
                            self.pos += 4;
                            out.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
                        }
                        _ => return Err("unknown JSON escape"),
                    }
                }
                _ => {
                    let ch = core::str::from_utf8(&self.buf[self.pos - 1..])
                        .ok()
                        .and_then(|s| s.chars().next())
                        .ok_or("invalid utf8 in JSON string")?;
                    self.pos += ch.len_utf8() - 1;
                    out.push(ch);
                }
            }
        }
        Err("unterminated JSON string")
    }

    pub(crate) fn skip_value(&mut self) -> Result<(), &'static str> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => {
                let _ = self.parse_string()?;
                Ok(())
            }
            Some(b'{') => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    let _ = self.parse_string()?;
                    self.skip_ws();
                    self.expect_byte(b':')?;
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("malformed nested JSON object"),
                    }
                }
            }
            Some(b'[') => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("malformed nested JSON array"),
                    }
                }
            }
            Some(_) => {
                while let Some(b) = self.peek() {
                    if matches!(b, b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
                        break;
                    }
                    self.pos += 1;
                }
                Ok(())
            }
            None => Err("unexpected EOF in JSON value"),
        }
    }
}
