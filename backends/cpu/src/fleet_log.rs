//! Zero-dependency host-side NDJSON session recorder ([`FleetLogWriter`]) and replayer
//! ([`replay_fleet_log`], [`replay_fleet_log_until`], [`read_fleet_log`]) for deterministic
//! offline multi-MCU telemetry replay and regression debugging.
//!
//! Each recorded packet is written as one self-contained RFC 8259 JSON line:
//! `{"now_ms":5800,"device_id":"board-a","payload_hex":"080101008002e0015241573805003c00"}\n`

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::{self, Write as _};
use std::io::{self, BufRead, Write};

use crate::chip::ParamError;
use crate::fleet::FleetTelemetry;
use crate::param_host::ChipWireFrame;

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
