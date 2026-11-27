//! Zero-alloc, zero-`core::fmt`, zero-float, zero-64-bit-division `#![no_std]` embedded HTTP/1.1
//! request parser and compact JSON / SSE status response framer for bare-metal MCUs.
//!
//! Recognizes the fixed route set `GET /`, `GET /api/status`, `GET /events`, and
//! `GET /assets/<path>` (strictly rejecting path traversal, percent-encoding, backslashes, NUL
//! bytes, and non-GET methods), and serializes HTTP/1.1 responses, SSE frames, and compact
//! single-line board status JSON (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`) directly
//! into caller-owned byte slices.

use super::camera::CameraMetrics;
use super::display::DisplayMetrics;
use super::stats::DeviceStats;
use super::system_metrics::SystemMetrics;
use super::vision::VisionMetrics;
pub use super::web_frame_metrics::write_openmetrics_no_std;

/// Maximum request-line length accepted by [`parse_http_request`] (prevents unbounded scanning).
pub const MAX_REQUEST_LINE_LEN: usize = 256;
/// Standard OpenMetrics 1.0 `Content-Type` header value.
pub const OPENMETRICS_CONTENT_TYPE: &str =
    "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// Decoded parameter control update from `POST /api/param?id=<u16>&val=<i32>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ParamCommand {
    /// Tunable parameter identifier (`0..=65535`).
    pub id: u16,
    /// Signed 32-bit integer parameter value (`i32::MIN..=i32::MAX`).
    pub value: i32,
}

/// Parsed HTTP/1.1 route recognized by [`parse_http_request`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpRoute<'a> {
    /// `GET /` (main embedded status page).
    Index,
    /// `GET /api/status` (compact single-line JSON board telemetry).
    ApiStatus,
    /// `GET /metrics` (zero-`core::fmt` OpenMetrics 1.0 text exposition).
    Metrics,
    /// `GET /events` (Server-Sent Events live telemetry stream).
    Events,
    /// `GET /assets/<path>` with a validated, traversal-free relative asset path.
    Asset(&'a str),
    /// `POST /api/param?id=<u16>&val=<i32>` live parameter control command.
    SetParam(ParamCommand),
}

/// Errors returned by [`parse_http_request`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum HttpParseError {
    /// Request line is not yet terminated by `\r\n` (wait for more bytes).
    Incomplete,
    /// Malformed HTTP/1.1 syntax, unsupported version, or disallowed path traversal.
    BadRequest,
    /// Valid HTTP/1.1 request with a method other than `GET`.
    MethodNotAllowed,
    /// Valid `GET` request targeting an unknown route.
    NotFound,
}

/// Supported HTTP/1.1 response status codes for [`write_http_head`] and [`write_http_response`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum HttpStatus {
    Ok200,
    BadRequest400,
    NotFound404,
    MethodNotAllowed405,
    NotImplemented501,
}

impl HttpStatus {
    #[inline]
    pub const fn status_line(self) -> &'static [u8] {
        match self {
            Self::Ok200 => b"HTTP/1.1 200 OK\r\n",
            Self::BadRequest400 => b"HTTP/1.1 400 Bad Request\r\n",
            Self::NotFound404 => b"HTTP/1.1 404 Not Found\r\n",
            Self::MethodNotAllowed405 => b"HTTP/1.1 405 Method Not Allowed\r\n",
            Self::NotImplemented501 => b"HTTP/1.1 501 Not Implemented\r\n",
        }
    }
}

/// Caller output buffer was too small to hold the encoded HTTP, SSE, or JSON frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct WebFrameError;

/// Parses the request line of an incoming HTTP/1.1 request with zero allocations.
///
/// Recognizes `GET /`, `GET /api/status`, `GET /metrics`, `GET /events`, `GET /assets/<path>`,
/// and `POST /api/param?id=<u16>&val=<i32>`. Rejects unsupported methods with
/// [`HttpParseError::MethodNotAllowed`], unknown paths with [`HttpParseError::NotFound`], and
/// traversal (`..`, `\`, `%`, NUL, `//`, empty asset path) or malformed syntax with
/// [`HttpParseError::BadRequest`].
pub fn parse_http_request(buf: &[u8]) -> Result<HttpRoute<'_>, HttpParseError> {
    let scan_len = if buf.len() > MAX_REQUEST_LINE_LEN {
        MAX_REQUEST_LINE_LEN
    } else {
        buf.len()
    };
    let line_end = match find_crlf(&buf[..scan_len]) {
        Some(pos) => pos,
        None => {
            return if buf.len() >= MAX_REQUEST_LINE_LEN {
                Err(HttpParseError::BadRequest)
            } else {
                Err(HttpParseError::Incomplete)
            };
        }
    };
    let line = &buf[..line_end];

    let sp1 = find_byte(line, b' ').ok_or(HttpParseError::BadRequest)?;
    let method = &line[..sp1];
    let rest = &line[sp1 + 1..];
    let sp2 = find_byte(rest, b' ').ok_or(HttpParseError::BadRequest)?;
    let raw_target = &rest[..sp2];
    let version = &rest[sp2 + 1..];

    if version != b"HTTP/1.1" && version != b"HTTP/1.0" {
        return Err(HttpParseError::BadRequest);
    }
    if method.is_empty() || !is_ascii_upper_token(method) {
        return Err(HttpParseError::BadRequest);
    }
    if raw_target.is_empty() || raw_target[0] != b'/' {
        return Err(HttpParseError::BadRequest);
    }

    // Reject control chars / NUL across the entire request target.
    for &b in raw_target {
        if !(0x21..0x7f).contains(&b) {
            return Err(HttpParseError::BadRequest);
        }
    }
    let (path_bytes, query_bytes) = match find_byte(raw_target, b'?') {
        Some(q) => (&raw_target[..q], Some(&raw_target[q + 1..])),
        None => (raw_target, None),
    };

    if method == b"POST" {
        if path_bytes == b"/api/param" {
            let q = query_bytes.ok_or(HttpParseError::BadRequest)?;
            return Ok(HttpRoute::SetParam(parse_param_query(q)?));
        }
        return Err(HttpParseError::MethodNotAllowed);
    }
    if method != b"GET" {
        return Err(HttpParseError::MethodNotAllowed);
    }

    if path_bytes == b"/" {
        return Ok(HttpRoute::Index);
    }
    if path_bytes == b"/api/status" {
        return Ok(HttpRoute::ApiStatus);
    }
    if path_bytes == b"/metrics" {
        return Ok(HttpRoute::Metrics);
    }
    if path_bytes == b"/events" {
        return Ok(HttpRoute::Events);
    }
    if path_bytes == b"/api/param" {
        return Err(HttpParseError::MethodNotAllowed);
    }
    if let Some(asset) = path_bytes.strip_prefix(b"/assets/") {
        let asset_str = validate_asset_path(asset)?;
        return Ok(HttpRoute::Asset(asset_str));
    }

    // Reject obvious traversal attempts even on unknown paths.
    if contains_traversal(path_bytes) {
        return Err(HttpParseError::BadRequest);
    }
    Err(HttpParseError::NotFound)
}

/// Writes an HTTP/1.1 response header block (without body) into `out` using pure 32-bit integer
/// formatting (zero `core::fmt`, zero allocation). Useful when streaming static assets directly
/// from flash after the header.
pub fn write_http_head(
    out: &mut [u8],
    status: HttpStatus,
    content_type: &str,
    content_length: usize,
    cache_control: &str,
) -> Result<usize, WebFrameError> {
    let len_u32 = u32::try_from(content_length).map_err(|_| WebFrameError)?;
    let mut w = ByteWriter::new(out);
    w.bytes(status.status_line())?;
    w.bytes(b"Content-Type: ")?;
    w.bytes(content_type.as_bytes())?;
    w.bytes(b"\r\nContent-Length: ")?;
    w.u32(len_u32)?;
    w.bytes(b"\r\nCache-Control: ")?;
    w.bytes(cache_control.as_bytes())?;
    w.bytes(b"\r\nConnection: close\r\n\r\n")?;
    Ok(w.len())
}

/// Writes a complete HTTP/1.1 response (`headers + body`) into `out` with `Cache-Control: no-store`.
pub fn write_http_response(
    out: &mut [u8],
    status: HttpStatus,
    content_type: &str,
    body: &[u8],
) -> Result<usize, WebFrameError> {
    let hdr_len = write_http_head(out, status, content_type, body.len(), "no-store")?;
    let total = hdr_len.checked_add(body.len()).ok_or(WebFrameError)?;
    if total > out.len() {
        return Err(WebFrameError);
    }
    out[hdr_len..total].copy_from_slice(body);
    Ok(total)
}

/// Writes the HTTP/1.1 `text/event-stream` response header block for `GET /events`.
pub fn write_sse_headers(out: &mut [u8]) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n",
    )?;
    Ok(w.len())
}

/// Writes one zero-alloc Server-Sent Events frame (`id:`, `event:`, `data:`, terminated by `\n\n`)
/// into `out`. Strips any `\r` / `\n` from `event_name` to prevent SSE frame injection.
pub fn write_sse_data_frame(
    out: &mut [u8],
    event_id: u32,
    event_name: &str,
    json_body: &[u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"id: ")?;
    w.u32(event_id)?;
    w.bytes(b"\nevent: ")?;
    let mut wrote_ev = false;
    for &b in event_name.as_bytes() {
        if b != b'\r' && b != b'\n' {
            w.byte(b)?;
            wrote_ev = true;
        }
    }
    if !wrote_ev {
        w.bytes(b"fleet_status")?;
    }
    w.bytes(b"\ndata: ")?;
    w.bytes(json_body)?;
    w.bytes(b"\n\n")?;
    Ok(w.len())
}

/// Writes a compact single-line RFC 8259 JSON board-status snapshot directly into `out` with zero
/// heap allocations, zero `core::fmt`, zero soft-float, and zero 64-bit division.
///
/// Strictly exposes `AVG / P50 / P90 / P99 / MAX` latency (never `min`) alongside optional
/// [`SystemMetrics`], [`CameraMetrics`], [`VisionMetrics`], and [`DisplayMetrics`] sections.
pub fn write_status_json_no_std(
    out: &mut [u8],
    stats: &DeviceStats,
    system: Option<&SystemMetrics>,
    camera: Option<&CameraMetrics>,
    vision: Option<&VisionMetrics>,
    display: Option<&DisplayMetrics>,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"schema_version\":1,\"fps\":")?;
    w.tenths_u32(stats.fps_x10)?;
    w.bytes(b",\"latency_us\":{\"avg\":")?;
    w.u32(stats.avg_us)?;
    w.bytes(b",\"p50\":")?;
    w.u32(stats.p50_us)?;
    w.bytes(b",\"p90\":")?;
    w.u32(stats.p90_us)?;
    w.bytes(b",\"p99\":")?;
    w.u32(stats.p99_us)?;
    w.bytes(b",\"max\":")?;
    w.u32(stats.max_us)?;
    w.bytes(b"},\"heap_used_bytes\":")?;
    w.u32(stats.heap_used_bytes)?;
    w.bytes(b",\"heap_free_bytes\":")?;
    w.u32(stats.heap_free_bytes)?;
    w.bytes(b",\"uptime_s\":")?;
    w.u32(stats.uptime_s)?;
    w.bytes(b",\"frame_count\":")?;
    w.u32(stats.frame_count)?;
    w.bytes(b",\"drop_count\":")?;
    w.u32(stats.drop_count)?;
    w.bytes(b",\"temp_c\":")?;
    match stats.temp_c_x10() {
        Some(t) => w.signed_tenths(i32::from(t))?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"cpu_mhz\":")?;
    w.u32(u32::from(stats.cpu_mhz))?;
    w.bytes(b",\"active_cores\":")?;
    w.u32(u32::from(stats.active_cores))?;

    w.bytes(b",\"system\":")?;
    match system {
        Some(sys) => write_system_json(&mut w, sys)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"camera\":")?;
    match camera {
        Some(cam) => write_camera_json(&mut w, cam)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"vision\":")?;
    match vision {
        Some(vis) => write_vision_json(&mut w, vis)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"display\":")?;
    match display {
        Some(disp) => write_display_json(&mut w, disp)?,
        None => w.bytes(b"null")?,
    }
    w.byte(b'}')?;
    Ok(w.len())
}

/// Writes a compact zero-`core::fmt` JSON acknowledgement for a `POST /api/param` command:
/// `{"ok":true,"id":3,"val":-42}` on success, or `{"ok":false,"id":3,"val":-42,"error":2}` on
/// rejection.
pub fn write_param_ack_json_no_std(
    out: &mut [u8],
    cmd: ParamCommand,
    applied: bool,
    err_code: u16,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"ok\":")?;
    w.bool_lit(applied)?;
    w.bytes(b",\"id\":")?;
    w.u32(u32::from(cmd.id))?;
    w.bytes(b",\"val\":")?;
    w.i32(cmd.value)?;
    if !applied {
        w.bytes(b",\"error\":")?;
        w.u32(u32::from(err_code))?;
    }
    w.byte(b'}')?;
    Ok(w.len())
}

fn write_system_json(w: &mut ByteWriter<'_>, s: &SystemMetrics) -> Result<(), WebFrameError> {
    let count = usize::from(s.core_count).min(SystemMetrics::MAX_CORES);
    w.bytes(b"{\"core_count\":")?;
    w.u32(count as u32)?;
    w.bytes(b",\"core_permille\":[")?;
    for i in 0..count {
        if i > 0 {
            w.byte(b',')?;
        }
        w.u32(u32::from(s.core_permille[i]))?;
    }
    w.bytes(b"],\"sram_used_kb\":")?;
    w.u32(s.sram_used_kb)?;
    w.bytes(b",\"sram_total_kb\":")?;
    w.u32(s.sram_total_kb)?;
    w.bytes(b",\"psram_used_kb\":")?;
    w.u32(s.psram_used_kb)?;
    w.bytes(b",\"psram_total_kb\":")?;
    w.u32(s.psram_total_kb)?;
    w.bytes(b",\"chip_temp_c\":")?;
    match s.chip_temp_c_x10() {
        Some(t) => w.signed_tenths(i32::from(t))?,
        None => w.bytes(b"null")?,
    }
    w.byte(b'}')
}

fn write_camera_json(w: &mut ByteWriter<'_>, c: &CameraMetrics) -> Result<(), WebFrameError> {
    w.bytes(b"{\"width\":")?;
    w.u32(u32::from(c.width))?;
    w.bytes(b",\"height\":")?;
    w.u32(u32::from(c.height))?;
    w.bytes(b",\"fps\":")?;
    w.tenths_u32(u32::from(c.sensor_fps_x10))?;
    w.bytes(b",\"exposure_us\":")?;
    w.u32(c.exposure_us)?;
    w.bytes(b",\"gain_q8\":")?;
    w.u32(u32::from(c.gain_q8))?;
    w.bytes(b",\"mean_luma\":")?;
    w.u32(u32::from(c.mean_luma))?;
    w.bytes(b",\"csi_drops\":")?;
    w.u32(c.csi_drops)?;
    w.bytes(b",\"display_underruns\":")?;
    w.u32(c.display_underruns)?;
    w.byte(b'}')
}

fn write_vision_json(w: &mut ByteWriter<'_>, v: &VisionMetrics) -> Result<(), WebFrameError> {
    w.bytes(b"{\"width\":")?;
    w.u32(u32::from(v.width))?;
    w.bytes(b",\"height\":")?;
    w.u32(u32::from(v.height))?;
    w.bytes(b",\"mode\":\"")?;
    w.bytes(v.mode_str().as_bytes())?;
    w.bytes(b"\",\"full_us\":")?;
    w.u32(v.full_us)?;
    w.bytes(b",\"trk_us\":")?;
    w.u32(v.trk_us)?;
    w.bytes(b",\"detected\":")?;
    w.u32(u32::from(v.detected_count))?;
    w.bytes(b",\"poses\":")?;
    w.u32(u32::from(v.pose_count))?;
    w.bytes(b",\"relock_hits\":")?;
    w.u32(v.relock_hits)?;
    w.bytes(b",\"fallbacks\":")?;
    w.u32(v.fallback_count)?;
    w.bytes(b",\"subpx_err_x100\":")?;
    w.u32(u32::from(v.subpx_err_x100))?;
    w.byte(b'}')
}

fn write_display_json(w: &mut ByteWriter<'_>, d: &DisplayMetrics) -> Result<(), WebFrameError> {
    w.bytes(b"{\"panel_w\":")?;
    w.u32(u32::from(d.panel_w))?;
    w.bytes(b",\"panel_h\":")?;
    w.u32(u32::from(d.panel_h))?;
    w.bytes(b",\"refresh_hz_x10\":")?;
    w.u32(u32::from(d.refresh_hz_x10))?;
    w.bytes(b",\"backlight_permille\":")?;
    w.u32(u32::from(d.backlight_permille))?;
    w.bytes(b",\"draw_us\":")?;
    w.u32(d.draw_us)?;
    w.bytes(b",\"commit_us\":")?;
    w.u32(d.commit_us)?;
    w.bytes(b",\"vsync_wait_us\":")?;
    w.u32(d.vsync_wait_us)?;
    w.bytes(b",\"underruns\":")?;
    w.u32(u32::from(d.underruns))?;
    w.bytes(b",\"vsync_timeouts\":")?;
    w.u32(u32::from(d.vsync_timeouts))?;
    w.bytes(b",\"touch_x\":")?;
    w.u32(u32::from(d.touch_x))?;
    w.bytes(b",\"touch_y\":")?;
    w.u32(u32::from(d.touch_y))?;
    w.bytes(b",\"touch_active\":")?;
    w.bool_lit(d.is_touch_active())?;
    w.bytes(b",\"triple_buf\":")?;
    w.bool_lit(d.is_triple_buf())?;
    w.bytes(b",\"vsync_locked\":")?;
    w.bool_lit(d.is_vsync_locked())?;
    w.byte(b'}')
}

fn parse_param_query(mut query: &[u8]) -> Result<ParamCommand, HttpParseError> {
    let mut id: Option<u16> = None;
    let mut value: Option<i32> = None;
    while !query.is_empty() {
        let (part, rest) = match find_byte(query, b'&') {
            Some(pos) => (&query[..pos], &query[pos + 1..]),
            None => (query, &[][..]),
        };
        let eq = find_byte(part, b'=').ok_or(HttpParseError::BadRequest)?;
        let key = &part[..eq];
        let val = &part[eq + 1..];
        if key == b"id" {
            if id.is_some() {
                return Err(HttpParseError::BadRequest);
            }
            id = Some(parse_u16_ascii(val)?);
        } else if key == b"val" {
            if value.is_some() {
                return Err(HttpParseError::BadRequest);
            }
            value = Some(parse_i32_ascii(val)?);
        } else {
            return Err(HttpParseError::BadRequest);
        }
        query = rest;
    }
    Ok(ParamCommand {
        id: id.ok_or(HttpParseError::BadRequest)?,
        value: value.ok_or(HttpParseError::BadRequest)?,
    })
}

fn parse_u16_ascii(bytes: &[u8]) -> Result<u16, HttpParseError> {
    if bytes.is_empty() {
        return Err(HttpParseError::BadRequest);
    }
    let mut acc: u32 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(HttpParseError::BadRequest);
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(u32::from(b - b'0')))
            .ok_or(HttpParseError::BadRequest)?;
        if acc > u32::from(u16::MAX) {
            return Err(HttpParseError::BadRequest);
        }
    }
    Ok(acc as u16)
}

fn parse_i32_ascii(bytes: &[u8]) -> Result<i32, HttpParseError> {
    if bytes.is_empty() {
        return Err(HttpParseError::BadRequest);
    }
    let (neg, digits) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else if bytes[0] == b'+' {
        (false, &bytes[1..])
    } else {
        (false, bytes)
    };
    if digits.is_empty() {
        return Err(HttpParseError::BadRequest);
    }
    let limit: u32 = if neg {
        i32::MIN.unsigned_abs()
    } else {
        i32::MAX as u32
    };
    let mut acc: u32 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return Err(HttpParseError::BadRequest);
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(u32::from(b - b'0')))
            .ok_or(HttpParseError::BadRequest)?;
        if acc > limit {
            return Err(HttpParseError::BadRequest);
        }
    }
    if neg {
        if acc == i32::MIN.unsigned_abs() {
            Ok(i32::MIN)
        } else {
            Ok(-(acc as i32))
        }
    } else {
        Ok(acc as i32)
    }
}

fn validate_asset_path(bytes: &[u8]) -> Result<&str, HttpParseError> {
    if bytes.is_empty() || bytes[0] == b'/' || bytes[bytes.len() - 1] == b'/' {
        return Err(HttpParseError::BadRequest);
    }
    if contains_traversal(bytes) {
        return Err(HttpParseError::BadRequest);
    }
    let mut prev_slash = false;
    let mut seg_start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        let ok_char = b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'/');
        if !ok_char {
            return Err(HttpParseError::BadRequest);
        }
        if b == b'/' {
            if prev_slash || &bytes[seg_start..i] == b"." || &bytes[seg_start..i] == b".." {
                return Err(HttpParseError::BadRequest);
            }
            seg_start = i + 1;
            prev_slash = true;
        } else {
            prev_slash = false;
        }
    }
    let last = &bytes[seg_start..];
    if last.is_empty() || last == b"." || last == b".." {
        return Err(HttpParseError::BadRequest);
    }
    core::str::from_utf8(bytes).map_err(|_| HttpParseError::BadRequest)
}

fn contains_traversal(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' || b == b'%' || b == 0 {
            return true;
        }
        if b == b'.' && i + 1 < bytes.len() && bytes[i + 1] == b'.' {
            return true;
        }
        i += 1;
    }
    false
}

fn is_ascii_upper_token(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        if !bytes[i].is_ascii_uppercase() {
            return false;
        }
        i += 1;
    }
    true
}

fn find_byte(haystack: &[u8], needle: u8) -> Option<usize> {
    let mut i = 0;
    while i < haystack.len() {
        if haystack[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_crlf(haystack: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < haystack.len() {
        if haystack[i] == b'\r' && haystack[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

pub(super) struct ByteWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> ByteWriter<'a> {
    #[inline]
    pub(super) fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.pos
    }

    #[inline]
    pub(super) fn byte(&mut self, b: u8) -> Result<(), WebFrameError> {
        if self.pos < self.buf.len() {
            self.buf[self.pos] = b;
            self.pos += 1;
            Ok(())
        } else {
            Err(WebFrameError)
        }
    }

    #[inline]
    pub(super) fn bytes(&mut self, src: &[u8]) -> Result<(), WebFrameError> {
        let end = self.pos.checked_add(src.len()).ok_or(WebFrameError)?;
        if end > self.buf.len() {
            return Err(WebFrameError);
        }
        self.buf[self.pos..end].copy_from_slice(src);
        self.pos = end;
        Ok(())
    }

    #[inline]
    pub(super) fn bool_lit(&mut self, v: bool) -> Result<(), WebFrameError> {
        self.bytes(if v { b"true" } else { b"false" })
    }

    pub(super) fn u32(&mut self, mut value: u32) -> Result<(), WebFrameError> {
        if value == 0 {
            return self.byte(b'0');
        }
        let mut tmp = [0u8; 10];
        let mut idx = tmp.len();
        while value > 0 {
            idx -= 1;
            tmp[idx] = b'0' + (value % 10) as u8;
            value /= 10;
        }
        self.bytes(&tmp[idx..])
    }

    #[inline]
    pub(super) fn i32(&mut self, value: i32) -> Result<(), WebFrameError> {
        if value < 0 {
            self.byte(b'-')?;
            self.u32(value.unsigned_abs())
        } else {
            self.u32(value as u32)
        }
    }

    #[inline]
    pub(super) fn tenths_u32(&mut self, value_x10: u32) -> Result<(), WebFrameError> {
        self.u32(value_x10 / 10)?;
        self.byte(b'.')?;
        self.byte(b'0' + (value_x10 % 10) as u8)
    }

    #[inline]
    pub(super) fn signed_tenths(&mut self, value_x10: i32) -> Result<(), WebFrameError> {
        if value_x10 < 0 {
            self.byte(b'-')?;
            self.tenths_u32(value_x10.unsigned_abs())
        } else {
            self.tenths_u32(value_x10 as u32)
        }
    }
}
