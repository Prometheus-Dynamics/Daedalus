//! Zero-alloc, zero-`core::fmt`, zero-float, zero-64-bit-division `#![no_std]` embedded HTTP/1.1
//! request parser and compact JSON / SSE status response framer for bare-metal MCUs.
//!
//! Recognizes the fixed route set `GET /`, `GET /api/status`, `GET /events`, and
//! `GET /assets/<path>` (strictly rejecting path traversal, percent-encoding, backslashes, NUL
//! bytes, and non-GET methods), and serializes HTTP/1.1 responses, SSE frames, and compact
//! single-line board status JSON (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`) directly
//! into caller-owned byte slices.

use super::camera::CameraMetrics;
use super::camera_3a::Camera3aMetrics;
use super::color_blob::ColorBlobMetrics;
use super::display::DisplayMetrics;
use super::multi_tag_pose::MultiTagPoseMetrics;
use super::power_budget::PowerBudgetMetrics;
use super::safety::SafetyWatchdogMetrics;
use super::stats::DeviceStats;
use super::stereo::StereoMetrics;
use super::system_metrics::SystemMetrics;
use super::vision::VisionMetrics;
use super::vo::VisualOdometryMetrics;
pub use super::web_frame_metrics::{
    write_openmetrics_no_std, write_openmetrics_with_metrics_no_std,
};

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

/// Optional auxiliary telemetry snapshots passed to [`write_status_json_with_metrics_no_std`]
/// and [`write_openmetrics_with_metrics_no_std`].
#[derive(Clone, Copy, Debug, Default)]
pub struct StatusMetrics<'a> {
    pub system: Option<&'a SystemMetrics>,
    pub camera: Option<&'a CameraMetrics>,
    pub vision: Option<&'a VisionMetrics>,
    pub display: Option<&'a DisplayMetrics>,
    pub stereo: Option<&'a StereoMetrics>,
    pub color_blob: Option<&'a ColorBlobMetrics>,
    pub vo: Option<&'a VisualOdometryMetrics>,
    pub camera_3a: Option<&'a Camera3aMetrics>,
    pub multi_tag_pose: Option<&'a MultiTagPoseMetrics>,
    pub safety: Option<&'a SafetyWatchdogMetrics>,
    pub power_budget: Option<&'a PowerBudgetMetrics>,
}

impl<'a> StatusMetrics<'a> {
    pub const EMPTY: Self = Self {
        system: None,
        camera: None,
        vision: None,
        display: None,
        stereo: None,
        color_blob: None,
        vo: None,
        camera_3a: None,
        multi_tag_pose: None,
        safety: None,
        power_budget: None,
    };

    pub const fn with_system(mut self, system: &'a SystemMetrics) -> Self {
        self.system = Some(system);
        self
    }

    pub const fn with_camera(mut self, camera: &'a CameraMetrics) -> Self {
        self.camera = Some(camera);
        self
    }

    pub const fn with_vision(mut self, vision: &'a VisionMetrics) -> Self {
        self.vision = Some(vision);
        self
    }

    pub const fn with_display(mut self, display: &'a DisplayMetrics) -> Self {
        self.display = Some(display);
        self
    }

    pub const fn with_stereo(mut self, stereo: &'a StereoMetrics) -> Self {
        self.stereo = Some(stereo);
        self
    }

    pub const fn with_color_blob(mut self, color_blob: &'a ColorBlobMetrics) -> Self {
        self.color_blob = Some(color_blob);
        self
    }

    pub const fn with_vo(mut self, vo: &'a VisualOdometryMetrics) -> Self {
        self.vo = Some(vo);
        self
    }

    pub const fn with_camera_3a(mut self, camera_3a: &'a Camera3aMetrics) -> Self {
        self.camera_3a = Some(camera_3a);
        self
    }

    pub const fn with_multi_tag_pose(mut self, multi_tag_pose: &'a MultiTagPoseMetrics) -> Self {
        self.multi_tag_pose = Some(multi_tag_pose);
        self
    }

    pub const fn with_safety(mut self, safety: &'a SafetyWatchdogMetrics) -> Self {
        self.safety = Some(safety);
        self
    }

    pub const fn with_power_budget(mut self, power_budget: &'a PowerBudgetMetrics) -> Self {
        self.power_budget = Some(power_budget);
        self
    }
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
    write_status_json_with_metrics_no_std(
        out,
        stats,
        &StatusMetrics {
            system,
            camera,
            vision,
            display,
            stereo: None,
            color_blob: None,
            vo: None,
            camera_3a: None,
            multi_tag_pose: None,
            safety: None,
            power_budget: None,
        },
    )
}

/// Writes a compact single-line RFC 8259 JSON board-status snapshot including optional
/// [`StereoMetrics`] (`"stereo"`) with zero heap, zero `core::fmt`, zero soft-float, and zero
/// 64-bit division.
pub fn write_status_json_with_metrics_no_std(
    out: &mut [u8],
    stats: &DeviceStats,
    metrics: &StatusMetrics<'_>,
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
    match metrics.system {
        Some(sys) => super::web_frame_metrics::write_system_json(&mut w, sys)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"camera\":")?;
    match metrics.camera {
        Some(cam) => super::web_frame_metrics::write_camera_json(&mut w, cam)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"vision\":")?;
    match metrics.vision {
        Some(vis) => super::web_frame_metrics::write_vision_json(&mut w, vis)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"display\":")?;
    match metrics.display {
        Some(disp) => super::web_frame_metrics::write_display_json(&mut w, disp)?,
        None => w.bytes(b"null")?,
    }
    if let Some(st) = metrics.stereo {
        w.bytes(b",\"stereo\":")?;
        super::web_frame_metrics::write_stereo_json(&mut w, st)?;
    }
    if let Some(cb) = metrics.color_blob {
        w.bytes(b",\"color_blob\":")?;
        super::web_frame_metrics::write_color_blob_json(&mut w, cb)?;
    }
    if let Some(vo) = metrics.vo {
        w.bytes(b",\"vo\":")?;
        super::web_frame_metrics::write_vo_json(&mut w, vo)?;
    }
    if let Some(c3a) = metrics.camera_3a {
        w.bytes(b",\"camera_3a\":")?;
        super::web_frame_metrics::write_camera_3a_json(&mut w, c3a)?;
    }
    if let Some(mp) = metrics.multi_tag_pose {
        w.bytes(b",\"multi_tag_pose\":")?;
        super::web_frame_metrics::write_multi_tag_pose_json(&mut w, mp)?;
    }
    if let Some(sf) = metrics.safety {
        w.bytes(b",\"safety\":")?;
        super::web_frame_metrics::write_safety_json(&mut w, sf)?;
    }
    if let Some(pb) = metrics.power_budget {
        w.bytes(b",\"power_budget\":")?;
        super::web_frame_metrics::write_power_budget_json(&mut w, pb)?;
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
