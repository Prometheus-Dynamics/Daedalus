//! Zero-dependency host HTTP/1.1 + Server-Sent Events (SSE) live fleet telemetry server built
//! directly on `std::net::TcpListener`.
//!
//! Serves `GET /` (compact `< 16 KiB` SSE live web dashboard), `GET /api/status`
//! ([`FleetTelemetry::to_web_status_json`]), `GET /metrics` ([`FleetTelemetry::format_openmetrics`]),
//! and `GET /events` (live pushed [`FleetTelemetry::to_sse_frame`] updates) with a clean,
//! deterministic shutdown handle.

use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::chip::ParamError;
use crate::chip::web_frame::{
    HttpParseError, HttpRoute, HttpStatus, OPENMETRICS_CONTENT_TYPE, ParamCommand,
    parse_http_request, write_http_head, write_param_ack_json_no_std, write_sse_headers,
};
use crate::fleet::FleetTelemetry;
use crate::fleet_alerts::AlertThresholds;
use crate::fleet_anomalies::{AnomalyConfig, detect_anomalies_with_config};
use crate::fleet_log::{FleetLogEntry, FleetLogError};
use crate::fleet_serial::{encode_frame, parse_serial_jsonl_line, parse_telemetry_line};
use crate::fleet_web::render_live_web_app_html;

const MAX_CONCURRENT_CLIENTS: usize = 32;
const MAX_REQUEST_BYTES: usize = 4_096;
const MAX_LIVE_LOG_ENTRIES: usize = 2_048;

/// Thread-safe callback invoked when [`FleetWebServer`] receives `POST /api/param?id=<u16>&val=<i32>`.
///
/// Returning `Ok(())` responds with `200 OK` and `{"ok":true,"id":...,"val":...}`; returning
/// `Err(code)` responds with `400 Bad Request` and `{"ok":false,"id":...,"val":...,"error":code}`.
pub type ParamHandler = Arc<dyn Fn(ParamCommand) -> Result<(), u16> + Send + Sync + 'static>;

/// Configuration for [`FleetWebServer`].
#[derive(Clone)]
pub struct FleetWebServerConfig {
    /// Socket address to bind (`127.0.0.1:0` selects an ephemeral loopback port).
    pub bind_addr: SocketAddr,
    /// Staleness threshold in milliseconds passed to `to_web_status_json` / `to_sse_frame`.
    pub stale_after_ms: u64,
    /// Optional alert thresholds for live web status alert badges.
    pub thresholds: Option<AlertThresholds>,
    /// SSE keepalive comment interval in milliseconds (`: keepalive\n\n`).
    pub sse_keepalive_ms: u64,
    /// Optional handler for interactive `POST /api/param?id=<u16>&val=<i32>` control commands.
    pub param_handler: Option<ParamHandler>,
    /// Anomaly detector thresholds used by `GET /api/anomalies`.
    pub anomaly_config: AnomalyConfig,
}

impl core::fmt::Debug for FleetWebServerConfig {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FleetWebServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("stale_after_ms", &self.stale_after_ms)
            .field("thresholds", &self.thresholds)
            .field("sse_keepalive_ms", &self.sse_keepalive_ms)
            .field("has_param_handler", &self.param_handler.is_some())
            .field("anomaly_config", &self.anomaly_config)
            .finish()
    }
}

impl FleetWebServerConfig {
    /// Creates a loopback-only configuration bound to `127.0.0.1:<port>` (`0` = ephemeral port).
    pub fn loopback(port: u16) -> Self {
        Self {
            bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
            stale_after_ms: 5_000,
            thresholds: None,
            sse_keepalive_ms: 15_000,
            param_handler: None,
            anomaly_config: AnomalyConfig::DEFAULT,
        }
    }

    /// Installs a thread-safe handler for `POST /api/param?id=<u16>&val=<i32>` control commands.
    pub fn with_param_handler<F>(mut self, handler: F) -> Self
    where
        F: Fn(ParamCommand) -> Result<(), u16> + Send + Sync + 'static,
    {
        self.param_handler = Some(Arc::new(handler));
        self
    }

    /// Overrides the [`AnomalyConfig`] thresholds used by `GET /api/anomalies`.
    pub fn with_anomaly_config(mut self, config: AnomalyConfig) -> Self {
        self.anomaly_config = config;
        self
    }
}

struct SharedState {
    fleet: FleetTelemetry,
    log_entries: VecDeque<FleetLogEntry>,
    now_ms: u64,
    generation: u64,
    shutdown: bool,
}

struct ServerCore {
    state: Mutex<SharedState>,
    cvar: Condvar,
    started_at: Instant,
    stale_after_ms: u64,
    thresholds: Option<AlertThresholds>,
    anomaly_config: AnomalyConfig,
    keepalive_ms: u64,
    index_html: Vec<u8>,
    active_clients: AtomicUsize,
    param_handler: Mutex<Option<ParamHandler>>,
}

struct ClientSlot<'a>(&'a AtomicUsize);

impl Drop for ClientSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Zero-dependency loopback/HTTP live telemetry and SSE server handle.
///
/// Dropping the handle (or calling [`Self::shutdown`]) wakes all connected SSE clients, stops
/// accepting new connections, and joins background threads cleanly.
pub struct FleetWebServer {
    local_addr: SocketAddr,
    core: Arc<ServerCore>,
    accept_thread: Option<JoinHandle<()>>,
    client_threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl FleetWebServer {
    /// Starts a server bound to `127.0.0.1:<port>` (`0` picks an ephemeral loopback port).
    pub fn start_loopback(
        port: u16,
        fleet: FleetTelemetry,
        stale_after_ms: u64,
        thresholds: Option<AlertThresholds>,
    ) -> io::Result<Self> {
        Self::start_with_config(
            fleet,
            FleetWebServerConfig {
                bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
                stale_after_ms,
                thresholds,
                sse_keepalive_ms: 15_000,
                param_handler: None,
                anomaly_config: AnomalyConfig::DEFAULT,
            },
        )
    }

    /// Starts a server bound to `addr`.
    pub fn start(
        addr: SocketAddr,
        fleet: FleetTelemetry,
        stale_after_ms: u64,
        thresholds: Option<AlertThresholds>,
    ) -> io::Result<Self> {
        Self::start_with_config(
            fleet,
            FleetWebServerConfig {
                bind_addr: addr,
                stale_after_ms,
                thresholds,
                sse_keepalive_ms: 15_000,
                param_handler: None,
                anomaly_config: AnomalyConfig::DEFAULT,
            },
        )
    }

    /// Starts a server with explicit [`FleetWebServerConfig`].
    pub fn start_with_config(
        fleet: FleetTelemetry,
        config: FleetWebServerConfig,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(config.bind_addr)?;
        let local_addr = listener.local_addr()?;
        let initial_now = fleet
            .devices()
            .map(|(_, r)| r.last_seen_ms)
            .max()
            .unwrap_or(0);
        let log_entries = seed_log_entries(&fleet);
        let core = Arc::new(ServerCore {
            state: Mutex::new(SharedState {
                fleet,
                log_entries,
                now_ms: initial_now,
                generation: 1,
                shutdown: false,
            }),
            cvar: Condvar::new(),
            started_at: Instant::now(),
            stale_after_ms: config.stale_after_ms,
            thresholds: config.thresholds,
            anomaly_config: config.anomaly_config,
            keepalive_ms: config.sse_keepalive_ms.max(50),
            index_html: render_live_web_app_html("/events").into_bytes(),
            active_clients: AtomicUsize::new(0),
            param_handler: Mutex::new(config.param_handler),
        });
        let client_threads: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));

        let core_bg = Arc::clone(&core);
        let clients_bg = Arc::clone(&client_threads);
        let accept_thread = thread::Builder::new()
            .name("fleet-web-accept".into())
            .spawn(move || accept_loop(listener, core_bg, clients_bg))?;

        Ok(Self {
            local_addr,
            core,
            accept_thread: Some(accept_thread),
            client_threads,
        })
    }

    /// Actual bound socket address (useful when binding `127.0.0.1:0`).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Base HTTP URL (`"http://127.0.0.1:<port>"`).
    pub fn url(&self) -> String {
        format!("http://{}", self.local_addr)
    }

    /// Current monotonic SSE event generation counter (`>= 1`).
    pub fn event_generation(&self) -> u64 {
        self.core.state.lock().map(|g| g.generation).unwrap_or(0)
    }

    /// Mutates the live [`FleetTelemetry`], advances `now_ms` and the SSE event generation, and
    /// wakes every connected `GET /events` client so a fresh SSE frame is pushed immediately.
    pub fn update<F: FnOnce(&mut FleetTelemetry)>(&self, now_ms: u64, f: F) -> u64 {
        let mut guard = match self.core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        f(&mut guard.fleet);
        guard.now_ms = guard.now_ms.max(now_ms);
        guard.generation = guard.generation.saturating_add(1);
        let event_id = guard.generation;
        self.core.cvar.notify_all();
        event_id
    }

    /// Ingests one raw wire telemetry frame (`0x01..=0x13`) into the live fleet and pushes an
    /// immediate SSE update to all connected clients.
    pub fn ingest_bytes(
        &self,
        device_id: &str,
        now_ms: u64,
        frame: &[u8],
    ) -> Result<u64, ParamError> {
        let mut guard = match self.core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.fleet.ingest_bytes(device_id, now_ms, frame)?;
        push_log_entry(&mut guard.log_entries, now_ms, device_id, frame.to_vec());
        guard.now_ms = guard.now_ms.max(now_ms);
        guard.generation = guard.generation.saturating_add(1);
        let event_id = guard.generation;
        self.core.cvar.notify_all();
        Ok(event_id)
    }

    /// Parses one live USB-serial JSONL envelope (`{"ts_ms":...,"line":"..."}`) or raw structured
    /// MCU heartbeat/`BENCH` telemetry line, ingests every decoded frame into the live
    /// [`FleetTelemetry`], and immediately wakes connected `GET /events` SSE clients when at least
    /// one frame is decoded.
    ///
    /// Returns the number of telemetry frames ingested (`Ok(0)` for blank or non-telemetry log
    /// lines). Strictly ignores any `min` latency tokens.
    pub fn ingest_jsonl_line(&self, board_id: &str, line: &str) -> Result<usize, FleetLogError> {
        self.ingest_jsonl_inner(board_id, None, line)
    }

    /// Variant of [`Self::ingest_jsonl_line`] with an explicit host timestamp `now_ms` used when
    /// the incoming line is a raw structured serial line without an embedded `ts_ms` field.
    pub fn ingest_jsonl_line_at(
        &self,
        board_id: &str,
        now_ms: u64,
        line: &str,
    ) -> Result<usize, FleetLogError> {
        self.ingest_jsonl_inner(board_id, Some(now_ms), line)
    }

    fn ingest_jsonl_inner(
        &self,
        board_id: &str,
        explicit_now_ms: Option<u64>,
        line: &str,
    ) -> Result<usize, FleetLogError> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Ok(0);
        }

        let (effective_id, parsed_ts, frames) = if trimmed.starts_with('{') {
            match parse_serial_jsonl_line(trimmed) {
                Ok(rec) => {
                    let id = if !board_id.is_empty() {
                        board_id.to_owned()
                    } else {
                        rec.device_id().to_owned()
                    };
                    let frames = parse_telemetry_line(&rec.line);
                    (id, Some(rec.ts_ms), frames)
                }
                Err(reason) => {
                    let fallback = parse_telemetry_line(trimmed);
                    if fallback.is_empty() {
                        return Err(FleetLogError::Parse { line: 1, reason });
                    }
                    let id = if !board_id.is_empty() {
                        board_id.to_owned()
                    } else {
                        String::from("serial-0")
                    };
                    (id, explicit_now_ms, fallback)
                }
            }
        } else {
            let id = if !board_id.is_empty() {
                board_id.to_owned()
            } else {
                String::from("serial-0")
            };
            (id, explicit_now_ms, parse_telemetry_line(trimmed))
        };

        if frames.is_empty() {
            return Ok(0);
        }

        let count = frames.len();
        let mut guard = match self.core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let ts_ms = parsed_ts.unwrap_or_else(|| {
            let elapsed = self.core.started_at.elapsed().as_millis() as u64;
            if elapsed > guard.now_ms {
                elapsed
            } else {
                guard.now_ms.saturating_add(1)
            }
        });
        let mut scratch = [0u8; 128];
        for frame in frames {
            if let Some(len) = encode_frame(&frame, &mut scratch) {
                push_log_entry(
                    &mut guard.log_entries,
                    ts_ms,
                    &effective_id,
                    scratch[..len].to_vec(),
                );
            }
            guard.fleet.ingest(&effective_id, ts_ms, frame);
        }
        guard.now_ms = guard.now_ms.max(ts_ms);
        guard.generation = guard.generation.saturating_add(1);
        self.core.cvar.notify_all();
        Ok(count)
    }

    /// Installs or replaces the live `POST /api/param?id=<u16>&val=<i32>` handler at runtime.
    pub fn set_param_handler<F>(&self, handler: F)
    where
        F: Fn(ParamCommand) -> Result<(), u16> + Send + Sync + 'static,
    {
        let mut slot = match self.core.param_handler.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        *slot = Some(Arc::new(handler));
    }

    /// Removes any installed `POST /api/param` handler so requests return `501 Not Implemented`.
    pub fn clear_param_handler(&self) {
        let mut slot = match self.core.param_handler.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        *slot = None;
    }

    /// Cleanly stops the server, closes all active SSE streams, and joins background threads.
    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        {
            let mut guard = match self.core.state.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            if guard.shutdown {
                return;
            }
            guard.shutdown = true;
            self.core.cvar.notify_all();
        }
        // Wake blocking listener.accept() immediately on loopback.
        let _ = TcpStream::connect_timeout(&self.local_addr, Duration::from_millis(200));
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        let handles = {
            let mut list = match self.client_threads.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            core::mem::take(&mut *list)
        };
        for h in handles {
            let _ = h.join();
        }
    }
}

impl Drop for FleetWebServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn accept_loop(
    listener: TcpListener,
    core: Arc<ServerCore>,
    client_threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
) {
    for incoming in listener.incoming() {
        let shutdown = core.state.lock().map(|g| g.shutdown).unwrap_or(true);
        if shutdown {
            break;
        }
        let Ok(stream) = incoming else {
            continue;
        };
        // Reap finished client threads opportunistically.
        if let Ok(mut list) = client_threads.lock() {
            let mut i = 0;
            while i < list.len() {
                if list[i].is_finished() {
                    let h = list.swap_remove(i);
                    let _ = h.join();
                } else {
                    i += 1;
                }
            }
        }
        if core.active_clients.fetch_add(1, Ordering::AcqRel) >= MAX_CONCURRENT_CLIENTS {
            core.active_clients.fetch_sub(1, Ordering::AcqRel);
            continue;
        }
        let core_c = Arc::clone(&core);
        if let Ok(handle) = thread::Builder::new()
            .name("fleet-web-client".into())
            .spawn(move || {
                let _slot = ClientSlot(&core_c.active_clients);
                handle_client(stream, &core_c);
            })
        {
            if let Ok(mut list) = client_threads.lock() {
                list.push(handle);
            }
        } else {
            core.active_clients.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

fn handle_client(mut stream: TcpStream, core: &ServerCore) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut buf = [0u8; MAX_REQUEST_BYTES];
    let mut len = 0usize;
    while len < buf.len() {
        match stream.read(&mut buf[len..]) {
            Ok(0) => break,
            Ok(n) => {
                len += n;
                if buf[..len].windows(2).any(|w| w == b"\r\n") {
                    break;
                }
            }
            Err(_) => return,
        }
    }
    if len == 0 {
        return;
    }

    if try_handle_host_route(&mut stream, core, &buf[..len]).is_some() {
        return;
    }

    match parse_http_request(&buf[..len]) {
        Ok(HttpRoute::Index) => {
            let _ = send_response(
                &mut stream,
                HttpStatus::Ok200,
                "text/html; charset=utf-8",
                &core.index_html,
            );
        }
        Ok(HttpRoute::ApiStatus) => {
            let body = {
                let guard = match core.state.lock() {
                    Ok(g) => g,
                    Err(poisoned) => poisoned.into_inner(),
                };
                guard.fleet.to_web_status_json(
                    guard.now_ms,
                    core.stale_after_ms,
                    core.thresholds.as_ref(),
                )
            };
            let _ = send_response(
                &mut stream,
                HttpStatus::Ok200,
                "application/json",
                body.as_bytes(),
            );
        }
        Ok(HttpRoute::Metrics) => {
            let body = {
                let guard = match core.state.lock() {
                    Ok(g) => g,
                    Err(poisoned) => poisoned.into_inner(),
                };
                guard.fleet.format_openmetrics()
            };
            let _ = send_response(
                &mut stream,
                HttpStatus::Ok200,
                OPENMETRICS_CONTENT_TYPE,
                body.as_bytes(),
            );
        }
        Ok(HttpRoute::Events) => handle_sse(&mut stream, core),
        Ok(HttpRoute::SetParam(cmd)) => handle_set_param(&mut stream, core, cmd),
        Err(HttpParseError::MethodNotAllowed) => {
            let _ = send_response(
                &mut stream,
                HttpStatus::MethodNotAllowed405,
                "text/plain; charset=utf-8",
                b"method not allowed\n",
            );
        }
        Ok(HttpRoute::Asset(_)) | Err(HttpParseError::NotFound) => {
            let _ = send_response(
                &mut stream,
                HttpStatus::NotFound404,
                "text/plain; charset=utf-8",
                b"not found\n",
            );
        }
        Err(HttpParseError::BadRequest | HttpParseError::Incomplete) => {
            let _ = send_response(
                &mut stream,
                HttpStatus::BadRequest400,
                "text/plain; charset=utf-8",
                b"bad request\n",
            );
        }
    }
}

fn handle_set_param(stream: &mut TcpStream, core: &ServerCore, cmd: ParamCommand) {
    let handler = {
        let guard = match core.param_handler.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.clone()
    };
    let mut ack = [0u8; 96];
    let (status, applied, err_code) = match handler {
        None => (HttpStatus::NotImplemented501, false, 501),
        Some(h) => match h(cmd) {
            Ok(()) => (HttpStatus::Ok200, true, 0),
            Err(code) => (HttpStatus::BadRequest400, false, code),
        },
    };
    if let Ok(n) = write_param_ack_json_no_std(&mut ack, cmd, applied, err_code) {
        let _ = send_response(stream, status, "application/json", &ack[..n]);
    }
}

fn push_log_entry(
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

fn seed_log_entries(fleet: &FleetTelemetry) -> VecDeque<FleetLogEntry> {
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

fn try_handle_host_route(stream: &mut TcpStream, core: &ServerCore, req: &[u8]) -> Option<()> {
    let line_end = req.windows(2).position(|w| w == b"\r\n")?;
    let line = core::str::from_utf8(&req[..line_end]).ok()?;
    let mut parts = line.split(' ');
    let method = parts.next()?;
    let target = parts.next()?;
    let path = target.split('?').next().unwrap_or(target);
    let is_host_path = matches!(
        path,
        "/api/anomalies" | "/api/export/md" | "/api/export/csv" | "/api/export/report.html"
    );
    if !is_host_path {
        return None;
    }
    if method != "GET" {
        let _ = send_response(
            stream,
            HttpStatus::MethodNotAllowed405,
            "text/plain; charset=utf-8",
            b"method not allowed\n",
        );
        return Some(());
    }
    let (content_type, body) = {
        let guard = match core.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        match path {
            "/api/anomalies" => {
                let slice: Vec<FleetLogEntry> = guard.log_entries.iter().cloned().collect();
                let report =
                    detect_anomalies_with_config(&slice, &core.anomaly_config).unwrap_or_default();
                ("application/json", report.to_json())
            }
            "/api/export/md" => (
                "text/markdown; charset=utf-8",
                guard
                    .fleet
                    .format_markdown(guard.now_ms, core.stale_after_ms),
            ),
            "/api/export/csv" => (
                "text/csv; charset=utf-8",
                guard.fleet.to_csv(guard.now_ms, core.stale_after_ms),
            ),
            "/api/export/report.html" => (
                "text/html; charset=utf-8",
                guard
                    .fleet
                    .render_html_report(guard.now_ms, core.stale_after_ms),
            ),
            _ => unreachable!(),
        }
    };
    let _ = send_response(stream, HttpStatus::Ok200, content_type, body.as_bytes());
    Some(())
}

fn send_response(
    stream: &mut TcpStream,
    status: HttpStatus,
    content_type: &str,
    body: &[u8],
) -> io::Result<()> {
    let mut head = [0u8; 256];
    let n = write_http_head(&mut head, status, content_type, body.len(), "no-store")
        .map_err(|_| io::Error::other("HTTP header buffer overflow"))?;
    stream.write_all(&head[..n])?;
    stream.write_all(body)?;
    stream.flush()
}

fn handle_sse(stream: &mut TcpStream, core: &ServerCore) {
    let mut hdr = [0u8; 160];
    let Ok(hn) = write_sse_headers(&mut hdr) else {
        return;
    };
    if stream.write_all(&hdr[..hn]).is_err() || stream.flush().is_err() {
        return;
    }

    let mut last_sent = 0u64;
    let wait_dur = Duration::from_millis(core.keepalive_ms);

    loop {
        let frame = {
            let guard = match core.state.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            let (guard, timed_out) =
                if last_sent == 0 || guard.generation > last_sent || guard.shutdown {
                    (guard, false)
                } else {
                    match core.cvar.wait_timeout_while(guard, wait_dur, |s| {
                        !s.shutdown && s.generation <= last_sent
                    }) {
                        Ok((g, res)) => (g, res.timed_out()),
                        Err(poisoned) => (poisoned.into_inner().0, true),
                    }
                };
            if guard.shutdown {
                break;
            }
            if guard.generation > last_sent {
                last_sent = guard.generation;
                Some(guard.fleet.to_sse_frame(
                    guard.generation,
                    guard.now_ms,
                    core.stale_after_ms,
                    core.thresholds.as_ref(),
                ))
            } else if timed_out {
                Some(String::from(": keepalive\n\n"))
            } else {
                None
            }
        };

        if let Some(payload) = frame
            && (stream.write_all(payload.as_bytes()).is_err() || stream.flush().is_err())
        {
            break;
        }
    }
}
