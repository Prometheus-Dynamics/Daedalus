//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! framed HTTP/WebSocket/serial tunnel health & throughput monitor
//! ([`McuTunnelThroughputMonitor`]).
//!
//! Tracks `frames_tx`, `frames_rx`, `crc_err_count`, `resync_count`, `bytes_tx`, `bytes_rx`,
//! pure-32-bit `tx_kbps` / `rx_kbps`, `active_streams`, `peak_active_streams`, `evicted_streams`,
//! `crc_err_rate_permille`, lockstep double-buffered [`LogLinearHist`] `service_us`
//! (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`), non-latching
//! [`TunnelVerdict`] (`Clean | Contended | Lossy`), and zero-`core::fmt` `/v1/tunnel/health`
//! JSON via [`write_tunnel_throughput_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_TUNNEL_TP_OCTAVES: usize = 16;
pub const DEFAULT_TUNNEL_TP_WINDOW: u32 = 120;
pub const DEFAULT_TUNNEL_TP_CONTENDED_CRC_PERMILLE: u16 = 5;
pub const DEFAULT_TUNNEL_TP_LOSSY_CRC_PERMILLE: u16 = 20;
pub const DEFAULT_TUNNEL_TP_CONTENDED_RESYNCS: u32 = 1;
pub const DEFAULT_TUNNEL_TP_LOSSY_RESYNCS: u32 = 2;
pub const DEFAULT_TUNNEL_TP_CONTENDED_EVICTIONS: u32 = 1;
pub const DEFAULT_TUNNEL_TP_CONTENDED_SERVICE_P99_US: u32 = 3_000;
pub const DEFAULT_TUNNEL_TP_LOSSY_SERVICE_P99_US: u32 = 12_000;

/// Non-latching framed tunnel health & throughput verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum TunnelVerdict {
    #[default]
    Clean = 0,
    Contended = 1,
    Lossy = 2,
}

impl TunnelVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Contended => "contended",
            Self::Lossy => "lossy",
        }
    }
}

/// Configuration for [`McuTunnelThroughputMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TunnelThroughputConfig {
    pub contended_crc_permille: u16,
    pub lossy_crc_permille: u16,
    pub contended_resync_count: u32,
    pub lossy_resync_count: u32,
    pub contended_evictions: u32,
    pub contended_active_streams: u16,
    pub contended_service_p99_us: u32,
    pub lossy_service_p99_us: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for TunnelThroughputConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl TunnelThroughputConfig {
    pub const fn new() -> Self {
        Self {
            contended_crc_permille: DEFAULT_TUNNEL_TP_CONTENDED_CRC_PERMILLE,
            lossy_crc_permille: DEFAULT_TUNNEL_TP_LOSSY_CRC_PERMILLE,
            contended_resync_count: DEFAULT_TUNNEL_TP_CONTENDED_RESYNCS,
            lossy_resync_count: DEFAULT_TUNNEL_TP_LOSSY_RESYNCS,
            contended_evictions: DEFAULT_TUNNEL_TP_CONTENDED_EVICTIONS,
            contended_active_streams: 0,
            contended_service_p99_us: DEFAULT_TUNNEL_TP_CONTENDED_SERVICE_P99_US,
            lossy_service_p99_us: DEFAULT_TUNNEL_TP_LOSSY_SERVICE_P99_US,
            window_samples: DEFAULT_TUNNEL_TP_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame tunnel TX/RX observation fed to [`McuTunnelThroughputMonitor::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunnelFrameSample {
    pub tx: bool,
    pub bytes: u32,
    pub service_us: u32,
    pub crc_err: bool,
    pub resync: bool,
    pub active_streams: u16,
    pub evicted_streams: u16,
    pub now_ms: u32,
}

/// Immediate per-frame evaluation returned by [`McuTunnelThroughputMonitor::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunnelThroughputOutcome {
    pub sample: TunnelFrameSample,
    pub verdict: TunnelVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` service latency summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunnelThroughputDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl TunnelThroughputDistStats {
    #[inline]
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Window or lifetime tunnel traffic & error counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunnelThroughputCounts {
    pub frames_tx: u32,
    pub frames_rx: u32,
    pub crc_err_count: u32,
    pub resync_count: u32,
    pub bytes_tx: u32,
    pub bytes_rx: u32,
    pub evicted_streams: u32,
}

impl TunnelThroughputCounts {
    pub const EMPTY: Self = Self {
        frames_tx: 0,
        frames_rx: 0,
        crc_err_count: 0,
        resync_count: 0,
        bytes_tx: 0,
        bytes_rx: 0,
        evicted_streams: 0,
    };

    #[inline]
    pub const fn total_frames(&self) -> u32 {
        self.frames_tx.saturating_add(self.frames_rx)
    }

    #[inline]
    pub const fn crc_err_rate_permille(&self) -> u16 {
        permille_u32(self.crc_err_count, self.total_frames())
    }

    #[inline]
    fn record(&mut self, s: TunnelFrameSample) {
        if s.tx {
            self.frames_tx = self.frames_tx.saturating_add(1);
            self.bytes_tx = self.bytes_tx.saturating_add(s.bytes);
        } else {
            self.frames_rx = self.frames_rx.saturating_add(1);
            self.bytes_rx = self.bytes_rx.saturating_add(s.bytes);
        }
        if s.crc_err {
            self.crc_err_count = self.crc_err_count.saturating_add(1);
        }
        if s.resync {
            self.resync_count = self.resync_count.saturating_add(1);
        }
        self.evicted_streams = self
            .evicted_streams
            .saturating_add(u32::from(s.evicted_streams));
    }
}

/// Complete point-in-time snapshot of [`McuTunnelThroughputMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TunnelThroughputSnapshot {
    pub verdict: TunnelVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub frames_tx: u32,
    pub frames_rx: u32,
    pub crc_err_count: u32,
    pub resync_count: u32,
    pub bytes_tx: u32,
    pub bytes_rx: u32,
    pub tx_kbps: u32,
    pub rx_kbps: u32,
    pub active_streams: u16,
    pub peak_active_streams: u16,
    pub evicted_streams: u32,
    pub crc_err_rate_permille: u16,
    pub window: TunnelThroughputCounts,
    pub lifetime: TunnelThroughputCounts,
    pub service_us: TunnelThroughputDistStats,
}

impl TunnelThroughputSnapshot {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_tunnel_throughput_health_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` framed tunnel health & throughput monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuTunnelThroughputMonitor<const OCTAVES: usize = DEFAULT_TUNNEL_TP_OCTAVES> {
    cfg: TunnelThroughputConfig,
    active_streams: u16,
    peak_active_streams: u16,
    windows_completed: u32,
    active_has_start: bool,
    active_start_ms: u32,
    active_end_ms: u32,
    published_elapsed_ms: u32,
    service_lifetime_max_us: u32,
    active_counts: TunnelThroughputCounts,
    published_counts: TunnelThroughputCounts,
    lifetime_counts: TunnelThroughputCounts,
    active_service: LogLinearHist<OCTAVES>,
    published_service: LogLinearHist<OCTAVES>,
}

impl Default for McuTunnelThroughputMonitor<DEFAULT_TUNNEL_TP_OCTAVES> {
    fn default() -> Self {
        Self::new(TunnelThroughputConfig::default())
    }
}

impl<const OCTAVES: usize> McuTunnelThroughputMonitor<OCTAVES> {
    pub const fn new(cfg: TunnelThroughputConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            active_streams: 0,
            peak_active_streams: 0,
            windows_completed: 0,
            active_has_start: false,
            active_start_ms: 0,
            active_end_ms: 0,
            published_elapsed_ms: 0,
            service_lifetime_max_us: 0,
            active_counts: TunnelThroughputCounts::EMPTY,
            published_counts: TunnelThroughputCounts::EMPTY,
            lifetime_counts: TunnelThroughputCounts::EMPTY,
            active_service: h,
            published_service: h,
        }
    }

    #[inline]
    pub const fn config(&self) -> &TunnelThroughputConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: TunnelThroughputConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Updates live active stream count outside of a frame event (tracking `peak_active_streams`).
    #[inline]
    pub fn set_active_streams(&mut self, active_streams: u16) {
        self.active_streams = active_streams;
        if active_streams > self.peak_active_streams {
            self.peak_active_streams = active_streams;
        }
    }

    /// Records one framed tunnel TX or RX event, updates lockstep rolling windows and stream
    /// concurrency peaks, and returns [`TunnelThroughputOutcome`].
    pub fn record_frame(&mut self, s: TunnelFrameSample) -> TunnelThroughputOutcome {
        if !self.active_has_start {
            self.active_start_ms = s.now_ms;
            self.active_has_start = true;
        }
        self.active_end_ms = s.now_ms;
        self.set_active_streams(s.active_streams);

        self.active_counts.record(s);
        self.lifetime_counts.record(s);
        self.active_service.record(s.service_us);
        if s.service_us > self.service_lifetime_max_us {
            self.service_lifetime_max_us = s.service_us;
        }

        if self.active_counts.total_frames() >= self.cfg.window_samples {
            self.published_counts = self.active_counts;
            self.active_counts = TunnelThroughputCounts::EMPTY;
            self.published_elapsed_ms = elapsed_ms_since(self.active_end_ms, self.active_start_ms);
            self.active_start_ms = self.active_end_ms;
            self.published_service = self.active_service;
            self.active_service.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        TunnelThroughputOutcome {
            sample: s,
            verdict: self.verdict(),
        }
    }

    #[inline]
    pub fn verdict(&self) -> TunnelVerdict {
        let win = self.window_counts();
        let svc =
            TunnelThroughputDistStats::from_hist(self.current_svc(), self.service_lifetime_max_us);
        classify_verdict(&self.cfg, &win, &svc, self.active_streams)
    }

    pub fn snapshot(&self) -> TunnelThroughputSnapshot {
        let win = self.window_counts();
        let elapsed_ms = self.window_elapsed_ms();
        let svc =
            TunnelThroughputDistStats::from_hist(self.current_svc(), self.service_lifetime_max_us);
        TunnelThroughputSnapshot {
            verdict: classify_verdict(&self.cfg, &win, &svc, self.active_streams),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            frames_tx: win.frames_tx,
            frames_rx: win.frames_rx,
            crc_err_count: win.crc_err_count,
            resync_count: win.resync_count,
            bytes_tx: win.bytes_tx,
            bytes_rx: win.bytes_rx,
            tx_kbps: bytes_to_kbps_u32(win.bytes_tx, elapsed_ms),
            rx_kbps: bytes_to_kbps_u32(win.bytes_rx, elapsed_ms),
            active_streams: self.active_streams,
            peak_active_streams: self.peak_active_streams,
            evicted_streams: win.evicted_streams,
            crc_err_rate_permille: win.crc_err_rate_permille(),
            window: win,
            lifetime: self.lifetime_counts,
            service_us: svc,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_tunnel_throughput_health_json(&self.snapshot(), out)
    }

    const fn window_counts(&self) -> TunnelThroughputCounts {
        if self.windows_completed > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    const fn window_elapsed_ms(&self) -> u32 {
        if self.windows_completed > 0 {
            self.published_elapsed_ms
        } else if self.active_has_start {
            elapsed_ms_since(self.active_end_ms, self.active_start_ms)
        } else {
            0
        }
    }

    const fn current_svc(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_service
        } else {
            &self.active_service
        }
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: TunnelThroughputConfig) -> TunnelThroughputConfig {
    cfg.contended_crc_permille = clamp_pm(cfg.contended_crc_permille);
    cfg.lossy_crc_permille = clamp_pm(cfg.lossy_crc_permille);
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    if num >= den {
        return 1_000;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else {
        match ((num >> 10) * 1_000).checked_div(den >> 10) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

/// Pure 32-bit throughput in kbps (`bytes * 8 / elapsed_ms`).
#[inline]
pub const fn bytes_to_kbps_u32(bytes: u32, elapsed_ms: u32) -> u32 {
    if bytes == 0 {
        return 0;
    }
    if bytes <= (u32::MAX / 8) {
        match (bytes * 8).checked_div(elapsed_ms) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match bytes.checked_div(elapsed_ms) {
            Some(q) => q.saturating_mul(8),
            None => 0,
        }
    }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &TunnelThroughputConfig,
    win: &TunnelThroughputCounts,
    svc: &TunnelThroughputDistStats,
    active_streams: u16,
) -> TunnelVerdict {
    if win.total_frames() == 0 {
        return TunnelVerdict::Clean;
    }
    let crc_pm = win.crc_err_rate_permille() as u32;
    let has_svc = svc.samples > 0;
    if hits(crc_pm, cfg.lossy_crc_permille as u32)
        || hits(win.resync_count, cfg.lossy_resync_count)
        || (has_svc && hits(svc.p99, cfg.lossy_service_p99_us))
    {
        return TunnelVerdict::Lossy;
    }
    if hits(crc_pm, cfg.contended_crc_permille as u32)
        || hits(win.resync_count, cfg.contended_resync_count)
        || hits(win.evicted_streams, cfg.contended_evictions)
        || hits(active_streams as u32, cfg.contended_active_streams as u32)
        || (has_svc && hits(svc.p99, cfg.contended_service_p99_us))
    {
        TunnelVerdict::Contended
    } else {
        TunnelVerdict::Clean
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_counts(w: &mut ByteWriter<'_>, c: &TunnelThroughputCounts) -> Result<(), WebFrameError> {
    let crc_pm = u32::from(c.crc_err_rate_permille());
    write_kv_u32s(
        w,
        &[
            (b"{\"frames_tx\":", c.frames_tx),
            (b",\"frames_rx\":", c.frames_rx),
            (b",\"crc_err_count\":", c.crc_err_count),
            (b",\"resync_count\":", c.resync_count),
            (b",\"bytes_tx\":", c.bytes_tx),
            (b",\"bytes_rx\":", c.bytes_rx),
            (b",\"evicted_streams\":", c.evicted_streams),
            (b",\"crc_err_rate_permille\":", crc_pm),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`TunnelThroughputSnapshot`] suitable for `/v1/tunnel/health` (strictly omitting any `min`
/// keys).
pub fn write_tunnel_throughput_health_json(
    snap: &TunnelThroughputSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let crc_pm = u32::from(snap.crc_err_rate_permille);
    let d = &snap.service_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"frames_tx\":", snap.frames_tx),
            (b",\"frames_rx\":", snap.frames_rx),
            (b",\"crc_err_count\":", snap.crc_err_count),
            (b",\"resync_count\":", snap.resync_count),
            (b",\"bytes_tx\":", snap.bytes_tx),
            (b",\"bytes_rx\":", snap.bytes_rx),
            (b",\"tx_kbps\":", snap.tx_kbps),
            (b",\"rx_kbps\":", snap.rx_kbps),
            (b",\"active_streams\":", u32::from(snap.active_streams)),
            (
                b",\"peak_active_streams\":",
                u32::from(snap.peak_active_streams),
            ),
            (b",\"evicted_streams\":", snap.evicted_streams),
            (b",\"crc_err_rate_permille\":", crc_pm),
        ],
    )?;
    w.bytes(b",\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    write_kv_u32s(
        w,
        &[
            (b",\"service_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
