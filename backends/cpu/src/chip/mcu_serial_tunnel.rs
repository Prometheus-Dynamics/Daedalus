//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! framed UART / USB-CDC / SPI MCU bridge tunnel monitor ([`McuSerialTunnelMonitor`]).
//!
//! Tracks RX/TX frame counts, `u64` byte totals, CRC/sync/framing errors, TX queue depth &
//! utilization permille, backpressure drops, and request/response turnaround `rtt_us` over
//! double-buffered rolling windows: computes pure-32-bit `error_permille` &
//! `backpressure_permille`, rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly
//! omitting `min`) via [`RollingLogLinearHist`] for `rtt_us` and `tx_queue_util_permille`,
//! classifies non-latching [`SerialTunnelHealth`] (`Idle | Nominal | Backpressured | Noisy |
//! Stalled`), and exports zero-`core::fmt`/zero-`div64` JSON via [`write_serial_tunnel_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_SERIAL_TUNNEL_OCTAVES: usize = 16;
/// Default rolling window length in ticks (`120`).
pub const DEFAULT_SERIAL_TUNNEL_WINDOW: u32 = 120;
/// Default TX queue capacity in bytes (`4_096 B`).
pub const DEFAULT_SERIAL_TX_QUEUE_CAP_BYTES: u32 = 4_096;
/// Default RX error permille (`>=`) for [`SerialTunnelHealth::Noisy`] (`2.0%`).
pub const DEFAULT_TUNNEL_NOISY_ERROR_PERMILLE: u16 = 20;
/// Default RX error permille (`>=`) for [`SerialTunnelHealth::Stalled`] (`50.0%`).
pub const DEFAULT_TUNNEL_STALLED_ERROR_PERMILLE: u16 = 500;
/// Default TX backpressure drop permille (`>=`) for [`SerialTunnelHealth::Backpressured`] (`1.0%`).
pub const DEFAULT_TUNNEL_BP_DROP_PERMILLE: u16 = 10;
/// Default TX queue utilization permille (`>=`) for [`SerialTunnelHealth::Backpressured`] (`80%`).
pub const DEFAULT_TUNNEL_BP_QUEUE_PERMILLE: u16 = 800;
/// Default rolling `rtt_max_us` (`>`) for [`SerialTunnelHealth::Stalled`] (`100 ms`).
pub const DEFAULT_TUNNEL_STALLED_RTT_MAX_US: u32 = 100_000;
/// Default silence timeout in milliseconds with active TX before [`SerialTunnelHealth::Stalled`].
pub const DEFAULT_TUNNEL_STALL_TIMEOUT_MS: u32 = 2_000;

/// Physical serial bridge transport carrying the framed tunnel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SerialTunnelKind {
    #[default]
    Uart = 0,
    UsbCdc = 1,
    Spi = 2,
}

impl SerialTunnelKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uart => "uart",
            Self::UsbCdc => "usb_cdc",
            Self::Spi => "spi",
        }
    }
}

/// Non-latching operational health classification of the serial bridge tunnel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SerialTunnelHealth {
    #[default]
    Idle = 0,
    Nominal = 1,
    Backpressured = 2,
    Noisy = 3,
    Stalled = 4,
}

impl SerialTunnelHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Nominal => "nominal",
            Self::Backpressured => "backpressured",
            Self::Noisy => "noisy",
            Self::Stalled => "stalled",
        }
    }
}

/// Configuration thresholds for [`McuSerialTunnelMonitor`] (`0` disables any optional threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SerialTunnelConfig {
    pub kind: SerialTunnelKind,
    pub tx_queue_capacity_bytes: u32,
    pub window_samples: u32,
    pub base_shift: u8,
    pub noisy_error_permille: u16,
    pub stalled_error_permille: u16,
    pub backpressure_drop_permille: u16,
    pub backpressure_queue_permille: u16,
    pub stalled_rtt_max_us: u32,
    pub stall_timeout_ms: u32,
}

impl Default for SerialTunnelConfig {
    fn default() -> Self {
        Self::new(SerialTunnelKind::Uart)
    }
}

impl SerialTunnelConfig {
    pub const fn new(kind: SerialTunnelKind) -> Self {
        Self {
            kind,
            tx_queue_capacity_bytes: DEFAULT_SERIAL_TX_QUEUE_CAP_BYTES,
            window_samples: DEFAULT_SERIAL_TUNNEL_WINDOW,
            base_shift: 0,
            noisy_error_permille: DEFAULT_TUNNEL_NOISY_ERROR_PERMILLE,
            stalled_error_permille: DEFAULT_TUNNEL_STALLED_ERROR_PERMILLE,
            backpressure_drop_permille: DEFAULT_TUNNEL_BP_DROP_PERMILLE,
            backpressure_queue_permille: DEFAULT_TUNNEL_BP_QUEUE_PERMILLE,
            stalled_rtt_max_us: DEFAULT_TUNNEL_STALLED_RTT_MAX_US,
            stall_timeout_ms: DEFAULT_TUNNEL_STALL_TIMEOUT_MS,
        }
    }
}

/// Per-tick delta sample fed into [`McuSerialTunnelMonitor::record_tick`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SerialTunnelSample {
    pub rx_frames: u32,
    pub tx_frames: u32,
    pub rx_bytes: u32,
    pub tx_bytes: u32,
    pub crc_errors: u32,
    pub sync_errors: u32,
    pub framing_errors: u32,
    pub tx_queue_depth_bytes: u32,
    pub backpressure_drops: u32,
    pub rtt_us: Option<u32>,
    pub stalled_tick: bool,
}

/// Outcome returned by [`McuSerialTunnelMonitor::record_tick`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SerialTunnelOutcome {
    pub health: SerialTunnelHealth,
    pub tx_queue_util_permille: u16,
    pub error_permille: u16,
    pub backpressure_permille: u16,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunnelDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl TunnelDistStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: 0,
        p50: 0,
        p90: 0,
        p99: 0,
        max: 0,
        lifetime_max: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg: cur.avg_us(),
            p50: cur.p50_us(),
            p90: cur.p90_us(),
            p99: cur.p99_us(),
            max: cur.max_us(),
            lifetime_max: hist.lifetime_max_us(),
        }
    }
}

/// Traffic, framing error, backpressure, and queue-peak counters for a window or lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SerialTunnelCounts {
    pub ticks: u32,
    pub rx_frames: u32,
    pub tx_frames: u32,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub crc_errors: u32,
    pub sync_errors: u32,
    pub framing_errors: u32,
    pub backpressure_drops: u32,
    pub stalled_ticks: u32,
    pub peak_tx_queue_bytes: u32,
}

impl SerialTunnelCounts {
    pub const EMPTY: Self = Self {
        ticks: 0,
        rx_frames: 0,
        tx_frames: 0,
        rx_bytes: 0,
        tx_bytes: 0,
        crc_errors: 0,
        sync_errors: 0,
        framing_errors: 0,
        backpressure_drops: 0,
        stalled_ticks: 0,
        peak_tx_queue_bytes: 0,
    };

    #[inline]
    fn add_sample(&mut self, s: &SerialTunnelSample) {
        self.ticks = self.ticks.saturating_add(1);
        self.rx_frames = self.rx_frames.saturating_add(s.rx_frames);
        self.tx_frames = self.tx_frames.saturating_add(s.tx_frames);
        self.rx_bytes = self.rx_bytes.saturating_add(u64::from(s.rx_bytes));
        self.tx_bytes = self.tx_bytes.saturating_add(u64::from(s.tx_bytes));
        self.crc_errors = self.crc_errors.saturating_add(s.crc_errors);
        self.sync_errors = self.sync_errors.saturating_add(s.sync_errors);
        self.framing_errors = self.framing_errors.saturating_add(s.framing_errors);
        self.backpressure_drops = self.backpressure_drops.saturating_add(s.backpressure_drops);
        if s.stalled_tick {
            self.stalled_ticks = self.stalled_ticks.saturating_add(1);
        }
        if s.tx_queue_depth_bytes > self.peak_tx_queue_bytes {
            self.peak_tx_queue_bytes = s.tx_queue_depth_bytes;
        }
    }

    #[inline]
    pub const fn total_errors(&self) -> u32 {
        self.crc_errors
            .saturating_add(self.sync_errors)
            .saturating_add(self.framing_errors)
    }

    #[inline]
    pub const fn error_permille(&self) -> u16 {
        let errs = self.total_errors();
        if errs == 0 {
            return 0;
        }
        permille_u32(errs, self.rx_frames.saturating_add(errs))
    }

    #[inline]
    pub const fn backpressure_permille(&self) -> u16 {
        if self.backpressure_drops == 0 {
            return 0;
        }
        permille_u32(
            self.backpressure_drops,
            self.tx_frames.saturating_add(self.backpressure_drops),
        )
    }

    #[inline]
    const fn is_idle(&self) -> bool {
        self.rx_frames == 0
            && self.tx_frames == 0
            && self.total_errors() == 0
            && self.backpressure_drops == 0
            && self.stalled_ticks == 0
    }
}

/// Point-in-time snapshot of [`McuSerialTunnelMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SerialTunnelSnapshot {
    pub kind: SerialTunnelKind,
    pub health: SerialTunnelHealth,
    pub tx_queue_capacity_bytes: u32,
    pub tx_queue_depth_bytes: u32,
    pub tx_queue_util_permille: u16,
    pub since_last_rx_ms: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub error_permille: u16,
    pub backpressure_permille: u16,
    pub lifetime_error_permille: u16,
    pub lifetime_backpressure_permille: u16,
    pub window: SerialTunnelCounts,
    pub lifetime: SerialTunnelCounts,
    pub rtt_us: TunnelDistStats,
    pub tx_queue_util: TunnelDistStats,
}

/// Zero-alloc `#![no_std]` framed UART / USB-CDC / SPI MCU bridge tunnel monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuSerialTunnelMonitor<const OCTAVES: usize = DEFAULT_SERIAL_TUNNEL_OCTAVES> {
    cfg: SerialTunnelConfig,
    last_now_ms: u32,
    last_rx_ms: u32,
    seen_rx: bool,
    last_tx_queue_depth_bytes: u32,
    active_counts: SerialTunnelCounts,
    published_counts: SerialTunnelCounts,
    lifetime_counts: SerialTunnelCounts,
    rtt_hist: RollingLogLinearHist<OCTAVES>,
    tx_queue_util_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuSerialTunnelMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(SerialTunnelConfig::default())
    }
}

impl<const OCTAVES: usize> McuSerialTunnelMonitor<OCTAVES> {
    /// Creates an empty serial tunnel monitor with `cfg`.
    pub const fn new(cfg: SerialTunnelConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            last_now_ms: 0,
            last_rx_ms: 0,
            seen_rx: false,
            last_tx_queue_depth_bytes: 0,
            active_counts: SerialTunnelCounts::EMPTY,
            published_counts: SerialTunnelCounts::EMPTY,
            lifetime_counts: SerialTunnelCounts::EMPTY,
            rtt_hist: hist,
            tx_queue_util_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &SerialTunnelConfig {
        &self.cfg
    }

    /// Replaces configuration thresholds and synchronizes rolling window size across histograms.
    pub fn set_config(&mut self, cfg: SerialTunnelConfig) {
        self.cfg = cfg;
        self.rtt_hist.set_window_samples(cfg.window_samples);
        self.tx_queue_util_hist
            .set_window_samples(cfg.window_samples);
    }

    /// Records one standalone turnaround RTT probe in microseconds.
    #[inline]
    pub fn record_rtt(&mut self, rtt_us: u32) {
        let _ = self.rtt_hist.record(rtt_us);
    }

    /// Records one tunnel tick at monotonic `now_ms` (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record_tick(&mut self, now_ms: u32, sample: SerialTunnelSample) -> SerialTunnelOutcome {
        self.last_now_ms = now_ms;
        if sample.rx_frames > 0 || sample.rx_bytes > 0 {
            self.last_rx_ms = now_ms;
            self.seen_rx = true;
        }
        self.last_tx_queue_depth_bytes = sample.tx_queue_depth_bytes;
        let queue_util = permille_u32(
            sample.tx_queue_depth_bytes,
            self.cfg.tx_queue_capacity_bytes,
        );

        self.active_counts.add_sample(&sample);
        self.lifetime_counts.add_sample(&sample);

        if let Some(rtt) = sample.rtt_us {
            let _ = self.rtt_hist.record(rtt);
        }
        let window_closed = self.tx_queue_util_hist.record(u32::from(queue_util));
        if window_closed {
            if self.rtt_hist.active_count() > 0 {
                let _ = self.rtt_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = SerialTunnelCounts::EMPTY;
        }

        let win = self.window_counts();
        SerialTunnelOutcome {
            health: self.health_at(now_ms),
            tx_queue_util_permille: queue_util,
            error_permille: win.error_permille(),
            backpressure_permille: win.backpressure_permille(),
            window_closed,
        }
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.tx_queue_util_hist.flush() {
            return false;
        }
        if self.rtt_hist.active_count() > 0 {
            let _ = self.rtt_hist.flush();
        }
        self.published_counts = self.active_counts;
        self.active_counts = SerialTunnelCounts::EMPTY;
        true
    }

    /// Clears all counters, timestamps, and histograms while preserving `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn window_counts(&self) -> &SerialTunnelCounts {
        if self.tx_queue_util_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &SerialTunnelCounts {
        &self.lifetime_counts
    }

    #[inline]
    pub const fn since_last_rx_ms(&self, now_ms: u32) -> u32 {
        if self.seen_rx {
            now_ms.wrapping_sub(self.last_rx_ms)
        } else {
            0
        }
    }

    #[inline]
    pub fn rtt_stats(&self) -> TunnelDistStats {
        TunnelDistStats::from_rolling(&self.rtt_hist)
    }

    #[inline]
    pub fn tx_queue_util_stats(&self) -> TunnelDistStats {
        TunnelDistStats::from_rolling(&self.tx_queue_util_hist)
    }

    /// Evaluates non-latching [`SerialTunnelHealth`] at monotonic `now_ms`.
    pub const fn health_at(&self, now_ms: u32) -> SerialTunnelHealth {
        let win = self.window_counts();
        if win.is_idle() {
            return SerialTunnelHealth::Idle;
        }
        let c = &self.cfg;
        let err_pm = win.error_permille();
        let bp_pm = win.backpressure_permille();
        let rx_timed_out = c.stall_timeout_ms > 0
            && win.tx_frames > 0
            && self.seen_rx
            && now_ms.wrapping_sub(self.last_rx_ms) >= c.stall_timeout_ms;

        if win.stalled_ticks > 0
            || rx_timed_out
            || (c.stalled_error_permille > 0 && err_pm >= c.stalled_error_permille)
            || (c.stalled_rtt_max_us > 0 && self.rtt_hist.max_us() > c.stalled_rtt_max_us)
        {
            return SerialTunnelHealth::Stalled;
        }
        if c.noisy_error_permille > 0 && err_pm >= c.noisy_error_permille {
            return SerialTunnelHealth::Noisy;
        }
        if (c.backpressure_drop_permille > 0 && bp_pm >= c.backpressure_drop_permille)
            || (c.backpressure_queue_permille > 0
                && self.tx_queue_util_hist.max_us() >= c.backpressure_queue_permille as u32)
        {
            return SerialTunnelHealth::Backpressured;
        }
        SerialTunnelHealth::Nominal
    }

    /// Evaluates health at the most recently recorded tick timestamp.
    #[inline]
    pub const fn health(&self) -> SerialTunnelHealth {
        self.health_at(self.last_now_ms)
    }

    /// Captures a complete point-in-time [`SerialTunnelSnapshot`] at monotonic `now_ms`.
    pub fn snapshot(&self, now_ms: u32) -> SerialTunnelSnapshot {
        let win = *self.window_counts();
        SerialTunnelSnapshot {
            kind: self.cfg.kind,
            health: self.health_at(now_ms),
            tx_queue_capacity_bytes: self.cfg.tx_queue_capacity_bytes,
            tx_queue_depth_bytes: self.last_tx_queue_depth_bytes,
            tx_queue_util_permille: permille_u32(
                self.last_tx_queue_depth_bytes,
                self.cfg.tx_queue_capacity_bytes,
            ),
            since_last_rx_ms: self.since_last_rx_ms(now_ms),
            window_samples: self.tx_queue_util_hist.window_samples(),
            windows_completed: self.tx_queue_util_hist.windows_completed(),
            error_permille: win.error_permille(),
            backpressure_permille: win.backpressure_permille(),
            lifetime_error_permille: self.lifetime_counts.error_permille(),
            lifetime_backpressure_permille: self.lifetime_counts.backpressure_permille(),
            window: win,
            lifetime: self.lifetime_counts,
            rtt_us: self.rtt_stats(),
            tx_queue_util: self.tx_queue_util_stats(),
        }
    }

    /// Serializes tunnel telemetry at the last recorded timestamp as zero-`core::fmt` JSON.
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_serial_tunnel_json(self, self.last_now_ms, out)
    }
}

#[inline]
const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1000;
    }
    let val = if part <= (u32::MAX / 1000) {
        (part * 1000) / total
    } else {
        match ((part >> 10) * 1000).checked_div(total >> 10) {
            Some(v) => v,
            None => 1000,
        }
    };
    if val > 1000 { 1000 } else { val as u16 }
}

/// Shift-subtract `u64` division by `1_000_000_000` (zero `__udivdi3` / `__umoddi3` on RV32).
const fn divmod_u64_by_1e9(n: u64) -> (u64, u32) {
    const D: u64 = 1_000_000_000;
    let (mut q, mut r, mut bit) = (0u64, 0u64, 64u32);
    while bit > 0 {
        bit -= 1;
        r = (r << 1) | ((n >> bit) & 1);
        if r >= D {
            r -= D;
            q |= 1u64 << bit;
        }
    }
    (q, r as u32)
}

fn write_u64_no_div64(w: &mut ByteWriter<'_>, val: u64) -> Result<(), WebFrameError> {
    if val <= u32::MAX as u64 {
        return w.u32(val as u32);
    }
    let mut chunks = [0u32; 2];
    let (hi_mid, lo) = divmod_u64_by_1e9(val);
    let (lead, count) = if hi_mid <= u32::MAX as u64 {
        chunks[0] = lo;
        (hi_mid as u32, 1usize)
    } else {
        let (hi, mid) = divmod_u64_by_1e9(hi_mid);
        chunks = [mid, lo];
        (hi as u32, 2usize)
    };
    w.u32(lead)?;
    for &c in chunks.iter().take(count) {
        let mut v = c;
        let mut digits = [b'0'; 9];
        for d in digits.iter_mut().rev() {
            *d = b'0' + (v % 10) as u8;
            v /= 10;
        }
        w.bytes(&digits)?;
    }
    Ok(())
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_u64(w: &mut ByteWriter<'_>, key: &[u8], val: u64) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    write_u64_no_div64(w, val)
}

fn write_counts_json(w: &mut ByteWriter<'_>, c: &SerialTunnelCounts) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"ticks\":", c.ticks)?;
    kv_u32(w, b",\"rx_frames\":", c.rx_frames)?;
    kv_u32(w, b",\"tx_frames\":", c.tx_frames)?;
    kv_u64(w, b",\"rx_bytes\":", c.rx_bytes)?;
    kv_u64(w, b",\"tx_bytes\":", c.tx_bytes)?;
    kv_u32(w, b",\"crc_errors\":", c.crc_errors)?;
    kv_u32(w, b",\"sync_errors\":", c.sync_errors)?;
    kv_u32(w, b",\"framing_errors\":", c.framing_errors)?;
    kv_u32(w, b",\"backpressure_drops\":", c.backpressure_drops)?;
    kv_u32(w, b",\"stalled_ticks\":", c.stalled_ticks)?;
    kv_u32(w, b",\"peak_tx_queue_bytes\":", c.peak_tx_queue_bytes)?;
    w.byte(b'}')
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &TunnelDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", st.samples)?;
    kv_u32(w, b",\"avg\":", st.avg)?;
    kv_u32(w, b",\"p50\":", st.p50)?;
    kv_u32(w, b",\"p90\":", st.p90)?;
    kv_u32(w, b",\"p99\":", st.p99)?;
    kv_u32(w, b",\"max\":", st.max)?;
    kv_u32(w, b",\"lifetime_max\":", st.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuSerialTunnelMonitor`] evaluated at monotonic `now_ms` (strictly omitting any `min` keys).
pub fn write_serial_tunnel_json<const OCTAVES: usize>(
    monitor: &McuSerialTunnelMonitor<OCTAVES>,
    now_ms: u32,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot(now_ms);
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"kind\":\"")?;
    w.bytes(s.kind.as_str().as_bytes())?;
    w.bytes(b"\",\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(
        w,
        b",\"tx_queue_capacity_bytes\":",
        s.tx_queue_capacity_bytes,
    )?;
    kv_u32(w, b",\"tx_queue_depth_bytes\":", s.tx_queue_depth_bytes)?;
    kv_u32(
        w,
        b",\"tx_queue_util_permille\":",
        u32::from(s.tx_queue_util_permille),
    )?;
    kv_u32(w, b",\"since_last_rx_ms\":", s.since_last_rx_ms)?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    kv_u32(w, b",\"error_permille\":", u32::from(s.error_permille))?;
    kv_u32(
        w,
        b",\"backpressure_permille\":",
        u32::from(s.backpressure_permille),
    )?;
    kv_u32(
        w,
        b",\"lifetime_error_permille\":",
        u32::from(s.lifetime_error_permille),
    )?;
    kv_u32(
        w,
        b",\"lifetime_backpressure_permille\":",
        u32::from(s.lifetime_backpressure_permille),
    )?;
    w.bytes(b",\"window\":")?;
    write_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"rtt_us\":")?;
    write_dist_json(w, &s.rtt_us)?;
    w.bytes(b",\"tx_queue_util\":")?;
    write_dist_json(w, &s.tx_queue_util)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
