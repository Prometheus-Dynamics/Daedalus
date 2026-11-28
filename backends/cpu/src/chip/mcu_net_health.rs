//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! MCU network interface health, link-flap, socket, and latency monitor
//! ([`McuNetworkHealthMonitor`]).
//!
//! Tracks one MCU network interface (`Ethernet`, `UsbNcm`, `Wifi`, `UsbUart` via
//! [`LinkTransportKind`]) over double-buffered rolling windows: link up/down flap counts,
//! wrap-safe `u32` link uptime, active IPv4 & addressing mode ([`NetAddrMode`]), RX/TX frame &
//! byte totals, error/drop counters and pure-32-bit drop permille, active & peak TCP socket
//! counts, rolling `AVG / P50 / P90 / P99 / MAX` (strictly omitting `min`) for `poll_us` and
//! `rtt_us` via [`RollingLogLinearHist`], deterministic [`NetLinkHealth`] classification, and
//! compact zero-`core::fmt` JSON export via [`write_net_health_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::mcu_link_health::LinkTransportKind;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143 us` at `base_shift = 0`).
pub const DEFAULT_NET_HEALTH_OCTAVES: usize = 16;
/// Default rolling poll window length in samples (`120`).
pub const DEFAULT_NET_HEALTH_WINDOW: u32 = 120;
/// Default rolling flap count at or above which health becomes [`NetLinkHealth::Flapping`].
pub const DEFAULT_NET_FLAP_THRESHOLD: u16 = 3;
/// Default rolling flap count at or above which health becomes [`NetLinkHealth::Faulted`].
pub const DEFAULT_NET_FAULT_FLAP_THRESHOLD: u16 = 10;
/// Default rolling drop/error permille (`>=`) that triggers [`NetLinkHealth::Degraded`] (`2.0%`).
pub const DEFAULT_NET_DEGRADED_DROP_PERMILLE: u16 = 20;
/// Default rolling drop/error permille (`>=`) that triggers [`NetLinkHealth::Faulted`] (`25.0%`).
pub const DEFAULT_NET_FAULT_DROP_PERMILLE: u16 = 250;
/// Default rolling `poll_max_us` (`>`) that triggers [`NetLinkHealth::Degraded`] (`10 ms`).
pub const DEFAULT_NET_DEGRADED_POLL_MAX_US: u32 = 10_000;
/// Default rolling `poll_max_us` (`>`) that triggers [`NetLinkHealth::Faulted`] (`100 ms`).
pub const DEFAULT_NET_FAULT_POLL_MAX_US: u32 = 100_000;
/// Default rolling `rtt_max_us` (`>`) that triggers [`NetLinkHealth::Degraded`] (`50 ms`).
pub const DEFAULT_NET_DEGRADED_RTT_MAX_US: u32 = 50_000;
/// Default configured TCP socket pool capacity (`8`).
pub const DEFAULT_NET_TCP_SOCKET_CAP: u16 = 8;

/// IPv4 address assignment mode for an MCU network interface.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum NetAddrMode {
    #[default]
    Unconfigured = 0,
    Dhcp = 1,
    LinkLocal = 2,
    Static = 3,
}

impl NetAddrMode {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unconfigured => "unconfigured",
            Self::Dhcp => "dhcp",
            Self::LinkLocal => "link_local",
            Self::Static => "static",
        }
    }
}

/// Overall operational health classification of the monitored network interface.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum NetLinkHealth {
    #[default]
    Down = 0,
    AcquiringIp = 1,
    Nominal = 2,
    Degraded = 3,
    Flapping = 4,
    Faulted = 5,
}

impl NetLinkHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Down => "down",
            Self::AcquiringIp => "acquiring_ip",
            Self::Nominal => "nominal",
            Self::Degraded => "degraded",
            Self::Flapping => "flapping",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration thresholds for [`McuNetworkHealthMonitor`] (`0` disables any threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetHealthConfig {
    pub transport: LinkTransportKind,
    pub window_samples: u32,
    pub base_shift: u8,
    pub flap_threshold: u16,
    pub fault_flap_threshold: u16,
    pub degraded_drop_permille: u16,
    pub fault_drop_permille: u16,
    pub degraded_poll_max_us: u32,
    pub fault_poll_max_us: u32,
    pub degraded_rtt_max_us: u32,
    pub tcp_socket_capacity: u16,
}

impl Default for NetHealthConfig {
    fn default() -> Self {
        Self::new(LinkTransportKind::Ethernet)
    }
}

impl NetHealthConfig {
    pub const fn new(transport: LinkTransportKind) -> Self {
        Self {
            transport,
            window_samples: DEFAULT_NET_HEALTH_WINDOW,
            base_shift: 0,
            flap_threshold: DEFAULT_NET_FLAP_THRESHOLD,
            fault_flap_threshold: DEFAULT_NET_FAULT_FLAP_THRESHOLD,
            degraded_drop_permille: DEFAULT_NET_DEGRADED_DROP_PERMILLE,
            fault_drop_permille: DEFAULT_NET_FAULT_DROP_PERMILLE,
            degraded_poll_max_us: DEFAULT_NET_DEGRADED_POLL_MAX_US,
            fault_poll_max_us: DEFAULT_NET_FAULT_POLL_MAX_US,
            degraded_rtt_max_us: DEFAULT_NET_DEGRADED_RTT_MAX_US,
            tcp_socket_capacity: DEFAULT_NET_TCP_SOCKET_CAP,
        }
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` microsecond latency summary (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetLatencyStats {
    pub samples: u32,
    pub avg_us: u32,
    pub p50_us: u32,
    pub p90_us: u32,
    pub p99_us: u32,
    pub max_us: u32,
    pub lifetime_max_us: u32,
}

impl NetLatencyStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
        lifetime_max_us: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg_us: cur.avg_us(),
            p50_us: cur.p50_us(),
            p90_us: cur.p90_us(),
            p99_us: cur.p99_us(),
            max_us: cur.max_us(),
            lifetime_max_us: hist.lifetime_max_us(),
        }
    }
}

/// Per-poll delta sample fed into [`McuNetworkHealthMonitor::record_poll`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetPollSample {
    pub link_up: bool,
    pub poll_us: u32,
    pub rtt_us: Option<u32>,
    pub rx_frames: u32,
    pub tx_frames: u32,
    pub rx_bytes: u32,
    pub tx_bytes: u32,
    pub rx_errors: u32,
    pub tx_errors: u32,
    pub rx_drops: u32,
    pub tx_drops: u32,
    pub active_tcp_sockets: u16,
}

/// Outcome returned by [`McuNetworkHealthMonitor::record_poll`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetPollOutcome {
    pub health: NetLinkHealth,
    pub link_changed: bool,
    pub flap_recorded: bool,
    pub window_closed: bool,
}

/// Cumulative and rolling traffic/drop counters snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetTrafficSnapshot {
    pub rx_frames: u32,
    pub tx_frames: u32,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub rx_errors: u32,
    pub tx_errors: u32,
    pub rx_drops: u32,
    pub tx_drops: u32,
    pub window_drop_permille: u16,
    pub lifetime_drop_permille: u16,
}

impl NetTrafficSnapshot {
    const EMPTY: Self = Self {
        rx_frames: 0,
        tx_frames: 0,
        rx_bytes: 0,
        tx_bytes: 0,
        rx_errors: 0,
        tx_errors: 0,
        rx_drops: 0,
        tx_drops: 0,
        window_drop_permille: 0,
        lifetime_drop_permille: 0,
    };

    #[inline]
    fn add_sample(&mut self, s: &NetPollSample) {
        self.rx_frames = self.rx_frames.saturating_add(s.rx_frames);
        self.tx_frames = self.tx_frames.saturating_add(s.tx_frames);
        self.rx_bytes = self.rx_bytes.saturating_add(u64::from(s.rx_bytes));
        self.tx_bytes = self.tx_bytes.saturating_add(u64::from(s.tx_bytes));
        self.rx_errors = self.rx_errors.saturating_add(s.rx_errors);
        self.tx_errors = self.tx_errors.saturating_add(s.tx_errors);
        self.rx_drops = self.rx_drops.saturating_add(s.rx_drops);
        self.tx_drops = self.tx_drops.saturating_add(s.tx_drops);
    }

    #[inline]
    const fn drop_permille(&self) -> u16 {
        let bad = self
            .rx_drops
            .saturating_add(self.tx_drops)
            .saturating_add(self.rx_errors)
            .saturating_add(self.tx_errors);
        if bad == 0 {
            return 0;
        }
        permille_u32(
            bad,
            self.rx_frames
                .saturating_add(self.tx_frames)
                .saturating_add(bad),
        )
    }
}

/// Point-in-time snapshot of [`McuNetworkHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetHealthSnapshot {
    pub transport: LinkTransportKind,
    pub health: NetLinkHealth,
    pub link_up: bool,
    pub driver_fault: bool,
    pub addr_mode: NetAddrMode,
    pub ipv4: [u8; 4],
    pub link_uptime_ms: u32,
    pub last_uptime_ms: u32,
    pub total_uptime_ms: u64,
    pub flap_count: u16,
    pub lifetime_flap_count: u32,
    pub link_up_transitions: u32,
    pub link_down_transitions: u32,
    pub polls: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub active_tcp_sockets: u16,
    pub window_peak_tcp_sockets: u16,
    pub lifetime_peak_tcp_sockets: u16,
    pub tcp_socket_capacity: u16,
    pub traffic: NetTrafficSnapshot,
    pub poll_us: NetLatencyStats,
    pub rtt_us: NetLatencyStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WindowCounters {
    flaps: u16,
    peak_tcp_sockets: u16,
    traffic: NetTrafficSnapshot,
}

impl WindowCounters {
    const EMPTY: Self = Self {
        flaps: 0,
        peak_tcp_sockets: 0,
        traffic: NetTrafficSnapshot::EMPTY,
    };
}

/// Zero-alloc `#![no_std]` MCU network interface health, flap, traffic, socket, and latency
/// monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuNetworkHealthMonitor<const OCTAVES: usize = DEFAULT_NET_HEALTH_OCTAVES> {
    cfg: NetHealthConfig,
    link_up: bool,
    seen_link_up: bool,
    driver_fault: bool,
    link_up_since_ms: u32,
    last_now_ms: u32,
    last_uptime_ms: u32,
    committed_uptime_ms: u64,
    addr_mode: NetAddrMode,
    ipv4: [u8; 4],
    link_up_transitions: u32,
    link_down_transitions: u32,
    lifetime_flap_count: u32,
    traffic: NetTrafficSnapshot,
    active_tcp_sockets: u16,
    lifetime_peak_tcp_sockets: u16,
    polls: u32,
    active_win: WindowCounters,
    published_win: WindowCounters,
    poll_hist: RollingLogLinearHist<OCTAVES>,
    rtt_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuNetworkHealthMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(NetHealthConfig::default())
    }
}

impl<const OCTAVES: usize> McuNetworkHealthMonitor<OCTAVES> {
    /// Creates a new monitor with `cfg` (`link_up = false`, `Unconfigured`, zero counters).
    pub const fn new(cfg: NetHealthConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            link_up: false,
            seen_link_up: false,
            driver_fault: false,
            link_up_since_ms: 0,
            last_now_ms: 0,
            last_uptime_ms: 0,
            committed_uptime_ms: 0,
            addr_mode: NetAddrMode::Unconfigured,
            ipv4: [0; 4],
            link_up_transitions: 0,
            link_down_transitions: 0,
            lifetime_flap_count: 0,
            traffic: NetTrafficSnapshot::EMPTY,
            active_tcp_sockets: 0,
            lifetime_peak_tcp_sockets: 0,
            polls: 0,
            active_win: WindowCounters::EMPTY,
            published_win: WindowCounters::EMPTY,
            poll_hist: hist,
            rtt_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &NetHealthConfig {
        &self.cfg
    }

    /// Replaces configuration thresholds and updates rolling window length on both histograms.
    pub fn set_config(&mut self, cfg: NetHealthConfig) {
        self.cfg = cfg;
        self.poll_hist.set_window_samples(cfg.window_samples);
        self.rtt_hist.set_window_samples(cfg.window_samples);
    }

    /// Sets or clears an explicit driver/PHY hard fault flag (never latches permanently).
    #[inline]
    pub fn set_driver_fault(&mut self, faulted: bool) {
        self.driver_fault = faulted;
    }

    #[inline]
    pub fn set_ipv4(&mut self, mode: NetAddrMode, ipv4: [u8; 4]) {
        self.addr_mode = mode;
        self.ipv4 = ipv4;
    }

    #[inline]
    pub fn clear_ipv4(&mut self) {
        self.addr_mode = NetAddrMode::Unconfigured;
        self.ipv4 = [0; 4];
    }

    /// Returns `true` when an IPv4 address is configured (`mode != Unconfigured && ipv4 != 0`).
    #[inline]
    pub const fn has_ipv4(&self) -> bool {
        !matches!(self.addr_mode, NetAddrMode::Unconfigured)
            && (self.ipv4[0] | self.ipv4[1] | self.ipv4[2] | self.ipv4[3]) != 0
    }

    /// Updates physical/logical link carrier state at monotonic `now_ms`.
    ///
    /// Returns `(link_changed, flap_recorded)`. Initial bring-up is counted as a link-up
    /// transition but not a flap; every subsequent `Up -> Down` or `Down -> Up` transition
    /// increments rolling and lifetime flap counts.
    pub fn set_link_up(&mut self, now_ms: u32, up: bool) -> (bool, bool) {
        self.last_now_ms = now_ms;
        if up == self.link_up {
            return (false, false);
        }
        self.link_up = up;
        let mut flapped = false;
        if up {
            self.link_up_since_ms = now_ms;
            self.link_up_transitions = self.link_up_transitions.saturating_add(1);
            if self.seen_link_up {
                flapped = true;
            } else {
                self.seen_link_up = true;
            }
        } else {
            let span = now_ms.wrapping_sub(self.link_up_since_ms);
            self.last_uptime_ms = span;
            self.committed_uptime_ms = self.committed_uptime_ms.saturating_add(u64::from(span));
            self.link_down_transitions = self.link_down_transitions.saturating_add(1);
            flapped = true;
        }
        if flapped {
            self.active_win.flaps = self.active_win.flaps.saturating_add(1);
            self.lifetime_flap_count = self.lifetime_flap_count.saturating_add(1);
        }
        (true, flapped)
    }

    /// Records one RTT probe latency sample in microseconds outside [`Self::record_poll`].
    #[inline]
    pub fn record_rtt(&mut self, rtt_us: u32) {
        let _ = self.rtt_hist.record(rtt_us);
    }

    /// Updates currently open TCP socket count and rolling/lifetime peaks.
    #[inline]
    pub fn record_tcp_sockets(&mut self, active: u16) {
        self.active_tcp_sockets = active;
        if active > self.active_win.peak_tcp_sockets {
            self.active_win.peak_tcp_sockets = active;
        }
        if active > self.lifetime_peak_tcp_sockets {
            self.lifetime_peak_tcp_sockets = active;
        }
    }

    /// Records one network poll tick at monotonic `now_ms`, updating link state, uptime, traffic,
    /// drops/errors, TCP socket peaks, `poll_us` & optional `rtt_us` histograms, and rolling
    /// window promotion.
    pub fn record_poll(&mut self, now_ms: u32, sample: NetPollSample) -> NetPollOutcome {
        let (link_changed, flap_recorded) = self.set_link_up(now_ms, sample.link_up);
        self.polls = self.polls.saturating_add(1);
        self.traffic.add_sample(&sample);
        self.active_win.traffic.add_sample(&sample);
        self.record_tcp_sockets(sample.active_tcp_sockets);

        if let Some(rtt) = sample.rtt_us {
            let _ = self.rtt_hist.record(rtt);
        }

        let window_closed = self.poll_hist.record(sample.poll_us);
        if window_closed {
            if self.rtt_hist.active_count() > 0 {
                let _ = self.rtt_hist.flush();
            }
            self.published_win = self.active_win;
            self.active_win = WindowCounters::EMPTY;
        }

        NetPollOutcome {
            health: self.health(),
            link_changed,
            flap_recorded,
            window_closed,
        }
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.poll_hist.flush() {
            return false;
        }
        if self.rtt_hist.active_count() > 0 {
            let _ = self.rtt_hist.flush();
        }
        self.published_win = self.active_win;
        self.active_win = WindowCounters::EMPTY;
        true
    }

    #[inline]
    const fn current_win(&self) -> &WindowCounters {
        if self.poll_hist.has_published() {
            &self.published_win
        } else {
            &self.active_win
        }
    }

    /// Wrap-safe continuous uptime in milliseconds at `now_ms` (`0` while link is down).
    #[inline]
    pub const fn link_uptime_ms(&self, now_ms: u32) -> u32 {
        if self.link_up {
            now_ms.wrapping_sub(self.link_up_since_ms)
        } else {
            0
        }
    }

    /// Cumulative link-up time in milliseconds across all sessions including the current up span.
    #[inline]
    pub const fn total_uptime_ms(&self, now_ms: u32) -> u64 {
        if self.link_up {
            self.committed_uptime_ms
                .saturating_add(now_ms.wrapping_sub(self.link_up_since_ms) as u64)
        } else {
            self.committed_uptime_ms
        }
    }

    #[inline]
    pub const fn window_flap_count(&self) -> u16 {
        self.current_win().flaps
    }

    #[inline]
    pub const fn window_drop_permille(&self) -> u16 {
        self.current_win().traffic.drop_permille()
    }

    #[inline]
    pub const fn lifetime_drop_permille(&self) -> u16 {
        self.traffic.drop_permille()
    }

    #[inline]
    pub fn poll_stats(&self) -> NetLatencyStats {
        NetLatencyStats::from_rolling(&self.poll_hist)
    }

    #[inline]
    pub fn rtt_stats(&self) -> NetLatencyStats {
        NetLatencyStats::from_rolling(&self.rtt_hist)
    }

    /// Evaluates [`NetLinkHealth`] from live carrier/IP state and rolling flap, drop-permille,
    /// `poll_max_us`, and `rtt_max_us` thresholds.
    pub fn health(&self) -> NetLinkHealth {
        if self.driver_fault {
            return NetLinkHealth::Faulted;
        }
        let flaps = self.window_flap_count();
        if self.cfg.fault_flap_threshold > 0 && flaps >= self.cfg.fault_flap_threshold {
            return NetLinkHealth::Faulted;
        }
        if self.cfg.flap_threshold > 0 && flaps >= self.cfg.flap_threshold {
            return NetLinkHealth::Flapping;
        }
        if !self.link_up {
            return NetLinkHealth::Down;
        }
        if !self.has_ipv4() {
            return NetLinkHealth::AcquiringIp;
        }

        let drop_pm = self.window_drop_permille();
        let poll_max = self.poll_hist.max_us();
        let rtt_max = self.rtt_hist.max_us();

        if (self.cfg.fault_drop_permille > 0 && drop_pm >= self.cfg.fault_drop_permille)
            || (self.cfg.fault_poll_max_us > 0 && poll_max > self.cfg.fault_poll_max_us)
        {
            return NetLinkHealth::Faulted;
        }
        if (self.cfg.degraded_drop_permille > 0 && drop_pm >= self.cfg.degraded_drop_permille)
            || (self.cfg.degraded_poll_max_us > 0 && poll_max > self.cfg.degraded_poll_max_us)
            || (self.cfg.degraded_rtt_max_us > 0 && rtt_max > self.cfg.degraded_rtt_max_us)
        {
            return NetLinkHealth::Degraded;
        }
        NetLinkHealth::Nominal
    }

    /// Captures a complete point-in-time [`NetHealthSnapshot`] evaluated at `now_ms`.
    pub fn snapshot(&self, now_ms: u32) -> NetHealthSnapshot {
        let win = self.current_win();
        let mut traffic = self.traffic;
        traffic.window_drop_permille = win.traffic.drop_permille();
        traffic.lifetime_drop_permille = self.traffic.drop_permille();
        NetHealthSnapshot {
            transport: self.cfg.transport,
            health: self.health(),
            link_up: self.link_up,
            driver_fault: self.driver_fault,
            addr_mode: self.addr_mode,
            ipv4: self.ipv4,
            link_uptime_ms: self.link_uptime_ms(now_ms),
            last_uptime_ms: self.last_uptime_ms,
            total_uptime_ms: self.total_uptime_ms(now_ms),
            flap_count: win.flaps,
            lifetime_flap_count: self.lifetime_flap_count,
            link_up_transitions: self.link_up_transitions,
            link_down_transitions: self.link_down_transitions,
            polls: self.polls,
            window_samples: self.poll_hist.window_samples(),
            windows_completed: self.poll_hist.windows_completed(),
            active_tcp_sockets: self.active_tcp_sockets,
            window_peak_tcp_sockets: win.peak_tcp_sockets,
            lifetime_peak_tcp_sockets: self.lifetime_peak_tcp_sockets,
            tcp_socket_capacity: self.cfg.tcp_socket_capacity,
            traffic,
            poll_us: self.poll_stats(),
            rtt_us: self.rtt_stats(),
        }
    }

    /// Clears all runtime counters, link state, IPv4, sockets, and histograms while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes current network health state evaluated at the last recorded timestamp (`now_ms`)
    /// into `out` as zero-`core::fmt` JSON (strictly omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_net_health_json(self, self.last_now_ms, out)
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

fn kv_u16(w: &mut ByteWriter<'_>, key: &[u8], val: u16) -> Result<(), WebFrameError> {
    kv_u32(w, key, u32::from(val))
}

fn kv_u64(w: &mut ByteWriter<'_>, key: &[u8], val: u64) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    write_u64_no_div64(w, val)
}

fn kv_str(w: &mut ByteWriter<'_>, key: &[u8], val: &str) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bytes(val.as_bytes())?;
    w.byte(b'"')
}

fn write_ipv4(w: &mut ByteWriter<'_>, ip: [u8; 4]) -> Result<(), WebFrameError> {
    for (i, &oct) in ip.iter().enumerate() {
        if i > 0 {
            w.byte(b'.')?;
        }
        w.u32(u32::from(oct))?;
    }
    Ok(())
}

fn write_latency_json(w: &mut ByteWriter<'_>, st: &NetLatencyStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", st.samples)?;
    kv_u32(w, b",\"avg_us\":", st.avg_us)?;
    kv_u32(w, b",\"p50_us\":", st.p50_us)?;
    kv_u32(w, b",\"p90_us\":", st.p90_us)?;
    kv_u32(w, b",\"p99_us\":", st.p99_us)?;
    kv_u32(w, b",\"max_us\":", st.max_us)?;
    kv_u32(w, b",\"lifetime_max_us\":", st.lifetime_max_us)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuNetworkHealthMonitor`] evaluated at monotonic `now_ms` (strictly omitting any `min` keys).
pub fn write_net_health_json<const OCTAVES: usize>(
    monitor: &McuNetworkHealthMonitor<OCTAVES>,
    now_ms: u32,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot(now_ms);
    let t = &s.traffic;
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    kv_str(w, b"{\"transport\":\"", s.transport.as_str())?;
    kv_str(w, b",\"health\":\"", s.health.as_str())?;
    w.bytes(b",\"link_up\":")?;
    w.bool_lit(s.link_up)?;
    w.bytes(b",\"driver_fault\":")?;
    w.bool_lit(s.driver_fault)?;
    kv_str(w, b",\"addr_mode\":\"", s.addr_mode.as_str())?;
    w.bytes(b",\"ipv4\":\"")?;
    write_ipv4(w, s.ipv4)?;
    w.byte(b'"')?;
    kv_u32(w, b",\"link_uptime_ms\":", s.link_uptime_ms)?;
    kv_u32(w, b",\"last_uptime_ms\":", s.last_uptime_ms)?;
    kv_u64(w, b",\"total_uptime_ms\":", s.total_uptime_ms)?;
    kv_u16(w, b",\"flap_count\":", s.flap_count)?;
    kv_u32(w, b",\"lifetime_flap_count\":", s.lifetime_flap_count)?;
    kv_u32(w, b",\"link_up_transitions\":", s.link_up_transitions)?;
    kv_u32(w, b",\"link_down_transitions\":", s.link_down_transitions)?;
    kv_u32(w, b",\"polls\":", s.polls)?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;

    w.bytes(b",\"traffic\":{")?;
    kv_u32(w, b"\"rx_frames\":", t.rx_frames)?;
    kv_u32(w, b",\"tx_frames\":", t.tx_frames)?;
    kv_u64(w, b",\"rx_bytes\":", t.rx_bytes)?;
    kv_u64(w, b",\"tx_bytes\":", t.tx_bytes)?;
    kv_u32(w, b",\"rx_errors\":", t.rx_errors)?;
    kv_u32(w, b",\"tx_errors\":", t.tx_errors)?;
    kv_u32(w, b",\"rx_drops\":", t.rx_drops)?;
    kv_u32(w, b",\"tx_drops\":", t.tx_drops)?;
    kv_u16(w, b",\"window_drop_permille\":", t.window_drop_permille)?;
    kv_u16(w, b",\"lifetime_drop_permille\":", t.lifetime_drop_permille)?;

    w.bytes(b"},\"tcp\":{")?;
    kv_u16(w, b"\"active_sockets\":", s.active_tcp_sockets)?;
    kv_u16(w, b",\"window_peak_sockets\":", s.window_peak_tcp_sockets)?;
    kv_u16(
        w,
        b",\"lifetime_peak_sockets\":",
        s.lifetime_peak_tcp_sockets,
    )?;
    kv_u16(w, b",\"capacity\":", s.tcp_socket_capacity)?;

    w.bytes(b"},\"poll_us\":")?;
    write_latency_json(w, &s.poll_us)?;
    w.bytes(b",\"rtt_us\":")?;
    write_latency_json(w, &s.rtt_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
