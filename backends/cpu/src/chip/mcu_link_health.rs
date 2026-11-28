//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` multi-transport link quality &
//! hysteresis-protected failover monitor ([`McuLinkHealthTracker`]).
//!
//! Tracks up to `LINKS` concurrent MCU transports (`Ethernet`, `UsbNcm`, `Wifi`, `UsbUart`) with
//! per-link priority, rolling RTT `AVG / P50 / P90 / P99 / MAX` windows (strictly omitting
//! `min`), frame/error/drop/flap counters, pure-32-bit loss permille, and hysteresis-debounced
//! primary route selection (`select_primary_link`) that prevents flapping links from thrashing
//! the active route.

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default number of tracked transport links (`4`: Ethernet, USB-NCM, Wi-Fi, USB-UART).
pub const DEFAULT_LINK_COUNT: usize = 4;
/// Default sliding-window depth for per-link RTT statistics (`32` samples).
pub const DEFAULT_LINK_RTT_WINDOW: usize = 32;
/// Default per-sample loss permille at or above which a link is classified [`LinkState::Degraded`].
pub const DEFAULT_DEGRADED_LOSS_PERMILLE: u16 = 50;
/// Default RTT ceiling in microseconds above which a link is classified [`LinkState::Degraded`].
pub const DEFAULT_DEGRADED_RTT_US: u32 = 50_000;
/// Default consecutive clean `Up` samples required before promoting a higher-priority link.
pub const DEFAULT_PROMOTE_STREAK_REQUIRED: u16 = 5;

/// Physical or logical transport type for a tracked MCU link.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum LinkTransportKind {
    #[default]
    Ethernet = 0,
    UsbNcm = 1,
    Wifi = 2,
    UsbUart = 3,
}

impl LinkTransportKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ethernet => "ethernet",
            Self::UsbNcm => "usb_ncm",
            Self::Wifi => "wifi",
            Self::UsbUart => "usb_uart",
        }
    }
}

/// Current operational health state of one tracked transport link.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum LinkState {
    #[default]
    Down = 0,
    Degraded = 1,
    Up = 2,
}

impl LinkState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Down => "down",
            Self::Degraded => "degraded",
            Self::Up => "up",
        }
    }
}

/// Per-link configuration inside [`McuLinkHealthTracker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkSlotConfig {
    /// Transport classification (`Ethernet`, `UsbNcm`, `Wifi`, `UsbUart`).
    pub kind: LinkTransportKind,
    /// Selection priority (higher value wins; ties break toward lower link index).
    pub priority: u8,
    /// Administrative enable flag (`false` forces link to [`LinkState::Down`]).
    pub enabled: bool,
    /// Sample loss threshold in permille (`>=` triggers [`LinkState::Degraded`]; `0` disables).
    pub degraded_loss_permille: u16,
    /// Sample RTT ceiling in microseconds (`>` triggers [`LinkState::Degraded`]; `0` disables).
    pub degraded_rtt_us: u32,
    /// Consecutive `Up` samples required before preempting an already-active primary link.
    pub promote_streak_required: u16,
}

impl LinkSlotConfig {
    /// Creates an enabled link configuration with default degrade/hysteresis thresholds.
    pub const fn new(kind: LinkTransportKind, priority: u8) -> Self {
        Self {
            kind,
            priority,
            enabled: true,
            degraded_loss_permille: DEFAULT_DEGRADED_LOSS_PERMILLE,
            degraded_rtt_us: DEFAULT_DEGRADED_RTT_US,
            promote_streak_required: DEFAULT_PROMOTE_STREAK_REQUIRED,
        }
    }

    /// Creates a disabled placeholder slot.
    pub const fn disabled(kind: LinkTransportKind) -> Self {
        Self {
            kind,
            priority: 0,
            enabled: false,
            degraded_loss_permille: DEFAULT_DEGRADED_LOSS_PERMILLE,
            degraded_rtt_us: DEFAULT_DEGRADED_RTT_US,
            promote_streak_required: DEFAULT_PROMOTE_STREAK_REQUIRED,
        }
    }
}

/// Snapshot of one link's counters, health state, and rolling RTT window (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkSlotSnapshot {
    pub kind: LinkTransportKind,
    pub state: LinkState,
    pub priority: u8,
    pub enabled: bool,
    pub carrier_up: bool,
    pub tx_frames: u32,
    pub rx_frames: u32,
    pub crc_errors: u32,
    pub tx_drops: u32,
    pub link_flaps: u32,
    pub loss_permille: u16,
    pub last_loss_permille: u16,
    pub up_streak: u16,
    pub promote_streak_required: u16,
    pub rtt: StageWindowStats,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LinkSlot<const WINDOW: usize> {
    cfg: LinkSlotConfig,
    state: LinkState,
    has_sampled: bool,
    carrier_up: bool,
    tx_frames: u32,
    rx_frames: u32,
    crc_errors: u32,
    tx_drops: u32,
    link_flaps: u32,
    last_loss_permille: u16,
    up_streak: u16,
    rtt_window: StageWindow<WINDOW>,
}

impl<const WINDOW: usize> LinkSlot<WINDOW> {
    const fn new(cfg: LinkSlotConfig) -> Self {
        Self {
            cfg,
            state: LinkState::Down,
            has_sampled: false,
            carrier_up: false,
            tx_frames: 0,
            rx_frames: 0,
            crc_errors: 0,
            tx_drops: 0,
            link_flaps: 0,
            last_loss_permille: 0,
            up_streak: 0,
            rtt_window: StageWindow::new(),
        }
    }

    fn reset_stats(&mut self) {
        self.state = LinkState::Down;
        self.has_sampled = false;
        self.carrier_up = false;
        self.tx_frames = 0;
        self.rx_frames = 0;
        self.crc_errors = 0;
        self.tx_drops = 0;
        self.link_flaps = 0;
        self.last_loss_permille = 0;
        self.up_streak = 0;
        self.rtt_window.reset();
    }

    #[inline]
    const fn cumulative_loss_permille(&self) -> u16 {
        let errs = self.crc_errors.saturating_add(self.tx_drops);
        let total = self.rx_frames.saturating_add(errs);
        let pm = permille_u32_capped(errs, total);
        if pm > 1000 { 1000 } else { pm }
    }

    #[inline]
    const fn is_promotion_ready(&self) -> bool {
        self.cfg.enabled
            && matches!(self.state, LinkState::Up)
            && self.up_streak >= max_u16(self.cfg.promote_streak_required, 1)
    }

    fn snapshot(&self) -> LinkSlotSnapshot {
        LinkSlotSnapshot {
            kind: self.cfg.kind,
            state: self.state,
            priority: self.cfg.priority,
            enabled: self.cfg.enabled,
            carrier_up: self.carrier_up,
            tx_frames: self.tx_frames,
            rx_frames: self.rx_frames,
            crc_errors: self.crc_errors,
            tx_drops: self.tx_drops,
            link_flaps: self.link_flaps,
            loss_permille: self.cumulative_loss_permille(),
            last_loss_permille: self.last_loss_permille,
            up_streak: self.up_streak,
            promote_streak_required: self.cfg.promote_streak_required,
            rtt: self.rtt_window.summary(),
        }
    }
}

/// Zero-alloc `#![no_std]` multi-transport link quality & hysteresis-protected failover monitor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuLinkHealthTracker<
    const LINKS: usize = DEFAULT_LINK_COUNT,
    const WINDOW: usize = DEFAULT_LINK_RTT_WINDOW,
> {
    slots: [LinkSlot<WINDOW>; LINKS],
    active_primary: Option<usize>,
    route_switches: u32,
}

impl Default for McuLinkHealthTracker<DEFAULT_LINK_COUNT, DEFAULT_LINK_RTT_WINDOW> {
    fn default() -> Self {
        Self::standard_transports()
    }
}

impl McuLinkHealthTracker<DEFAULT_LINK_COUNT, DEFAULT_LINK_RTT_WINDOW> {
    /// Creates a canonical 4-link tracker ordered by descending priority:
    /// `[Ethernet(100), UsbNcm(80), Wifi(60), UsbUart(40)]`.
    pub const fn standard_transports() -> Self {
        Self::new([
            LinkSlotConfig::new(LinkTransportKind::Ethernet, 100),
            LinkSlotConfig::new(LinkTransportKind::UsbNcm, 80),
            LinkSlotConfig::new(LinkTransportKind::Wifi, 60),
            LinkSlotConfig::new(LinkTransportKind::UsbUart, 40),
        ])
    }
}

impl<const LINKS: usize, const WINDOW: usize> McuLinkHealthTracker<LINKS, WINDOW> {
    /// Creates a tracker from per-link configurations (`const fn` for `static` placement).
    pub const fn new(configs: [LinkSlotConfig; LINKS]) -> Self {
        let mut slots =
            [LinkSlot::new(LinkSlotConfig::disabled(LinkTransportKind::Ethernet)); LINKS];
        let mut i = 0;
        while i < LINKS {
            slots[i] = LinkSlot::new(configs[i]);
            i += 1;
        }
        Self {
            slots,
            active_primary: None,
            route_switches: 0,
        }
    }

    /// Resets all link telemetry, flap counters, RTT windows, and active route selection while
    /// preserving per-link configuration.
    pub fn reset(&mut self) {
        let mut i = 0;
        while i < LINKS {
            self.slots[i].reset_stats();
            i += 1;
        }
        self.active_primary = None;
        self.route_switches = 0;
    }

    /// Enables or administratively disables `link_idx`. Disabling forces [`LinkState::Down`].
    pub fn set_link_enabled(&mut self, link_idx: usize, enabled: bool) -> bool {
        if link_idx >= LINKS {
            return false;
        }
        self.slots[link_idx].cfg.enabled = enabled;
        if !enabled {
            self.slots[link_idx].state = LinkState::Down;
            self.slots[link_idx].up_streak = 0;
        }
        true
    }

    /// Records one health sample for `link_idx` (`carrier_up`, `rtt_us`, `rx_ok`, `crc_err`,
    /// `tx_drop`) and returns the updated [`LinkState`] (or `None` if `link_idx >= LINKS`).
    pub fn record_link_sample(
        &mut self,
        link_idx: usize,
        carrier_up: bool,
        rtt_us: u32,
        rx_ok: u32,
        crc_err: u32,
        tx_drop: u32,
    ) -> Option<LinkState> {
        if link_idx >= LINKS {
            return None;
        }
        let slot = &mut self.slots[link_idx];
        if slot.has_sampled && slot.carrier_up != carrier_up {
            slot.link_flaps = slot.link_flaps.saturating_add(1);
        }
        slot.has_sampled = true;
        slot.carrier_up = carrier_up;

        slot.rx_frames = slot.rx_frames.saturating_add(rx_ok);
        slot.tx_frames = slot.tx_frames.saturating_add(rx_ok.saturating_add(tx_drop));
        slot.crc_errors = slot.crc_errors.saturating_add(crc_err);
        slot.tx_drops = slot.tx_drops.saturating_add(tx_drop);

        let sample_errs = crc_err.saturating_add(tx_drop);
        let sample_total = rx_ok.saturating_add(sample_errs);
        let sample_loss_pm = if sample_total > 0 {
            let pm = permille_u32_capped(sample_errs, sample_total);
            if pm > 1000 { 1000 } else { pm }
        } else {
            0
        };
        slot.last_loss_permille = sample_loss_pm;

        if !slot.cfg.enabled || !carrier_up {
            slot.state = LinkState::Down;
            slot.up_streak = 0;
            return Some(slot.state);
        }

        if rtt_us > 0 {
            slot.rtt_window.record(rtt_us);
        }

        let loss_degraded = slot.cfg.degraded_loss_permille > 0
            && sample_loss_pm >= slot.cfg.degraded_loss_permille;
        let rtt_degraded = slot.cfg.degraded_rtt_us > 0 && rtt_us > slot.cfg.degraded_rtt_us;

        if loss_degraded || rtt_degraded {
            slot.state = LinkState::Degraded;
            slot.up_streak = 0;
        } else {
            slot.state = LinkState::Up;
            slot.up_streak = slot.up_streak.saturating_add(1);
        }

        Some(slot.state)
    }

    /// Selects the active primary transport with hysteresis protection on upgrades.
    ///
    /// - Never selects a [`LinkState::Down`] or disabled link.
    /// - Immediately fails over when there is no active link or the active link goes `Down`.
    /// - When the active link is `Degraded`, upgrades to the highest-priority `Up` link that is
    ///   either promotion-ready (`up_streak >= promote_streak_required`) or has never flapped.
    /// - When the active link is `Up`, stays on it unless a strictly higher-priority `Up` link
    ///   has sustained `promote_streak_required` consecutive `Up` samples.
    pub fn select_primary_link(&mut self) -> Option<usize> {
        let prev = self.active_primary;
        let next = match prev {
            Some(cur) if cur < LINKS && self.slots[cur].cfg.enabled => {
                match self.slots[cur].state {
                    LinkState::Up => {
                        let cur_prio = self.slots[cur].cfg.priority;
                        if let Some(better) = self.best_promotion_ready_up_above(cur_prio) {
                            Some(better)
                        } else {
                            Some(cur)
                        }
                    }
                    LinkState::Degraded => self
                        .best_failover_up_from_degraded()
                        .or_else(|| self.best_by_state(LinkState::Degraded)),
                    LinkState::Down => self.best_any_live(),
                }
            }
            _ => self.best_any_live(),
        };

        if next != prev && prev.is_some() && next.is_some() {
            self.route_switches = self.route_switches.saturating_add(1);
        }
        self.active_primary = next;
        next
    }

    #[inline]
    pub const fn active_primary(&self) -> Option<usize> {
        self.active_primary
    }

    #[inline]
    pub const fn route_switches(&self) -> u32 {
        self.route_switches
    }

    /// Returns a complete snapshot for `link_idx`, or `None` if out of range.
    pub fn link_snapshot(&self, link_idx: usize) -> Option<LinkSlotSnapshot> {
        if link_idx < LINKS {
            Some(self.slots[link_idx].snapshot())
        } else {
            None
        }
    }

    /// Zero-`core::fmt`, zero-alloc JSON export for all links (strictly omitting any `min` keys).
    pub fn write_links_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_links_json(self, out)
    }

    fn best_any_live(&self) -> Option<usize> {
        self.best_by_state(LinkState::Up)
            .or_else(|| self.best_by_state(LinkState::Degraded))
    }

    fn best_by_state(&self, target: LinkState) -> Option<usize> {
        let mut best: Option<usize> = None;
        let mut best_prio = 0u8;
        let mut i = 0;
        while i < LINKS {
            let slot = &self.slots[i];
            if slot.cfg.enabled
                && slot.state == target
                && (best.is_none() || slot.cfg.priority > best_prio)
            {
                best = Some(i);
                best_prio = slot.cfg.priority;
            }
            i += 1;
        }
        best
    }

    fn best_promotion_ready_up_above(&self, min_exclusive_prio: u8) -> Option<usize> {
        let mut best: Option<usize> = None;
        let mut best_prio = min_exclusive_prio;
        let mut i = 0;
        while i < LINKS {
            let slot = &self.slots[i];
            if slot.is_promotion_ready() && slot.cfg.priority > best_prio {
                best = Some(i);
                best_prio = slot.cfg.priority;
            }
            i += 1;
        }
        best
    }

    fn best_failover_up_from_degraded(&self) -> Option<usize> {
        let mut best: Option<usize> = None;
        let mut best_prio = 0u8;
        let mut i = 0;
        while i < LINKS {
            let slot = &self.slots[i];
            let eligible = slot.cfg.enabled
                && slot.state == LinkState::Up
                && (slot.is_promotion_ready() || slot.link_flaps == 0);
            if eligible && (best.is_none() || slot.cfg.priority > best_prio) {
                best = Some(i);
                best_prio = slot.cfg.priority;
            }
            i += 1;
        }
        best
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuLinkHealthTracker`] (strictly omitting
/// any `min` keys).
pub fn write_links_json<const LINKS: usize, const WINDOW: usize>(
    tracker: &McuLinkHealthTracker<LINKS, WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);

    w.bytes(b"{\"active_primary\":")?;
    match tracker.active_primary() {
        Some(idx) => w.u32(idx as u32)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"has_primary\":")?;
    w.bool_lit(tracker.active_primary().is_some())?;
    w.bytes(b",\"route_switches\":")?;
    w.u32(tracker.route_switches())?;
    w.bytes(b",\"links\":[")?;
    let mut i = 0;
    while i < LINKS {
        if i > 0 {
            w.byte(b',')?;
        }
        if let Some(s) = tracker.link_snapshot(i) {
            w.bytes(b"{\"idx\":")?;
            w.u32(i as u32)?;
            w.bytes(b",\"kind\":\"")?;
            w.bytes(s.kind.as_str().as_bytes())?;
            w.bytes(b"\",\"state\":\"")?;
            w.bytes(s.state.as_str().as_bytes())?;
            w.bytes(b"\",\"priority\":")?;
            w.u32(u32::from(s.priority))?;
            w.bytes(b",\"enabled\":")?;
            w.bool_lit(s.enabled)?;
            w.bytes(b",\"carrier_up\":")?;
            w.bool_lit(s.carrier_up)?;
            w.bytes(b",\"tx_frames\":")?;
            w.u32(s.tx_frames)?;
            w.bytes(b",\"rx_frames\":")?;
            w.u32(s.rx_frames)?;
            w.bytes(b",\"crc_errors\":")?;
            w.u32(s.crc_errors)?;
            w.bytes(b",\"tx_drops\":")?;
            w.u32(s.tx_drops)?;
            w.bytes(b",\"link_flaps\":")?;
            w.u32(s.link_flaps)?;
            w.bytes(b",\"loss_permille\":")?;
            w.u32(u32::from(s.loss_permille))?;
            w.bytes(b",\"last_loss_permille\":")?;
            w.u32(u32::from(s.last_loss_permille))?;
            w.bytes(b",\"up_streak\":")?;
            w.u32(u32::from(s.up_streak))?;
            w.bytes(b",\"promote_streak_required\":")?;
            w.u32(u32::from(s.promote_streak_required))?;
            w.bytes(b",\"rtt_us\":")?;
            write_window_stats_json(&mut w, &s.rtt)?;
            w.byte(b'}')?;
        }
        i += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}

#[inline]
const fn max_u16(a: u16, b: u16) -> u16 {
    if a >= b { a } else { b }
}

#[inline]
const fn permille_u32_capped(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    let val = if num <= (u32::MAX / 1000) {
        match (num * 1000).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((num >> 10) * 1000).checked_div(den >> 10) {
            Some(v) => v,
            None => u16::MAX as u32,
        }
    };
    if val > u16::MAX as u32 {
        u16::MAX
    } else {
        val as u16
    }
}
