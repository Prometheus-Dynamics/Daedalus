//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! concurrent DMA bus contention, throughput, stall, and underrun monitor
//! ([`McuDmaBusContentionMonitor`]).
//!
//! Tracks up to `MAX_CH` concurrent DMA peripherals (sanitized 8-byte ASCII tags, e.g. `"csi"`,
//! `"ppa"`, `"dsi"`, `"emac"`) over double-buffered rolling windows: per-frame bytes transferred,
//! wait/stall microseconds, underrun & timeout events, pure-32-bit aggregate throughput in KiB/s
//! against a configurable `bus_budget_kib_per_s` (`bus_util_permille`), rolling
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) via
//! [`RollingLogLinearHist`] for aggregate stall `us` and bus utilization permille, per-channel
//! peak stall `us`, dominant contending channel attribution, non-latching [`DmaBusHealth`]
//! (`Clear | Contended | Saturated | Underrun`), and compact zero-`core::fmt` JSON via
//! [`write_dma_contention_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of tracked DMA channels (`4`).
pub const DEFAULT_DMA_CHANNELS: usize = 4;
/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_DMA_CONTENTION_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_DMA_CONTENTION_WINDOW: u32 = 120;
/// Default aggregate DMA bus budget (`200_000 KiB/s` ~= `200 MiB/s`).
pub const DEFAULT_DMA_BUS_BUDGET_KIB_PER_S: u32 = 200_000;
/// Default aggregate stall `max_us` (`>`) triggering [`DmaBusHealth::Contended`] (`2 ms`).
pub const DEFAULT_DMA_CONTENDED_STALL_US: u32 = 2_000;
/// Default bus utilization permille (`>=`) triggering [`DmaBusHealth::Contended`] (`70%`).
pub const DEFAULT_DMA_CONTENDED_UTIL_PERMILLE: u16 = 700;
/// Default aggregate stall `max_us` (`>`) triggering [`DmaBusHealth::Saturated`] (`10 ms`).
pub const DEFAULT_DMA_SATURATED_STALL_US: u32 = 10_000;
/// Default bus utilization permille (`>=`) triggering [`DmaBusHealth::Saturated`] (`90%`).
pub const DEFAULT_DMA_SATURATED_UTIL_PERMILLE: u16 = 900;
/// Default rolling underrun/timeout event count triggering [`DmaBusHealth::Underrun`] (`1`).
pub const DEFAULT_DMA_UNDERRUN_THRESHOLD: u32 = 1;
/// Fixed width in bytes of a sanitized ASCII channel tag (`8`).
pub const DMA_CHANNEL_TAG_LEN: usize = 8;

/// Error returned when registering a DMA channel into a full [`McuDmaBusContentionMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum DmaContentionError {
    ChannelsFull,
}

/// Non-latching DMA bus contention health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DmaBusHealth {
    #[default]
    Clear = 0,
    Contended = 1,
    Saturated = 2,
    Underrun = 3,
}

impl DmaBusHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::Contended => "contended",
            Self::Saturated => "saturated",
            Self::Underrun => "underrun",
        }
    }
}

/// Configuration thresholds for [`McuDmaBusContentionMonitor`] (`0` disables any optional check).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DmaContentionConfig {
    pub bus_budget_kib_per_s: u32,
    pub window_samples: u32,
    pub base_shift: u8,
    pub contended_stall_max_us: u32,
    pub contended_util_permille: u16,
    pub saturated_stall_max_us: u32,
    pub saturated_util_permille: u16,
    pub underrun_events_threshold: u32,
}

impl Default for DmaContentionConfig {
    fn default() -> Self {
        Self::new(DEFAULT_DMA_BUS_BUDGET_KIB_PER_S)
    }
}

impl DmaContentionConfig {
    pub const fn new(bus_budget_kib_per_s: u32) -> Self {
        Self {
            bus_budget_kib_per_s,
            window_samples: DEFAULT_DMA_CONTENTION_WINDOW,
            base_shift: 0,
            contended_stall_max_us: DEFAULT_DMA_CONTENDED_STALL_US,
            contended_util_permille: DEFAULT_DMA_CONTENDED_UTIL_PERMILLE,
            saturated_stall_max_us: DEFAULT_DMA_SATURATED_STALL_US,
            saturated_util_permille: DEFAULT_DMA_SATURATED_UTIL_PERMILLE,
            underrun_events_threshold: DEFAULT_DMA_UNDERRUN_THRESHOLD,
        }
    }
}

/// Per-channel per-frame DMA transfer and contention observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DmaChannelSample {
    pub bytes: u32,
    pub stall_us: u32,
    pub underruns: u32,
    pub timeouts: u32,
}

/// Outcome returned by [`McuDmaBusContentionMonitor::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DmaBusOutcome {
    pub health: DmaBusHealth,
    pub kib_per_s: u32,
    pub bus_util_permille: u16,
    pub aggregate_stall_us: u32,
    pub dominant_channel_idx: Option<u8>,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DmaDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl DmaDistStats {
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

/// Per-channel snapshot entry returned by [`McuDmaBusContentionMonitor::channel_snapshot`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DmaChannelSnapshot {
    pub idx: u8,
    pub name_tag: [u8; DMA_CHANNEL_TAG_LEN],
    pub window_kib: u32,
    pub window_peak_stall_us: u32,
    pub lifetime_peak_stall_us: u32,
    pub underruns: u32,
    pub timeouts: u32,
    pub lifetime_underruns: u32,
    pub lifetime_timeouts: u32,
}

/// Aggregate DMA bus snapshot returned by [`McuDmaBusContentionMonitor::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DmaBusSnapshot {
    pub health: DmaBusHealth,
    pub bus_budget_kib_per_s: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub frames: u32,
    pub last_kib_per_s: u32,
    pub peak_kib_per_s: u32,
    pub lifetime_peak_kib_per_s: u32,
    pub last_util_permille: u16,
    pub peak_util_permille: u16,
    pub underruns: u32,
    pub timeouts: u32,
    pub lifetime_underruns: u32,
    pub lifetime_timeouts: u32,
    pub dominant_channel_idx: Option<u8>,
    pub dominant_channel_tag: [u8; DMA_CHANNEL_TAG_LEN],
    pub stall_us: DmaDistStats,
    pub bus_util_permille: DmaDistStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ChannelWinState {
    window_kib: u32,
    peak_stall_us: u32,
    underruns: u32,
    timeouts: u32,
}

impl ChannelWinState {
    const EMPTY: Self = Self {
        window_kib: 0,
        peak_stall_us: 0,
        underruns: 0,
        timeouts: 0,
    };
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ChannelLifetimeState {
    name_tag: [u8; DMA_CHANNEL_TAG_LEN],
    lifetime_peak_stall_us: u32,
    lifetime_underruns: u32,
    lifetime_timeouts: u32,
}

impl ChannelLifetimeState {
    const EMPTY: Self = Self {
        name_tag: [0; DMA_CHANNEL_TAG_LEN],
        lifetime_peak_stall_us: 0,
        lifetime_underruns: 0,
        lifetime_timeouts: 0,
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BusWinState<const MAX_CH: usize> {
    frames: u32,
    peak_kib_per_s: u32,
    peak_util_permille: u16,
    underruns: u32,
    timeouts: u32,
    channels: [ChannelWinState; MAX_CH],
}

impl<const MAX_CH: usize> BusWinState<MAX_CH> {
    const EMPTY: Self = Self {
        frames: 0,
        peak_kib_per_s: 0,
        peak_util_permille: 0,
        underruns: 0,
        timeouts: 0,
        channels: [ChannelWinState::EMPTY; MAX_CH],
    };

    #[inline]
    const fn total_faults(&self) -> u32 {
        self.underruns.saturating_add(self.timeouts)
    }
}

/// Sanitizes up to [`DMA_CHANNEL_TAG_LEN`] (`8`) bytes of `name` into a NUL-padded JSON-safe
/// ASCII tag (`0x20..=0x7E` excluding `"` and `\`).
pub const fn sanitize_dma_channel_tag(name: &str) -> [u8; DMA_CHANNEL_TAG_LEN] {
    let src = name.as_bytes();
    let mut tag = [0u8; DMA_CHANNEL_TAG_LEN];
    let mut i = 0;
    while i < src.len() && i < DMA_CHANNEL_TAG_LEN {
        let b = src[i];
        if b == 0 {
            break;
        }
        tag[i] = sanitize_ascii_byte(b);
        i += 1;
    }
    tag
}

/// Zero-alloc `#![no_std]` concurrent DMA peripheral bus contention & underrun monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDmaBusContentionMonitor<
    const MAX_CH: usize = DEFAULT_DMA_CHANNELS,
    const OCTAVES: usize = DEFAULT_DMA_CONTENTION_OCTAVES,
> {
    cfg: DmaContentionConfig,
    channel_count: u8,
    channels: [ChannelLifetimeState; MAX_CH],
    active_win: BusWinState<MAX_CH>,
    published_win: BusWinState<MAX_CH>,
    last_kib_per_s: u32,
    last_util_permille: u16,
    lifetime_peak_kib_per_s: u32,
    lifetime_underruns: u32,
    lifetime_timeouts: u32,
    stall_hist: RollingLogLinearHist<OCTAVES>,
    util_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const MAX_CH: usize, const OCTAVES: usize> Default
    for McuDmaBusContentionMonitor<MAX_CH, OCTAVES>
{
    fn default() -> Self {
        Self::new(DmaContentionConfig::default())
    }
}

impl<const MAX_CH: usize, const OCTAVES: usize> McuDmaBusContentionMonitor<MAX_CH, OCTAVES> {
    /// Creates an empty DMA bus contention monitor with `cfg`.
    pub const fn new(cfg: DmaContentionConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            channel_count: 0,
            channels: [ChannelLifetimeState::EMPTY; MAX_CH],
            active_win: BusWinState::EMPTY,
            published_win: BusWinState::EMPTY,
            last_kib_per_s: 0,
            last_util_permille: 0,
            lifetime_peak_kib_per_s: 0,
            lifetime_underruns: 0,
            lifetime_timeouts: 0,
            stall_hist: hist,
            util_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &DmaContentionConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: DmaContentionConfig) {
        self.cfg = cfg;
        self.stall_hist.set_window_samples(cfg.window_samples);
        self.util_hist.set_window_samples(cfg.window_samples);
    }

    /// Registers one named DMA channel (sanitized 8-byte ASCII tag) and returns its slot index.
    pub fn register_channel(&mut self, name: &str) -> Result<u8, DmaContentionError> {
        let idx = usize::from(self.channel_count);
        let cap = if MAX_CH < 255 { MAX_CH } else { 255 };
        if idx >= cap {
            return Err(DmaContentionError::ChannelsFull);
        }
        self.channels[idx] = ChannelLifetimeState {
            name_tag: sanitize_dma_channel_tag(name),
            lifetime_peak_stall_us: 0,
            lifetime_underruns: 0,
            lifetime_timeouts: 0,
        };
        self.active_win.channels[idx] = ChannelWinState::EMPTY;
        self.published_win.channels[idx] = ChannelWinState::EMPTY;
        self.channel_count += 1;
        Ok(idx as u8)
    }

    /// Atomically registers all channel names in `names`, returning the new channel count or
    /// [`DmaContentionError::ChannelsFull`] without partial mutation.
    pub fn register_channels(&mut self, names: &[&str]) -> Result<u8, DmaContentionError> {
        let cap = if MAX_CH < 255 { MAX_CH } else { 255 };
        if names.len() > cap.saturating_sub(usize::from(self.channel_count)) {
            return Err(DmaContentionError::ChannelsFull);
        }
        for name in names {
            let _ = self.register_channel(name)?;
        }
        Ok(self.channel_count)
    }

    #[inline]
    pub const fn channel_count(&self) -> usize {
        self.channel_count as usize
    }

    /// Records one frame's per-channel DMA transfers, stalls, underruns, and timeouts (`O(ch)`,
    /// zero heap, zero float, zero `div64`).
    pub fn record_frame(
        &mut self,
        frame_period_us: u32,
        samples: &[DmaChannelSample],
    ) -> DmaBusOutcome {
        let count = usize::from(self.channel_count).min(MAX_CH);
        self.active_win.frames = self.active_win.frames.saturating_add(1);

        let mut total_bytes = 0u32;
        let mut agg_stall_us = 0u32;
        let mut frame_underruns = 0u32;
        let mut frame_timeouts = 0u32;

        for i in 0..count {
            let s = samples.get(i).copied().unwrap_or_default();
            total_bytes = total_bytes.saturating_add(s.bytes);
            agg_stall_us = agg_stall_us.saturating_add(s.stall_us);
            frame_underruns = frame_underruns.saturating_add(s.underruns);
            frame_timeouts = frame_timeouts.saturating_add(s.timeouts);

            let ws = &mut self.active_win.channels[i];
            ws.window_kib = ws.window_kib.saturating_add(s.bytes >> 10);
            if s.stall_us > ws.peak_stall_us {
                ws.peak_stall_us = s.stall_us;
            }
            ws.underruns = ws.underruns.saturating_add(s.underruns);
            ws.timeouts = ws.timeouts.saturating_add(s.timeouts);

            let lt = &mut self.channels[i];
            if s.stall_us > lt.lifetime_peak_stall_us {
                lt.lifetime_peak_stall_us = s.stall_us;
            }
            lt.lifetime_underruns = lt.lifetime_underruns.saturating_add(s.underruns);
            lt.lifetime_timeouts = lt.lifetime_timeouts.saturating_add(s.timeouts);
        }

        let kib_per_s = bytes_to_kib_per_s(total_bytes, frame_period_us);
        let util_pm = permille_u32(kib_per_s, self.cfg.bus_budget_kib_per_s);

        self.last_kib_per_s = kib_per_s;
        self.last_util_permille = util_pm;
        if kib_per_s > self.active_win.peak_kib_per_s {
            self.active_win.peak_kib_per_s = kib_per_s;
        }
        if kib_per_s > self.lifetime_peak_kib_per_s {
            self.lifetime_peak_kib_per_s = kib_per_s;
        }
        if util_pm > self.active_win.peak_util_permille {
            self.active_win.peak_util_permille = util_pm;
        }
        self.active_win.underruns = self.active_win.underruns.saturating_add(frame_underruns);
        self.active_win.timeouts = self.active_win.timeouts.saturating_add(frame_timeouts);
        self.lifetime_underruns = self.lifetime_underruns.saturating_add(frame_underruns);
        self.lifetime_timeouts = self.lifetime_timeouts.saturating_add(frame_timeouts);

        let _ = self.util_hist.record(u32::from(util_pm));
        let window_closed = self.stall_hist.record(agg_stall_us);
        if window_closed {
            if self.util_hist.active_count() > 0 {
                let _ = self.util_hist.flush();
            }
            self.published_win = self.active_win;
            self.active_win = BusWinState::EMPTY;
        }

        DmaBusOutcome {
            health: self.health(),
            kib_per_s,
            bus_util_permille: util_pm,
            aggregate_stall_us: agg_stall_us,
            dominant_channel_idx: self.dominant_channel(),
            window_closed,
        }
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.stall_hist.flush() {
            return false;
        }
        let _ = self.util_hist.flush();
        self.published_win = self.active_win;
        self.active_win = BusWinState::EMPTY;
        true
    }

    /// Clears all counters and histograms while preserving registered channels and `cfg`.
    pub fn reset(&mut self) {
        let mut chs = self.channels;
        let count = self.channel_count;
        for ch in chs.iter_mut().take(usize::from(count).min(MAX_CH)) {
            ch.lifetime_peak_stall_us = 0;
            ch.lifetime_underruns = 0;
            ch.lifetime_timeouts = 0;
        }
        *self = Self::new(self.cfg);
        self.channels = chs;
        self.channel_count = count;
    }

    #[inline]
    const fn current_win(&self) -> &BusWinState<MAX_CH> {
        if self.stall_hist.has_published() {
            &self.published_win
        } else {
            &self.active_win
        }
    }

    /// Evaluates non-latching [`DmaBusHealth`] (`Clear | Contended | Saturated | Underrun`).
    pub const fn health(&self) -> DmaBusHealth {
        let win = self.current_win();
        let c = &self.cfg;
        if c.underrun_events_threshold > 0 && win.total_faults() >= c.underrun_events_threshold {
            return DmaBusHealth::Underrun;
        }
        let stall_max = self.stall_hist.max_us();
        if (c.saturated_util_permille > 0 && win.peak_util_permille >= c.saturated_util_permille)
            || (c.saturated_stall_max_us > 0 && stall_max > c.saturated_stall_max_us)
        {
            return DmaBusHealth::Saturated;
        }
        if (c.contended_util_permille > 0 && win.peak_util_permille >= c.contended_util_permille)
            || (c.contended_stall_max_us > 0 && stall_max > c.contended_stall_max_us)
        {
            return DmaBusHealth::Contended;
        }
        DmaBusHealth::Clear
    }

    /// Identifies the dominant contending DMA channel in the current window (highest
    /// `peak_stall_us`, breaking ties by `underruns + timeouts`, or `None` when no contention).
    pub const fn dominant_channel(&self) -> Option<u8> {
        let count = if (self.channel_count as usize) < MAX_CH {
            self.channel_count as usize
        } else {
            MAX_CH
        };
        if count == 0 {
            return None;
        }
        let win = self.current_win();
        let (mut best_idx, mut best_stall, mut best_faults, mut i) = (0usize, 0u32, 0u32, 0usize);
        while i < count {
            let ch = &win.channels[i];
            let faults = ch.underruns.saturating_add(ch.timeouts);
            if ch.peak_stall_us > best_stall
                || (ch.peak_stall_us == best_stall && faults > best_faults)
            {
                best_idx = i;
                best_stall = ch.peak_stall_us;
                best_faults = faults;
            }
            i += 1;
        }
        if best_stall > 0 || best_faults > 0 {
            Some(best_idx as u8)
        } else {
            None
        }
    }

    /// Returns per-channel snapshot for registered channel `idx`.
    pub const fn channel_snapshot(&self, idx: usize) -> Option<DmaChannelSnapshot> {
        if idx >= self.channel_count as usize || idx >= MAX_CH {
            return None;
        }
        let ws = &self.current_win().channels[idx];
        let lt = &self.channels[idx];
        Some(DmaChannelSnapshot {
            idx: idx as u8,
            name_tag: lt.name_tag,
            window_kib: ws.window_kib,
            window_peak_stall_us: ws.peak_stall_us,
            lifetime_peak_stall_us: lt.lifetime_peak_stall_us,
            underruns: ws.underruns,
            timeouts: ws.timeouts,
            lifetime_underruns: lt.lifetime_underruns,
            lifetime_timeouts: lt.lifetime_timeouts,
        })
    }

    /// Captures a complete point-in-time [`DmaBusSnapshot`].
    pub fn snapshot(&self) -> DmaBusSnapshot {
        let win = self.current_win();
        let dom = self.dominant_channel();
        let dom_tag = match dom {
            Some(i) if (i as usize) < MAX_CH => self.channels[i as usize].name_tag,
            _ => [0; DMA_CHANNEL_TAG_LEN],
        };
        DmaBusSnapshot {
            health: self.health(),
            bus_budget_kib_per_s: self.cfg.bus_budget_kib_per_s,
            window_samples: self.stall_hist.window_samples(),
            windows_completed: self.stall_hist.windows_completed(),
            frames: win.frames,
            last_kib_per_s: self.last_kib_per_s,
            peak_kib_per_s: win.peak_kib_per_s,
            lifetime_peak_kib_per_s: self.lifetime_peak_kib_per_s,
            last_util_permille: self.last_util_permille,
            peak_util_permille: win.peak_util_permille,
            underruns: win.underruns,
            timeouts: win.timeouts,
            lifetime_underruns: self.lifetime_underruns,
            lifetime_timeouts: self.lifetime_timeouts,
            dominant_channel_idx: dom,
            dominant_channel_tag: dom_tag,
            stall_us: DmaDistStats::from_rolling(&self.stall_hist),
            bus_util_permille: DmaDistStats::from_rolling(&self.util_hist),
        }
    }

    /// Serializes current DMA contention telemetry into `out` as zero-`core::fmt` JSON.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_dma_contention_json(self, out)
    }
}

/// Pure-32-bit throughput conversion from `bytes` over `period_us` to `KiB/s` (zero `div64`).
#[inline]
pub const fn bytes_to_kib_per_s(bytes: u32, period_us: u32) -> u32 {
    if bytes == 0 || period_us == 0 {
        return 0;
    }
    if bytes <= u32::MAX / 15_625 {
        if period_us <= u32::MAX / 16 {
            (bytes * 15_625) / (period_us * 16)
        } else {
            (bytes * 976) / period_us
        }
    } else {
        let kib = bytes >> 10;
        if kib <= u32::MAX / 1_000_000 {
            (kib * 1_000_000) / period_us
        } else if period_us >= 1_000 {
            (kib.saturating_mul(1_000)) / (period_us / 1_000)
        } else {
            u32::MAX
        }
    }
}

#[inline]
const fn sanitize_ascii_byte(b: u8) -> u8 {
    if b >= 0x20 && b <= 0x7E && b != b'"' && b != b'\\' {
        b
    } else {
        b'_'
    }
}

#[inline]
const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= (u32::MAX / 1_000) {
        (part * 1_000) / total
    } else {
        match ((part >> 10) * 1_000).checked_div(total >> 10) {
            Some(v) => v,
            None => 1_000,
        }
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn kv(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_sanitized_tag(
    w: &mut ByteWriter<'_>,
    tag: &[u8; DMA_CHANNEL_TAG_LEN],
) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(sanitize_ascii_byte(b))?;
    }
    Ok(())
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &DmaDistStats) -> Result<(), WebFrameError> {
    kv(w, b"{\"samples\":", st.samples)?;
    kv(w, b",\"avg\":", st.avg)?;
    kv(w, b",\"p50\":", st.p50)?;
    kv(w, b",\"p90\":", st.p90)?;
    kv(w, b",\"p99\":", st.p99)?;
    kv(w, b",\"max\":", st.max)?;
    kv(w, b",\"lifetime_max\":", st.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuDmaBusContentionMonitor`] (strictly omitting any `min` keys).
pub fn write_dma_contention_json<const MAX_CH: usize, const OCTAVES: usize>(
    monitor: &McuDmaBusContentionMonitor<MAX_CH, OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot();
    let count = monitor.channel_count().min(MAX_CH);
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.byte(b'"')?;
    let header: [(&[u8], u32); 13] = [
        (b",\"bus_budget_kib_per_s\":", s.bus_budget_kib_per_s),
        (b",\"window_samples\":", s.window_samples),
        (b",\"windows_completed\":", s.windows_completed),
        (b",\"frames\":", s.frames),
        (b",\"last_kib_per_s\":", s.last_kib_per_s),
        (b",\"peak_kib_per_s\":", s.peak_kib_per_s),
        (b",\"lifetime_peak_kib_per_s\":", s.lifetime_peak_kib_per_s),
        (b",\"last_util_permille\":", s.last_util_permille as u32),
        (b",\"peak_util_permille\":", s.peak_util_permille as u32),
        (b",\"underruns\":", s.underruns),
        (b",\"timeouts\":", s.timeouts),
        (b",\"lifetime_underruns\":", s.lifetime_underruns),
        (b",\"lifetime_timeouts\":", s.lifetime_timeouts),
    ];
    for &(k, v) in &header {
        kv(w, k, v)?;
    }
    w.bytes(b",\"dominant_channel_idx\":")?;
    match s.dominant_channel_idx {
        Some(idx) => w.u32(u32::from(idx))?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"dominant_channel\":\"")?;
    write_sanitized_tag(w, &s.dominant_channel_tag)?;
    w.bytes(b"\",\"stall_us\":")?;
    write_dist_json(w, &s.stall_us)?;
    w.bytes(b",\"bus_util_permille\":")?;
    write_dist_json(w, &s.bus_util_permille)?;
    w.bytes(b",\"channels\":[")?;
    for idx in 0..count {
        let Some(ch) = monitor.channel_snapshot(idx) else {
            continue;
        };
        if idx > 0 {
            w.byte(b',')?;
        }
        kv(w, b"{\"idx\":", u32::from(ch.idx))?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(w, &ch.name_tag)?;
        let ch_kvs: [(&[u8], u32); 7] = [
            (b"\",\"window_kib\":", ch.window_kib),
            (b",\"window_peak_stall_us\":", ch.window_peak_stall_us),
            (b",\"lifetime_peak_stall_us\":", ch.lifetime_peak_stall_us),
            (b",\"underruns\":", ch.underruns),
            (b",\"timeouts\":", ch.timeouts),
            (b",\"lifetime_underruns\":", ch.lifetime_underruns),
            (b",\"lifetime_timeouts\":", ch.lifetime_timeouts),
        ];
        for &(k, v) in &ch_kvs {
            kv(w, k, v)?;
        }
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
