//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-sink camera-relay / multiplexed link health monitor ([`McuRelayLinkMonitor`]).
//!
//! Tracks up to `SINKS` downstream relay links in lockstep rolling windows plus lifetime totals:
//! per-sink `frames_sent`, `frames_acked`, `crc_err_count`, `drop_count`, `bytes_sent`,
//! `last_seen_ms`, `stale`; aggregate `total_frames`, `total_crc_errors`, `crc_err_rate_permille`,
//! `drop_rate_permille`, `tx_throughput_kbps`; rolling encode/tx latency `AVG/P50/P90/P99/MAX` +
//! `lifetime_max` (strictly omitting `min`); non-latching [`RelayVerdict`] (`Healthy | Lossy |
//! Stalled`); and zero-`core::fmt` `/v1/relay/health` JSON ([`write_relay_link_health_json`]).

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_RELAY_SINKS: usize = 4;
pub const DEFAULT_RELAY_OCTAVES: usize = 16;
pub const DEFAULT_RELAY_WINDOW: u32 = 120;
pub const DEFAULT_RELAY_STALE_TIMEOUT_MS: u32 = 1_500;
pub const DEFAULT_RELAY_LOSSY_CRC_PERMILLE: u16 = 10;
pub const DEFAULT_RELAY_STALLED_CRC_PERMILLE: u16 = 100;
pub const DEFAULT_RELAY_LOSSY_DROP_PERMILLE: u16 = 20;
pub const DEFAULT_RELAY_STALLED_DROP_PERMILLE: u16 = 250;
pub const DEFAULT_RELAY_LOSSY_LATENCY_P99_US: u32 = 5_000;
pub const DEFAULT_RELAY_STALLED_LATENCY_P99_US: u32 = 20_000;
pub const RELAY_SINK_TAG_LEN: usize = 12;

/// Non-latching multi-sink relay link health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RelayVerdict {
    #[default]
    Healthy = 0,
    Lossy = 1,
    Stalled = 2,
}

impl RelayVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Lossy => "lossy",
            Self::Stalled => "stalled",
        }
    }
}

/// Errors returned by [`McuRelayLinkMonitor`] sink operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum RelayLinkError {
    InvalidSinkIndex,
}

/// Configuration for [`McuRelayLinkMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayLinkConfig {
    pub stale_timeout_ms: u32,
    pub lossy_crc_permille: u16,
    pub stalled_crc_permille: u16,
    pub lossy_drop_permille: u16,
    pub stalled_drop_permille: u16,
    pub lossy_latency_p99_us: u32,
    pub stalled_latency_p99_us: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for RelayLinkConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl RelayLinkConfig {
    pub const fn new() -> Self {
        Self {
            stale_timeout_ms: DEFAULT_RELAY_STALE_TIMEOUT_MS,
            lossy_crc_permille: DEFAULT_RELAY_LOSSY_CRC_PERMILLE,
            stalled_crc_permille: DEFAULT_RELAY_STALLED_CRC_PERMILLE,
            lossy_drop_permille: DEFAULT_RELAY_LOSSY_DROP_PERMILLE,
            stalled_drop_permille: DEFAULT_RELAY_STALLED_DROP_PERMILLE,
            lossy_latency_p99_us: DEFAULT_RELAY_LOSSY_LATENCY_P99_US,
            stalled_latency_p99_us: DEFAULT_RELAY_STALLED_LATENCY_P99_US,
            window_samples: DEFAULT_RELAY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame relay transmission event fed to [`McuRelayLinkMonitor::record_tx`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelaySinkTxSample {
    pub sink_idx: usize,
    pub bytes_sent: u32,
    pub tx_latency_us: u32,
    pub acked: bool,
    pub crc_err: bool,
    pub dropped: bool,
    pub now_ms: u32,
}

/// Per-sink rolling window or lifetime frame & byte counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelaySinkCounts {
    pub frames_sent: u32,
    pub frames_acked: u32,
    pub crc_err_count: u32,
    pub drop_count: u32,
    pub bytes_sent: u32,
}

impl RelaySinkCounts {
    pub const EMPTY: Self = Self {
        frames_sent: 0,
        frames_acked: 0,
        crc_err_count: 0,
        drop_count: 0,
        bytes_sent: 0,
    };

    #[inline]
    pub const fn crc_err_rate_permille(&self) -> u16 {
        permille_u32(self.crc_err_count, self.frames_sent)
    }

    #[inline]
    pub const fn drop_rate_permille(&self) -> u16 {
        permille_u32(self.drop_count, self.frames_sent)
    }

    #[inline]
    fn record(&mut self, bytes_sent: u32, acked: bool, crc_err: bool, dropped: bool) {
        self.frames_sent = self.frames_sent.saturating_add(1);
        if acked {
            self.frames_acked = self.frames_acked.saturating_add(1);
        }
        if crc_err {
            self.crc_err_count = self.crc_err_count.saturating_add(1);
        }
        if dropped {
            self.drop_count = self.drop_count.saturating_add(1);
        }
        self.bytes_sent = self.bytes_sent.saturating_add(bytes_sent);
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` latency summary (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelayLatencyDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl RelayLatencyDistStats {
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

/// Point-in-time snapshot of one downstream relay sink slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RelaySinkSnapshot {
    pub index: u8,
    pub enabled: bool,
    pub tag: [u8; RELAY_SINK_TAG_LEN],
    pub tag_len: u8,
    pub frames_sent: u32,
    pub frames_acked: u32,
    pub crc_err_count: u32,
    pub drop_count: u32,
    pub bytes_sent: u32,
    pub crc_err_rate_permille: u16,
    pub drop_rate_permille: u16,
    pub last_seen_ms: u32,
    pub stale: bool,
    pub lifetime: RelaySinkCounts,
}

impl RelaySinkSnapshot {
    #[inline]
    pub fn tag_str(&self) -> &str {
        let len = (self.tag_len as usize).min(RELAY_SINK_TAG_LEN);
        core::str::from_utf8(&self.tag[..len]).unwrap_or("sink")
    }
}

/// Complete point-in-time snapshot of [`McuRelayLinkMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayLinkHealthSnapshot<const SINKS: usize = DEFAULT_RELAY_SINKS> {
    pub verdict: RelayVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub now_ms: u32,
    pub stale_timeout_ms: u32,
    pub enabled_sinks: u8,
    pub stale_sinks: u8,
    pub total_frames: u32,
    pub total_acked: u32,
    pub total_crc_errors: u32,
    pub total_drops: u32,
    pub total_bytes_sent: u32,
    pub crc_err_rate_permille: u16,
    pub drop_rate_permille: u16,
    pub tx_throughput_kbps: u32,
    pub lifetime: RelaySinkCounts,
    pub latency_us: RelayLatencyDistStats,
    pub sinks: [RelaySinkSnapshot; SINKS],
}

impl<const SINKS: usize> RelayLinkHealthSnapshot<SINKS> {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_relay_link_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SinkSlot {
    enabled: bool,
    has_seen: bool,
    tag: [u8; RELAY_SINK_TAG_LEN],
    tag_len: u8,
    last_seen_ms: u32,
    active: RelaySinkCounts,
    published: RelaySinkCounts,
    lifetime: RelaySinkCounts,
}

impl SinkSlot {
    const EMPTY: Self = Self {
        enabled: false,
        has_seen: false,
        tag: [0u8; RELAY_SINK_TAG_LEN],
        tag_len: 0,
        last_seen_ms: 0,
        active: RelaySinkCounts::EMPTY,
        published: RelaySinkCounts::EMPTY,
        lifetime: RelaySinkCounts::EMPTY,
    };
}

/// Sanitizes `raw` into up to [`RELAY_SINK_TAG_LEN`] JSON-safe ASCII bytes (`[a-z0-9_-]`).
pub const fn sanitize_relay_sink_tag(raw: &[u8]) -> ([u8; RELAY_SINK_TAG_LEN], u8) {
    let mut out = [0u8; RELAY_SINK_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < RELAY_SINK_TAG_LEN {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else if matches!(b, b' ' | b'.' | b'/' | b':') {
            b'_'
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    if len == 0 {
        return (*b"sink\0\0\0\0\0\0\0\0", 4);
    }
    (out, len as u8)
}

const fn default_sink_tag(idx: usize) -> ([u8; RELAY_SINK_TAG_LEN], u8) {
    let mut out = *b"sink00\0\0\0\0\0\0";
    if idx < 10 {
        out[4] = b'0' + idx as u8;
        (out, 5)
    } else {
        out[4] = b'0' + ((idx / 10) % 10) as u8;
        out[5] = b'0' + (idx % 10) as u8;
        (out, 6)
    }
}

/// Zero-alloc `#![no_std]` multi-sink camera-relay / multiplexed link health monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuRelayLinkMonitor<
    const SINKS: usize = DEFAULT_RELAY_SINKS,
    const OCTAVES: usize = DEFAULT_RELAY_OCTAVES,
> {
    cfg: RelayLinkConfig,
    last_clock_ms: u32,
    windows_completed: u32,
    active_has_start: bool,
    active_start_ms: u32,
    active_end_ms: u32,
    published_elapsed_ms: u32,
    latency_lifetime_max_us: u32,
    active_agg: RelaySinkCounts,
    published_agg: RelaySinkCounts,
    lifetime_agg: RelaySinkCounts,
    active_latency: LogLinearHist<OCTAVES>,
    published_latency: LogLinearHist<OCTAVES>,
    sinks: [SinkSlot; SINKS],
}

impl Default for McuRelayLinkMonitor<DEFAULT_RELAY_SINKS, DEFAULT_RELAY_OCTAVES> {
    fn default() -> Self {
        Self::new(RelayLinkConfig::default())
    }
}

impl<const SINKS: usize, const OCTAVES: usize> McuRelayLinkMonitor<SINKS, OCTAVES> {
    pub const fn new(cfg: RelayLinkConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            last_clock_ms: 0,
            windows_completed: 0,
            active_has_start: false,
            active_start_ms: 0,
            active_end_ms: 0,
            published_elapsed_ms: 0,
            latency_lifetime_max_us: 0,
            active_agg: RelaySinkCounts::EMPTY,
            published_agg: RelaySinkCounts::EMPTY,
            lifetime_agg: RelaySinkCounts::EMPTY,
            active_latency: h,
            published_latency: h,
            sinks: [SinkSlot::EMPTY; SINKS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &RelayLinkConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: RelayLinkConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn register_sink(&mut self, sink_idx: usize, tag: &[u8]) -> Result<(), RelayLinkError> {
        if sink_idx >= SINKS {
            return Err(RelayLinkError::InvalidSinkIndex);
        }
        let (clean, len) = sanitize_relay_sink_tag(tag);
        let slot = &mut self.sinks[sink_idx];
        slot.enabled = true;
        slot.tag = clean;
        slot.tag_len = len;
        Ok(())
    }

    pub fn disable_sink(&mut self, sink_idx: usize) -> Result<(), RelayLinkError> {
        if sink_idx >= SINKS {
            return Err(RelayLinkError::InvalidSinkIndex);
        }
        self.sinks[sink_idx].enabled = false;
        Ok(())
    }

    #[inline]
    pub fn poll(&mut self, now_ms: u32) -> RelayVerdict {
        self.last_clock_ms = now_ms;
        self.verdict_at(now_ms)
    }

    pub fn record_tx(&mut self, s: RelaySinkTxSample) -> Result<RelayVerdict, RelayLinkError> {
        if s.sink_idx >= SINKS {
            return Err(RelayLinkError::InvalidSinkIndex);
        }
        self.last_clock_ms = s.now_ms;
        if !self.active_has_start {
            self.active_start_ms = s.now_ms;
            self.active_has_start = true;
        }
        self.active_end_ms = s.now_ms;

        let slot = &mut self.sinks[s.sink_idx];
        if !slot.enabled {
            slot.enabled = true;
            if slot.tag_len == 0 {
                let (tag, len) = default_sink_tag(s.sink_idx);
                slot.tag = tag;
                slot.tag_len = len;
            }
        }
        slot.has_seen = true;
        slot.last_seen_ms = s.now_ms;
        slot.active
            .record(s.bytes_sent, s.acked, s.crc_err, s.dropped);
        slot.lifetime
            .record(s.bytes_sent, s.acked, s.crc_err, s.dropped);
        self.active_agg
            .record(s.bytes_sent, s.acked, s.crc_err, s.dropped);
        self.lifetime_agg
            .record(s.bytes_sent, s.acked, s.crc_err, s.dropped);

        self.active_latency.record(s.tx_latency_us);
        if s.tx_latency_us > self.latency_lifetime_max_us {
            self.latency_lifetime_max_us = s.tx_latency_us;
        }

        if self.active_agg.frames_sent >= self.cfg.window_samples {
            self.published_agg = self.active_agg;
            self.active_agg = RelaySinkCounts::EMPTY;
            self.published_elapsed_ms = elapsed_ms_since(self.active_end_ms, self.active_start_ms);
            self.active_start_ms = self.active_end_ms;
            self.published_latency = self.active_latency;
            self.active_latency.reset();
            for sl in &mut self.sinks {
                sl.published = sl.active;
                sl.active = RelaySinkCounts::EMPTY;
            }
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        Ok(self.verdict_at(s.now_ms))
    }

    #[inline]
    pub fn verdict(&self) -> RelayVerdict {
        self.verdict_at(self.last_clock_ms)
    }

    #[inline]
    pub fn verdict_at(&self, now_ms: u32) -> RelayVerdict {
        let (enabled, stale) = self.count_sink_staleness(now_ms);
        let agg = self.window_agg();
        let lat =
            RelayLatencyDistStats::from_hist(self.current_lat(), self.latency_lifetime_max_us);
        classify_verdict(&self.cfg, &agg, &lat, enabled, stale)
    }

    #[inline]
    pub fn snapshot(&self) -> RelayLinkHealthSnapshot<SINKS> {
        self.snapshot_at(self.last_clock_ms)
    }

    pub fn snapshot_at(&self, now_ms: u32) -> RelayLinkHealthSnapshot<SINKS> {
        let use_pub = self.windows_completed > 0;
        let agg = self.window_agg();
        let elapsed_ms = if use_pub {
            self.published_elapsed_ms
        } else if self.active_has_start {
            elapsed_ms_since(self.active_end_ms, self.active_start_ms)
        } else {
            0
        };
        let latency =
            RelayLatencyDistStats::from_hist(self.current_lat(), self.latency_lifetime_max_us);

        let mut sinks_out = [RelaySinkSnapshot::default(); SINKS];
        let (mut enabled_sinks, mut stale_sinks) = (0u8, 0u8);
        for (i, slot) in self.sinks.iter().enumerate() {
            let stale = is_slot_stale(slot, now_ms, self.cfg.stale_timeout_ms);
            if slot.enabled {
                enabled_sinks = enabled_sinks.saturating_add(1);
                if stale {
                    stale_sinks = stale_sinks.saturating_add(1);
                }
            }
            let wc = if use_pub { slot.published } else { slot.active };
            sinks_out[i] = RelaySinkSnapshot {
                index: i as u8,
                enabled: slot.enabled,
                tag: slot.tag,
                tag_len: slot.tag_len,
                frames_sent: wc.frames_sent,
                frames_acked: wc.frames_acked,
                crc_err_count: wc.crc_err_count,
                drop_count: wc.drop_count,
                bytes_sent: wc.bytes_sent,
                crc_err_rate_permille: wc.crc_err_rate_permille(),
                drop_rate_permille: wc.drop_rate_permille(),
                last_seen_ms: slot.last_seen_ms,
                stale,
                lifetime: slot.lifetime,
            };
        }

        RelayLinkHealthSnapshot {
            verdict: classify_verdict(&self.cfg, &agg, &latency, enabled_sinks, stale_sinks),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            now_ms,
            stale_timeout_ms: self.cfg.stale_timeout_ms,
            enabled_sinks,
            stale_sinks,
            total_frames: agg.frames_sent,
            total_acked: agg.frames_acked,
            total_crc_errors: agg.crc_err_count,
            total_drops: agg.drop_count,
            total_bytes_sent: agg.bytes_sent,
            crc_err_rate_permille: agg.crc_err_rate_permille(),
            drop_rate_permille: agg.drop_rate_permille(),
            tx_throughput_kbps: throughput_kbps_u32(agg.bytes_sent, elapsed_ms),
            lifetime: self.lifetime_agg,
            latency_us: latency,
            sinks: sinks_out,
        }
    }

    pub fn reset(&mut self) {
        let mut fresh = Self::new(self.cfg);
        for (dst, src) in fresh.sinks.iter_mut().zip(self.sinks.iter()) {
            dst.enabled = src.enabled;
            dst.tag = src.tag;
            dst.tag_len = src.tag_len;
        }
        *self = fresh;
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_relay_link_health_json(&self.snapshot(), out)
    }

    const fn window_agg(&self) -> RelaySinkCounts {
        if self.windows_completed > 0 {
            self.published_agg
        } else {
            self.active_agg
        }
    }

    const fn current_lat(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_latency
        } else {
            &self.active_latency
        }
    }

    fn count_sink_staleness(&self, now_ms: u32) -> (u8, u8) {
        let (mut enabled, mut stale) = (0u8, 0u8);
        for slot in &self.sinks {
            if slot.enabled {
                enabled = enabled.saturating_add(1);
                if is_slot_stale(slot, now_ms, self.cfg.stale_timeout_ms) {
                    stale = stale.saturating_add(1);
                }
            }
        }
        (enabled, stale)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: RelayLinkConfig) -> RelayLinkConfig {
    cfg.stale_timeout_ms = if cfg.stale_timeout_ms == 0 {
        1
    } else {
        cfg.stale_timeout_ms
    };
    cfg.lossy_crc_permille = clamp_pm(cfg.lossy_crc_permille);
    cfg.stalled_crc_permille = clamp_pm(cfg.stalled_crc_permille);
    cfg.lossy_drop_permille = clamp_pm(cfg.lossy_drop_permille);
    cfg.stalled_drop_permille = clamp_pm(cfg.stalled_drop_permille);
    cfg.window_samples = if cfg.window_samples == 0 {
        1
    } else {
        cfg.window_samples
    };
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn is_slot_stale(slot: &SinkSlot, now_ms: u32, stale_timeout_ms: u32) -> bool {
    slot.enabled && slot.has_seen && elapsed_ms_since(now_ms, slot.last_seen_ms) >= stale_timeout_ms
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

/// Pure 32-bit throughput in kbps (`bytes_sent * 8 / elapsed_ms`).
#[inline]
pub const fn throughput_kbps_u32(bytes_sent: u32, elapsed_ms: u32) -> u32 {
    if bytes_sent == 0 {
        return 0;
    }
    if bytes_sent <= (u32::MAX / 8) {
        match (bytes_sent * 8).checked_div(elapsed_ms) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match bytes_sent.checked_div(elapsed_ms) {
            Some(q) => q.saturating_mul(8),
            None => 0,
        }
    }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &RelayLinkConfig,
    agg: &RelaySinkCounts,
    lat: &RelayLatencyDistStats,
    enabled_sinks: u8,
    stale_sinks: u8,
) -> RelayVerdict {
    if enabled_sinks > 0 && stale_sinks >= enabled_sinks {
        return RelayVerdict::Stalled;
    }
    if agg.frames_sent > 0 {
        let crc = agg.crc_err_rate_permille() as u32;
        let drp = agg.drop_rate_permille() as u32;
        let has_lat = lat.samples > 0;
        if hits(crc, cfg.stalled_crc_permille as u32)
            || hits(drp, cfg.stalled_drop_permille as u32)
            || (has_lat && hits(lat.p99, cfg.stalled_latency_p99_us))
        {
            return RelayVerdict::Stalled;
        }
        if stale_sinks > 0
            || hits(crc, cfg.lossy_crc_permille as u32)
            || hits(drp, cfg.lossy_drop_permille as u32)
            || (has_lat && hits(lat.p99, cfg.lossy_latency_p99_us))
        {
            return RelayVerdict::Lossy;
        }
        return RelayVerdict::Healthy;
    }
    if stale_sinks > 0 {
        RelayVerdict::Lossy
    } else {
        RelayVerdict::Healthy
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_sink_entry(w: &mut ByteWriter<'_>, s: &RelaySinkSnapshot) -> Result<(), WebFrameError> {
    let (crc_pm, drop_pm) = (
        u32::from(s.crc_err_rate_permille),
        u32::from(s.drop_rate_permille),
    );
    w.bytes(b"{\"index\":")?;
    w.u32(u32::from(s.index))?;
    w.bytes(b",\"tag\":\"")?;
    w.bytes(s.tag_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"frames_sent\":", s.frames_sent),
            (b",\"frames_acked\":", s.frames_acked),
            (b",\"crc_err_count\":", s.crc_err_count),
            (b",\"drop_count\":", s.drop_count),
            (b",\"bytes_sent\":", s.bytes_sent),
            (b",\"crc_err_rate_permille\":", crc_pm),
            (b",\"drop_rate_permille\":", drop_pm),
            (b",\"last_seen_ms\":", s.last_seen_ms),
        ],
    )?;
    w.bytes(b",\"stale\":")?;
    w.bool_lit(s.stale)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`RelayLinkHealthSnapshot`] suitable for `/v1/relay/health` (strictly omitting any `min` keys).
pub fn write_relay_link_health_json<const SINKS: usize>(
    snap: &RelayLinkHealthSnapshot<SINKS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let (crc_pm, drop_pm) = (
        u32::from(snap.crc_err_rate_permille),
        u32::from(snap.drop_rate_permille),
    );
    let lt = &snap.lifetime;
    let (lt_crc, lt_drop) = (
        u32::from(lt.crc_err_rate_permille()),
        u32::from(lt.drop_rate_permille()),
    );
    let d = &snap.latency_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"now_ms\":", snap.now_ms),
            (b",\"stale_timeout_ms\":", snap.stale_timeout_ms),
            (b",\"enabled_sinks\":", u32::from(snap.enabled_sinks)),
            (b",\"stale_sinks\":", u32::from(snap.stale_sinks)),
            (b",\"total_frames\":", snap.total_frames),
            (b",\"total_acked\":", snap.total_acked),
            (b",\"total_crc_errors\":", snap.total_crc_errors),
            (b",\"total_drops\":", snap.total_drops),
            (b",\"total_bytes_sent\":", snap.total_bytes_sent),
            (b",\"crc_err_rate_permille\":", crc_pm),
            (b",\"drop_rate_permille\":", drop_pm),
            (b",\"tx_throughput_kbps\":", snap.tx_throughput_kbps),
            (b",\"lifetime\":{\"total_frames\":", lt.frames_sent),
            (b",\"total_acked\":", lt.frames_acked),
            (b",\"total_crc_errors\":", lt.crc_err_count),
            (b",\"total_drops\":", lt.drop_count),
            (b",\"total_bytes_sent\":", lt.bytes_sent),
            (b",\"crc_err_rate_permille\":", lt_crc),
            (b",\"drop_rate_permille\":", lt_drop),
            (b"},\"latency_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"},\"sinks\":[")?;
    let mut first = true;
    for s in &snap.sinks {
        if !s.enabled {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_sink_entry(w, s)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
