//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-camera frame-timestamp synchronization monitor ([`McuMultiCamSyncMonitor`]).
//!
//! Tracks hardware or software frame-timestamp alignment across up to `MAX_CAMS` cameras via
//! either bundled [`McuMultiCamSyncMonitor::record_bundle`] or per-camera asynchronous
//! [`McuMultiCamSyncMonitor::record_capture`]:
//! - Computes exact inter-camera skew `skew_us = newest_ts - oldest_ts` across active cameras
//!   without 64-bit division, plus per-camera `missed_syncs`, `stale_captures`, `skew_events`,
//!   and `max_lag_us`.
//! - Maintains double-buffered [`RollingLogLinearHist`] `AVG / P50 / P90 / P99 / MAX` +
//!   `lifetime_max` (strictly omitting `min`) for `skew_us`.
//! - Tracks `synced_bundles`, `skewed_bundles`, `incomplete_bundles`, and `sync_permille`,
//!   classifies non-latching [`MultiCamSyncHealth`] (`Locked | Drifting | Skewed | Desynced`),
//!   and exports compact zero-`core::fmt` JSON via [`write_multicam_sync_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum synchronized camera slots (`4`).
pub const DEFAULT_MULTICAM_MAX_CAMS: usize = 4;
/// Fixed ASCII tag byte length for each camera slot (`8`).
pub const MULTICAM_TAG_LEN: usize = 8;
/// Default rolling window length in frame bundles (`120`).
pub const DEFAULT_MULTICAM_SYNC_WINDOW: u32 = 120;
/// Default inter-camera skew tolerance (`<=`) considered synchronized (`1_500 us`).
pub const DEFAULT_SYNC_TOLERANCE_US: u32 = 1_500;
/// Default lag (`>=`) classifying a camera capture as stale relative to the newest camera
/// (`50_000 us`).
pub const DEFAULT_STALE_CAPTURE_US: u32 = 50_000;
/// Timestamp sentinel indicating a camera missed/omitted a capture in a bundle (`0`).
pub const MULTICAM_TS_MISSING: u64 = 0;

const MULTICAM_HIST_OCTAVES: usize = 16;

/// Error returned when registering cameras or recording per-camera captures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MultiCamSyncError {
    Full,
    InvalidIndex,
}

/// Non-latching multi-camera timestamp synchronization health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MultiCamSyncHealth {
    #[default]
    Locked = 0,
    Drifting = 1,
    Skewed = 2,
    Desynced = 3,
}

impl MultiCamSyncHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Drifting => "drifting",
            Self::Skewed => "skewed",
            Self::Desynced => "desynced",
        }
    }
}

/// Sanitizes up to 8 ASCII camera tag bytes into a NUL-padded JSON-safe tag.
pub const fn sanitize_cam_tag(src: &str) -> [u8; MULTICAM_TAG_LEN] {
    let bytes = src.as_bytes();
    let mut out = [0u8; MULTICAM_TAG_LEN];
    let mut i = 0;
    while i < bytes.len() && i < MULTICAM_TAG_LEN {
        let b = bytes[i];
        out[i] = if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.' {
            b
        } else {
            b'_'
        };
        i += 1;
    }
    out
}

/// Configuration for [`McuMultiCamSyncMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MultiCamSyncConfig {
    /// Maximum inter-camera skew (`<=`) counted as a synced bundle (`1_500 us`).
    pub sync_tolerance_us: u32,
    /// Rolling `skew_us` P99 (`>`) entering [`MultiCamSyncHealth::Drifting`] (`1_500 us`).
    pub drifting_skew_p99_us: u32,
    /// Rolling `skew_us` P99 (`>`) entering [`MultiCamSyncHealth::Skewed`] (`3_500 us`).
    pub skewed_skew_p99_us: u32,
    /// Rolling `skew_us` P99 (`>`) entering [`MultiCamSyncHealth::Desynced`] (`8_000 us`).
    pub desynced_skew_p99_us: u32,
    /// Rolling `sync_permille` floor (`>=`) required for [`MultiCamSyncHealth::Locked`] (`950`).
    pub locked_sync_permille: u16,
    /// Rolling `sync_permille` floor (`>=`) for [`MultiCamSyncHealth::Drifting`] (`850`).
    pub drifting_sync_permille: u16,
    /// Rolling `sync_permille` floor (`<`) entering [`MultiCamSyncHealth::Desynced`] (`500`).
    pub desynced_sync_permille: u16,
    /// Per-camera lag relative to newest timestamp (`>=`) counted as stale (`50_000 us`).
    pub stale_capture_us: u32,
    /// Rolling window length in evaluated bundles (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histogram (`0`).
    pub base_shift: u8,
}

impl Default for MultiCamSyncConfig {
    fn default() -> Self {
        Self::new(DEFAULT_SYNC_TOLERANCE_US)
    }
}

impl MultiCamSyncConfig {
    pub const fn new(sync_tolerance_us: u32) -> Self {
        Self {
            sync_tolerance_us,
            drifting_skew_p99_us: sync_tolerance_us,
            skewed_skew_p99_us: sync_tolerance_us.saturating_mul(2).saturating_add(500),
            desynced_skew_p99_us: sync_tolerance_us.saturating_mul(5).saturating_add(500),
            locked_sync_permille: 950,
            drifting_sync_permille: 850,
            desynced_sync_permille: 500,
            stale_capture_us: DEFAULT_STALE_CAPTURE_US,
            window_samples: DEFAULT_MULTICAM_SYNC_WINDOW,
            base_shift: 0,
        }
    }
}

/// Immediate result of evaluating one multi-camera frame bundle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiCamBundleOutcome {
    pub present_cams: u8,
    pub expected_cams: u8,
    pub skew_us: u32,
    pub synced: bool,
    pub incomplete: bool,
    pub stale_cams: u8,
    pub health: MultiCamSyncHealth,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` skew distribution (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiCamDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl MultiCamDistStats {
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
    fn from_rolling(hist: &RollingLogLinearHist<MULTICAM_HIST_OCTAVES>) -> Self {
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

/// Per-window or lifetime multi-camera sync bundle counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiCamSyncCounts {
    pub bundles: u32,
    pub synced_bundles: u32,
    pub skewed_bundles: u32,
    pub incomplete_bundles: u32,
}

impl MultiCamSyncCounts {
    pub const EMPTY: Self = Self {
        bundles: 0,
        synced_bundles: 0,
        skewed_bundles: 0,
        incomplete_bundles: 0,
    };

    /// Pure 32-bit `synced_bundles * 1000 / bundles` (`1000` when `bundles == 0`).
    #[inline]
    pub const fn sync_permille(&self) -> u16 {
        if self.bundles == 0 {
            1_000
        } else {
            permille_u32(self.synced_bundles, self.bundles)
        }
    }

    #[inline]
    fn record(&mut self, synced: bool, incomplete: bool) {
        self.bundles = self.bundles.saturating_add(1);
        if incomplete {
            self.incomplete_bundles = self.incomplete_bundles.saturating_add(1);
        } else if synced {
            self.synced_bundles = self.synced_bundles.saturating_add(1);
        } else {
            self.skewed_bundles = self.skewed_bundles.saturating_add(1);
        }
    }
}

/// Per-camera synchronization telemetry snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CamSyncSlotSnapshot {
    pub cam_idx: u8,
    pub tag: [u8; MULTICAM_TAG_LEN],
    pub captures: u32,
    pub missed_syncs: u32,
    pub stale_captures: u32,
    pub skew_events: u32,
    pub max_lag_us: u32,
}

/// Complete point-in-time snapshot of [`McuMultiCamSyncMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MultiCamSyncSnapshot {
    pub health: MultiCamSyncHealth,
    pub cam_count: u8,
    pub sync_tolerance_us: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub sync_permille: u16,
    pub last: MultiCamBundleOutcome,
    pub window: MultiCamSyncCounts,
    pub lifetime: MultiCamSyncCounts,
    pub skew_us: MultiCamDistStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CamSlot {
    tag: [u8; MULTICAM_TAG_LEN],
    pending_ts: u64,
    has_pending: bool,
    captures: u32,
    missed_syncs: u32,
    stale_captures: u32,
    skew_events: u32,
    max_lag_us: u32,
}

impl CamSlot {
    const EMPTY: Self = Self {
        tag: [0; MULTICAM_TAG_LEN],
        pending_ts: MULTICAM_TS_MISSING,
        has_pending: false,
        captures: 0,
        missed_syncs: 0,
        stale_captures: 0,
        skew_events: 0,
        max_lag_us: 0,
    };

    #[inline]
    fn snapshot(&self, cam_idx: u8) -> CamSyncSlotSnapshot {
        CamSyncSlotSnapshot {
            cam_idx,
            tag: self.tag,
            captures: self.captures,
            missed_syncs: self.missed_syncs,
            stale_captures: self.stale_captures,
            skew_events: self.skew_events,
            max_lag_us: self.max_lag_us,
        }
    }
}

/// Zero-alloc `#![no_std]` multi-camera frame-timestamp synchronization monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMultiCamSyncMonitor<const MAX_CAMS: usize = DEFAULT_MULTICAM_MAX_CAMS> {
    cfg: MultiCamSyncConfig,
    cams: [CamSlot; MAX_CAMS],
    cam_count: u8,
    last: MultiCamBundleOutcome,
    active_counts: MultiCamSyncCounts,
    published_counts: MultiCamSyncCounts,
    lifetime_counts: MultiCamSyncCounts,
    skew_hist: RollingLogLinearHist<MULTICAM_HIST_OCTAVES>,
}

impl Default for McuMultiCamSyncMonitor<DEFAULT_MULTICAM_MAX_CAMS> {
    fn default() -> Self {
        Self::new(MultiCamSyncConfig::default())
    }
}

impl<const MAX_CAMS: usize> McuMultiCamSyncMonitor<MAX_CAMS> {
    /// Creates an empty multi-camera sync monitor with sanitized `cfg`.
    pub const fn new(cfg: MultiCamSyncConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            skew_hist: RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift),
            cfg,
            cams: [CamSlot::EMPTY; MAX_CAMS],
            cam_count: 0,
            last: MultiCamBundleOutcome {
                present_cams: 0,
                expected_cams: 0,
                skew_us: 0,
                synced: true,
                incomplete: false,
                stale_cams: 0,
                health: MultiCamSyncHealth::Locked,
            },
            active_counts: MultiCamSyncCounts::EMPTY,
            published_counts: MultiCamSyncCounts::EMPTY,
            lifetime_counts: MultiCamSyncCounts::EMPTY,
        }
    }

    #[inline]
    pub const fn config(&self) -> &MultiCamSyncConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: MultiCamSyncConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Registers a camera slot with an ASCII tag (e.g. `"left"`, `"right"`) and returns its index.
    pub fn register_camera(&mut self, tag: &str) -> Result<u8, MultiCamSyncError> {
        let idx = usize::from(self.cam_count);
        if idx >= MAX_CAMS || idx >= usize::from(u8::MAX) {
            return Err(MultiCamSyncError::Full);
        }
        self.cams[idx] = CamSlot {
            tag: sanitize_cam_tag(tag),
            ..CamSlot::EMPTY
        };
        self.cam_count = self.cam_count.saturating_add(1);
        Ok(idx as u8)
    }

    #[inline]
    pub const fn cam_count(&self) -> u8 {
        self.cam_count
    }

    pub fn camera_snapshot(&self, cam_idx: u8) -> Option<CamSyncSlotSnapshot> {
        if cam_idx < self.cam_count {
            Some(self.cams[usize::from(cam_idx)].snapshot(cam_idx))
        } else {
            None
        }
    }

    /// Records a synchronized bundle of per-camera microsecond timestamps (`0` marks a camera as
    /// missing in this bundle) and returns the evaluated [`MultiCamBundleOutcome`].
    pub fn record_bundle(&mut self, cam_timestamps_us: &[u64]) -> MultiCamBundleOutcome {
        let slice_n = if cam_timestamps_us.len() > MAX_CAMS {
            MAX_CAMS
        } else {
            cam_timestamps_us.len()
        };
        if self.cam_count == 0 && slice_n > 0 {
            for (i, cam) in self.cams.iter_mut().take(slice_n).enumerate() {
                cam.tag = default_cam_tag(i as u8);
            }
            self.cam_count = slice_n as u8;
        }
        let expected = usize::from(self.cam_count);
        let mut ts_buf = [MULTICAM_TS_MISSING; MAX_CAMS];
        for (dst, &ts) in ts_buf
            .iter_mut()
            .take(expected)
            .zip(cam_timestamps_us.iter())
        {
            *dst = ts;
        }
        self.evaluate_bundle(&ts_buf, expected)
    }

    /// Records one asynchronous per-camera capture timestamp (`ts_us > 0`) for `cam_idx`.
    ///
    /// Automatically flushes a complete bundle once every registered camera has delivered a
    /// capture, or flushes an incomplete bundle if `cam_idx` delivers a second frame before peer
    /// cameras arrive.
    pub fn record_capture(
        &mut self,
        cam_idx: u8,
        ts_us: u64,
    ) -> Result<Option<MultiCamBundleOutcome>, MultiCamSyncError> {
        if cam_idx >= self.cam_count {
            return Err(MultiCamSyncError::InvalidIndex);
        }
        let idx = usize::from(cam_idx);
        let mut flushed = None;
        if self.cams[idx].has_pending {
            flushed = self.flush_pending();
        }
        self.cams[idx].pending_ts = ts_us;
        self.cams[idx].has_pending = ts_us != MULTICAM_TS_MISSING;

        let expected = usize::from(self.cam_count);
        let all_ready = expected >= 2 && self.cams.iter().take(expected).all(|c| c.has_pending);
        if all_ready {
            return Ok(self.flush_pending());
        }
        Ok(flushed)
    }

    /// Evaluates and clears any partially assembled pending captures (returns `None` if idle).
    pub fn flush_pending(&mut self) -> Option<MultiCamBundleOutcome> {
        let expected = usize::from(self.cam_count);
        if expected == 0 || !self.cams.iter().take(expected).any(|c| c.has_pending) {
            return None;
        }
        let mut ts_buf = [MULTICAM_TS_MISSING; MAX_CAMS];
        for (dst, slot) in ts_buf.iter_mut().zip(self.cams.iter_mut()).take(expected) {
            *dst = if slot.has_pending {
                slot.pending_ts
            } else {
                MULTICAM_TS_MISSING
            };
            slot.pending_ts = MULTICAM_TS_MISSING;
            slot.has_pending = false;
        }
        Some(self.evaluate_bundle(&ts_buf, expected))
    }

    fn evaluate_bundle(
        &mut self,
        ts_buf: &[u64; MAX_CAMS],
        expected: usize,
    ) -> MultiCamBundleOutcome {
        let mut present = 0u8;
        let mut oldest = u64::MAX;
        let mut newest = 0u64;

        for (slot, &ts) in self.cams.iter_mut().zip(ts_buf.iter()).take(expected) {
            if ts == MULTICAM_TS_MISSING {
                slot.missed_syncs = slot.missed_syncs.saturating_add(1);
                continue;
            }
            present = present.saturating_add(1);
            slot.captures = slot.captures.saturating_add(1);
            if ts < oldest {
                oldest = ts;
            }
            if ts > newest {
                newest = ts;
            }
        }

        let skew_us = if present >= 2 {
            let diff = newest.saturating_sub(oldest);
            if diff > u64::from(u32::MAX) {
                u32::MAX
            } else {
                diff as u32
            }
        } else {
            0
        };

        let mut stale_cams = 0u8;
        if present >= 2 {
            for (slot, &ts) in self.cams.iter_mut().zip(ts_buf.iter()).take(expected) {
                if ts == MULTICAM_TS_MISSING {
                    continue;
                }
                let lag_u64 = newest.saturating_sub(ts);
                let lag_us = if lag_u64 > u64::from(u32::MAX) {
                    u32::MAX
                } else {
                    lag_u64 as u32
                };
                if lag_us > slot.max_lag_us {
                    slot.max_lag_us = lag_us;
                }
                if self.cfg.stale_capture_us > 0 && lag_us >= self.cfg.stale_capture_us {
                    slot.stale_captures = slot.stale_captures.saturating_add(1);
                    stale_cams = stale_cams.saturating_add(1);
                }
                if lag_us > self.cfg.sync_tolerance_us {
                    slot.skew_events = slot.skew_events.saturating_add(1);
                }
            }
        }

        let incomplete = expected < 2 || usize::from(present) < expected;
        let synced = !incomplete && stale_cams == 0 && skew_us <= self.cfg.sync_tolerance_us;

        self.active_counts.record(synced, incomplete);
        self.lifetime_counts.record(synced, incomplete);

        let rolled = if present >= 2 {
            self.skew_hist.record(skew_us)
        } else {
            self.active_counts.bundles >= self.cfg.window_samples
        };
        if rolled {
            self.published_counts = self.active_counts;
            self.active_counts = MultiCamSyncCounts::EMPTY;
        }

        let health = self.health();
        let outcome = MultiCamBundleOutcome {
            present_cams: present,
            expected_cams: expected as u8,
            skew_us,
            synced,
            incomplete,
            stale_cams,
            health,
        };
        self.last = outcome;
        outcome
    }

    /// Current non-latching [`MultiCamSyncHealth`].
    #[inline]
    pub fn health(&self) -> MultiCamSyncHealth {
        let win = self.window_counts();
        let skew = MultiCamDistStats::from_rolling(&self.skew_hist);
        classify_health(&self.cfg, &win, &skew)
    }

    /// Returns a point-in-time [`MultiCamSyncSnapshot`].
    pub fn snapshot(&self) -> MultiCamSyncSnapshot {
        let win = self.window_counts();
        let skew = MultiCamDistStats::from_rolling(&self.skew_hist);
        MultiCamSyncSnapshot {
            health: classify_health(&self.cfg, &win, &skew),
            cam_count: self.cam_count,
            sync_tolerance_us: self.cfg.sync_tolerance_us,
            window_samples: self.cfg.window_samples,
            windows_completed: self.skew_hist.windows_completed(),
            sync_permille: win.sync_permille(),
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            skew_us: skew,
        }
    }

    /// Clears counters, pending captures, and rolling histogram while keeping registered cameras.
    pub fn reset(&mut self) {
        for slot in self.cams.iter_mut().take(usize::from(self.cam_count)) {
            let tag = slot.tag;
            *slot = CamSlot {
                tag,
                ..CamSlot::EMPTY
            };
        }
        self.last = MultiCamBundleOutcome {
            present_cams: 0,
            expected_cams: self.cam_count,
            skew_us: 0,
            synced: true,
            incomplete: false,
            stale_cams: 0,
            health: MultiCamSyncHealth::Locked,
        };
        self.active_counts = MultiCamSyncCounts::EMPTY;
        self.published_counts = MultiCamSyncCounts::EMPTY;
        self.lifetime_counts = MultiCamSyncCounts::EMPTY;
        self.skew_hist =
            RollingLogLinearHist::with_base_shift(self.cfg.window_samples, self.cfg.base_shift);
    }

    /// Serializes monitor summary and per-camera table into compact zero-`core::fmt` JSON (zero
    /// `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_multicam_sync_json(self, out)
    }

    #[inline]
    fn window_counts(&self) -> MultiCamSyncCounts {
        if self.skew_hist.windows_completed() > 0 && self.published_counts.bundles > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }
}

const fn sanitize_config(mut cfg: MultiCamSyncConfig) -> MultiCamSyncConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn default_cam_tag(idx: u8) -> [u8; MULTICAM_TAG_LEN] {
    let mut out = [0u8; MULTICAM_TAG_LEN];
    out[0] = b'c';
    out[1] = b'a';
    out[2] = b'm';
    out[3] = b'0' + (idx % 10);
    out
}

#[inline]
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
        let d = den >> 10;
        match ((num >> 10) * 1_000).checked_div(d) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

const fn classify_health(
    cfg: &MultiCamSyncConfig,
    win: &MultiCamSyncCounts,
    skew: &MultiCamDistStats,
) -> MultiCamSyncHealth {
    if win.bundles == 0 {
        return MultiCamSyncHealth::Locked;
    }
    let sync_pm = win.sync_permille();
    if sync_pm < cfg.desynced_sync_permille
        || (cfg.desynced_skew_p99_us > 0 && skew.p99 > cfg.desynced_skew_p99_us)
    {
        return MultiCamSyncHealth::Desynced;
    }
    if sync_pm < cfg.drifting_sync_permille
        || (cfg.skewed_skew_p99_us > 0 && skew.p99 > cfg.skewed_skew_p99_us)
    {
        return MultiCamSyncHealth::Skewed;
    }
    if sync_pm < cfg.locked_sync_permille
        || (cfg.drifting_skew_p99_us > 0 && skew.p99 > cfg.drifting_skew_p99_us)
    {
        MultiCamSyncHealth::Drifting
    } else {
        MultiCamSyncHealth::Locked
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_tag(w: &mut ByteWriter<'_>, tag: &[u8; MULTICAM_TAG_LEN]) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(b)?;
    }
    Ok(())
}

fn write_counts(w: &mut ByteWriter<'_>, c: &MultiCamSyncCounts) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 5] = [
        (b"{\"bundles\":", c.bundles),
        (b",\"synced_bundles\":", c.synced_bundles),
        (b",\"skewed_bundles\":", c.skewed_bundles),
        (b",\"incomplete_bundles\":", c.incomplete_bundles),
        (b",\"sync_permille\":", u32::from(c.sync_permille())),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &MultiCamDistStats) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 7] = [
        (b"{\"samples\":", d.samples),
        (b",\"avg\":", d.avg),
        (b",\"p50\":", d.p50),
        (b",\"p90\":", d.p90),
        (b",\"p99\":", d.p99),
        (b",\"max\":", d.max),
        (b",\"lifetime_max\":", d.lifetime_max),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuMultiCamSyncMonitor`] (strictly omitting any `min` keys).
pub fn write_multicam_sync_json<const MAX_CAMS: usize>(
    mon: &McuMultiCamSyncMonitor<MAX_CAMS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = mon.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    let top_fields: [(&[u8], u32); 5] = [
        (b"\",\"cam_count\":", u32::from(snap.cam_count)),
        (b",\"sync_tolerance_us\":", snap.sync_tolerance_us),
        (b",\"window_samples\":", snap.window_samples),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"sync_permille\":", u32::from(snap.sync_permille)),
    ];
    for (k, v) in top_fields {
        kv_u32(w, k, v)?;
    }

    kv_u32(w, b",\"last\":{\"skew_us\":", snap.last.skew_us)?;
    kv_u32(w, b",\"present_cams\":", u32::from(snap.last.present_cams))?;
    kv_u32(
        w,
        b",\"expected_cams\":",
        u32::from(snap.last.expected_cams),
    )?;
    w.bytes(b",\"synced\":")?;
    w.bool_lit(snap.last.synced)?;
    w.bytes(b",\"incomplete\":")?;
    w.bool_lit(snap.last.incomplete)?;
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"skew_us\":")?;
    write_dist(w, &snap.skew_us)?;
    w.bytes(b",\"cameras\":[")?;

    let mut first = true;
    for i in 0..mon.cam_count() {
        let Some(cam) = mon.camera_snapshot(i) else {
            continue;
        };
        if !first {
            w.byte(b',')?;
        }
        first = false;
        kv_u32(w, b"{\"id\":", u32::from(cam.cam_idx))?;
        w.bytes(b",\"tag\":\"")?;
        write_tag(w, &cam.tag)?;
        let cam_fields: [(&[u8], u32); 5] = [
            (b"\",\"captures\":", cam.captures),
            (b",\"missed_syncs\":", cam.missed_syncs),
            (b",\"stale_captures\":", cam.stale_captures),
            (b",\"skew_events\":", cam.skew_events),
            (b",\"max_lag_us\":", cam.max_lag_us),
        ];
        for (k, v) in cam_fields {
            kv_u32(w, k, v)?;
        }
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
