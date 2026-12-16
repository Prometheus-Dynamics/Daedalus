//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! fiducial/target vision tracking session ledger ([`McuVisionSessionLedger`]).
//!
//! Tracks per-frame detection count, pose-locked count, full-search triggers, detector latency
//! `det_us`, dropout streaks, and a 64-bit unique-ID bitmask over double-buffered rolling windows
//! and session lifetime: computes pure-32-bit `lock_permille`, `pose_lock_permille`,
//! `full_search_permille`, helper-free `unique_ids_seen` popcount, rolling
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `det_us` and
//! `det_count` via [`RollingLogLinearHist`], classifies non-latching [`VisionTrackingHealth`]
//! (`Locked | Searching | Intermittent | Blind`), and exports zero-`core::fmt`/zero-`div64` JSON
//! via [`write_vision_session_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_VISION_SESSION_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_VISION_SESSION_WINDOW: u32 = 120;
/// Default minimum `lock_permille` required for [`VisionTrackingHealth::Locked`] (`85.0%`).
pub const DEFAULT_VISION_LOCKED_PERMILLE: u16 = 850;
/// Default minimum `lock_permille` before demoting to [`VisionTrackingHealth::Blind`] (`30.0%`).
pub const DEFAULT_VISION_INTERMITTENT_PERMILLE: u16 = 300;
/// Default maximum `full_search_permille` allowed while [`VisionTrackingHealth::Locked`] (`25%`).
pub const DEFAULT_VISION_MAX_FULL_SEARCH_PERMILLE: u16 = 250;
/// Default consecutive zero-detection streak triggering [`VisionTrackingHealth::Intermittent`].
pub const DEFAULT_VISION_INTERMITTENT_DROPOUT: u32 = 5;
/// Default consecutive zero-detection streak triggering [`VisionTrackingHealth::Blind`].
pub const DEFAULT_VISION_BLIND_DROPOUT: u32 = 30;

/// Non-latching vision tracking quality classification over the current rolling window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum VisionTrackingHealth {
    #[default]
    Searching = 0,
    Locked = 1,
    Intermittent = 2,
    Blind = 3,
}

impl VisionTrackingHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Searching => "searching",
            Self::Locked => "locked",
            Self::Intermittent => "intermittent",
            Self::Blind => "blind",
        }
    }
}

/// Configuration thresholds for [`McuVisionSessionLedger`] (`0` disables any optional threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionSessionConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub locked_permille: u16,
    pub intermittent_permille: u16,
    pub max_locked_full_search_permille: u16,
    pub intermittent_dropout_streak: u32,
    pub blind_dropout_streak: u32,
}

impl Default for VisionSessionConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl VisionSessionConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_VISION_SESSION_WINDOW,
            base_shift: 0,
            locked_permille: DEFAULT_VISION_LOCKED_PERMILLE,
            intermittent_permille: DEFAULT_VISION_INTERMITTENT_PERMILLE,
            max_locked_full_search_permille: DEFAULT_VISION_MAX_FULL_SEARCH_PERMILLE,
            intermittent_dropout_streak: DEFAULT_VISION_INTERMITTENT_DROPOUT,
            blind_dropout_streak: DEFAULT_VISION_BLIND_DROPOUT,
        }
    }
}

/// Struct form of one per-frame observation fed into [`McuVisionSessionLedger::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionSessionSample {
    pub det_count: u8,
    pub pose_locked_count: u8,
    pub full_search: bool,
    pub det_us: u32,
    pub observed_id_mask_lo64: u64,
}

/// Outcome returned by [`McuVisionSessionLedger::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionSessionOutcome {
    pub health: VisionTrackingHealth,
    pub current_dropout_streak: u32,
    pub lock_permille: u16,
    pub full_search_permille: u16,
    pub unique_ids_seen: u8,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl VisionDistStats {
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

/// Detection, dropout streak, full-search, and 64-bit unique-ID counters for a window or lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionSessionCounts {
    pub frames: u32,
    pub detected_frames: u32,
    pub pose_locked_frames: u32,
    pub full_search_frames: u32,
    pub dropout_frames: u32,
    pub current_dropout_streak: u32,
    pub max_dropout_streak: u32,
    pub observed_id_mask_lo64: u64,
}

impl VisionSessionCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        detected_frames: 0,
        pose_locked_frames: 0,
        full_search_frames: 0,
        dropout_frames: 0,
        current_dropout_streak: 0,
        max_dropout_streak: 0,
        observed_id_mask_lo64: 0,
    };

    #[inline]
    fn record(
        &mut self,
        det_count: u8,
        pose_locked_count: u8,
        full_search: bool,
        observed_id_mask_lo64: u64,
    ) {
        self.frames = self.frames.saturating_add(1);
        if det_count > 0 {
            self.detected_frames = self.detected_frames.saturating_add(1);
            self.current_dropout_streak = 0;
        } else {
            self.dropout_frames = self.dropout_frames.saturating_add(1);
            self.current_dropout_streak = self.current_dropout_streak.saturating_add(1);
            if self.current_dropout_streak > self.max_dropout_streak {
                self.max_dropout_streak = self.current_dropout_streak;
            }
        }
        if pose_locked_count > 0 {
            self.pose_locked_frames = self.pose_locked_frames.saturating_add(1);
        }
        if full_search {
            self.full_search_frames = self.full_search_frames.saturating_add(1);
        }
        self.observed_id_mask_lo64 |= observed_id_mask_lo64;
    }

    #[inline]
    pub const fn lock_permille(&self) -> u16 {
        permille_u32(self.detected_frames, self.frames)
    }

    #[inline]
    pub const fn pose_lock_permille(&self) -> u16 {
        permille_u32(self.pose_locked_frames, self.frames)
    }

    #[inline]
    pub const fn full_search_permille(&self) -> u16 {
        permille_u32(self.full_search_frames, self.frames)
    }

    /// Number of distinct target IDs (`0..=64`) set in `observed_id_mask_lo64`.
    #[inline]
    pub const fn unique_ids_seen(&self) -> u8 {
        popcount_u64(self.observed_id_mask_lo64)
    }
}

/// Complete point-in-time snapshot of [`McuVisionSessionLedger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionSessionSnapshot {
    pub health: VisionTrackingHealth,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub lock_permille: u16,
    pub pose_lock_permille: u16,
    pub full_search_permille: u16,
    pub unique_ids_seen: u8,
    pub lifetime_unique_ids_seen: u8,
    pub window: VisionSessionCounts,
    pub lifetime: VisionSessionCounts,
    pub det_us: VisionDistStats,
    pub det_count: VisionDistStats,
}

/// Zero-alloc `#![no_std]` fiducial/target vision tracking session ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuVisionSessionLedger<const OCTAVES: usize = DEFAULT_VISION_SESSION_OCTAVES> {
    cfg: VisionSessionConfig,
    active_counts: VisionSessionCounts,
    published_counts: VisionSessionCounts,
    lifetime_counts: VisionSessionCounts,
    det_us_hist: RollingLogLinearHist<OCTAVES>,
    det_count_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuVisionSessionLedger<OCTAVES> {
    fn default() -> Self {
        Self::new(VisionSessionConfig::default())
    }
}

impl<const OCTAVES: usize> McuVisionSessionLedger<OCTAVES> {
    /// Creates an empty vision session ledger with `cfg`.
    pub const fn new(cfg: VisionSessionConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            active_counts: VisionSessionCounts::EMPTY,
            published_counts: VisionSessionCounts::EMPTY,
            lifetime_counts: VisionSessionCounts::EMPTY,
            det_us_hist: hist,
            det_count_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &VisionSessionConfig {
        &self.cfg
    }

    /// Replaces configuration thresholds and synchronizes rolling window length across histograms.
    pub fn set_config(&mut self, cfg: VisionSessionConfig) {
        self.cfg = cfg;
        self.det_us_hist.set_window_samples(cfg.window_samples);
        self.det_count_hist.set_window_samples(cfg.window_samples);
    }

    /// Records one frame's vision tracking metrics (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record_frame(
        &mut self,
        det_count: u8,
        pose_locked_count: u8,
        full_search: bool,
        det_us: u32,
        observed_id_mask_lo64: u64,
    ) -> VisionSessionOutcome {
        self.active_counts.record(
            det_count,
            pose_locked_count,
            full_search,
            observed_id_mask_lo64,
        );
        self.lifetime_counts.record(
            det_count,
            pose_locked_count,
            full_search,
            observed_id_mask_lo64,
        );

        let _ = self.det_count_hist.record(u32::from(det_count));
        let window_closed = self.det_us_hist.record(det_us);

        if window_closed {
            if self.det_count_hist.active_count() > 0 {
                let _ = self.det_count_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = VisionSessionCounts::EMPTY;
        }

        let win = self.window_counts();
        VisionSessionOutcome {
            health: self.health(),
            current_dropout_streak: self.lifetime_counts.current_dropout_streak,
            lock_permille: win.lock_permille(),
            full_search_permille: win.full_search_permille(),
            unique_ids_seen: win.unique_ids_seen(),
            window_closed,
        }
    }

    /// Struct-argument convenience wrapper around [`Self::record_frame`].
    #[inline]
    pub fn record_sample(&mut self, s: VisionSessionSample) -> VisionSessionOutcome {
        self.record_frame(
            s.det_count,
            s.pose_locked_count,
            s.full_search,
            s.det_us,
            s.observed_id_mask_lo64,
        )
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.det_us_hist.flush() {
            return false;
        }
        let _ = self.det_count_hist.flush();
        self.published_counts = self.active_counts;
        self.active_counts = VisionSessionCounts::EMPTY;
        true
    }

    /// Clears all session counters and histograms while preserving `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn window_counts(&self) -> &VisionSessionCounts {
        if self.det_us_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &VisionSessionCounts {
        &self.lifetime_counts
    }

    #[inline]
    pub fn det_us_stats(&self) -> VisionDistStats {
        VisionDistStats::from_rolling(&self.det_us_hist)
    }

    #[inline]
    pub fn det_count_stats(&self) -> VisionDistStats {
        VisionDistStats::from_rolling(&self.det_count_hist)
    }

    /// Evaluates non-latching [`VisionTrackingHealth`] (`Locked | Searching | Intermittent |
    /// Blind`) over the currently reported rolling window.
    pub const fn health(&self) -> VisionTrackingHealth {
        let win = self.window_counts();
        if win.frames == 0 {
            return VisionTrackingHealth::Searching;
        }
        let c = &self.cfg;
        let lock_pm = win.lock_permille();
        let fs_pm = win.full_search_permille();

        if win.detected_frames == 0
            || (c.blind_dropout_streak > 0 && win.max_dropout_streak >= c.blind_dropout_streak)
            || (c.intermittent_permille > 0 && lock_pm < c.intermittent_permille)
        {
            return VisionTrackingHealth::Blind;
        }
        if (c.locked_permille > 0 && lock_pm < c.locked_permille)
            || (c.intermittent_dropout_streak > 0
                && win.max_dropout_streak >= c.intermittent_dropout_streak)
        {
            return VisionTrackingHealth::Intermittent;
        }
        if c.max_locked_full_search_permille > 0 && fs_pm > c.max_locked_full_search_permille {
            return VisionTrackingHealth::Searching;
        }
        VisionTrackingHealth::Locked
    }

    /// Captures a complete point-in-time [`VisionSessionSnapshot`].
    pub fn snapshot(&self) -> VisionSessionSnapshot {
        let win = *self.window_counts();
        VisionSessionSnapshot {
            health: self.health(),
            window_samples: self.det_us_hist.window_samples(),
            windows_completed: self.det_us_hist.windows_completed(),
            lock_permille: win.lock_permille(),
            pose_lock_permille: win.pose_lock_permille(),
            full_search_permille: win.full_search_permille(),
            unique_ids_seen: win.unique_ids_seen(),
            lifetime_unique_ids_seen: self.lifetime_counts.unique_ids_seen(),
            window: win,
            lifetime: self.lifetime_counts,
            det_us: self.det_us_stats(),
            det_count: self.det_count_stats(),
        }
    }

    /// Serializes vision session telemetry into `out` as zero-`core::fmt` JSON (strictly omitting
    /// any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_vision_session_json(self, out)
    }
}

/// Pure-32-bit SWAR popcount for `u64` (zero libgcc helpers on RV32IMC).
#[inline]
pub const fn popcount_u64(mask: u64) -> u8 {
    (popcount_u32(mask as u32) + popcount_u32((mask >> 32) as u32)) as u8
}

#[inline]
const fn popcount_u32(mut v: u32) -> u32 {
    v -= (v >> 1) & 0x5555_5555;
    v = (v & 0x3333_3333) + ((v >> 2) & 0x3333_3333);
    (((v + (v >> 4)) & 0x0F0F_0F0F).wrapping_mul(0x0101_0101)) >> 24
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

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_hex_u64(w: &mut ByteWriter<'_>, val: u64) -> Result<(), WebFrameError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    w.bytes(b"0x")?;
    let mut shift = 64u32;
    while shift > 0 {
        shift -= 4;
        let nib = ((val >> shift) & 0xF) as usize;
        w.byte(HEX[nib])?;
    }
    Ok(())
}

fn write_counts_json(w: &mut ByteWriter<'_>, c: &VisionSessionCounts) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"frames\":", c.frames)?;
    kv_u32(w, b",\"detected_frames\":", c.detected_frames)?;
    kv_u32(w, b",\"pose_locked_frames\":", c.pose_locked_frames)?;
    kv_u32(w, b",\"full_search_frames\":", c.full_search_frames)?;
    kv_u32(w, b",\"dropout_frames\":", c.dropout_frames)?;
    kv_u32(w, b",\"current_dropout_streak\":", c.current_dropout_streak)?;
    kv_u32(w, b",\"max_dropout_streak\":", c.max_dropout_streak)?;
    kv_u32(w, b",\"unique_ids_seen\":", u32::from(c.unique_ids_seen()))?;
    w.bytes(b",\"observed_id_mask_hex\":\"")?;
    write_hex_u64(w, c.observed_id_mask_lo64)?;
    w.bytes(b"\"}")
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &VisionDistStats) -> Result<(), WebFrameError> {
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
/// [`McuVisionSessionLedger`] (strictly omitting any `min` keys).
pub fn write_vision_session_json<const OCTAVES: usize>(
    ledger: &McuVisionSessionLedger<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = ledger.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    kv_u32(w, b",\"lock_permille\":", u32::from(s.lock_permille))?;
    kv_u32(
        w,
        b",\"pose_lock_permille\":",
        u32::from(s.pose_lock_permille),
    )?;
    kv_u32(
        w,
        b",\"full_search_permille\":",
        u32::from(s.full_search_permille),
    )?;
    kv_u32(w, b",\"unique_ids_seen\":", u32::from(s.unique_ids_seen))?;
    kv_u32(
        w,
        b",\"lifetime_unique_ids_seen\":",
        u32::from(s.lifetime_unique_ids_seen),
    )?;
    w.bytes(b",\"window\":")?;
    write_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"det_us\":")?;
    write_dist_json(w, &s.det_us)?;
    w.bytes(b",\"det_count\":")?;
    write_dist_json(w, &s.det_count)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
