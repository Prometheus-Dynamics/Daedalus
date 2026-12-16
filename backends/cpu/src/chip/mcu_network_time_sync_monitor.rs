//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! network time synchronization discipline monitor ([`McuNetworkTimeSyncMonitor`]).
//!
//! Tracks active [`TimeSyncSource`] (`None`, `Sntp`, `PtpV2`), signed `last_offset_us: i32`,
//! `mean_path_delay_us: u32`, signed `drift_ppm_x10: i32`, lockstep rolling `samples_ok` /
//! `samples_rejected`, `holdover_ms`, consecutive `locked_streak` & `max_locked_streak`, rolling
//! `LogLinearHist` `abs_offset_us` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting
//! `min`), non-latching [`TimeSyncVerdict`], and `/v1/time/sync` JSON via
//! [`write_network_time_sync_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_TIME_SYNC_OCTAVES: usize = 16;
pub const DEFAULT_TIME_SYNC_WINDOW: u32 = 120;
pub const DEFAULT_TIME_SYNC_LOCKED_OFFSET_US: u32 = 250;
pub const DEFAULT_TIME_SYNC_UNLOCKED_OFFSET_US: u32 = 2_000;
pub const DEFAULT_TIME_SYNC_LOCKED_DRIFT_PPM_X10: u32 = 500;
pub const DEFAULT_TIME_SYNC_UNLOCKED_DRIFT_PPM_X10: u32 = 2_000;
pub const DEFAULT_TIME_SYNC_HOLDOVER_ENTER_MS: u32 = 3_000;
pub const DEFAULT_TIME_SYNC_HOLDOVER_EXPIRE_MS: u32 = 30_000;
pub const DEFAULT_TIME_SYNC_LOCK_STREAK_TARGET: u32 = 3;
pub const DEFAULT_TIME_SYNC_REJECT_STREAK_UNLOCK: u32 = 4;

/// Active network time synchronization protocol source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum TimeSyncSource {
    #[default]
    None = 0,
    Sntp = 1,
    PtpV2 = 2,
}

impl TimeSyncSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Sntp => "sntp",
            Self::PtpV2 => "ptp_v2",
        }
    }
}

/// Non-latching network time synchronization verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum TimeSyncVerdict {
    Locked = 0,
    Holdover = 1,
    #[default]
    Unlocked = 2,
}

impl TimeSyncVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Holdover => "holdover",
            Self::Unlocked => "unlocked",
        }
    }
}

/// Configuration for [`McuNetworkTimeSyncMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetworkTimeSyncConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub locked_offset_us: u32,
    pub unlocked_offset_us: u32,
    pub locked_drift_ppm_x10: u32,
    pub unlocked_drift_ppm_x10: u32,
    pub holdover_enter_ms: u32,
    pub holdover_expire_ms: u32,
    pub lock_streak_target: u32,
    pub reject_streak_unlock: u32,
}

impl Default for NetworkTimeSyncConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl NetworkTimeSyncConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_TIME_SYNC_WINDOW,
            base_shift: 0,
            locked_offset_us: DEFAULT_TIME_SYNC_LOCKED_OFFSET_US,
            unlocked_offset_us: DEFAULT_TIME_SYNC_UNLOCKED_OFFSET_US,
            locked_drift_ppm_x10: DEFAULT_TIME_SYNC_LOCKED_DRIFT_PPM_X10,
            unlocked_drift_ppm_x10: DEFAULT_TIME_SYNC_UNLOCKED_DRIFT_PPM_X10,
            holdover_enter_ms: DEFAULT_TIME_SYNC_HOLDOVER_ENTER_MS,
            holdover_expire_ms: DEFAULT_TIME_SYNC_HOLDOVER_EXPIRE_MS,
            lock_streak_target: DEFAULT_TIME_SYNC_LOCK_STREAK_TARGET,
            reject_streak_unlock: DEFAULT_TIME_SYNC_REJECT_STREAK_UNLOCK,
        }
    }
}

/// One network time sync discipline observation fed into [`McuNetworkTimeSyncMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeSyncSample {
    /// Local monotonic clock timestamp in milliseconds.
    pub now_ms: u32,
    /// Protocol source that produced this sample.
    pub source: TimeSyncSource,
    /// Signed clock offset (`remote - local`) in microseconds.
    pub offset_us: i32,
    /// Estimated mean network path delay in microseconds.
    pub mean_path_delay_us: u32,
    /// Signed oscillator frequency skew in tenths of a ppm (`ppm * 10`).
    pub drift_ppm_x10: i32,
    /// `true` if accepted by the clock discipline filter; `false` if rejected.
    pub accepted: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeSyncDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl TimeSyncDistStats {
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

/// Complete point-in-time snapshot of [`McuNetworkTimeSyncMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetworkTimeSyncSnapshot {
    pub verdict: TimeSyncVerdict,
    pub source: TimeSyncSource,
    pub now_ms: u32,
    pub last_sync_ms: u32,
    pub holdover_ms: u32,
    pub lifetime_max_holdover_ms: u32,
    pub last_offset_us: i32,
    pub mean_path_delay_us: u32,
    pub drift_ppm_x10: i32,
    pub samples_ok: u32,
    pub samples_rejected: u32,
    pub reject_rate_permille: u16,
    pub lifetime_ok: u32,
    pub lifetime_rejected: u32,
    pub locked_streak: u32,
    pub max_locked_streak: u32,
    pub windows_completed: u32,
    pub abs_offset_us: TimeSyncDistStats,
}

impl NetworkTimeSyncSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_network_time_sync_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` network time synchronization discipline monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuNetworkTimeSyncMonitor<const OCTAVES: usize = DEFAULT_TIME_SYNC_OCTAVES> {
    cfg: NetworkTimeSyncConfig,
    source: TimeSyncSource,
    has_ever_synced: bool,
    last_clock_ms: u32,
    last_sync_ms: u32,
    lifetime_max_holdover_ms: u32,
    last_offset_us: i32,
    mean_path_delay_us: u32,
    drift_ppm_x10: i32,
    active_ok: u32,
    active_rejected: u32,
    published_ok: u32,
    published_rejected: u32,
    lifetime_ok: u32,
    lifetime_rejected: u32,
    consecutive_rejected: u32,
    locked_streak: u32,
    max_locked_streak: u32,
    windows_completed: u32,
    abs_offset_lifetime_max_us: u32,
    active_abs_offset: LogLinearHist<OCTAVES>,
    published_abs_offset: LogLinearHist<OCTAVES>,
}

impl Default for McuNetworkTimeSyncMonitor<DEFAULT_TIME_SYNC_OCTAVES> {
    fn default() -> Self {
        Self::new(NetworkTimeSyncConfig::default())
    }
}

impl<const OCTAVES: usize> McuNetworkTimeSyncMonitor<OCTAVES> {
    pub const fn new(cfg: NetworkTimeSyncConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            source: TimeSyncSource::None,
            has_ever_synced: false,
            last_clock_ms: 0,
            last_sync_ms: 0,
            lifetime_max_holdover_ms: 0,
            last_offset_us: 0,
            mean_path_delay_us: 0,
            drift_ppm_x10: 0,
            active_ok: 0,
            active_rejected: 0,
            published_ok: 0,
            published_rejected: 0,
            lifetime_ok: 0,
            lifetime_rejected: 0,
            consecutive_rejected: 0,
            locked_streak: 0,
            max_locked_streak: 0,
            windows_completed: 0,
            abs_offset_lifetime_max_us: 0,
            active_abs_offset: h,
            published_abs_offset: h,
        }
    }

    pub const fn config(&self) -> &NetworkTimeSyncConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: NetworkTimeSyncConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn record_sample(&mut self, sample: TimeSyncSample) -> TimeSyncVerdict {
        self.last_clock_ms = sample.now_ms;
        if sample.accepted && sample.source != TimeSyncSource::None {
            self.source = sample.source;
            self.has_ever_synced = true;
            self.last_sync_ms = sample.now_ms;
            self.last_offset_us = sample.offset_us;
            self.mean_path_delay_us = sample.mean_path_delay_us;
            self.drift_ppm_x10 = sample.drift_ppm_x10;
            self.consecutive_rejected = 0;

            let abs_off = sample.offset_us.unsigned_abs();
            let abs_drift = sample.drift_ppm_x10.unsigned_abs();
            self.active_abs_offset.record(abs_off);
            if abs_off > self.abs_offset_lifetime_max_us {
                self.abs_offset_lifetime_max_us = abs_off;
            }
            self.active_ok = self.active_ok.saturating_add(1);
            self.lifetime_ok = self.lifetime_ok.saturating_add(1);

            if abs_off <= self.cfg.locked_offset_us && abs_drift <= self.cfg.locked_drift_ppm_x10 {
                self.locked_streak = self.locked_streak.saturating_add(1);
                if self.locked_streak > self.max_locked_streak {
                    self.max_locked_streak = self.locked_streak;
                }
            } else {
                self.locked_streak = 0;
            }
        } else {
            self.active_rejected = self.active_rejected.saturating_add(1);
            self.lifetime_rejected = self.lifetime_rejected.saturating_add(1);
            self.consecutive_rejected = self.consecutive_rejected.saturating_add(1);
            self.locked_streak = 0;
        }

        if self.active_ok.saturating_add(self.active_rejected) >= self.cfg.window_samples {
            self.published_ok = self.active_ok;
            self.published_rejected = self.active_rejected;
            self.published_abs_offset = self.active_abs_offset;
            self.active_ok = 0;
            self.active_rejected = 0;
            self.active_abs_offset.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.update_holdover_max(sample.now_ms);
        self.verdict_at(sample.now_ms)
    }

    pub fn poll(&mut self, now_ms: u32) -> TimeSyncVerdict {
        self.last_clock_ms = now_ms;
        self.update_holdover_max(now_ms);
        self.verdict_at(now_ms)
    }

    pub fn verdict(&self) -> TimeSyncVerdict {
        self.verdict_at(self.last_clock_ms)
    }

    pub fn verdict_at(&self, now_ms: u32) -> TimeSyncVerdict {
        if !self.has_ever_synced || self.source == TimeSyncSource::None {
            return TimeSyncVerdict::Unlocked;
        }
        let holdover_ms = elapsed_ms_since(now_ms, self.last_sync_ms);
        let abs_off = self.last_offset_us.unsigned_abs();
        let abs_drift = self.drift_ppm_x10.unsigned_abs();
        let (_, _, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if holdover_ms >= self.cfg.holdover_expire_ms
            || self.consecutive_rejected >= self.cfg.reject_streak_unlock
            || abs_off >= self.cfg.unlocked_offset_us
            || abs_drift >= self.cfg.unlocked_drift_ppm_x10
            || (has_hist && p99 >= self.cfg.unlocked_offset_us)
        {
            return TimeSyncVerdict::Unlocked;
        }
        if holdover_ms >= self.cfg.holdover_enter_ms
            || self.consecutive_rejected > 0
            || self.locked_streak < self.cfg.lock_streak_target
            || abs_off > self.cfg.locked_offset_us
            || abs_drift > self.cfg.locked_drift_ppm_x10
            || (has_hist && p99 > self.cfg.locked_offset_us)
        {
            return TimeSyncVerdict::Holdover;
        }
        TimeSyncVerdict::Locked
    }

    pub fn snapshot(&self) -> NetworkTimeSyncSnapshot {
        self.snapshot_at(self.last_clock_ms)
    }

    pub fn snapshot_at(&self, now_ms: u32) -> NetworkTimeSyncSnapshot {
        let holdover_ms = if self.has_ever_synced {
            elapsed_ms_since(now_ms, self.last_sync_ms)
        } else {
            0
        };
        let (win_ok, win_rej, hist) = self.effective_window();
        let reject_rate_permille = permille_u32(win_rej, win_ok.saturating_add(win_rej));
        NetworkTimeSyncSnapshot {
            verdict: self.verdict_at(now_ms),
            source: self.source,
            now_ms,
            last_sync_ms: self.last_sync_ms,
            holdover_ms,
            lifetime_max_holdover_ms: self.lifetime_max_holdover_ms.max(holdover_ms),
            last_offset_us: self.last_offset_us,
            mean_path_delay_us: self.mean_path_delay_us,
            drift_ppm_x10: self.drift_ppm_x10,
            samples_ok: win_ok,
            samples_rejected: win_rej,
            reject_rate_permille,
            lifetime_ok: self.lifetime_ok,
            lifetime_rejected: self.lifetime_rejected,
            locked_streak: self.locked_streak,
            max_locked_streak: self.max_locked_streak,
            windows_completed: self.windows_completed,
            abs_offset_us: TimeSyncDistStats::from_hist(hist, self.abs_offset_lifetime_max_us),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_network_time_sync_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (u32, u32, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (
                self.published_ok,
                self.published_rejected,
                &self.published_abs_offset,
            )
        } else {
            (
                self.active_ok,
                self.active_rejected,
                &self.active_abs_offset,
            )
        }
    }

    fn update_holdover_max(&mut self, now_ms: u32) {
        if self.has_ever_synced {
            let h = elapsed_ms_since(now_ms, self.last_sync_ms);
            if h > self.lifetime_max_holdover_ms {
                self.lifetime_max_holdover_ms = h;
            }
        }
    }
}

const fn sanitize_config(mut cfg: NetworkTimeSyncConfig) -> NetworkTimeSyncConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.unlocked_offset_us < cfg.locked_offset_us {
        cfg.unlocked_offset_us = cfg.locked_offset_us;
    }
    if cfg.unlocked_drift_ppm_x10 < cfg.locked_drift_ppm_x10 {
        cfg.unlocked_drift_ppm_x10 = cfg.locked_drift_ppm_x10;
    }
    if cfg.holdover_enter_ms == 0 {
        cfg.holdover_enter_ms = 1;
    }
    if cfg.holdover_expire_ms < cfg.holdover_enter_ms {
        cfg.holdover_expire_ms = cfg.holdover_enter_ms;
    }
    if cfg.lock_streak_target == 0 {
        cfg.lock_streak_target = 1;
    }
    if cfg.reject_streak_unlock == 0 {
        cfg.reject_streak_unlock = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= u32::MAX / 1_000 {
        (part * 1_000) / total
    } else if part <= u32::MAX / 100 {
        let p100 = part * 100;
        let q = p100 / total;
        let r = p100 % total;
        q.saturating_mul(10)
            .saturating_add(r.saturating_mul(10) / total)
    } else {
        ((part >> 10) * 1_000) / (total >> 10)
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn write_i32(w: &mut ByteWriter<'_>, v: i32) -> Result<(), WebFrameError> {
    if v < 0 {
        w.byte(b'-')?;
    }
    w.u32(v.unsigned_abs())
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`NetworkTimeSyncSnapshot`] suitable for `/v1/time/sync` (strictly omitting any `min` keys).
pub fn write_network_time_sync_json(
    snap: &NetworkTimeSyncSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.abs_offset_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"source\":\"")?;
    w.bytes(snap.source.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"now_ms\":", snap.now_ms),
            (b",\"last_sync_ms\":", snap.last_sync_ms),
            (b",\"holdover_ms\":", snap.holdover_ms),
            (
                b",\"lifetime_max_holdover_ms\":",
                snap.lifetime_max_holdover_ms,
            ),
        ],
    )?;
    w.bytes(b",\"last_offset_us\":")?;
    write_i32(w, snap.last_offset_us)?;
    w.bytes(b",\"mean_path_delay_us\":")?;
    w.u32(snap.mean_path_delay_us)?;
    w.bytes(b",\"drift_ppm_x10\":")?;
    write_i32(w, snap.drift_ppm_x10)?;
    write_kv_u32s(
        w,
        &[
            (b",\"samples_ok\":", snap.samples_ok),
            (b",\"samples_rejected\":", snap.samples_rejected),
            (
                b",\"reject_rate_permille\":",
                u32::from(snap.reject_rate_permille),
            ),
            (b",\"lifetime_ok\":", snap.lifetime_ok),
            (b",\"lifetime_rejected\":", snap.lifetime_rejected),
            (b",\"locked_streak\":", snap.locked_streak),
            (b",\"max_locked_streak\":", snap.max_locked_streak),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"abs_offset_us\":{\"samples\":", d.samples),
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
