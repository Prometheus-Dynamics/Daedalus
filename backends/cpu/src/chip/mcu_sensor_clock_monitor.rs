//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! live camera sensor VSYNC/SOF clock stability monitor ([`McuSensorClockMonitor`]).
//!
//! Measures observed inter-SOF periods against configured `target_period_us` / `target_fps_x10`:
//! - Pure-32-bit `actual_fps_x10` and signed `period_drift_ppm: i32`,
//! - Missed-SOF `frame_gap_count` (`> 1.5x` target) and truncated `short_frame_count` (`< 0.5x`),
//! - Consecutive locked-frame streak (`locked_streak` and `max_locked_streak`),
//! - Lockstep double-buffered [`LogLinearHist`] distributions for `period_us` and `abs_error_us`
//!   (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`ClockVerdict`] (`Locked | Drifting | Unstable`), and
//! - Zero-`core::fmt` `/v1/sensor/clock` JSON via [`write_sensor_clock_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_SENSOR_CLOCK_OCTAVES: usize = 16;
pub const DEFAULT_SENSOR_CLOCK_WINDOW: u32 = 120;
pub const DEFAULT_SENSOR_CLOCK_PERIOD_US: u32 = 20_000;
pub const DEFAULT_CLOCK_GAP_PERMILLE: u16 = 1_500;
pub const DEFAULT_CLOCK_SHORT_PERMILLE: u16 = 500;
pub const DEFAULT_CLOCK_DRIFTING_PPM: u32 = 10_000;
pub const DEFAULT_CLOCK_UNSTABLE_PPM: u32 = 50_000;
pub const DEFAULT_CLOCK_DRIFTING_ERR_P99_US: u32 = 1_500;
pub const DEFAULT_CLOCK_UNSTABLE_ERR_P99_US: u32 = 5_000;
pub const DEFAULT_CLOCK_DRIFTING_GAPS: u32 = 1;
pub const DEFAULT_CLOCK_UNSTABLE_GAPS: u32 = 2;
pub const DEFAULT_CLOCK_DRIFTING_SHORTS: u32 = 1;
pub const DEFAULT_CLOCK_UNSTABLE_SHORTS: u32 = 2;

/// Non-latching camera sensor VSYNC/SOF clock stability verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ClockVerdict {
    #[default]
    Locked = 0,
    Drifting = 1,
    Unstable = 2,
}

impl ClockVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Drifting => "drifting",
            Self::Unstable => "unstable",
        }
    }
}

/// Configuration for [`McuSensorClockMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorClockConfig {
    pub target_period_us: u32,
    pub gap_frame_permille: u16,
    pub short_frame_permille: u16,
    pub drifting_drift_ppm: u32,
    pub unstable_drift_ppm: u32,
    pub drifting_error_p99_us: u32,
    pub unstable_error_p99_us: u32,
    pub drifting_gap_count: u32,
    pub unstable_gap_count: u32,
    pub drifting_short_count: u32,
    pub unstable_short_count: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for SensorClockConfig {
    fn default() -> Self {
        Self::new(DEFAULT_SENSOR_CLOCK_PERIOD_US)
    }
}

impl SensorClockConfig {
    pub const fn new(target_period_us: u32) -> Self {
        Self {
            target_period_us,
            gap_frame_permille: DEFAULT_CLOCK_GAP_PERMILLE,
            short_frame_permille: DEFAULT_CLOCK_SHORT_PERMILLE,
            drifting_drift_ppm: DEFAULT_CLOCK_DRIFTING_PPM,
            unstable_drift_ppm: DEFAULT_CLOCK_UNSTABLE_PPM,
            drifting_error_p99_us: DEFAULT_CLOCK_DRIFTING_ERR_P99_US,
            unstable_error_p99_us: DEFAULT_CLOCK_UNSTABLE_ERR_P99_US,
            drifting_gap_count: DEFAULT_CLOCK_DRIFTING_GAPS,
            unstable_gap_count: DEFAULT_CLOCK_UNSTABLE_GAPS,
            drifting_short_count: DEFAULT_CLOCK_DRIFTING_SHORTS,
            unstable_short_count: DEFAULT_CLOCK_UNSTABLE_SHORTS,
            window_samples: DEFAULT_SENSOR_CLOCK_WINDOW,
            base_shift: 0,
        }
    }

    #[inline]
    pub const fn target_fps_x10(&self) -> u32 {
        fps_x10_from_period_us(self.target_period_us)
    }
}

/// Immediate per-SOF evaluation returned by [`McuSensorClockMonitor::record_period_us`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SensorClockOutcome {
    pub period_us: u32,
    pub abs_error_us: u32,
    pub drift_ppm: i32,
    pub gap: bool,
    pub short_frame: bool,
    pub locked: bool,
    pub locked_streak: u32,
    pub verdict: ClockVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClockDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl ClockDistStats {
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

/// Window or lifetime sensor clock frame & anomaly counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SensorClockCounts {
    pub frames: u32,
    pub frame_gap_count: u32,
    pub short_frame_count: u32,
}

impl SensorClockCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        frame_gap_count: 0,
        short_frame_count: 0,
    };

    #[inline]
    fn record(&mut self, gap: bool, short_frame: bool) {
        self.frames = self.frames.saturating_add(1);
        if gap {
            self.frame_gap_count = self.frame_gap_count.saturating_add(1);
        }
        if short_frame {
            self.short_frame_count = self.short_frame_count.saturating_add(1);
        }
    }
}

/// Complete point-in-time snapshot of [`McuSensorClockMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorClockSnapshot {
    pub verdict: ClockVerdict,
    pub target_period_us: u32,
    pub target_fps_x10: u32,
    pub actual_fps_x10: u32,
    pub period_drift_ppm: i32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub frames: u32,
    pub frame_gap_count: u32,
    pub short_frame_count: u32,
    pub locked_streak: u32,
    pub max_locked_streak: u32,
    pub last: SensorClockOutcome,
    pub window: SensorClockCounts,
    pub lifetime: SensorClockCounts,
    pub period_us: ClockDistStats,
    pub abs_error_us: ClockDistStats,
}

impl SensorClockSnapshot {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_sensor_clock_health_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` camera sensor VSYNC/SOF clock stability monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuSensorClockMonitor<const OCTAVES: usize = DEFAULT_SENSOR_CLOCK_OCTAVES> {
    cfg: SensorClockConfig,
    has_last_sof: bool,
    last_sof_us: u32,
    last: SensorClockOutcome,
    locked_streak: u32,
    max_locked_streak: u32,
    windows_completed: u32,
    period_lifetime_max_us: u32,
    abs_err_lifetime_max_us: u32,
    active_counts: SensorClockCounts,
    published_counts: SensorClockCounts,
    lifetime_counts: SensorClockCounts,
    active_period: LogLinearHist<OCTAVES>,
    published_period: LogLinearHist<OCTAVES>,
    active_abs_err: LogLinearHist<OCTAVES>,
    published_abs_err: LogLinearHist<OCTAVES>,
}

impl Default for McuSensorClockMonitor<DEFAULT_SENSOR_CLOCK_OCTAVES> {
    fn default() -> Self {
        Self::new(SensorClockConfig::default())
    }
}

impl<const OCTAVES: usize> McuSensorClockMonitor<OCTAVES> {
    pub const fn new(cfg: SensorClockConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            has_last_sof: false,
            last_sof_us: 0,
            last: SensorClockOutcome {
                period_us: 0,
                abs_error_us: 0,
                drift_ppm: 0,
                gap: false,
                short_frame: false,
                locked: true,
                locked_streak: 0,
                verdict: ClockVerdict::Locked,
            },
            locked_streak: 0,
            max_locked_streak: 0,
            windows_completed: 0,
            period_lifetime_max_us: 0,
            abs_err_lifetime_max_us: 0,
            active_counts: SensorClockCounts::EMPTY,
            published_counts: SensorClockCounts::EMPTY,
            lifetime_counts: SensorClockCounts::EMPTY,
            active_period: h,
            published_period: h,
            active_abs_err: h,
            published_abs_err: h,
        }
    }

    #[inline]
    pub const fn config(&self) -> &SensorClockConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: SensorClockConfig) {
        self.cfg = sanitize_config(cfg);
    }

    #[inline]
    pub const fn locked_streak(&self) -> u32 {
        self.locked_streak
    }

    #[inline]
    pub const fn max_locked_streak(&self) -> u32 {
        self.max_locked_streak
    }

    /// Feeds a monotonic microsecond VSYNC/SOF timestamp; returns `None` on the first timestamp
    /// (anchoring the reference) and `Some(outcome)` on every subsequent SOF edge.
    pub fn record_sof_timestamp_us(&mut self, ts_us: u32) -> Option<SensorClockOutcome> {
        if !self.has_last_sof {
            self.has_last_sof = true;
            self.last_sof_us = ts_us;
            return None;
        }
        let period_us = ts_us.wrapping_sub(self.last_sof_us);
        self.last_sof_us = ts_us;
        Some(self.record_period_us(period_us))
    }

    /// Records one observed inter-SOF frame period in microseconds, updates rolling distributions
    /// and consecutive locked streak, and returns the immediate [`SensorClockOutcome`].
    pub fn record_period_us(&mut self, period_us: u32) -> SensorClockOutcome {
        let target = self.cfg.target_period_us;
        let gap_us = permille_of_u32(target, self.cfg.gap_frame_permille);
        let short_us = permille_of_u32(target, self.cfg.short_frame_permille);

        let gap = period_us > gap_us;
        let short_frame = period_us < short_us;
        let abs_error_us = period_us.abs_diff(target);
        let drift_ppm = period_drift_ppm_i32(period_us, target);
        let abs_drift = drift_ppm.unsigned_abs();
        let locked = !gap
            && !short_frame
            && (self.cfg.drifting_drift_ppm == 0 || abs_drift < self.cfg.drifting_drift_ppm);

        if locked {
            self.locked_streak = self.locked_streak.saturating_add(1);
            if self.locked_streak > self.max_locked_streak {
                self.max_locked_streak = self.locked_streak;
            }
        } else {
            self.locked_streak = 0;
        }

        self.active_counts.record(gap, short_frame);
        self.lifetime_counts.record(gap, short_frame);

        self.active_period.record(period_us);
        if period_us > self.period_lifetime_max_us {
            self.period_lifetime_max_us = period_us;
        }
        self.active_abs_err.record(abs_error_us);
        if abs_error_us > self.abs_err_lifetime_max_us {
            self.abs_err_lifetime_max_us = abs_error_us;
        }

        if self.active_counts.frames >= self.cfg.window_samples {
            self.published_counts = self.active_counts;
            self.active_counts = SensorClockCounts::EMPTY;
            self.published_period = self.active_period;
            self.active_period.reset();
            self.published_abs_err = self.active_abs_err;
            self.active_abs_err.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        let verdict = self.verdict();
        let outcome = SensorClockOutcome {
            period_us,
            abs_error_us,
            drift_ppm,
            gap,
            short_frame,
            locked,
            locked_streak: self.locked_streak,
            verdict,
        };
        self.last = outcome;
        outcome
    }

    #[inline]
    pub fn verdict(&self) -> ClockVerdict {
        let win = self.window_counts();
        let period = ClockDistStats::from_hist(self.current_period(), self.period_lifetime_max_us);
        let abs_err =
            ClockDistStats::from_hist(self.current_abs_err(), self.abs_err_lifetime_max_us);
        let drift_ppm = if period.samples > 0 {
            period_drift_ppm_i32(period.avg, self.cfg.target_period_us)
        } else {
            0
        };
        classify_verdict(&self.cfg, &win, &abs_err, drift_ppm)
    }

    pub fn snapshot(&self) -> SensorClockSnapshot {
        let win = self.window_counts();
        let period = ClockDistStats::from_hist(self.current_period(), self.period_lifetime_max_us);
        let abs_err =
            ClockDistStats::from_hist(self.current_abs_err(), self.abs_err_lifetime_max_us);
        let actual_fps_x10 = if period.samples > 0 {
            fps_x10_from_period_us(period.avg)
        } else {
            0
        };
        let period_drift_ppm = if period.samples > 0 {
            period_drift_ppm_i32(period.avg, self.cfg.target_period_us)
        } else {
            0
        };
        SensorClockSnapshot {
            verdict: classify_verdict(&self.cfg, &win, &abs_err, period_drift_ppm),
            target_period_us: self.cfg.target_period_us,
            target_fps_x10: fps_x10_from_period_us(self.cfg.target_period_us),
            actual_fps_x10,
            period_drift_ppm,
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            frames: win.frames,
            frame_gap_count: win.frame_gap_count,
            short_frame_count: win.short_frame_count,
            locked_streak: self.locked_streak,
            max_locked_streak: self.max_locked_streak,
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            period_us: period,
            abs_error_us: abs_err,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_sensor_clock_health_json(&self.snapshot(), out)
    }

    const fn window_counts(&self) -> SensorClockCounts {
        if self.windows_completed > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    const fn current_period(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_period
        } else {
            &self.active_period
        }
    }

    const fn current_abs_err(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_abs_err
        } else {
            &self.active_abs_err
        }
    }
}

const fn sanitize_config(mut cfg: SensorClockConfig) -> SensorClockConfig {
    if cfg.target_period_us == 0 {
        cfg.target_period_us = 1;
    }
    if cfg.gap_frame_permille < 1_001 {
        cfg.gap_frame_permille = 1_001;
    }
    if cfg.short_frame_permille > 999 {
        cfg.short_frame_permille = 999;
    }
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn permille_of_u32(val: u32, pm: u16) -> u32 {
    let p = pm as u32;
    (val / 1_000)
        .saturating_mul(p)
        .saturating_add(((val % 1_000) * p) / 1_000)
}

/// Pure 32-bit rounded FPS in tenths from a period in microseconds (`10_000_000 / period_us`).
#[inline]
pub const fn fps_x10_from_period_us(period_us: u32) -> u32 {
    match 10_000_000u32
        .saturating_add(period_us >> 1)
        .checked_div(period_us)
    {
        Some(v) => v,
        None => 0,
    }
}

/// Pure 32-bit signed period drift in parts-per-million (`(actual - target) * 1_000_000 / target`).
///
/// Positive when `actual_us > target_us` (slower than nominal), negative when faster.
#[inline]
pub const fn period_drift_ppm_i32(actual_us: u32, target_us: u32) -> i32 {
    let diff = actual_us.abs_diff(target_us);
    if diff == 0 {
        return 0;
    }
    let q = match diff.checked_div(target_us) {
        Some(v) => v,
        None => return 0,
    };
    let r = match diff.checked_rem(target_us) {
        Some(v) => v,
        None => return 0,
    };
    let hi = q.saturating_mul(1_000_000);
    let lo = if r <= (u32::MAX / 1_000_000) {
        match (r * 1_000_000).checked_div(target_us) {
            Some(v) => v,
            None => 0,
        }
    } else if r <= (u32::MAX / 1_000) {
        let scaled = r * 1_000;
        let t1 = match scaled.checked_div(target_us) {
            Some(v) => v,
            None => 0,
        };
        let rem1 = match scaled.checked_rem(target_us) {
            Some(v) => v,
            None => 0,
        };
        let sub = if rem1 <= (u32::MAX / 1_000) {
            match (rem1 * 1_000).checked_div(target_us) {
                Some(v) => v,
                None => 0,
            }
        } else {
            match ((rem1 >> 10) * 1_000).checked_div(target_us >> 10) {
                Some(v) => v,
                None => 0,
            }
        };
        t1.saturating_mul(1_000).saturating_add(sub)
    } else {
        let r_s = r >> 10;
        let t_s = target_us >> 10;
        let t1 = match r_s.saturating_mul(1_000).checked_div(t_s) {
            Some(v) => v,
            None => 0,
        };
        t1.saturating_mul(1_000)
    };
    let mag_u32 = hi.saturating_add(lo);
    let mag = if mag_u32 > i32::MAX as u32 {
        i32::MAX
    } else {
        mag_u32 as i32
    };
    if actual_us >= target_us { mag } else { -mag }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &SensorClockConfig,
    win: &SensorClockCounts,
    abs_err: &ClockDistStats,
    drift_ppm: i32,
) -> ClockVerdict {
    if win.frames == 0 {
        return ClockVerdict::Locked;
    }
    let abs_drift = drift_ppm.unsigned_abs();
    let has_err = abs_err.samples > 0;
    if hits(win.frame_gap_count, cfg.unstable_gap_count)
        || hits(win.short_frame_count, cfg.unstable_short_count)
        || hits(abs_drift, cfg.unstable_drift_ppm)
        || (has_err && hits(abs_err.p99, cfg.unstable_error_p99_us))
    {
        return ClockVerdict::Unstable;
    }
    if hits(win.frame_gap_count, cfg.drifting_gap_count)
        || hits(win.short_frame_count, cfg.drifting_short_count)
        || hits(abs_drift, cfg.drifting_drift_ppm)
        || (has_err && hits(abs_err.p99, cfg.drifting_error_p99_us))
    {
        ClockVerdict::Drifting
    } else {
        ClockVerdict::Locked
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_counts(w: &mut ByteWriter<'_>, c: &SensorClockCounts) -> Result<(), WebFrameError> {
    write_kv_u32s(
        w,
        &[
            (b"{\"frames\":", c.frames),
            (b",\"frame_gap_count\":", c.frame_gap_count),
            (b",\"short_frame_count\":", c.short_frame_count),
        ],
    )?;
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &ClockDistStats) -> Result<(), WebFrameError> {
    write_kv_u32s(
        w,
        &[
            (b"{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`SensorClockSnapshot`] suitable for `/v1/sensor/clock` (strictly omitting any `min` keys).
pub fn write_sensor_clock_health_json(
    snap: &SensorClockSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let l = snap.last;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"target_period_us\":", snap.target_period_us),
            (b",\"target_fps_x10\":", snap.target_fps_x10),
            (b",\"actual_fps_x10\":", snap.actual_fps_x10),
        ],
    )?;
    w.bytes(b",\"period_drift_ppm\":")?;
    w.i32(snap.period_drift_ppm)?;
    write_kv_u32s(
        w,
        &[
            (b",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"frames\":", snap.frames),
            (b",\"frame_gap_count\":", snap.frame_gap_count),
            (b",\"short_frame_count\":", snap.short_frame_count),
            (b",\"locked_streak\":", snap.locked_streak),
            (b",\"max_locked_streak\":", snap.max_locked_streak),
            (b",\"last\":{\"period_us\":", l.period_us),
            (b",\"abs_error_us\":", l.abs_error_us),
        ],
    )?;
    w.bytes(b",\"drift_ppm\":")?;
    w.i32(l.drift_ppm)?;
    for (k, v) in [
        (b",\"gap\":" as &[u8], l.gap),
        (b",\"short_frame\":", l.short_frame),
        (b",\"locked\":", l.locked),
    ] {
        w.bytes(k)?;
        w.bool_lit(v)?;
    }
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"period_us\":")?;
    write_dist(w, &snap.period_us)?;
    w.bytes(b",\"abs_error_us\":")?;
    write_dist(w, &snap.abs_error_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
