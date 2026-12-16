//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! online camera intrinsic drift, reprojection error, and pose-flip monitor
//! ([`McuCalibrationDriftMonitor`]).
//!
//! Compares live online camera intrinsics `(live_fx_x10, live_fy_x10)`, per-frame tag
//! reprojection error (`reproj_mpx` in milli-pixels), and pose-flip events against a factory
//! baseline `(ref_fx_x10, ref_fy_x10)` over double-buffered rolling windows: computes pure-32-bit
//! focal drift permille (`|live - ref| * 1000 / ref` per axis and worst-axis), rolling
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `reproj_mpx` and
//! `drift_permille` via [`RollingLogLinearHist`], tracks `pose_flip_events` and
//! `high_reproj_frames`, classifies non-latching [`CalibrationHealth`] (`Locked | Drifting |
//! RecalibrateRecommended | Uncalibrated`), and exports zero-`core::fmt` JSON via
//! [`write_calib_drift_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_CALIB_DRIFT_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_CALIB_DRIFT_WINDOW: u32 = 120;
/// Default per-frame high-reprojection threshold in milli-pixels (`2.500 px`).
pub const DEFAULT_HIGH_REPROJ_MPX: u32 = 2_500;
/// Default focal drift permille threshold for [`CalibrationHealth::Drifting`] (`3.0%`).
pub const DEFAULT_DRIFTING_PERMILLE: u16 = 30;
/// Default focal drift permille threshold for [`CalibrationHealth::RecalibrateRecommended`] (`8%`).
pub const DEFAULT_RECALIBRATE_DRIFT_PERMILLE: u16 = 80;
/// Default rolling `reproj_p99_mpx` threshold for [`CalibrationHealth::Drifting`] (`2.500 px`).
pub const DEFAULT_DRIFTING_REPROJ_P99_MPX: u32 = 2_500;
/// Default rolling `reproj_p99_mpx` threshold for [`CalibrationHealth::RecalibrateRecommended`]
/// (`5.000 px`).
pub const DEFAULT_RECALIBRATE_REPROJ_P99_MPX: u32 = 5_000;
/// Default rolling pose-flip count triggering [`CalibrationHealth::Drifting`] (`1`).
pub const DEFAULT_DRIFTING_POSE_FLIPS: u32 = 1;
/// Default rolling pose-flip count triggering [`CalibrationHealth::RecalibrateRecommended`] (`5`).
pub const DEFAULT_RECALIBRATE_POSE_FLIPS: u32 = 5;

/// Non-latching online camera calibration health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CalibrationHealth {
    #[default]
    Uncalibrated = 0,
    Locked = 1,
    Drifting = 2,
    RecalibrateRecommended = 3,
}

impl CalibrationHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uncalibrated => "uncalibrated",
            Self::Locked => "locked",
            Self::Drifting => "drifting",
            Self::RecalibrateRecommended => "recalibrate_recommended",
        }
    }
}

/// Configuration for [`McuCalibrationDriftMonitor`] (`0` disables any optional threshold;
/// `ref_fx_x10 == 0 || ref_fy_x10 == 0` puts the monitor in [`CalibrationHealth::Uncalibrated`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibDriftConfig {
    pub ref_fx_x10: u32,
    pub ref_fy_x10: u32,
    pub window_samples: u32,
    pub base_shift: u8,
    pub high_reproj_mpx: u32,
    pub drifting_permille: u16,
    pub recalibrate_drift_permille: u16,
    pub drifting_reproj_p99_mpx: u32,
    pub recalibrate_reproj_p99_mpx: u32,
    pub drifting_pose_flips: u32,
    pub recalibrate_pose_flips: u32,
}

impl Default for CalibDriftConfig {
    fn default() -> Self {
        Self::new(0, 0)
    }
}

impl CalibDriftConfig {
    /// Creates a configuration with factory baseline `(ref_fx_x10, ref_fy_x10)` and default
    /// drift/reprojection/pose-flip thresholds.
    pub const fn new(ref_fx_x10: u32, ref_fy_x10: u32) -> Self {
        Self {
            ref_fx_x10,
            ref_fy_x10,
            window_samples: DEFAULT_CALIB_DRIFT_WINDOW,
            base_shift: 0,
            high_reproj_mpx: DEFAULT_HIGH_REPROJ_MPX,
            drifting_permille: DEFAULT_DRIFTING_PERMILLE,
            recalibrate_drift_permille: DEFAULT_RECALIBRATE_DRIFT_PERMILLE,
            drifting_reproj_p99_mpx: DEFAULT_DRIFTING_REPROJ_P99_MPX,
            recalibrate_reproj_p99_mpx: DEFAULT_RECALIBRATE_REPROJ_P99_MPX,
            drifting_pose_flips: DEFAULT_DRIFTING_POSE_FLIPS,
            recalibrate_pose_flips: DEFAULT_RECALIBRATE_POSE_FLIPS,
        }
    }
}

/// Per-frame calibration observation (struct form of [`McuCalibrationDriftMonitor::record_frame`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibDriftSample {
    pub live_fx_x10: u32,
    pub live_fy_x10: u32,
    pub reproj_mpx: u32,
    pub pose_flips: u32,
}

/// Last observed frame intrinsics and derived drift permilles.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibDriftLastFrame {
    pub live_fx_x10: u32,
    pub live_fy_x10: u32,
    pub reproj_mpx: u32,
    pub fx_drift_permille: u16,
    pub fy_drift_permille: u16,
    pub max_drift_permille: u16,
}

impl CalibDriftLastFrame {
    pub const EMPTY: Self = Self {
        live_fx_x10: 0,
        live_fy_x10: 0,
        reproj_mpx: 0,
        fx_drift_permille: 0,
        fy_drift_permille: 0,
        max_drift_permille: 0,
    };
}

/// Outcome returned by [`McuCalibrationDriftMonitor::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibDriftOutcome {
    pub health: CalibrationHealth,
    pub fx_drift_permille: u16,
    pub fy_drift_permille: u16,
    pub max_drift_permille: u16,
    pub high_reproj: bool,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibDriftDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CalibDriftDistStats {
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

/// Per-window or lifetime calibration event and axis-peak counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibDriftCounts {
    pub frames: u32,
    pub pose_flip_events: u32,
    pub high_reproj_frames: u32,
    pub drifted_frames: u32,
    pub max_fx_drift_permille: u16,
    pub max_fy_drift_permille: u16,
}

impl CalibDriftCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        pose_flip_events: 0,
        high_reproj_frames: 0,
        drifted_frames: 0,
        max_fx_drift_permille: 0,
        max_fy_drift_permille: 0,
    };

    #[inline]
    fn record(
        &mut self,
        pose_flips: u32,
        high_reproj: bool,
        drifted: bool,
        fx_drift: u16,
        fy_drift: u16,
    ) {
        self.frames = self.frames.saturating_add(1);
        self.pose_flip_events = self.pose_flip_events.saturating_add(pose_flips);
        if high_reproj {
            self.high_reproj_frames = self.high_reproj_frames.saturating_add(1);
        }
        if drifted {
            self.drifted_frames = self.drifted_frames.saturating_add(1);
        }
        if fx_drift > self.max_fx_drift_permille {
            self.max_fx_drift_permille = fx_drift;
        }
        if fy_drift > self.max_fy_drift_permille {
            self.max_fy_drift_permille = fy_drift;
        }
    }
}

/// Complete point-in-time snapshot of [`McuCalibrationDriftMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibDriftSnapshot {
    pub health: CalibrationHealth,
    pub calibrated: bool,
    pub ref_fx_x10: u32,
    pub ref_fy_x10: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub last: CalibDriftLastFrame,
    pub window: CalibDriftCounts,
    pub lifetime: CalibDriftCounts,
    pub reproj_mpx: CalibDriftDistStats,
    pub drift_permille: CalibDriftDistStats,
}

/// Zero-alloc `#![no_std]` online camera intrinsic drift & reprojection error monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCalibrationDriftMonitor<const OCTAVES: usize = DEFAULT_CALIB_DRIFT_OCTAVES> {
    cfg: CalibDriftConfig,
    last: CalibDriftLastFrame,
    active_counts: CalibDriftCounts,
    published_counts: CalibDriftCounts,
    lifetime_counts: CalibDriftCounts,
    reproj_hist: RollingLogLinearHist<OCTAVES>,
    drift_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuCalibrationDriftMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(CalibDriftConfig::default())
    }
}

impl<const OCTAVES: usize> McuCalibrationDriftMonitor<OCTAVES> {
    /// Creates an empty calibration drift monitor with `cfg`.
    pub const fn new(cfg: CalibDriftConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            last: CalibDriftLastFrame::EMPTY,
            active_counts: CalibDriftCounts::EMPTY,
            published_counts: CalibDriftCounts::EMPTY,
            lifetime_counts: CalibDriftCounts::EMPTY,
            reproj_hist: hist,
            drift_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CalibDriftConfig {
        &self.cfg
    }

    /// Replaces configuration thresholds and synchronizes rolling window size across histograms.
    pub fn set_config(&mut self, cfg: CalibDriftConfig) {
        self.cfg = cfg;
        self.reproj_hist.set_window_samples(cfg.window_samples);
        self.drift_hist.set_window_samples(cfg.window_samples);
    }

    /// Updates the factory baseline intrinsics `(ref_fx_x10, ref_fy_x10)`. Setting either to `0`
    /// marks the monitor [`CalibrationHealth::Uncalibrated`].
    #[inline]
    pub fn set_baseline(&mut self, ref_fx_x10: u32, ref_fy_x10: u32) {
        self.cfg.ref_fx_x10 = ref_fx_x10;
        self.cfg.ref_fy_x10 = ref_fy_x10;
    }

    /// Returns `true` when both `ref_fx_x10` and `ref_fy_x10` are non-zero.
    #[inline]
    pub const fn is_calibrated(&self) -> bool {
        self.cfg.ref_fx_x10 > 0 && self.cfg.ref_fy_x10 > 0
    }

    /// Records one frame's live intrinsics, reprojection error (`milli-px`), and pose-flip count
    /// (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record_frame(
        &mut self,
        live_fx_x10: u32,
        live_fy_x10: u32,
        reproj_mpx: u32,
        pose_flips: u32,
    ) -> CalibDriftOutcome {
        let fx_drift = focal_drift_permille(live_fx_x10, self.cfg.ref_fx_x10);
        let fy_drift = focal_drift_permille(live_fy_x10, self.cfg.ref_fy_x10);
        let max_drift = if fx_drift >= fy_drift {
            fx_drift
        } else {
            fy_drift
        };

        self.last = CalibDriftLastFrame {
            live_fx_x10,
            live_fy_x10,
            reproj_mpx,
            fx_drift_permille: fx_drift,
            fy_drift_permille: fy_drift,
            max_drift_permille: max_drift,
        };

        let high_reproj = self.cfg.high_reproj_mpx > 0 && reproj_mpx > self.cfg.high_reproj_mpx;
        let drifted = self.is_calibrated()
            && self.cfg.drifting_permille > 0
            && max_drift >= self.cfg.drifting_permille;

        self.active_counts
            .record(pose_flips, high_reproj, drifted, fx_drift, fy_drift);
        self.lifetime_counts
            .record(pose_flips, high_reproj, drifted, fx_drift, fy_drift);

        let _ = self.drift_hist.record(u32::from(max_drift));
        let window_closed = self.reproj_hist.record(reproj_mpx);

        if window_closed {
            if self.drift_hist.active_count() > 0 {
                let _ = self.drift_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = CalibDriftCounts::EMPTY;
        }

        CalibDriftOutcome {
            health: self.health(),
            fx_drift_permille: fx_drift,
            fy_drift_permille: fy_drift,
            max_drift_permille: max_drift,
            high_reproj,
            window_closed,
        }
    }

    /// Struct-argument convenience wrapper around [`Self::record_frame`].
    #[inline]
    pub fn record_sample(&mut self, s: CalibDriftSample) -> CalibDriftOutcome {
        self.record_frame(s.live_fx_x10, s.live_fy_x10, s.reproj_mpx, s.pose_flips)
    }

    /// Records a standalone pose-flip event outside [`Self::record_frame`].
    #[inline]
    pub fn record_pose_flip(&mut self) {
        self.active_counts.pose_flip_events = self.active_counts.pose_flip_events.saturating_add(1);
        self.lifetime_counts.pose_flip_events =
            self.lifetime_counts.pose_flip_events.saturating_add(1);
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.reproj_hist.flush() {
            return false;
        }
        let _ = self.drift_hist.flush();
        self.published_counts = self.active_counts;
        self.active_counts = CalibDriftCounts::EMPTY;
        true
    }

    /// Clears all counters, last frame, and histograms while keeping `cfg` and factory baseline.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn window_counts(&self) -> &CalibDriftCounts {
        if self.reproj_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &CalibDriftCounts {
        &self.lifetime_counts
    }

    #[inline]
    pub fn reproj_stats(&self) -> CalibDriftDistStats {
        CalibDriftDistStats::from_rolling(&self.reproj_hist)
    }

    #[inline]
    pub fn drift_stats(&self) -> CalibDriftDistStats {
        CalibDriftDistStats::from_rolling(&self.drift_hist)
    }

    /// Evaluates non-latching [`CalibrationHealth`] (`Locked | Drifting | RecalibrateRecommended |
    /// Uncalibrated`) from rolling drift-permille, `reproj_p99_mpx`, and `pose_flip_events`.
    pub fn health(&self) -> CalibrationHealth {
        if !self.is_calibrated() {
            return CalibrationHealth::Uncalibrated;
        }
        let win = self.window_counts();
        if win.frames == 0 && win.pose_flip_events == 0 {
            return CalibrationHealth::Locked;
        }
        let drift_max = self.drift_hist.max_us();
        let reproj_p99 = self.reproj_hist.p99_us();
        let c = &self.cfg;

        if (c.recalibrate_drift_permille > 0
            && drift_max >= u32::from(c.recalibrate_drift_permille))
            || (c.recalibrate_reproj_p99_mpx > 0 && reproj_p99 > c.recalibrate_reproj_p99_mpx)
            || (c.recalibrate_pose_flips > 0 && win.pose_flip_events >= c.recalibrate_pose_flips)
        {
            return CalibrationHealth::RecalibrateRecommended;
        }
        if (c.drifting_permille > 0 && drift_max >= u32::from(c.drifting_permille))
            || (c.drifting_reproj_p99_mpx > 0 && reproj_p99 > c.drifting_reproj_p99_mpx)
            || (c.drifting_pose_flips > 0 && win.pose_flip_events >= c.drifting_pose_flips)
        {
            return CalibrationHealth::Drifting;
        }
        CalibrationHealth::Locked
    }

    /// Captures a complete point-in-time [`CalibDriftSnapshot`].
    pub fn snapshot(&self) -> CalibDriftSnapshot {
        CalibDriftSnapshot {
            health: self.health(),
            calibrated: self.is_calibrated(),
            ref_fx_x10: self.cfg.ref_fx_x10,
            ref_fy_x10: self.cfg.ref_fy_x10,
            window_samples: self.reproj_hist.window_samples(),
            windows_completed: self.reproj_hist.windows_completed(),
            last: self.last,
            window: *self.window_counts(),
            lifetime: self.lifetime_counts,
            reproj_mpx: self.reproj_stats(),
            drift_permille: self.drift_stats(),
        }
    }

    /// Serializes calibration drift telemetry into `out` as compact zero-`core::fmt` JSON
    /// (strictly omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calib_drift_json(self, out)
    }
}

/// Pure-32-bit focal length relative drift in permille: `|live_x10 - ref_x10| * 1000 / ref_x10`
/// (`0` when `ref_x10 == 0`; saturates at `u16::MAX` for extreme >6553% mismatches).
#[inline]
pub const fn focal_drift_permille(live_x10: u32, ref_x10: u32) -> u16 {
    if ref_x10 == 0 {
        return 0;
    }
    let diff = live_x10.abs_diff(ref_x10);
    let val = if diff <= (u32::MAX / 1000) {
        (diff * 1000) / ref_x10
    } else {
        match ((diff >> 10) * 1000).checked_div(ref_x10 >> 10) {
            Some(v) => v,
            None => u32::MAX,
        }
    };
    if val > u16::MAX as u32 {
        u16::MAX
    } else {
        val as u16
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_counts_json(w: &mut ByteWriter<'_>, c: &CalibDriftCounts) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"frames\":", c.frames)?;
    kv_u32(w, b",\"pose_flip_events\":", c.pose_flip_events)?;
    kv_u32(w, b",\"high_reproj_frames\":", c.high_reproj_frames)?;
    kv_u32(w, b",\"drifted_frames\":", c.drifted_frames)?;
    kv_u32(
        w,
        b",\"max_fx_drift_permille\":",
        u32::from(c.max_fx_drift_permille),
    )?;
    kv_u32(
        w,
        b",\"max_fy_drift_permille\":",
        u32::from(c.max_fy_drift_permille),
    )?;
    w.byte(b'}')
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &CalibDriftDistStats) -> Result<(), WebFrameError> {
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
/// [`McuCalibrationDriftMonitor`] (strictly omitting any `min` keys).
pub fn write_calib_drift_json<const OCTAVES: usize>(
    monitor: &McuCalibrationDriftMonitor<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot();
    let l = &s.last;
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.bytes(b"\",\"calibrated\":")?;
    w.bool_lit(s.calibrated)?;
    kv_u32(w, b",\"ref_fx_x10\":", s.ref_fx_x10)?;
    kv_u32(w, b",\"ref_fy_x10\":", s.ref_fy_x10)?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    w.bytes(b",\"last\":{")?;
    kv_u32(w, b"\"live_fx_x10\":", l.live_fx_x10)?;
    kv_u32(w, b",\"live_fy_x10\":", l.live_fy_x10)?;
    kv_u32(w, b",\"reproj_mpx\":", l.reproj_mpx)?;
    kv_u32(
        w,
        b",\"fx_drift_permille\":",
        u32::from(l.fx_drift_permille),
    )?;
    kv_u32(
        w,
        b",\"fy_drift_permille\":",
        u32::from(l.fy_drift_permille),
    )?;
    kv_u32(
        w,
        b",\"max_drift_permille\":",
        u32::from(l.max_drift_permille),
    )?;
    w.bytes(b"},\"window\":")?;
    write_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"reproj_mpx\":")?;
    write_dist_json(w, &s.reproj_mpx)?;
    w.bytes(b",\"drift_permille\":")?;
    write_dist_json(w, &s.drift_permille)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
