//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! live camera AE/AWB exposure telemetry & health monitor ([`McuExposureTelemetryMonitor`]).
//!
//! Tracks per-frame exposure duration, Q8.8 analog gain, mean luma, dark/bright pixel ratios,
//! and frame-budget compliance over double-buffered rolling windows: detects exposure-induced
//! frame-rate limiting (`exposure_us >= frame_budget_us`), high-gain noise floor (`gain_q8 >=
//! warn_gain_q8`), underexposure (`mean_luma <= dark_luma_floor`), and highlight clipping
//! (`bright_permille >= clip_permille_limit`); computes rolling `AVG / P50 / P90 / P99 / MAX` +
//! `lifetime_max` (strictly omitting `min`) via [`RollingLogLinearHist`] for `exposure_us`,
//! `gain_q8`, and `mean_luma`; classifies non-latching [`ExposureHealth`] (`Nominal |
//! DimHighGain | Clipped | BudgetLimited | Faulted`); and exports zero-`core::fmt` JSON via
//! [`write_exposure_telemetry_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_EXPOSURE_TELEMETRY_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_EXPOSURE_TELEMETRY_WINDOW: u32 = 120;
/// Default Q8.8 gain warning threshold (`2_048` = `8.0x`).
pub const DEFAULT_WARN_GAIN_Q8: u16 = 2_048;
/// Default mean-luma floor at or below which a frame is counted as underexposed (`32`).
pub const DEFAULT_DARK_LUMA_FLOOR: u8 = 32;
/// Default dark-pixel permille limit at or above which a frame is counted as underexposed (`800`).
pub const DEFAULT_DARK_PERMILLE_LIMIT: u16 = 800;
/// Default bright-pixel permille limit at or above which a frame is counted as clipped (`150`).
pub const DEFAULT_CLIP_PERMILLE_LIMIT: u16 = 150;
/// Default window fraction permille of budget-exceeded frames for [`ExposureHealth::BudgetLimited`].
pub const DEFAULT_BUDGET_LIMITED_WINDOW_PERMILLE: u16 = 100;
/// Default window fraction permille of clipped frames for [`ExposureHealth::Clipped`].
pub const DEFAULT_CLIPPED_WINDOW_PERMILLE: u16 = 100;
/// Default window fraction permille of high-gain/dim frames for [`ExposureHealth::DimHighGain`].
pub const DEFAULT_DIM_HIGH_GAIN_WINDOW_PERMILLE: u16 = 200;
/// Default rolling invalid-telemetry frame count triggering [`ExposureHealth::Faulted`] (`1`).
pub const DEFAULT_EXPOSURE_FAULT_FRAMES: u32 = 1;

/// Non-latching exposure & auto-exposure health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ExposureHealth {
    #[default]
    Nominal = 0,
    DimHighGain = 1,
    Clipped = 2,
    BudgetLimited = 3,
    Faulted = 4,
}

impl ExposureHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::DimHighGain => "dim_high_gain",
            Self::Clipped => "clipped",
            Self::BudgetLimited => "budget_limited",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration thresholds for [`McuExposureTelemetryMonitor`] (`0` disables any threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureTelemetryConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub warn_gain_q8: u16,
    pub dark_luma_floor: u8,
    pub dark_permille_limit: u16,
    pub clip_permille_limit: u16,
    pub budget_limited_window_permille: u16,
    pub clipped_window_permille: u16,
    pub dim_high_gain_window_permille: u16,
    pub fault_frames_threshold: u32,
}

impl Default for ExposureTelemetryConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ExposureTelemetryConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_EXPOSURE_TELEMETRY_WINDOW,
            base_shift: 0,
            warn_gain_q8: DEFAULT_WARN_GAIN_Q8,
            dark_luma_floor: DEFAULT_DARK_LUMA_FLOOR,
            dark_permille_limit: DEFAULT_DARK_PERMILLE_LIMIT,
            clip_permille_limit: DEFAULT_CLIP_PERMILLE_LIMIT,
            budget_limited_window_permille: DEFAULT_BUDGET_LIMITED_WINDOW_PERMILLE,
            clipped_window_permille: DEFAULT_CLIPPED_WINDOW_PERMILLE,
            dim_high_gain_window_permille: DEFAULT_DIM_HIGH_GAIN_WINDOW_PERMILLE,
            fault_frames_threshold: DEFAULT_EXPOSURE_FAULT_FRAMES,
        }
    }
}

/// Per-frame exposure sample (struct form of [`McuExposureTelemetryMonitor::record_frame`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExposureTelemetrySample {
    pub exposure_us: u32,
    pub gain_q8: u16,
    pub mean_luma: u8,
    pub dark_permille: u16,
    pub bright_permille: u16,
    pub frame_budget_us: u32,
}

impl ExposureTelemetrySample {
    pub const EMPTY: Self = Self {
        exposure_us: 0,
        gain_q8: 0,
        mean_luma: 0,
        dark_permille: 0,
        bright_permille: 0,
        frame_budget_us: 0,
    };
}

/// Outcome returned by [`McuExposureTelemetryMonitor::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureTelemetryOutcome {
    pub health: ExposureHealth,
    pub budget_exceeded: bool,
    pub clipped: bool,
    pub saturated_gain: bool,
    pub underexposed: bool,
    pub invalid_telemetry: bool,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExposureDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl ExposureDistStats {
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

/// Exposure anomaly counters over either a rolling window or lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExposureWindowCounts {
    pub frames: u32,
    pub budget_exceeded_frames: u32,
    pub clipped_frames: u32,
    pub saturated_gain_frames: u32,
    pub underexposed_frames: u32,
    pub fault_frames: u32,
}

impl ExposureWindowCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        budget_exceeded_frames: 0,
        clipped_frames: 0,
        saturated_gain_frames: 0,
        underexposed_frames: 0,
        fault_frames: 0,
    };

    #[inline]
    fn record(
        &mut self,
        budget_exceeded: bool,
        clipped: bool,
        saturated_gain: bool,
        underexposed: bool,
        fault: bool,
    ) {
        self.frames = self.frames.saturating_add(1);
        if budget_exceeded {
            self.budget_exceeded_frames = self.budget_exceeded_frames.saturating_add(1);
        }
        if clipped {
            self.clipped_frames = self.clipped_frames.saturating_add(1);
        }
        if saturated_gain {
            self.saturated_gain_frames = self.saturated_gain_frames.saturating_add(1);
        }
        if underexposed {
            self.underexposed_frames = self.underexposed_frames.saturating_add(1);
        }
        if fault {
            self.fault_frames = self.fault_frames.saturating_add(1);
        }
    }

    #[inline]
    pub const fn budget_exceeded_permille(&self) -> u16 {
        permille_u32(self.budget_exceeded_frames, self.frames)
    }

    #[inline]
    pub const fn clipped_permille(&self) -> u16 {
        permille_u32(self.clipped_frames, self.frames)
    }

    #[inline]
    pub const fn saturated_gain_permille(&self) -> u16 {
        permille_u32(self.saturated_gain_frames, self.frames)
    }

    #[inline]
    pub const fn underexposed_permille(&self) -> u16 {
        permille_u32(self.underexposed_frames, self.frames)
    }
}

/// Complete point-in-time snapshot of [`McuExposureTelemetryMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureTelemetrySnapshot {
    pub health: ExposureHealth,
    pub driver_fault: bool,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub last: ExposureTelemetrySample,
    pub window: ExposureWindowCounts,
    pub lifetime: ExposureWindowCounts,
    pub exposure_us: ExposureDistStats,
    pub gain_q8: ExposureDistStats,
    pub mean_luma: ExposureDistStats,
}

/// Zero-alloc `#![no_std]` live camera AE/AWB exposure telemetry & health monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuExposureTelemetryMonitor<const OCTAVES: usize = DEFAULT_EXPOSURE_TELEMETRY_OCTAVES> {
    cfg: ExposureTelemetryConfig,
    driver_fault: bool,
    last: ExposureTelemetrySample,
    active_counts: ExposureWindowCounts,
    published_counts: ExposureWindowCounts,
    lifetime_counts: ExposureWindowCounts,
    exposure_hist: RollingLogLinearHist<OCTAVES>,
    gain_hist: RollingLogLinearHist<OCTAVES>,
    luma_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuExposureTelemetryMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(ExposureTelemetryConfig::default())
    }
}

impl<const OCTAVES: usize> McuExposureTelemetryMonitor<OCTAVES> {
    /// Creates an empty exposure telemetry monitor with `cfg`.
    pub const fn new(cfg: ExposureTelemetryConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            driver_fault: false,
            last: ExposureTelemetrySample::EMPTY,
            active_counts: ExposureWindowCounts::EMPTY,
            published_counts: ExposureWindowCounts::EMPTY,
            lifetime_counts: ExposureWindowCounts::EMPTY,
            exposure_hist: hist,
            gain_hist: hist,
            luma_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &ExposureTelemetryConfig {
        &self.cfg
    }

    /// Replaces thresholds and synchronizes rolling window length across all histograms.
    pub fn set_config(&mut self, cfg: ExposureTelemetryConfig) {
        self.cfg = cfg;
        self.exposure_hist.set_window_samples(cfg.window_samples);
        self.gain_hist.set_window_samples(cfg.window_samples);
        self.luma_hist.set_window_samples(cfg.window_samples);
    }

    /// Sets or clears an explicit AE/sensor driver fault flag (never latches permanently).
    #[inline]
    pub fn set_driver_fault(&mut self, faulted: bool) {
        self.driver_fault = faulted;
    }

    /// Records one frame's exposure telemetry (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record_frame(
        &mut self,
        exposure_us: u32,
        gain_q8: u16,
        mean_luma: u8,
        dark_permille: u16,
        bright_permille: u16,
        frame_budget_us: u32,
    ) -> ExposureTelemetryOutcome {
        self.last = ExposureTelemetrySample {
            exposure_us,
            gain_q8,
            mean_luma,
            dark_permille,
            bright_permille,
            frame_budget_us,
        };

        let invalid_telemetry = exposure_us == 0 || gain_q8 == 0;
        let budget_exceeded = frame_budget_us > 0 && exposure_us >= frame_budget_us;
        let saturated_gain = self.cfg.warn_gain_q8 > 0 && gain_q8 >= self.cfg.warn_gain_q8;
        let clipped =
            self.cfg.clip_permille_limit > 0 && bright_permille >= self.cfg.clip_permille_limit;
        let underexposed = (self.cfg.dark_luma_floor > 0 && mean_luma <= self.cfg.dark_luma_floor)
            || (self.cfg.dark_permille_limit > 0 && dark_permille >= self.cfg.dark_permille_limit);

        self.active_counts.record(
            budget_exceeded,
            clipped,
            saturated_gain,
            underexposed,
            invalid_telemetry,
        );
        self.lifetime_counts.record(
            budget_exceeded,
            clipped,
            saturated_gain,
            underexposed,
            invalid_telemetry,
        );

        let _ = self.gain_hist.record(u32::from(gain_q8));
        let _ = self.luma_hist.record(u32::from(mean_luma));
        let window_closed = self.exposure_hist.record(exposure_us);

        if window_closed {
            if self.gain_hist.active_count() > 0 {
                let _ = self.gain_hist.flush();
            }
            if self.luma_hist.active_count() > 0 {
                let _ = self.luma_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = ExposureWindowCounts::EMPTY;
        }

        ExposureTelemetryOutcome {
            health: self.health(),
            budget_exceeded,
            clipped,
            saturated_gain,
            underexposed,
            invalid_telemetry,
            window_closed,
        }
    }

    /// Struct-argument convenience wrapper around [`Self::record_frame`].
    #[inline]
    pub fn record_sample(&mut self, s: ExposureTelemetrySample) -> ExposureTelemetryOutcome {
        self.record_frame(
            s.exposure_us,
            s.gain_q8,
            s.mean_luma,
            s.dark_permille,
            s.bright_permille,
            s.frame_budget_us,
        )
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.exposure_hist.flush() {
            return false;
        }
        let _ = self.gain_hist.flush();
        let _ = self.luma_hist.flush();
        self.published_counts = self.active_counts;
        self.active_counts = ExposureWindowCounts::EMPTY;
        true
    }

    /// Clears all counters, last sample, fault flag, and histograms while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Counters for the currently reported rolling window (`published` once closed, else `active`).
    #[inline]
    pub const fn window_counts(&self) -> &ExposureWindowCounts {
        if self.exposure_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &ExposureWindowCounts {
        &self.lifetime_counts
    }

    #[inline]
    pub fn exposure_stats(&self) -> ExposureDistStats {
        ExposureDistStats::from_rolling(&self.exposure_hist)
    }

    #[inline]
    pub fn gain_stats(&self) -> ExposureDistStats {
        ExposureDistStats::from_rolling(&self.gain_hist)
    }

    #[inline]
    pub fn luma_stats(&self) -> ExposureDistStats {
        ExposureDistStats::from_rolling(&self.luma_hist)
    }

    /// Evaluates non-latching [`ExposureHealth`] over the current rolling window.
    pub const fn health(&self) -> ExposureHealth {
        if self.driver_fault {
            return ExposureHealth::Faulted;
        }
        let win = self.window_counts();
        if self.cfg.fault_frames_threshold > 0
            && win.fault_frames >= self.cfg.fault_frames_threshold
        {
            return ExposureHealth::Faulted;
        }
        if win.frames == 0 {
            return ExposureHealth::Nominal;
        }
        if self.cfg.budget_limited_window_permille > 0
            && win.budget_exceeded_permille() >= self.cfg.budget_limited_window_permille
        {
            return ExposureHealth::BudgetLimited;
        }
        if self.cfg.clipped_window_permille > 0
            && win.clipped_permille() >= self.cfg.clipped_window_permille
        {
            return ExposureHealth::Clipped;
        }
        if self.cfg.dim_high_gain_window_permille > 0
            && (win.saturated_gain_permille() >= self.cfg.dim_high_gain_window_permille
                || win.underexposed_permille() >= self.cfg.dim_high_gain_window_permille)
        {
            return ExposureHealth::DimHighGain;
        }
        ExposureHealth::Nominal
    }

    /// Captures a complete point-in-time [`ExposureTelemetrySnapshot`].
    pub fn snapshot(&self) -> ExposureTelemetrySnapshot {
        ExposureTelemetrySnapshot {
            health: self.health(),
            driver_fault: self.driver_fault,
            window_samples: self.exposure_hist.window_samples(),
            windows_completed: self.exposure_hist.windows_completed(),
            last: self.last,
            window: *self.window_counts(),
            lifetime: self.lifetime_counts,
            exposure_us: self.exposure_stats(),
            gain_q8: self.gain_stats(),
            mean_luma: self.luma_stats(),
        }
    }

    /// Serializes current exposure telemetry into `out` as compact zero-`core::fmt` JSON
    /// (strictly omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_exposure_telemetry_json(self, out)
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

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_counts_json(
    w: &mut ByteWriter<'_>,
    c: &ExposureWindowCounts,
) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"frames\":", c.frames)?;
    kv_u32(w, b",\"budget_exceeded_frames\":", c.budget_exceeded_frames)?;
    kv_u32(w, b",\"clipped_frames\":", c.clipped_frames)?;
    kv_u32(w, b",\"saturated_gain_frames\":", c.saturated_gain_frames)?;
    kv_u32(w, b",\"underexposed_frames\":", c.underexposed_frames)?;
    kv_u32(w, b",\"fault_frames\":", c.fault_frames)?;
    kv_u32(
        w,
        b",\"budget_exceeded_permille\":",
        u32::from(c.budget_exceeded_permille()),
    )?;
    kv_u32(
        w,
        b",\"clipped_permille\":",
        u32::from(c.clipped_permille()),
    )?;
    kv_u32(
        w,
        b",\"saturated_gain_permille\":",
        u32::from(c.saturated_gain_permille()),
    )?;
    w.byte(b'}')
}

fn write_dist_json(w: &mut ByteWriter<'_>, st: &ExposureDistStats) -> Result<(), WebFrameError> {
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
/// [`McuExposureTelemetryMonitor`] (strictly omitting any `min` keys).
pub fn write_exposure_telemetry_json<const OCTAVES: usize>(
    monitor: &McuExposureTelemetryMonitor<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot();
    let l = &s.last;
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.bytes(b"\",\"driver_fault\":")?;
    w.bool_lit(s.driver_fault)?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    w.bytes(b",\"last\":{")?;
    kv_u32(w, b"\"exposure_us\":", l.exposure_us)?;
    kv_u32(w, b",\"gain_q8\":", u32::from(l.gain_q8))?;
    kv_u32(w, b",\"mean_luma\":", u32::from(l.mean_luma))?;
    kv_u32(w, b",\"dark_permille\":", u32::from(l.dark_permille))?;
    kv_u32(w, b",\"bright_permille\":", u32::from(l.bright_permille))?;
    kv_u32(w, b",\"frame_budget_us\":", l.frame_budget_us)?;
    w.bytes(b"},\"window\":")?;
    write_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"exposure_us\":")?;
    write_dist_json(w, &s.exposure_us)?;
    w.bytes(b",\"gain_q8\":")?;
    write_dist_json(w, &s.gain_q8)?;
    w.bytes(b",\"mean_luma\":")?;
    write_dist_json(w, &s.mean_luma)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
