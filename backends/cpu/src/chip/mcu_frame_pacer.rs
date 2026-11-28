//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! real-time camera/display frame pacing discipline and VSYNC slip classifier
//! ([`McuFramePacerDiscipline`]).
//!
//! Tracks completed frame periods against a nominal sensor/display frame period (e.g. `33_333 us`
//! at 30 Hz or `16_667 us` at 60 Hz) over double-buffered rolling windows: classifies every frame
//! into exact slip buckets (`on_time_frames`, `jitter_frames`, `single_slip_frames`,
//! `double_slip_frames`, `severe_slip_frames`), counts VSYNC timeouts and display underruns,
//! maintains rolling `AVG / P50 / P90 / P99 / MAX` (strictly omitting `min`) for
//! `frame_period_us`, `capture_wait_us`, and `display_vsync_us` via [`RollingLogLinearHist`],
//! computes `on_time_permille` and [`FramePacingHealth`] (`Locked | Jittery | Slipping |
//! Stalled`), and exports compact zero-`core::fmt` JSON via [`write_frame_pacer_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::mcu_frame_budget::{DEADLINE_30FPS_US, DEADLINE_60FPS_US};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143 us` at `base_shift = 0`).
pub const DEFAULT_FRAME_PACER_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_FRAME_PACER_WINDOW: u32 = 120;
/// Default positive margin over `nominal_period_us` still counted as on-time (`2_000 us`).
pub const DEFAULT_FRAME_PACER_MARGIN_US: u32 = 2_000;
/// Default on-time permille floor (`980` = `98.0%`) required to stay [`FramePacingHealth::Locked`].
pub const DEFAULT_LOCKED_ON_TIME_PERMILLE: u16 = 980;
/// Default on-time permille floor (`900` = `90.0%`) below which pacing is
/// [`FramePacingHealth::Slipping`].
pub const DEFAULT_SLIPPING_ON_TIME_PERMILLE: u16 = 900;
/// Default on-time permille floor (`500` = `50.0%`) below which pacing is
/// [`FramePacingHealth::Stalled`].
pub const DEFAULT_STALLED_ON_TIME_PERMILLE: u16 = 500;
/// Default rolling single-slip count (`2`) that promotes verdict to [`FramePacingHealth::Slipping`].
pub const DEFAULT_SLIPPING_SINGLE_SLIPS: u32 = 2;
/// Default rolling severe-slip count (`1`) that promotes verdict to [`FramePacingHealth::Stalled`].
pub const DEFAULT_STALLED_SEVERE_SLIPS: u32 = 1;
/// Default rolling VSYNC timeout count (`1`) that promotes verdict to
/// [`FramePacingHealth::Stalled`].
pub const DEFAULT_STALLED_VSYNC_TIMEOUTS: u32 = 1;

/// Exact VSYNC slip bucket assigned to one completed frame period.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FrameSlipClass {
    /// `frame_period_us <= nominal_period_us + margin_us`.
    OnTime = 0,
    /// Strictly above `nominal_period_us + margin_us`, below `1.5x nominal_period_us`.
    Jitter = 1,
    /// `[1.5x, 2.5x)` of `nominal_period_us` (missed 1 VSYNC).
    SingleSlip = 2,
    /// `[2.5x, 3.5x)` of `nominal_period_us` (missed 2 VSYNCs).
    DoubleSlip = 3,
    /// `>= 3.5x` of `nominal_period_us` (severe stall, e.g. 120–150 ms at 30 Hz).
    SevereSlip = 4,
}

impl FrameSlipClass {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OnTime => "on_time",
            Self::Jitter => "jitter",
            Self::SingleSlip => "single_slip",
            Self::DoubleSlip => "double_slip",
            Self::SevereSlip => "severe_slip",
        }
    }
}

/// Overall pacing health verdict over the current rolling window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FramePacingHealth {
    #[default]
    Locked = 0,
    Jittery = 1,
    Slipping = 2,
    Stalled = 3,
}

impl FramePacingHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Jittery => "jittery",
            Self::Slipping => "slipping",
            Self::Stalled => "stalled",
        }
    }
}

/// Configuration for [`McuFramePacerDiscipline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramePacerDisciplineConfig {
    /// Expected nominal frame period in microseconds (`0` clamps to `1`).
    pub nominal_period_us: u32,
    /// Allowed positive margin over `nominal_period_us` still counted as [`FrameSlipClass::OnTime`].
    pub margin_us: u32,
    /// Rolling window size in completed frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Log-linear histogram base shift (`2^base_shift` us base bin width).
    pub base_shift: u8,
    /// Minimum `on_time_permille` required to stay [`FramePacingHealth::Locked`] (`0` disables).
    pub locked_on_time_permille: u16,
    /// `on_time_permille` floor below which verdict becomes [`FramePacingHealth::Slipping`].
    pub slipping_on_time_permille: u16,
    /// `on_time_permille` floor below which verdict becomes [`FramePacingHealth::Stalled`].
    pub stalled_on_time_permille: u16,
    /// Rolling `single_slip_frames` count (`>=`) triggering [`FramePacingHealth::Slipping`].
    pub slipping_single_slips: u32,
    /// Rolling `severe_slip_frames` count (`>=`) triggering [`FramePacingHealth::Stalled`].
    pub stalled_severe_slips: u32,
    /// Rolling `vsync_timeout_count` (`>=`) triggering [`FramePacingHealth::Stalled`].
    pub stalled_vsync_timeouts: u32,
}

impl Default for FramePacerDisciplineConfig {
    fn default() -> Self {
        Self::PRESET_30HZ
    }
}

impl FramePacerDisciplineConfig {
    /// Preset for 30 Hz cadence (`33_333 us` period, `2_000 us` margin, 120-frame window).
    pub const PRESET_30HZ: Self = Self::new(DEADLINE_30FPS_US, DEFAULT_FRAME_PACER_MARGIN_US);
    /// Preset for 60 Hz cadence (`16_667 us` period, `1_500 us` margin, 120-frame window).
    pub const PRESET_60HZ: Self = Self::new(DEADLINE_60FPS_US, 1_500);

    pub const fn new(nominal_period_us: u32, margin_us: u32) -> Self {
        let nom = if nominal_period_us == 0 {
            1
        } else {
            nominal_period_us
        };
        Self {
            nominal_period_us: nom,
            margin_us,
            window_samples: DEFAULT_FRAME_PACER_WINDOW,
            base_shift: 0,
            locked_on_time_permille: DEFAULT_LOCKED_ON_TIME_PERMILLE,
            slipping_on_time_permille: DEFAULT_SLIPPING_ON_TIME_PERMILLE,
            stalled_on_time_permille: DEFAULT_STALLED_ON_TIME_PERMILLE,
            slipping_single_slips: DEFAULT_SLIPPING_SINGLE_SLIPS,
            stalled_severe_slips: DEFAULT_STALLED_SEVERE_SLIPS,
            stalled_vsync_timeouts: DEFAULT_STALLED_VSYNC_TIMEOUTS,
        }
    }
}

/// Per-frame timing sample fed into [`McuFramePacerDiscipline::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FramePacingSample {
    pub frame_period_us: u32,
    pub capture_wait_us: u32,
    pub display_vsync_us: u32,
    pub vsync_timeout: bool,
    pub underrun: bool,
}

/// Outcome returned by [`McuFramePacerDiscipline::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramePacingOutcome {
    pub slip_class: FrameSlipClass,
    pub verdict: FramePacingHealth,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` microsecond latency summary (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacingLatencyStats {
    pub samples: u32,
    pub avg_us: u32,
    pub p50_us: u32,
    pub p90_us: u32,
    pub p99_us: u32,
    pub max_us: u32,
    pub lifetime_max_us: u32,
}

impl PacingLatencyStats {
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

/// Exact slip-bucket and timeout/underrun counters for either a rolling window or lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameSlipCounts {
    pub frames: u32,
    pub on_time_frames: u32,
    pub jitter_frames: u32,
    pub single_slip_frames: u32,
    pub double_slip_frames: u32,
    pub severe_slip_frames: u32,
    pub vsync_timeout_count: u32,
    pub underrun_count: u32,
}

impl FrameSlipCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        on_time_frames: 0,
        jitter_frames: 0,
        single_slip_frames: 0,
        double_slip_frames: 0,
        severe_slip_frames: 0,
        vsync_timeout_count: 0,
        underrun_count: 0,
    };

    #[inline]
    fn record_class(&mut self, class: FrameSlipClass, vsync_timeout: bool, underrun: bool) {
        self.frames = self.frames.saturating_add(1);
        match class {
            FrameSlipClass::OnTime => self.on_time_frames = self.on_time_frames.saturating_add(1),
            FrameSlipClass::Jitter => self.jitter_frames = self.jitter_frames.saturating_add(1),
            FrameSlipClass::SingleSlip => {
                self.single_slip_frames = self.single_slip_frames.saturating_add(1);
            }
            FrameSlipClass::DoubleSlip => {
                self.double_slip_frames = self.double_slip_frames.saturating_add(1);
            }
            FrameSlipClass::SevereSlip => {
                self.severe_slip_frames = self.severe_slip_frames.saturating_add(1);
            }
        }
        if vsync_timeout {
            self.vsync_timeout_count = self.vsync_timeout_count.saturating_add(1);
        }
        if underrun {
            self.underrun_count = self.underrun_count.saturating_add(1);
        }
    }

    /// Fraction of `on_time_frames` out of `frames` in permille (`0..=1000`; `1000` if empty).
    #[inline]
    pub const fn on_time_permille(&self) -> u16 {
        if self.frames == 0 {
            1000
        } else {
            permille_u32(self.on_time_frames, self.frames)
        }
    }
}

/// Complete point-in-time snapshot of [`McuFramePacerDiscipline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramePacerSnapshot {
    pub nominal_period_us: u32,
    pub margin_us: u32,
    pub pacing_verdict: FramePacingHealth,
    pub on_time_permille: u16,
    pub lifetime_on_time_permille: u16,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub window: FrameSlipCounts,
    pub lifetime: FrameSlipCounts,
    pub frame_period_us: PacingLatencyStats,
    pub capture_wait_us: PacingLatencyStats,
    pub display_vsync_us: PacingLatencyStats,
}

/// Zero-alloc `#![no_std]` camera/display frame pacing discipline & slip classifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFramePacerDiscipline<const OCTAVES: usize = DEFAULT_FRAME_PACER_OCTAVES> {
    cfg: FramePacerDisciplineConfig,
    active_counts: FrameSlipCounts,
    published_counts: FrameSlipCounts,
    lifetime_counts: FrameSlipCounts,
    frame_period_hist: RollingLogLinearHist<OCTAVES>,
    capture_wait_hist: RollingLogLinearHist<OCTAVES>,
    display_vsync_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuFramePacerDiscipline<OCTAVES> {
    fn default() -> Self {
        Self::new(FramePacerDisciplineConfig::default())
    }
}

impl<const OCTAVES: usize> McuFramePacerDiscipline<OCTAVES> {
    /// Creates a new pacer discipline monitor with `cfg` (`nominal_period_us` `0` clamps to `1`).
    pub const fn new(mut cfg: FramePacerDisciplineConfig) -> Self {
        if cfg.nominal_period_us == 0 {
            cfg.nominal_period_us = 1;
        }
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            active_counts: FrameSlipCounts::EMPTY,
            published_counts: FrameSlipCounts::EMPTY,
            lifetime_counts: FrameSlipCounts::EMPTY,
            frame_period_hist: hist,
            capture_wait_hist: hist,
            display_vsync_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &FramePacerDisciplineConfig {
        &self.cfg
    }

    /// Updates pacing configuration and synchronizes rolling window size across all histograms.
    pub fn set_config(&mut self, mut cfg: FramePacerDisciplineConfig) {
        if cfg.nominal_period_us == 0 {
            cfg.nominal_period_us = 1;
        }
        self.cfg = cfg;
        self.frame_period_hist
            .set_window_samples(cfg.window_samples);
        self.capture_wait_hist
            .set_window_samples(cfg.window_samples);
        self.display_vsync_hist
            .set_window_samples(cfg.window_samples);
    }

    /// Classifies `frame_period_us` against `nominal_period_us` and `margin_us`.
    #[inline]
    pub const fn classify_period(&self, frame_period_us: u32) -> FrameSlipClass {
        classify_frame_period(
            frame_period_us,
            self.cfg.nominal_period_us,
            self.cfg.margin_us,
        )
    }

    /// Records one completed frame's period, capture wait, display VSYNC wait, and timeout /
    /// underrun flags (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record_frame(&mut self, sample: FramePacingSample) -> FramePacingOutcome {
        let slip_class = self.classify_period(sample.frame_period_us);
        self.active_counts
            .record_class(slip_class, sample.vsync_timeout, sample.underrun);
        self.lifetime_counts
            .record_class(slip_class, sample.vsync_timeout, sample.underrun);

        let _ = self.capture_wait_hist.record(sample.capture_wait_us);
        let _ = self.display_vsync_hist.record(sample.display_vsync_us);
        let window_closed = self.frame_period_hist.record(sample.frame_period_us);

        if window_closed {
            if self.capture_wait_hist.active_count() > 0 {
                let _ = self.capture_wait_hist.flush();
            }
            if self.display_vsync_hist.active_count() > 0 {
                let _ = self.display_vsync_hist.flush();
            }
            self.published_counts = self.active_counts;
            self.active_counts = FrameSlipCounts::EMPTY;
        }

        FramePacingOutcome {
            slip_class,
            verdict: self.pacing_verdict(),
            window_closed,
        }
    }

    /// Records a standalone VSYNC timeout event (e.g. capture stall before a frame completes).
    #[inline]
    pub fn record_vsync_timeout(&mut self) {
        self.active_counts.vsync_timeout_count =
            self.active_counts.vsync_timeout_count.saturating_add(1);
        self.lifetime_counts.vsync_timeout_count =
            self.lifetime_counts.vsync_timeout_count.saturating_add(1);
    }

    /// Records a standalone display/buffer underrun event.
    #[inline]
    pub fn record_underrun(&mut self) {
        self.active_counts.underrun_count = self.active_counts.underrun_count.saturating_add(1);
        self.lifetime_counts.underrun_count = self.lifetime_counts.underrun_count.saturating_add(1);
    }

    /// Promotes the in-progress active window to `published` early if at least one frame was
    /// recorded in it.
    pub fn flush_window(&mut self) -> bool {
        if !self.frame_period_hist.flush() {
            return false;
        }
        let _ = self.capture_wait_hist.flush();
        let _ = self.display_vsync_hist.flush();
        self.published_counts = self.active_counts;
        self.active_counts = FrameSlipCounts::EMPTY;
        true
    }

    /// Clears all counters and histograms while preserving `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Slip counts for the currently reported window (`published` once a window closes, else
    /// `active`).
    #[inline]
    pub const fn window_counts(&self) -> &FrameSlipCounts {
        if self.frame_period_hist.has_published() {
            &self.published_counts
        } else {
            &self.active_counts
        }
    }

    #[inline]
    pub const fn active_counts(&self) -> &FrameSlipCounts {
        &self.active_counts
    }

    #[inline]
    pub const fn published_counts(&self) -> &FrameSlipCounts {
        &self.published_counts
    }

    #[inline]
    pub const fn lifetime_counts(&self) -> &FrameSlipCounts {
        &self.lifetime_counts
    }

    /// On-time frame ratio in permille (`0..=1000`) for the currently reported rolling window.
    #[inline]
    pub const fn on_time_permille(&self) -> u16 {
        self.window_counts().on_time_permille()
    }

    /// On-time frame ratio in permille (`0..=1000`) across lifetime.
    #[inline]
    pub const fn lifetime_on_time_permille(&self) -> u16 {
        self.lifetime_counts.on_time_permille()
    }

    /// Evaluates [`FramePacingHealth`] (`Locked | Jittery | Slipping | Stalled`) over the current
    /// rolling window. Recovers cleanly once a healthy window completes.
    pub const fn pacing_verdict(&self) -> FramePacingHealth {
        let win = self.window_counts();
        if self.cfg.stalled_vsync_timeouts > 0
            && win.vsync_timeout_count >= self.cfg.stalled_vsync_timeouts
        {
            return FramePacingHealth::Stalled;
        }
        if win.frames == 0 {
            return FramePacingHealth::Locked;
        }
        let on_time_pm = win.on_time_permille();
        if (self.cfg.stalled_severe_slips > 0
            && win.severe_slip_frames >= self.cfg.stalled_severe_slips)
            || (self.cfg.stalled_on_time_permille > 0
                && on_time_pm < self.cfg.stalled_on_time_permille)
        {
            return FramePacingHealth::Stalled;
        }
        if (self.cfg.slipping_on_time_permille > 0
            && on_time_pm < self.cfg.slipping_on_time_permille)
            || win.double_slip_frames > 0
            || (self.cfg.slipping_single_slips > 0
                && win.single_slip_frames >= self.cfg.slipping_single_slips)
            || win.underrun_count > 0
        {
            return FramePacingHealth::Slipping;
        }
        if (self.cfg.locked_on_time_permille > 0 && on_time_pm < self.cfg.locked_on_time_permille)
            || win.jitter_frames > 0
            || win.single_slip_frames > 0
        {
            return FramePacingHealth::Jittery;
        }
        FramePacingHealth::Locked
    }

    #[inline]
    pub fn frame_period_stats(&self) -> PacingLatencyStats {
        PacingLatencyStats::from_rolling(&self.frame_period_hist)
    }

    #[inline]
    pub fn capture_wait_stats(&self) -> PacingLatencyStats {
        PacingLatencyStats::from_rolling(&self.capture_wait_hist)
    }

    #[inline]
    pub fn display_vsync_stats(&self) -> PacingLatencyStats {
        PacingLatencyStats::from_rolling(&self.display_vsync_hist)
    }

    /// Captures a complete point-in-time [`FramePacerSnapshot`].
    pub fn snapshot(&self) -> FramePacerSnapshot {
        FramePacerSnapshot {
            nominal_period_us: self.cfg.nominal_period_us,
            margin_us: self.cfg.margin_us,
            pacing_verdict: self.pacing_verdict(),
            on_time_permille: self.on_time_permille(),
            lifetime_on_time_permille: self.lifetime_on_time_permille(),
            window_samples: self.frame_period_hist.window_samples(),
            windows_completed: self.frame_period_hist.windows_completed(),
            window: *self.window_counts(),
            lifetime: self.lifetime_counts,
            frame_period_us: self.frame_period_stats(),
            capture_wait_us: self.capture_wait_stats(),
            display_vsync_us: self.display_vsync_stats(),
        }
    }

    /// Serializes current pacing telemetry into `out` as compact zero-`core::fmt` JSON (strictly
    /// omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_frame_pacer_json(self, out)
    }
}

/// Classifies `frame_period_us` against `nominal_period_us` and `margin_us` using pure 32-bit
/// integer arithmetic.
#[inline]
pub const fn classify_frame_period(
    frame_period_us: u32,
    nominal_period_us: u32,
    margin_us: u32,
) -> FrameSlipClass {
    let nom = if nominal_period_us == 0 {
        1
    } else {
        nominal_period_us
    };
    let on_time_max = nom.saturating_add(margin_us);
    if frame_period_us <= on_time_max {
        return FrameSlipClass::OnTime;
    }
    let half = nom >> 1;
    let severe_min = nom.saturating_mul(3).saturating_add(half);
    if frame_period_us >= severe_min {
        return FrameSlipClass::SevereSlip;
    }
    let double_min = nom.saturating_mul(2).saturating_add(half);
    if frame_period_us >= double_min {
        return FrameSlipClass::DoubleSlip;
    }
    let single_min = nom.saturating_add(half);
    if frame_period_us >= single_min {
        return FrameSlipClass::SingleSlip;
    }
    FrameSlipClass::Jitter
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

fn write_slip_counts_json(
    w: &mut ByteWriter<'_>,
    c: &FrameSlipCounts,
) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"frames\":", c.frames)?;
    kv_u32(w, b",\"on_time_frames\":", c.on_time_frames)?;
    kv_u32(w, b",\"jitter_frames\":", c.jitter_frames)?;
    kv_u32(w, b",\"single_slip_frames\":", c.single_slip_frames)?;
    kv_u32(w, b",\"double_slip_frames\":", c.double_slip_frames)?;
    kv_u32(w, b",\"severe_slip_frames\":", c.severe_slip_frames)?;
    kv_u32(w, b",\"vsync_timeout_count\":", c.vsync_timeout_count)?;
    kv_u32(w, b",\"underrun_count\":", c.underrun_count)?;
    w.byte(b'}')
}

fn write_latency_json(
    w: &mut ByteWriter<'_>,
    st: &PacingLatencyStats,
) -> Result<(), WebFrameError> {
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
/// [`McuFramePacerDiscipline`] (strictly omitting any `min` keys).
pub fn write_frame_pacer_json<const OCTAVES: usize>(
    pacer: &McuFramePacerDiscipline<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = pacer.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    kv_u32(w, b"{\"nominal_period_us\":", s.nominal_period_us)?;
    kv_u32(w, b",\"margin_us\":", s.margin_us)?;
    w.bytes(b",\"pacing_verdict\":\"")?;
    w.bytes(s.pacing_verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(w, b",\"on_time_permille\":", u32::from(s.on_time_permille))?;
    kv_u32(
        w,
        b",\"lifetime_on_time_permille\":",
        u32::from(s.lifetime_on_time_permille),
    )?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    w.bytes(b",\"window\":")?;
    write_slip_counts_json(w, &s.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_slip_counts_json(w, &s.lifetime)?;
    w.bytes(b",\"frame_period_us\":")?;
    write_latency_json(w, &s.frame_period_us)?;
    w.bytes(b",\"capture_wait_us\":")?;
    write_latency_json(w, &s.capture_wait_us)?;
    w.bytes(b",\"display_vsync_us\":")?;
    write_latency_json(w, &s.display_vsync_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
