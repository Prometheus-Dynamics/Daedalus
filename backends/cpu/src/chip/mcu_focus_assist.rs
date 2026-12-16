//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` manual-lens focus-peaking &
//! sharpness-trend tracker ([`McuFocusAssistMeter`]).
//!
//! Consumes pure-integer per-frame sharpness scores (`sharpness_x100: u32`, `max_grad: u16`),
//! maintains rolling `AVG / P50 / P90 / P99 / MAX` sharpness windows (strictly omitting `min`),
//! tracks a resettable/optionally-decaying session peak (`peak_sharpness_x100`) and
//! `relative_to_peak_permille` (`0..=1000`), classifies directional lens movement
//! ([`FocusTrend`]), and drives a hysteresis-debounced [`FocusAssistState`] (`NeedsFocus`,
//! `NearPeak`, `Locked`).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` frames).
pub const DEFAULT_FOCUS_WINDOW: usize = 32;
/// Default sharpness floor (`1.50` in `x100` units) below which a frame is [`FocusTrend::FlatScene`].
pub const DEFAULT_FLAT_SHARPNESS_FLOOR_X100: u32 = 150;
/// Default peak pixel gradient floor below which a frame is [`FocusTrend::FlatScene`].
pub const DEFAULT_FLAT_MAX_GRAD_FLOOR: u16 = 16;
/// Default relative-to-peak permille required to enter [`FocusAssistState::Locked`] (`95.0%`).
pub const DEFAULT_LOCK_PERMILLE: u16 = 950;
/// Default relative-to-peak permille required to remain [`FocusAssistState::Locked`] (`90.0%`).
pub const DEFAULT_UNLOCK_PERMILLE: u16 = 900;
/// Default relative-to-peak permille required for [`FocusAssistState::NearPeak`] (`85.0%`).
pub const DEFAULT_NEAR_PEAK_PERMILLE: u16 = 850;
/// Default relative sharpness-change deadband (`2.5%`) for trend classification.
pub const DEFAULT_TREND_DEADBAND_PERMILLE: u16 = 25;
/// Default consecutive frames at or above `lock_permille` required to enter `Locked`.
pub const DEFAULT_LOCK_STREAK_REQUIRED: u16 = 5;

/// Directional focus-tuning trend inferred from recent sharpness samples.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FocusTrend {
    /// Sharpness is rising relative to the recent smoothed baseline (turning toward focus).
    Sharpening = 0,
    /// Sharpness is steady at or near the session peak.
    PeakLocked = 1,
    /// Sharpness is falling or settled below the session peak (overshot or defocused).
    Softening = 2,
    /// Scene lacks measurable texture/edges (blank target, covered lens, or severe blur).
    #[default]
    FlatScene = 3,
}

impl FocusTrend {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sharpening => "sharpening",
            Self::PeakLocked => "peak_locked",
            Self::Softening => "softening",
            Self::FlatScene => "flat_scene",
        }
    }
}

/// Hysteresis-debounced manual-focus assistant state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FocusAssistState {
    /// Scene is flat or sharpness is well below the session peak (`< near_peak_permille`).
    #[default]
    NeedsFocus = 0,
    /// Sharpness is close to the session peak (`>= near_peak_permille`) or building lock streak.
    NearPeak = 1,
    /// Sharpness sustained `>= lock_permille` for `lock_streak_required` frames and remains
    /// above `unlock_permille`.
    Locked = 2,
}

impl FocusAssistState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NeedsFocus => "needs_focus",
            Self::NearPeak => "near_peak",
            Self::Locked => "locked",
        }
    }
}

/// Pure-integer threshold configuration for [`McuFocusAssistMeter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFocusAssistConfig {
    /// Sharpness (`x100`) below which frames are classified [`FocusTrend::FlatScene`].
    pub flat_sharpness_floor_x100: u32,
    /// Single-pixel `max_grad` below which frames are classified [`FocusTrend::FlatScene`].
    pub flat_max_grad_floor: u16,
    /// Relative-to-peak permille (`0..=1000`) required to enter [`FocusAssistState::Locked`].
    pub lock_permille: u16,
    /// Hysteresis exit permille (`<= lock_permille`) to stay in [`FocusAssistState::Locked`].
    pub unlock_permille: u16,
    /// Relative-to-peak permille (`0..=1000`) required for [`FocusAssistState::NearPeak`].
    pub near_peak_permille: u16,
    /// Relative change deadband in permille for [`FocusTrend::Sharpening`] / `Softening`.
    pub trend_deadband_permille: u16,
    /// Consecutive frames at or above `lock_permille` required to enter `Locked`.
    pub lock_streak_required: u16,
    /// Optional per-frame session peak decay in permille (`0` = hold peak until `reset_peak`).
    pub peak_decay_permille: u16,
}

impl Default for McuFocusAssistConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl McuFocusAssistConfig {
    /// Creates a default manual-focus peaking configuration (`const fn`).
    pub const fn new() -> Self {
        Self {
            flat_sharpness_floor_x100: DEFAULT_FLAT_SHARPNESS_FLOOR_X100,
            flat_max_grad_floor: DEFAULT_FLAT_MAX_GRAD_FLOOR,
            lock_permille: DEFAULT_LOCK_PERMILLE,
            unlock_permille: DEFAULT_UNLOCK_PERMILLE,
            near_peak_permille: DEFAULT_NEAR_PEAK_PERMILLE,
            trend_deadband_permille: DEFAULT_TREND_DEADBAND_PERMILLE,
            lock_streak_required: DEFAULT_LOCK_STREAK_REQUIRED,
            peak_decay_permille: 0,
        }
    }
}

/// Complete snapshot of [`McuFocusAssistMeter`] state, peak, trend, and rolling window (omitting
/// `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFocusAssistSummary {
    pub state: FocusAssistState,
    pub trend: FocusTrend,
    pub frames: u32,
    pub lock_count: u32,
    pub lock_streak: u16,
    pub last_sharpness_x100: u32,
    pub last_max_grad: u16,
    pub ema_sharpness_x100: u32,
    pub peak_sharpness_x100: u32,
    pub peak_frame_seq: u32,
    pub relative_to_peak_permille: u16,
    pub sharpness: StageWindowStats,
}

/// Zero-alloc `#![no_std]` pure-integer manual-lens focus-peaking & sharpness-trend tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFocusAssistMeter<const WINDOW: usize = DEFAULT_FOCUS_WINDOW> {
    cfg: McuFocusAssistConfig,
    window: StageWindow<WINDOW>,
    frames: u32,
    lock_count: u32,
    lock_streak: u16,
    last_sharpness_x100: u32,
    last_max_grad: u16,
    ema_sharpness_x100: u32,
    has_textured_ema: bool,
    peak_sharpness_x100: u32,
    peak_frame_seq: u32,
    relative_to_peak_permille: u16,
    trend: FocusTrend,
    state: FocusAssistState,
}

impl Default for McuFocusAssistMeter<DEFAULT_FOCUS_WINDOW> {
    fn default() -> Self {
        Self::new(McuFocusAssistConfig::new())
    }
}

impl<const WINDOW: usize> McuFocusAssistMeter<WINDOW> {
    /// Creates an empty focus-assist meter (`const fn` for `static` or stack placement).
    pub const fn new(cfg: McuFocusAssistConfig) -> Self {
        Self {
            cfg,
            window: StageWindow::new(),
            frames: 0,
            lock_count: 0,
            lock_streak: 0,
            last_sharpness_x100: 0,
            last_max_grad: 0,
            ema_sharpness_x100: 0,
            has_textured_ema: false,
            peak_sharpness_x100: 0,
            peak_frame_seq: 0,
            relative_to_peak_permille: 0,
            trend: FocusTrend::FlatScene,
            state: FocusAssistState::NeedsFocus,
        }
    }

    /// Resets the session peak and lock hysteresis without clearing historical window statistics.
    pub fn reset_peak(&mut self) {
        self.peak_sharpness_x100 = 0;
        self.peak_frame_seq = 0;
        self.relative_to_peak_permille = 0;
        self.lock_streak = 0;
        self.has_textured_ema = false;
        self.ema_sharpness_x100 = 0;
        self.state = FocusAssistState::NeedsFocus;
        self.trend = FocusTrend::FlatScene;
    }

    /// Fully resets all rolling windows, counters, session peak, and state while preserving config.
    pub fn reset(&mut self) {
        self.window.reset();
        self.frames = 0;
        self.lock_count = 0;
        self.last_sharpness_x100 = 0;
        self.last_max_grad = 0;
        self.reset_peak();
    }

    #[inline]
    pub const fn config(&self) -> McuFocusAssistConfig {
        self.cfg
    }

    /// Records one frame's sharpness metric (`sharpness_x100`, `max_grad`) and returns the
    /// hysteresis-debounced [`FocusAssistState`]. Zero allocation, zero float, zero `div64`.
    pub fn record_sharpness(&mut self, sharpness_x100: u32, max_grad: u16) -> FocusAssistState {
        self.frames = self.frames.saturating_add(1);
        self.last_sharpness_x100 = sharpness_x100;
        self.last_max_grad = max_grad;
        self.window.record(sharpness_x100);

        let is_flat = sharpness_x100 < self.cfg.flat_sharpness_floor_x100
            || max_grad < self.cfg.flat_max_grad_floor;
        if is_flat {
            self.relative_to_peak_permille =
                permille_u32_clamped(sharpness_x100, self.peak_sharpness_x100);
            self.lock_streak = 0;
            self.trend = FocusTrend::FlatScene;
            self.state = FocusAssistState::NeedsFocus;
            return self.state;
        }

        if self.cfg.peak_decay_permille > 0 && self.peak_sharpness_x100 > 0 {
            let decay = if self.cfg.peak_decay_permille > 999 {
                999
            } else {
                self.cfg.peak_decay_permille
            };
            let keep = 1000u32.saturating_sub(u32::from(decay));
            self.peak_sharpness_x100 = scale_permille_u32(self.peak_sharpness_x100, keep);
        }

        if sharpness_x100 >= self.peak_sharpness_x100 {
            self.peak_sharpness_x100 = sharpness_x100;
            self.peak_frame_seq = self.frames;
        }

        let rel_pm = permille_u32_clamped(sharpness_x100, self.peak_sharpness_x100);
        self.relative_to_peak_permille = rel_pm;

        let prev_ema = if self.has_textured_ema {
            self.ema_sharpness_x100
        } else {
            self.has_textured_ema = true;
            sharpness_x100
        };
        let delta_pm = permille_u32_capped(sharpness_x100.abs_diff(prev_ema), prev_ema.max(1));
        self.ema_sharpness_x100 = (prev_ema >> 1)
            .saturating_add(sharpness_x100 >> 1)
            .saturating_add((prev_ema | sharpness_x100) & 1);

        let lock_req = self.cfg.lock_streak_required.max(1);
        let unlock_pm = if self.cfg.unlock_permille <= self.cfg.lock_permille {
            self.cfg.unlock_permille
        } else {
            self.cfg.lock_permille
        };

        if self.state == FocusAssistState::Locked {
            if rel_pm >= unlock_pm {
                self.lock_streak = self.lock_streak.saturating_add(1);
            } else if rel_pm >= self.cfg.near_peak_permille {
                self.lock_streak = 0;
                self.state = FocusAssistState::NearPeak;
            } else {
                self.lock_streak = 0;
                self.state = FocusAssistState::NeedsFocus;
            }
        } else if rel_pm >= self.cfg.lock_permille {
            self.lock_streak = self.lock_streak.saturating_add(1);
            if self.lock_streak >= lock_req {
                self.state = FocusAssistState::Locked;
                self.lock_count = self.lock_count.saturating_add(1);
            } else {
                self.state = FocusAssistState::NearPeak;
            }
        } else if rel_pm >= self.cfg.near_peak_permille {
            self.lock_streak = 0;
            self.state = FocusAssistState::NearPeak;
        } else {
            self.lock_streak = 0;
            self.state = FocusAssistState::NeedsFocus;
        }

        self.trend = if self.state == FocusAssistState::Locked
            && delta_pm <= self.cfg.trend_deadband_permille
        {
            FocusTrend::PeakLocked
        } else if sharpness_x100 > prev_ema && delta_pm > self.cfg.trend_deadband_permille {
            FocusTrend::Sharpening
        } else if sharpness_x100 < prev_ema && delta_pm > self.cfg.trend_deadband_permille {
            FocusTrend::Softening
        } else if rel_pm >= self.cfg.lock_permille {
            FocusTrend::PeakLocked
        } else {
            FocusTrend::Softening
        };

        self.state
    }

    #[inline]
    pub const fn frames(&self) -> u32 {
        self.frames
    }

    #[inline]
    pub const fn state(&self) -> FocusAssistState {
        self.state
    }

    #[inline]
    pub const fn trend(&self) -> FocusTrend {
        self.trend
    }

    #[inline]
    pub const fn lock_count(&self) -> u32 {
        self.lock_count
    }

    #[inline]
    pub const fn lock_streak(&self) -> u16 {
        self.lock_streak
    }

    #[inline]
    pub const fn last_sharpness_x100(&self) -> u32 {
        self.last_sharpness_x100
    }

    #[inline]
    pub const fn last_max_grad(&self) -> u16 {
        self.last_max_grad
    }

    #[inline]
    pub const fn peak_sharpness_x100(&self) -> u32 {
        self.peak_sharpness_x100
    }

    #[inline]
    pub const fn peak_frame_seq(&self) -> u32 {
        self.peak_frame_seq
    }

    #[inline]
    pub const fn relative_to_peak_permille(&self) -> u16 {
        self.relative_to_peak_permille
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for `sharpness_x100` (strictly omitting `min`).
    #[inline]
    pub fn sharpness_stats(&self) -> StageWindowStats {
        self.window.summary()
    }

    /// Returns a full snapshot of focus peaking state, trend, session peak, and rolling window.
    pub fn summary(&self) -> McuFocusAssistSummary {
        McuFocusAssistSummary {
            state: self.state,
            trend: self.trend,
            frames: self.frames,
            lock_count: self.lock_count,
            lock_streak: self.lock_streak,
            last_sharpness_x100: self.last_sharpness_x100,
            last_max_grad: self.last_max_grad,
            ema_sharpness_x100: self.ema_sharpness_x100,
            peak_sharpness_x100: self.peak_sharpness_x100,
            peak_frame_seq: self.peak_frame_seq,
            relative_to_peak_permille: self.relative_to_peak_permille,
            sharpness: self.window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_focus_assist_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_focus_assist_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuFocusAssistMeter`] (strictly omitting
/// any `min` keys).
pub fn write_focus_assist_json<const WINDOW: usize>(
    meter: &McuFocusAssistMeter<WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = meter.summary();
    let cfg = meter.config();

    w.bytes(b"{\"state\":\"")?;
    w.bytes(s.state.as_str().as_bytes())?;
    w.bytes(b"\",\"trend\":\"")?;
    w.bytes(s.trend.as_str().as_bytes())?;
    w.bytes(b"\",\"frames\":")?;
    w.u32(s.frames)?;
    w.bytes(b",\"lock_count\":")?;
    w.u32(s.lock_count)?;
    w.bytes(b",\"lock_streak\":")?;
    w.u32(u32::from(s.lock_streak))?;
    w.bytes(b",\"lock_streak_required\":")?;
    w.u32(u32::from(cfg.lock_streak_required))?;
    w.bytes(b",\"last_sharpness_x100\":")?;
    w.u32(s.last_sharpness_x100)?;
    w.bytes(b",\"last_max_grad\":")?;
    w.u32(u32::from(s.last_max_grad))?;
    w.bytes(b",\"ema_sharpness_x100\":")?;
    w.u32(s.ema_sharpness_x100)?;
    w.bytes(b",\"peak_sharpness_x100\":")?;
    w.u32(s.peak_sharpness_x100)?;
    w.bytes(b",\"peak_frame_seq\":")?;
    w.u32(s.peak_frame_seq)?;
    w.bytes(b",\"relative_to_peak_permille\":")?;
    w.u32(u32::from(s.relative_to_peak_permille))?;
    w.bytes(b",\"lock_permille\":")?;
    w.u32(u32::from(cfg.lock_permille))?;
    w.bytes(b",\"unlock_permille\":")?;
    w.u32(u32::from(cfg.unlock_permille))?;
    w.bytes(b",\"near_peak_permille\":")?;
    w.u32(u32::from(cfg.near_peak_permille))?;
    w.bytes(b",\"sharpness_x100\":")?;
    write_window_stats_json(&mut w, &s.sharpness)?;
    w.byte(b'}')?;
    Ok(w.len())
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

#[inline]
const fn permille_u32_clamped(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1000;
    }
    let pm = permille_u32_capped(part, total);
    if pm > 1000 { 1000 } else { pm }
}

#[inline]
const fn scale_permille_u32(val: u32, permille: u32) -> u32 {
    if val <= (u32::MAX / 1000) {
        (val * permille) / 1000
    } else {
        (val / 1000) * permille
    }
}
