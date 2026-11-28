//! Zero-alloc, zero-`unsafe`, `#![no_std]` VSYNC cadence / wait-vs-compute frame pacer
//! ([`McuFramePacer`]) and hysteresis thermal throttle guard ([`McuThermalGuard`]).
//!
//! Separates active compute time from VSYNC idle wait time across independent sliding windows
//! (`AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`), detects missed VSYNC cadences and
//! compute overruns without 64-bit division or floating-point, and provides debounced hysteresis
//! thermal states (`Nominal`, `WarmThrottle`, `HotThrottle`, `CriticalShutdown`) so noisy die
//! temperature readings never chatter.

use super::mcu_frame_budget::{DEADLINE_30FPS_US, DEADLINE_60FPS_US};
use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` frames) for [`McuFramePacer`].
pub const DEFAULT_PACER_WINDOW: usize = 32;
/// Default VSYNC jitter tolerance (`1_500` us = 1.5 ms).
pub const DEFAULT_JITTER_TOLERANCE_US: u32 = 1_500;

/// Declarative VSYNC cadence configuration for [`McuFramePacer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFramePacerConfig {
    /// Expected inter-VSYNC period in microseconds (`33_333` @ 30 FPS, `16_667` @ 60 FPS).
    pub target_period_us: u32,
    /// Allowed positive VSYNC jitter margin in microseconds before flagging a missed VSYNC.
    pub jitter_us: u32,
}

impl McuFramePacerConfig {
    /// Preset for 30 FPS (`33_333` us period, `1_500` us jitter tolerance).
    pub const PRESET_30FPS: Self = Self::new(DEADLINE_30FPS_US, DEFAULT_JITTER_TOLERANCE_US);
    /// Preset for 60 FPS (`16_667` us period, `1_500` us jitter tolerance).
    pub const PRESET_60FPS: Self = Self::new(DEADLINE_60FPS_US, DEFAULT_JITTER_TOLERANCE_US);

    #[inline]
    pub const fn new(target_period_us: u32, jitter_us: u32) -> Self {
        Self {
            target_period_us,
            jitter_us,
        }
    }
}

impl Default for McuFramePacerConfig {
    fn default() -> Self {
        Self::PRESET_30FPS
    }
}

/// Per-frame cadence summary returned by [`McuFramePacer::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FramePacerSample {
    /// Inter-VSYNC delta in microseconds (`0` on the first observed frame).
    pub vsync_delta_us: u32,
    /// Active compute duration in microseconds (excluding VSYNC wait).
    pub active_compute_us: u32,
    /// Idle VSYNC / synchronization wait duration in microseconds.
    pub wait_us: u32,
    /// Number of missed VSYNC periods detected on this frame (`0` when on cadence).
    pub missed_vsyncs: u32,
    /// `true` if `active_compute_us > target_period_us`.
    pub compute_overrun: bool,
}

/// Zero-alloc `#![no_std]` VSYNC cadence monitor separating active compute from VSYNC wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFramePacer<const WINDOW: usize = DEFAULT_PACER_WINDOW> {
    config: McuFramePacerConfig,
    has_prev_vsync: bool,
    prev_vsync_ts_us: u64,
    frames: u32,
    missed_vsyncs: u32,
    missed_vsync_frames: u32,
    consecutive_misses: u32,
    max_consecutive_misses: u32,
    overrun_frames: u32,
    last_vsync_delta_us: u32,
    max_vsync_delta_us: u32,
    active_window: StageWindow<WINDOW>,
    wait_window: StageWindow<WINDOW>,
}

impl<const WINDOW: usize> Default for McuFramePacer<WINDOW> {
    fn default() -> Self {
        Self::for_30fps()
    }
}

impl<const WINDOW: usize> McuFramePacer<WINDOW> {
    /// Creates a new VSYNC frame pacer (`const fn` for static/stack placement).
    pub const fn new(config: McuFramePacerConfig) -> Self {
        Self {
            config,
            has_prev_vsync: false,
            prev_vsync_ts_us: 0,
            frames: 0,
            missed_vsyncs: 0,
            missed_vsync_frames: 0,
            consecutive_misses: 0,
            max_consecutive_misses: 0,
            overrun_frames: 0,
            last_vsync_delta_us: 0,
            max_vsync_delta_us: 0,
            active_window: StageWindow::new(),
            wait_window: StageWindow::new(),
        }
    }

    #[inline]
    pub const fn for_30fps() -> Self {
        Self::new(McuFramePacerConfig::PRESET_30FPS)
    }

    #[inline]
    pub const fn for_60fps() -> Self {
        Self::new(McuFramePacerConfig::PRESET_60FPS)
    }

    #[inline]
    pub const fn config(&self) -> McuFramePacerConfig {
        self.config
    }

    /// Updates target period/jitter without wiping accumulated history.
    #[inline]
    pub fn set_config(&mut self, config: McuFramePacerConfig) {
        self.config = config;
    }

    /// Clears all frame cadence counters and sliding windows.
    pub fn reset(&mut self) {
        self.has_prev_vsync = false;
        self.prev_vsync_ts_us = 0;
        self.frames = 0;
        self.missed_vsyncs = 0;
        self.missed_vsync_frames = 0;
        self.consecutive_misses = 0;
        self.max_consecutive_misses = 0;
        self.overrun_frames = 0;
        self.last_vsync_delta_us = 0;
        self.max_vsync_delta_us = 0;
        self.active_window.reset();
        self.wait_window.reset();
    }

    /// Records one completed frame with VSYNC timestamp `vsync_ts_us` and separated
    /// `active_compute_us` and `wait_us` durations (zero alloc, zero `div64`, zero float).
    pub fn record_frame(
        &mut self,
        vsync_ts_us: u64,
        active_compute_us: u32,
        wait_us: u32,
    ) -> FramePacerSample {
        let vsync_delta_us = if self.has_prev_vsync {
            let delta_u64 = vsync_ts_us.saturating_sub(self.prev_vsync_ts_us);
            if delta_u64 > (u32::MAX as u64) {
                u32::MAX
            } else {
                delta_u64 as u32
            }
        } else {
            0
        };
        let had_prev = self.has_prev_vsync;
        self.has_prev_vsync = true;
        self.prev_vsync_ts_us = vsync_ts_us;

        self.frames = self.frames.saturating_add(1);
        self.active_window.record(active_compute_us);
        self.wait_window.record(wait_us);

        let compute_overrun =
            self.config.target_period_us > 0 && active_compute_us > self.config.target_period_us;
        if compute_overrun {
            self.overrun_frames = self.overrun_frames.saturating_add(1);
        }

        let mut missed_now = 0u32;
        if had_prev {
            self.last_vsync_delta_us = vsync_delta_us;
            if vsync_delta_us > self.max_vsync_delta_us {
                self.max_vsync_delta_us = vsync_delta_us;
            }
            let miss_limit = self
                .config
                .target_period_us
                .saturating_add(self.config.jitter_us);
            if self.config.target_period_us > 0 && vsync_delta_us > miss_limit {
                let half_period = self.config.target_period_us / 2;
                let periods = vsync_delta_us
                    .saturating_add(half_period)
                    .checked_div(self.config.target_period_us)
                    .unwrap_or(1);
                missed_now = periods.saturating_sub(1).max(1);
                self.missed_vsyncs = self.missed_vsyncs.saturating_add(missed_now);
                self.missed_vsync_frames = self.missed_vsync_frames.saturating_add(1);
                self.consecutive_misses = self.consecutive_misses.saturating_add(1);
                if self.consecutive_misses > self.max_consecutive_misses {
                    self.max_consecutive_misses = self.consecutive_misses;
                }
            } else {
                self.consecutive_misses = 0;
            }
        }

        FramePacerSample {
            vsync_delta_us,
            active_compute_us,
            wait_us,
            missed_vsyncs: missed_now,
            compute_overrun,
        }
    }

    #[inline]
    pub const fn frames(&self) -> u32 {
        self.frames
    }

    #[inline]
    pub const fn missed_vsyncs(&self) -> u32 {
        self.missed_vsyncs
    }

    #[inline]
    pub const fn missed_vsync_frames(&self) -> u32 {
        self.missed_vsync_frames
    }

    #[inline]
    pub const fn consecutive_misses(&self) -> u32 {
        self.consecutive_misses
    }

    #[inline]
    pub const fn max_consecutive_misses(&self) -> u32 {
        self.max_consecutive_misses
    }

    #[inline]
    pub const fn overrun_frames(&self) -> u32 {
        self.overrun_frames
    }

    #[inline]
    pub const fn last_vsync_delta_us(&self) -> u32 {
        self.last_vsync_delta_us
    }

    #[inline]
    pub const fn max_vsync_delta_us(&self) -> u32 {
        self.max_vsync_delta_us
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for active compute duration (omitting `min`).
    #[inline]
    pub fn active_stats(&self) -> StageWindowStats {
        self.active_window.summary()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for VSYNC idle wait duration (omitting `min`).
    #[inline]
    pub fn wait_stats(&self) -> StageWindowStats {
        self.wait_window.summary()
    }

    /// Worst-case compute floor FPS in milli-FPS over the active sliding window
    /// (`1_000_000_000 / max_active_us`, pure `u32`, `0` when empty).
    #[inline]
    pub fn effective_floor_fps_milli(&self) -> u32 {
        let stats = self.active_window.summary();
        floor_fps_milli(stats.max_us)
    }

    /// Worst-case compute floor FPS in milli-FPS across lifetime `max_active_us` (pure `u32`).
    #[inline]
    pub fn lifetime_floor_fps_milli(&self) -> u32 {
        let stats = self.active_window.summary();
        floor_fps_milli(stats.lifetime_max_us)
    }
}

#[inline]
const fn floor_fps_milli(max_us: u32) -> u32 {
    match 1_000_000_000u32.checked_div(max_us) {
        Some(v) => v,
        None => 0,
    }
}

/// Thermal operating state maintained by [`McuThermalGuard`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum McuThermalState {
    #[default]
    Nominal = 0,
    WarmThrottle = 1,
    HotThrottle = 2,
    CriticalShutdown = 3,
}

impl McuThermalState {
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Nominal),
            1 => Some(Self::WarmThrottle),
            2 => Some(Self::HotThrottle),
            3 => Some(Self::CriticalShutdown),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::WarmThrottle => "warm_throttle",
            Self::HotThrottle => "hot_throttle",
            Self::CriticalShutdown => "critical_shutdown",
        }
    }

    /// Returns the deterministic workload throttling directive for this thermal state.
    #[inline]
    pub const fn policy(self) -> McuThermalPolicy {
        match self {
            Self::Nominal => McuThermalPolicy {
                state: self,
                preview_stride: 1,
                allow_overlays: true,
                detect_stride: 1,
                halt_capture: false,
            },
            Self::WarmThrottle => McuThermalPolicy {
                state: self,
                preview_stride: 2,
                allow_overlays: false,
                detect_stride: 1,
                halt_capture: false,
            },
            Self::HotThrottle => McuThermalPolicy {
                state: self,
                preview_stride: 0,
                allow_overlays: false,
                detect_stride: 2,
                halt_capture: false,
            },
            Self::CriticalShutdown => McuThermalPolicy {
                state: self,
                preview_stride: 0,
                allow_overlays: false,
                detect_stride: 0,
                halt_capture: true,
            },
        }
    }
}

/// Deterministic throttling directive associated with a [`McuThermalState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuThermalPolicy {
    pub state: McuThermalState,
    /// Preview encode cadence (`1` = every frame, `2` = half rate, `0` = preview dropped).
    pub preview_stride: u8,
    /// Whether non-essential HUD/AR overlays are permitted.
    pub allow_overlays: bool,
    /// Detection slice cadence (`1` = full rate, `2` = half rate, `0` = halted).
    pub detect_stride: u8,
    /// `true` only in [`McuThermalState::CriticalShutdown`]: halt capture and raise fault.
    pub halt_capture: bool,
}

/// Hysteresis thresholds (in deci-Celsius, e.g. `650` = `65.0 C`) and debounce count for
/// [`McuThermalGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuThermalConfig {
    pub warn_enter_dc: i16,
    pub warn_exit_dc: i16,
    pub hot_enter_dc: i16,
    pub hot_exit_dc: i16,
    pub crit_enter_dc: i16,
    pub crit_exit_dc: i16,
    /// Consecutive readings required to confirm a state transition (clamped `>= 1`).
    pub debounce_samples: u8,
}

impl McuThermalConfig {
    /// Conservative silicon defaults (`65/60 C` warm, `75/70 C` hot, `85/78 C` critical, `3`-sample
    /// debounce).
    pub const DEFAULT: Self = Self {
        warn_enter_dc: 650,
        warn_exit_dc: 600,
        hot_enter_dc: 750,
        hot_exit_dc: 700,
        crit_enter_dc: 850,
        crit_exit_dc: 780,
        debounce_samples: 3,
    };

    /// Clamps thresholds into a monotonic hysteresis ladder and ensures `debounce_samples >= 1`.
    pub const fn normalized(mut self) -> Self {
        if self.debounce_samples == 0 {
            self.debounce_samples = 1;
        }
        if self.hot_enter_dc < self.warn_enter_dc {
            self.hot_enter_dc = self.warn_enter_dc;
        }
        if self.crit_enter_dc < self.hot_enter_dc {
            self.crit_enter_dc = self.hot_enter_dc;
        }
        if self.warn_exit_dc > self.warn_enter_dc {
            self.warn_exit_dc = self.warn_enter_dc;
        }
        if self.hot_exit_dc > self.hot_enter_dc {
            self.hot_exit_dc = self.hot_enter_dc;
        }
        if self.crit_exit_dc > self.crit_enter_dc {
            self.crit_exit_dc = self.crit_enter_dc;
        }
        self
    }
}

impl Default for McuThermalConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Outcome returned by [`McuThermalGuard::record_temp_dc`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ThermalTransition {
    pub prev_state: McuThermalState,
    pub state: McuThermalState,
    pub changed: bool,
    pub temp_dc: i16,
    pub policy: McuThermalPolicy,
}

/// Zero-alloc `#![no_std]` debounced hysteresis thermal guard (`Nominal` / `WarmThrottle` /
/// `HotThrottle` / `CriticalShutdown`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuThermalGuard {
    config: McuThermalConfig,
    state: McuThermalState,
    pending_state: Option<McuThermalState>,
    pending_count: u8,
    last_temp_dc: i16,
    peak_temp_dc: i16,
    samples: u32,
    transitions: u32,
    throttle_entries: u32,
    critical_trips: u32,
}

impl Default for McuThermalGuard {
    fn default() -> Self {
        Self::new(McuThermalConfig::DEFAULT)
    }
}

impl McuThermalGuard {
    /// Creates a new thermal guard in [`McuThermalState::Nominal`].
    pub const fn new(config: McuThermalConfig) -> Self {
        Self {
            config: config.normalized(),
            state: McuThermalState::Nominal,
            pending_state: None,
            pending_count: 0,
            last_temp_dc: 0,
            peak_temp_dc: i16::MIN,
            samples: 0,
            transitions: 0,
            throttle_entries: 0,
            critical_trips: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> McuThermalConfig {
        self.config
    }

    #[inline]
    pub fn set_config(&mut self, config: McuThermalConfig) {
        self.config = config.normalized();
    }

    /// Resets thermal history and returns to [`McuThermalState::Nominal`].
    pub fn reset(&mut self) {
        self.state = McuThermalState::Nominal;
        self.pending_state = None;
        self.pending_count = 0;
        self.last_temp_dc = 0;
        self.peak_temp_dc = i16::MIN;
        self.samples = 0;
        self.transitions = 0;
        self.throttle_entries = 0;
        self.critical_trips = 0;
    }

    #[inline]
    pub const fn state(&self) -> McuThermalState {
        self.state
    }

    #[inline]
    pub const fn policy(&self) -> McuThermalPolicy {
        self.state.policy()
    }

    #[inline]
    pub const fn last_temp_dc(&self) -> i16 {
        self.last_temp_dc
    }

    /// Highest die temperature recorded in deci-Celsius (`None` before the first reading).
    #[inline]
    pub const fn peak_temp_dc(&self) -> Option<i16> {
        if self.samples == 0 {
            None
        } else {
            Some(self.peak_temp_dc)
        }
    }

    #[inline]
    pub const fn samples(&self) -> u32 {
        self.samples
    }

    #[inline]
    pub const fn transitions(&self) -> u32 {
        self.transitions
    }

    #[inline]
    pub const fn throttle_entries(&self) -> u32 {
        self.throttle_entries
    }

    #[inline]
    pub const fn critical_trips(&self) -> u32 {
        self.critical_trips
    }

    /// Feeds one die temperature reading in deci-Celsius (`690` = `69.0 C`) through the hysteresis
    /// and debounce filter.
    pub fn record_temp_dc(&mut self, temp_dc: i16) -> ThermalTransition {
        if self.samples == 0 || temp_dc > self.peak_temp_dc {
            self.peak_temp_dc = temp_dc;
        }
        self.samples = self.samples.saturating_add(1);
        self.last_temp_dc = temp_dc;

        let target = self.desired_state(temp_dc);
        let prev = self.state;
        let mut changed = false;

        if target == self.state {
            self.pending_state = None;
            self.pending_count = 0;
        } else {
            let escalating = target > self.state;
            let keep_streak = match self.pending_state {
                Some(p) if p == target => true,
                // Preserve upward debounce momentum when a thermal ramp climbs past another tier.
                Some(p) if escalating && p > self.state => true,
                _ => false,
            };
            self.pending_state = Some(target);
            self.pending_count = if keep_streak {
                self.pending_count.saturating_add(1)
            } else {
                1
            };

            if self.pending_count >= self.config.debounce_samples {
                self.state = target;
                self.pending_state = None;
                self.pending_count = 0;
                self.transitions = self.transitions.saturating_add(1);
                changed = true;
                match target {
                    McuThermalState::WarmThrottle | McuThermalState::HotThrottle => {
                        if target > prev {
                            self.throttle_entries = self.throttle_entries.saturating_add(1);
                        }
                    }
                    McuThermalState::CriticalShutdown => {
                        self.critical_trips = self.critical_trips.saturating_add(1);
                    }
                    McuThermalState::Nominal => {}
                }
            }
        }

        ThermalTransition {
            prev_state: prev,
            state: self.state,
            changed,
            temp_dc,
            policy: self.state.policy(),
        }
    }

    #[inline]
    const fn desired_state(&self, temp_dc: i16) -> McuThermalState {
        let c = self.config;
        match self.state {
            McuThermalState::Nominal => {
                if temp_dc >= c.crit_enter_dc {
                    McuThermalState::CriticalShutdown
                } else if temp_dc >= c.hot_enter_dc {
                    McuThermalState::HotThrottle
                } else if temp_dc >= c.warn_enter_dc {
                    McuThermalState::WarmThrottle
                } else {
                    McuThermalState::Nominal
                }
            }
            McuThermalState::WarmThrottle => {
                if temp_dc >= c.crit_enter_dc {
                    McuThermalState::CriticalShutdown
                } else if temp_dc >= c.hot_enter_dc {
                    McuThermalState::HotThrottle
                } else if temp_dc <= c.warn_exit_dc {
                    McuThermalState::Nominal
                } else {
                    McuThermalState::WarmThrottle
                }
            }
            McuThermalState::HotThrottle => {
                if temp_dc >= c.crit_enter_dc {
                    McuThermalState::CriticalShutdown
                } else if temp_dc <= c.warn_exit_dc {
                    McuThermalState::Nominal
                } else if temp_dc <= c.hot_exit_dc {
                    McuThermalState::WarmThrottle
                } else {
                    McuThermalState::HotThrottle
                }
            }
            McuThermalState::CriticalShutdown => {
                if temp_dc <= c.warn_exit_dc {
                    McuThermalState::Nominal
                } else if temp_dc <= c.hot_exit_dc {
                    McuThermalState::WarmThrottle
                } else if temp_dc <= c.crit_exit_dc {
                    McuThermalState::HotThrottle
                } else {
                    McuThermalState::CriticalShutdown
                }
            }
        }
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer combining [`McuFramePacer`] (separate
/// `active_compute` and `wait` `AVG / P50 / P90 / P99 / MAX`, strictly omitting `min`) and
/// [`McuThermalGuard`].
pub fn write_pacer_thermal_json<const WINDOW: usize>(
    pacer: &McuFramePacer<WINDOW>,
    thermal: &McuThermalGuard,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let pcfg = pacer.config();
    let active = pacer.active_stats();
    let wait = pacer.wait_stats();
    let tcfg = thermal.config();
    let pol = thermal.policy();

    w.bytes(b"{\"pacer\":{\"target_period_us\":")?;
    w.u32(pcfg.target_period_us)?;
    w.bytes(b",\"jitter_us\":")?;
    w.u32(pcfg.jitter_us)?;
    w.bytes(b",\"frames\":")?;
    w.u32(pacer.frames())?;
    w.bytes(b",\"missed_vsyncs\":")?;
    w.u32(pacer.missed_vsyncs())?;
    w.bytes(b",\"missed_vsync_frames\":")?;
    w.u32(pacer.missed_vsync_frames())?;
    w.bytes(b",\"consecutive_misses\":")?;
    w.u32(pacer.consecutive_misses())?;
    w.bytes(b",\"max_consecutive_misses\":")?;
    w.u32(pacer.max_consecutive_misses())?;
    w.bytes(b",\"overrun_frames\":")?;
    w.u32(pacer.overrun_frames())?;
    w.bytes(b",\"last_vsync_delta_us\":")?;
    w.u32(pacer.last_vsync_delta_us())?;
    w.bytes(b",\"max_vsync_delta_us\":")?;
    w.u32(pacer.max_vsync_delta_us())?;
    w.bytes(b",\"effective_floor_fps_milli\":")?;
    w.u32(floor_fps_milli(active.max_us))?;
    w.bytes(b",\"lifetime_floor_fps_milli\":")?;
    w.u32(floor_fps_milli(active.lifetime_max_us))?;
    w.bytes(b",\"active_compute\":")?;
    write_window_stats_json(&mut w, &active)?;
    w.bytes(b",\"wait\":")?;
    write_window_stats_json(&mut w, &wait)?;

    w.bytes(b"},\"thermal\":{\"state\":\"")?;
    w.bytes(thermal.state().as_str().as_bytes())?;
    w.bytes(b"\",\"temp_dc\":")?;
    w.i32(i32::from(thermal.last_temp_dc()))?;
    w.bytes(b",\"peak_temp_dc\":")?;
    if let Some(peak) = thermal.peak_temp_dc() {
        w.i32(i32::from(peak))?;
    } else {
        w.bytes(b"null")?;
    }
    w.bytes(b",\"samples\":")?;
    w.u32(thermal.samples())?;
    w.bytes(b",\"transitions\":")?;
    w.u32(thermal.transitions())?;
    w.bytes(b",\"throttle_entries\":")?;
    w.u32(thermal.throttle_entries())?;
    w.bytes(b",\"critical_trips\":")?;
    w.u32(thermal.critical_trips())?;
    w.bytes(b",\"policy\":{\"preview_stride\":")?;
    w.u32(u32::from(pol.preview_stride))?;
    w.bytes(b",\"allow_overlays\":")?;
    w.bool_lit(pol.allow_overlays)?;
    w.bytes(b",\"detect_stride\":")?;
    w.u32(u32::from(pol.detect_stride))?;
    w.bytes(b",\"halt_capture\":")?;
    w.bool_lit(pol.halt_capture)?;
    w.bytes(b"},\"thresholds_dc\":{\"warn_enter\":")?;
    w.i32(i32::from(tcfg.warn_enter_dc))?;
    w.bytes(b",\"warn_exit\":")?;
    w.i32(i32::from(tcfg.warn_exit_dc))?;
    w.bytes(b",\"hot_enter\":")?;
    w.i32(i32::from(tcfg.hot_enter_dc))?;
    w.bytes(b",\"hot_exit\":")?;
    w.i32(i32::from(tcfg.hot_exit_dc))?;
    w.bytes(b",\"crit_enter\":")?;
    w.i32(i32::from(tcfg.crit_enter_dc))?;
    w.bytes(b",\"crit_exit\":")?;
    w.i32(i32::from(tcfg.crit_exit_dc))?;
    w.bytes(b",\"debounce\":")?;
    w.u32(u32::from(tcfg.debounce_samples))?;
    w.bytes(b"}}}")?;
    Ok(w.len())
}
