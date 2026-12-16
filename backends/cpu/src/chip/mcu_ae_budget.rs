//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! FPS-preserving budget-capped auto-exposure controller ([`McuBudgetCappedAeController`]).
//!
//! Solves the high-FPS embedded camera problem where naive AE raises exposure above one sensor
//! period and cuts frame rate in half:
//! - Strictly enforces `exposure_us <= frame_period_us.saturating_sub(vblank_guard_us)`.
//! - Allocates brightness along a strict three-stage SNR ladder: exposure up to `exposure_cap_us`,
//!   then sensor `gain_q8` up to `gain_ceiling_q8`, and only then `disp_boost_q8` up to
//!   `disp_boost_ceiling_q8` (unwinding in exact reverse order when scenes brighten).
//! - Supports optional 50 Hz (`10_000 us`) and 60 Hz (`8_333 us`) anti-flicker banding snapping
//!   whenever exposure exceeds one half-cycle, compensating the snap residual into `gain_q8`
//!   without hunting or exceeding `exposure_cap_us`.
//! - Uses a damped hysteresis deadband around `target_luma`, highlight-clipping backoff when
//!   `bright_permille > clip_limit_permille`, double-buffered [`RollingLogLinearHist`] stats
//!   (`AVG / P50 / P90 / P99 / MAX` + `lifetime_max`, strictly omitting `min`) for `abs_luma_err`
//!   and `exposure_us`, and compact zero-`core::fmt` JSON via [`write_ae_budget_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::mcu_exposure_pacer::AntiFlickerMode;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` at `base_shift=0`).
pub const DEFAULT_AE_BUDGET_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_AE_BUDGET_WINDOW: u32 = 120;
/// Unity Q8 fixed-point factor (`1.0x` = `256`).
pub const AE_UNITY_Q8: u16 = 256;
/// 50 Hz mains half-cycle period in microseconds (`10_000 us`).
pub const BANDING_50HZ_HALF_CYCLE_US: u32 = 10_000;
/// 60 Hz mains half-cycle period in microseconds (`8_333 us`).
pub const BANDING_60HZ_HALF_CYCLE_US: u32 = 8_333;

/// Non-latching operating state of [`McuBudgetCappedAeController`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AeBudgetState {
    #[default]
    Locked = 0,
    Converging = 1,
    GainLimited = 2,
    DisplayBoosted = 3,
    ClipBackoff = 4,
    SaturatedDark = 5,
}

impl AeBudgetState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Converging => "converging",
            Self::GainLimited => "gain_limited",
            Self::DisplayBoosted => "display_boosted",
            Self::ClipBackoff => "clip_backoff",
            Self::SaturatedDark => "saturated_dark",
        }
    }
}

/// Configuration for [`McuBudgetCappedAeController`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AeBudgetConfig {
    /// Target sensor frame period in microseconds (e.g. `16_667` for 60 Hz, `22_727` for 44 Hz).
    pub frame_period_us: u32,
    /// Vertical blanking guard subtracted from `frame_period_us` to form `exposure_cap_us`.
    pub vblank_guard_us: u32,
    /// Lower exposure bound in microseconds (`>= 1`, default `100 us`).
    pub exposure_floor_us: u32,
    /// Initial starting exposure in microseconds (clamped into `[exposure_floor_us, cap]`).
    pub initial_exposure_us: u32,
    /// Lower sensor gain bound in Q8 (`256` = `1.0x`).
    pub gain_floor_q8: u16,
    /// Upper sensor gain ceiling in Q8 (e.g. `4_096` = `16.0x`).
    pub gain_ceiling_q8: u16,
    /// Upper display/digital boost ceiling in Q8 (`256` disables boost; default `1_024` = `4.0x`).
    pub disp_boost_ceiling_q8: u16,
    /// Desired frame mean luma (`0..=255`, default `128`).
    pub target_luma: u8,
    /// Symmetric deadband around `target_luma` where controller holds steady (`8`).
    pub deadband_luma: u8,
    /// Highlight-clipping threshold in permille (`0` disables clip backoff; default `50` = `5%`).
    pub clip_limit_permille: u16,
    /// Proportional damping right-shift (`0..=4`, default `2` => `1/4` of error per frame).
    pub damping_shift: u8,
    /// Maximum per-frame multiplicative step delta in Q8 (`1..=192`, default `96` = `37.5%`).
    pub max_step_q8: u16,
    /// Anti-flicker banding snapping mode (`Off | Hz50 | Hz60`).
    pub anti_flicker: AntiFlickerMode,
    /// Rolling histogram window length in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0`).
    pub base_shift: u8,
}

impl Default for AeBudgetConfig {
    fn default() -> Self {
        Self::new(16_667, 1_000)
    }
}

impl AeBudgetConfig {
    /// Creates an FPS-preserving AE configuration for `frame_period_us` and `vblank_guard_us`.
    pub const fn new(frame_period_us: u32, vblank_guard_us: u32) -> Self {
        let cap = frame_period_us.saturating_sub(vblank_guard_us);
        let init_exp = if cap > 4_000 { 4_000 } else { cap };
        Self {
            frame_period_us,
            vblank_guard_us,
            exposure_floor_us: 100,
            initial_exposure_us: init_exp,
            gain_floor_q8: AE_UNITY_Q8,
            gain_ceiling_q8: 4_096,
            disp_boost_ceiling_q8: 1_024,
            target_luma: 128,
            deadband_luma: 8,
            clip_limit_permille: 50,
            damping_shift: 2,
            max_step_q8: 96,
            anti_flicker: AntiFlickerMode::Off,
            window_samples: DEFAULT_AE_BUDGET_WINDOW,
            base_shift: 0,
        }
    }

    /// Strict upper exposure cap preserving full sensor frame rate.
    #[inline]
    pub const fn exposure_cap_us(&self) -> u32 {
        let cap = self.frame_period_us.saturating_sub(self.vblank_guard_us);
        if cap == 0 { 1 } else { cap }
    }
}

/// Per-frame metering input fed to [`McuBudgetCappedAeController::step`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AeMeterSample {
    /// Measured frame mean luminance (`0..=255`).
    pub mean_luma: u8,
    /// Fraction of saturated/clipped highlight pixels in permille (`0..=1000`).
    pub bright_permille: u16,
}

/// Closed-loop sensor & display command returned by [`McuBudgetCappedAeController::step`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AeBudgetCommand {
    /// Final commanded sensor exposure in microseconds (strictly `<= exposure_cap_us`).
    pub exposure_us: u32,
    /// Final commanded sensor gain in Q8 (`256` = `1.0x`).
    pub gain_q8: u16,
    /// Final commanded post-capture display boost in Q8 (`256` = `1.0x`).
    pub disp_boost_q8: u16,
    /// Effective exposure cap (`frame_period_us.saturating_sub(vblank_guard_us)`).
    pub exposure_cap_us: u32,
    /// Absolute luminance error `|mean_luma - target_luma|`.
    pub abs_luma_err: u8,
    /// `true` when anti-flicker banding snapping quantized `exposure_us`.
    pub banding_snapped: bool,
    /// `true` when highlight clipping triggered backoff on this frame.
    pub clip_backoff: bool,
    /// Non-latching operating state classification.
    pub state: AeBudgetState,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AeBudgetDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl AeBudgetDistStats {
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

/// Complete point-in-time snapshot of [`McuBudgetCappedAeController`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AeBudgetSnapshot {
    pub state: AeBudgetState,
    pub anti_flicker: AntiFlickerMode,
    pub frame_period_us: u32,
    pub exposure_cap_us: u32,
    pub target_luma: u8,
    pub last_mean_luma: u8,
    pub last_bright_permille: u16,
    pub frames_stepped: u32,
    pub windows_completed: u32,
    pub locked_frames: u32,
    pub cap_hits: u32,
    pub clip_backoffs: u32,
    pub banding_snaps: u32,
    pub command: AeBudgetCommand,
    pub abs_luma_err: AeBudgetDistStats,
    pub exposure_us: AeBudgetDistStats,
}

impl AeBudgetSnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_ae_budget_json(self, out)
    }
}

/// Pure 32-bit exact rounded `val * scale_q8 / 256` with zero 64-bit math.
#[inline]
pub const fn mul_q8_round_u32(val: u32, scale_q8: u32) -> u32 {
    let hi = (val >> 8).saturating_mul(scale_q8);
    let lo = ((val & 0xFF) * scale_q8 + 128) >> 8;
    hi.saturating_add(lo)
}

/// Pure 32-bit exact rounded Q8 ratio `(num * 256) / den` with zero 64-bit division.
#[inline]
pub const fn ratio_q8_u32(num: u32, den: u32) -> u32 {
    if den == 0 {
        return AE_UNITY_Q8 as u32;
    }
    let q = num / den;
    let r = num % den;
    let hi = q.saturating_mul(256);
    let frac = if r <= (u32::MAX / 256) {
        (r * 256 + (den / 2)) / den
    } else {
        let d_s = den >> 8;
        match ((r >> 8) * 256).checked_div(d_s) {
            Some(v) => v,
            None => 0,
        }
    };
    hi.saturating_add(frac)
}

/// Zero-alloc `#![no_std]` pure-32-bit FPS-preserving budget-capped AE controller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuBudgetCappedAeController<const OCTAVES: usize = DEFAULT_AE_BUDGET_OCTAVES> {
    cfg: AeBudgetConfig,
    raw_exposure_us: u32,
    raw_gain_q8: u16,
    disp_boost_q8: u16,
    last_mean_luma: u8,
    last_bright_permille: u16,
    last_command: AeBudgetCommand,
    frames_stepped: u32,
    locked_frames: u32,
    cap_hits: u32,
    clip_backoffs: u32,
    banding_snaps: u32,
    luma_err_hist: RollingLogLinearHist<OCTAVES>,
    exposure_hist: RollingLogLinearHist<OCTAVES>,
}

impl Default for McuBudgetCappedAeController<DEFAULT_AE_BUDGET_OCTAVES> {
    fn default() -> Self {
        Self::new(AeBudgetConfig::default())
    }
}

impl<const OCTAVES: usize> McuBudgetCappedAeController<OCTAVES> {
    /// Creates a new budget-capped AE controller with sanitized `cfg`.
    pub const fn new(cfg: AeBudgetConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let cap = cfg.exposure_cap_us();
        let floor = clamp_floor(cfg.exposure_floor_us, cap);
        let init_exp = clamp_u32(cfg.initial_exposure_us, floor, cap);
        let cmd = AeBudgetCommand {
            exposure_us: init_exp,
            gain_q8: cfg.gain_floor_q8,
            disp_boost_q8: AE_UNITY_Q8,
            exposure_cap_us: cap,
            abs_luma_err: 0,
            banding_snapped: false,
            clip_backoff: false,
            state: AeBudgetState::Locked,
        };
        Self {
            luma_err_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            exposure_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            cfg,
            raw_exposure_us: init_exp,
            raw_gain_q8: cfg.gain_floor_q8,
            disp_boost_q8: AE_UNITY_Q8,
            last_mean_luma: cfg.target_luma,
            last_bright_permille: 0,
            last_command: cmd,
            frames_stepped: 0,
            locked_frames: 0,
            cap_hits: 0,
            clip_backoffs: 0,
            banding_snaps: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &AeBudgetConfig {
        &self.cfg
    }

    /// Updates frame period, guard, target luma, or anti-flicker mode live (immediately clamping
    /// active exposure into the new cap).
    pub fn set_config(&mut self, cfg: AeBudgetConfig) {
        self.cfg = sanitize_config(cfg);
        let cap = self.cfg.exposure_cap_us();
        let floor = clamp_floor(self.cfg.exposure_floor_us, cap);
        self.raw_exposure_us = clamp_u32(self.raw_exposure_us, floor, cap);
        self.raw_gain_q8 = clamp_u16(
            self.raw_gain_q8,
            self.cfg.gain_floor_q8,
            self.cfg.gain_ceiling_q8,
        );
        self.disp_boost_q8 = clamp_u16(
            self.disp_boost_q8,
            AE_UNITY_Q8,
            self.cfg.disp_boost_ceiling_q8,
        );
    }

    #[inline]
    pub const fn last_command(&self) -> AeBudgetCommand {
        self.last_command
    }

    /// Executes one closed-loop AE update for `sample` and returns the FPS-preserving
    /// [`AeBudgetCommand`].
    pub fn step(&mut self, sample: AeMeterSample) -> AeBudgetCommand {
        let cap = self.cfg.exposure_cap_us();
        let floor = clamp_floor(self.cfg.exposure_floor_us, cap);
        let bright_pm = if sample.bright_permille > 1_000 {
            1_000
        } else {
            sample.bright_permille
        };
        let abs_luma_err = sample.mean_luma.abs_diff(self.cfg.target_luma);
        let clip_backoff =
            self.cfg.clip_limit_permille > 0 && bright_pm > self.cfg.clip_limit_permille;

        let scale_q8 = if clip_backoff {
            let excess = u32::from(bright_pm - self.cfg.clip_limit_permille);
            let drop = clamp_u32((excess * 128) / 1_000, 16, u32::from(self.cfg.max_step_q8));
            256u32.saturating_sub(drop)
        } else if abs_luma_err <= self.cfg.deadband_luma {
            256
        } else {
            let denom = if sample.mean_luma == 0 {
                1
            } else {
                u32::from(sample.mean_luma)
            };
            let raw_q8 = clamp_u32((u32::from(self.cfg.target_luma) * 256) / denom, 64, 1_024);
            let max_step = u32::from(self.cfg.max_step_q8);
            if raw_q8 > 256 {
                let d = (raw_q8 - 256) >> self.cfg.damping_shift;
                256 + clamp_u32(if d == 0 { 1 } else { d }, 1, max_step)
            } else {
                let d = (256 - raw_q8) >> self.cfg.damping_shift;
                256 - clamp_u32(if d == 0 { 1 } else { d }, 1, max_step)
            }
        };

        if scale_q8 > 256 {
            self.apply_scale_up(scale_q8, cap);
        } else if scale_q8 < 256 {
            self.apply_scale_down(scale_q8, floor);
        }

        // Apply optional 50/60 Hz anti-flicker banding snapping without violating `cap`.
        let half_cycle = self.cfg.anti_flicker.period_us();
        let (out_exp, out_gain, banding_snapped) =
            if half_cycle > 0 && self.raw_exposure_us >= half_cycle {
                let snapped = (self.raw_exposure_us / half_cycle) * half_cycle;
                let snapped_clamped = clamp_u32(snapped, floor, cap);
                let comp_q8 = ratio_q8_u32(self.raw_exposure_us, snapped_clamped);
                let comp_gain = mul_q8_round_u32(u32::from(self.raw_gain_q8), comp_q8);
                let clamped_gain = clamp_u16(
                    if comp_gain > u32::from(u16::MAX) {
                        u16::MAX
                    } else {
                        comp_gain as u16
                    },
                    self.cfg.gain_floor_q8,
                    self.cfg.gain_ceiling_q8,
                );
                (snapped_clamped, clamped_gain, true)
            } else {
                (self.raw_exposure_us, self.raw_gain_q8, false)
            };

        let at_dark_ceiling = self.raw_exposure_us >= cap
            && self.raw_gain_q8 >= self.cfg.gain_ceiling_q8
            && self.disp_boost_q8 >= self.cfg.disp_boost_ceiling_q8
            && sample.mean_luma < self.cfg.target_luma.saturating_sub(self.cfg.deadband_luma);

        let state = if clip_backoff {
            AeBudgetState::ClipBackoff
        } else if at_dark_ceiling {
            AeBudgetState::SaturatedDark
        } else if self.disp_boost_q8 > AE_UNITY_Q8 {
            AeBudgetState::DisplayBoosted
        } else if self.raw_exposure_us >= cap && self.raw_gain_q8 > self.cfg.gain_floor_q8 {
            AeBudgetState::GainLimited
        } else if abs_luma_err <= self.cfg.deadband_luma {
            AeBudgetState::Locked
        } else {
            AeBudgetState::Converging
        };

        self.frames_stepped = self.frames_stepped.saturating_add(1);
        self.last_mean_luma = sample.mean_luma;
        self.last_bright_permille = bright_pm;
        if matches!(state, AeBudgetState::Locked) {
            self.locked_frames = self.locked_frames.saturating_add(1);
        }
        if self.raw_exposure_us >= cap {
            self.cap_hits = self.cap_hits.saturating_add(1);
        }
        if clip_backoff {
            self.clip_backoffs = self.clip_backoffs.saturating_add(1);
        }
        if banding_snapped {
            self.banding_snaps = self.banding_snaps.saturating_add(1);
        }

        let _ = self.luma_err_hist.record(u32::from(abs_luma_err));
        let _ = self.exposure_hist.record(out_exp);

        let cmd = AeBudgetCommand {
            exposure_us: out_exp,
            gain_q8: out_gain,
            disp_boost_q8: self.disp_boost_q8,
            exposure_cap_us: cap,
            abs_luma_err,
            banding_snapped,
            clip_backoff,
            state,
        };
        self.last_command = cmd;
        cmd
    }

    fn apply_scale_up(&mut self, scale_q8: u32, cap: u32) {
        let mut rem_q8 = scale_q8;

        // Stage 1: exposure up to `cap`.
        if self.raw_exposure_us < cap {
            let scaled = mul_q8_round_u32(self.raw_exposure_us, rem_q8);
            let desired = if scaled <= self.raw_exposure_us {
                self.raw_exposure_us.saturating_add(1)
            } else {
                scaled
            };
            if desired <= cap {
                self.raw_exposure_us = desired;
                return;
            }
            rem_q8 = ratio_q8_u32(desired, cap);
            self.raw_exposure_us = cap;
        }

        // Stage 2: sensor gain up to `gain_ceiling_q8`.
        let g_ceil = u32::from(self.cfg.gain_ceiling_q8);
        if rem_q8 > 256 && u32::from(self.raw_gain_q8) < g_ceil {
            let cur_g = u32::from(self.raw_gain_q8);
            let scaled = mul_q8_round_u32(cur_g, rem_q8);
            let desired = if scaled <= cur_g { cur_g + 1 } else { scaled };
            if desired <= g_ceil {
                self.raw_gain_q8 = desired as u16;
                return;
            }
            rem_q8 = ratio_q8_u32(desired, g_ceil);
            self.raw_gain_q8 = self.cfg.gain_ceiling_q8;
        }

        // Stage 3: display/digital boost up to `disp_boost_ceiling_q8`.
        let b_ceil = u32::from(self.cfg.disp_boost_ceiling_q8);
        if rem_q8 > 256 && u32::from(self.disp_boost_q8) < b_ceil {
            let cur_b = u32::from(self.disp_boost_q8);
            let scaled = mul_q8_round_u32(cur_b, rem_q8);
            let desired = if scaled <= cur_b { cur_b + 1 } else { scaled };
            self.disp_boost_q8 = if desired > b_ceil {
                self.cfg.disp_boost_ceiling_q8
            } else {
                desired as u16
            };
        }
    }

    fn apply_scale_down(&mut self, scale_q8: u32, floor: u32) {
        let mut rem_q8 = scale_q8;

        // Unwind Stage 3 first: display boost back to 1.0x (256).
        if self.disp_boost_q8 > AE_UNITY_Q8 {
            let cur_b = u32::from(self.disp_boost_q8);
            let scaled = mul_q8_round_u32(cur_b, rem_q8);
            let desired = if scaled >= cur_b {
                cur_b.saturating_sub(1)
            } else {
                scaled
            };
            if desired >= u32::from(AE_UNITY_Q8) {
                self.disp_boost_q8 = desired as u16;
                return;
            }
            rem_q8 = ratio_q8_u32(
                if desired == 0 { 1 } else { desired },
                u32::from(AE_UNITY_Q8),
            );
            self.disp_boost_q8 = AE_UNITY_Q8;
        }

        // Unwind Stage 2 next: sensor gain back to `gain_floor_q8`.
        let g_floor = u32::from(self.cfg.gain_floor_q8);
        if rem_q8 < 256 && u32::from(self.raw_gain_q8) > g_floor {
            let cur_g = u32::from(self.raw_gain_q8);
            let scaled = mul_q8_round_u32(cur_g, rem_q8);
            let desired = if scaled >= cur_g {
                cur_g.saturating_sub(1)
            } else {
                scaled
            };
            if desired >= g_floor {
                self.raw_gain_q8 = desired as u16;
                return;
            }
            rem_q8 = ratio_q8_u32(if desired == 0 { 1 } else { desired }, g_floor);
            self.raw_gain_q8 = self.cfg.gain_floor_q8;
        }

        // Unwind Stage 1 last: exposure back to `floor`.
        if rem_q8 < 256 && self.raw_exposure_us > floor {
            let scaled = mul_q8_round_u32(self.raw_exposure_us, rem_q8);
            let desired = if scaled >= self.raw_exposure_us {
                self.raw_exposure_us.saturating_sub(1)
            } else {
                scaled
            };
            self.raw_exposure_us = if desired < floor { floor } else { desired };
        }
    }

    /// Returns a point-in-time [`AeBudgetSnapshot`].
    pub fn snapshot(&self) -> AeBudgetSnapshot {
        AeBudgetSnapshot {
            state: self.last_command.state,
            anti_flicker: self.cfg.anti_flicker,
            frame_period_us: self.cfg.frame_period_us,
            exposure_cap_us: self.cfg.exposure_cap_us(),
            target_luma: self.cfg.target_luma,
            last_mean_luma: self.last_mean_luma,
            last_bright_permille: self.last_bright_permille,
            frames_stepped: self.frames_stepped,
            windows_completed: self.exposure_hist.windows_completed(),
            locked_frames: self.locked_frames,
            cap_hits: self.cap_hits,
            clip_backoffs: self.clip_backoffs,
            banding_snaps: self.banding_snaps,
            command: self.last_command,
            abs_luma_err: AeBudgetDistStats::from_rolling(&self.luma_err_hist),
            exposure_us: AeBudgetDistStats::from_rolling(&self.exposure_hist),
        }
    }

    /// Resets exposure, gain, display boost, counters, and histograms while preserving config.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_ae_budget_json(&snap, out)
    }
}

const fn sanitize_config(mut cfg: AeBudgetConfig) -> AeBudgetConfig {
    if cfg.frame_period_us == 0 {
        cfg.frame_period_us = 16_667;
    }
    if cfg.exposure_floor_us == 0 {
        cfg.exposure_floor_us = 1;
    }
    if cfg.gain_floor_q8 < AE_UNITY_Q8 {
        cfg.gain_floor_q8 = AE_UNITY_Q8;
    }
    if cfg.gain_ceiling_q8 < cfg.gain_floor_q8 {
        cfg.gain_ceiling_q8 = cfg.gain_floor_q8;
    }
    if cfg.disp_boost_ceiling_q8 < AE_UNITY_Q8 {
        cfg.disp_boost_ceiling_q8 = AE_UNITY_Q8;
    }
    if cfg.damping_shift > 4 {
        cfg.damping_shift = 4;
    }
    if cfg.max_step_q8 == 0 {
        cfg.max_step_q8 = 1;
    } else if cfg.max_step_q8 > 192 {
        cfg.max_step_q8 = 192;
    }
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

#[inline]
const fn clamp_floor(floor: u32, cap: u32) -> u32 {
    if floor > cap { cap } else { floor }
}

#[inline]
const fn clamp_u32(v: u32, lo: u32, hi: u32) -> u32 {
    if v < lo {
        lo
    } else if v > hi {
        hi
    } else {
        v
    }
}

#[inline]
const fn clamp_u16(v: u16, lo: u16, hi: u16) -> u16 {
    if v < lo {
        lo
    } else if v > hi {
        hi
    } else {
        v
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_dist(w: &mut ByteWriter<'_>, d: &AeBudgetDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", d.samples)?;
    kv_u32(w, b",\"avg\":", d.avg)?;
    kv_u32(w, b",\"p50\":", d.p50)?;
    kv_u32(w, b",\"p90\":", d.p90)?;
    kv_u32(w, b",\"p99\":", d.p99)?;
    kv_u32(w, b",\"max\":", d.max)?;
    kv_u32(w, b",\"lifetime_max\":", d.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`AeBudgetSnapshot`] (strictly omitting any `min` keys).
pub fn write_ae_budget_json(
    snap: &AeBudgetSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"state\":\"")?;
    w.bytes(snap.state.as_str().as_bytes())?;
    w.bytes(b"\",\"anti_flicker\":\"")?;
    w.bytes(snap.anti_flicker.as_str().as_bytes())?;
    let top_fields: [(&[u8], u32); 11] = [
        (b"\",\"frame_period_us\":", snap.frame_period_us),
        (b",\"exposure_cap_us\":", snap.exposure_cap_us),
        (b",\"target_luma\":", u32::from(snap.target_luma)),
        (b",\"last_mean_luma\":", u32::from(snap.last_mean_luma)),
        (
            b",\"last_bright_permille\":",
            u32::from(snap.last_bright_permille),
        ),
        (b",\"frames_stepped\":", snap.frames_stepped),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"locked_frames\":", snap.locked_frames),
        (b",\"cap_hits\":", snap.cap_hits),
        (b",\"clip_backoffs\":", snap.clip_backoffs),
        (b",\"banding_snaps\":", snap.banding_snaps),
    ];
    for (k, v) in top_fields {
        kv_u32(w, k, v)?;
    }

    let c = snap.command;
    kv_u32(w, b",\"command\":{\"exposure_us\":", c.exposure_us)?;
    kv_u32(w, b",\"gain_q8\":", u32::from(c.gain_q8))?;
    kv_u32(w, b",\"disp_boost_q8\":", u32::from(c.disp_boost_q8))?;
    kv_u32(w, b",\"abs_luma_err\":", u32::from(c.abs_luma_err))?;
    w.bytes(b",\"banding_snapped\":")?;
    w.bool_lit(c.banding_snapped)?;
    w.bytes(b",\"clip_backoff\":")?;
    w.bool_lit(c.clip_backoff)?;
    w.bytes(b"},\"abs_luma_err\":")?;
    write_dist(w, &snap.abs_luma_err)?;
    w.bytes(b",\"exposure_us\":")?;
    write_dist(w, &snap.exposure_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
