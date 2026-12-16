//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` motion-blur-capped anti-flicker 50/60 Hz
//! auto-exposure & analog-gain controller ([`McuExposurePacer`]).
//!
//! Computes damped pure-32-bit EV adjustments, holds steady inside `deadband_luma` to prevent
//! brightness hunting, pulls down EV immediately on highlight clipping (`clipped_permille >
//! highlight_clip_permille`), snaps shutter exposure to 50 Hz (`10,000 us`) or 60 Hz (`8,333 us`)
//! half-cycle multiples while absorbing residual EV cleanly in Q8.8 analog gain (`256 = 1.0x`),
//! and caps shutter duration at `blur_cap_us` whenever `motion_active` is asserted.

use super::web_frame::{ByteWriter, WebFrameError};

/// Unit Q8.8 analog gain (`1.0x`).
pub const GAIN_Q8_UNIT: u16 = 256;
/// 50 Hz AC lighting half-cycle period in microseconds (`10,000 us` = 100 Hz flicker period).
pub const FLICKER_PERIOD_50HZ_US: u32 = 10_000;
/// 60 Hz AC lighting half-cycle period in microseconds (`8,333 us` = 120 Hz flicker period).
pub const FLICKER_PERIOD_60HZ_US: u32 = 8_333;

/// Mains lighting anti-banding snap mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AntiFlickerMode {
    Off = 0,
    Hz50 = 1,
    #[default]
    Hz60 = 2,
}

impl AntiFlickerMode {
    /// Returns the half-cycle banding period in microseconds (`0` when [`Self::Off`]).
    #[inline]
    pub const fn period_us(self) -> u32 {
        match self {
            Self::Off => 0,
            Self::Hz50 => FLICKER_PERIOD_50HZ_US,
            Self::Hz60 => FLICKER_PERIOD_60HZ_US,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Hz50 => "hz50",
            Self::Hz60 => "hz60",
        }
    }
}

/// Operating mode for [`McuExposurePacer`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ExposureMode {
    #[default]
    Auto = 0,
    ManualLock = 1,
}

impl ExposureMode {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::ManualLock => "manual_lock",
        }
    }
}

/// Pure-integer configuration for [`McuExposurePacer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureConfig {
    /// Target scene mean luma (`0..=255`, typically `110..=135`).
    pub target_luma: u8,
    /// Half-width deadband around `target_luma` inside which EV holds steady.
    pub deadband_luma: u8,
    /// Maximum shutter duration in microseconds permitted when `motion_active == true`.
    pub blur_cap_us: u32,
    /// Minimum hardware shutter duration in microseconds (`>= 1`).
    pub floor_exposure_us: u32,
    /// Maximum hardware shutter duration in microseconds (`>= floor_exposure_us`).
    pub ceiling_exposure_us: u32,
    /// Maximum hardware analog gain in Q8.8 fixed-point (`256 = 1.0x`, `2048 = 8.0x`).
    pub ceiling_gain_q8: u16,
    /// Maximum per-step EV adjustment in permille (e.g., `250` = `±25.0%` per frame).
    pub max_step_permille: u16,
    /// Highlight-clipped pixel fraction in permille above which EV is immediately pulled down.
    pub highlight_clip_permille: u16,
    /// Mains anti-banding mode (`Off`, `Hz50`, `Hz60`).
    pub anti_flicker: AntiFlickerMode,
}

impl Default for ExposureConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ExposureConfig {
    /// Creates a crisp fiducial-friendly default exposure configuration (`const fn`):
    /// `target=120 ± 8`, `blur_cap=4_000 us`, `floor=200 us`, `ceiling=25_000 us`,
    /// `ceiling_gain=8.0x (2048)`, `max_step=250 pm`, `highlight_clip=30 pm`, `Hz60`.
    pub const fn new() -> Self {
        Self {
            target_luma: 120,
            deadband_luma: 8,
            blur_cap_us: 4_000,
            floor_exposure_us: 200,
            ceiling_exposure_us: 25_000,
            ceiling_gain_q8: 2_048,
            max_step_permille: 250,
            highlight_clip_permille: 30,
            anti_flicker: AntiFlickerMode::Hz60,
        }
    }
}

/// Sensor shutter & analog-gain command emitted by [`McuExposurePacer::step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ExposureCommand {
    /// Commanded sensor shutter duration in microseconds.
    pub exposure_us: u32,
    /// Commanded analog gain in Q8.8 fixed-point (`256 = 1.0x`).
    pub gain_q8: u16,
    /// `true` if mean luma is inside `deadband_luma` (or mode is [`ExposureMode::ManualLock`])
    /// and no highlight pull-down occurred.
    pub settled: bool,
    /// `true` if `exposure_us` was snapped to an integer multiple of the 50/60 Hz flicker period.
    pub flicker_snapped: bool,
    /// `true` if `motion_active` capped `exposure_us` at `blur_cap_us` and shifted EV to gain.
    pub blur_capped: bool,
    /// `true` if `clipped_permille > highlight_clip_permille` forced an immediate EV pull-down.
    pub highlight_pulled: bool,
}

/// Zero-alloc `#![no_std]` pure-integer motion-blur-capped anti-flicker AE/gain controller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuExposurePacer {
    cfg: ExposureConfig,
    mode: ExposureMode,
    exposure_us: u32,
    gain_q8: u16,
    steps: u32,
    last_luma: u8,
    last_clipped_permille: u16,
    last_cmd: ExposureCommand,
    highlight_pulls: u32,
    blur_cap_steps: u32,
}

impl Default for McuExposurePacer {
    fn default() -> Self {
        Self::new(ExposureConfig::new(), 8_333, GAIN_Q8_UNIT)
    }
}

impl McuExposurePacer {
    /// Creates an exposure pacer initialized at `(initial_exposure_us, initial_gain_q8)`
    /// (`const fn` for `static` or stack placement).
    pub const fn new(cfg: ExposureConfig, initial_exposure_us: u32, initial_gain_q8: u16) -> Self {
        let floor_exp = if cfg.floor_exposure_us == 0 {
            1
        } else {
            cfg.floor_exposure_us
        };
        let ceil_exp = if cfg.ceiling_exposure_us < floor_exp {
            floor_exp
        } else {
            cfg.ceiling_exposure_us
        };
        let ceil_gain = if cfg.ceiling_gain_q8 < GAIN_Q8_UNIT {
            GAIN_Q8_UNIT
        } else {
            cfg.ceiling_gain_q8
        };
        let exp = clamp_u32(initial_exposure_us, floor_exp, ceil_exp);
        let gain = clamp_u16(initial_gain_q8, GAIN_Q8_UNIT, ceil_gain);
        Self {
            cfg,
            mode: ExposureMode::Auto,
            exposure_us: exp,
            gain_q8: gain,
            steps: 0,
            last_luma: 0,
            last_clipped_permille: 0,
            last_cmd: ExposureCommand {
                exposure_us: exp,
                gain_q8: gain,
                settled: false,
                flicker_snapped: false,
                blur_capped: false,
                highlight_pulled: false,
            },
            highlight_pulls: 0,
            blur_cap_steps: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> ExposureConfig {
        self.cfg
    }

    #[inline]
    pub const fn mode(&self) -> ExposureMode {
        self.mode
    }

    /// Switches between [`ExposureMode::Auto`] and [`ExposureMode::ManualLock`].
    #[inline]
    pub fn set_mode(&mut self, mode: ExposureMode) {
        self.mode = mode;
    }

    /// Locks manual exposure & gain immediately and switches mode to [`ExposureMode::ManualLock`].
    pub fn set_manual(&mut self, exposure_us: u32, gain_q8: u16) {
        let (floor_exp, ceil_exp, ceil_gain) = self.normalized_limits();
        self.exposure_us = clamp_u32(exposure_us, floor_exp, ceil_exp);
        self.gain_q8 = clamp_u16(gain_q8, GAIN_Q8_UNIT, ceil_gain);
        self.mode = ExposureMode::ManualLock;
        self.last_cmd = ExposureCommand {
            exposure_us: self.exposure_us,
            gain_q8: self.gain_q8,
            settled: true,
            flicker_snapped: false,
            blur_capped: false,
            highlight_pulled: false,
        };
    }

    /// Updates configuration limits (e.g., hot-switching 50/60 Hz anti-flicker or blur cap).
    pub fn set_config(&mut self, cfg: ExposureConfig) {
        self.cfg = cfg;
        let (floor_exp, ceil_exp, ceil_gain) = self.normalized_limits();
        self.exposure_us = clamp_u32(self.exposure_us, floor_exp, ceil_exp);
        self.gain_q8 = clamp_u16(self.gain_q8, GAIN_Q8_UNIT, ceil_gain);
    }

    /// Advances the exposure & gain controller by one frame measurement (`mean_luma`,
    /// `clipped_permille`, `motion_active`) using pure 32-bit fixed-point arithmetic.
    pub fn step(
        &mut self,
        mean_luma: u8,
        clipped_permille: u16,
        motion_active: bool,
    ) -> ExposureCommand {
        self.steps = self.steps.saturating_add(1);
        self.last_luma = mean_luma;
        self.last_clipped_permille = clipped_permille;

        if self.mode == ExposureMode::ManualLock {
            let cmd = ExposureCommand {
                exposure_us: self.exposure_us,
                gain_q8: self.gain_q8,
                settled: true,
                flicker_snapped: false,
                blur_capped: false,
                highlight_pulled: false,
            };
            self.last_cmd = cmd;
            return cmd;
        }

        let (floor_exp, ceil_exp, ceil_gain) = self.normalized_limits();
        let blur_cap = clamp_u32(self.cfg.blur_cap_us, floor_exp, ceil_exp);
        let active_exp_cap = if motion_active { blur_cap } else { ceil_exp };
        let max_step = clamp_u16(self.cfg.max_step_permille, 1, 500);

        let cur_ev_us = effective_ev_us(self.exposure_us, self.gain_q8).max(floor_exp);

        // 1. Highlight clip protection has top priority to protect white tag borders.
        if clipped_permille > self.cfg.highlight_clip_permille {
            let excess = clipped_permille.saturating_sub(self.cfg.highlight_clip_permille);
            let min_pull = clamp_u16(max_step / 2, 50, max_step);
            let pull_pm = clamp_u16(excess, min_pull, max_step);
            let scale_pm = 1000u32.saturating_sub(u32::from(pull_pm));
            let next_ev = scale_permille_u32(cur_ev_us, scale_pm);
            let (exp, gain, snapped, capped) = self.split_ev(
                next_ev,
                floor_exp,
                active_exp_cap,
                ceil_exp,
                ceil_gain,
                motion_active,
            );
            self.exposure_us = exp;
            self.gain_q8 = gain;
            self.highlight_pulls = self.highlight_pulls.saturating_add(1);
            if capped {
                self.blur_cap_steps = self.blur_cap_steps.saturating_add(1);
            }
            let cmd = ExposureCommand {
                exposure_us: exp,
                gain_q8: gain,
                settled: false,
                flicker_snapped: snapped,
                blur_capped: capped,
                highlight_pulled: true,
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 2. Deadband hold (zero hunting). If motion just started while exposure > blur_cap,
        //    re-split at constant EV so shutter immediately clamps to blur_cap_us.
        if mean_luma.abs_diff(self.cfg.target_luma) <= self.cfg.deadband_luma {
            if motion_active && self.exposure_us > active_exp_cap {
                let (exp, gain, snapped, capped) = self.split_ev(
                    cur_ev_us,
                    floor_exp,
                    active_exp_cap,
                    ceil_exp,
                    ceil_gain,
                    motion_active,
                );
                self.exposure_us = exp;
                self.gain_q8 = gain;
                if capped {
                    self.blur_cap_steps = self.blur_cap_steps.saturating_add(1);
                }
                let cmd = ExposureCommand {
                    exposure_us: exp,
                    gain_q8: gain,
                    settled: true,
                    flicker_snapped: snapped,
                    blur_capped: capped,
                    highlight_pulled: false,
                };
                self.last_cmd = cmd;
                return cmd;
            }
            let period = self.cfg.anti_flicker.period_us();
            let snapped =
                period > 0 && self.exposure_us >= period && self.exposure_us.is_multiple_of(period);
            let capped = motion_active
                && cur_ev_us > active_exp_cap
                && active_exp_cap < ceil_exp
                && self.exposure_us <= active_exp_cap;
            if capped {
                self.blur_cap_steps = self.blur_cap_steps.saturating_add(1);
            }
            let cmd = ExposureCommand {
                exposure_us: self.exposure_us,
                gain_q8: self.gain_q8,
                settled: true,
                flicker_snapped: snapped,
                blur_capped: capped,
                highlight_pulled: false,
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 3. Damped proportional EV step toward target_luma.
        let luma_den = u32::from(mean_luma.max(1));
        let desired_pm = permille_u32_capped(u32::from(self.cfg.target_luma), luma_den);
        let scale_pm: u32 = if desired_pm > 1000 {
            let half_delta = (u32::from(desired_pm - 1000) + 1) >> 1;
            let step_pm = clamp_u32(half_delta, 10, u32::from(max_step));
            1000 + step_pm
        } else {
            let half_delta = (u32::from(1000 - desired_pm) + 1) >> 1;
            let step_pm = clamp_u32(half_delta, 10, u32::from(max_step));
            1000u32.saturating_sub(step_pm)
        };

        let mut next_ev = scale_permille_u32(cur_ev_us, scale_pm);
        if scale_pm > 1000 && next_ev <= cur_ev_us {
            next_ev = cur_ev_us.saturating_add(1);
        } else if scale_pm < 1000 && next_ev >= cur_ev_us {
            next_ev = cur_ev_us.saturating_sub(1);
        }

        let (exp, gain, snapped, capped) = self.split_ev(
            next_ev,
            floor_exp,
            active_exp_cap,
            ceil_exp,
            ceil_gain,
            motion_active,
        );
        self.exposure_us = exp;
        self.gain_q8 = gain;
        if capped {
            self.blur_cap_steps = self.blur_cap_steps.saturating_add(1);
        }

        let cmd = ExposureCommand {
            exposure_us: exp,
            gain_q8: gain,
            settled: false,
            flicker_snapped: snapped,
            blur_capped: capped,
            highlight_pulled: false,
        };
        self.last_cmd = cmd;
        cmd
    }

    #[inline]
    pub const fn exposure_us(&self) -> u32 {
        self.exposure_us
    }

    #[inline]
    pub const fn gain_q8(&self) -> u16 {
        self.gain_q8
    }

    #[inline]
    pub const fn effective_ev_us(&self) -> u32 {
        effective_ev_us(self.exposure_us, self.gain_q8)
    }

    #[inline]
    pub const fn steps(&self) -> u32 {
        self.steps
    }

    #[inline]
    pub const fn last_luma(&self) -> u8 {
        self.last_luma
    }

    #[inline]
    pub const fn last_clipped_permille(&self) -> u16 {
        self.last_clipped_permille
    }

    #[inline]
    pub const fn last_command(&self) -> ExposureCommand {
        self.last_cmd
    }

    #[inline]
    pub const fn highlight_pulls(&self) -> u32 {
        self.highlight_pulls
    }

    #[inline]
    pub const fn blur_cap_steps(&self) -> u32 {
        self.blur_cap_steps
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_exposure_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_exposure_json(self, out)
    }

    #[inline]
    const fn normalized_limits(&self) -> (u32, u32, u16) {
        let floor_exp = if self.cfg.floor_exposure_us == 0 {
            1
        } else {
            self.cfg.floor_exposure_us
        };
        let ceil_exp = if self.cfg.ceiling_exposure_us < floor_exp {
            floor_exp
        } else {
            self.cfg.ceiling_exposure_us
        };
        let ceil_gain = if self.cfg.ceiling_gain_q8 < GAIN_Q8_UNIT {
            GAIN_Q8_UNIT
        } else {
            self.cfg.ceiling_gain_q8
        };
        (floor_exp, ceil_exp, ceil_gain)
    }

    fn split_ev(
        &self,
        desired_ev_us: u32,
        floor_exp: u32,
        active_exp_cap: u32,
        ceil_exp: u32,
        ceil_gain: u16,
        motion_active: bool,
    ) -> (u32, u16, bool, bool) {
        let max_ev_us = effective_ev_us(active_exp_cap, ceil_gain);
        let ev_us = clamp_u32(desired_ev_us, floor_exp, max_ev_us);
        let raw_exp = clamp_u32(ev_us, floor_exp, active_exp_cap);
        let blur_capped = motion_active && ev_us > active_exp_cap && active_exp_cap < ceil_exp;

        let period = self.cfg.anti_flicker.period_us();
        let (exposure_us, flicker_snapped) = if period > 0 && raw_exp >= period {
            let snapped = (raw_exp / period) * period;
            if snapped >= floor_exp {
                (snapped, true)
            } else {
                (raw_exp, false)
            }
        } else {
            (raw_exp, false)
        };

        let raw_gain = ratio_q8_u32(ev_us, exposure_us);
        let gain_q8 = clamp_u16(
            if raw_gain > u16::MAX as u32 {
                u16::MAX
            } else {
                raw_gain as u16
            },
            GAIN_Q8_UNIT,
            ceil_gain,
        );
        (exposure_us, gain_q8, flicker_snapped, blur_capped)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuExposurePacer`] (strictly omitting any
/// `min` keys).
pub fn write_exposure_json(
    pacer: &McuExposurePacer,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let cfg = pacer.config();
    let cmd = pacer.last_command();

    w.bytes(b"{\"mode\":\"")?;
    w.bytes(pacer.mode().as_str().as_bytes())?;
    w.bytes(b"\",\"anti_flicker\":\"")?;
    w.bytes(cfg.anti_flicker.as_str().as_bytes())?;
    w.bytes(b"\",\"steps\":")?;
    w.u32(pacer.steps())?;
    w.bytes(b",\"exposure_us\":")?;
    w.u32(pacer.exposure_us())?;
    w.bytes(b",\"gain_q8\":")?;
    w.u32(u32::from(pacer.gain_q8()))?;
    w.bytes(b",\"effective_ev_us\":")?;
    w.u32(pacer.effective_ev_us())?;
    w.bytes(b",\"last_luma\":")?;
    w.u32(u32::from(pacer.last_luma()))?;
    w.bytes(b",\"last_clipped_permille\":")?;
    w.u32(u32::from(pacer.last_clipped_permille()))?;
    w.bytes(b",\"settled\":")?;
    w.bool_lit(cmd.settled)?;
    w.bytes(b",\"flicker_snapped\":")?;
    w.bool_lit(cmd.flicker_snapped)?;
    w.bytes(b",\"blur_capped\":")?;
    w.bool_lit(cmd.blur_capped)?;
    w.bytes(b",\"highlight_pulled\":")?;
    w.bool_lit(cmd.highlight_pulled)?;
    w.bytes(b",\"highlight_pulls\":")?;
    w.u32(pacer.highlight_pulls())?;
    w.bytes(b",\"blur_cap_steps\":")?;
    w.u32(pacer.blur_cap_steps())?;
    w.bytes(b",\"target_luma\":")?;
    w.u32(u32::from(cfg.target_luma))?;
    w.bytes(b",\"deadband_luma\":")?;
    w.u32(u32::from(cfg.deadband_luma))?;
    w.bytes(b",\"blur_cap_us\":")?;
    w.u32(cfg.blur_cap_us)?;
    w.bytes(b",\"floor_exposure_us\":")?;
    w.u32(cfg.floor_exposure_us)?;
    w.bytes(b",\"ceiling_exposure_us\":")?;
    w.u32(cfg.ceiling_exposure_us)?;
    w.bytes(b",\"ceiling_gain_q8\":")?;
    w.u32(u32::from(cfg.ceiling_gain_q8))?;
    w.bytes(b",\"max_step_permille\":")?;
    w.u32(u32::from(cfg.max_step_permille))?;
    w.bytes(b",\"highlight_clip_permille\":")?;
    w.u32(u32::from(cfg.highlight_clip_permille))?;
    w.byte(b'}')?;
    Ok(w.len())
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

#[inline]
const fn effective_ev_us(exposure_us: u32, gain_q8: u16) -> u32 {
    let g = gain_q8 as u32;
    let q = exposure_us >> 8;
    let r = exposure_us & 0xFF;
    q.saturating_mul(g).saturating_add((r * g + 128) >> 8)
}

#[inline]
const fn scale_permille_u32(val: u32, permille: u32) -> u32 {
    if val <= (u32::MAX / 2000) && permille <= 2000 {
        (val * permille + 500) / 1000
    } else {
        (val / 1000).saturating_mul(permille)
    }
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
const fn ratio_q8_u32(num: u32, den: u32) -> u32 {
    if den == 0 {
        return GAIN_Q8_UNIT as u32;
    }
    if num <= (u32::MAX / 256) {
        match (num * 256).saturating_add(den >> 1).checked_div(den) {
            Some(v) => v,
            None => GAIN_Q8_UNIT as u32,
        }
    } else {
        let q = num / den;
        let r = num % den;
        let rem = if r <= (u32::MAX / 256) {
            match (r * 256).saturating_add(den >> 1).checked_div(den) {
                Some(v) => v,
                None => 0,
            }
        } else {
            let d = den >> 8;
            match ((r >> 8) * 256).checked_div(d) {
                Some(v) => v,
                None => 0,
            }
        };
        q.saturating_mul(256).saturating_add(rem)
    }
}
