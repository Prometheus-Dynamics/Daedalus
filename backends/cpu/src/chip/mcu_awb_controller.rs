//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` pure-integer Gray-World & highlight/chroma-
//! safe Q8.8 HW-ISP auto white-balance controller ([`McuAwbGainController`]).
//!
//! Computes damped Q8.8 RGB channel gains `[r_gain_q8, g_gain_q8, b_gain_q8]` (`0x0100 = 1.0x`,
//! hardware ceiling `0x0FFF`) normalized to `g_gain_q8 = 256`, holds steady in low light
//! (`mean_luma < dark_luma_floor`) or saturated single-color scenes (`chroma_guard_permille`),
//! supports fixed presets (`Daylight`, `Tungsten`, `Fluorescent`) and `Locked` mode, and
//! estimates correlated color temperature `cct_kelvin_est` (`2700..=7500 K`) in pure 32-bit
//! integer arithmetic.

use super::web_frame::{ByteWriter, WebFrameError};

/// Unit Q8.8 HW-ISP channel gain (`1.0x`).
pub const AWB_GAIN_Q8_UNIT: u16 = 0x0100;
/// Maximum 12-bit Q8.8 HW-ISP gain register value (`4095 = 15.996x`).
pub const AWB_GAIN_Q8_HW_CEILING: u16 = 0x0FFF;
/// Lower bound of integer CCT estimate in Kelvin (`2700 K`).
pub const AWB_CCT_FLOOR_KELVIN: u16 = 2_700;
/// Upper bound of integer CCT estimate in Kelvin (`7500 K`).
pub const AWB_CCT_CEILING_KELVIN: u16 = 7_500;

/// Preset `[R, G, B]` Q8.8 gains for neutral daylight (~5500 K).
pub const AWB_PRESET_DAYLIGHT_Q8: [u16; 3] = [332, AWB_GAIN_Q8_UNIT, 308];
/// Preset `[R, G, B]` Q8.8 gains for warm tungsten (~2800 K).
pub const AWB_PRESET_TUNGSTEN_Q8: [u16; 3] = [224, AWB_GAIN_Q8_UNIT, 480];
/// Preset `[R, G, B]` Q8.8 gains for cool-white fluorescent (~4500 K).
pub const AWB_PRESET_FLUORESCENT_Q8: [u16; 3] = [320, AWB_GAIN_Q8_UNIT, 370];

/// Operating mode for [`McuAwbGainController`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum AwbMode {
    #[default]
    Auto = 0,
    Locked = 1,
    Daylight = 2,
    Tungsten = 3,
    Fluorescent = 4,
}

impl AwbMode {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Locked => "locked",
            Self::Daylight => "daylight",
            Self::Tungsten => "tungsten",
            Self::Fluorescent => "fluorescent",
        }
    }
}

/// Pure-integer configuration for [`McuAwbGainController`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AwbConfig {
    /// Minimum allowed Q8.8 channel gain (`1..=AWB_GAIN_Q8_HW_CEILING`).
    pub floor_gain_q8: u16,
    /// Maximum allowed Q8.8 channel gain (`floor_gain_q8..=AWB_GAIN_Q8_HW_CEILING`).
    pub ceiling_gain_q8: u16,
    /// Half-width deadband in Q8.8 units inside which gains hold without hunting.
    pub deadband_q8: u16,
    /// Maximum Q8.8 gain slew per frame.
    pub max_step_q8: u16,
    /// Single-color chroma dominance threshold `(hi - lo) * 1000 / hi` above which AWB holds.
    pub chroma_guard_permille: u16,
    /// Scene mean luma below which AWB holds gains steady (`held_dark = true`).
    pub dark_luma_floor: u8,
}

impl Default for AwbConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl AwbConfig {
    /// Creates a balanced indoor/outdoor default AWB configuration (`const fn`).
    pub const fn new() -> Self {
        Self {
            floor_gain_q8: 160,
            ceiling_gain_q8: 768,
            deadband_q8: 6,
            max_step_q8: 16,
            chroma_guard_permille: 650,
            dark_luma_floor: 24,
        }
    }
}

/// HW-ISP Q8.8 white-balance gain command emitted by [`McuAwbGainController::step_rgb_means`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct AwbCommand {
    /// Commanded `[r_gain_q8, g_gain_q8, b_gain_q8]` (`0x0100 = 1.0x`, `<= 0x0FFF`).
    pub gains_q8: [u16; 3],
    /// `true` if gains are within `deadband_q8` of target (or in `Locked`/preset mode).
    pub settled: bool,
    /// `true` if gains were held because `mean_luma < dark_luma_floor`.
    pub held_dark: bool,
    /// `true` if either target gain hit `[floor_gain_q8..=ceiling_gain_q8]` or `0x0FFF`.
    pub clamped: bool,
    /// Pure-integer correlated color temperature estimate (`2700..=7500 K`).
    pub cct_kelvin_est: u16,
}

/// Zero-alloc `#![no_std]` pure-integer Gray-World Q8.8 HW-ISP white-balance controller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuAwbGainController {
    cfg: AwbConfig,
    mode: AwbMode,
    gains_q8: [u16; 3],
    steps: u32,
    dark_holds: u32,
    chroma_holds: u32,
    clamp_steps: u32,
    last_rgb: [u8; 3],
    last_luma: u8,
    last_held_chroma: bool,
    last_cmd: AwbCommand,
}

impl Default for McuAwbGainController {
    fn default() -> Self {
        Self::new(AwbConfig::new())
    }
}

impl McuAwbGainController {
    /// Creates an AWB controller starting at unity gains `[256, 256, 256]` (`const fn`).
    pub const fn new(cfg: AwbConfig) -> Self {
        let gains = [AWB_GAIN_Q8_UNIT; 3];
        let cct = estimate_cct_kelvin(gains[0], gains[2]);
        Self {
            cfg,
            mode: AwbMode::Auto,
            gains_q8: gains,
            steps: 0,
            dark_holds: 0,
            chroma_holds: 0,
            clamp_steps: 0,
            last_rgb: [0; 3],
            last_luma: 0,
            last_held_chroma: false,
            last_cmd: AwbCommand {
                gains_q8: gains,
                settled: false,
                held_dark: false,
                clamped: false,
                cct_kelvin_est: cct,
            },
        }
    }

    #[inline]
    pub const fn config(&self) -> AwbConfig {
        self.cfg
    }

    #[inline]
    pub const fn mode(&self) -> AwbMode {
        self.mode
    }

    /// Switches AWB mode. Preset modes (`Daylight`, `Tungsten`, `Fluorescent`) immediately load
    /// their normalized Q8.8 preset gains clamped to hardware limits.
    pub fn set_mode(&mut self, mode: AwbMode) {
        self.mode = mode;
        let (floor_q8, ceil_q8) = self.normalized_bounds();
        match mode {
            AwbMode::Daylight => {
                self.gains_q8 = clamp_rgb_gains(AWB_PRESET_DAYLIGHT_Q8, floor_q8, ceil_q8);
            }
            AwbMode::Tungsten => {
                self.gains_q8 = clamp_rgb_gains(AWB_PRESET_TUNGSTEN_Q8, floor_q8, ceil_q8);
            }
            AwbMode::Fluorescent => {
                self.gains_q8 = clamp_rgb_gains(AWB_PRESET_FLUORESCENT_Q8, floor_q8, ceil_q8);
            }
            AwbMode::Auto | AwbMode::Locked => {}
        }
        self.last_cmd.gains_q8 = self.gains_q8;
        self.last_cmd.cct_kelvin_est = estimate_cct_kelvin(self.gains_q8[0], self.gains_q8[2]);
    }

    /// Locks manual `[r_gain_q8, g_gain_q8, b_gain_q8]` (clamped to `[floor..=ceiling]` and
    /// `<= 0x0FFF`) and switches mode to [`AwbMode::Locked`].
    pub fn set_locked_gains(&mut self, gains_q8: [u16; 3]) {
        let (floor_q8, ceil_q8) = self.normalized_bounds();
        self.gains_q8 = clamp_rgb_gains(gains_q8, floor_q8, ceil_q8);
        self.mode = AwbMode::Locked;
        self.last_held_chroma = false;
        self.last_cmd = AwbCommand {
            gains_q8: self.gains_q8,
            settled: true,
            held_dark: false,
            clamped: false,
            cct_kelvin_est: estimate_cct_kelvin(self.gains_q8[0], self.gains_q8[2]),
        };
    }

    /// Advances the AWB controller by one frame of RGB channel means and mean luma (`0..=255`).
    ///
    /// Pure 32-bit integer arithmetic (zero float, zero `div64`, zero allocation).
    pub fn step_rgb_means(
        &mut self,
        mean_r: u8,
        mean_g: u8,
        mean_b: u8,
        mean_luma: u8,
    ) -> AwbCommand {
        self.steps = self.steps.saturating_add(1);
        self.last_rgb = [mean_r, mean_g, mean_b];
        self.last_luma = mean_luma;
        self.last_held_chroma = false;

        let (floor_q8, ceil_q8) = self.normalized_bounds();

        // Non-Auto modes return fixed/preset gains directly.
        if self.mode != AwbMode::Auto {
            let cmd = AwbCommand {
                gains_q8: self.gains_q8,
                settled: true,
                held_dark: false,
                clamped: false,
                cct_kelvin_est: estimate_cct_kelvin(self.gains_q8[0], self.gains_q8[2]),
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 1. Dark scene guard: hold gains steady when scene lacks reliable color signal.
        if mean_luma < self.cfg.dark_luma_floor || mean_g == 0 {
            self.dark_holds = self.dark_holds.saturating_add(1);
            let cmd = AwbCommand {
                gains_q8: self.gains_q8,
                settled: true,
                held_dark: true,
                clamped: false,
                cct_kelvin_est: estimate_cct_kelvin(self.gains_q8[0], self.gains_q8[2]),
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 2. Single-color chroma guard: prevent saturated colored surfaces from poisoning AWB.
        let hi = max_u8(max_u8(mean_r, mean_g), mean_b);
        let lo = min_u8(min_u8(mean_r, mean_g), mean_b);
        let chroma_pm = permille_u32_capped(u32::from(hi - lo), u32::from(hi));
        if self.cfg.chroma_guard_permille > 0 && chroma_pm > self.cfg.chroma_guard_permille {
            self.chroma_holds = self.chroma_holds.saturating_add(1);
            self.last_held_chroma = true;
            let cmd = AwbCommand {
                gains_q8: self.gains_q8,
                settled: true,
                held_dark: false,
                clamped: false,
                cct_kelvin_est: estimate_cct_kelvin(self.gains_q8[0], self.gains_q8[2]),
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 3. Gray-World target gains normalized to g_gain = 256 (0x0100 = 1.0x).
        let r_den = u32::from(mean_r.max(1));
        let b_den = u32::from(mean_b.max(1));
        let g_num = u32::from(mean_g) * u32::from(AWB_GAIN_Q8_UNIT);
        let raw_r = (g_num + (r_den >> 1)) / r_den;
        let raw_b = (g_num + (b_den >> 1)) / b_den;

        let floor_u32 = u32::from(floor_q8);
        let ceil_u32 = u32::from(ceil_q8);
        let clamped =
            raw_r < floor_u32 || raw_r > ceil_u32 || raw_b < floor_u32 || raw_b > ceil_u32;
        if clamped {
            self.clamp_steps = self.clamp_steps.saturating_add(1);
        }

        let target_r = clamp_u32(raw_r, floor_u32, ceil_u32) as u16;
        let target_b = clamp_u32(raw_b, floor_u32, ceil_u32) as u16;

        let cur_r = self.gains_q8[0];
        let cur_b = self.gains_q8[2];
        let dr = target_r.abs_diff(cur_r);
        let db = target_b.abs_diff(cur_b);

        // 4. Deadband hold (zero hunting).
        if dr <= self.cfg.deadband_q8 && db <= self.cfg.deadband_q8 {
            let cmd = AwbCommand {
                gains_q8: self.gains_q8,
                settled: true,
                held_dark: false,
                clamped,
                cct_kelvin_est: estimate_cct_kelvin(cur_r, cur_b),
            };
            self.last_cmd = cmd;
            return cmd;
        }

        // 5. Damped slew-rate-limited step toward Gray-World target.
        let max_step = self.cfg.max_step_q8.max(1);
        let next_r = slew_u16(cur_r, target_r, max_step);
        let next_b = slew_u16(cur_b, target_b, max_step);
        self.gains_q8 = [next_r, AWB_GAIN_Q8_UNIT, next_b];

        let cmd = AwbCommand {
            gains_q8: self.gains_q8,
            settled: false,
            held_dark: false,
            clamped,
            cct_kelvin_est: estimate_cct_kelvin(next_r, next_b),
        };
        self.last_cmd = cmd;
        cmd
    }

    #[inline]
    pub const fn gains_q8(&self) -> [u16; 3] {
        self.gains_q8
    }

    #[inline]
    pub const fn steps(&self) -> u32 {
        self.steps
    }

    #[inline]
    pub const fn dark_holds(&self) -> u32 {
        self.dark_holds
    }

    #[inline]
    pub const fn chroma_holds(&self) -> u32 {
        self.chroma_holds
    }

    #[inline]
    pub const fn clamp_steps(&self) -> u32 {
        self.clamp_steps
    }

    #[inline]
    pub const fn last_rgb(&self) -> [u8; 3] {
        self.last_rgb
    }

    #[inline]
    pub const fn last_luma(&self) -> u8 {
        self.last_luma
    }

    #[inline]
    pub const fn last_held_chroma(&self) -> bool {
        self.last_held_chroma
    }

    #[inline]
    pub const fn last_command(&self) -> AwbCommand {
        self.last_cmd
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_awb_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_awb_json(self, out)
    }

    #[inline]
    const fn normalized_bounds(&self) -> (u16, u16) {
        let floor = clamp_u16(self.cfg.floor_gain_q8, 1, AWB_GAIN_Q8_HW_CEILING);
        let ceil = clamp_u16(self.cfg.ceiling_gain_q8, floor, AWB_GAIN_Q8_HW_CEILING);
        (floor, ceil)
    }
}

/// Pure-32-bit correlated color temperature estimator (`2700..=7500 K`) from normalized Q8.8
/// `(r_gain_q8, b_gain_q8)` gains.
#[inline]
pub const fn estimate_cct_kelvin(r_gain_q8: u16, b_gain_q8: u16) -> u16 {
    let b = if b_gain_q8 == 0 { 1 } else { b_gain_q8 as u32 };
    let rb_q8 = ((r_gain_q8 as u32) * 256 + (b >> 1)) / b;
    if rb_q8 <= 115 {
        AWB_CCT_FLOOR_KELVIN
    } else if rb_q8 <= 256 {
        (2_700 + ((rb_q8 - 115) * 2_500 + 70) / 141) as u16
    } else if rb_q8 < 440 {
        (5_200 + ((rb_q8 - 256) * 2_300 + 92) / 184) as u16
    } else {
        AWB_CCT_CEILING_KELVIN
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuAwbGainController`] (strictly omitting
/// any `min` keys).
pub fn write_awb_json(
    controller: &McuAwbGainController,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let cfg = controller.config();
    let cmd = controller.last_command();
    let rgb = controller.last_rgb();

    w.bytes(b"{\"mode\":\"")?;
    w.bytes(controller.mode().as_str().as_bytes())?;
    w.bytes(b"\",\"steps\":")?;
    w.u32(controller.steps())?;
    w.bytes(b",\"gains_q8\":[")?;
    w.u32(u32::from(cmd.gains_q8[0]))?;
    w.byte(b',')?;
    w.u32(u32::from(cmd.gains_q8[1]))?;
    w.byte(b',')?;
    w.u32(u32::from(cmd.gains_q8[2]))?;
    w.bytes(b"],\"settled\":")?;
    w.bool_lit(cmd.settled)?;
    w.bytes(b",\"held_dark\":")?;
    w.bool_lit(cmd.held_dark)?;
    w.bytes(b",\"held_chroma\":")?;
    w.bool_lit(controller.last_held_chroma())?;
    w.bytes(b",\"clamped\":")?;
    w.bool_lit(cmd.clamped)?;
    w.bytes(b",\"cct_kelvin_est\":")?;
    w.u32(u32::from(cmd.cct_kelvin_est))?;
    w.bytes(b",\"dark_holds\":")?;
    w.u32(controller.dark_holds())?;
    w.bytes(b",\"chroma_holds\":")?;
    w.u32(controller.chroma_holds())?;
    w.bytes(b",\"clamp_steps\":")?;
    w.u32(controller.clamp_steps())?;
    w.bytes(b",\"last_rgb\":[")?;
    w.u32(u32::from(rgb[0]))?;
    w.byte(b',')?;
    w.u32(u32::from(rgb[1]))?;
    w.byte(b',')?;
    w.u32(u32::from(rgb[2]))?;
    w.bytes(b"],\"last_luma\":")?;
    w.u32(u32::from(controller.last_luma()))?;
    w.bytes(b",\"floor_gain_q8\":")?;
    w.u32(u32::from(cfg.floor_gain_q8))?;
    w.bytes(b",\"ceiling_gain_q8\":")?;
    w.u32(u32::from(cfg.ceiling_gain_q8))?;
    w.bytes(b",\"deadband_q8\":")?;
    w.u32(u32::from(cfg.deadband_q8))?;
    w.bytes(b",\"max_step_q8\":")?;
    w.u32(u32::from(cfg.max_step_q8))?;
    w.bytes(b",\"chroma_guard_permille\":")?;
    w.u32(u32::from(cfg.chroma_guard_permille))?;
    w.bytes(b",\"dark_luma_floor\":")?;
    w.u32(u32::from(cfg.dark_luma_floor))?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn slew_u16(cur: u16, target: u16, max_step: u16) -> u16 {
    if target > cur {
        let diff = target - cur;
        let step = clamp_u16((diff + 1) >> 1, 1, max_step);
        cur.saturating_add(if step > diff { diff } else { step })
    } else if target < cur {
        let diff = cur - target;
        let step = clamp_u16((diff + 1) >> 1, 1, max_step);
        cur.saturating_sub(if step > diff { diff } else { step })
    } else {
        cur
    }
}

#[inline]
const fn clamp_rgb_gains(gains: [u16; 3], floor: u16, ceil: u16) -> [u16; 3] {
    [
        clamp_u16(gains[0], floor, ceil),
        clamp_u16(gains[1], floor, ceil),
        clamp_u16(gains[2], floor, ceil),
    ]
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
const fn max_u8(a: u8, b: u8) -> u8 {
    if a >= b { a } else { b }
}

#[inline]
const fn min_u8(a: u8, b: u8) -> u8 {
    if a <= b { a } else { b }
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
