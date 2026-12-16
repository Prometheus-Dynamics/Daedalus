//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! hysteresis sensor-mode governor ([`McuSensorModeGovernor`]).
//!
//! Selects the highest-FPS [`SensorModeProfile`] (ordered fastest-to-safest, up to `MAX_MODES`)
//! that keeps full-loop `MAX` latency, exposure time, and die/sensor temperature strictly inside
//! budget without oscillation:
//! - Steps down to the next safer mode after `downshift_breaches` consecutive breach windows
//!   (`loop_max_us > max_budget_us`, `exposure_us > max_exposure_us`, or
//!   `temp_c_x10 > thermal_stepdown_c_x10`).
//! - Steps back up to a faster mode only after `upshift_clean_windows` consecutive clean windows
//!   that satisfy headroom margins against the target faster mode
//!   (`loop_max_us <= target.max_budget_us * upshift_headroom_permille / 1000`,
//!   `exposure_us <= target.max_exposure_us * upshift_headroom_permille / 1000`, and
//!   `temp_c_x10 <= thermal_recover_c_x10`).
//! - Never shuts down or permanently disables sensing: stays on the safest mode under sustained
//!   load and recovers automatically once headroom returns.
//! - Exports compact zero-`core::fmt` JSON via [`write_sensor_mode_gov_json`] (strictly omitting
//!   any `min` keys).

use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of sensor mode profiles registered in [`McuSensorModeGovernor`].
pub const DEFAULT_SENSOR_MODE_CAP: usize = 6;
/// Fixed ASCII tag byte length for each [`SensorModeProfile`].
pub const SENSOR_MODE_TAG_LEN: usize = 8;
/// Default consecutive breach windows required to step down (`2`).
pub const DEFAULT_DOWNSHIFT_BREACHES: u16 = 2;
/// Default consecutive clean headroom windows required to step back up (`8`).
pub const DEFAULT_UPSHIFT_CLEAN_WINDOWS: u16 = 8;
/// Default headroom margin in permille required against target faster mode (`800` = `80.0%`).
pub const DEFAULT_UPSHIFT_HEADROOM_PERMILLE: u16 = 800;
/// Default temperature threshold triggering thermal step-down (`75.0 C`).
pub const DEFAULT_THERMAL_STEPDOWN_C_X10: i16 = 750;
/// Default temperature threshold permitting thermal recovery upshift (`68.0 C`).
pub const DEFAULT_THERMAL_RECOVER_C_X10: i16 = 680;
/// Sentinel indicating no temperature reading is available (`i16::MIN`).
pub const SENSOR_MODE_TEMP_NA: i16 = i16::MIN;

/// Error returned when registering or selecting a sensor mode profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum SensorModeError {
    /// Mode table is full (`MAX_MODES` reached).
    Full,
    /// Zero dimension, period, or budget in [`SensorModeProfile`].
    InvalidProfile,
    /// Requested mode index is out of range.
    InvalidIndex,
}

/// Cause of the most recent mode transition or active cap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ModeShiftReason {
    #[default]
    None = 0,
    BudgetBreach = 1,
    ExposureCap = 2,
    ThermalCap = 3,
    HeadroomRecovered = 4,
    Manual = 5,
}

impl ModeShiftReason {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::BudgetBreach => "budget_breach",
            Self::ExposureCap => "exposure_cap",
            Self::ThermalCap => "thermal_cap",
            Self::HeadroomRecovered => "headroom_recovered",
            Self::Manual => "manual",
        }
    }
}

/// Non-latching health classification of [`McuSensorModeGovernor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ModeGovernorHealth {
    #[default]
    Optimal = 0,
    SteppedDown = 1,
    ThermalCapped = 2,
    ExposureCapped = 3,
}

impl ModeGovernorHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Optimal => "optimal",
            Self::SteppedDown => "stepped_down",
            Self::ThermalCapped => "thermal_capped",
            Self::ExposureCapped => "exposure_capped",
        }
    }
}

/// Sanitizes up to 8 ASCII tag bytes into a NUL-padded JSON-safe tag.
pub const fn sanitize_mode_tag(src: &str) -> [u8; SENSOR_MODE_TAG_LEN] {
    let bytes = src.as_bytes();
    let mut out = [0u8; SENSOR_MODE_TAG_LEN];
    let mut i = 0;
    while i < bytes.len() && i < SENSOR_MODE_TAG_LEN {
        let b = bytes[i];
        out[i] = if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.' {
            b
        } else {
            b'_'
        };
        i += 1;
    }
    out
}

/// Static sensor operating mode profile ordered fastest-to-safest inside
/// [`McuSensorModeGovernor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SensorModeProfile {
    pub tag: [u8; SENSOR_MODE_TAG_LEN],
    pub width: u16,
    pub height: u16,
    pub nominal_period_us: u32,
    pub max_budget_us: u32,
    /// Maximum exposure time in microseconds allowed in this mode (`0` disables exposure check).
    pub max_exposure_us: u32,
}

impl SensorModeProfile {
    /// Creates a sensor mode profile with a sanitized 8-byte ASCII `tag`.
    pub const fn new(
        tag: &str,
        width: u16,
        height: u16,
        nominal_period_us: u32,
        max_budget_us: u32,
        max_exposure_us: u32,
    ) -> Self {
        Self {
            tag: sanitize_mode_tag(tag),
            width,
            height,
            nominal_period_us,
            max_budget_us,
            max_exposure_us,
        }
    }

    /// Rounded nominal FPS in tenths (`fps_x10`, pure 32-bit integer arithmetic).
    #[inline]
    pub const fn nominal_fps_x10(&self) -> u32 {
        match 10_000_000u32
            .saturating_add(self.nominal_period_us / 2)
            .checked_div(self.nominal_period_us)
        {
            Some(v) => v,
            None => 0,
        }
    }
}

/// Hysteresis thresholds for [`McuSensorModeGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModeGovernorConfig {
    /// Consecutive breach windows required before stepping down (`0` clamps to `1`).
    pub downshift_breaches: u16,
    /// Consecutive clean headroom windows required before stepping back up (`0` clamps to `1`).
    pub upshift_clean_windows: u16,
    /// Fraction of target faster mode's budget/exposure allowed for upshift (`1..=1000` permille).
    pub upshift_headroom_permille: u16,
    /// Die/sensor temperature (`>`) triggering thermal step-down (tenths of a degree C).
    pub thermal_stepdown_c_x10: i16,
    /// Die/sensor temperature (`<=`) permitting recovery upshift (tenths of a degree C).
    pub thermal_recover_c_x10: i16,
}

impl Default for ModeGovernorConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ModeGovernorConfig {
    pub const fn new() -> Self {
        Self {
            downshift_breaches: DEFAULT_DOWNSHIFT_BREACHES,
            upshift_clean_windows: DEFAULT_UPSHIFT_CLEAN_WINDOWS,
            upshift_headroom_permille: DEFAULT_UPSHIFT_HEADROOM_PERMILLE,
            thermal_stepdown_c_x10: DEFAULT_THERMAL_STEPDOWN_C_X10,
            thermal_recover_c_x10: DEFAULT_THERMAL_RECOVER_C_X10,
        }
    }
}

/// Per-window telemetry input fed to [`McuSensorModeGovernor::evaluate_window`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModeWindowSample {
    /// Full-loop `MAX` frame duration observed during the window (microseconds).
    pub loop_max_us: u32,
    /// Current sensor exposure time (microseconds).
    pub exposure_us: u32,
    /// Die/sensor temperature in tenths of a degree C, or [`SENSOR_MODE_TEMP_NA`].
    pub temp_c_x10: i16,
}

impl Default for ModeWindowSample {
    fn default() -> Self {
        Self {
            loop_max_us: 0,
            exposure_us: 0,
            temp_c_x10: SENSOR_MODE_TEMP_NA,
        }
    }
}

/// Immediate decision returned by [`McuSensorModeGovernor::evaluate_window`] or
/// [`McuSensorModeGovernor::force_mode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModeGovernorDecision {
    pub active_mode_idx: u8,
    pub active_tag: [u8; SENSOR_MODE_TAG_LEN],
    pub changed: bool,
    pub shift_reason: ModeShiftReason,
    pub health: ModeGovernorHealth,
    pub breach_streak: u16,
    pub clean_streak: u16,
}

/// Point-in-time snapshot of [`McuSensorModeGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorModeGovSnapshot {
    pub health: ModeGovernorHealth,
    pub mode_count: u8,
    pub active_mode_idx: u8,
    pub active_tag: [u8; SENSOR_MODE_TAG_LEN],
    pub active_width: u16,
    pub active_height: u16,
    pub active_nominal_period_us: u32,
    pub active_max_budget_us: u32,
    pub active_max_exposure_us: u32,
    pub windows_evaluated: u32,
    pub mode_transitions: u32,
    pub downshifts: u32,
    pub upshifts: u32,
    pub hold_windows: u32,
    pub breach_streak: u16,
    pub clean_streak: u16,
    pub last_shift_reason: ModeShiftReason,
    pub last_loop_max_us: u32,
    pub last_exposure_us: u32,
    pub last_temp_c_x10: i16,
    pub peak_loop_max_us: u32,
    pub peak_temp_c_x10: i16,
}

impl SensorModeGovSnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_sensor_mode_gov_json(self, out)
    }
}

/// Pure 32-bit exact floor `value * permille / 1000` with zero 64-bit division.
#[inline]
pub const fn permille_of_u32(value: u32, permille: u16) -> u32 {
    let p = permille as u32;
    let q = value / 1_000;
    let r = value % 1_000;
    q.saturating_mul(p).saturating_add((r * p) / 1_000)
}

/// Zero-alloc `#![no_std]` hysteresis controller choosing the highest-FPS sensor mode that
/// stays inside full-loop `MAX`, exposure, and thermal budgets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuSensorModeGovernor<const MAX_MODES: usize = DEFAULT_SENSOR_MODE_CAP> {
    cfg: ModeGovernorConfig,
    modes: [SensorModeProfile; MAX_MODES],
    mode_count: u8,
    active_idx: u8,
    cap_reason: ModeShiftReason,
    last_shift_reason: ModeShiftReason,
    windows_evaluated: u32,
    mode_transitions: u32,
    downshifts: u32,
    upshifts: u32,
    hold_windows: u32,
    breach_streak: u16,
    clean_streak: u16,
    last_loop_max_us: u32,
    last_exposure_us: u32,
    last_temp_c_x10: i16,
    peak_loop_max_us: u32,
    peak_temp_c_x10: i16,
}

impl Default for McuSensorModeGovernor<DEFAULT_SENSOR_MODE_CAP> {
    fn default() -> Self {
        Self::new(ModeGovernorConfig::default())
    }
}

impl<const MAX_MODES: usize> McuSensorModeGovernor<MAX_MODES> {
    /// Creates an empty governor with sanitized hysteresis thresholds.
    pub const fn new(cfg: ModeGovernorConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
            modes: [SensorModeProfile {
                tag: [0; SENSOR_MODE_TAG_LEN],
                width: 0,
                height: 0,
                nominal_period_us: 0,
                max_budget_us: 0,
                max_exposure_us: 0,
            }; MAX_MODES],
            mode_count: 0,
            active_idx: 0,
            cap_reason: ModeShiftReason::None,
            last_shift_reason: ModeShiftReason::None,
            windows_evaluated: 0,
            mode_transitions: 0,
            downshifts: 0,
            upshifts: 0,
            hold_windows: 0,
            breach_streak: 0,
            clean_streak: 0,
            last_loop_max_us: 0,
            last_exposure_us: 0,
            last_temp_c_x10: SENSOR_MODE_TEMP_NA,
            peak_loop_max_us: 0,
            peak_temp_c_x10: SENSOR_MODE_TEMP_NA,
        }
    }

    #[inline]
    pub const fn config(&self) -> &ModeGovernorConfig {
        &self.cfg
    }

    /// Updates hysteresis thresholds live without resetting mode table or counters.
    pub fn set_config(&mut self, cfg: ModeGovernorConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Appends a sensor mode profile (register fastest-to-safest) and returns its mode index.
    pub fn register_mode(&mut self, profile: SensorModeProfile) -> Result<u8, SensorModeError> {
        if profile.width == 0
            || profile.height == 0
            || profile.nominal_period_us == 0
            || profile.max_budget_us == 0
        {
            return Err(SensorModeError::InvalidProfile);
        }
        let idx = usize::from(self.mode_count);
        if idx >= MAX_MODES || idx >= usize::from(u8::MAX) {
            return Err(SensorModeError::Full);
        }
        self.modes[idx] = profile;
        self.mode_count = self.mode_count.saturating_add(1);
        Ok(idx as u8)
    }

    #[inline]
    pub const fn mode_count(&self) -> u8 {
        self.mode_count
    }

    #[inline]
    pub const fn active_mode_idx(&self) -> u8 {
        self.active_idx
    }

    #[inline]
    pub fn mode(&self, idx: u8) -> Option<&SensorModeProfile> {
        if idx < self.mode_count {
            Some(&self.modes[usize::from(idx)])
        } else {
            None
        }
    }

    #[inline]
    pub fn active_mode(&self) -> Option<&SensorModeProfile> {
        self.mode(self.active_idx)
    }

    /// Current non-latching health classification.
    #[inline]
    pub const fn health(&self) -> ModeGovernorHealth {
        if matches!(self.cap_reason, ModeShiftReason::ThermalCap) {
            ModeGovernorHealth::ThermalCapped
        } else if matches!(self.cap_reason, ModeShiftReason::ExposureCap) {
            ModeGovernorHealth::ExposureCapped
        } else if self.active_idx > 0 {
            ModeGovernorHealth::SteppedDown
        } else {
            ModeGovernorHealth::Optimal
        }
    }

    /// Manually selects a registered mode index, clearing breach/clean streaks.
    pub fn force_mode(&mut self, idx: u8) -> Result<ModeGovernorDecision, SensorModeError> {
        if idx >= self.mode_count {
            return Err(SensorModeError::InvalidIndex);
        }
        let changed = idx != self.active_idx;
        if changed {
            if idx > self.active_idx {
                self.downshifts = self.downshifts.saturating_add(1);
            } else {
                self.upshifts = self.upshifts.saturating_add(1);
            }
            self.active_idx = idx;
            self.mode_transitions = self.mode_transitions.saturating_add(1);
            self.last_shift_reason = ModeShiftReason::Manual;
            self.cap_reason = if idx > 0 {
                ModeShiftReason::Manual
            } else {
                ModeShiftReason::None
            };
        } else {
            self.last_shift_reason = ModeShiftReason::None;
        }
        self.breach_streak = 0;
        self.clean_streak = 0;
        Ok(self.decision(changed, self.last_shift_reason))
    }

    /// Evaluates one completed telemetry window and returns the resulting mode decision.
    pub fn evaluate_window(&mut self, sample: ModeWindowSample) -> ModeGovernorDecision {
        self.windows_evaluated = self.windows_evaluated.saturating_add(1);
        self.last_loop_max_us = sample.loop_max_us;
        self.last_exposure_us = sample.exposure_us;
        self.last_temp_c_x10 = sample.temp_c_x10;
        if sample.loop_max_us > self.peak_loop_max_us {
            self.peak_loop_max_us = sample.loop_max_us;
        }
        if sample.temp_c_x10 != SENSOR_MODE_TEMP_NA
            && (self.peak_temp_c_x10 == SENSOR_MODE_TEMP_NA
                || sample.temp_c_x10 > self.peak_temp_c_x10)
        {
            self.peak_temp_c_x10 = sample.temp_c_x10;
        }

        if self.mode_count == 0 {
            self.hold_windows = self.hold_windows.saturating_add(1);
            self.last_shift_reason = ModeShiftReason::None;
            return self.decision(false, ModeShiftReason::None);
        }

        let cur = self.modes[usize::from(self.active_idx)];
        let thermal_breach = sample.temp_c_x10 != SENSOR_MODE_TEMP_NA
            && sample.temp_c_x10 > self.cfg.thermal_stepdown_c_x10;
        let exposure_breach = cur.max_exposure_us > 0 && sample.exposure_us > cur.max_exposure_us;
        let budget_breach = sample.loop_max_us > cur.max_budget_us;

        if thermal_breach || exposure_breach || budget_breach {
            self.clean_streak = 0;
            self.breach_streak = self.breach_streak.saturating_add(1);
            let reason = if thermal_breach {
                ModeShiftReason::ThermalCap
            } else if exposure_breach {
                ModeShiftReason::ExposureCap
            } else {
                ModeShiftReason::BudgetBreach
            };
            if self.breach_streak >= self.cfg.downshift_breaches {
                self.cap_reason = reason;
                if self.active_idx.saturating_add(1) < self.mode_count {
                    self.active_idx = self.active_idx.saturating_add(1);
                    self.downshifts = self.downshifts.saturating_add(1);
                    self.mode_transitions = self.mode_transitions.saturating_add(1);
                    self.breach_streak = 0;
                    self.last_shift_reason = reason;
                    return self.decision(true, reason);
                }
            }
            self.hold_windows = self.hold_windows.saturating_add(1);
            self.last_shift_reason = ModeShiftReason::None;
            return self.decision(false, ModeShiftReason::None);
        }

        // Clean window on the active mode.
        self.breach_streak = 0;
        if self.active_idx == 0 {
            self.clean_streak = self.clean_streak.saturating_add(1);
            self.cap_reason = ModeShiftReason::None;
            self.hold_windows = self.hold_windows.saturating_add(1);
            self.last_shift_reason = ModeShiftReason::None;
            return self.decision(false, ModeShiftReason::None);
        }

        let target = self.modes[usize::from(self.active_idx - 1)];
        let target_budget_lim =
            permille_of_u32(target.max_budget_us, self.cfg.upshift_headroom_permille);
        let target_exp_lim = if target.max_exposure_us > 0 {
            permille_of_u32(target.max_exposure_us, self.cfg.upshift_headroom_permille)
        } else {
            u32::MAX
        };
        let thermal_ok = sample.temp_c_x10 == SENSOR_MODE_TEMP_NA
            || sample.temp_c_x10 <= self.cfg.thermal_recover_c_x10;
        let exposure_ok = sample.exposure_us <= target_exp_lim;
        let budget_ok = sample.loop_max_us <= target_budget_lim;

        if thermal_ok && exposure_ok && budget_ok {
            self.clean_streak = self.clean_streak.saturating_add(1);
            if self.clean_streak >= self.cfg.upshift_clean_windows {
                self.active_idx -= 1;
                self.upshifts = self.upshifts.saturating_add(1);
                self.mode_transitions = self.mode_transitions.saturating_add(1);
                self.clean_streak = 0;
                if self.active_idx == 0 {
                    self.cap_reason = ModeShiftReason::None;
                }
                self.last_shift_reason = ModeShiftReason::HeadroomRecovered;
                return self.decision(true, ModeShiftReason::HeadroomRecovered);
            }
        } else {
            self.clean_streak = 0;
            if !thermal_ok {
                self.cap_reason = ModeShiftReason::ThermalCap;
            } else if !exposure_ok {
                self.cap_reason = ModeShiftReason::ExposureCap;
            }
        }

        self.hold_windows = self.hold_windows.saturating_add(1);
        self.last_shift_reason = ModeShiftReason::None;
        self.decision(false, ModeShiftReason::None)
    }

    /// Returns a point-in-time [`SensorModeGovSnapshot`].
    pub fn snapshot(&self) -> SensorModeGovSnapshot {
        let cur = if self.active_idx < self.mode_count {
            self.modes[usize::from(self.active_idx)]
        } else {
            SensorModeProfile::default()
        };
        SensorModeGovSnapshot {
            health: self.health(),
            mode_count: self.mode_count,
            active_mode_idx: self.active_idx,
            active_tag: cur.tag,
            active_width: cur.width,
            active_height: cur.height,
            active_nominal_period_us: cur.nominal_period_us,
            active_max_budget_us: cur.max_budget_us,
            active_max_exposure_us: cur.max_exposure_us,
            windows_evaluated: self.windows_evaluated,
            mode_transitions: self.mode_transitions,
            downshifts: self.downshifts,
            upshifts: self.upshifts,
            hold_windows: self.hold_windows,
            breach_streak: self.breach_streak,
            clean_streak: self.clean_streak,
            last_shift_reason: self.last_shift_reason,
            last_loop_max_us: self.last_loop_max_us,
            last_exposure_us: self.last_exposure_us,
            last_temp_c_x10: self.last_temp_c_x10,
            peak_loop_max_us: self.peak_loop_max_us,
            peak_temp_c_x10: self.peak_temp_c_x10,
        }
    }

    /// Resets back to mode 0 and zeroes counters while keeping registered modes and config.
    pub fn reset(&mut self) {
        self.active_idx = 0;
        self.cap_reason = ModeShiftReason::None;
        self.last_shift_reason = ModeShiftReason::None;
        self.windows_evaluated = 0;
        self.mode_transitions = 0;
        self.downshifts = 0;
        self.upshifts = 0;
        self.hold_windows = 0;
        self.breach_streak = 0;
        self.clean_streak = 0;
        self.last_loop_max_us = 0;
        self.last_exposure_us = 0;
        self.last_temp_c_x10 = SENSOR_MODE_TEMP_NA;
        self.peak_loop_max_us = 0;
        self.peak_temp_c_x10 = SENSOR_MODE_TEMP_NA;
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_sensor_mode_gov_json(&snap, out)
    }

    #[inline]
    fn decision(&self, changed: bool, shift_reason: ModeShiftReason) -> ModeGovernorDecision {
        let tag = if self.active_idx < self.mode_count {
            self.modes[usize::from(self.active_idx)].tag
        } else {
            [0; SENSOR_MODE_TAG_LEN]
        };
        ModeGovernorDecision {
            active_mode_idx: self.active_idx,
            active_tag: tag,
            changed,
            shift_reason,
            health: self.health(),
            breach_streak: self.breach_streak,
            clean_streak: self.clean_streak,
        }
    }
}

const fn sanitize_config(mut cfg: ModeGovernorConfig) -> ModeGovernorConfig {
    if cfg.downshift_breaches == 0 {
        cfg.downshift_breaches = 1;
    }
    if cfg.upshift_clean_windows == 0 {
        cfg.upshift_clean_windows = 1;
    }
    if cfg.upshift_headroom_permille == 0 {
        cfg.upshift_headroom_permille = 1;
    } else if cfg.upshift_headroom_permille > 1_000 {
        cfg.upshift_headroom_permille = 1_000;
    }
    if cfg.thermal_recover_c_x10 > cfg.thermal_stepdown_c_x10 {
        cfg.thermal_recover_c_x10 = cfg.thermal_stepdown_c_x10;
    }
    cfg
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_tag(w: &mut ByteWriter<'_>, tag: &[u8; SENSOR_MODE_TAG_LEN]) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(b)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`SensorModeGovSnapshot`] (strictly omitting any `min` keys).
pub fn write_sensor_mode_gov_json(
    snap: &SensorModeGovSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    kv_u32(w, b"\",\"mode_count\":", u32::from(snap.mode_count))?;
    kv_u32(w, b",\"active_mode_idx\":", u32::from(snap.active_mode_idx))?;
    w.bytes(b",\"active_tag\":\"")?;
    write_tag(w, &snap.active_tag)?;
    kv_u32(w, b"\",\"width\":", u32::from(snap.active_width))?;
    kv_u32(w, b",\"height\":", u32::from(snap.active_height))?;
    kv_u32(w, b",\"nominal_period_us\":", snap.active_nominal_period_us)?;
    kv_u32(w, b",\"max_budget_us\":", snap.active_max_budget_us)?;
    kv_u32(w, b",\"max_exposure_us\":", snap.active_max_exposure_us)?;
    kv_u32(w, b",\"windows_evaluated\":", snap.windows_evaluated)?;
    kv_u32(w, b",\"mode_transitions\":", snap.mode_transitions)?;
    kv_u32(w, b",\"downshifts\":", snap.downshifts)?;
    kv_u32(w, b",\"upshifts\":", snap.upshifts)?;
    kv_u32(w, b",\"hold_windows\":", snap.hold_windows)?;
    kv_u32(w, b",\"breach_streak\":", u32::from(snap.breach_streak))?;
    kv_u32(w, b",\"clean_streak\":", u32::from(snap.clean_streak))?;
    w.bytes(b",\"last_shift_reason\":\"")?;
    w.bytes(snap.last_shift_reason.as_str().as_bytes())?;
    kv_u32(w, b"\",\"last_loop_max_us\":", snap.last_loop_max_us)?;
    kv_u32(w, b",\"last_exposure_us\":", snap.last_exposure_us)?;
    kv_i32(w, b",\"last_temp_c_x10\":", i32::from(snap.last_temp_c_x10))?;
    kv_u32(w, b",\"peak_loop_max_us\":", snap.peak_loop_max_us)?;
    kv_i32(w, b",\"peak_temp_c_x10\":", i32::from(snap.peak_temp_c_x10))?;
    w.byte(b'}')?;
    Ok(writer.len())
}
