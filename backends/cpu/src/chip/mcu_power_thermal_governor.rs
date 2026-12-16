//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! power, supply-rail, and thermal hysteresis governor ([`McuPowerThermalGovernor`]).
//!
//! Tracks signed `die_temp_c_x10: i16`, signed `thermal_headroom_c_x10: i16`, `rail_mv: u16`,
//! `power_mw: u32`, deterministic hysteresis `throttle_level: u8` (`0=None, 1=Mild, 2=Heavy,
//! 3=Emergency`), `throttle_transitions`, `brownout_count`, lockstep rolling `LogLinearHist`
//! `power_mw` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`), non-latching
//! [`PowerThermalVerdict`], and `/v1/power/thermal` JSON via
//! [`write_power_thermal_governor_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_POWER_THERMAL_OCTAVES: usize = 16;
pub const DEFAULT_POWER_THERMAL_WINDOW: u32 = 120;

pub const THROTTLE_NONE: u8 = 0;
pub const THROTTLE_MILD: u8 = 1;
pub const THROTTLE_HEAVY: u8 = 2;
pub const THROTTLE_EMERGENCY: u8 = 3;

pub const DEFAULT_PTG_THERMAL_LIMIT_C_X10: i16 = 850;
pub const DEFAULT_PTG_MILD_TEMP_C_X10: i16 = 650;
pub const DEFAULT_PTG_HEAVY_TEMP_C_X10: i16 = 750;
pub const DEFAULT_PTG_EMERGENCY_TEMP_C_X10: i16 = 850;
pub const DEFAULT_PTG_TEMP_HYST_C_X10: i16 = 30;

pub const DEFAULT_PTG_MILD_POWER_MW: u32 = 3_000;
pub const DEFAULT_PTG_HEAVY_POWER_MW: u32 = 4_500;
pub const DEFAULT_PTG_EMERGENCY_POWER_MW: u32 = 6_000;
pub const DEFAULT_PTG_POWER_HYST_MW: u32 = 250;

pub const DEFAULT_PTG_RAIL_WARN_MV: u16 = 3_100;
pub const DEFAULT_PTG_RAIL_BROWNOUT_MV: u16 = 2_950;
pub const DEFAULT_PTG_RAIL_HYST_MV: u16 = 50;

/// Non-latching power/thermal governor health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PowerThermalVerdict {
    #[default]
    Nominal = 0,
    Throttled = 1,
    Critical = 2,
}

impl PowerThermalVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Throttled => "throttled",
            Self::Critical => "critical",
        }
    }
}

/// Configuration for [`McuPowerThermalGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerThermalConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub thermal_limit_c_x10: i16,
    pub mild_temp_c_x10: i16,
    pub heavy_temp_c_x10: i16,
    pub emergency_temp_c_x10: i16,
    pub temp_hysteresis_c_x10: i16,
    pub mild_power_mw: u32,
    pub heavy_power_mw: u32,
    pub emergency_power_mw: u32,
    pub power_hysteresis_mw: u32,
    pub rail_warn_mv: u16,
    pub rail_brownout_mv: u16,
    pub rail_hysteresis_mv: u16,
}

impl Default for PowerThermalConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl PowerThermalConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_POWER_THERMAL_WINDOW,
            base_shift: 0,
            thermal_limit_c_x10: DEFAULT_PTG_THERMAL_LIMIT_C_X10,
            mild_temp_c_x10: DEFAULT_PTG_MILD_TEMP_C_X10,
            heavy_temp_c_x10: DEFAULT_PTG_HEAVY_TEMP_C_X10,
            emergency_temp_c_x10: DEFAULT_PTG_EMERGENCY_TEMP_C_X10,
            temp_hysteresis_c_x10: DEFAULT_PTG_TEMP_HYST_C_X10,
            mild_power_mw: DEFAULT_PTG_MILD_POWER_MW,
            heavy_power_mw: DEFAULT_PTG_HEAVY_POWER_MW,
            emergency_power_mw: DEFAULT_PTG_EMERGENCY_POWER_MW,
            power_hysteresis_mw: DEFAULT_PTG_POWER_HYST_MW,
            rail_warn_mv: DEFAULT_PTG_RAIL_WARN_MV,
            rail_brownout_mv: DEFAULT_PTG_RAIL_BROWNOUT_MV,
            rail_hysteresis_mv: DEFAULT_PTG_RAIL_HYST_MV,
        }
    }
}

/// One live thermal/power/rail telemetry sample fed into [`McuPowerThermalGovernor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PowerThermalSample {
    /// Signed die temperature in tenths of a degree Celsius (`temp_c * 10`).
    pub die_temp_c_x10: i16,
    /// Supply rail voltage in millivolts.
    pub rail_mv: u16,
    /// Instantaneous power draw in milliwatts.
    pub power_mw: u32,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PowerThermalDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl PowerThermalDistStats {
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

/// Complete point-in-time snapshot of [`McuPowerThermalGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerThermalSnapshot {
    pub verdict: PowerThermalVerdict,
    pub die_temp_c_x10: i16,
    pub max_die_temp_c_x10: i16,
    pub thermal_headroom_c_x10: i16,
    pub rail_mv: u16,
    pub power_mw: u32,
    pub throttle_level: u8,
    pub throttle_transitions: u32,
    pub brownout_count: u32,
    pub lifetime_brownout_count: u32,
    pub windows_completed: u32,
    pub power_mw_stats: PowerThermalDistStats,
}

impl PowerThermalSnapshot {
    pub const fn throttle_level_str(&self) -> &'static str {
        throttle_level_as_str(self.throttle_level)
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_power_thermal_governor_json(self, out)
    }
}

/// Returns the static ASCII label for a `throttle_level: u8` (`0..=3`).
pub const fn throttle_level_as_str(level: u8) -> &'static str {
    match level {
        THROTTLE_NONE => "none",
        THROTTLE_MILD => "mild",
        THROTTLE_HEAVY => "heavy",
        _ => "emergency",
    }
}

/// Zero-alloc `#![no_std]` power, supply-rail, and thermal hysteresis governor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuPowerThermalGovernor<const OCTAVES: usize = DEFAULT_POWER_THERMAL_OCTAVES> {
    cfg: PowerThermalConfig,
    has_sample: bool,
    die_temp_c_x10: i16,
    max_die_temp_c_x10: i16,
    rail_mv: u16,
    power_mw: u32,
    throttle_level: u8,
    throttle_transitions: u32,
    active_samples: u32,
    active_brownouts: u32,
    published_brownouts: u32,
    lifetime_brownout_count: u32,
    windows_completed: u32,
    power_lifetime_max_mw: u32,
    active_power: LogLinearHist<OCTAVES>,
    published_power: LogLinearHist<OCTAVES>,
}

impl Default for McuPowerThermalGovernor<DEFAULT_POWER_THERMAL_OCTAVES> {
    fn default() -> Self {
        Self::new(PowerThermalConfig::default())
    }
}

impl<const OCTAVES: usize> McuPowerThermalGovernor<OCTAVES> {
    pub const fn new(cfg: PowerThermalConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            has_sample: false,
            die_temp_c_x10: 0,
            max_die_temp_c_x10: 0,
            rail_mv: 0,
            power_mw: 0,
            throttle_level: THROTTLE_NONE,
            throttle_transitions: 0,
            active_samples: 0,
            active_brownouts: 0,
            published_brownouts: 0,
            lifetime_brownout_count: 0,
            windows_completed: 0,
            power_lifetime_max_mw: 0,
            active_power: h,
            published_power: h,
        }
    }

    pub const fn config(&self) -> &PowerThermalConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: PowerThermalConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn throttle_level(&self) -> u8 {
        self.throttle_level
    }

    pub fn record_sample(&mut self, sample: PowerThermalSample) -> PowerThermalVerdict {
        if !self.has_sample || sample.die_temp_c_x10 > self.max_die_temp_c_x10 {
            self.max_die_temp_c_x10 = sample.die_temp_c_x10;
        }
        self.has_sample = true;
        self.die_temp_c_x10 = sample.die_temp_c_x10;
        self.rail_mv = sample.rail_mv;
        self.power_mw = sample.power_mw;

        if sample.rail_mv <= self.cfg.rail_brownout_mv {
            self.active_brownouts = self.active_brownouts.saturating_add(1);
            self.lifetime_brownout_count = self.lifetime_brownout_count.saturating_add(1);
        }

        let next = self.next_throttle_level(sample);
        if next != self.throttle_level {
            self.throttle_level = next;
            self.throttle_transitions = self.throttle_transitions.saturating_add(1);
        }

        self.active_power.record(sample.power_mw);
        if sample.power_mw > self.power_lifetime_max_mw {
            self.power_lifetime_max_mw = sample.power_mw;
        }
        self.active_samples = self.active_samples.saturating_add(1);
        if self.active_samples >= self.cfg.window_samples {
            self.published_brownouts = self.active_brownouts;
            self.published_power = self.active_power;
            self.active_samples = 0;
            self.active_brownouts = 0;
            self.active_power.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn verdict(&self) -> PowerThermalVerdict {
        if !self.has_sample {
            return PowerThermalVerdict::Nominal;
        }
        let (win_brownouts, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if self.throttle_level >= THROTTLE_EMERGENCY
            || win_brownouts > 0
            || (has_hist && p99 >= self.cfg.emergency_power_mw)
        {
            return PowerThermalVerdict::Critical;
        }
        if self.throttle_level >= THROTTLE_MILD || (has_hist && p99 >= self.cfg.mild_power_mw) {
            return PowerThermalVerdict::Throttled;
        }
        PowerThermalVerdict::Nominal
    }

    pub fn snapshot(&self) -> PowerThermalSnapshot {
        let (win_brownouts, hist) = self.effective_window();
        let headroom = self
            .cfg
            .thermal_limit_c_x10
            .saturating_sub(self.die_temp_c_x10);
        PowerThermalSnapshot {
            verdict: self.verdict(),
            die_temp_c_x10: self.die_temp_c_x10,
            max_die_temp_c_x10: self.max_die_temp_c_x10,
            thermal_headroom_c_x10: headroom,
            rail_mv: self.rail_mv,
            power_mw: self.power_mw,
            throttle_level: self.throttle_level,
            throttle_transitions: self.throttle_transitions,
            brownout_count: win_brownouts,
            lifetime_brownout_count: self.lifetime_brownout_count,
            windows_completed: self.windows_completed,
            power_mw_stats: PowerThermalDistStats::from_hist(hist, self.power_lifetime_max_mw),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_power_thermal_governor_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (u32, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (self.published_brownouts, &self.published_power)
        } else {
            (self.active_brownouts, &self.active_power)
        }
    }

    const fn next_throttle_level(&self, s: PowerThermalSample) -> u8 {
        let t_lvl = if s.die_temp_c_x10 >= self.cfg.emergency_temp_c_x10 {
            THROTTLE_EMERGENCY
        } else if s.die_temp_c_x10 >= self.cfg.heavy_temp_c_x10 {
            THROTTLE_HEAVY
        } else if s.die_temp_c_x10 >= self.cfg.mild_temp_c_x10 {
            THROTTLE_MILD
        } else {
            THROTTLE_NONE
        };
        let p_lvl = if s.power_mw >= self.cfg.emergency_power_mw {
            THROTTLE_EMERGENCY
        } else if s.power_mw >= self.cfg.heavy_power_mw {
            THROTTLE_HEAVY
        } else if s.power_mw >= self.cfg.mild_power_mw {
            THROTTLE_MILD
        } else {
            THROTTLE_NONE
        };
        let r_lvl = if s.rail_mv <= self.cfg.rail_brownout_mv {
            THROTTLE_EMERGENCY
        } else if s.rail_mv <= self.cfg.rail_warn_mv {
            THROTTLE_MILD
        } else {
            THROTTLE_NONE
        };
        let up = max_u8(max_u8(t_lvl, p_lvl), r_lvl);
        if up > self.throttle_level {
            return up;
        }
        let mut lvl = self.throttle_level;
        while lvl > up && self.cleared_below(lvl, s) {
            lvl -= 1;
        }
        lvl
    }

    const fn cleared_below(&self, level: u8, s: PowerThermalSample) -> bool {
        let th = self.cfg.temp_hysteresis_c_x10;
        let ph = self.cfg.power_hysteresis_mw;
        let rh = self.cfg.rail_hysteresis_mv;
        match level {
            THROTTLE_EMERGENCY => {
                s.die_temp_c_x10 <= self.cfg.emergency_temp_c_x10.saturating_sub(th)
                    && s.power_mw <= self.cfg.emergency_power_mw.saturating_sub(ph)
                    && s.rail_mv >= self.cfg.rail_brownout_mv.saturating_add(rh)
            }
            THROTTLE_HEAVY => {
                s.die_temp_c_x10 <= self.cfg.heavy_temp_c_x10.saturating_sub(th)
                    && s.power_mw <= self.cfg.heavy_power_mw.saturating_sub(ph)
            }
            THROTTLE_MILD => {
                s.die_temp_c_x10 <= self.cfg.mild_temp_c_x10.saturating_sub(th)
                    && s.power_mw <= self.cfg.mild_power_mw.saturating_sub(ph)
                    && s.rail_mv >= self.cfg.rail_warn_mv.saturating_add(rh)
            }
            _ => false,
        }
    }
}

const fn max_u8(a: u8, b: u8) -> u8 {
    if a >= b { a } else { b }
}

const fn sanitize_config(mut cfg: PowerThermalConfig) -> PowerThermalConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.heavy_temp_c_x10 < cfg.mild_temp_c_x10 {
        cfg.heavy_temp_c_x10 = cfg.mild_temp_c_x10;
    }
    if cfg.emergency_temp_c_x10 < cfg.heavy_temp_c_x10 {
        cfg.emergency_temp_c_x10 = cfg.heavy_temp_c_x10;
    }
    if cfg.temp_hysteresis_c_x10 < 0 {
        cfg.temp_hysteresis_c_x10 = 0;
    }
    if cfg.heavy_power_mw < cfg.mild_power_mw {
        cfg.heavy_power_mw = cfg.mild_power_mw;
    }
    if cfg.emergency_power_mw < cfg.heavy_power_mw {
        cfg.emergency_power_mw = cfg.heavy_power_mw;
    }
    if cfg.rail_warn_mv < cfg.rail_brownout_mv {
        cfg.rail_warn_mv = cfg.rail_brownout_mv;
    }
    cfg
}

fn write_i16(w: &mut ByteWriter<'_>, v: i16) -> Result<(), WebFrameError> {
    if v < 0 {
        w.byte(b'-')?;
    }
    w.u32(u32::from(v.unsigned_abs()))
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`PowerThermalSnapshot`] suitable for `/v1/power/thermal` (strictly omitting any `min` keys).
pub fn write_power_thermal_governor_json(
    snap: &PowerThermalSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.power_mw_stats;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"throttle_label\":\"")?;
    w.bytes(snap.throttle_level_str().as_bytes())?;
    w.bytes(b"\",\"die_temp_c_x10\":")?;
    write_i16(w, snap.die_temp_c_x10)?;
    w.bytes(b",\"max_die_temp_c_x10\":")?;
    write_i16(w, snap.max_die_temp_c_x10)?;
    w.bytes(b",\"thermal_headroom_c_x10\":")?;
    write_i16(w, snap.thermal_headroom_c_x10)?;
    write_kv_u32s(
        w,
        &[
            (b",\"rail_mv\":", u32::from(snap.rail_mv)),
            (b",\"power_mw\":", snap.power_mw),
            (b",\"throttle_level\":", u32::from(snap.throttle_level)),
            (b",\"throttle_transitions\":", snap.throttle_transitions),
            (b",\"brownout_count\":", snap.brownout_count),
            (
                b",\"lifetime_brownout_count\":",
                snap.lifetime_brownout_count,
            ),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"power_mw_stats\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
