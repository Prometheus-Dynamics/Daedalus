//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` multi-zone SoC thermal &
//! power-envelope throttling governor ([`McuThermalPowerBudget`]).
//!
//! Pairs with [`super::McuFrameBudgetGovernor`] and [`super::McuStreamRateController`] for
//! enclosed PoE/camera MCUs. Ingests rolling `W`-sample SoC temperatures (`temp_c_x10: i16`),
//! optional board rail power (`power_mw: u32`), and optional ambient temperature (`ambient_c_x10`)
//! to drive hysteresis-protected zones (`Nominal | Warm | Hot | Critical`) without setpoint
//! chatter, outputting a [`ThermalBudgetPlan`] (`target_fps_cap_x10`, `discovery_stride`,
//! `allow_preview_encode`, `led_duty_permille`, `fan_duty_permille`, `thermal_throttled`).
//!
//! Tracks rolling `AVG / P50 / P90 / P99 / MAX` for `temp_c_x10` and `power_mw` plus
//! time-in-throttle counters (strictly omitting `min` everywhere) and exports compact JSON via
//! zero-`core::fmt` [`write_thermal_budget_json`].

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default rolling sample window depth (`32` samples).
pub const DEFAULT_THERMAL_POWER_WINDOW: usize = 32;

const TEMP_BIAS: i32 = 32_768;

/// Multi-zone thermal / power-envelope throttling level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ThermalZone {
    #[default]
    Nominal = 0,
    Warm = 1,
    Hot = 2,
    Critical = 3,
}

impl ThermalZone {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn is_throttled(self) -> bool {
        !matches!(self, Self::Nominal)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Warm => "warm",
            Self::Hot => "hot",
            Self::Critical => "critical",
        }
    }

    #[inline]
    const fn max(self, other: Self) -> Self {
        if (self as u8) >= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Per-zone actuator & workload ceiling profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalZoneProfile {
    /// Maximum target frame rate in tenths of FPS (e.g. `300` = `30.0 FPS`).
    pub target_fps_cap_x10: u16,
    /// Full-frame discovery stride (`1` = every frame, `2` = every 2nd, `4`, `8`).
    pub discovery_stride: u8,
    /// `true` if preview / JPEG encoding is permitted in this zone.
    pub allow_preview_encode: bool,
    /// Illumination LED duty ceiling in permille (`0..=1000`).
    pub led_duty_permille: u16,
    /// Cooling fan duty target in permille (`0..=1000`).
    pub fan_duty_permille: u16,
}

/// Default `[Nominal, Warm, Hot, Critical]` throttling ladder.
pub const DEFAULT_ZONE_PROFILES: [ThermalZoneProfile; 4] = [
    ThermalZoneProfile {
        target_fps_cap_x10: 300,
        discovery_stride: 1,
        allow_preview_encode: true,
        led_duty_permille: 1_000,
        fan_duty_permille: 250,
    },
    ThermalZoneProfile {
        target_fps_cap_x10: 200,
        discovery_stride: 2,
        allow_preview_encode: true,
        led_duty_permille: 700,
        fan_duty_permille: 550,
    },
    ThermalZoneProfile {
        target_fps_cap_x10: 120,
        discovery_stride: 4,
        allow_preview_encode: false,
        led_duty_permille: 350,
        fan_duty_permille: 850,
    },
    ThermalZoneProfile {
        target_fps_cap_x10: 50,
        discovery_stride: 8,
        allow_preview_encode: false,
        led_duty_permille: 0,
        fan_duty_permille: 1_000,
    },
];

/// Hysteresis enter/exit thresholds and per-zone profiles for [`McuThermalPowerBudget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalPowerBudgetConfig {
    /// SoC temperature enter/exit thresholds in tenths of °C (`600` = `60.0 °C`).
    pub warm_enter_c_x10: i16,
    pub warm_exit_c_x10: i16,
    pub hot_enter_c_x10: i16,
    pub hot_exit_c_x10: i16,
    pub critical_enter_c_x10: i16,
    pub critical_exit_c_x10: i16,
    /// Optional board rail power enter/exit thresholds in mW (`0` disables power escalation).
    pub warm_enter_mw: u32,
    pub warm_exit_mw: u32,
    pub hot_enter_mw: u32,
    pub hot_exit_mw: u32,
    pub critical_enter_mw: u32,
    pub critical_exit_mw: u32,
    /// Workload and actuator profiles indexed by `[Nominal, Warm, Hot, Critical]`.
    pub profiles: [ThermalZoneProfile; 4],
}

impl Default for ThermalPowerBudgetConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ThermalPowerBudgetConfig {
    /// Balanced enclosed PoE/camera MCU thermal & power-envelope defaults (`const fn`).
    pub const fn new() -> Self {
        Self {
            warm_enter_c_x10: 600,
            warm_exit_c_x10: 550,
            hot_enter_c_x10: 720,
            hot_exit_c_x10: 670,
            critical_enter_c_x10: 820,
            critical_exit_c_x10: 760,
            warm_enter_mw: 3_500,
            warm_exit_mw: 3_100,
            hot_enter_mw: 4_500,
            hot_exit_mw: 4_000,
            critical_enter_mw: 5_500,
            critical_exit_mw: 4_900,
            profiles: DEFAULT_ZONE_PROFILES,
        }
    }
}

/// One thermal & power telemetry sample fed into [`McuThermalPowerBudget::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThermalPowerSample {
    /// Measured SoC junction/die temperature in tenths of °C (`625` = `62.5 °C`).
    pub temp_c_x10: i16,
    /// Optional measured board rail power in milliwatts (`None` when unavailable).
    pub power_mw: Option<u32>,
    /// Optional enclosure/ambient temperature in tenths of °C.
    pub ambient_c_x10: Option<i16>,
    /// Elapsed milliseconds represented by this sample (for time-in-zone/throttle counters).
    pub dt_ms: u32,
}

impl ThermalPowerSample {
    pub const fn new(
        temp_c_x10: i16,
        power_mw: Option<u32>,
        ambient_c_x10: Option<i16>,
        dt_ms: u32,
    ) -> Self {
        Self {
            temp_c_x10,
            power_mw,
            ambient_c_x10,
            dt_ms,
        }
    }

    pub const fn temp_only(temp_c_x10: i16, dt_ms: u32) -> Self {
        Self {
            temp_c_x10,
            power_mw: None,
            ambient_c_x10: None,
            dt_ms,
        }
    }
}

/// Actionable throttling plan returned by [`McuThermalPowerBudget::record_sample`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ThermalBudgetPlan {
    pub zone: ThermalZone,
    pub target_fps_cap_x10: u16,
    pub discovery_stride: u8,
    pub allow_preview_encode: bool,
    pub led_duty_permille: u16,
    pub fan_duty_permille: u16,
    pub thermal_throttled: bool,
}

impl ThermalBudgetPlan {
    #[inline]
    const fn from_zone(zone: ThermalZone, cfg: &ThermalPowerBudgetConfig) -> Self {
        let p = cfg.profiles[zone.index()];
        Self {
            zone,
            target_fps_cap_x10: p.target_fps_cap_x10,
            discovery_stride: p.discovery_stride,
            allow_preview_encode: p.allow_preview_encode,
            led_duty_permille: p.led_duty_permille,
            fan_duty_permille: p.fan_duty_permille,
            thermal_throttled: zone.is_throttled(),
        }
    }
}

/// Rolling `W`-sample signed SoC temperature summary in tenths of °C (`AVG / P50 / P90 / P99 / MAX`,
/// strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TempWindowStats {
    pub samples: u32,
    pub window_count: u16,
    pub last_c_x10: i16,
    pub avg_c_x10: i16,
    pub p50_c_x10: i16,
    pub p90_c_x10: i16,
    pub p99_c_x10: i16,
    pub max_c_x10: i16,
    pub lifetime_max_c_x10: i16,
}

impl TempWindowStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        window_count: 0,
        last_c_x10: 0,
        avg_c_x10: 0,
        p50_c_x10: 0,
        p90_c_x10: 0,
        p99_c_x10: 0,
        max_c_x10: 0,
        lifetime_max_c_x10: 0,
    };

    #[inline]
    const fn decode(biased: u32) -> i16 {
        (biased as i32 - TEMP_BIAS) as i16
    }

    #[inline]
    const fn from_biased(s: StageWindowStats) -> Self {
        if s.samples == 0 {
            return Self::EMPTY;
        }
        Self {
            samples: s.samples,
            window_count: s.window_count,
            last_c_x10: Self::decode(s.last_us),
            avg_c_x10: Self::decode(s.avg_us),
            p50_c_x10: Self::decode(s.p50_us),
            p90_c_x10: Self::decode(s.p90_us),
            p99_c_x10: Self::decode(s.p99_us),
            max_c_x10: Self::decode(s.max_us),
            lifetime_max_c_x10: Self::decode(s.lifetime_max_us),
        }
    }
}

/// Rolling `W`-sample board rail power summary in mW (`AVG / P50 / P90 / P99 / MAX`, strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PowerWindowStats {
    pub samples: u32,
    pub window_count: u16,
    pub last_mw: u32,
    pub avg_mw: u32,
    pub p50_mw: u32,
    pub p90_mw: u32,
    pub p99_mw: u32,
    pub max_mw: u32,
    pub lifetime_max_mw: u32,
}

impl PowerWindowStats {
    pub const EMPTY: Self = Self::from_stage_stats(StageWindowStats::EMPTY);

    #[inline]
    const fn from_stage_stats(s: StageWindowStats) -> Self {
        Self {
            samples: s.samples,
            window_count: s.window_count,
            last_mw: s.last_us,
            avg_mw: s.avg_us,
            p50_mw: s.p50_us,
            p90_mw: s.p90_us,
            p99_mw: s.p99_us,
            max_mw: s.max_us,
            lifetime_max_mw: s.lifetime_max_us,
        }
    }
}

/// Complete telemetry snapshot of [`McuThermalPowerBudget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalPowerSnapshot {
    pub zone: ThermalZone,
    pub temp_zone: ThermalZone,
    pub power_zone: ThermalZone,
    pub plan: ThermalBudgetPlan,
    pub temp_stats: TempWindowStats,
    pub power_stats: PowerWindowStats,
    pub has_ambient: bool,
    pub last_ambient_c_x10: i16,
    pub thermal_rise_c_x10: i16,
    pub thermal_headroom_c_x10: i16,
    pub power_headroom_mw: u32,
    pub time_in_zone_ms: [u32; 4],
    pub time_in_throttle_ms: u32,
    pub zone_transitions: u32,
    pub throttle_entries: u32,
}

#[inline]
const fn encode_temp(temp_c_x10: i16) -> u32 {
    (temp_c_x10 as i32 + TEMP_BIAS) as u32
}

#[inline]
const fn step_temp_zone(cur: ThermalZone, val: i16, cfg: &ThermalPowerBudgetConfig) -> ThermalZone {
    if val >= cfg.critical_enter_c_x10
        || (matches!(cur, ThermalZone::Critical) && val > cfg.critical_exit_c_x10)
    {
        ThermalZone::Critical
    } else if val >= cfg.hot_enter_c_x10
        || (matches!(cur, ThermalZone::Hot | ThermalZone::Critical) && val > cfg.hot_exit_c_x10)
    {
        ThermalZone::Hot
    } else if val >= cfg.warm_enter_c_x10
        || (matches!(
            cur,
            ThermalZone::Warm | ThermalZone::Hot | ThermalZone::Critical
        ) && val > cfg.warm_exit_c_x10)
    {
        ThermalZone::Warm
    } else {
        ThermalZone::Nominal
    }
}

#[inline]
const fn step_power_zone(
    cur: ThermalZone,
    val: u32,
    cfg: &ThermalPowerBudgetConfig,
) -> ThermalZone {
    if cfg.critical_enter_mw > 0
        && (val >= cfg.critical_enter_mw
            || (matches!(cur, ThermalZone::Critical) && val > cfg.critical_exit_mw))
    {
        ThermalZone::Critical
    } else if cfg.hot_enter_mw > 0
        && (val >= cfg.hot_enter_mw
            || (matches!(cur, ThermalZone::Hot | ThermalZone::Critical) && val > cfg.hot_exit_mw))
    {
        ThermalZone::Hot
    } else if cfg.warm_enter_mw > 0
        && (val >= cfg.warm_enter_mw
            || (matches!(
                cur,
                ThermalZone::Warm | ThermalZone::Hot | ThermalZone::Critical
            ) && val > cfg.warm_exit_mw))
    {
        ThermalZone::Warm
    } else {
        ThermalZone::Nominal
    }
}

/// Zero-alloc `#![no_std]` multi-zone SoC thermal & power-envelope throttling governor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuThermalPowerBudget<const W: usize = DEFAULT_THERMAL_POWER_WINDOW> {
    cfg: ThermalPowerBudgetConfig,
    zone: ThermalZone,
    temp_zone: ThermalZone,
    power_zone: ThermalZone,
    temp_window: StageWindow<W>,
    power_window: StageWindow<W>,
    last_temp_c_x10: i16,
    has_temp: bool,
    last_power_mw: u32,
    has_power: bool,
    last_ambient_c_x10: i16,
    has_ambient: bool,
    time_in_zone_ms: [u32; 4],
    time_in_throttle_ms: u32,
    zone_transitions: u32,
    throttle_entries: u32,
}

impl<const W: usize> Default for McuThermalPowerBudget<W> {
    fn default() -> Self {
        Self::new(ThermalPowerBudgetConfig::new())
    }
}

impl<const W: usize> McuThermalPowerBudget<W> {
    /// Creates a governor starting in [`ThermalZone::Nominal`] (`const fn`).
    pub const fn new(cfg: ThermalPowerBudgetConfig) -> Self {
        Self {
            cfg,
            zone: ThermalZone::Nominal,
            temp_zone: ThermalZone::Nominal,
            power_zone: ThermalZone::Nominal,
            temp_window: StageWindow::new(),
            power_window: StageWindow::new(),
            last_temp_c_x10: 0,
            has_temp: false,
            last_power_mw: 0,
            has_power: false,
            last_ambient_c_x10: 0,
            has_ambient: false,
            time_in_zone_ms: [0; 4],
            time_in_throttle_ms: 0,
            zone_transitions: 0,
            throttle_entries: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &ThermalPowerBudgetConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: ThermalPowerBudgetConfig) {
        self.cfg = cfg;
    }

    #[inline]
    pub const fn zone(&self) -> ThermalZone {
        self.zone
    }

    #[inline]
    pub const fn current_plan(&self) -> ThermalBudgetPlan {
        ThermalBudgetPlan::from_zone(self.zone, &self.cfg)
    }

    /// Resets rolling windows, hysteresis zones, and time-in-throttle counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Ingests one thermal/power sample, updates rolling `AVG / P50 / P90 / P99 / MAX` windows
    /// and hysteresis zones, accumulates time-in-zone/throttle counters, and returns the updated
    /// [`ThermalBudgetPlan`].
    pub fn record_sample(&mut self, sample: ThermalPowerSample) -> ThermalBudgetPlan {
        self.temp_window.record(encode_temp(sample.temp_c_x10));
        self.last_temp_c_x10 = sample.temp_c_x10;
        self.has_temp = true;

        self.temp_zone = step_temp_zone(self.temp_zone, sample.temp_c_x10, &self.cfg);

        if let Some(mw) = sample.power_mw {
            self.power_window.record(mw);
            self.last_power_mw = mw;
            self.has_power = true;
            self.power_zone = step_power_zone(self.power_zone, mw, &self.cfg);
        }

        if let Some(amb) = sample.ambient_c_x10 {
            self.last_ambient_c_x10 = amb;
            self.has_ambient = true;
        }

        let prev = self.zone;
        let next = self.temp_zone.max(self.power_zone);
        if next != prev {
            self.zone = next;
            self.zone_transitions = self.zone_transitions.saturating_add(1);
            if !prev.is_throttled() && next.is_throttled() {
                self.throttle_entries = self.throttle_entries.saturating_add(1);
            }
        }

        let idx = self.zone.index();
        self.time_in_zone_ms[idx] = self.time_in_zone_ms[idx].saturating_add(sample.dt_ms);
        if self.zone.is_throttled() {
            self.time_in_throttle_ms = self.time_in_throttle_ms.saturating_add(sample.dt_ms);
        }

        self.current_plan()
    }

    pub fn temp_stats(&self) -> TempWindowStats {
        TempWindowStats::from_biased(self.temp_window.summary())
    }

    pub fn power_stats(&self) -> PowerWindowStats {
        PowerWindowStats::from_stage_stats(self.power_window.summary())
    }

    pub fn snapshot(&self) -> ThermalPowerSnapshot {
        let temp_stats = self.temp_stats();
        let power_stats = self.power_stats();
        let thermal_rise_c_x10 = if self.has_temp && self.has_ambient {
            self.last_temp_c_x10.saturating_sub(self.last_ambient_c_x10)
        } else {
            0
        };
        let thermal_headroom_c_x10 = if self.has_temp {
            self.cfg
                .critical_enter_c_x10
                .saturating_sub(self.last_temp_c_x10)
        } else {
            self.cfg.critical_enter_c_x10
        };
        let power_headroom_mw = if self.has_power && self.cfg.critical_enter_mw > 0 {
            self.cfg
                .critical_enter_mw
                .saturating_sub(self.last_power_mw)
        } else {
            self.cfg.critical_enter_mw
        };
        ThermalPowerSnapshot {
            zone: self.zone,
            temp_zone: self.temp_zone,
            power_zone: self.power_zone,
            plan: self.current_plan(),
            temp_stats,
            power_stats,
            has_ambient: self.has_ambient,
            last_ambient_c_x10: self.last_ambient_c_x10,
            thermal_rise_c_x10,
            thermal_headroom_c_x10,
            power_headroom_mw,
            time_in_zone_ms: self.time_in_zone_ms,
            time_in_throttle_ms: self.time_in_throttle_ms,
            zone_transitions: self.zone_transitions,
            throttle_entries: self.throttle_entries,
        }
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

#[inline]
fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

fn write_temp_stats_json(w: &mut ByteWriter<'_>, s: &TempWindowStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", s.samples)?;
    kv_i32(w, b",\"last\":", s.last_c_x10 as i32)?;
    kv_i32(w, b",\"avg\":", s.avg_c_x10 as i32)?;
    kv_i32(w, b",\"p50\":", s.p50_c_x10 as i32)?;
    kv_i32(w, b",\"p90\":", s.p90_c_x10 as i32)?;
    kv_i32(w, b",\"p99\":", s.p99_c_x10 as i32)?;
    kv_i32(w, b",\"max\":", s.max_c_x10 as i32)?;
    kv_i32(w, b",\"lifetime_max\":", s.lifetime_max_c_x10 as i32)?;
    w.byte(b'}')
}

/// Serializes [`McuThermalPowerBudget`] state, active [`ThermalBudgetPlan`], headroom,
/// time-in-throttle counters, and rolling `AVG / P50 / P90 / P99 / MAX` `temp_c_x10` & `power_mw`
/// (strictly omitting any `min` keys) as compact single-line JSON with zero `core::fmt`, zero
/// floats, zero `div64`, and zero heap allocations.
pub fn write_thermal_budget_json<const W: usize>(
    gov: &McuThermalPowerBudget<W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = gov.snapshot();
    let p = snap.plan;
    let power_raw = gov.power_window.summary();
    let mut w = ByteWriter::new(out);

    w.bytes(b"{\"zone\":\"")?;
    w.bytes(snap.zone.as_str().as_bytes())?;
    w.bytes(b"\",\"temp_zone\":\"")?;
    w.bytes(snap.temp_zone.as_str().as_bytes())?;
    w.bytes(b"\",\"power_zone\":\"")?;
    w.bytes(snap.power_zone.as_str().as_bytes())?;
    kv_bool(&mut w, b"\",\"thermal_throttled\":", p.thermal_throttled)?;

    kv_u32(
        &mut w,
        b",\"plan\":{\"target_fps_cap_x10\":",
        p.target_fps_cap_x10 as u32,
    )?;
    kv_u32(&mut w, b",\"discovery_stride\":", p.discovery_stride as u32)?;
    kv_bool(
        &mut w,
        b",\"allow_preview_encode\":",
        p.allow_preview_encode,
    )?;
    kv_u32(
        &mut w,
        b",\"led_duty_permille\":",
        p.led_duty_permille as u32,
    )?;
    kv_u32(
        &mut w,
        b",\"fan_duty_permille\":",
        p.fan_duty_permille as u32,
    )?;

    kv_i32(
        &mut w,
        b"},\"headroom\":{\"temp_c_x10\":",
        snap.thermal_headroom_c_x10 as i32,
    )?;
    kv_u32(&mut w, b",\"power_mw\":", snap.power_headroom_mw)?;
    kv_i32(&mut w, b",\"rise_c_x10\":", snap.thermal_rise_c_x10 as i32)?;

    kv_u32(
        &mut w,
        b"},\"time_in_throttle_ms\":",
        snap.time_in_throttle_ms,
    )?;
    kv_u32(
        &mut w,
        b",\"time_in_zone_ms\":{\"nominal\":",
        snap.time_in_zone_ms[0],
    )?;
    kv_u32(&mut w, b",\"warm\":", snap.time_in_zone_ms[1])?;
    kv_u32(&mut w, b",\"hot\":", snap.time_in_zone_ms[2])?;
    kv_u32(&mut w, b",\"critical\":", snap.time_in_zone_ms[3])?;
    kv_u32(&mut w, b"},\"zone_transitions\":", snap.zone_transitions)?;
    kv_u32(&mut w, b",\"throttle_entries\":", snap.throttle_entries)?;

    w.bytes(b",\"temp_c_x10\":")?;
    write_temp_stats_json(&mut w, &snap.temp_stats)?;
    w.bytes(b",\"power_mw\":")?;
    write_window_stats_json(&mut w, &power_raw)?;
    w.byte(b'}')?;
    Ok(w.len())
}
