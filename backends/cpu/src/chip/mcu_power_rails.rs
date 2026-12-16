//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` multi-rail
//! INA219/INA3221/PMIC voltage, current, brownout, and PoE/USB power-budget monitor
//! ([`McuPowerRailMonitor`]).
//!
//! Feeds [`super::McuThermalPowerBudget`] directly via `total_power_mw()`, tracks per-rail
//! hysteresis health (`Nominal | UndervoltWarn | Brownout | Overvolt | Overcurrent`), rolling
//! `W`-sample `AVG / P50 / P90 / P99 / MAX` `power_mw` and `current_ma`, observed droop
//! `lowest_mv` (strictly omitting any `min` keys everywhere), board-wide `poe_class_budget_mw`
//! utilization permille, `faulted_rail_mask`, `brownout_imminent`, and compact zero-`core::fmt`
//! JSON via [`write_power_rails_json`].

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of supervised power rails (`4`).
pub const DEFAULT_POWER_RAILS: usize = 4;
/// Default rolling sample window depth per rail (`32` samples).
pub const DEFAULT_POWER_RAIL_WINDOW: usize = 32;
/// Default IEEE 802.3af Class 0/3 PoE PD budget (`12,950 mW`).
pub const DEFAULT_POE_CLASS_BUDGET_MW: u32 = 12_950;

/// Failure returned when registering or updating a rail in [`McuPowerRailMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PowerRailError {
    RegistryFull,
    UnknownRail,
    InvalidThresholds,
}

/// Hysteresis-protected electrical health classification for one supervised power rail.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum RailHealthState {
    #[default]
    Nominal = 0,
    UndervoltWarn = 1,
    Brownout = 2,
    Overvolt = 3,
    Overcurrent = 4,
}

impl RailHealthState {
    #[inline]
    pub const fn is_faulted(self) -> bool {
        !matches!(self, Self::Nominal)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::UndervoltWarn => "undervolt_warn",
            Self::Brownout => "brownout",
            Self::Overvolt => "overvolt",
            Self::Overcurrent => "overcurrent",
        }
    }
}

/// Configuration for one supervised board power rail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerRailConfig {
    /// Fixed 8-byte ASCII rail label (NUL-padded, e.g. `"5V_IN"`, `"3V3_SOC"`).
    pub name_tag: [u8; 8],
    /// Nominal rail voltage in millivolts (`>= 1`).
    pub nominal_mv: u16,
    /// Voltage at or below which `UndervoltWarn` enters (`0` disables undervolt/brownout checks).
    pub undervolt_enter_mv: u16,
    /// Voltage at or above which `UndervoltWarn` clears back to `Nominal`.
    pub undervolt_exit_mv: u16,
    /// Severe droop voltage at or below which `Brownout` enters (`<= undervolt_enter_mv`).
    pub brownout_mv: u16,
    /// Voltage at or above which `Overvolt` enters (`0` disables overvolt check).
    pub overvolt_mv: u16,
    /// Current at or above which `Overcurrent` enters (`0` disables overcurrent check).
    pub overcurrent_ma: u16,
    /// `true` if a `Brownout` on this rail sets `brownout_imminent = true`.
    pub critical: bool,
}

impl PowerRailConfig {
    /// Creates a power rail configuration copying up to 8 bytes of `name` into `name_tag`
    /// (`brownout_mv` defaults to 5% below `undervolt_enter_mv`; override via `with_brownout_mv`).
    pub const fn new(
        name: &str,
        nominal_mv: u16,
        undervolt_enter_mv: u16,
        undervolt_exit_mv: u16,
        overvolt_mv: u16,
        overcurrent_ma: u16,
        critical: bool,
    ) -> Self {
        let mut tag = [0u8; 8];
        let src = name.as_bytes();
        let mut i = 0;
        while i < src.len() && i < 8 {
            tag[i] = src[i];
            i += 1;
        }
        let brownout_mv = undervolt_enter_mv.saturating_sub(undervolt_enter_mv / 20);
        Self {
            name_tag: tag,
            nominal_mv,
            undervolt_enter_mv,
            undervolt_exit_mv,
            brownout_mv,
            overvolt_mv,
            overcurrent_ma,
            critical,
        }
    }

    /// Overrides the severe droop `brownout_mv` threshold (`const fn` builder helper).
    pub const fn with_brownout_mv(mut self, brownout_mv: u16) -> Self {
        self.brownout_mv = brownout_mv;
        self
    }
}

/// Per-rail point-in-time reading, droop tracking, and rolling `power_mw` / `current_ma` stats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerRailSnapshot {
    pub slot: u8,
    pub name_tag: [u8; 8],
    pub critical: bool,
    pub health: RailHealthState,
    pub nominal_mv: u16,
    pub last_voltage_mv: u16,
    /// Lowest observed rail voltage droop in millivolts (`0` before first sample).
    pub lowest_mv: u16,
    pub peak_mv: u16,
    pub last_current_ma: u16,
    pub last_power_mw: u32,
    pub samples: u32,
    pub fault_events: u32,
    pub power_mw: StageWindowStats,
    pub current_ma: StageWindowStats,
}

/// Board-wide power budget and fault summary returned by [`McuPowerRailMonitor::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PowerRailsSnapshot {
    pub registered_rails: u16,
    pub total_power_mw: u32,
    pub peak_total_power_mw: u32,
    pub poe_class_budget_mw: u32,
    pub budget_utilization_permille: u16,
    pub faulted_rail_mask: u32,
    pub brownout_imminent: bool,
    pub brownout_events: u32,
}

/// Result returned by [`McuPowerRailMonitor::record_reading`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct RailReadingOutcome {
    pub slot: u8,
    pub power_mw: u32,
    pub health: RailHealthState,
    pub total_power_mw: u32,
    pub brownout_imminent: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RailSlot<const W: usize> {
    cfg: PowerRailConfig,
    health: RailHealthState,
    has_sample: bool,
    last_voltage_mv: u16,
    lowest_mv: u16,
    peak_mv: u16,
    last_current_ma: u16,
    last_power_mw: u32,
    samples: u32,
    fault_events: u32,
    power_win: StageWindow<W>,
    current_win: StageWindow<W>,
}

impl<const W: usize> RailSlot<W> {
    const fn empty() -> Self {
        Self {
            cfg: PowerRailConfig::new("", 0, 0, 0, 0, 0, false),
            health: RailHealthState::Nominal,
            has_sample: false,
            last_voltage_mv: 0,
            lowest_mv: 0,
            peak_mv: 0,
            last_current_ma: 0,
            last_power_mw: 0,
            samples: 0,
            fault_events: 0,
            power_win: StageWindow::new(),
            current_win: StageWindow::new(),
        }
    }
}

/// Pure-32-bit rounded power calculation: `(mv * ma + 500) / 1000` (zero overflow, zero `div64`).
#[inline]
pub const fn compute_power_mw(voltage_mv: u16, current_ma: u16) -> u32 {
    ((voltage_mv as u32) * (current_ma as u32) + 500) / 1_000
}

#[inline]
const fn ratio_permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else {
        (num / den).saturating_mul(1_000)
    };
    if pm > u16::MAX as u32 {
        u16::MAX
    } else {
        pm as u16
    }
}

#[inline]
const fn step_rail_health(
    cur: RailHealthState,
    mv: u16,
    ma: u16,
    cfg: &PowerRailConfig,
) -> RailHealthState {
    let brownout_exit = cfg
        .brownout_mv
        .saturating_add(cfg.undervolt_enter_mv.saturating_sub(cfg.brownout_mv) / 2);
    let ov_exit = cfg.overvolt_mv.saturating_sub(cfg.overvolt_mv / 50);
    let oc_exit = cfg.overcurrent_ma.saturating_sub(cfg.overcurrent_ma / 20);

    if cfg.brownout_mv > 0
        && (mv <= cfg.brownout_mv
            || (matches!(cur, RailHealthState::Brownout) && mv < brownout_exit))
    {
        RailHealthState::Brownout
    } else if cfg.overvolt_mv > 0
        && (mv >= cfg.overvolt_mv || (matches!(cur, RailHealthState::Overvolt) && mv > ov_exit))
    {
        RailHealthState::Overvolt
    } else if cfg.overcurrent_ma > 0
        && (ma >= cfg.overcurrent_ma
            || (matches!(cur, RailHealthState::Overcurrent) && ma > oc_exit))
    {
        RailHealthState::Overcurrent
    } else if cfg.undervolt_enter_mv > 0
        && (mv <= cfg.undervolt_enter_mv
            || (matches!(
                cur,
                RailHealthState::UndervoltWarn | RailHealthState::Brownout
            ) && mv < cfg.undervolt_exit_mv))
    {
        RailHealthState::UndervoltWarn
    } else {
        RailHealthState::Nominal
    }
}

/// Zero-alloc `#![no_std]` multi-rail voltage, current, brownout, and PoE/USB power-budget monitor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPowerRailMonitor<
    const RAILS: usize = DEFAULT_POWER_RAILS,
    const W: usize = DEFAULT_POWER_RAIL_WINDOW,
> {
    slots: [RailSlot<W>; RAILS],
    len: usize,
    poe_class_budget_mw: u32,
    peak_total_power_mw: u32,
    brownout_events: u32,
    was_brownout_imminent: bool,
}

impl<const RAILS: usize, const W: usize> Default for McuPowerRailMonitor<RAILS, W> {
    fn default() -> Self {
        Self::new(DEFAULT_POE_CLASS_BUDGET_MW)
    }
}

impl<const RAILS: usize, const W: usize> McuPowerRailMonitor<RAILS, W> {
    /// Creates an empty monitor with `poe_class_budget_mw` board budget (`const fn`).
    pub const fn new(poe_class_budget_mw: u32) -> Self {
        Self {
            slots: [RailSlot::empty(); RAILS],
            len: 0,
            poe_class_budget_mw,
            peak_total_power_mw: 0,
            brownout_events: 0,
            was_brownout_imminent: false,
        }
    }

    #[inline]
    pub const fn registered_rails(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn poe_class_budget_mw(&self) -> u32 {
        self.poe_class_budget_mw
    }

    #[inline]
    pub fn set_poe_class_budget_mw(&mut self, budget_mw: u32) {
        self.poe_class_budget_mw = budget_mw;
    }

    /// Registers one supervised power rail and returns its slot index (`0..RAILS`).
    pub fn register_rail(&mut self, cfg: PowerRailConfig) -> Result<usize, PowerRailError> {
        if cfg.nominal_mv == 0 || cfg.brownout_mv > cfg.undervolt_enter_mv {
            return Err(PowerRailError::InvalidThresholds);
        }
        if cfg.undervolt_enter_mv > 0 && cfg.undervolt_exit_mv < cfg.undervolt_enter_mv {
            return Err(PowerRailError::InvalidThresholds);
        }
        if self.len >= RAILS {
            return Err(PowerRailError::RegistryFull);
        }
        let idx = self.len;
        self.slots[idx] = RailSlot {
            cfg,
            health: RailHealthState::Nominal,
            has_sample: false,
            last_voltage_mv: 0,
            lowest_mv: 0,
            peak_mv: 0,
            last_current_ma: 0,
            last_power_mw: 0,
            samples: 0,
            fault_events: 0,
            power_win: StageWindow::new(),
            current_win: StageWindow::new(),
        };
        self.len += 1;
        Ok(idx)
    }

    /// Ingests one `(voltage_mv, current_ma)` measurement for rail `slot`.
    pub fn record_reading(
        &mut self,
        slot: usize,
        voltage_mv: u16,
        current_ma: u16,
    ) -> Result<RailReadingOutcome, PowerRailError> {
        if slot >= self.len {
            return Err(PowerRailError::UnknownRail);
        }
        let power_mw = compute_power_mw(voltage_mv, current_ma);
        let s = &mut self.slots[slot];
        let prev_health = s.health;
        let next_health = step_rail_health(prev_health, voltage_mv, current_ma, &s.cfg);

        if !s.has_sample {
            s.has_sample = true;
            s.lowest_mv = voltage_mv;
            s.peak_mv = voltage_mv;
        } else {
            if voltage_mv < s.lowest_mv {
                s.lowest_mv = voltage_mv;
            }
            if voltage_mv > s.peak_mv {
                s.peak_mv = voltage_mv;
            }
        }
        s.last_voltage_mv = voltage_mv;
        s.last_current_ma = current_ma;
        s.last_power_mw = power_mw;
        s.health = next_health;
        s.samples = s.samples.saturating_add(1);
        if next_health.is_faulted() && next_health != prev_health {
            s.fault_events = s.fault_events.saturating_add(1);
        }
        s.power_win.record(power_mw);
        s.current_win.record(current_ma as u32);

        let total_power_mw = self.total_power_mw();
        if total_power_mw > self.peak_total_power_mw {
            self.peak_total_power_mw = total_power_mw;
        }

        let brownout_imminent = self.brownout_imminent();
        if brownout_imminent && !self.was_brownout_imminent {
            self.brownout_events = self.brownout_events.saturating_add(1);
        }
        self.was_brownout_imminent = brownout_imminent;

        Ok(RailReadingOutcome {
            slot: slot as u8,
            power_mw,
            health: next_health,
            total_power_mw,
            brownout_imminent,
        })
    }

    /// Board-wide total rail power in milliwatts (ready to feed `McuThermalPowerBudget`).
    #[inline]
    pub fn total_power_mw(&self) -> u32 {
        let mut sum = 0u32;
        let mut i = 0;
        while i < self.len {
            sum = sum.saturating_add(self.slots[i].last_power_mw);
            i += 1;
        }
        sum
    }

    /// Bitmask (`1u32 << slot`) of all rails currently in a non-`Nominal` state.
    #[inline]
    pub fn faulted_rail_mask(&self) -> u32 {
        let mut mask = 0u32;
        let mut i = 0;
        while i < self.len {
            if self.slots[i].health.is_faulted() && i < 32 {
                mask |= 1u32 << i;
            }
            i += 1;
        }
        mask
    }

    /// Returns `true` iff any `critical` rail is currently in [`RailHealthState::Brownout`].
    #[inline]
    pub fn brownout_imminent(&self) -> bool {
        let mut i = 0;
        while i < self.len {
            let s = &self.slots[i];
            if s.cfg.critical && matches!(s.health, RailHealthState::Brownout) {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Resets rolling windows, droop records, health states, and counters while keeping rails.
    pub fn reset(&mut self) {
        let mut i = 0;
        while i < self.len {
            let cfg = self.slots[i].cfg;
            self.slots[i] = RailSlot::empty();
            self.slots[i].cfg = cfg;
            i += 1;
        }
        self.peak_total_power_mw = 0;
        self.brownout_events = 0;
        self.was_brownout_imminent = false;
    }

    /// Removes all registered rails and resets all counters while keeping `poe_class_budget_mw`.
    pub fn clear_all(&mut self) {
        *self = Self::new(self.poe_class_budget_mw);
    }

    /// Returns a point-in-time snapshot of rail `slot`.
    pub fn rail_snapshot(&self, slot: usize) -> Option<PowerRailSnapshot> {
        if slot >= self.len {
            return None;
        }
        let s = &self.slots[slot];
        Some(PowerRailSnapshot {
            slot: slot as u8,
            name_tag: s.cfg.name_tag,
            critical: s.cfg.critical,
            health: s.health,
            nominal_mv: s.cfg.nominal_mv,
            last_voltage_mv: s.last_voltage_mv,
            lowest_mv: s.lowest_mv,
            peak_mv: s.peak_mv,
            last_current_ma: s.last_current_ma,
            last_power_mw: s.last_power_mw,
            samples: s.samples,
            fault_events: s.fault_events,
            power_mw: s.power_win.summary(),
            current_ma: s.current_win.summary(),
        })
    }

    /// Returns a board-wide power-budget & brownout summary snapshot.
    pub fn snapshot(&self) -> PowerRailsSnapshot {
        let total = self.total_power_mw();
        PowerRailsSnapshot {
            registered_rails: self.len.min(u16::MAX as usize) as u16,
            total_power_mw: total,
            peak_total_power_mw: self.peak_total_power_mw,
            poe_class_budget_mw: self.poe_class_budget_mw,
            budget_utilization_permille: ratio_permille_u32(total, self.poe_class_budget_mw),
            faulted_rail_mask: self.faulted_rail_mask(),
            brownout_imminent: self.brownout_imminent(),
            brownout_events: self.brownout_events,
        }
    }
}

fn write_sanitized_tag(w: &mut ByteWriter<'_>, tag: &[u8; 8]) -> Result<(), WebFrameError> {
    let mut i = 0;
    while i < tag.len() && tag[i] != 0 {
        let b = tag[i];
        let safe = if (0x20..=0x7E).contains(&b) && b != b'"' && b != b'\\' {
            b
        } else {
            b'_'
        };
        w.byte(safe)?;
        i += 1;
    }
    Ok(())
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

/// Serializes [`McuPowerRailMonitor`] board-wide power budget, brownout status, and per-rail
/// rolling `AVG / P50 / P90 / P99 / MAX` `power_mw` & `current_ma` + droop `lowest_mv` (strictly
/// omitting any `min` keys) as compact single-line JSON with zero `core::fmt`, zero floats, zero
/// `div64`, and zero heap allocations.
pub fn write_power_rails_json<const RAILS: usize, const W: usize>(
    mon: &McuPowerRailMonitor<RAILS, W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = mon.snapshot();
    let mut w = ByteWriter::new(out);

    kv_u32(
        &mut w,
        b"{\"registered_rails\":",
        snap.registered_rails as u32,
    )?;
    kv_u32(&mut w, b",\"total_power_mw\":", snap.total_power_mw)?;
    kv_u32(
        &mut w,
        b",\"peak_total_power_mw\":",
        snap.peak_total_power_mw,
    )?;
    kv_u32(
        &mut w,
        b",\"poe_class_budget_mw\":",
        snap.poe_class_budget_mw,
    )?;
    kv_u32(
        &mut w,
        b",\"budget_utilization_permille\":",
        snap.budget_utilization_permille as u32,
    )?;
    kv_u32(&mut w, b",\"faulted_rail_mask\":", snap.faulted_rail_mask)?;
    kv_bool(&mut w, b",\"brownout_imminent\":", snap.brownout_imminent)?;
    kv_u32(&mut w, b",\"brownout_events\":", snap.brownout_events)?;
    w.bytes(b",\"rails\":[")?;

    let mut i = 0;
    while i < mon.len {
        if i > 0 {
            w.byte(b',')?;
        }
        let s = &mon.slots[i];
        kv_u32(&mut w, b"{\"slot\":", i as u32)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(&mut w, &s.cfg.name_tag)?;
        kv_bool(&mut w, b"\",\"critical\":", s.cfg.critical)?;
        w.bytes(b",\"health\":\"")?;
        w.bytes(s.health.as_str().as_bytes())?;
        kv_u32(&mut w, b"\",\"nominal_mv\":", s.cfg.nominal_mv as u32)?;
        kv_u32(&mut w, b",\"last_mv\":", s.last_voltage_mv as u32)?;
        kv_u32(&mut w, b",\"lowest_mv\":", s.lowest_mv as u32)?;
        kv_u32(&mut w, b",\"peak_mv\":", s.peak_mv as u32)?;
        kv_u32(&mut w, b",\"last_ma\":", s.last_current_ma as u32)?;
        kv_u32(&mut w, b",\"last_mw\":", s.last_power_mw)?;
        kv_u32(&mut w, b",\"fault_events\":", s.fault_events)?;
        w.bytes(b",\"power_mw\":")?;
        write_window_stats_json(&mut w, &s.power_win.summary())?;
        w.bytes(b",\"current_ma\":")?;
        write_window_stats_json(&mut w, &s.current_win.summary())?;
        w.byte(b'}')?;
        i += 1;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}
