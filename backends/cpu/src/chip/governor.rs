//! Zero-alloc, zero-float, zero-64-bit-div hysteresis thermal and budget governor
//! ([`ThermalGovernor`]) for bare-metal firmware loops.
//!
//! Combines die/board temperature (`0.1 C` integer tenths, ignoring [`DeviceStats::TEMP_NA`])
//! with sustained frame deadline-miss counts to transition cleanly through
//! `Normal -> Warm -> Throttle -> Critical` and step back down only after both temperature clears
//! its hysteresis band and `recover_frames` consecutive frames finish on time.
//!
//! Never turns off or halts the pipeline: even in [`GovernorState::Critical`] it returns a
//! bounded cadence divisor (`>= 1`) and recovers automatically once conditions improve.

use super::stats::DeviceStats;
use super::str_buf::StrBuf;

/// Operating state of a [`ThermalGovernor`], ordered from least to most constrained.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum GovernorState {
    #[default]
    Normal = 0,
    Warm = 1,
    Throttle = 2,
    Critical = 3,
}

impl GovernorState {
    #[inline]
    pub const fn as_usize(self) -> usize {
        self as usize
    }

    /// Short fixed-width HUD label (`"NORM"`, `"WARM"`, `"THRT"`, `"CRIT"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "NORM",
            Self::Warm => "WARM",
            Self::Throttle => "THRT",
            Self::Critical => "CRIT",
        }
    }

    #[inline]
    const fn step_down(self) -> Self {
        match self {
            Self::Normal | Self::Warm => Self::Normal,
            Self::Throttle => Self::Warm,
            Self::Critical => Self::Throttle,
        }
    }
}

/// Thresholds, hysteresis margins, and cadence divisors for [`ThermalGovernor`].
///
/// All temperatures are in tenths of degrees Celsius (`650` = `65.0 C`). Divisors are clamped to
/// `>= 1` so pacing arithmetic can never divide by zero or halt the pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct GovernorConfig {
    /// Enter [`GovernorState::Warm`] at or above this temperature (`0.1 C`).
    pub warm_temp_c_x10: i16,
    /// Enter [`GovernorState::Throttle`] at or above this temperature (`0.1 C`).
    pub throttle_temp_c_x10: i16,
    /// Enter [`GovernorState::Critical`] at or above this temperature (`0.1 C`).
    pub critical_temp_c_x10: i16,
    /// Cool-down hysteresis margin (`0.1 C`) below the current state's entry threshold required
    /// before stepping down.
    pub temp_hysteresis_c_x10: i16,
    /// Consecutive deadline misses to enter [`GovernorState::Warm`] (`0` disables).
    pub warm_misses: u16,
    /// Consecutive deadline misses to enter [`GovernorState::Throttle`] (`0` disables).
    pub throttle_misses: u16,
    /// Consecutive deadline misses to enter [`GovernorState::Critical`] (`0` disables).
    pub critical_misses: u16,
    /// Consecutive on-time frames (while cooled below hysteresis) required to step down one state.
    pub recover_frames: u16,
    /// Cadence divisor per state (`[Normal, Warm, Throttle, Critical]`; `0` clamps to `1`).
    pub divisors: [u8; 4],
}

impl Default for GovernorConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl GovernorConfig {
    /// Conservative embedded MCU defaults:
    /// - Temps: `65.0 C` Warm, `75.0 C` Throttle, `85.0 C` Critical, `5.0 C` hysteresis
    /// - Sustained misses: `3` Warm, `8` Throttle, `20` Critical, `15` clean frames to step down
    /// - Cadence divisors: `[1, 1, 2, 4]`
    pub const DEFAULT: Self = Self {
        warm_temp_c_x10: 650,
        throttle_temp_c_x10: 750,
        critical_temp_c_x10: 850,
        temp_hysteresis_c_x10: 50,
        warm_misses: 3,
        throttle_misses: 8,
        critical_misses: 20,
        recover_frames: 15,
        divisors: [1, 1, 2, 4],
    };

    #[inline]
    pub const fn divisor_for(&self, state: GovernorState) -> u8 {
        let d = self.divisors[state.as_usize()];
        if d == 0 { 1 } else { d }
    }
}

/// Deterministic per-frame output from [`ThermalGovernor::update`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct GovernorDecision {
    /// Current governor state after applying escalation / hysteresis rules.
    pub state: GovernorState,
    /// Recommended frame cadence divisor (`>= 1`; `1` = full rate, `2` = half rate, etc.).
    pub cadence_divisor: u8,
    /// `true` if `state` changed on this update.
    pub transitioned: bool,
}

impl GovernorDecision {
    /// Scales a base frame period in microseconds by [`Self::cadence_divisor`] (saturating).
    #[inline]
    pub const fn recommended_period_us(self, base_period_us: u32) -> u32 {
        base_period_us.saturating_mul(self.cadence_divisor as u32)
    }
}

/// Zero-alloc, zero-float thermal and deadline-miss governor (`const fn` for `static` storage).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct ThermalGovernor {
    config: GovernorConfig,
    state: GovernorState,
    miss_streak: u16,
    recover_streak: u16,
    transitions: u32,
}

impl Default for ThermalGovernor {
    fn default() -> Self {
        Self::new(GovernorConfig::DEFAULT)
    }
}

impl ThermalGovernor {
    /// Creates a governor starting in [`GovernorState::Normal`]. `const fn` for `static` storage.
    pub const fn new(config: GovernorConfig) -> Self {
        Self {
            config,
            state: GovernorState::Normal,
            miss_streak: 0,
            recover_streak: 0,
            transitions: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> GovernorConfig {
        self.config
    }

    #[inline]
    pub fn set_config(&mut self, config: GovernorConfig) {
        self.config = config;
    }

    #[inline]
    pub const fn state(&self) -> GovernorState {
        self.state
    }

    #[inline]
    pub const fn cadence_divisor(&self) -> u8 {
        self.config.divisor_for(self.state)
    }

    #[inline]
    pub const fn miss_streak(&self) -> u16 {
        self.miss_streak
    }

    #[inline]
    pub const fn recover_streak(&self) -> u16 {
        self.recover_streak
    }

    #[inline]
    pub const fn transitions(&self) -> u32 {
        self.transitions
    }

    /// Evaluates one frame's temperature (`0.1 C`, pass [`DeviceStats::TEMP_NA`] if no sensor)
    /// and whether the frame missed its deadline, returning the deterministic [`GovernorDecision`].
    pub fn update(&mut self, temp_c_x10: i16, deadline_missed: bool) -> GovernorDecision {
        if deadline_missed {
            self.miss_streak = self.miss_streak.saturating_add(1);
            self.recover_streak = 0;
        } else {
            self.miss_streak = 0;
        }

        let target = self.escalation_state(temp_c_x10);
        let prev = self.state;

        if target > self.state {
            self.state = target;
            self.recover_streak = 0;
        } else if self.state != GovernorState::Normal {
            let cooled = self.is_cooled_for_step_down(temp_c_x10);
            if !deadline_missed && cooled {
                self.recover_streak = self.recover_streak.saturating_add(1);
                let needed = self.config.recover_frames.max(1);
                if self.recover_streak >= needed {
                    self.state = self.state.step_down();
                    self.recover_streak = 0;
                }
            } else {
                self.recover_streak = 0;
            }
        }

        let transitioned = self.state != prev;
        if transitioned {
            self.transitions = self.transitions.saturating_add(1);
        }
        GovernorDecision {
            state: self.state,
            cadence_divisor: self.cadence_divisor(),
            transitioned,
        }
    }

    fn escalation_state(&self, temp_c_x10: i16) -> GovernorState {
        let mut s = GovernorState::Normal;
        if temp_c_x10 != DeviceStats::TEMP_NA {
            if temp_c_x10 >= self.config.critical_temp_c_x10 {
                s = GovernorState::Critical;
            } else if temp_c_x10 >= self.config.throttle_temp_c_x10 {
                s = GovernorState::Throttle;
            } else if temp_c_x10 >= self.config.warm_temp_c_x10 {
                s = GovernorState::Warm;
            }
        }
        let miss_state = if self.config.critical_misses > 0
            && self.miss_streak >= self.config.critical_misses
        {
            GovernorState::Critical
        } else if self.config.throttle_misses > 0 && self.miss_streak >= self.config.throttle_misses
        {
            GovernorState::Throttle
        } else if self.config.warm_misses > 0 && self.miss_streak >= self.config.warm_misses {
            GovernorState::Warm
        } else {
            GovernorState::Normal
        };
        if miss_state > s { miss_state } else { s }
    }

    fn is_cooled_for_step_down(&self, temp_c_x10: i16) -> bool {
        if temp_c_x10 == DeviceStats::TEMP_NA {
            return true;
        }
        let hyst = self.config.temp_hysteresis_c_x10.max(0);
        let entry = match self.state {
            GovernorState::Normal => return true,
            GovernorState::Warm => self.config.warm_temp_c_x10,
            GovernorState::Throttle => self.config.throttle_temp_c_x10,
            GovernorState::Critical => self.config.critical_temp_c_x10,
        };
        temp_c_x10 <= entry.saturating_sub(hyst)
    }

    /// Formats a compact zero-`core::fmt` governor badge into `out`, e.g. `"GOV:THRT /2"`.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("GOV:");
        ok &= out.push_str(self.state.as_str());
        ok &= out.push_str(" /");
        ok &= out.push_u32(u32::from(self.cadence_divisor()));
        ok
    }

    /// Resets governor state, streaks, and transition counter while keeping `config`.
    pub fn reset(&mut self) {
        self.state = GovernorState::Normal;
        self.miss_streak = 0;
        self.recover_streak = 0;
        self.transitions = 0;
    }
}
