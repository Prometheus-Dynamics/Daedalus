//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! linear thermal focal-length & principal-point compensator ([`McuThermalOpticsCompensator`]).
//!
//! Tracks die/lens temperature drift relative to a factory calibration temperature
//! `ref_temp_c_x10` (tenths of a degree C, e.g. `250` = `25.0 C`) using pure 32-bit integer
//! arithmetic:
//! - Applies signed linear focal-length drift `df_ppm_per_c_x10` (ppm per `0.1 C`) and signed
//!   principal-point drift `(dcx_mpx_per_c_x10, dcy_mpx_per_c_x10)` (milli-pixels per `0.1 C`)
//!   against reference intrinsics `(fx_x10, fy_x10, cx_x10, cy_x10)`.
//! - Enforces symmetric safety bounds (`max_delta_permille`) and operating temperature bounds
//!   (`low_temp_c_x10..=high_temp_c_x10`), classifying each reading into non-latching
//!   [`ThermalOpticsHealth`] (`Nominal | Compensating | Clamped | OutOfRange`).
//! - Maintains double-buffered rolling [`RollingLogLinearHist`] distributions (`AVG / P50 / P90 /
//!   P99 / MAX` + `lifetime_max`, strictly omitting `min`) for `abs_delta_c_x10` and
//!   `focal_shift_permille`, and exports compact zero-`core::fmt` JSON via
//!   [`write_thermal_optics_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`12`, covering `0..16_383` at `base_shift=0`).
pub const DEFAULT_THERMAL_OPTICS_OCTAVES: usize = 12;
/// Default rolling window length in compensation samples (`120`).
pub const DEFAULT_THERMAL_OPTICS_WINDOW: u32 = 120;
/// Default factory reference calibration temperature (`25.0 C`).
pub const DEFAULT_REF_TEMP_C_X10: i16 = 250;
/// Default lower operating temperature bound (`-40.0 C`).
pub const DEFAULT_LOW_TEMP_C_X10: i16 = -400;
/// Default upper operating temperature bound (`+105.0 C`).
pub const DEFAULT_HIGH_TEMP_C_X10: i16 = 1_050;
/// Default deadband around `ref_temp_c_x10` considered [`ThermalOpticsHealth::Nominal`] (`5.0 C`).
pub const DEFAULT_NOMINAL_BAND_C_X10: u16 = 50;
/// Default applied focal shift magnitude (`>=`) entering [`ThermalOpticsHealth::Compensating`]
/// (`2` permille = `0.2%`).
pub const DEFAULT_COMPENSATING_PERMILLE: u16 = 2;
/// Default symmetric safety clamp for thermal intrinsic shift (`50` permille = `5.0%`).
pub const DEFAULT_MAX_DELTA_PERMILLE: u16 = 50;
/// Sentinel indicating an unavailable/disconnected temperature sensor (`i16::MIN`).
pub const THERMAL_OPTICS_TEMP_NA: i16 = i16::MIN;

const MAX_SAFE_DELTA_PERMILLE: u16 = 999;

/// Non-latching thermal optics compensation health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ThermalOpticsHealth {
    #[default]
    Nominal = 0,
    Compensating = 1,
    Clamped = 2,
    OutOfRange = 3,
}

impl ThermalOpticsHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Compensating => "compensating",
            Self::Clamped => "clamped",
            Self::OutOfRange => "out_of_range",
        }
    }
}

/// Configuration for [`McuThermalOpticsCompensator`].
///
/// Thermal coefficients use exact `0.1 C` (`c_x10`) steps matching `temp_c_x10` / `delta_c_x10`:
/// - `df_ppm_per_c_x10`: signed focal shift in ppm per `0.1 C` (e.g. `-20` = `-200 ppm/C`,
///   producing `-10_000 ppm` = `-10 permille` over a `+50.0 C` rise from `25.0 C` to `75.0 C`).
/// - `dcx_mpx_per_c_x10`, `dcy_mpx_per_c_x10`: signed principal-point shift in milli-pixels per
///   `0.1 C` (e.g. `10` = `100 mpx/C` = `0.1 px/C`, producing `+5.0 px` = `+50` tenths over
///   `+50.0 C`).
/// - `max_delta_permille`: symmetric safety bound (`0` disables clamping; clamped to `<= 999`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalOpticsConfig {
    pub ref_temp_c_x10: i16,
    pub fx_x10: u32,
    pub fy_x10: u32,
    pub cx_x10: u32,
    pub cy_x10: u32,
    pub df_ppm_per_c_x10: i32,
    pub dcx_mpx_per_c_x10: i32,
    pub dcy_mpx_per_c_x10: i32,
    pub max_delta_permille: u16,
    pub low_temp_c_x10: i16,
    pub high_temp_c_x10: i16,
    pub nominal_band_c_x10: u16,
    pub compensating_permille: u16,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for ThermalOpticsConfig {
    fn default() -> Self {
        Self::new(DEFAULT_REF_TEMP_C_X10, 6_000, 6_000, 3_200, 2_400)
    }
}

impl ThermalOpticsConfig {
    /// Creates a configuration with reference temperature and factory intrinsics `(fx, fy, cx, cy)`
    /// in tenths of a pixel, zero thermal coefficients, and default safety/operating bounds.
    pub const fn new(
        ref_temp_c_x10: i16,
        fx_x10: u32,
        fy_x10: u32,
        cx_x10: u32,
        cy_x10: u32,
    ) -> Self {
        Self {
            ref_temp_c_x10,
            fx_x10,
            fy_x10,
            cx_x10,
            cy_x10,
            df_ppm_per_c_x10: 0,
            dcx_mpx_per_c_x10: 0,
            dcy_mpx_per_c_x10: 0,
            max_delta_permille: DEFAULT_MAX_DELTA_PERMILLE,
            low_temp_c_x10: DEFAULT_LOW_TEMP_C_X10,
            high_temp_c_x10: DEFAULT_HIGH_TEMP_C_X10,
            nominal_band_c_x10: DEFAULT_NOMINAL_BAND_C_X10,
            compensating_permille: DEFAULT_COMPENSATING_PERMILLE,
            window_samples: DEFAULT_THERMAL_OPTICS_WINDOW,
            base_shift: 0,
        }
    }
}

/// Compensated camera intrinsics and diagnostics returned by
/// [`McuThermalOpticsCompensator::compensate`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompensatedIntrinsics {
    pub fx_x10: u32,
    pub fy_x10: u32,
    pub cx_x10: u32,
    pub cy_x10: u32,
    pub temp_c_x10: i16,
    pub delta_c_x10: i32,
    pub focal_shift_permille: i16,
    pub focal_shift_ppm: i32,
    pub clamped: bool,
    pub health: ThermalOpticsHealth,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThermalOpticsDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl ThermalOpticsDistStats {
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

/// Per-window or lifetime classification counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThermalOpticsCounts {
    pub samples: u32,
    pub nominal: u32,
    pub compensating: u32,
    pub clamped: u32,
    pub out_of_range: u32,
}

impl ThermalOpticsCounts {
    pub const EMPTY: Self = Self {
        samples: 0,
        nominal: 0,
        compensating: 0,
        clamped: 0,
        out_of_range: 0,
    };

    #[inline]
    fn record(&mut self, health: ThermalOpticsHealth) {
        self.samples = self.samples.saturating_add(1);
        match health {
            ThermalOpticsHealth::Nominal => self.nominal = self.nominal.saturating_add(1),
            ThermalOpticsHealth::Compensating => {
                self.compensating = self.compensating.saturating_add(1);
            }
            ThermalOpticsHealth::Clamped => self.clamped = self.clamped.saturating_add(1),
            ThermalOpticsHealth::OutOfRange => {
                self.out_of_range = self.out_of_range.saturating_add(1);
            }
        }
    }
}

/// Complete point-in-time snapshot of [`McuThermalOpticsCompensator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalOpticsSnapshot {
    pub health: ThermalOpticsHealth,
    pub ref_temp_c_x10: i16,
    pub ref_fx_x10: u32,
    pub ref_fy_x10: u32,
    pub ref_cx_x10: u32,
    pub ref_cy_x10: u32,
    pub max_delta_permille: u16,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub last: CompensatedIntrinsics,
    pub window: ThermalOpticsCounts,
    pub lifetime: ThermalOpticsCounts,
    pub abs_delta_c_x10: ThermalOpticsDistStats,
    pub focal_shift_permille: ThermalOpticsDistStats,
}

impl ThermalOpticsSnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_thermal_optics_json(self, out)
    }
}

/// Pure 32-bit exact rounded `round(base * abs_ppm / 1_000_000)` with zero 64-bit division.
///
/// Exact match to `((base as u64 * abs_ppm as u64 + 500_000) / 1_000_000) as u32` across all
/// non-overflowing `u32` inputs, saturating at `u32::MAX`.
pub const fn mul_ppm_round_u32(base: u32, abs_ppm: u32) -> u32 {
    let b_m = base / 1_000_000;
    let b_rem = base % 1_000_000;
    let p_m = abs_ppm / 1_000_000;
    let p_rem = abs_ppm % 1_000_000;

    let whole = b_m
        .saturating_mul(abs_ppm)
        .saturating_add(p_m.saturating_mul(b_rem));

    let b_k = b_rem / 1_000;
    let b_u = b_rem % 1_000;
    let p_k = p_rem / 1_000;
    let p_u = p_rem % 1_000;

    let high = b_k * p_k;
    let mid = b_k * p_u + b_u * p_k;
    let low = b_u * p_u;

    let mid_q = mid / 1_000;
    let mid_r = mid % 1_000;
    let frac_carry = (mid_r * 1_000 + low + 500_000) / 1_000_000;

    whole
        .saturating_add(high)
        .saturating_add(mid_q)
        .saturating_add(frac_carry)
}

/// Pure 32-bit symmetric half-away-from-zero signed division by a positive `u32` divisor.
#[inline]
const fn div_round_signed_i32(numer: i32, denom: u32) -> i32 {
    let mag = numer.unsigned_abs();
    let q = (mag.saturating_add(denom / 2)) / denom;
    let clamped_q = if q > i32::MAX as u32 {
        i32::MAX
    } else {
        q as i32
    };
    if numer < 0 { -clamped_q } else { clamped_q }
}

/// Applies a signed `delta` to `base`, clamping to `[floor, u32::MAX]`, and returns `(val, hit_floor)`.
#[inline]
const fn apply_signed_delta_u32(base: u32, delta: i32, floor: u32) -> (u32, bool) {
    if delta >= 0 {
        let out = base.saturating_add(delta as u32);
        if out < floor {
            (floor, true)
        } else {
            (out, false)
        }
    } else {
        let sub = delta.unsigned_abs();
        let out = base.saturating_sub(sub);
        if out < floor {
            (floor, true)
        } else {
            (out, false)
        }
    }
}

/// Zero-alloc `#![no_std]` pure-32-bit thermal focal-length & principal-point compensator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuThermalOpticsCompensator<const OCTAVES: usize = DEFAULT_THERMAL_OPTICS_OCTAVES> {
    cfg: ThermalOpticsConfig,
    last: CompensatedIntrinsics,
    active_counts: ThermalOpticsCounts,
    published_counts: ThermalOpticsCounts,
    lifetime_counts: ThermalOpticsCounts,
    abs_delta_hist: RollingLogLinearHist<OCTAVES>,
    focal_shift_hist: RollingLogLinearHist<OCTAVES>,
}

impl Default for McuThermalOpticsCompensator<DEFAULT_THERMAL_OPTICS_OCTAVES> {
    fn default() -> Self {
        Self::new(ThermalOpticsConfig::default())
    }
}

impl<const OCTAVES: usize> McuThermalOpticsCompensator<OCTAVES> {
    /// Creates a new thermal optics compensator with `cfg`.
    pub fn new(mut cfg: ThermalOpticsConfig) -> Self {
        cfg = sanitize_config(cfg);
        let initial_last = CompensatedIntrinsics {
            fx_x10: cfg.fx_x10,
            fy_x10: cfg.fy_x10,
            cx_x10: cfg.cx_x10,
            cy_x10: cfg.cy_x10,
            temp_c_x10: cfg.ref_temp_c_x10,
            delta_c_x10: 0,
            focal_shift_permille: 0,
            focal_shift_ppm: 0,
            clamped: false,
            health: if cfg.fx_x10 == 0 || cfg.fy_x10 == 0 {
                ThermalOpticsHealth::OutOfRange
            } else {
                ThermalOpticsHealth::Nominal
            },
        };
        Self {
            abs_delta_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            focal_shift_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            cfg,
            last: initial_last,
            active_counts: ThermalOpticsCounts::EMPTY,
            published_counts: ThermalOpticsCounts::EMPTY,
            lifetime_counts: ThermalOpticsCounts::EMPTY,
        }
    }

    #[inline]
    pub const fn config(&self) -> &ThermalOpticsConfig {
        &self.cfg
    }

    /// Updates calibration references, coefficients, and safety bounds live without clearing stats.
    pub fn set_config(&mut self, cfg: ThermalOpticsConfig) {
        self.cfg = sanitize_config(cfg);
    }

    #[inline]
    pub const fn last(&self) -> CompensatedIntrinsics {
        self.last
    }

    #[inline]
    pub const fn health(&self) -> ThermalOpticsHealth {
        self.last.health
    }

    /// Pure side-effect-free linear thermal compensation for `temp_c_x10` (tenths of a degree C).
    pub const fn evaluate_pure(&self, temp_c_x10: i16) -> CompensatedIntrinsics {
        let cfg = &self.cfg;
        if cfg.fx_x10 == 0 || cfg.fy_x10 == 0 || temp_c_x10 == THERMAL_OPTICS_TEMP_NA {
            return CompensatedIntrinsics {
                fx_x10: cfg.fx_x10,
                fy_x10: cfg.fy_x10,
                cx_x10: cfg.cx_x10,
                cy_x10: cfg.cy_x10,
                temp_c_x10,
                delta_c_x10: 0,
                focal_shift_permille: 0,
                focal_shift_ppm: 0,
                clamped: false,
                health: ThermalOpticsHealth::OutOfRange,
            };
        }

        let delta_c_x10 = (temp_c_x10 as i32) - (cfg.ref_temp_c_x10 as i32);
        let out_of_range = temp_c_x10 < cfg.low_temp_c_x10 || temp_c_x10 > cfg.high_temp_c_x10;
        let eff_temp = if temp_c_x10 < cfg.low_temp_c_x10 {
            cfg.low_temp_c_x10
        } else if temp_c_x10 > cfg.high_temp_c_x10 {
            cfg.high_temp_c_x10
        } else {
            temp_c_x10
        };
        let eff_delta_c_x10 = (eff_temp as i32) - (cfg.ref_temp_c_x10 as i32);

        let raw_focal_ppm = cfg.df_ppm_per_c_x10.saturating_mul(eff_delta_c_x10);
        let max_ppm_u32 = (cfg.max_delta_permille as u32) * 1_000;
        let max_ppm_i32 = max_ppm_u32 as i32;

        let mut clamped = false;
        let focal_shift_ppm = if cfg.max_delta_permille > 0 && raw_focal_ppm > max_ppm_i32 {
            clamped = true;
            max_ppm_i32
        } else if cfg.max_delta_permille > 0 && raw_focal_ppm < -max_ppm_i32 {
            clamped = true;
            -max_ppm_i32
        } else {
            raw_focal_ppm
        };

        let fx_delta_mag = mul_ppm_round_u32(cfg.fx_x10, focal_shift_ppm.unsigned_abs());
        let fy_delta_mag = mul_ppm_round_u32(cfg.fy_x10, focal_shift_ppm.unsigned_abs());
        let fx_delta = signed_mag_i32(fx_delta_mag, focal_shift_ppm < 0);
        let fy_delta = signed_mag_i32(fy_delta_mag, focal_shift_ppm < 0);

        let (fx_x10, fx_floor) = apply_signed_delta_u32(cfg.fx_x10, fx_delta, 1);
        let (fy_x10, fy_floor) = apply_signed_delta_u32(cfg.fy_x10, fy_delta, 1);
        if fx_floor || fy_floor {
            clamped = true;
        }

        let raw_dcx_x10 =
            div_round_signed_i32(cfg.dcx_mpx_per_c_x10.saturating_mul(eff_delta_c_x10), 100);
        let raw_dcy_x10 =
            div_round_signed_i32(cfg.dcy_mpx_per_c_x10.saturating_mul(eff_delta_c_x10), 100);

        let (dcx_x10, cx_clamped) = clamp_principal_shift(raw_dcx_x10, cfg.cx_x10, max_ppm_u32);
        let (dcy_x10, cy_clamped) = clamp_principal_shift(raw_dcy_x10, cfg.cy_x10, max_ppm_u32);
        if cx_clamped || cy_clamped {
            clamped = true;
        }

        let (cx_x10, cx_floor) = apply_signed_delta_u32(cfg.cx_x10, dcx_x10, 0);
        let (cy_x10, cy_floor) = apply_signed_delta_u32(cfg.cy_x10, dcy_x10, 0);
        if cx_floor || cy_floor {
            clamped = true;
        }

        let shift_pm_i32 = div_round_signed_i32(focal_shift_ppm, 1_000);
        let focal_shift_permille = if shift_pm_i32 > i16::MAX as i32 {
            i16::MAX
        } else if shift_pm_i32 < i16::MIN as i32 {
            i16::MIN
        } else {
            shift_pm_i32 as i16
        };

        let abs_delta = delta_c_x10.unsigned_abs();
        let abs_shift = focal_shift_permille.unsigned_abs();
        let health = if out_of_range {
            ThermalOpticsHealth::OutOfRange
        } else if clamped {
            ThermalOpticsHealth::Clamped
        } else if abs_delta > cfg.nominal_band_c_x10 as u32
            || (cfg.compensating_permille > 0 && abs_shift >= cfg.compensating_permille)
        {
            ThermalOpticsHealth::Compensating
        } else {
            ThermalOpticsHealth::Nominal
        };

        CompensatedIntrinsics {
            fx_x10,
            fy_x10,
            cx_x10,
            cy_x10,
            temp_c_x10,
            delta_c_x10,
            focal_shift_permille,
            focal_shift_ppm,
            clamped,
            health,
        }
    }

    /// Computes compensated camera intrinsics for `temp_c_x10` (tenths of a degree C), updates
    /// rolling `RollingLogLinearHist` stats (`abs_delta_c_x10` & `focal_shift_permille`) and
    /// window/lifetime counters, and returns [`CompensatedIntrinsics`].
    pub fn compensate(&mut self, temp_c_x10: i16) -> CompensatedIntrinsics {
        let res = self.evaluate_pure(temp_c_x10);
        self.last = res;
        self.active_counts.record(res.health);
        self.lifetime_counts.record(res.health);

        let rolled = self.abs_delta_hist.record(res.delta_c_x10.unsigned_abs());
        let _ = self
            .focal_shift_hist
            .record(u32::from(res.focal_shift_permille.unsigned_abs()));
        if rolled {
            self.published_counts = self.active_counts;
            self.active_counts = ThermalOpticsCounts::EMPTY;
        }
        res
    }

    /// Returns a point-in-time [`ThermalOpticsSnapshot`] over the active/published window.
    pub fn snapshot(&self) -> ThermalOpticsSnapshot {
        let window = if self.abs_delta_hist.windows_completed() > 0 {
            self.published_counts
        } else {
            self.active_counts
        };
        ThermalOpticsSnapshot {
            health: self.last.health,
            ref_temp_c_x10: self.cfg.ref_temp_c_x10,
            ref_fx_x10: self.cfg.fx_x10,
            ref_fy_x10: self.cfg.fy_x10,
            ref_cx_x10: self.cfg.cx_x10,
            ref_cy_x10: self.cfg.cy_x10,
            max_delta_permille: self.cfg.max_delta_permille,
            window_samples: self.cfg.window_samples,
            windows_completed: self.abs_delta_hist.windows_completed(),
            last: self.last,
            window,
            lifetime: self.lifetime_counts,
            abs_delta_c_x10: ThermalOpticsDistStats::from_rolling(&self.abs_delta_hist),
            focal_shift_permille: ThermalOpticsDistStats::from_rolling(&self.focal_shift_hist),
        }
    }

    /// Clears all rolling histograms and counters while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_thermal_optics_json(&snap, out)
    }
}

const fn sanitize_config(mut cfg: ThermalOpticsConfig) -> ThermalOpticsConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.max_delta_permille > MAX_SAFE_DELTA_PERMILLE {
        cfg.max_delta_permille = MAX_SAFE_DELTA_PERMILLE;
    }
    if cfg.low_temp_c_x10 > cfg.high_temp_c_x10 {
        let tmp = cfg.low_temp_c_x10;
        cfg.low_temp_c_x10 = cfg.high_temp_c_x10;
        cfg.high_temp_c_x10 = tmp;
    }
    cfg
}

#[inline]
const fn signed_mag_i32(mag: u32, neg: bool) -> i32 {
    let clamped = if mag > i32::MAX as u32 {
        i32::MAX
    } else {
        mag as i32
    };
    if neg { -clamped } else { clamped }
}

#[inline]
const fn clamp_principal_shift(raw_delta: i32, base_x10: u32, max_ppm: u32) -> (i32, bool) {
    if max_ppm == 0 || base_x10 == 0 {
        return (raw_delta, false);
    }
    let limit_u32 = mul_ppm_round_u32(base_x10, max_ppm);
    let limit = if limit_u32 > i32::MAX as u32 {
        i32::MAX
    } else {
        limit_u32 as i32
    };
    if raw_delta > limit {
        (limit, true)
    } else if raw_delta < -limit {
        (-limit, true)
    } else {
        (raw_delta, false)
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_counts(w: &mut ByteWriter<'_>, c: &ThermalOpticsCounts) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", c.samples)?;
    kv_u32(w, b",\"nominal\":", c.nominal)?;
    kv_u32(w, b",\"compensating\":", c.compensating)?;
    kv_u32(w, b",\"clamped\":", c.clamped)?;
    kv_u32(w, b",\"out_of_range\":", c.out_of_range)?;
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &ThermalOpticsDistStats) -> Result<(), WebFrameError> {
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
/// [`ThermalOpticsSnapshot`] (strictly omitting any `min` keys).
pub fn write_thermal_optics_json(
    snap: &ThermalOpticsSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    kv_i32(w, b"\",\"ref_temp_c_x10\":", i32::from(snap.ref_temp_c_x10))?;
    kv_u32(
        w,
        b",\"max_delta_permille\":",
        u32::from(snap.max_delta_permille),
    )?;
    kv_u32(w, b",\"window_samples\":", snap.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", snap.windows_completed)?;

    kv_u32(w, b",\"ref\":{\"fx_x10\":", snap.ref_fx_x10)?;
    kv_u32(w, b",\"fy_x10\":", snap.ref_fy_x10)?;
    kv_u32(w, b",\"cx_x10\":", snap.ref_cx_x10)?;
    kv_u32(w, b",\"cy_x10\":", snap.ref_cy_x10)?;

    kv_i32(
        w,
        b"},\"last\":{\"temp_c_x10\":",
        i32::from(snap.last.temp_c_x10),
    )?;
    kv_i32(w, b",\"delta_c_x10\":", snap.last.delta_c_x10)?;
    kv_u32(w, b",\"fx_x10\":", snap.last.fx_x10)?;
    kv_u32(w, b",\"fy_x10\":", snap.last.fy_x10)?;
    kv_u32(w, b",\"cx_x10\":", snap.last.cx_x10)?;
    kv_u32(w, b",\"cy_x10\":", snap.last.cy_x10)?;
    kv_i32(
        w,
        b",\"focal_shift_permille\":",
        i32::from(snap.last.focal_shift_permille),
    )?;
    kv_i32(w, b",\"focal_shift_ppm\":", snap.last.focal_shift_ppm)?;
    w.bytes(b",\"clamped\":")?;
    w.bool_lit(snap.last.clamped)?;
    w.bytes(b",\"health\":\"")?;
    w.bytes(snap.last.health.as_str().as_bytes())?;

    w.bytes(b"\"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"abs_delta_c_x10\":")?;
    write_dist(w, &snap.abs_delta_c_x10)?;
    w.bytes(b",\"focal_shift_permille\":")?;
    write_dist(w, &snap.focal_shift_permille)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
