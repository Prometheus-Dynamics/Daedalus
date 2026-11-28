//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! camera-intrinsics & online focal-length estimator integrity monitor
//! ([`McuCalibrationIntegrityMonitor`]).
//!
//! Tracks baseline vs. live `fx_x100 / fy_x100`, pure-32-bit `focal_drift_permille`, 48-cell
//! (8x6) spatial `coverage_mask: u64` + `coverage_permille`, lockstep rolling `samples_accepted`
//! / `samples_rejected` / `outlier_rate_permille`, rolling `LogLinearHist` `reproj_err_x100_px`
//! (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`), non-latching
//! [`CalibIntegrityVerdict`], and `/v1/calibration/integrity` JSON via
//! [`write_calibration_integrity_json`].

use super::log_linear_hist::LogLinearHist;
use super::mcu_vision_session::popcount_u64;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_CALIB_INTEGRITY_OCTAVES: usize = 16;
pub const DEFAULT_CALIB_INTEGRITY_WINDOW: u32 = 120;
pub const CALIB_INTEGRITY_GRID_COLS: u8 = 8;
pub const CALIB_INTEGRITY_GRID_ROWS: u8 = 6;
pub const CALIB_INTEGRITY_GRID_CELLS: u8 = 48;
pub const CALIB_INTEGRITY_COVERAGE_MASK: u64 = (1u64 << 48) - 1;

pub const DEFAULT_CALIB_BASELINE_FX_X100: u32 = 60_000;
pub const DEFAULT_CALIB_BASELINE_FY_X100: u32 = 60_000;
pub const DEFAULT_CALIB_SAMPLES_TARGET: u32 = 24;
pub const DEFAULT_CALIB_COVERAGE_PERMILLE: u16 = 500;
pub const DEFAULT_CONVERGING_FOCAL_PERMILLE: u16 = 20;
pub const DEFAULT_DRIFT_ALERT_FOCAL_PERMILLE: u16 = 50;
pub const DEFAULT_CONVERGING_REPROJ_P99_X100: u32 = 120;
pub const DEFAULT_DRIFT_ALERT_REPROJ_P99_X100: u32 = 250;
pub const DEFAULT_CONVERGING_OUTLIER_PERMILLE: u16 = 150;
pub const DEFAULT_DRIFT_ALERT_OUTLIER_PERMILLE: u16 = 350;
pub const DEFAULT_OUTLIER_EVAL_FLOOR: u32 = 8;

/// Returns the bit mask for an 8x6 spatial calibration grid cell `(col, row)` (`0` if out of range).
pub const fn calib_grid_cell_bit(col: u8, row: u8) -> u64 {
    if col < CALIB_INTEGRITY_GRID_COLS && row < CALIB_INTEGRITY_GRID_ROWS {
        1u64 << ((row as u32) * (CALIB_INTEGRITY_GRID_COLS as u32) + (col as u32))
    } else {
        0
    }
}

/// Non-latching calibration integrity verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CalibIntegrityVerdict {
    Calibrated = 0,
    #[default]
    Converging = 1,
    DriftAlert = 2,
}

impl CalibIntegrityVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Calibrated => "calibrated",
            Self::Converging => "converging",
            Self::DriftAlert => "drift_alert",
        }
    }
}

/// Configuration for [`McuCalibrationIntegrityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibIntegrityConfig {
    pub baseline_fx_x100: u32,
    pub baseline_fy_x100: u32,
    pub window_samples: u32,
    pub base_shift: u8,
    pub calibrated_samples_target: u32,
    pub calibrated_coverage_permille: u16,
    pub converging_focal_permille: u16,
    pub drift_alert_focal_permille: u16,
    pub converging_reproj_p99_x100: u32,
    pub drift_alert_reproj_p99_x100: u32,
    pub converging_outlier_permille: u16,
    pub drift_alert_outlier_permille: u16,
    pub outlier_eval_floor: u32,
}

impl Default for CalibIntegrityConfig {
    fn default() -> Self {
        Self::new(
            DEFAULT_CALIB_BASELINE_FX_X100,
            DEFAULT_CALIB_BASELINE_FY_X100,
        )
    }
}

impl CalibIntegrityConfig {
    pub const fn new(baseline_fx_x100: u32, baseline_fy_x100: u32) -> Self {
        Self {
            baseline_fx_x100,
            baseline_fy_x100,
            window_samples: DEFAULT_CALIB_INTEGRITY_WINDOW,
            base_shift: 0,
            calibrated_samples_target: DEFAULT_CALIB_SAMPLES_TARGET,
            calibrated_coverage_permille: DEFAULT_CALIB_COVERAGE_PERMILLE,
            converging_focal_permille: DEFAULT_CONVERGING_FOCAL_PERMILLE,
            drift_alert_focal_permille: DEFAULT_DRIFT_ALERT_FOCAL_PERMILLE,
            converging_reproj_p99_x100: DEFAULT_CONVERGING_REPROJ_P99_X100,
            drift_alert_reproj_p99_x100: DEFAULT_DRIFT_ALERT_REPROJ_P99_X100,
            converging_outlier_permille: DEFAULT_CONVERGING_OUTLIER_PERMILLE,
            drift_alert_outlier_permille: DEFAULT_DRIFT_ALERT_OUTLIER_PERMILLE,
            outlier_eval_floor: DEFAULT_OUTLIER_EVAL_FLOOR,
        }
    }
}

/// One live calibration / intrinsics estimator sample fed into [`McuCalibrationIntegrityMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibIntegritySample {
    /// Live estimated horizontal focal length (`fx * 100`); `0` preserves previous live value.
    pub live_fx_x100: u32,
    /// Live estimated vertical focal length (`fy * 100`); `0` preserves previous live value.
    pub live_fy_x100: u32,
    /// Reprojection residual in hundredths of a pixel (`reproj_err_px * 100`).
    pub reproj_err_x100_px: u32,
    /// Observed spatial cells in the 8x6 grid (bits `0..48`; upper bits masked off).
    pub cell_mask: u64,
    /// `true` if accepted as an inlier; `false` if rejected as an outlier.
    pub accepted: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibIntegrityDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CalibIntegrityDistStats {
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

/// Complete point-in-time snapshot of [`McuCalibrationIntegrityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibIntegritySnapshot {
    pub verdict: CalibIntegrityVerdict,
    pub baseline_fx_x100: u32,
    pub baseline_fy_x100: u32,
    pub live_fx_x100: u32,
    pub live_fy_x100: u32,
    pub fx_drift_permille: u16,
    pub fy_drift_permille: u16,
    pub focal_drift_permille: u16,
    pub lifetime_max_focal_drift_permille: u16,
    pub coverage_mask: u64,
    pub covered_cells: u8,
    pub coverage_permille: u16,
    pub samples_accepted: u32,
    pub samples_rejected: u32,
    pub outlier_rate_permille: u16,
    pub lifetime_accepted: u32,
    pub lifetime_rejected: u32,
    pub windows_completed: u32,
    pub reproj_err_x100_px: CalibIntegrityDistStats,
}

impl CalibIntegritySnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calibration_integrity_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` camera-intrinsics & online focal-length integrity monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCalibrationIntegrityMonitor<const OCTAVES: usize = DEFAULT_CALIB_INTEGRITY_OCTAVES> {
    cfg: CalibIntegrityConfig,
    live_fx_x100: u32,
    live_fy_x100: u32,
    lifetime_max_focal_drift_permille: u16,
    coverage_mask: u64,
    active_accepted: u32,
    active_rejected: u32,
    published_accepted: u32,
    published_rejected: u32,
    lifetime_accepted: u32,
    lifetime_rejected: u32,
    windows_completed: u32,
    reproj_lifetime_max_x100_px: u32,
    active_reproj: LogLinearHist<OCTAVES>,
    published_reproj: LogLinearHist<OCTAVES>,
}

impl Default for McuCalibrationIntegrityMonitor<DEFAULT_CALIB_INTEGRITY_OCTAVES> {
    fn default() -> Self {
        Self::new(CalibIntegrityConfig::default())
    }
}

impl<const OCTAVES: usize> McuCalibrationIntegrityMonitor<OCTAVES> {
    pub const fn new(cfg: CalibIntegrityConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            live_fx_x100: 0,
            live_fy_x100: 0,
            lifetime_max_focal_drift_permille: 0,
            coverage_mask: 0,
            active_accepted: 0,
            active_rejected: 0,
            published_accepted: 0,
            published_rejected: 0,
            lifetime_accepted: 0,
            lifetime_rejected: 0,
            windows_completed: 0,
            reproj_lifetime_max_x100_px: 0,
            active_reproj: h,
            published_reproj: h,
        }
    }

    pub const fn config(&self) -> &CalibIntegrityConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: CalibIntegrityConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn set_baseline_intrinsics(&mut self, baseline_fx_x100: u32, baseline_fy_x100: u32) {
        self.cfg.baseline_fx_x100 = baseline_fx_x100;
        self.cfg.baseline_fy_x100 = baseline_fy_x100;
    }

    pub fn clear_coverage(&mut self) {
        self.coverage_mask = 0;
    }

    pub fn record_observation(&mut self, sample: CalibIntegritySample) -> CalibIntegrityVerdict {
        if sample.live_fx_x100 > 0 {
            self.live_fx_x100 = sample.live_fx_x100;
        }
        if sample.live_fy_x100 > 0 {
            self.live_fy_x100 = sample.live_fy_x100;
        }
        let (_, _, focal_drift) = self.focal_drifts();
        if focal_drift > self.lifetime_max_focal_drift_permille {
            self.lifetime_max_focal_drift_permille = focal_drift;
        }
        if sample.accepted {
            self.coverage_mask |= sample.cell_mask & CALIB_INTEGRITY_COVERAGE_MASK;
            self.active_accepted = self.active_accepted.saturating_add(1);
            self.lifetime_accepted = self.lifetime_accepted.saturating_add(1);
            self.active_reproj.record(sample.reproj_err_x100_px);
            if sample.reproj_err_x100_px > self.reproj_lifetime_max_x100_px {
                self.reproj_lifetime_max_x100_px = sample.reproj_err_x100_px;
            }
        } else {
            self.active_rejected = self.active_rejected.saturating_add(1);
            self.lifetime_rejected = self.lifetime_rejected.saturating_add(1);
        }

        let active_total = self.active_accepted.saturating_add(self.active_rejected);
        if active_total >= self.cfg.window_samples {
            self.published_accepted = self.active_accepted;
            self.published_rejected = self.active_rejected;
            self.published_reproj = self.active_reproj;
            self.active_accepted = 0;
            self.active_rejected = 0;
            self.active_reproj.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }
        self.verdict()
    }

    pub fn verdict(&self) -> CalibIntegrityVerdict {
        let (_, _, focal_drift) = self.focal_drifts();
        let (_, cov_pm) = self.coverage_stats();
        let (win_acc, win_rej, hist) = self.effective_window();
        self.classify(focal_drift, cov_pm, win_acc, win_rej, hist)
    }

    pub fn snapshot(&self) -> CalibIntegritySnapshot {
        let (fx_drift, fy_drift, focal_drift) = self.focal_drifts();
        let (covered_cells, coverage_permille) = self.coverage_stats();
        let (win_acc, win_rej, hist) = self.effective_window();
        let outlier_rate_permille = permille_u32(win_rej, win_acc.saturating_add(win_rej));
        let verdict = self.classify(focal_drift, coverage_permille, win_acc, win_rej, hist);
        CalibIntegritySnapshot {
            verdict,
            baseline_fx_x100: self.cfg.baseline_fx_x100,
            baseline_fy_x100: self.cfg.baseline_fy_x100,
            live_fx_x100: self.live_fx_x100,
            live_fy_x100: self.live_fy_x100,
            fx_drift_permille: fx_drift,
            fy_drift_permille: fy_drift,
            focal_drift_permille: focal_drift,
            lifetime_max_focal_drift_permille: self.lifetime_max_focal_drift_permille,
            coverage_mask: self.coverage_mask,
            covered_cells,
            coverage_permille,
            samples_accepted: win_acc,
            samples_rejected: win_rej,
            outlier_rate_permille,
            lifetime_accepted: self.lifetime_accepted,
            lifetime_rejected: self.lifetime_rejected,
            windows_completed: self.windows_completed,
            reproj_err_x100_px: CalibIntegrityDistStats::from_hist(
                hist,
                self.reproj_lifetime_max_x100_px,
            ),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calibration_integrity_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (u32, u32, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (
                self.published_accepted,
                self.published_rejected,
                &self.published_reproj,
            )
        } else {
            (
                self.active_accepted,
                self.active_rejected,
                &self.active_reproj,
            )
        }
    }

    const fn focal_drifts(&self) -> (u16, u16, u16) {
        let fx = if self.cfg.baseline_fx_x100 == 0 || self.live_fx_x100 == 0 {
            0
        } else {
            permille_u32(
                self.live_fx_x100.abs_diff(self.cfg.baseline_fx_x100),
                self.cfg.baseline_fx_x100,
            )
        };
        let fy = if self.cfg.baseline_fy_x100 == 0 || self.live_fy_x100 == 0 {
            0
        } else {
            permille_u32(
                self.live_fy_x100.abs_diff(self.cfg.baseline_fy_x100),
                self.cfg.baseline_fy_x100,
            )
        };
        let worst = if fx >= fy { fx } else { fy };
        (fx, fy, worst)
    }

    const fn coverage_stats(&self) -> (u8, u16) {
        let cells = popcount_u64(self.coverage_mask & CALIB_INTEGRITY_COVERAGE_MASK);
        let pm = permille_u32(cells as u32, CALIB_INTEGRITY_GRID_CELLS as u32);
        (cells, pm)
    }

    fn classify(
        &self,
        focal_drift: u16,
        coverage_pm: u16,
        win_acc: u32,
        win_rej: u32,
        hist: &LogLinearHist<OCTAVES>,
    ) -> CalibIntegrityVerdict {
        let win_total = win_acc.saturating_add(win_rej);
        let outlier_pm = permille_u32(win_rej, win_total);
        let has_reproj = hist.count() > 0;
        let reproj_p99 = hist.p99_us();

        if focal_drift >= self.cfg.drift_alert_focal_permille
            || (has_reproj && reproj_p99 >= self.cfg.drift_alert_reproj_p99_x100)
            || (win_total >= self.cfg.outlier_eval_floor
                && outlier_pm >= self.cfg.drift_alert_outlier_permille)
        {
            return CalibIntegrityVerdict::DriftAlert;
        }

        let has_intrinsics = self.cfg.baseline_fx_x100 > 0
            && self.cfg.baseline_fy_x100 > 0
            && self.live_fx_x100 > 0
            && self.live_fy_x100 > 0;
        let quorum_met = self.lifetime_accepted >= self.cfg.calibrated_samples_target
            && coverage_pm >= self.cfg.calibrated_coverage_permille;
        let within_tight = focal_drift < self.cfg.converging_focal_permille
            && (!has_reproj || reproj_p99 < self.cfg.converging_reproj_p99_x100)
            && (win_total < self.cfg.outlier_eval_floor
                || outlier_pm < self.cfg.converging_outlier_permille);

        if has_intrinsics && quorum_met && within_tight {
            CalibIntegrityVerdict::Calibrated
        } else {
            CalibIntegrityVerdict::Converging
        }
    }
}

const fn sanitize_config(mut cfg: CalibIntegrityConfig) -> CalibIntegrityConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.calibrated_coverage_permille > 1_000 {
        cfg.calibrated_coverage_permille = 1_000;
    }
    if cfg.converging_focal_permille > 1_000 {
        cfg.converging_focal_permille = 1_000;
    }
    if cfg.drift_alert_focal_permille > 1_000 {
        cfg.drift_alert_focal_permille = 1_000;
    }
    if cfg.drift_alert_focal_permille < cfg.converging_focal_permille {
        cfg.drift_alert_focal_permille = cfg.converging_focal_permille;
    }
    if cfg.drift_alert_reproj_p99_x100 < cfg.converging_reproj_p99_x100 {
        cfg.drift_alert_reproj_p99_x100 = cfg.converging_reproj_p99_x100;
    }
    if cfg.converging_outlier_permille > 1_000 {
        cfg.converging_outlier_permille = 1_000;
    }
    if cfg.drift_alert_outlier_permille > 1_000 {
        cfg.drift_alert_outlier_permille = 1_000;
    }
    if cfg.drift_alert_outlier_permille < cfg.converging_outlier_permille {
        cfg.drift_alert_outlier_permille = cfg.converging_outlier_permille;
    }
    if cfg.outlier_eval_floor == 0 {
        cfg.outlier_eval_floor = 1;
    }
    cfg
}

const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= u32::MAX / 1_000 {
        (part * 1_000) / total
    } else if part <= u32::MAX / 100 {
        let p100 = part * 100;
        let q = p100 / total;
        let r = p100 % total;
        q.saturating_mul(10)
            .saturating_add(r.saturating_mul(10) / total)
    } else {
        ((part >> 10) * 1_000) / (total >> 10)
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn write_hex_u48(w: &mut ByteWriter<'_>, mask: u64) -> Result<(), WebFrameError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let masked = mask & CALIB_INTEGRITY_COVERAGE_MASK;
    w.bytes(b"0x")?;
    let mut shift = 44u32;
    loop {
        let nib = ((masked >> shift) & 0x0F) as usize;
        w.byte(HEX[nib])?;
        if shift == 0 {
            break;
        }
        shift -= 4;
    }
    Ok(())
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`CalibIntegritySnapshot`] suitable for `/v1/calibration/integrity` (strictly omitting any
/// `min` keys).
pub fn write_calibration_integrity_json(
    snap: &CalibIntegritySnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.reproj_err_x100_px;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"baseline_fx_x100\":", snap.baseline_fx_x100),
            (b",\"baseline_fy_x100\":", snap.baseline_fy_x100),
            (b",\"live_fx_x100\":", snap.live_fx_x100),
            (b",\"live_fy_x100\":", snap.live_fy_x100),
            (
                b",\"fx_drift_permille\":",
                u32::from(snap.fx_drift_permille),
            ),
            (
                b",\"fy_drift_permille\":",
                u32::from(snap.fy_drift_permille),
            ),
            (
                b",\"focal_drift_permille\":",
                u32::from(snap.focal_drift_permille),
            ),
            (
                b",\"lifetime_max_focal_drift_permille\":",
                u32::from(snap.lifetime_max_focal_drift_permille),
            ),
            (b",\"covered_cells\":", u32::from(snap.covered_cells)),
            (
                b",\"coverage_permille\":",
                u32::from(snap.coverage_permille),
            ),
        ],
    )?;
    w.bytes(b",\"coverage_mask_hex\":\"")?;
    write_hex_u48(w, snap.coverage_mask)?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"samples_accepted\":", snap.samples_accepted),
            (b",\"samples_rejected\":", snap.samples_rejected),
            (
                b",\"outlier_rate_permille\":",
                u32::from(snap.outlier_rate_permille),
            ),
            (b",\"lifetime_accepted\":", snap.lifetime_accepted),
            (b",\"lifetime_rejected\":", snap.lifetime_rejected),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"reproj_err_x100_px\":{\"samples\":", d.samples),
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
