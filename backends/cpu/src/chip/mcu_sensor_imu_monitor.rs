//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! 6-DoF inertial sensor vibration & camera motion-blur gating monitor
//! ([`McuSensorImuMonitor`]).
//!
//! Tracks lockstep rolling `samples_ok`, `fifo_overflow_count`, `read_error_count`,
//! `sample_rate_hz`, pure-32-bit `motion_blur_risk_permille`, rolling `LogLinearHist`
//! distributions for `gyro_peak_mdps` and `accel_jitter_mg` (`AVG/P50/P90/P99/MAX` +
//! `lifetime_max`, strictly omitting `min`), non-latching [`ImuHealthVerdict`], and
//! `/v1/imu/health` JSON via [`write_sensor_imu_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::mcu_pose_stability::isqrt_u32;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_IMU_OCTAVES: usize = 16;
pub const DEFAULT_IMU_WINDOW: u32 = 120;
pub const DEFAULT_IMU_TARGET_RATE_HZ: u16 = 200;
pub const DEFAULT_IMU_GRAVITY_MG: u32 = 1_000;
pub const DEFAULT_IMU_VIB_GYRO_P99_MDPS: u32 = 45_000;
pub const DEFAULT_IMU_FAULT_GYRO_P99_MDPS: u32 = 250_000;
pub const DEFAULT_IMU_VIB_ACCEL_JITTER_P99_MG: u32 = 350;
pub const DEFAULT_IMU_FAULT_ACCEL_JITTER_P99_MG: u32 = 1_500;
pub const DEFAULT_IMU_VIB_BLUR_RISK_PERMILLE: u16 = 350;
pub const DEFAULT_IMU_FAULT_FIFO_OVERFLOWS: u32 = 4;
pub const DEFAULT_IMU_FAULT_READ_ERRORS: u32 = 4;

/// Returns `max(|x|, |y|, |z|)` in pure 32-bit unsigned arithmetic.
pub const fn imu_peak_axis_u32(x: i32, y: i32, z: i32) -> u32 {
    let ax = x.unsigned_abs();
    let ay = y.unsigned_abs();
    let az = z.unsigned_abs();
    let m = if ax >= ay { ax } else { ay };
    if az >= m { az } else { m }
}

/// Computes `| ||(ax, ay, az)||_2 - 1000 mg |` in pure 32-bit integer arithmetic (zero float,
/// zero `div64`), scaling down safely if any component exceeds 20,000 mg.
pub const fn imu_accel_jitter_from_xyz_mg(ax_mg: i32, ay_mg: i32, az_mg: i32) -> u32 {
    let mut x = ax_mg.unsigned_abs();
    let mut y = ay_mg.unsigned_abs();
    let mut z = az_mg.unsigned_abs();
    let mut shift = 0u32;
    while x > 20_000 || y > 20_000 || z > 20_000 {
        x >>= 1;
        y >>= 1;
        z >>= 1;
        shift += 1;
    }
    let sum_sq = x
        .saturating_mul(x)
        .saturating_add(y.saturating_mul(y))
        .saturating_add(z.saturating_mul(z));
    let root = isqrt_u32(sum_sq);
    let norm = if shift >= 32 || root > (u32::MAX >> shift) {
        u32::MAX
    } else {
        root << shift
    };
    norm.abs_diff(DEFAULT_IMU_GRAVITY_MG)
}

/// Non-latching 6-DoF inertial sensor vibration & health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ImuHealthVerdict {
    #[default]
    Steady = 0,
    Vibrating = 1,
    Faulted = 2,
}

impl ImuHealthVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Steady => "steady",
            Self::Vibrating => "vibrating",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuSensorImuMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorImuConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub target_rate_hz: u16,
    pub vib_gyro_p99_mdps: u32,
    pub fault_gyro_p99_mdps: u32,
    pub vib_accel_jitter_p99_mg: u32,
    pub fault_accel_jitter_p99_mg: u32,
    pub vib_blur_risk_permille: u16,
    pub fault_fifo_overflows: u32,
    pub fault_read_errors: u32,
}

impl Default for SensorImuConfig {
    fn default() -> Self {
        Self::new(DEFAULT_IMU_TARGET_RATE_HZ)
    }
}

impl SensorImuConfig {
    pub const fn new(target_rate_hz: u16) -> Self {
        Self {
            window_samples: DEFAULT_IMU_WINDOW,
            base_shift: 0,
            target_rate_hz,
            vib_gyro_p99_mdps: DEFAULT_IMU_VIB_GYRO_P99_MDPS,
            fault_gyro_p99_mdps: DEFAULT_IMU_FAULT_GYRO_P99_MDPS,
            vib_accel_jitter_p99_mg: DEFAULT_IMU_VIB_ACCEL_JITTER_P99_MG,
            fault_accel_jitter_p99_mg: DEFAULT_IMU_FAULT_ACCEL_JITTER_P99_MG,
            vib_blur_risk_permille: DEFAULT_IMU_VIB_BLUR_RISK_PERMILLE,
            fault_fifo_overflows: DEFAULT_IMU_FAULT_FIFO_OVERFLOWS,
            fault_read_errors: DEFAULT_IMU_FAULT_READ_ERRORS,
        }
    }
}

/// One 6-DoF IMU telemetry sample fed into [`McuSensorImuMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImuMotionSample {
    /// Peak angular velocity magnitude in milli-degrees per second (`mdps`).
    pub gyro_peak_mdps: u32,
    /// Acceleration magnitude deviation from 1g in milli-g (`mg`).
    pub accel_jitter_mg: u32,
    /// Observed sensor sample rate in Hz (`0` keeps the previous rate).
    pub sample_rate_hz: u16,
    /// `true` if the sensor FIFO overflowed during this interval.
    pub fifo_overflow: bool,
    /// `true` if the bus transfer succeeded; `false` on read/CRC/NACK error.
    pub read_ok: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImuDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl ImuDistStats {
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

/// Complete point-in-time snapshot of [`McuSensorImuMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SensorImuSnapshot {
    pub verdict: ImuHealthVerdict,
    pub samples_ok: u32,
    pub fifo_overflow_count: u32,
    pub read_error_count: u32,
    pub lifetime_samples_ok: u32,
    pub lifetime_fifo_overflows: u32,
    pub lifetime_read_errors: u32,
    pub sample_rate_hz: u16,
    pub motion_blur_risk_permille: u16,
    pub windows_completed: u32,
    pub gyro_peak_mdps: ImuDistStats,
    pub accel_jitter_mg: ImuDistStats,
}

impl SensorImuSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_sensor_imu_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ImuWindowCounts {
    samples: u32,
    samples_ok: u32,
    fifo_overflows: u32,
    read_errors: u32,
}

impl ImuWindowCounts {
    const ZERO: Self = Self {
        samples: 0,
        samples_ok: 0,
        fifo_overflows: 0,
        read_errors: 0,
    };
}

/// Zero-alloc `#![no_std]` 6-DoF inertial vibration & camera motion-blur gating monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuSensorImuMonitor<const OCTAVES: usize = DEFAULT_IMU_OCTAVES> {
    cfg: SensorImuConfig,
    sample_rate_hz: u16,
    lifetime_samples_ok: u32,
    lifetime_fifo_overflows: u32,
    lifetime_read_errors: u32,
    windows_completed: u32,
    gyro_lifetime_max_mdps: u32,
    accel_lifetime_max_mg: u32,
    active: ImuWindowCounts,
    published: ImuWindowCounts,
    active_gyro: LogLinearHist<OCTAVES>,
    published_gyro: LogLinearHist<OCTAVES>,
    active_accel: LogLinearHist<OCTAVES>,
    published_accel: LogLinearHist<OCTAVES>,
}

impl Default for McuSensorImuMonitor<DEFAULT_IMU_OCTAVES> {
    fn default() -> Self {
        Self::new(SensorImuConfig::default())
    }
}

impl<const OCTAVES: usize> McuSensorImuMonitor<OCTAVES> {
    pub const fn new(cfg: SensorImuConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            sample_rate_hz: cfg.target_rate_hz,
            lifetime_samples_ok: 0,
            lifetime_fifo_overflows: 0,
            lifetime_read_errors: 0,
            windows_completed: 0,
            gyro_lifetime_max_mdps: 0,
            accel_lifetime_max_mg: 0,
            active: ImuWindowCounts::ZERO,
            published: ImuWindowCounts::ZERO,
            active_gyro: h,
            published_gyro: h,
            active_accel: h,
            published_accel: h,
        }
    }

    pub const fn config(&self) -> &SensorImuConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: SensorImuConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn record_sample(&mut self, sample: ImuMotionSample) -> ImuHealthVerdict {
        if sample.sample_rate_hz > 0 {
            self.sample_rate_hz = sample.sample_rate_hz;
        }
        self.active.samples = self.active.samples.saturating_add(1);
        if sample.fifo_overflow {
            self.active.fifo_overflows = self.active.fifo_overflows.saturating_add(1);
            self.lifetime_fifo_overflows = self.lifetime_fifo_overflows.saturating_add(1);
        }
        if sample.read_ok {
            self.active.samples_ok = self.active.samples_ok.saturating_add(1);
            self.lifetime_samples_ok = self.lifetime_samples_ok.saturating_add(1);
            self.active_gyro.record(sample.gyro_peak_mdps);
            self.active_accel.record(sample.accel_jitter_mg);
            if sample.gyro_peak_mdps > self.gyro_lifetime_max_mdps {
                self.gyro_lifetime_max_mdps = sample.gyro_peak_mdps;
            }
            if sample.accel_jitter_mg > self.accel_lifetime_max_mg {
                self.accel_lifetime_max_mg = sample.accel_jitter_mg;
            }
        } else {
            self.active.read_errors = self.active.read_errors.saturating_add(1);
            self.lifetime_read_errors = self.lifetime_read_errors.saturating_add(1);
        }

        if self.active.samples >= self.cfg.window_samples {
            self.published = self.active;
            self.published_gyro = self.active_gyro;
            self.published_accel = self.active_accel;
            self.active = ImuWindowCounts::ZERO;
            self.active_gyro.reset();
            self.active_accel.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn verdict(&self) -> ImuHealthVerdict {
        let (win, gyro_h, accel_h) = self.effective_window();
        let blur_risk = self.compute_blur_risk(gyro_h, accel_h);
        let has_gyro = gyro_h.count() > 0;
        let has_accel = accel_h.count() > 0;
        let gyro_p99 = gyro_h.p99_us();
        let accel_p99 = accel_h.p99_us();

        if (self.cfg.fault_fifo_overflows > 0
            && win.fifo_overflows >= self.cfg.fault_fifo_overflows)
            || (self.cfg.fault_read_errors > 0 && win.read_errors >= self.cfg.fault_read_errors)
            || (has_gyro && gyro_p99 >= self.cfg.fault_gyro_p99_mdps)
            || (has_accel && accel_p99 >= self.cfg.fault_accel_jitter_p99_mg)
        {
            return ImuHealthVerdict::Faulted;
        }
        if win.fifo_overflows > 0
            || win.read_errors > 0
            || blur_risk >= self.cfg.vib_blur_risk_permille
            || (has_gyro && gyro_p99 >= self.cfg.vib_gyro_p99_mdps)
            || (has_accel && accel_p99 >= self.cfg.vib_accel_jitter_p99_mg)
        {
            return ImuHealthVerdict::Vibrating;
        }
        ImuHealthVerdict::Steady
    }

    pub fn snapshot(&self) -> SensorImuSnapshot {
        let (win, gyro_h, accel_h) = self.effective_window();
        let blur_risk = self.compute_blur_risk(gyro_h, accel_h);
        SensorImuSnapshot {
            verdict: self.verdict(),
            samples_ok: win.samples_ok,
            fifo_overflow_count: win.fifo_overflows,
            read_error_count: win.read_errors,
            lifetime_samples_ok: self.lifetime_samples_ok,
            lifetime_fifo_overflows: self.lifetime_fifo_overflows,
            lifetime_read_errors: self.lifetime_read_errors,
            sample_rate_hz: self.sample_rate_hz,
            motion_blur_risk_permille: blur_risk,
            windows_completed: self.windows_completed,
            gyro_peak_mdps: ImuDistStats::from_hist(gyro_h, self.gyro_lifetime_max_mdps),
            accel_jitter_mg: ImuDistStats::from_hist(accel_h, self.accel_lifetime_max_mg),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_sensor_imu_health_json(&self.snapshot(), out)
    }

    fn effective_window(
        &self,
    ) -> (
        &ImuWindowCounts,
        &LogLinearHist<OCTAVES>,
        &LogLinearHist<OCTAVES>,
    ) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_gyro, &self.published_accel)
        } else {
            (&self.active, &self.active_gyro, &self.active_accel)
        }
    }

    fn compute_blur_risk(
        &self,
        gyro_h: &LogLinearHist<OCTAVES>,
        accel_h: &LogLinearHist<OCTAVES>,
    ) -> u16 {
        let g_risk = if gyro_h.count() > 0 {
            permille_u32(
                gyro_h.p99_us(),
                self.cfg.vib_gyro_p99_mdps.saturating_mul(2),
            )
        } else {
            0
        };
        let a_risk = if accel_h.count() > 0 {
            permille_u32(
                accel_h.p99_us(),
                self.cfg.vib_accel_jitter_p99_mg.saturating_mul(2),
            )
        } else {
            0
        };
        if g_risk >= a_risk { g_risk } else { a_risk }
    }
}

const fn sanitize_config(mut cfg: SensorImuConfig) -> SensorImuConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.vib_gyro_p99_mdps == 0 {
        cfg.vib_gyro_p99_mdps = 1;
    }
    if cfg.fault_gyro_p99_mdps < cfg.vib_gyro_p99_mdps {
        cfg.fault_gyro_p99_mdps = cfg.vib_gyro_p99_mdps;
    }
    if cfg.vib_accel_jitter_p99_mg == 0 {
        cfg.vib_accel_jitter_p99_mg = 1;
    }
    if cfg.fault_accel_jitter_p99_mg < cfg.vib_accel_jitter_p99_mg {
        cfg.fault_accel_jitter_p99_mg = cfg.vib_accel_jitter_p99_mg;
    }
    if cfg.vib_blur_risk_permille > 1_000 {
        cfg.vib_blur_risk_permille = 1_000;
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

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_dist(w: &mut ByteWriter<'_>, key: &[u8], d: &ImuDistStats) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    write_kv_u32s(
        w,
        &[
            (b"{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`SensorImuSnapshot`] suitable for `/v1/imu/health` (strictly omitting any `min` keys).
pub fn write_sensor_imu_health_json(
    snap: &SensorImuSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"samples_ok\":", snap.samples_ok),
            (b",\"fifo_overflow_count\":", snap.fifo_overflow_count),
            (b",\"read_error_count\":", snap.read_error_count),
            (b",\"lifetime_samples_ok\":", snap.lifetime_samples_ok),
            (
                b",\"lifetime_fifo_overflows\":",
                snap.lifetime_fifo_overflows,
            ),
            (b",\"lifetime_read_errors\":", snap.lifetime_read_errors),
            (b",\"sample_rate_hz\":", u32::from(snap.sample_rate_hz)),
            (
                b",\"motion_blur_risk_permille\":",
                u32::from(snap.motion_blur_risk_permille),
            ),
            (b",\"windows_completed\":", snap.windows_completed),
        ],
    )?;
    write_dist(w, b",\"gyro_peak_mdps\":", &snap.gyro_peak_mdps)?;
    write_dist(w, b",\"accel_jitter_mg\":", &snap.accel_jitter_mg)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
