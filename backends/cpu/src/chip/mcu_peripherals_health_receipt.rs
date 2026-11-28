//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-monitor peripherals health receipt composer ([`McuPeripheralsHealthReceipt`],
//! [`PeripheralsHealthReceipt`]).
//!
//! Composes optional live snapshots of `sensor_imu` ([`SensorImuSnapshot`]),
//! `touch_ui` ([`TouchUiSnapshot`]), and `i2c_bus` ([`I2cBusHealthSnapshot`]) via
//! [`PeripheralsHealthInputs`] into a single deterministic [`PeripheralsHealthReceipt`]:
//! - `overall: PeripheralsVerdict` (`Nominal | Degraded | Faulted`),
//! - `active_monitor_mask: u8` (`0x07` when all 3 monitors are supplied),
//! - `nominal_count`, `degraded_count`, `faulted_count`,
//! - integer `peripherals_score_permille` (`0..=1000`),
//! - `worst_monitor_tag: [u8; 8]` (`"imu" | "touch" | "i2c" | "none"`),
//! - `motion_blur_risk_permille`, `total_i2c_errors`, `worst_touch_p99_us`,
//! - strictly zero `min` fields, and compact `/v1/peripherals/health` JSON via
//!   [`write_peripherals_health_receipt_json`].

use super::mcu_i2c_bus_health_monitor::{DEFAULT_I2C_BUSES, I2cBusHealthSnapshot, I2cBusVerdict};
use super::mcu_sensor_imu_monitor::{ImuHealthVerdict, SensorImuSnapshot};
use super::mcu_touch_ui_latency_monitor::{TouchUiSnapshot, TouchUiVerdict};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of peripheral monitors composed by [`McuPeripheralsHealthReceipt`] (`3`).
pub const PERIPHERALS_MONITOR_COUNT: usize = 3;
/// Default `peripherals_score_permille` penalty per [`PeripheralsVerdict::Degraded`] monitor (`200`).
pub const DEFAULT_PERIPHERALS_DEGRADED_PENALTY: u16 = 200;
/// Default `peripherals_score_permille` penalty per [`PeripheralsVerdict::Faulted`] monitor (`450`).
pub const DEFAULT_PERIPHERALS_FAULTED_PENALTY: u16 = 450;

/// Canonical peripheral monitor identifier and bit position inside `active_monitor_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PeripheralsMonitor {
    SensorImu = 0,
    TouchUi = 1,
    I2cBus = 2,
}

impl PeripheralsMonitor {
    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SensorImu => "imu",
            Self::TouchUi => "touch",
            Self::I2cBus => "i2c",
        }
    }

    /// Fixed 8-byte NUL-padded ASCII tag matching [`Self::as_str`].
    pub const fn tag(self) -> [u8; 8] {
        let src = self.as_str().as_bytes();
        let mut out = [0u8; 8];
        let mut i = 0;
        while i < src.len() && i < 8 {
            out[i] = src[i];
            i += 1;
        }
        out
    }
}

/// Unified three-level verdict mapped across all 3 peripheral monitors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PeripheralsVerdict {
    #[default]
    Nominal = 0,
    Degraded = 1,
    Faulted = 2,
}

impl PeripheralsVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

/// Scoring penalty configuration for [`McuPeripheralsHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeripheralsHealthConfig {
    pub degraded_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for PeripheralsHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl PeripheralsHealthConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_PERIPHERALS_DEGRADED_PENALTY,
            faulted_penalty_permille: DEFAULT_PERIPHERALS_FAULTED_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live peripheral monitor snapshots.
#[derive(Clone, Copy, Debug)]
pub struct PeripheralsHealthInputs<'a, const BUSES: usize = DEFAULT_I2C_BUSES> {
    pub sensor_imu: Option<&'a SensorImuSnapshot>,
    pub touch_ui: Option<&'a TouchUiSnapshot>,
    pub i2c_bus: Option<&'a I2cBusHealthSnapshot<BUSES>>,
}

impl<'a, const BUSES: usize> Default for PeripheralsHealthInputs<'a, BUSES> {
    fn default() -> Self {
        Self {
            sensor_imu: None,
            touch_ui: None,
            i2c_bus: None,
        }
    }
}

/// Per-monitor evaluated entry inside [`PeripheralsHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeripheralsMonitorEntry {
    pub present: bool,
    pub monitor: PeripheralsMonitor,
    pub verdict: PeripheralsVerdict,
    /// Primary triage metric (`motion_blur_risk_permille`, `response_us.p99`, or
    /// `worst_err_rate_permille`).
    pub detail: u32,
}

impl PeripheralsMonitorEntry {
    const fn absent(monitor: PeripheralsMonitor) -> Self {
        Self {
            present: false,
            monitor,
            verdict: PeripheralsVerdict::Nominal,
            detail: 0,
        }
    }

    const fn present(
        monitor: PeripheralsMonitor,
        verdict: PeripheralsVerdict,
        detail: u32,
    ) -> Self {
        Self {
            present: true,
            monitor,
            verdict,
            detail,
        }
    }
}

/// Single deterministic peripherals health receipt composed from up to 3 live monitors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeripheralsHealthReceipt {
    pub overall: PeripheralsVerdict,
    pub active_monitor_mask: u8,
    pub nominal_count: u8,
    pub degraded_count: u8,
    pub faulted_count: u8,
    pub peripherals_score_permille: u16,
    pub worst_monitor_tag: [u8; 8],
    pub motion_blur_risk_permille: u16,
    pub total_i2c_errors: u32,
    pub worst_touch_p99_us: u32,
    pub monitors: [PeripheralsMonitorEntry; PERIPHERALS_MONITOR_COUNT],
}

impl PeripheralsHealthReceipt {
    pub fn worst_monitor_str(&self) -> &str {
        let mut len = 0usize;
        while len < self.worst_monitor_tag.len() && self.worst_monitor_tag[len] != 0 {
            len += 1;
        }
        if len == 0 {
            return "none";
        }
        core::str::from_utf8(&self.worst_monitor_tag[..len]).unwrap_or("none")
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_peripherals_health_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 3-monitor peripherals health receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuPeripheralsHealthReceipt {
    cfg: PeripheralsHealthConfig,
}

impl Default for McuPeripheralsHealthReceipt {
    fn default() -> Self {
        Self::new(PeripheralsHealthConfig::default())
    }
}

impl McuPeripheralsHealthReceipt {
    pub const fn new(cfg: PeripheralsHealthConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    pub const fn config(&self) -> &PeripheralsHealthConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: PeripheralsHealthConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed peripheral snapshots into one deterministic
    /// [`PeripheralsHealthReceipt`].
    pub fn compose<const BUSES: usize>(
        &self,
        inputs: &PeripheralsHealthInputs<'_, BUSES>,
    ) -> PeripheralsHealthReceipt {
        let mut motion_blur_risk_permille = 0u16;
        let mut total_i2c_errors = 0u32;
        let mut worst_touch_p99_us = 0u32;

        let e_imu = match inputs.sensor_imu {
            Some(s) => {
                motion_blur_risk_permille = s.motion_blur_risk_permille;
                PeripheralsMonitorEntry::present(
                    PeripheralsMonitor::SensorImu,
                    map_imu(s.verdict),
                    u32::from(s.motion_blur_risk_permille),
                )
            }
            None => PeripheralsMonitorEntry::absent(PeripheralsMonitor::SensorImu),
        };

        let e_touch = match inputs.touch_ui {
            Some(s) => {
                worst_touch_p99_us = s.response_us.p99;
                PeripheralsMonitorEntry::present(
                    PeripheralsMonitor::TouchUi,
                    map_touch(s.verdict),
                    s.response_us.p99,
                )
            }
            None => PeripheralsMonitorEntry::absent(PeripheralsMonitor::TouchUi),
        };

        let e_i2c = match inputs.i2c_bus {
            Some(s) => {
                total_i2c_errors = total_i2c_errors.saturating_add(s.total_errors);
                PeripheralsMonitorEntry::present(
                    PeripheralsMonitor::I2cBus,
                    map_i2c(s.verdict),
                    u32::from(s.worst_err_rate_permille),
                )
            }
            None => PeripheralsMonitorEntry::absent(PeripheralsMonitor::I2cBus),
        };

        let monitors = [e_imu, e_touch, e_i2c];
        let mut active_mask = 0u8;
        let mut nominal = 0u8;
        let mut degraded = 0u8;
        let mut faulted = 0u8;
        let mut score = 1_000u16;
        let mut worst_verdict = PeripheralsVerdict::Nominal;
        let mut worst_detail = 0u32;
        let mut worst_tag = [0u8; 8];

        let mut i = 0;
        while i < PERIPHERALS_MONITOR_COUNT {
            let e = monitors[i];
            if e.present {
                active_mask |= e.monitor.bit();
                match e.verdict {
                    PeripheralsVerdict::Nominal => nominal = nominal.saturating_add(1),
                    PeripheralsVerdict::Degraded => {
                        degraded = degraded.saturating_add(1);
                        score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    }
                    PeripheralsVerdict::Faulted => {
                        faulted = faulted.saturating_add(1);
                        score = score.saturating_sub(self.cfg.faulted_penalty_permille);
                    }
                }
                if (e.verdict as u8) > 0
                    && ((e.verdict as u8) > (worst_verdict as u8)
                        || ((e.verdict as u8) == (worst_verdict as u8)
                            && (worst_tag[0] == 0 || e.detail > worst_detail)))
                {
                    worst_verdict = e.verdict;
                    worst_detail = e.detail;
                    worst_tag = e.monitor.tag();
                }
            }
            i += 1;
        }

        let overall = if faulted > 0 {
            PeripheralsVerdict::Faulted
        } else if degraded > 0 {
            PeripheralsVerdict::Degraded
        } else {
            PeripheralsVerdict::Nominal
        };

        PeripheralsHealthReceipt {
            overall,
            active_monitor_mask: active_mask,
            nominal_count: nominal,
            degraded_count: degraded,
            faulted_count: faulted,
            peripherals_score_permille: score,
            worst_monitor_tag: worst_tag,
            motion_blur_risk_permille,
            total_i2c_errors,
            worst_touch_p99_us,
            monitors,
        }
    }
}

const fn sanitize_config(mut cfg: PeripheralsHealthConfig) -> PeripheralsHealthConfig {
    if cfg.degraded_penalty_permille > 1_000 {
        cfg.degraded_penalty_permille = 1_000;
    }
    if cfg.faulted_penalty_permille > 1_000 {
        cfg.faulted_penalty_permille = 1_000;
    }
    cfg
}

const fn map_imu(v: ImuHealthVerdict) -> PeripheralsVerdict {
    match v {
        ImuHealthVerdict::Steady => PeripheralsVerdict::Nominal,
        ImuHealthVerdict::Vibrating => PeripheralsVerdict::Degraded,
        ImuHealthVerdict::Faulted => PeripheralsVerdict::Faulted,
    }
}

const fn map_touch(v: TouchUiVerdict) -> PeripheralsVerdict {
    match v {
        TouchUiVerdict::Responsive => PeripheralsVerdict::Nominal,
        TouchUiVerdict::Sluggish => PeripheralsVerdict::Degraded,
        TouchUiVerdict::Faulted => PeripheralsVerdict::Faulted,
    }
}

const fn map_i2c(v: I2cBusVerdict) -> PeripheralsVerdict {
    match v {
        I2cBusVerdict::Clean => PeripheralsVerdict::Nominal,
        I2cBusVerdict::Contended => PeripheralsVerdict::Degraded,
        I2cBusVerdict::Faulted => PeripheralsVerdict::Faulted,
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`PeripheralsHealthReceipt`] suitable for `/v1/peripherals/health` (strictly omitting any
/// `min` keys).
pub fn write_peripherals_health_receipt_json(
    receipt: &PeripheralsHealthReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_monitor\":\"")?;
    w.bytes(receipt.worst_monitor_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"active_monitor_mask\":",
                u32::from(receipt.active_monitor_mask),
            ),
            (b",\"nominal_count\":", u32::from(receipt.nominal_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"faulted_count\":", u32::from(receipt.faulted_count)),
            (
                b",\"peripherals_score_permille\":",
                u32::from(receipt.peripherals_score_permille),
            ),
            (
                b",\"motion_blur_risk_permille\":",
                u32::from(receipt.motion_blur_risk_permille),
            ),
            (b",\"total_i2c_errors\":", receipt.total_i2c_errors),
            (b",\"worst_touch_p99_us\":", receipt.worst_touch_p99_us),
        ],
    )?;
    w.bytes(b",\"monitors\":[")?;
    for (idx, e) in receipt.monitors.iter().enumerate() {
        if idx > 0 {
            w.byte(b',')?;
        }
        w.bytes(b"{\"name\":\"")?;
        w.bytes(e.monitor.as_str().as_bytes())?;
        w.bytes(b"\",\"present\":")?;
        w.bool_lit(e.present)?;
        w.bytes(b",\"verdict\":\"")?;
        w.bytes(e.verdict.as_str().as_bytes())?;
        w.bytes(b"\",\"detail\":")?;
        w.u32(e.detail)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
