//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-bus embedded I2C health & recovery monitor ([`McuI2cBusHealthMonitor`]).
//!
//! Tracks up to `BUSES` independent I2C peripherals (e.g. sensor SCCB, touch, IMU, display-MCU,
//! PMIC) with sanitized ASCII `tag`, lockstep rolling `txns_ok`, `nack_count`, `arb_lost_count`,
//! `timeout_count`, `bus_recovery_count`, pure-32-bit `err_rate_permille`, rolling `LogLinearHist`
//! `txn_us` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`), aggregate
//! `worst_bus_idx`, non-latching [`I2cBusVerdict`], and `/v1/i2c/health` JSON via
//! [`write_i2c_bus_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_I2C_BUSES: usize = 2;
pub const DEFAULT_I2C_OCTAVES: usize = 16;
pub const DEFAULT_I2C_WINDOW: u32 = 120;
pub const I2C_BUS_TAG_LEN: usize = 8;
pub const I2C_NO_BUS: u8 = u8::MAX;

pub const DEFAULT_I2C_CONTENDED_ERR_PERMILLE: u16 = 25;
pub const DEFAULT_I2C_FAULTED_ERR_PERMILLE: u16 = 150;
pub const DEFAULT_I2C_CONTENDED_TXN_P99_US: u32 = 2_500;
pub const DEFAULT_I2C_FAULTED_TXN_P99_US: u32 = 15_000;
pub const DEFAULT_I2C_CONTENDED_RECOVERIES: u32 = 1;
pub const DEFAULT_I2C_FAULTED_RECOVERIES: u32 = 4;
pub const DEFAULT_I2C_FAULTED_TIMEOUTS: u32 = 4;

/// Sanitizes an I2C bus label into a NUL-padded lowercase `[a-z0-9_-]` ASCII tag (`<= 8` bytes).
pub const fn sanitize_i2c_bus_tag(raw: &[u8]) -> [u8; I2C_BUS_TAG_LEN] {
    let mut out = [0u8; I2C_BUS_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < I2C_BUS_TAG_LEN {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    out
}

/// Non-latching I2C bus health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum I2cBusVerdict {
    #[default]
    Clean = 0,
    Contended = 1,
    Faulted = 2,
}

impl I2cBusVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Contended => "contended",
            Self::Faulted => "faulted",
        }
    }
}

/// Result status of a single I2C bus transaction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum I2cTxnStatus {
    #[default]
    Ok = 0,
    Nack = 1,
    ArbLost = 2,
    Timeout = 3,
}

/// Errors returned when registering or recording against an out-of-range bus index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum I2cBusError {
    InvalidBusIndex,
}

/// Configuration for [`McuI2cBusHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct I2cBusHealthConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub contended_err_permille: u16,
    pub faulted_err_permille: u16,
    pub contended_txn_p99_us: u32,
    pub faulted_txn_p99_us: u32,
    pub contended_recoveries: u32,
    pub faulted_recoveries: u32,
    pub faulted_timeouts: u32,
}

impl Default for I2cBusHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl I2cBusHealthConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_I2C_WINDOW,
            base_shift: 0,
            contended_err_permille: DEFAULT_I2C_CONTENDED_ERR_PERMILLE,
            faulted_err_permille: DEFAULT_I2C_FAULTED_ERR_PERMILLE,
            contended_txn_p99_us: DEFAULT_I2C_CONTENDED_TXN_P99_US,
            faulted_txn_p99_us: DEFAULT_I2C_FAULTED_TXN_P99_US,
            contended_recoveries: DEFAULT_I2C_CONTENDED_RECOVERIES,
            faulted_recoveries: DEFAULT_I2C_FAULTED_RECOVERIES,
            faulted_timeouts: DEFAULT_I2C_FAULTED_TIMEOUTS,
        }
    }
}

/// One I2C transaction observation fed into [`McuI2cBusHealthMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct I2cTxnSample {
    pub bus_idx: u8,
    pub txn_us: u32,
    pub status: I2cTxnStatus,
    /// `true` if a 9-clock SDA release / bus recovery sequence ran during this transaction.
    pub bus_recovered: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct I2cDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl I2cDistStats {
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

/// Point-in-time snapshot for one tracked I2C bus.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct I2cBusSnapshot {
    pub bus_idx: u8,
    pub configured: bool,
    pub tag: [u8; I2C_BUS_TAG_LEN],
    pub verdict: I2cBusVerdict,
    pub txns_ok: u32,
    pub nack_count: u32,
    pub arb_lost_count: u32,
    pub timeout_count: u32,
    pub bus_recovery_count: u32,
    pub err_rate_permille: u16,
    pub lifetime_txns_ok: u32,
    pub lifetime_errors: u32,
    pub lifetime_recoveries: u32,
    pub windows_completed: u32,
    pub txn_us: I2cDistStats,
}

impl I2cBusSnapshot {
    pub fn tag_str(&self) -> &str {
        tag_as_str(&self.tag)
    }
}

/// Complete point-in-time aggregate snapshot of [`McuI2cBusHealthMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct I2cBusHealthSnapshot<const BUSES: usize = DEFAULT_I2C_BUSES> {
    pub verdict: I2cBusVerdict,
    pub active_buses: u8,
    pub worst_bus_idx: u8,
    pub worst_err_rate_permille: u16,
    pub worst_txn_p99_us: u32,
    pub total_bus_recoveries: u32,
    pub total_errors: u32,
    pub buses: [I2cBusSnapshot; BUSES],
}

impl<const BUSES: usize> I2cBusHealthSnapshot<BUSES> {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_i2c_bus_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct BusWindowCounts {
    samples: u32,
    txns_ok: u32,
    nacks: u32,
    arb_lost: u32,
    timeouts: u32,
    recoveries: u32,
}

impl BusWindowCounts {
    const ZERO: Self = Self {
        samples: 0,
        txns_ok: 0,
        nacks: 0,
        arb_lost: 0,
        timeouts: 0,
        recoveries: 0,
    };

    const fn errors(&self) -> u32 {
        self.nacks
            .saturating_add(self.arb_lost)
            .saturating_add(self.timeouts)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BusSlot<const OCTAVES: usize> {
    configured: bool,
    tag: [u8; I2C_BUS_TAG_LEN],
    lifetime_txns_ok: u32,
    lifetime_errors: u32,
    lifetime_recoveries: u32,
    windows_completed: u32,
    txn_lifetime_max_us: u32,
    active: BusWindowCounts,
    published: BusWindowCounts,
    active_txn: LogLinearHist<OCTAVES>,
    published_txn: LogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> BusSlot<OCTAVES> {
    const fn new(base_shift: u8) -> Self {
        let h = LogLinearHist::with_base_shift(base_shift);
        Self {
            configured: false,
            tag: [0u8; I2C_BUS_TAG_LEN],
            lifetime_txns_ok: 0,
            lifetime_errors: 0,
            lifetime_recoveries: 0,
            windows_completed: 0,
            txn_lifetime_max_us: 0,
            active: BusWindowCounts::ZERO,
            published: BusWindowCounts::ZERO,
            active_txn: h,
            published_txn: h,
        }
    }

    fn effective(&self) -> (&BusWindowCounts, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_txn)
        } else {
            (&self.active, &self.active_txn)
        }
    }

    fn classify(&self, cfg: &I2cBusHealthConfig) -> (I2cBusVerdict, u16, u32) {
        let (win, hist) = self.effective();
        let err_pm = permille_u32(win.errors(), win.samples);
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        let v = if err_pm >= cfg.faulted_err_permille
            || (cfg.faulted_recoveries > 0 && win.recoveries >= cfg.faulted_recoveries)
            || (cfg.faulted_timeouts > 0 && win.timeouts >= cfg.faulted_timeouts)
            || (has_hist && p99 >= cfg.faulted_txn_p99_us)
        {
            I2cBusVerdict::Faulted
        } else if err_pm >= cfg.contended_err_permille
            || (cfg.contended_recoveries > 0 && win.recoveries >= cfg.contended_recoveries)
            || win.arb_lost > 0
            || win.timeouts > 0
            || (has_hist && p99 >= cfg.contended_txn_p99_us)
        {
            I2cBusVerdict::Contended
        } else {
            I2cBusVerdict::Clean
        };
        (v, err_pm, p99)
    }

    fn reset_stats(&mut self, base_shift: u8) {
        let h = LogLinearHist::with_base_shift(base_shift);
        self.lifetime_txns_ok = 0;
        self.lifetime_errors = 0;
        self.lifetime_recoveries = 0;
        self.windows_completed = 0;
        self.txn_lifetime_max_us = 0;
        self.active = BusWindowCounts::ZERO;
        self.published = BusWindowCounts::ZERO;
        self.active_txn = h;
        self.published_txn = h;
    }
}

/// Zero-alloc `#![no_std]` multi-bus embedded I2C health & recovery monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuI2cBusHealthMonitor<
    const BUSES: usize = DEFAULT_I2C_BUSES,
    const OCTAVES: usize = DEFAULT_I2C_OCTAVES,
> {
    cfg: I2cBusHealthConfig,
    slots: [BusSlot<OCTAVES>; BUSES],
}

impl Default for McuI2cBusHealthMonitor<DEFAULT_I2C_BUSES, DEFAULT_I2C_OCTAVES> {
    fn default() -> Self {
        Self::new(I2cBusHealthConfig::default())
    }
}

impl<const BUSES: usize, const OCTAVES: usize> McuI2cBusHealthMonitor<BUSES, OCTAVES> {
    pub const fn new(cfg: I2cBusHealthConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            cfg,
            slots: [BusSlot::new(cfg.base_shift); BUSES],
        }
    }

    pub const fn config(&self) -> &I2cBusHealthConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: I2cBusHealthConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn register_bus(&mut self, bus_idx: u8, tag: &str) -> Result<(), I2cBusError> {
        let idx = usize::from(bus_idx);
        if idx >= BUSES {
            return Err(I2cBusError::InvalidBusIndex);
        }
        self.slots[idx].configured = true;
        self.slots[idx].tag = sanitize_i2c_bus_tag(tag.as_bytes());
        Ok(())
    }

    pub fn record_txn(&mut self, sample: I2cTxnSample) -> Result<I2cBusVerdict, I2cBusError> {
        let idx = usize::from(sample.bus_idx);
        if idx >= BUSES {
            return Err(I2cBusError::InvalidBusIndex);
        }
        let s = &mut self.slots[idx];
        s.configured = true;
        s.active.samples = s.active.samples.saturating_add(1);
        match sample.status {
            I2cTxnStatus::Ok => {
                s.active.txns_ok = s.active.txns_ok.saturating_add(1);
                s.lifetime_txns_ok = s.lifetime_txns_ok.saturating_add(1);
            }
            I2cTxnStatus::Nack => {
                s.active.nacks = s.active.nacks.saturating_add(1);
                s.lifetime_errors = s.lifetime_errors.saturating_add(1);
            }
            I2cTxnStatus::ArbLost => {
                s.active.arb_lost = s.active.arb_lost.saturating_add(1);
                s.lifetime_errors = s.lifetime_errors.saturating_add(1);
            }
            I2cTxnStatus::Timeout => {
                s.active.timeouts = s.active.timeouts.saturating_add(1);
                s.lifetime_errors = s.lifetime_errors.saturating_add(1);
            }
        }
        if sample.bus_recovered {
            s.active.recoveries = s.active.recoveries.saturating_add(1);
            s.lifetime_recoveries = s.lifetime_recoveries.saturating_add(1);
        }
        s.active_txn.record(sample.txn_us);
        if sample.txn_us > s.txn_lifetime_max_us {
            s.txn_lifetime_max_us = sample.txn_us;
        }
        if s.active.samples >= self.cfg.window_samples {
            s.published = s.active;
            s.published_txn = s.active_txn;
            s.active = BusWindowCounts::ZERO;
            s.active_txn.reset();
            s.windows_completed = s.windows_completed.saturating_add(1);
        }
        Ok(self.verdict())
    }

    pub fn verdict(&self) -> I2cBusVerdict {
        let mut worst = I2cBusVerdict::Clean;
        for s in &self.slots {
            if !s.configured {
                continue;
            }
            let (v, _, _) = s.classify(&self.cfg);
            if v > worst {
                worst = v;
            }
        }
        worst
    }

    pub fn snapshot(&self) -> I2cBusHealthSnapshot<BUSES> {
        let mut buses_out = [I2cBusSnapshot::default(); BUSES];
        let mut overall = I2cBusVerdict::Clean;
        let mut active_buses = 0u8;
        let mut worst_bus_idx = I2C_NO_BUS;
        let mut worst_err_pm = 0u16;
        let mut worst_p99 = 0u32;
        let mut worst_rank = 0u8;
        let mut total_recoveries = 0u32;
        let mut total_errors = 0u32;

        for (i, s) in self.slots.iter().enumerate() {
            buses_out[i].bus_idx = i as u8;
            if !s.configured {
                continue;
            }
            active_buses = active_buses.saturating_add(1);
            let (v, err_pm, p99) = s.classify(&self.cfg);
            let (win, hist) = s.effective();
            if v > overall {
                overall = v;
            }
            if err_pm > worst_err_pm {
                worst_err_pm = err_pm;
            }
            if p99 > worst_p99 {
                worst_p99 = p99;
            }
            total_recoveries = total_recoveries.saturating_add(s.lifetime_recoveries);
            total_errors = total_errors.saturating_add(s.lifetime_errors);
            let rank = v as u8;
            if rank > 0
                && (rank > worst_rank
                    || (rank == worst_rank
                        && (worst_bus_idx == I2C_NO_BUS
                            || err_pm > buses_out[usize::from(worst_bus_idx)].err_rate_permille)))
            {
                worst_rank = rank;
                worst_bus_idx = i as u8;
            }
            buses_out[i] = I2cBusSnapshot {
                bus_idx: i as u8,
                configured: true,
                tag: s.tag,
                verdict: v,
                txns_ok: win.txns_ok,
                nack_count: win.nacks,
                arb_lost_count: win.arb_lost,
                timeout_count: win.timeouts,
                bus_recovery_count: win.recoveries,
                err_rate_permille: err_pm,
                lifetime_txns_ok: s.lifetime_txns_ok,
                lifetime_errors: s.lifetime_errors,
                lifetime_recoveries: s.lifetime_recoveries,
                windows_completed: s.windows_completed,
                txn_us: I2cDistStats::from_hist(hist, s.txn_lifetime_max_us),
            };
        }

        I2cBusHealthSnapshot {
            verdict: overall,
            active_buses,
            worst_bus_idx,
            worst_err_rate_permille: worst_err_pm,
            worst_txn_p99_us: worst_p99,
            total_bus_recoveries: total_recoveries,
            total_errors,
            buses: buses_out,
        }
    }

    pub fn reset(&mut self) {
        let shift = self.cfg.base_shift;
        for s in &mut self.slots {
            s.reset_stats(shift);
        }
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_i2c_bus_health_json(&self.snapshot(), out)
    }
}

const fn sanitize_config(mut cfg: I2cBusHealthConfig) -> I2cBusHealthConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.contended_err_permille > 1_000 {
        cfg.contended_err_permille = 1_000;
    }
    if cfg.faulted_err_permille > 1_000 {
        cfg.faulted_err_permille = 1_000;
    }
    if cfg.faulted_err_permille < cfg.contended_err_permille {
        cfg.faulted_err_permille = cfg.contended_err_permille;
    }
    if cfg.faulted_txn_p99_us < cfg.contended_txn_p99_us {
        cfg.faulted_txn_p99_us = cfg.contended_txn_p99_us;
    }
    if cfg.faulted_recoveries < cfg.contended_recoveries {
        cfg.faulted_recoveries = cfg.contended_recoveries;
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

fn tag_as_str(tag: &[u8; I2C_BUS_TAG_LEN]) -> &str {
    let mut len = 0usize;
    while len < I2C_BUS_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    if len == 0 {
        return "i2c";
    }
    core::str::from_utf8(&tag[..len]).unwrap_or("i2c")
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`I2cBusHealthSnapshot`] suitable for `/v1/i2c/health` (strictly omitting any `min` keys).
pub fn write_i2c_bus_health_json<const BUSES: usize>(
    snap: &I2cBusHealthSnapshot<BUSES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"active_buses\":", u32::from(snap.active_buses)),
            (b",\"worst_bus_idx\":", u32::from(snap.worst_bus_idx)),
            (
                b",\"worst_err_rate_permille\":",
                u32::from(snap.worst_err_rate_permille),
            ),
            (b",\"worst_txn_p99_us\":", snap.worst_txn_p99_us),
            (b",\"total_bus_recoveries\":", snap.total_bus_recoveries),
            (b",\"total_errors\":", snap.total_errors),
        ],
    )?;
    w.bytes(b",\"buses\":[")?;
    let mut first = true;
    for b in &snap.buses {
        if !b.configured {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        let d = &b.txn_us;
        w.bytes(b"{\"tag\":\"")?;
        w.bytes(b.tag_str().as_bytes())?;
        w.bytes(b"\",\"verdict\":\"")?;
        w.bytes(b.verdict.as_str().as_bytes())?;
        write_kv_u32s(
            w,
            &[
                (b"\",\"bus_idx\":", u32::from(b.bus_idx)),
                (b",\"txns_ok\":", b.txns_ok),
                (b",\"nack_count\":", b.nack_count),
                (b",\"arb_lost_count\":", b.arb_lost_count),
                (b",\"timeout_count\":", b.timeout_count),
                (b",\"bus_recovery_count\":", b.bus_recovery_count),
                (b",\"err_rate_permille\":", u32::from(b.err_rate_permille)),
                (b",\"txn_us\":{\"samples\":", d.samples),
                (b",\"avg\":", d.avg),
                (b",\"p50\":", d.p50),
                (b",\"p90\":", d.p90),
                (b",\"p99\":", d.p99),
                (b",\"max\":", d.max),
                (b",\"lifetime_max\":", d.lifetime_max),
            ],
        )?;
        w.bytes(b"}}")?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
