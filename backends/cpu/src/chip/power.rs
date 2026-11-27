//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` power & cumulative energy telemetry
//! ([`PowerMetrics`], wire tag `0x09`, and [`EnergyMeter`]) for bare-metal MCU power monitors.
//!
//! Integrates instantaneous milliwatts over millisecond or wrapping microsecond intervals using
//! exact integer remainder carrying (`1 uWh = 3_600 mW*ms`) with pure 32-bit unsigned arithmetic
//! so millions of short ticks never accumulate quantization drift or pull in software 64-bit
//! division (`__udivdi3`) or soft-float helpers.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_POWER_METRICS, WIRE_VERSION, WireError, Write};

/// Exact milliwatt-milliseconds per microwatt-hour (`1 mW * 3.6 s = 1 uWh`).
const MW_MS_PER_UWH: u32 = 3_600;

/// Fixed-width zero-float power & cumulative energy snapshot (`24` bytes little-endian,
/// tag `0x09`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PowerMetrics {
    /// Bus voltage in millivolts (`5_020` = `5.02 V`).
    pub bus_mv: u16,
    /// Signed bus/shunt current in milliamps (positive = draw, negative = charging/regen).
    pub current_ma: i32,
    /// Instantaneous power in milliwatts (`2_108` = `2.108 W`).
    pub power_mw: u32,
    /// Cumulative integrated energy in microwatt-hours (`1_000 uWh = 1 mWh`; `u32::MAX` ~= 4.29 kWh).
    pub energy_uwh: u32,
    /// Peak observed instantaneous power in milliwatts.
    pub peak_power_mw: u32,
    /// Rail / monitor status bitmask (`FLAG_CHARGING`, `FLAG_OVERCURRENT`, `FLAG_UNDERVOLT`).
    pub flags: u16,
}

impl PowerMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `20`-byte body).
    pub const WIRE_LEN: usize = 24;
    /// Status flag bit: rail is charging / regenerating (`current_ma < 0`).
    pub const FLAG_CHARGING: u16 = 0x0001;
    /// Status flag bit: current exceeded configured threshold.
    pub const FLAG_OVERCURRENT: u16 = 0x0002;
    /// Status flag bit: bus voltage dipped below configured brownout threshold.
    pub const FLAG_UNDERVOLT: u16 = 0x0004;

    /// Zeroed power telemetry snapshot.
    pub const EMPTY: Self = Self {
        bus_mv: 0,
        current_ma: 0,
        power_mw: 0,
        energy_uwh: 0,
        peak_power_mw: 0,
        flags: 0,
    };

    /// Computes rounded instantaneous power in milliwatts from `bus_mv` and signed `current_ma`
    /// using pure 32-bit unsigned arithmetic (overflow-safe across all `u16` voltages and `i32`
    /// currents; zero 64-bit division, zero float).
    #[inline]
    pub const fn power_mw_from_vi(bus_mv: u16, current_ma: i32) -> u32 {
        let mv = bus_mv as u32;
        let ma = current_ma.unsigned_abs();
        let q = ma / 1_000;
        let r = ma % 1_000;
        // mv <= 65_535 and r <= 999 => mv * r + 500 <= 65_469_965 << u32::MAX.
        mv.saturating_mul(q).saturating_add((mv * r + 500) / 1_000)
    }

    /// Cumulative energy in rounded milliwatt-hours (`(energy_uwh + 500) / 1_000`).
    #[inline]
    pub const fn energy_mwh(&self) -> u32 {
        self.energy_uwh.saturating_add(500) / 1_000
    }

    /// Cumulative energy in rounded tenths of milliwatt-hours (`124` = `12.4 mWh`).
    #[inline]
    pub const fn energy_mwh_x10(&self) -> u32 {
        self.energy_uwh.saturating_add(50) / 100
    }

    #[inline]
    pub const fn is_charging(&self) -> bool {
        (self.flags & Self::FLAG_CHARGING) != 0 || self.current_ma < 0
    }

    #[inline]
    pub const fn is_overcurrent(&self) -> bool {
        (self.flags & Self::FLAG_OVERCURRENT) != 0
    }

    #[inline]
    pub const fn is_undervolt(&self) -> bool {
        (self.flags & Self::FLAG_UNDERVOLT) != 0
    }

    /// Encodes a deterministic 24-byte little-endian `PowerMetrics` frame (`tag = 0x09`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_POWER_METRICS, WIRE_VERSION]);
        out.u16_le(self.flags);
        out.u16_le(self.bus_mv);
        out.u16_le(0);
        out.i32_le(self.current_ma);
        out.u32_le(self.power_mw);
        out.u32_le(self.energy_uwh);
        out.u32_le(self.peak_power_mw);
        out.finish()
    }

    /// Decodes a deterministic 24-byte little-endian `PowerMetrics` frame (`tag = 0x09`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u16_le()?;
        let bus_mv = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        if tag != TAG_POWER_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        let metrics = Self {
            bus_mv,
            current_ma: reader.i32_le()?,
            power_mw: reader.u32_le()?,
            energy_uwh: reader.u32_le()?,
            peak_power_mw: reader.u32_le()?,
            flags,
        };
        reader.finish()?;
        Ok(metrics)
    }

    /// Formats a compact zero-`core::fmt`, zero-float power summary into `out`, e.g.
    /// `"5.02V 420mA 2108mW 12.4mWh"`.
    ///
    /// Omits the energy suffix when `energy_uwh == 0`. Returns `true` if the full summary fit
    /// without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = push_volts_centi(out, self.bus_mv);
        ok &= out.push_byte(b' ');
        ok &= out.push_i32(self.current_ma);
        ok &= out.push_str("mA ");
        ok &= out.push_u32(self.power_mw);
        ok &= out.push_str("mW");
        if self.energy_uwh > 0 {
            ok &= out.push_byte(b' ');
            ok &= out.push_tenths(self.energy_mwh_x10());
            ok &= out.push_str("mWh");
        }
        ok
    }
}

/// Formats millivolts as rounded hundredths of volts (`5_020` -> `"5.02V"`, `5_999` -> `"6.00V"`).
#[inline]
fn push_volts_centi<const N: usize>(out: &mut StrBuf<N>, bus_mv: u16) -> bool {
    let centi = (u32::from(bus_mv) + 5) / 10;
    let whole = centi / 100;
    let frac = centi % 100;
    let mut ok = out.push_u32(whole);
    ok &= out.push_byte(b'.');
    ok &= out.push_byte(b'0' + (frac / 10) as u8);
    ok &= out.push_byte(b'0' + (frac % 10) as u8);
    ok &= out.push_byte(b'V');
    ok
}

/// Zero-alloc, zero-float, zero-64-bit-div cumulative power & energy integrator (`44` bytes RAM;
/// `const fn` constructible for `static` storage).
///
/// Accumulates `power_mw` over explicit `dt_ms` / `dt_us` deltas or wrapping `u32` microsecond
/// timestamps (`record_at_us`) with exact sub-`uWh` remainder carrying (`rem_mw_ms < 3_600` and
/// `rem_us < 1_000`), tracking instantaneous readings, smoothed EMA average power, peak power,
/// and cumulative `energy_uwh` / `energy_mwh`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnergyMeter {
    last_current_ma: i32,
    last_power_mw: u32,
    avg_power_mw: u32,
    peak_power_mw: u32,
    energy_uwh: u32,
    rem_mw_ms: u32,
    rem_us: u32,
    last_ts_us: u32,
    samples: u32,
    last_bus_mv: u16,
    flags: u16,
    ema_shift: u8,
    has_ts: bool,
}

impl Default for EnergyMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl EnergyMeter {
    /// Default EMA shift (`3` -> smoothing factor `1/8`, matching `CpuLoadMeter`).
    pub const DEFAULT_EMA_SHIFT: u8 = 3;

    /// Creates an empty energy meter with [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates an empty energy meter with a custom EMA shift (`0..=15`; `0` = unsmoothed).
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        let shift = if ema_shift > 15 { 15 } else { ema_shift };
        Self {
            last_current_ma: 0,
            last_power_mw: 0,
            avg_power_mw: 0,
            peak_power_mw: 0,
            energy_uwh: 0,
            rem_mw_ms: 0,
            rem_us: 0,
            last_ts_us: 0,
            samples: 0,
            last_bus_mv: 0,
            flags: 0,
            ema_shift: shift,
            has_ts: false,
        }
    }

    /// Updates status flags (`FLAG_OVERCURRENT`, `FLAG_UNDERVOLT`, etc.) reported in snapshots.
    #[inline]
    pub fn set_flags(&mut self, flags: u16) {
        self.flags = flags;
    }

    /// Records a power sample `(bus_mv, current_ma, power_mw)` spanning `dt_ms` milliseconds and
    /// returns the updated [`PowerMetrics`] snapshot.
    ///
    /// Integrates `power_mw * dt_ms / 3_600` using pure 32-bit exact decomposition with remainder
    /// carrying (zero 64-bit division, zero quantization drift).
    #[inline]
    pub fn record_ms(
        &mut self,
        dt_ms: u32,
        bus_mv: u16,
        current_ma: i32,
        power_mw: u32,
    ) -> PowerMetrics {
        self.last_bus_mv = bus_mv;
        self.last_current_ma = current_ma;
        self.last_power_mw = power_mw;
        if power_mw > self.peak_power_mw {
            self.peak_power_mw = power_mw;
        }
        if self.samples == 0 || self.ema_shift == 0 {
            self.avg_power_mw = power_mw;
        } else {
            let s = u32::from(self.ema_shift);
            if power_mw >= self.avg_power_mw {
                self.avg_power_mw = self
                    .avg_power_mw
                    .saturating_add((power_mw - self.avg_power_mw) >> s);
            } else {
                self.avg_power_mw = self
                    .avg_power_mw
                    .saturating_sub((self.avg_power_mw - power_mw) >> s);
            }
        }
        self.samples = self.samples.saturating_add(1);
        if dt_ms > 0 && power_mw > 0 {
            self.accumulate_mw_ms(power_mw, dt_ms);
        }
        self.snapshot()
    }

    /// Like [`Self::record_ms`], computing `power_mw` from `(bus_mv, current_ma)` via
    /// [`PowerMetrics::power_mw_from_vi`].
    #[inline]
    pub fn record_vi_ms(&mut self, dt_ms: u32, bus_mv: u16, current_ma: i32) -> PowerMetrics {
        let power_mw = PowerMetrics::power_mw_from_vi(bus_mv, current_ma);
        self.record_ms(dt_ms, bus_mv, current_ma, power_mw)
    }

    /// Records a power sample spanning `dt_us` microseconds, carrying sub-millisecond remainders
    /// cleanly so high-rate polling never drops energy.
    #[inline]
    pub fn record_us(
        &mut self,
        dt_us: u32,
        bus_mv: u16,
        current_ma: i32,
        power_mw: u32,
    ) -> PowerMetrics {
        // Carry remainder microseconds cleanly without overflow: split dt_us into whole ms + rem.
        let whole_ms = dt_us / 1_000;
        let rem_total = self.rem_us + (dt_us % 1_000);
        let extra_ms = rem_total / 1_000;
        self.rem_us = rem_total % 1_000;
        self.record_ms(
            whole_ms.saturating_add(extra_ms),
            bus_mv,
            current_ma,
            power_mw,
        )
    }

    /// Records a power sample at a wrapping `u32` microsecond clock timestamp `now_us`.
    ///
    /// On the first call, primes the timestamp reference and records voltage/current/power with
    /// `dt = 0`; subsequent calls integrate `now_us.wrapping_sub(last_ts_us)`.
    #[inline]
    pub fn record_at_us(
        &mut self,
        now_us: u32,
        bus_mv: u16,
        current_ma: i32,
        power_mw: u32,
    ) -> PowerMetrics {
        let dt_us = if self.has_ts {
            now_us.wrapping_sub(self.last_ts_us)
        } else {
            self.has_ts = true;
            0
        };
        self.last_ts_us = now_us;
        self.record_us(dt_us, bus_mv, current_ma, power_mw)
    }

    /// Pure 32-bit exact integration of `(power_mw * dt_ms + rem_mw_ms) / 3_600` (zero `u64` div).
    #[inline]
    fn accumulate_mw_ms(&mut self, power_mw: u32, dt_ms: u32) {
        let pq = power_mw / MW_MS_PER_UWH;
        let pr = power_mw % MW_MS_PER_UWH;
        let dq = dt_ms / MW_MS_PER_UWH;
        let dr = dt_ms % MW_MS_PER_UWH;

        // pr <= 3_599, dr <= 3_599, rem_mw_ms < 3_600 => pr * dr + rem_mw_ms <= 12_956_400.
        let rem_total = pr * dr + self.rem_mw_ms;
        let duwh = pq
            .saturating_mul(dq)
            .saturating_mul(MW_MS_PER_UWH)
            .saturating_add(pq.saturating_mul(dr))
            .saturating_add(pr.saturating_mul(dq))
            .saturating_add(rem_total / MW_MS_PER_UWH);
        self.rem_mw_ms = rem_total % MW_MS_PER_UWH;
        self.energy_uwh = self.energy_uwh.saturating_add(duwh);
    }

    /// Returns the current [`PowerMetrics`] wire snapshot (auto-setting `FLAG_CHARGING` when
    /// `last_current_ma < 0`).
    #[inline]
    pub const fn snapshot(&self) -> PowerMetrics {
        let flags = if self.last_current_ma < 0 {
            self.flags | PowerMetrics::FLAG_CHARGING
        } else {
            self.flags
        };
        PowerMetrics {
            bus_mv: self.last_bus_mv,
            current_ma: self.last_current_ma,
            power_mw: self.last_power_mw,
            energy_uwh: self.energy_uwh,
            peak_power_mw: self.peak_power_mw,
            flags,
        }
    }

    #[inline]
    pub const fn energy_uwh(&self) -> u32 {
        self.energy_uwh
    }

    #[inline]
    pub const fn energy_mwh(&self) -> u32 {
        self.energy_uwh.saturating_add(500) / 1_000
    }

    #[inline]
    pub const fn avg_power_mw(&self) -> u32 {
        self.avg_power_mw
    }

    #[inline]
    pub const fn peak_power_mw(&self) -> u32 {
        self.peak_power_mw
    }

    #[inline]
    pub const fn samples(&self) -> u32 {
        self.samples
    }

    /// Formats the latest power snapshot into `out` without `core::fmt` or floats.
    #[inline]
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        self.snapshot().format_hud(out)
    }

    /// Clears all readings, integrated energy, remainders, and timestamp state while keeping
    /// `ema_shift`.
    pub fn reset(&mut self) {
        self.last_current_ma = 0;
        self.last_power_mw = 0;
        self.avg_power_mw = 0;
        self.peak_power_mw = 0;
        self.energy_uwh = 0;
        self.rem_mw_ms = 0;
        self.rem_us = 0;
        self.last_ts_us = 0;
        self.samples = 0;
        self.last_bus_mv = 0;
        self.flags = 0;
        self.has_ts = false;
    }
}
