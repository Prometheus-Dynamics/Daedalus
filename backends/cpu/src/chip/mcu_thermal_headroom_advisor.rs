//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! thermal rate-of-rise (`mC/s`), time-to-throttle predictor, and hysteretic throttle advisor
//! ([`McuThermalHeadroomAdvisor`]).
//!
//! Ingests `(temp_mc: i32, now_ms: u32)` samples into a fixed-capacity sliding window of depth
//! `W`, computes exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` millidegree
//! Celsius statistics (strictly omitting `min`), pure-32-bit thermal slope `rise_mc_per_s: i32`,
//! saturated `time_to_throttle_s: u32`, and hysteretic [`ThermalAdvice`] (`Nominal`,
//! `PreThrottle`, `ThrottleNow`, `EmergencyShutdown`) so proactive pacing never chatters across
//! thermal boundaries.
//!
//! Exports compact `/v1/platform/thermal-advisor` JSON via
//! [`write_thermal_headroom_advisor_json`].

use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in temperature samples (`64`).
pub const DEFAULT_THERMAL_ADVISOR_WINDOW: usize = 64;
/// Default warning threshold in millidegrees Celsius (`65,000 mC` = `65.0 C`).
pub const DEFAULT_WARN_TEMP_MC: i32 = 65_000;
/// Default throttle threshold in millidegrees Celsius (`75,000 mC` = `75.0 C`).
pub const DEFAULT_THROTTLE_TEMP_MC: i32 = 75_000;
/// Default emergency shutdown threshold in millidegrees Celsius (`85,000 mC` = `85.0 C`).
pub const DEFAULT_CRIT_TEMP_MC: i32 = 85_000;
/// Default proactive rate-of-rise ceiling in `mC/s` (`1,500 mC/s` = `1.5 C/s`).
pub const DEFAULT_MAX_RISE_MC_PER_S: i32 = 1_500;
/// Default de-escalation hysteresis band in millidegrees Celsius (`3,000 mC` = `3.0 C`).
pub const DEFAULT_THERMAL_HYSTERESIS_MC: i32 = 3_000;
/// Sentinel returned for `time_to_throttle_s` when temperature is flat or cooling (`u32::MAX`).
pub const TIME_TO_THROTTLE_INF_S: u32 = u32::MAX;

/// Hysteretic thermal throttle recommendation emitted by [`McuThermalHeadroomAdvisor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ThermalAdvice {
    /// Comfortable temperature and stable rate of rise.
    #[default]
    Nominal = 0,
    /// Approaching thermal ceiling or rapid rate of rise; begin proactive pacing trim.
    PreThrottle = 1,
    /// At or above throttle temperature; shed load / reduce FPS immediately.
    ThrottleNow = 2,
    /// At or above critical temperature; enter emergency thermal shutdown.
    EmergencyShutdown = 3,
}

impl ThermalAdvice {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::PreThrottle => "pre_throttle",
            Self::ThrottleNow => "throttle_now",
            Self::EmergencyShutdown => "emergency_shutdown",
        }
    }
}

/// Configuration for [`McuThermalHeadroomAdvisor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalHeadroomConfig {
    /// Warning temperature threshold in millidegrees Celsius.
    pub warn_temp_mc: i32,
    /// Active throttle temperature threshold in millidegrees Celsius (`>= warn_temp_mc`).
    pub throttle_temp_mc: i32,
    /// Critical emergency shutdown threshold in millidegrees Celsius (`>= throttle_temp_mc`).
    pub crit_temp_mc: i32,
    /// Maximum tolerated positive rate of rise in `mC/s` (`>= 1`).
    pub max_rise_mc_per_s: i32,
    /// De-escalation hysteresis band in millidegrees Celsius (`>= 0`).
    pub hysteresis_mc: i32,
}

impl Default for ThermalHeadroomConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ThermalHeadroomConfig {
    /// Default MCU thermal envelope (`65 / 75 / 85 C`, `1.5 C/s` rise cap, `3.0 C` hysteresis).
    pub const fn new() -> Self {
        Self {
            warn_temp_mc: DEFAULT_WARN_TEMP_MC,
            throttle_temp_mc: DEFAULT_THROTTLE_TEMP_MC,
            crit_temp_mc: DEFAULT_CRIT_TEMP_MC,
            max_rise_mc_per_s: DEFAULT_MAX_RISE_MC_PER_S,
            hysteresis_mc: DEFAULT_THERMAL_HYSTERESIS_MC,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.throttle_temp_mc < self.warn_temp_mc {
            self.throttle_temp_mc = self.warn_temp_mc;
        }
        if self.crit_temp_mc < self.throttle_temp_mc {
            self.crit_temp_mc = self.throttle_temp_mc;
        }
        if self.max_rise_mc_per_s < 1 {
            self.max_rise_mc_per_s = 1;
        }
        if self.hysteresis_mc < 0 {
            self.hysteresis_mc = 0;
        }
        self
    }
}

/// One temperature observation `(temp_mc, now_ms)` ingested by [`McuThermalHeadroomAdvisor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThermalHeadroomSample {
    /// Temperature in millidegrees Celsius (e.g. `62_500` = `62.5 C`).
    pub temp_mc: i32,
    /// Monotonic wrapping millisecond timestamp.
    pub now_ms: u32,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` signed millidegree
/// temperature stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThermalHeadroomDistStats {
    pub samples: u32,
    pub avg_mc: i32,
    pub p50_mc: i32,
    pub p90_mc: i32,
    pub p99_mc: i32,
    pub max_mc: i32,
    pub lifetime_max_mc: i32,
}

/// Complete point-in-time snapshot of [`McuThermalHeadroomAdvisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThermalHeadroomSnapshot {
    pub advice: ThermalAdvice,
    pub current_temp_mc: i32,
    pub headroom_to_throttle_mc: i32,
    pub rise_mc_per_s: i32,
    pub time_to_throttle_s: u32,
    pub warn_temp_mc: i32,
    pub throttle_temp_mc: i32,
    pub crit_temp_mc: i32,
    pub max_rise_mc_per_s: i32,
    pub hysteresis_mc: i32,
    pub window_samples: u32,
    pub lifetime_samples: u32,
    pub advice_transitions: u32,
    pub temp_mc: ThermalHeadroomDistStats,
}

/// Computes pure-32-bit rounded thermal slope in `mC/s` from `(oldest_temp_mc, newest_temp_mc,
/// dt_ms)` with zero floats, zero `div64`, and zero overflow.
pub const fn compute_rise_mc_per_s(oldest_temp_mc: i32, newest_temp_mc: i32, dt_ms: u32) -> i32 {
    if dt_ms == 0 {
        return 0;
    }
    let delta = newest_temp_mc.saturating_sub(oldest_temp_mc);
    let neg = delta < 0;
    let mag = delta.unsigned_abs();
    let q = mag / dt_ms;
    let r = mag % dt_ms;
    let bits = 32 - r.leading_zeros();
    let shift = bits.saturating_sub(22);
    let rs = r >> shift;
    let ds = dt_ms >> shift;
    let frac = match (rs * 1_000 + (ds >> 1)).checked_div(ds) {
        Some(v) => v,
        None => 0,
    };
    let rate_u32 = q.saturating_mul(1_000).saturating_add(frac);
    let clamped = if rate_u32 > i32::MAX as u32 {
        i32::MAX
    } else {
        rate_u32 as i32
    };
    if neg { -clamped } else { clamped }
}

/// Computes conservative pure-32-bit integer seconds until `throttle_temp_mc` is reached:
/// - `0` when `current_temp_mc >= throttle_temp_mc`,
/// - [`TIME_TO_THROTTLE_INF_S`] (`u32::MAX`) when `rise_mc_per_s <= 0`,
/// - `headroom_mc / rise_mc_per_s` otherwise.
#[inline]
pub const fn compute_time_to_throttle_s(
    current_temp_mc: i32,
    throttle_temp_mc: i32,
    rise_mc_per_s: i32,
) -> u32 {
    if current_temp_mc >= throttle_temp_mc {
        return 0;
    }
    if rise_mc_per_s <= 0 {
        return TIME_TO_THROTTLE_INF_S;
    }
    let headroom = throttle_temp_mc.saturating_sub(current_temp_mc) as u32;
    headroom / (rise_mc_per_s as u32)
}

/// Zero-alloc `#![no_std]` thermal slope, time-to-throttle predictor, and hysteretic advisor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuThermalHeadroomAdvisor<const W: usize = DEFAULT_THERMAL_ADVISOR_WINDOW> {
    cfg: ThermalHeadroomConfig,
    temp_ring: [i32; W],
    ts_ring: [u32; W],
    head: usize,
    count: usize,
    current_temp_mc: i32,
    rise_mc_per_s: i32,
    advice: ThermalAdvice,
    advice_transitions: u32,
    lifetime_samples: u32,
    lifetime_max_mc: i32,
    has_sample: bool,
}

impl<const W: usize> Default for McuThermalHeadroomAdvisor<W> {
    fn default() -> Self {
        Self::new(ThermalHeadroomConfig::new())
    }
}

impl<const W: usize> McuThermalHeadroomAdvisor<W> {
    /// Creates an empty advisor with normalized `cfg`.
    pub const fn new(cfg: ThermalHeadroomConfig) -> Self {
        Self {
            cfg: cfg.normalized(),
            temp_ring: [0; W],
            ts_ring: [0; W],
            head: 0,
            count: 0,
            current_temp_mc: 0,
            rise_mc_per_s: 0,
            advice: ThermalAdvice::Nominal,
            advice_transitions: 0,
            lifetime_samples: 0,
            lifetime_max_mc: 0,
            has_sample: false,
        }
    }

    #[inline]
    pub const fn config(&self) -> &ThermalHeadroomConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: ThermalHeadroomConfig) {
        self.cfg = cfg.normalized();
    }

    #[inline]
    pub const fn advice(&self) -> ThermalAdvice {
        self.advice
    }

    #[inline]
    pub const fn rise_mc_per_s(&self) -> i32 {
        self.rise_mc_per_s
    }

    /// Resets sliding window, slope, advice state, and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`ThermalHeadroomSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: ThermalHeadroomSample) -> ThermalAdvice {
        self.record(sample.temp_mc, sample.now_ms)
    }

    /// Ingests `(temp_mc, now_ms)` in `O(1)` time, updates thermal slope and hysteretic state,
    /// and returns the current [`ThermalAdvice`].
    pub fn record(&mut self, temp_mc: i32, now_ms: u32) -> ThermalAdvice {
        if !self.has_sample || temp_mc > self.lifetime_max_mc {
            self.lifetime_max_mc = temp_mc;
        }
        self.has_sample = true;
        self.current_temp_mc = temp_mc;
        self.lifetime_samples = self.lifetime_samples.saturating_add(1);

        if W > 0 {
            self.temp_ring[self.head] = temp_mc;
            self.ts_ring[self.head] = now_ms;
            if self.count < W {
                self.count += 1;
            }
            let newest_idx = self.head;
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
            if self.count >= 2 {
                let oldest_idx = if self.count == W { self.head } else { 0 };
                let dt_ms = self.ts_ring[newest_idx].wrapping_sub(self.ts_ring[oldest_idx]);
                self.rise_mc_per_s = compute_rise_mc_per_s(
                    self.temp_ring[oldest_idx],
                    self.temp_ring[newest_idx],
                    dt_ms,
                );
            } else {
                self.rise_mc_per_s = 0;
            }
        } else {
            self.rise_mc_per_s = 0;
        }

        let next = self.next_advice(temp_mc, self.rise_mc_per_s);
        if next != self.advice {
            self.advice = next;
            self.advice_transitions = self.advice_transitions.saturating_add(1);
        }
        self.advice
    }

    /// Captures a complete point-in-time snapshot with monotonic millidegree stats, slope,
    /// time-to-throttle, headroom, and hysteretic [`ThermalAdvice`].
    pub fn snapshot(&self) -> ThermalHeadroomSnapshot {
        let temp_mc = compute_temp_dist_stats(&self.temp_ring, self.count, self.lifetime_max_mc);
        let headroom_to_throttle_mc = if self.has_sample {
            self.cfg
                .throttle_temp_mc
                .saturating_sub(self.current_temp_mc)
        } else {
            self.cfg.throttle_temp_mc
        };
        let time_to_throttle_s = if self.has_sample {
            compute_time_to_throttle_s(
                self.current_temp_mc,
                self.cfg.throttle_temp_mc,
                self.rise_mc_per_s,
            )
        } else {
            TIME_TO_THROTTLE_INF_S
        };

        ThermalHeadroomSnapshot {
            advice: self.advice,
            current_temp_mc: self.current_temp_mc,
            headroom_to_throttle_mc,
            rise_mc_per_s: self.rise_mc_per_s,
            time_to_throttle_s,
            warn_temp_mc: self.cfg.warn_temp_mc,
            throttle_temp_mc: self.cfg.throttle_temp_mc,
            crit_temp_mc: self.cfg.crit_temp_mc,
            max_rise_mc_per_s: self.cfg.max_rise_mc_per_s,
            hysteresis_mc: self.cfg.hysteresis_mc,
            window_samples: self.count as u32,
            lifetime_samples: self.lifetime_samples,
            advice_transitions: self.advice_transitions,
            temp_mc,
        }
    }

    fn next_advice(&self, temp_mc: i32, rise_mc_per_s: i32) -> ThermalAdvice {
        // Immediate upward escalation on hard thresholds.
        if temp_mc >= self.cfg.crit_temp_mc {
            return ThermalAdvice::EmergencyShutdown;
        }
        let hyst = self.cfg.hysteresis_mc;
        let crit_clear = self.cfg.crit_temp_mc.saturating_sub(hyst);
        if self.advice == ThermalAdvice::EmergencyShutdown && temp_mc > crit_clear {
            return ThermalAdvice::EmergencyShutdown;
        }

        if temp_mc >= self.cfg.throttle_temp_mc {
            return ThermalAdvice::ThrottleNow;
        }
        let throttle_clear = self.cfg.throttle_temp_mc.saturating_sub(hyst);
        if self.advice >= ThermalAdvice::ThrottleNow && temp_mc > throttle_clear {
            return ThermalAdvice::ThrottleNow;
        }

        let rapid_rise = rise_mc_per_s >= self.cfg.max_rise_mc_per_s;
        if temp_mc >= self.cfg.warn_temp_mc || rapid_rise {
            return ThermalAdvice::PreThrottle;
        }
        let warn_clear = self.cfg.warn_temp_mc.saturating_sub(hyst);
        let rise_clear = self.cfg.max_rise_mc_per_s >> 1;
        if self.advice >= ThermalAdvice::PreThrottle
            && (temp_mc > warn_clear || rise_mc_per_s > rise_clear)
        {
            return ThermalAdvice::PreThrottle;
        }

        ThermalAdvice::Nominal
    }
}

/// Serializes [`ThermalHeadroomSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/platform/thermal-advisor` (strictly omitting `min` keys).
pub fn write_thermal_headroom_advisor_json(
    out: &mut [u8],
    snap: &ThermalHeadroomSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/platform/thermal-advisor\",\"advice\":\"")?;
    w.bytes(snap.advice.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_i32(&mut w, b",\"current_temp_mc\":", snap.current_temp_mc)?;
    json_i32(
        &mut w,
        b",\"headroom_to_throttle_mc\":",
        snap.headroom_to_throttle_mc,
    )?;
    json_i32(&mut w, b",\"rise_mc_per_s\":", snap.rise_mc_per_s)?;
    w.bytes(b",\"time_to_throttle_s\":")?;
    if snap.time_to_throttle_s == TIME_TO_THROTTLE_INF_S {
        w.bytes(b"null")?;
    } else {
        w.u32(snap.time_to_throttle_s)?;
    }
    json_i32(&mut w, b",\"warn_temp_mc\":", snap.warn_temp_mc)?;
    json_i32(&mut w, b",\"throttle_temp_mc\":", snap.throttle_temp_mc)?;
    json_i32(&mut w, b",\"crit_temp_mc\":", snap.crit_temp_mc)?;
    json_i32(&mut w, b",\"max_rise_mc_per_s\":", snap.max_rise_mc_per_s)?;
    json_i32(&mut w, b",\"hysteresis_mc\":", snap.hysteresis_mc)?;
    json_u32(&mut w, b",\"window_samples\":", snap.window_samples)?;
    json_u32(&mut w, b",\"lifetime_samples\":", snap.lifetime_samples)?;
    json_u32(&mut w, b",\"advice_transitions\":", snap.advice_transitions)?;
    w.bytes(b",\"temp_mc\":")?;
    write_temp_dist_json(&mut w, &snap.temp_mc)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
fn json_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn json_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_temp_dist_json(
    w: &mut ByteWriter<'_>,
    stats: &ThermalHeadroomDistStats,
) -> Result<(), WebFrameError> {
    json_u32(w, b"{\"samples\":", stats.samples)?;
    json_i32(w, b",\"avg\":", stats.avg_mc)?;
    json_i32(w, b",\"p50\":", stats.p50_mc)?;
    json_i32(w, b",\"p90\":", stats.p90_mc)?;
    json_i32(w, b",\"p99\":", stats.p99_mc)?;
    json_i32(w, b",\"max\":", stats.max_mc)?;
    json_i32(w, b",\"lifetime_max\":", stats.lifetime_max_mc)?;
    w.byte(b'}')
}

fn compute_temp_dist_stats<const W: usize>(
    ring: &[i32; W],
    count: usize,
    lifetime_max_mc: i32,
) -> ThermalHeadroomDistStats {
    if count == 0 || W == 0 {
        return ThermalHeadroomDistStats {
            samples: 0,
            avg_mc: 0,
            p50_mc: 0,
            p90_mc: 0,
            p99_mc: 0,
            max_mc: 0,
            lifetime_max_mc,
        };
    }
    let n = if count > W { W } else { count };
    let mut sorted = [0i32; W];
    let mut i = 0usize;
    while i < n {
        sorted[i] = ring[i];
        i += 1;
    }

    let mut pos = 1usize;
    while pos < n {
        let key = sorted[pos];
        let mut j = pos;
        while j > 0 && sorted[j - 1] > key {
            sorted[j] = sorted[j - 1];
            j -= 1;
        }
        sorted[j] = key;
        pos += 1;
    }

    // Overflow-free pure-32-bit exact integer mean for signed i32 via offset from sorted[0].
    let base = sorted[0];
    let n_u32 = n as u32;
    let mut q_sum = 0u32;
    let mut r_sum = 0u32;
    let mut k = 0usize;
    while k < n {
        let off = sorted[k].wrapping_sub(base) as u32;
        q_sum = q_sum.saturating_add(off / n_u32);
        r_sum += off % n_u32;
        if r_sum >= n_u32 {
            q_sum = q_sum.saturating_add(1);
            r_sum -= n_u32;
        }
        k += 1;
    }
    let avg_mc = base.wrapping_add(q_sum as i32);

    ThermalHeadroomDistStats {
        samples: n_u32,
        avg_mc,
        p50_mc: sorted[quantile_index(n, 50)],
        p90_mc: sorted[quantile_index(n, 90)],
        p99_mc: sorted[quantile_index(n, 99)],
        max_mc: sorted[n - 1],
        lifetime_max_mc,
    }
}

#[inline]
const fn quantile_index(n: usize, pct: usize) -> usize {
    if n <= 1 {
        return 0;
    }
    let rank = (n.saturating_mul(pct).saturating_add(99)) / 100;
    if rank == 0 {
        0
    } else if rank >= n {
        n - 1
    } else {
        rank - 1
    }
}
