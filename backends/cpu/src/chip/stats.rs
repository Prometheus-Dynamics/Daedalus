//! Zero-float, zero-alloc frame-rate metering ([`FpsMeter`]), CPU utilization metering
//! ([`CpuLoadMeter`]), compact power-of-two microsecond latency histograms ([`LatencyHist`]), and
//! fixed-width [`DeviceStats`] telemetry (`tag = 0x05`) for bare-metal device-stats dashboards.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_DEVICE_STATS, WIRE_VERSION, WireError, Write};

const MAX_EMA_SHIFT: u8 = 15;
const MAX_BASE_SHIFT: u8 = 24;

/// Converts `(active_us, period_us)` into rounded permille (`0..=1000`, where `642` = `64.2%`).
///
/// Uses pure 32-bit unsigned arithmetic (zero floats, zero 64-bit division). Returns `0` when
/// `period_us == 0` and clamps to `1000` when `active_us >= period_us`.
#[inline]
pub const fn ratio_to_permille(active_us: u32, period_us: u32) -> u16 {
    if period_us == 0 {
        return 0;
    }
    if active_us >= period_us {
        return 1000;
    }
    let bits = 32 - period_us.leading_zeros();
    let shift = bits.saturating_sub(22);
    let a = active_us >> shift;
    let p = period_us >> shift;
    let rounded = (a * 1000 + (p >> 1)) / p;
    if rounded > 1000 { 1000 } else { rounded as u16 }
}

/// Converts a microsecond frame period to rounded tenths of frames per second (`fps_x10`, e.g.
/// `33_333 us` -> `300` = `30.0 FPS`, `8_333 us` -> `1200` = `120.0 FPS`).
///
/// Uses pure 32-bit unsigned arithmetic (zero floats, zero 64-bit division). Returns `0` for a
/// zero period or periods slower than `0.05 FPS` (`> 20_000_000 us`).
#[inline]
pub const fn period_us_to_fps_x10(period_us: u32) -> u32 {
    if period_us == 0 || period_us > 20_000_000 {
        return 0;
    }
    (10_000_000 + (period_us >> 1)) / period_us
}

/// Zero-float, zero-alloc frame-rate meter tracking rolling integer EMA and instantaneous
/// tenths-of-FPS (`fps_x10`) over `u32` microsecond periods or wrapping `u32` timestamps.
///
/// Occupies 20 bytes of RAM and is `const fn` constructible for `static` storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FpsMeter {
    ema_shift: u8,
    has_stamp: bool,
    last_stamp_us: u32,
    last_period_us: u32,
    ema_period_us: u32,
    frames: u32,
}

impl Default for FpsMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl FpsMeter {
    /// Default EMA shift (`3` -> `alpha = 1/8`).
    pub const DEFAULT_EMA_SHIFT: u8 = 3;

    /// Creates an empty meter with [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates an empty meter with a custom EMA shift (`0..=15`).
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        let shift = if ema_shift > MAX_EMA_SHIFT {
            MAX_EMA_SHIFT
        } else {
            ema_shift
        };
        Self {
            ema_shift: shift,
            has_stamp: false,
            last_stamp_us: 0,
            last_period_us: 0,
            ema_period_us: 0,
            frames: 0,
        }
    }

    /// Records one frame period in microseconds and returns the updated smoothed `fps_x10`.
    #[inline]
    pub fn tick_period(&mut self, period_us: u32) -> u32 {
        self.last_period_us = period_us;
        if self.frames == 0 {
            self.ema_period_us = period_us;
            self.frames = 1;
            return self.fps_x10();
        }
        if period_us > self.ema_period_us {
            let step = ((period_us - self.ema_period_us) >> self.ema_shift).max(1);
            self.ema_period_us = self.ema_period_us.saturating_add(step);
        } else if period_us < self.ema_period_us {
            let step = ((self.ema_period_us - period_us) >> self.ema_shift).max(1);
            self.ema_period_us = self.ema_period_us.saturating_sub(step);
        }
        self.frames = self.frames.saturating_add(1);
        self.fps_x10()
    }

    /// Records one wrapping `u32` microsecond timestamp (e.g. from [`super::StageClock::now_us`]).
    ///
    /// The first call primes the timestamp reference and returns `None`; every subsequent call
    /// computes `now_us.wrapping_sub(prev)` and returns `Some(smoothed_fps_x10)`.
    #[inline]
    pub fn tick_at(&mut self, now_us: u32) -> Option<u32> {
        if !self.has_stamp {
            self.has_stamp = true;
            self.last_stamp_us = now_us;
            return None;
        }
        let period_us = now_us.wrapping_sub(self.last_stamp_us);
        self.last_stamp_us = now_us;
        Some(self.tick_period(period_us))
    }

    /// Smoothed frame rate in tenths of FPS (`300` = `30.0 FPS`, `1200` = `120.0 FPS`).
    #[inline]
    pub const fn fps_x10(&self) -> u32 {
        period_us_to_fps_x10(self.ema_period_us)
    }

    /// Instantaneous frame rate in tenths of FPS from the most recent frame period.
    #[inline]
    pub const fn instant_fps_x10(&self) -> u32 {
        period_us_to_fps_x10(self.last_period_us)
    }

    #[inline]
    pub const fn ema_period_us(&self) -> u32 {
        self.ema_period_us
    }

    #[inline]
    pub const fn last_period_us(&self) -> u32 {
        self.last_period_us
    }

    #[inline]
    pub const fn frames(&self) -> u32 {
        self.frames
    }

    /// Clears recorded periods and timestamp reference while keeping `ema_shift`.
    pub fn reset(&mut self) {
        self.has_stamp = false;
        self.last_stamp_us = 0;
        self.last_period_us = 0;
        self.ema_period_us = 0;
        self.frames = 0;
    }
}

/// Zero-float, zero-alloc CPU utilization meter tracking active work time vs total frame/loop
/// period in integer permille (`0..=1000`, i.e. tenths of a percent: `642` = `64.2%`).
///
/// Uses pure 32-bit unsigned arithmetic (zero floats, zero 64-bit division), occupies 12 bytes
/// of RAM, and is `const fn` constructible for `static` storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct CpuLoadMeter {
    ema_shift: u8,
    last_permille: u16,
    ema_permille: u16,
    peak_permille: u16,
    samples: u32,
}

impl Default for CpuLoadMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl CpuLoadMeter {
    /// Default EMA shift (`3` -> `alpha = 1/8`).
    pub const DEFAULT_EMA_SHIFT: u8 = 3;

    /// Creates an empty load meter with [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates an empty load meter with a custom EMA shift (`0..=15`; values above `15` clamp).
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        let shift = if ema_shift > MAX_EMA_SHIFT {
            MAX_EMA_SHIFT
        } else {
            ema_shift
        };
        Self {
            ema_shift: shift,
            last_permille: 0,
            ema_permille: 0,
            peak_permille: 0,
            samples: 0,
        }
    }

    /// Records one `(active_us, period_us)` measurement and returns the updated smoothed
    /// `busy_permille` (`0..=1000`).
    ///
    /// Ignores zero-period samples (`period_us == 0`) without altering the EMA or peak.
    #[inline]
    pub fn record(&mut self, active_us: u32, period_us: u32) -> u16 {
        if period_us == 0 {
            return self.ema_permille;
        }
        self.record_permille(ratio_to_permille(active_us, period_us))
    }

    /// Records a precomputed utilization sample in permille (clamped to `0..=1000`) and returns
    /// the updated smoothed `busy_permille`.
    #[inline]
    pub fn record_permille(&mut self, permille: u16) -> u16 {
        let clamped = if permille > 1000 { 1000 } else { permille };
        self.last_permille = clamped;
        if clamped > self.peak_permille {
            self.peak_permille = clamped;
        }
        if self.samples == 0 {
            self.ema_permille = clamped;
            self.samples = 1;
            return self.ema_permille;
        }
        if clamped > self.ema_permille {
            let step = ((clamped - self.ema_permille) >> self.ema_shift).max(1);
            self.ema_permille = self.ema_permille.saturating_add(step).min(1000);
        } else if clamped < self.ema_permille {
            let step = ((self.ema_permille - clamped) >> self.ema_shift).max(1);
            self.ema_permille = self.ema_permille.saturating_sub(step);
        }
        self.samples = self.samples.saturating_add(1);
        self.ema_permille
    }

    /// Smoothed CPU utilization in permille (`0..=1000`, e.g. `642` = `64.2%`).
    #[inline]
    pub const fn busy_permille(&self) -> u16 {
        self.ema_permille
    }

    /// Smoothed CPU utilization in tenths of a percent (`642` = `64.2%`; alias for
    /// [`Self::busy_permille`]).
    #[inline]
    pub const fn busy_pct_x10(&self) -> u16 {
        self.ema_permille
    }

    /// Remaining smoothed headroom in permille (`1000 - busy_permille`, `0..=1000`).
    #[inline]
    pub const fn headroom_permille(&self) -> u16 {
        1000 - self.ema_permille
    }

    /// Instantaneous CPU utilization in permille from the most recent sample (`0..=1000`).
    #[inline]
    pub const fn last_permille(&self) -> u16 {
        self.last_permille
    }

    /// Peak observed CPU utilization in permille since creation, [`Self::clear_peak`], or
    /// [`Self::reset`].
    #[inline]
    pub const fn peak_permille(&self) -> u16 {
        self.peak_permille
    }

    #[inline]
    pub const fn samples(&self) -> u32 {
        self.samples
    }

    #[inline]
    pub const fn ema_shift(&self) -> u8 {
        self.ema_shift
    }

    /// Resets the tracked peak to the current smoothed utilization.
    pub fn clear_peak(&mut self) {
        self.peak_permille = self.ema_permille;
    }

    /// Clears all recorded samples, EMA, and peak while keeping `ema_shift`.
    pub fn reset(&mut self) {
        self.last_permille = 0;
        self.ema_permille = 0;
        self.peak_permille = 0;
        self.samples = 0;
    }

    /// Formats a compact zero-`core::fmt`, zero-float CPU load label into `out`, e.g.
    /// `"CPU:64.2%"`. Returns `true` if the full label fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("CPU:");
        ok &= out.push_tenths(u32::from(self.ema_permille));
        ok &= out.push_byte(b'%');
        ok
    }
}

/// Compact power-of-two microsecond latency histogram (`~48` B RAM for `B = 14`), giving
/// zero-float, zero-64-bit-div integer `avg`, `p50`, `p90`, `p99`, and exact `max` microsecond
/// latency metrics.
///
/// Bucket `b` covers durations up to `1 << (base_shift + b)` microseconds; samples above the
/// highest bucket land in bucket `B - 1` (bounded by exact [`Self::max_us`]). When any `u16`
/// bucket reaches `u16::MAX`, all buckets are halved together so long-running high-FPS sessions
/// preserve relative percentile accuracy without overflow. The running `avg_us` accumulator
/// likewise halves on 32-bit saturation so multi-day runs never overflow or need 64-bit division.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyHist<const B: usize> {
    total: u32,
    min_us: u32,
    max_us: u32,
    sum_us: u32,
    avg_count: u32,
    base_shift: u8,
    buckets: [u16; B],
}

impl<const B: usize> Default for LatencyHist<B> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const B: usize> LatencyHist<B> {
    /// Creates an empty histogram with `1 us` base resolution (`bucket 0` = `<= 1 us`,
    /// `bucket b` = `<= 2^b us`). `const fn` for `static` placement.
    pub const fn new() -> Self {
        Self::with_base_shift(0)
    }

    /// Creates an empty histogram with `2^base_shift` microsecond base resolution (for example
    /// `base_shift = 4` gives `16 us` base resolution so `B = 14` covers `16 us..131 ms` in 52 B
    /// RAM and `B = 16` covers `16 us..524 ms` in 56 B RAM).
    pub const fn with_base_shift(base_shift: u8) -> Self {
        let shift = if base_shift > MAX_BASE_SHIFT {
            MAX_BASE_SHIFT
        } else {
            base_shift
        };
        Self {
            total: 0,
            min_us: 0,
            max_us: 0,
            sum_us: 0,
            avg_count: 0,
            base_shift: shift,
            buckets: [0; B],
        }
    }

    pub const fn base_shift(&self) -> u8 {
        self.base_shift
    }

    pub const fn len(&self) -> usize {
        B
    }

    pub const fn is_empty(&self) -> bool {
        B == 0
    }

    /// Current sum of all bucket counts (recomputed when buckets halve at `u16::MAX`).
    #[inline]
    pub const fn count(&self) -> u32 {
        self.total
    }

    /// Integer mean latency in microseconds (`0` when no samples have been recorded).
    ///
    /// Uses pure 32-bit unsigned arithmetic (zero floats, zero 64-bit division).
    #[inline]
    pub const fn avg_us(&self) -> u32 {
        match self.sum_us.checked_div(self.avg_count) {
            Some(v) => v,
            None => 0,
        }
    }

    /// Exact maximum sample observed in microseconds since creation or [`Self::reset`].
    #[inline]
    pub const fn max_us(&self) -> u32 {
        self.max_us
    }

    pub const fn buckets(&self) -> &[u16; B] {
        &self.buckets
    }

    /// Nominal upper bound in microseconds of `bucket` (`1 << (base_shift + bucket)`).
    #[inline]
    pub const fn bucket_upper_us(&self, bucket: usize) -> u32 {
        let shift = self.base_shift as u32 + bucket as u32;
        if shift >= 32 { u32::MAX } else { 1u32 << shift }
    }

    /// Maps `duration_us` to its power-of-two bucket index (`0..B`), clamping to `B - 1`.
    #[inline]
    pub const fn bucket_of(&self, duration_us: u32) -> usize {
        if B <= 1 {
            return 0;
        }
        let scaled = if self.base_shift == 0 {
            duration_us
        } else {
            let unit_minus_one = (1u32 << self.base_shift) - 1;
            duration_us.saturating_add(unit_minus_one) >> self.base_shift
        };
        let idx = if scaled <= 1 {
            0
        } else {
            (32 - (scaled - 1).leading_zeros()) as usize
        };
        if idx >= B { B - 1 } else { idx }
    }

    /// Records one latency sample in microseconds.
    #[inline]
    pub fn record(&mut self, duration_us: u32) {
        if B == 0 {
            return;
        }
        if self.total == 0 {
            self.min_us = duration_us;
            self.max_us = duration_us;
        } else {
            if duration_us < self.min_us {
                self.min_us = duration_us;
            }
            if duration_us > self.max_us {
                self.max_us = duration_us;
            }
        }
        if self.avg_count > 0
            && (self.sum_us > u32::MAX - duration_us || self.avg_count == u32::MAX)
        {
            self.sum_us >>= 1;
            self.avg_count >>= 1;
            if self.sum_us > u32::MAX - duration_us {
                self.sum_us = 0;
                self.avg_count = 0;
            }
        }
        self.sum_us = self.sum_us.saturating_add(duration_us);
        self.avg_count = self.avg_count.saturating_add(1);

        let idx = self.bucket_of(duration_us);
        if self.buckets[idx] == u16::MAX {
            self.halve_buckets();
        }
        self.buckets[idx] += 1;
        self.total = self.total.saturating_add(1);
    }

    fn halve_buckets(&mut self) {
        let mut sum = 0u32;
        for count in &mut self.buckets {
            *count >>= 1;
            sum = sum.saturating_add(u32::from(*count));
        }
        self.total = sum;
    }

    /// Returns the integer microsecond percentile estimate for `pct` (`1..=100`), clamped to
    /// `[min_us, max_us]` so `p50 <= p90 <= p99 <= max_us` always holds, or `0` when empty.
    #[inline]
    pub fn percentile_us(&self, pct: u8) -> u32 {
        if B == 0 || self.total == 0 {
            return 0;
        }
        let p = u32::from(pct.clamp(1, 100));
        let target = if self.total <= u32::MAX / 100 {
            (self.total * p).div_ceil(100)
        } else {
            (self.total / 100).saturating_mul(p).max(1)
        };
        let mut seen = 0u32;
        for (idx, &count) in self.buckets.iter().enumerate() {
            seen = seen.saturating_add(u32::from(count));
            if seen >= target {
                let upper = self.bucket_upper_us(idx);
                let val = if idx + 1 == B && self.max_us > upper {
                    self.max_us
                } else {
                    upper.min(self.max_us)
                };
                return val.max(self.min_us);
            }
        }
        self.max_us
    }

    #[inline]
    pub fn p50_us(&self) -> u32 {
        self.percentile_us(50)
    }

    #[inline]
    pub fn p90_us(&self) -> u32 {
        self.percentile_us(90)
    }

    #[inline]
    pub fn p95_us(&self) -> u32 {
        self.percentile_us(95)
    }

    #[inline]
    pub fn p99_us(&self) -> u32 {
        self.percentile_us(99)
    }

    /// Clears all bucket counts, `min_us`, `max_us`, `sum_us`, and `avg_count` while keeping
    /// `base_shift`.
    pub fn reset(&mut self) {
        self.total = 0;
        self.min_us = 0;
        self.max_us = 0;
        self.sum_us = 0;
        self.avg_count = 0;
        self.buckets = [0; B];
    }
}

/// Compact zero-float device telemetry snapshot (`52` bytes fixed-width little-endian, tag `0x05`).
///
/// Combines frame rate, latency summary (`avg`, `p50`, `p90`, `p99`, `max`), heap usage, chip
/// temperature, uptime, CPU clock, active core count, and frame/drop counters in a single
/// deterministic byte frame suitable for serial or network telemetry topics without `serde_json`
/// or heap allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DeviceStats {
    /// Smoothed frame rate in tenths of FPS (e.g. `300` = `30.0 FPS`).
    pub fps_x10: u32,
    /// Mean frame latency in microseconds.
    pub avg_us: u32,
    /// Median frame latency upper bound in microseconds.
    pub p50_us: u32,
    /// 90th-percentile frame latency upper bound in microseconds.
    pub p90_us: u32,
    /// 99th-percentile frame latency upper bound in microseconds.
    pub p99_us: u32,
    /// Maximum observed frame latency in microseconds.
    pub max_us: u32,
    /// Used heap memory in bytes (`0` on heapless firmware).
    pub heap_used_bytes: u32,
    /// Free heap memory in bytes (`0` when unknown).
    pub heap_free_bytes: u32,
    /// Device uptime in seconds.
    pub uptime_s: u32,
    /// Total frames processed.
    pub frame_count: u32,
    /// Total frames dropped or overwritten.
    pub drop_count: u32,
    /// Die or board temperature in tenths of degrees Celsius ([`Self::TEMP_NA`] = unavailable).
    pub temp_c_x10: i16,
    /// Active CPU frequency in MHz (`0` when unknown).
    pub cpu_mhz: u16,
    /// Number of active processing cores (`1` for single-core, `2` for dual-core, etc.).
    pub active_cores: u8,
}

impl Default for DeviceStats {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl DeviceStats {
    /// Sentinel value for [`Self::temp_c_x10`] when no temperature sensor is present.
    pub const TEMP_NA: i16 = i16::MIN;

    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `48`-byte body).
    pub const WIRE_LEN: usize = 52;

    /// Zeroed stats with [`Self::TEMP_NA`] temperature.
    pub const EMPTY: Self = Self {
        fps_x10: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
        heap_used_bytes: 0,
        heap_free_bytes: 0,
        uptime_s: 0,
        frame_count: 0,
        drop_count: 0,
        temp_c_x10: Self::TEMP_NA,
        cpu_mhz: 0,
        active_cores: 0,
    };

    /// Populates `fps_x10`, `avg_us`, `p50_us`, `p90_us`, `p99_us`, `max_us`, and `frame_count`
    /// directly from an [`FpsMeter`] and [`LatencyHist`], leaving system fields at [`Self::EMPTY`]
    /// defaults.
    pub fn from_meters<const B: usize>(fps: &FpsMeter, hist: &LatencyHist<B>) -> Self {
        Self {
            fps_x10: fps.fps_x10(),
            avg_us: hist.avg_us(),
            p50_us: hist.p50_us(),
            p90_us: hist.p90_us(),
            p99_us: hist.p99_us(),
            max_us: hist.max_us(),
            frame_count: fps.frames(),
            ..Self::EMPTY
        }
    }

    /// Returns `Some(temp_c_x10)` when a valid temperature reading is present, or `None` for
    /// [`Self::TEMP_NA`].
    #[inline]
    pub const fn temp_c_x10(&self) -> Option<i16> {
        if self.temp_c_x10 == Self::TEMP_NA {
            None
        } else {
            Some(self.temp_c_x10)
        }
    }

    /// Encodes a deterministic 52-byte little-endian `DeviceStats` frame (`tag = 0x05`) into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_DEVICE_STATS, WIRE_VERSION, self.active_cores, 0]);
        out.u32_le(self.fps_x10);
        out.u32_le(self.avg_us);
        out.u32_le(self.p50_us);
        out.u32_le(self.p90_us);
        out.u32_le(self.p99_us);
        out.u32_le(self.max_us);
        out.u32_le(self.heap_used_bytes);
        out.u32_le(self.heap_free_bytes);
        out.u32_le(self.uptime_s);
        out.u32_le(self.frame_count);
        out.u32_le(self.drop_count);
        out.i16_le(self.temp_c_x10);
        out.u16_le(self.cpu_mhz);
        out.finish()
    }

    /// Decodes a deterministic 52-byte little-endian `DeviceStats` frame (`tag = 0x05`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let active_cores = reader.u8()?;
        let reserved = reader.u8()?;
        if tag != TAG_DEVICE_STATS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        let stats = Self {
            fps_x10: reader.u32_le()?,
            avg_us: reader.u32_le()?,
            p50_us: reader.u32_le()?,
            p90_us: reader.u32_le()?,
            p99_us: reader.u32_le()?,
            max_us: reader.u32_le()?,
            heap_used_bytes: reader.u32_le()?,
            heap_free_bytes: reader.u32_le()?,
            uptime_s: reader.u32_le()?,
            frame_count: reader.u32_le()?,
            drop_count: reader.u32_le()?,
            temp_c_x10: reader.i16_le()?,
            cpu_mhz: reader.u16_le()?,
            active_cores,
        };
        reader.finish()?;
        Ok(stats)
    }

    /// Formats a compact zero-`core::fmt`, zero-float status line into `out`, e.g.
    /// `"60.0 FPS AVG:16.4 P50:16.4 P90:16.4 P99:16.4 MAX:16.4ms HEAP:128K 41.5C D:1"`.
    ///
    /// Appends temperature only when `temp_c_x10 != TEMP_NA` and drop count only when
    /// `drop_count > 0`. Returns `true` if the full HUD line fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_tenths(self.fps_x10);
        ok &= out.push_str(" FPS AVG:");
        ok &= out.push_ms_tenths(self.avg_us);
        ok &= out.push_str(" P50:");
        ok &= out.push_ms_tenths(self.p50_us);
        ok &= out.push_str(" P90:");
        ok &= out.push_ms_tenths(self.p90_us);
        ok &= out.push_str(" P99:");
        ok &= out.push_ms_tenths(self.p99_us);
        ok &= out.push_str(" MAX:");
        ok &= out.push_ms_tenths(self.max_us);
        ok &= out.push_str("ms HEAP:");
        ok &= out.push_kib(self.heap_used_bytes);
        if let Some(temp) = self.temp_c_x10() {
            ok &= out.push_byte(b' ');
            ok &= out.push_signed_tenths(i32::from(temp));
            ok &= out.push_byte(b'C');
        }
        if self.drop_count > 0 {
            ok &= out.push_str(" D:");
            ok &= out.push_u32(self.drop_count);
        }
        ok
    }
}

/// Resolution and target frame-rate rung in a real-time performance ladder (e.g. `640x480@120`,
/// `1280x720@60`, `1920x1080@30`). Zero floats, zero heap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PerfTier {
    pub width: u16,
    pub height: u16,
    pub target_fps: u16,
}

impl PerfTier {
    pub const fn new(width: u16, height: u16, target_fps: u16) -> Self {
        Self {
            width,
            height,
            target_fps,
        }
    }

    /// Per-frame microsecond budget (`1_000_000 / target_fps`), or `0` if `target_fps == 0`.
    #[inline]
    pub const fn budget_us(&self) -> u32 {
        if self.target_fps == 0 {
            0
        } else {
            1_000_000 / (self.target_fps as u32)
        }
    }

    /// Returns `true` when `period_us` is non-zero and meets this tier's frame budget.
    #[inline]
    pub const fn met_by(&self, period_us: u32) -> bool {
        period_us > 0 && self.target_fps > 0 && period_us <= self.budget_us()
    }

    /// Returns the highest-FPS tier in `tiers` matching `(width, height)` that `period_us` meets.
    pub fn highest_met(
        tiers: &[PerfTier],
        width: u16,
        height: u16,
        period_us: u32,
    ) -> Option<PerfTier> {
        let mut best: Option<PerfTier> = None;
        for &tier in tiers {
            if tier.width == width
                && tier.height == height
                && tier.met_by(period_us)
                && best.is_none_or(|cur| tier.target_fps > cur.target_fps)
            {
                best = Some(tier);
            }
        }
        best
    }
}
