//! Zero-float, zero-alloc frame-rate metering ([`FpsMeter`]) and compact power-of-two microsecond
//! latency histograms ([`LatencyHist`]) for bare-metal device-stats dashboards.

const MAX_EMA_SHIFT: u8 = 15;
const MAX_BASE_SHIFT: u8 = 24;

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

/// Compact power-of-two microsecond latency histogram (`~40` B RAM for `B = 14..16`), giving
/// zero-float integer `p50` / `p95` / `p99` microsecond upper bounds.
///
/// Bucket `b` covers durations up to `1 << (base_shift + b)` microseconds; samples above the
/// highest bucket land in bucket `B - 1` (bounded by exact [`Self::max_us`]). When any `u16`
/// bucket reaches `u16::MAX`, all buckets are halved together so long-running high-FPS sessions
/// preserve relative percentile accuracy without overflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyHist<const B: usize> {
    total: u32,
    max_us: u32,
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
    /// `base_shift = 4` gives `16 us` base resolution so `B = 14` covers `16 us..131 ms` in 40 B
    /// RAM and `B = 16` covers `16 us..524 ms` in 44 B RAM).
    pub const fn with_base_shift(base_shift: u8) -> Self {
        let shift = if base_shift > MAX_BASE_SHIFT {
            MAX_BASE_SHIFT
        } else {
            base_shift
        };
        Self {
            total: 0,
            max_us: 0,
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
        if duration_us > self.max_us {
            self.max_us = duration_us;
        }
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

    /// Returns the integer microsecond upper bound for percentile `pct` (`1..=100`), or `0` when
    /// no samples have been recorded.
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
                return if idx + 1 == B && self.max_us > upper {
                    self.max_us
                } else {
                    upper
                };
            }
        }
        self.max_us
    }

    #[inline]
    pub fn p50_us(&self) -> u32 {
        self.percentile_us(50)
    }

    #[inline]
    pub fn p95_us(&self) -> u32 {
        self.percentile_us(95)
    }

    #[inline]
    pub fn p99_us(&self) -> u32 {
        self.percentile_us(99)
    }

    /// Clears all bucket counts and `max_us` while keeping `base_shift`.
    pub fn reset(&mut self) {
        self.total = 0;
        self.max_us = 0;
        self.buckets = [0; B];
    }
}
