//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-tier resolution scaling & bottleneck monitor ([`McuResolutionScalingMonitor`]) +
//! lossless 56-byte `"DRS1"` Castagnoli CRC-32C binary wire codec +
//! `/v1/bench/resolution-scaling` JSON (strictly omitting `min` fields/keys).

pub use super::mcu_resolution_scaling_codec::{
    DRS1_MAGIC, DRS1_VERSION, DRS1_WIRE_LEN, Drs1Error, decode_drs1, encode_drs1,
    write_resolution_scaling_json,
};
use super::stats::period_us_to_fps_x10;

/// Default maximum distinct resolution tiers tracked simultaneously (`8`).
pub const DEFAULT_RES_SCALING_TIERS: usize = 8;
/// Default sliding-window depth per tier per latency mode (`16`).
pub const DEFAULT_RES_SCALING_WINDOW: usize = 16;

/// Default flash-XIP stall utilization permille triggering `XipFlashBound` (`250` = `25.0%`).
pub const DEFAULT_XIP_BOUND_PERMILLE: u16 = 250;
/// Default display-bus utilization permille triggering `DisplayBusBound` (`800` = `80.0%`).
pub const DEFAULT_DISPLAY_BUS_BOUND_PERMILLE: u16 = 800;
/// Default super-linear `scaling_ratio_x100` threshold (`135` = `1.35x`) with external RAM active.
pub const DEFAULT_PSRAM_SCALING_RATIO_X100: u16 = 135;
/// Default external RAM footprint threshold (`512 KiB`) triggering `PsramBandwidthBound`.
pub const DEFAULT_PSRAM_BYTES_THRESHOLD: u32 = 512 * 1024;
/// Default CPU utilization permille triggering `CpuComputeBound` (`850` = `85.0%`).
pub const DEFAULT_CPU_BOUND_PERMILLE: u16 = 850;

/// Primary scaling bottleneck classification across active resolution tiers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ResolutionBottleneck {
    /// Scaling tracks pixel count cleanly with healthy compute, XIP, memory, and bus margins.
    #[default]
    Balanced = 0,
    /// Flash XIP cache miss / stall overhead dominates at the highest active resolution.
    XipFlashBound = 1,
    /// External RAM bandwidth causes super-linear latency scaling or heavy external spilling.
    PsramBandwidthBound = 2,
    /// CPU compute saturation dominates without XIP, display-bus, or external-RAM bottlenecks.
    CpuComputeBound = 3,
    /// Display/peripheral output bus saturation dominates at the highest active resolution.
    DisplayBusBound = 4,
}

impl ResolutionBottleneck {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::XipFlashBound => "xip_flash_bound",
            Self::PsramBandwidthBound => "psram_bandwidth_bound",
            Self::CpuComputeBound => "cpu_compute_bound",
            Self::DisplayBusBound => "display_bus_bound",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Balanced),
            1 => Some(Self::XipFlashBound),
            2 => Some(Self::PsramBandwidthBound),
            3 => Some(Self::CpuComputeBound),
            4 => Some(Self::DisplayBusBound),
            _ => None,
        }
    }
}

/// Error returned when recording a tier observation into [`McuResolutionScalingMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ResolutionScalingError {
    /// Sample width or height was zero.
    InvalidGeometry,
    /// All `MAX_TIERS` distinct resolution slots are already occupied.
    TooManyTiers,
}

/// Classification thresholds for [`McuResolutionScalingMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionScalingConfig {
    pub xip_bound_permille: u16,
    pub display_bus_bound_permille: u16,
    pub psram_scaling_ratio_x100: u16,
    pub psram_bytes_threshold: u32,
    pub cpu_bound_permille: u16,
}

impl Default for ResolutionScalingConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ResolutionScalingConfig {
    pub const fn new() -> Self {
        Self {
            xip_bound_permille: DEFAULT_XIP_BOUND_PERMILLE,
            display_bus_bound_permille: DEFAULT_DISPLAY_BUS_BOUND_PERMILLE,
            psram_scaling_ratio_x100: DEFAULT_PSRAM_SCALING_RATIO_X100,
            psram_bytes_threshold: DEFAULT_PSRAM_BYTES_THRESHOLD,
            cpu_bound_permille: DEFAULT_CPU_BOUND_PERMILLE,
        }
    }
}

/// One per-frame observation for a resolution tier (`width x height`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolutionTierSample {
    pub width: u16,
    pub height: u16,
    /// `false` = tracking frame, `true` = full-search frame.
    pub is_full_search: bool,
    pub latency_us: u32,
    /// Measured frame period in microseconds (`0` falls back to `latency_us`).
    pub frame_period_us: u32,
    pub internal_ram_bytes: u32,
    pub external_ram_bytes: u32,
    pub cpu_util_permille: u16,
    pub xip_stall_permille: u16,
    pub bus_util_permille: u16,
}

/// Exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResScalingDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Point-in-time snapshot of one active resolution tier (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolutionTierSnapshot {
    pub width: u16,
    pub height: u16,
    pub pixels: u32,
    pub tracking_us: ResScalingDistStats,
    pub full_search_us: ResScalingDistStats,
    pub fps_x10: u16,
    pub us_per_kpix: u32,
    pub peak_internal_ram_bytes: u32,
    pub peak_external_ram_bytes: u32,
    pub cpu_util_permille: u16,
    pub xip_stall_permille: u16,
    pub bus_util_permille: u16,
}

/// Lossless cross-tier resolution scaling & bottleneck summary (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolutionScalingSummary {
    pub bottleneck: ResolutionBottleneck,
    pub tier_count: u8,
    pub scaling_ratio_x100: u16,
    pub lowest_width: u16,
    pub lowest_height: u16,
    pub highest_width: u16,
    pub highest_height: u16,
    pub lowest_fps_x10: u16,
    pub highest_fps_x10: u16,
    pub lowest_us_per_kpix: u32,
    pub highest_us_per_kpix: u32,
    pub highest_tracking_p99_us: u32,
    pub highest_full_search_p99_us: u32,
    pub highest_external_ram_bytes: u32,
    pub highest_cpu_util_permille: u16,
    pub highest_xip_stall_permille: u16,
    pub highest_bus_util_permille: u16,
}

/// Complete point-in-time snapshot of [`McuResolutionScalingMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionScalingSnapshot<const MAX_TIERS: usize = DEFAULT_RES_SCALING_TIERS> {
    pub summary: ResolutionScalingSummary,
    pub tier_count: usize,
    pub tiers: [ResolutionTierSnapshot; MAX_TIERS],
}

impl<const MAX_TIERS: usize> ResolutionScalingSnapshot<MAX_TIERS> {
    /// Active populated tiers in registration order.
    #[inline]
    pub fn active_tiers(&self) -> &[ResolutionTierSnapshot] {
        &self.tiers[..self.tier_count]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RingWindow<const W: usize> {
    buf: [u32; W],
    head: usize,
    count: usize,
    lifetime_samples: u32,
    lifetime_max: u32,
}

impl<const W: usize> RingWindow<W> {
    const fn new() -> Self {
        Self {
            buf: [0u32; W],
            head: 0,
            count: 0,
            lifetime_samples: 0,
            lifetime_max: 0,
        }
    }

    fn push(&mut self, value: u32) {
        if W > 0 {
            self.buf[self.head] = value;
            self.head = (self.head + 1) % W;
            if self.count < W {
                self.count += 1;
            }
        }
        self.lifetime_samples = self.lifetime_samples.saturating_add(1);
        if value > self.lifetime_max {
            self.lifetime_max = value;
        }
    }

    fn stats(&self) -> ResScalingDistStats {
        if self.count == 0 {
            return ResScalingDistStats {
                lifetime_max: self.lifetime_max,
                ..ResScalingDistStats::default()
            };
        }
        let mut sorted = [0u32; W];
        let mut i = 0usize;
        while i < self.count {
            sorted[i] = self.buf[i];
            i += 1;
        }
        insertion_sort(&mut sorted[..self.count]);

        let (mut avg, mut rem, n) = (0u32, 0u32, self.count as u32);
        i = 0;
        while i < self.count {
            let v = sorted[i];
            avg = avg.saturating_add(v / n);
            rem = rem.saturating_add(v % n);
            if rem >= n {
                avg = avg.saturating_add(rem / n);
                rem %= n;
            }
            i += 1;
        }
        if rem.saturating_mul(2) >= n {
            avg = avg.saturating_add(1);
        }

        ResScalingDistStats {
            samples: self.lifetime_samples,
            avg,
            p50: sorted[percentile_idx(self.count, 50)],
            p90: sorted[percentile_idx(self.count, 90)],
            p99: sorted[percentile_idx(self.count, 99)],
            max: sorted[self.count - 1],
            lifetime_max: self.lifetime_max,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TierState<const W: usize> {
    width: u16,
    height: u16,
    tracking: RingWindow<W>,
    full_search: RingWindow<W>,
    period: RingWindow<W>,
    peak_internal_ram_bytes: u32,
    peak_external_ram_bytes: u32,
    util_samples: u32,
    cpu_util_sum: u32,
    xip_stall_sum: u32,
    bus_util_sum: u32,
}

impl<const W: usize> TierState<W> {
    const fn empty() -> Self {
        Self {
            width: 0,
            height: 0,
            tracking: RingWindow::new(),
            full_search: RingWindow::new(),
            period: RingWindow::new(),
            peak_internal_ram_bytes: 0,
            peak_external_ram_bytes: 0,
            util_samples: 0,
            cpu_util_sum: 0,
            xip_stall_sum: 0,
            bus_util_sum: 0,
        }
    }

    fn record(&mut self, s: &ResolutionTierSample) {
        if s.is_full_search {
            self.full_search.push(s.latency_us);
        } else {
            self.tracking.push(s.latency_us);
        }
        let p = if s.frame_period_us > 0 {
            s.frame_period_us
        } else {
            s.latency_us
        };
        if p > 0 {
            self.period.push(p);
        }
        if s.internal_ram_bytes > self.peak_internal_ram_bytes {
            self.peak_internal_ram_bytes = s.internal_ram_bytes;
        }
        if s.external_ram_bytes > self.peak_external_ram_bytes {
            self.peak_external_ram_bytes = s.external_ram_bytes;
        }
        if self.util_samples < 4_000_000 {
            self.util_samples += 1;
            self.cpu_util_sum += clamp_permille_u16(s.cpu_util_permille) as u32;
            self.xip_stall_sum += clamp_permille_u16(s.xip_stall_permille) as u32;
            self.bus_util_sum += clamp_permille_u16(s.bus_util_permille) as u32;
        }
    }

    fn snapshot(&self) -> ResolutionTierSnapshot {
        let pixels = (self.width as u32).saturating_mul(self.height as u32);
        let tracking_us = self.tracking.stats();
        let full_search_us = self.full_search.stats();
        let fps_x10 = clamp_u16(period_us_to_fps_x10(self.period.stats().avg));
        let ref_lat = if tracking_us.samples > 0 {
            tracking_us.avg
        } else {
            full_search_us.avg
        };
        ResolutionTierSnapshot {
            width: self.width,
            height: self.height,
            pixels,
            tracking_us,
            full_search_us,
            fps_x10,
            us_per_kpix: compute_us_per_kpix(ref_lat, pixels),
            peak_internal_ram_bytes: self.peak_internal_ram_bytes,
            peak_external_ram_bytes: self.peak_external_ram_bytes,
            cpu_util_permille: avg_permille(self.cpu_util_sum, self.util_samples),
            xip_stall_permille: avg_permille(self.xip_stall_sum, self.util_samples),
            bus_util_permille: avg_permille(self.bus_util_sum, self.util_samples),
        }
    }
}

/// Zero-alloc `#![no_std]` multi-resolution scaling & bottleneck monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuResolutionScalingMonitor<
    const MAX_TIERS: usize = DEFAULT_RES_SCALING_TIERS,
    const W: usize = DEFAULT_RES_SCALING_WINDOW,
> {
    cfg: ResolutionScalingConfig,
    tier_count: usize,
    tiers: [TierState<W>; MAX_TIERS],
}

impl<const MAX_TIERS: usize, const W: usize> Default for McuResolutionScalingMonitor<MAX_TIERS, W> {
    fn default() -> Self {
        Self::new(ResolutionScalingConfig::new())
    }
}

impl<const MAX_TIERS: usize, const W: usize> McuResolutionScalingMonitor<MAX_TIERS, W> {
    pub const fn new(cfg: ResolutionScalingConfig) -> Self {
        Self {
            cfg,
            tier_count: 0,
            tiers: [TierState::empty(); MAX_TIERS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &ResolutionScalingConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: ResolutionScalingConfig) {
        self.cfg = cfg;
    }

    /// Clears all recorded tiers while preserving `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn tier_count(&self) -> usize {
        self.tier_count
    }

    /// Records one observation for `(sample.width, sample.height)` and returns its tier index.
    pub fn record(
        &mut self,
        sample: ResolutionTierSample,
    ) -> Result<usize, ResolutionScalingError> {
        if sample.width == 0 || sample.height == 0 {
            return Err(ResolutionScalingError::InvalidGeometry);
        }
        let mut idx = 0usize;
        while idx < self.tier_count {
            if self.tiers[idx].width == sample.width && self.tiers[idx].height == sample.height {
                self.tiers[idx].record(&sample);
                return Ok(idx);
            }
            idx += 1;
        }
        if self.tier_count >= MAX_TIERS {
            return Err(ResolutionScalingError::TooManyTiers);
        }
        let slot = self.tier_count;
        self.tiers[slot].width = sample.width;
        self.tiers[slot].height = sample.height;
        self.tiers[slot].record(&sample);
        self.tier_count += 1;
        Ok(slot)
    }

    /// Computes a deterministic snapshot and bottleneck summary with zero allocations.
    pub fn snapshot(&self) -> ResolutionScalingSnapshot<MAX_TIERS> {
        let mut tiers = [ResolutionTierSnapshot::default(); MAX_TIERS];
        let mut i = 0usize;
        while i < self.tier_count {
            tiers[i] = self.tiers[i].snapshot();
            i += 1;
        }
        if self.tier_count == 0 {
            return ResolutionScalingSnapshot {
                summary: ResolutionScalingSummary::default(),
                tier_count: 0,
                tiers,
            };
        }

        let (mut low_idx, mut high_idx) = (0usize, 0usize);
        i = 1;
        while i < self.tier_count {
            let (cur, lo, hi) = (&tiers[i], &tiers[low_idx], &tiers[high_idx]);
            if cur.pixels < lo.pixels || (cur.pixels == lo.pixels && cur.width < lo.width) {
                low_idx = i;
            }
            if cur.pixels > hi.pixels || (cur.pixels == hi.pixels && cur.width > hi.width) {
                high_idx = i;
            }
            i += 1;
        }

        let (lo, hi) = (&tiers[low_idx], &tiers[high_idx]);
        let scaling_ratio_x100 = if self.tier_count == 1 {
            100
        } else {
            compute_scaling_ratio_x100(lo.us_per_kpix, hi.us_per_kpix)
        };
        let tier_count_u8 = if self.tier_count > u8::MAX as usize {
            u8::MAX
        } else {
            self.tier_count as u8
        };

        let summary = ResolutionScalingSummary {
            bottleneck: classify_bottleneck(self.cfg, hi, scaling_ratio_x100),
            tier_count: tier_count_u8,
            scaling_ratio_x100,
            lowest_width: lo.width,
            lowest_height: lo.height,
            highest_width: hi.width,
            highest_height: hi.height,
            lowest_fps_x10: lo.fps_x10,
            highest_fps_x10: hi.fps_x10,
            lowest_us_per_kpix: lo.us_per_kpix,
            highest_us_per_kpix: hi.us_per_kpix,
            highest_tracking_p99_us: hi.tracking_us.p99,
            highest_full_search_p99_us: hi.full_search_us.p99,
            highest_external_ram_bytes: hi.peak_external_ram_bytes,
            highest_cpu_util_permille: hi.cpu_util_permille,
            highest_xip_stall_permille: hi.xip_stall_permille,
            highest_bus_util_permille: hi.bus_util_permille,
        };
        ResolutionScalingSnapshot {
            summary,
            tier_count: self.tier_count,
            tiers,
        }
    }
}

fn classify_bottleneck(
    cfg: ResolutionScalingConfig,
    hi: &ResolutionTierSnapshot,
    scaling_ratio_x100: u16,
) -> ResolutionBottleneck {
    if hi.xip_stall_permille >= cfg.xip_bound_permille {
        ResolutionBottleneck::XipFlashBound
    } else if hi.bus_util_permille >= cfg.display_bus_bound_permille {
        ResolutionBottleneck::DisplayBusBound
    } else if hi.peak_external_ram_bytes > 0
        && (scaling_ratio_x100 >= cfg.psram_scaling_ratio_x100
            || hi.peak_external_ram_bytes >= cfg.psram_bytes_threshold)
    {
        ResolutionBottleneck::PsramBandwidthBound
    } else if hi.cpu_util_permille >= cfg.cpu_bound_permille {
        ResolutionBottleneck::CpuComputeBound
    } else {
        ResolutionBottleneck::Balanced
    }
}

/// Pure 32-bit `round(latency_us * 1_000 / pixels)` (zero float, zero `div64`).
#[inline]
pub const fn compute_us_per_kpix(latency_us: u32, pixels: u32) -> u32 {
    if pixels == 0 || latency_us == 0 {
        return 0;
    }
    let shift = (32 - latency_us.leading_zeros()).saturating_sub(21);
    let (l, p) = (latency_us >> shift, pixels >> shift);
    if p == 0 {
        return u32::MAX;
    }
    l.saturating_mul(1_000).saturating_add(p >> 1) / p
}

/// Pure 32-bit `round(high_us_per_kpix * 100 / low_us_per_kpix)` clamped to `u16::MAX`.
#[inline]
pub const fn compute_scaling_ratio_x100(low_us_per_kpix: u32, high_us_per_kpix: u32) -> u16 {
    if low_us_per_kpix == 0 {
        return if high_us_per_kpix == 0 { 100 } else { u16::MAX };
    }
    let shift = (32 - high_us_per_kpix.leading_zeros()).saturating_sub(24);
    let (h, l) = (high_us_per_kpix >> shift, low_us_per_kpix >> shift);
    if l == 0 {
        return u16::MAX;
    }
    clamp_u16(h.saturating_mul(100).saturating_add(l >> 1) / l)
}

#[inline]
const fn avg_permille(sum: u32, count: u32) -> u16 {
    match sum.saturating_add(count >> 1).checked_div(count) {
        Some(v) => clamp_permille_u16(clamp_u16(v)),
        None => 0,
    }
}

#[inline]
const fn clamp_permille_u16(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

#[inline]
const fn clamp_u16(v: u32) -> u16 {
    if v > u16::MAX as u32 {
        u16::MAX
    } else {
        v as u16
    }
}

#[inline]
const fn percentile_idx(len: usize, pct: usize) -> usize {
    if len <= 1 {
        return 0;
    }
    let idx = (len - 1) * pct / 100;
    if idx >= len { len - 1 } else { idx }
}

fn insertion_sort(slice: &mut [u32]) {
    let mut i = 1usize;
    while i < slice.len() {
        let key = slice[i];
        let mut j = i;
        while j > 0 && slice[j - 1] > key {
            slice[j] = slice[j - 1];
            j -= 1;
        }
        slice[j] = key;
        i += 1;
    }
}
