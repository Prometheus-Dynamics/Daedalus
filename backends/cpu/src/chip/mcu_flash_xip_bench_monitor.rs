//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! Flash XIP & external-RAM memory-bus benchmark monitor ([`McuFlashXipBenchMonitor`]).
//!
//! Detects flash bus-width and clock misconfigurations (e.g. `Dual @ 40 MHz` vs `Quad @ 80 MHz`),
//! tracks fixed-capacity sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` statistics
//! (strictly omitting `min`) for `xip_stall_us`, `icache_miss_permille`, `xip_kb_s`, and
//! `ext_ram_kb_s`, computes pure-32-bit theoretical `xip_peak_kb_s` from
//! `(bus_width_bits * mhz / 8)`, classifies [`FlashXipVerdict`] (`Optimal`, `SuboptimalBusMode`,
//! `BandwidthBottleneck`), and exports compact `/v1/platform/memory-bus` JSON via
//! [`write_flash_xip_bench_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in benchmark samples (`64`).
pub const DEFAULT_FLASH_XIP_WINDOW: usize = 64;
/// Default expected flash clock in MHz (`80 MHz`).
pub const DEFAULT_EXPECTED_FLASH_MHZ: u16 = 80;
/// Default required sustained Flash XIP throughput floor in kB/s (`16,000 kB/s`).
pub const DEFAULT_REQUIRED_XIP_KB_S: u32 = 16_000;
/// Default required sustained external-RAM throughput floor in kB/s (`24,000 kB/s`).
pub const DEFAULT_REQUIRED_EXT_RAM_KB_S: u32 = 24_000;
/// Default maximum tolerated I-cache miss rate in permille (`150` = `15.0%`).
pub const DEFAULT_MAX_ICACHE_MISS_PERMILLE: u16 = 150;
/// Default maximum tolerated Flash XIP fetch stall latency in microseconds (`500 us`).
pub const DEFAULT_MAX_XIP_STALL_US: u32 = 500;

const FLAG_SUBOPTIMAL: u8 = 1 << 0;
const FLAG_BOTTLENECK: u8 = 1 << 1;

/// Physical serial flash XIP data-bus mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FlashBusMode {
    /// 1-bit standard SPI (`1` bit per clock edge).
    Spi = 1,
    /// 2-bit Dual I/O (`2` bits per clock edge).
    Dual = 2,
    /// 4-bit Quad I/O (`4` bits per clock edge).
    #[default]
    Quad = 4,
    /// 8-bit Octal I/O (`8` bits per clock edge).
    Octal = 8,
}

impl FlashBusMode {
    /// Data-line width in bits per clock (`1`, `2`, `4`, or `8`).
    #[inline]
    pub const fn width_bits(self) -> u32 {
        self as u32
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Spi => "spi",
            Self::Dual => "dual",
            Self::Quad => "quad",
            Self::Octal => "octal",
        }
    }

    #[inline]
    pub const fn from_width_bits(bits: u8) -> Option<Self> {
        match bits {
            1 => Some(Self::Spi),
            2 => Some(Self::Dual),
            4 => Some(Self::Quad),
            8 => Some(Self::Octal),
            _ => None,
        }
    }
}

/// Computes theoretical peak Flash XIP bus bandwidth in decimal kB/s (`MB/s * 1_000`) from
/// `(bus_width_bits * flash_mhz / 8)` in exact pure-32-bit integer math (zero division, zero
/// overflow for all `flash_mhz: u16`).
///
/// Examples:
/// - `Quad (4-bit) @ 80 MHz` -> `40_000 kB/s` (`40 MB/s`)
/// - `Dual (2-bit) @ 40 MHz` -> `10_000 kB/s` (`10 MB/s`)
/// - `Octal (8-bit) @ 80 MHz` -> `80_000 kB/s` (`80 MB/s`)
#[inline]
pub const fn theoretical_xip_peak_kb_s(bus_mode: FlashBusMode, flash_mhz: u16) -> u32 {
    // (width_bits * mhz * 1_000) / 8 == width_bits * mhz * 125 (max 8 * 65_535 * 125 = 65_535_000).
    bus_mode.width_bits() * (flash_mhz as u32) * 125
}

/// Non-latching Flash XIP & external-RAM memory-bus health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FlashXipVerdict {
    /// Bus width, clock, sustained throughput, I-cache miss rate, and XIP stalls are all healthy.
    #[default]
    Optimal = 0,
    /// Throughput and stalls currently pass, but active bus width or flash clock is below expected.
    SuboptimalBusMode = 1,
    /// Sustained XIP/ext-RAM throughput fell short, or I-cache misses / XIP stalls breached budget.
    BandwidthBottleneck = 2,
}

impl FlashXipVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Optimal => "optimal",
            Self::SuboptimalBusMode => "suboptimal_bus_mode",
            Self::BandwidthBottleneck => "bandwidth_bottleneck",
        }
    }
}

/// Configuration for [`McuFlashXipBenchMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlashXipBenchConfig {
    /// Expected flash XIP data-bus width (`Spi`, `Dual`, `Quad`, or `Octal`).
    pub expected_bus_mode: FlashBusMode,
    /// Expected flash XIP clock frequency in MHz (`>= 1`).
    pub expected_flash_mhz: u16,
    /// Required sustained Flash XIP throughput floor in kB/s.
    pub required_xip_kb_s: u32,
    /// Required sustained external-RAM throughput floor in kB/s.
    pub required_ext_ram_kb_s: u32,
    /// Maximum tolerated I-cache miss rate in permille (`0..=1_000`).
    pub max_icache_miss_permille: u16,
    /// Maximum tolerated XIP fetch stall latency in microseconds.
    pub max_xip_stall_us: u32,
}

impl Default for FlashXipBenchConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FlashXipBenchConfig {
    /// Default Quad @ 80 MHz configuration (`16_000 kB/s` XIP, `24_000 kB/s` ext-RAM,
    /// `150 pm` I-cache miss ceiling, `500 us` XIP stall ceiling).
    pub const fn new() -> Self {
        Self {
            expected_bus_mode: FlashBusMode::Quad,
            expected_flash_mhz: DEFAULT_EXPECTED_FLASH_MHZ,
            required_xip_kb_s: DEFAULT_REQUIRED_XIP_KB_S,
            required_ext_ram_kb_s: DEFAULT_REQUIRED_EXT_RAM_KB_S,
            max_icache_miss_permille: DEFAULT_MAX_ICACHE_MISS_PERMILLE,
            max_xip_stall_us: DEFAULT_MAX_XIP_STALL_US,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.expected_flash_mhz == 0 {
            self.expected_flash_mhz = 1;
        }
        if self.max_icache_miss_permille > 1_000 {
            self.max_icache_miss_permille = 1_000;
        }
        self
    }
}

/// One observed Flash XIP & external-RAM benchmark sample.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlashXipBenchSample {
    /// Active flash XIP bus mode read from hardware/boot header.
    pub actual_bus_mode: FlashBusMode,
    /// Active flash XIP clock in MHz read from hardware/boot header.
    pub actual_flash_mhz: u16,
    /// Measured sustained Flash XIP read throughput in kB/s.
    pub xip_kb_s: u32,
    /// Measured sustained external-RAM read/write throughput in kB/s.
    pub ext_ram_kb_s: u32,
    /// Observed I-cache miss rate in permille (`0..=1_000`).
    pub icache_miss_permille: u16,
    /// Observed Flash XIP cache-fill stall latency in microseconds.
    pub xip_stall_us: u32,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlashXipDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuFlashXipBenchMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlashXipBenchSnapshot {
    pub verdict: FlashXipVerdict,
    pub expected_bus_mode: FlashBusMode,
    pub actual_bus_mode: FlashBusMode,
    pub expected_flash_mhz: u16,
    pub actual_flash_mhz: u16,
    pub bus_mode_mismatch: bool,
    pub flash_mhz_shortfall: bool,
    pub expected_xip_peak_kb_s: u32,
    pub actual_xip_peak_kb_s: u32,
    pub bus_peak_ratio_permille: u16,
    pub xip_efficiency_permille: u16,
    pub required_xip_kb_s: u32,
    pub required_ext_ram_kb_s: u32,
    pub max_icache_miss_permille: u16,
    pub max_xip_stall_us: u32,
    pub window_samples: u32,
    pub lifetime_samples: u32,
    pub window_suboptimal_samples: u32,
    pub window_bottleneck_samples: u32,
    pub lifetime_suboptimal_samples: u32,
    pub lifetime_bottleneck_samples: u32,
    pub xip_kb_s: FlashXipDistStats,
    pub ext_ram_kb_s: FlashXipDistStats,
    pub icache_miss_permille: FlashXipDistStats,
    pub xip_stall_us: FlashXipDistStats,
}

/// Zero-alloc `#![no_std]` Flash XIP & external-RAM memory-bus monitor with fixed sliding window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFlashXipBenchMonitor<const W: usize = DEFAULT_FLASH_XIP_WINDOW> {
    cfg: FlashXipBenchConfig,
    actual_bus_mode: FlashBusMode,
    actual_flash_mhz: u16,
    xip_ring: [u32; W],
    ext_ram_ring: [u32; W],
    miss_ring: [u32; W],
    stall_ring: [u32; W],
    flags_ring: [u8; W],
    head: usize,
    count: usize,
    window_suboptimal: u32,
    window_bottleneck: u32,
    lifetime_samples: u32,
    lifetime_suboptimal: u32,
    lifetime_bottleneck: u32,
    lifetime_xip_max: u32,
    lifetime_ext_ram_max: u32,
    lifetime_miss_max: u32,
    lifetime_stall_max: u32,
}

impl<const W: usize> Default for McuFlashXipBenchMonitor<W> {
    fn default() -> Self {
        Self::new(FlashXipBenchConfig::new())
    }
}

impl<const W: usize> McuFlashXipBenchMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: FlashXipBenchConfig) -> Self {
        let cfg = cfg.normalized();
        Self {
            cfg,
            actual_bus_mode: cfg.expected_bus_mode,
            actual_flash_mhz: cfg.expected_flash_mhz,
            xip_ring: [0; W],
            ext_ram_ring: [0; W],
            miss_ring: [0; W],
            stall_ring: [0; W],
            flags_ring: [0; W],
            head: 0,
            count: 0,
            window_suboptimal: 0,
            window_bottleneck: 0,
            lifetime_samples: 0,
            lifetime_suboptimal: 0,
            lifetime_bottleneck: 0,
            lifetime_xip_max: 0,
            lifetime_ext_ram_max: 0,
            lifetime_miss_max: 0,
            lifetime_stall_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &FlashXipBenchConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: FlashXipBenchConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`FlashXipBenchSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: FlashXipBenchSample) -> FlashXipVerdict {
        self.record(
            sample.actual_bus_mode,
            sample.actual_flash_mhz,
            sample.xip_kb_s,
            sample.ext_ram_kb_s,
            sample.icache_miss_permille,
            sample.xip_stall_us,
        )
    }

    /// Records one observed memory-bus sample in `O(1)` time and returns this sample's instant
    /// [`FlashXipVerdict`].
    pub fn record(
        &mut self,
        actual_bus_mode: FlashBusMode,
        actual_flash_mhz: u16,
        xip_kb_s: u32,
        ext_ram_kb_s: u32,
        icache_miss_permille: u16,
        xip_stall_us: u32,
    ) -> FlashXipVerdict {
        let miss = if icache_miss_permille > 1_000 {
            1_000u32
        } else {
            icache_miss_permille as u32
        };
        self.actual_bus_mode = actual_bus_mode;
        self.actual_flash_mhz = actual_flash_mhz;
        self.lifetime_samples = self.lifetime_samples.saturating_add(1);
        if xip_kb_s > self.lifetime_xip_max {
            self.lifetime_xip_max = xip_kb_s;
        }
        if ext_ram_kb_s > self.lifetime_ext_ram_max {
            self.lifetime_ext_ram_max = ext_ram_kb_s;
        }
        if miss > self.lifetime_miss_max {
            self.lifetime_miss_max = miss;
        }
        if xip_stall_us > self.lifetime_stall_max {
            self.lifetime_stall_max = xip_stall_us;
        }

        let suboptimal = actual_bus_mode.width_bits() < self.cfg.expected_bus_mode.width_bits()
            || actual_flash_mhz < self.cfg.expected_flash_mhz;
        let bottleneck = xip_kb_s < self.cfg.required_xip_kb_s
            || ext_ram_kb_s < self.cfg.required_ext_ram_kb_s
            || miss > self.cfg.max_icache_miss_permille as u32
            || xip_stall_us > self.cfg.max_xip_stall_us;

        let mut flags = 0u8;
        if suboptimal {
            flags |= FLAG_SUBOPTIMAL;
            self.lifetime_suboptimal = self.lifetime_suboptimal.saturating_add(1);
        }
        if bottleneck {
            flags |= FLAG_BOTTLENECK;
            self.lifetime_bottleneck = self.lifetime_bottleneck.saturating_add(1);
        }

        if W > 0 {
            if self.count == W {
                let evicted = self.flags_ring[self.head];
                if (evicted & FLAG_SUBOPTIMAL) != 0 {
                    self.window_suboptimal = self.window_suboptimal.saturating_sub(1);
                }
                if (evicted & FLAG_BOTTLENECK) != 0 {
                    self.window_bottleneck = self.window_bottleneck.saturating_sub(1);
                }
            } else {
                self.count += 1;
            }
            self.xip_ring[self.head] = xip_kb_s;
            self.ext_ram_ring[self.head] = ext_ram_kb_s;
            self.miss_ring[self.head] = miss;
            self.stall_ring[self.head] = xip_stall_us;
            self.flags_ring[self.head] = flags;
            if suboptimal {
                self.window_suboptimal = self.window_suboptimal.saturating_add(1);
            }
            if bottleneck {
                self.window_bottleneck = self.window_bottleneck.saturating_add(1);
            }
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        if bottleneck {
            FlashXipVerdict::BandwidthBottleneck
        } else if suboptimal {
            FlashXipVerdict::SuboptimalBusMode
        } else {
            FlashXipVerdict::Optimal
        }
    }

    /// Captures a complete point-in-time snapshot with theoretical peak bandwidths, monotonic
    /// sliding-window distributions, bus-mode mismatch flags, and non-latching [`FlashXipVerdict`].
    pub fn snapshot(&self) -> FlashXipBenchSnapshot {
        let xip_kb_s = compute_dist_stats(&self.xip_ring, self.count, self.lifetime_xip_max);
        let ext_ram_kb_s =
            compute_dist_stats(&self.ext_ram_ring, self.count, self.lifetime_ext_ram_max);
        let icache_miss_permille =
            compute_dist_stats(&self.miss_ring, self.count, self.lifetime_miss_max);
        let xip_stall_us =
            compute_dist_stats(&self.stall_ring, self.count, self.lifetime_stall_max);

        let expected_xip_peak_kb_s =
            theoretical_xip_peak_kb_s(self.cfg.expected_bus_mode, self.cfg.expected_flash_mhz);
        let actual_xip_peak_kb_s =
            theoretical_xip_peak_kb_s(self.actual_bus_mode, self.actual_flash_mhz);
        let bus_peak_ratio_permille =
            ratio_to_permille(actual_xip_peak_kb_s, expected_xip_peak_kb_s);
        let xip_efficiency_permille = ratio_to_permille(xip_kb_s.avg, actual_xip_peak_kb_s);

        let bus_mode_mismatch = self.count > 0
            && self.actual_bus_mode.width_bits() < self.cfg.expected_bus_mode.width_bits();
        let flash_mhz_shortfall =
            self.count > 0 && self.actual_flash_mhz < self.cfg.expected_flash_mhz;

        let verdict = if self.count == 0 {
            FlashXipVerdict::Optimal
        } else if self.window_bottleneck > 0
            || xip_kb_s.avg < self.cfg.required_xip_kb_s
            || ext_ram_kb_s.avg < self.cfg.required_ext_ram_kb_s
            || icache_miss_permille.p99 > self.cfg.max_icache_miss_permille as u32
            || xip_stall_us.p99 > self.cfg.max_xip_stall_us
        {
            FlashXipVerdict::BandwidthBottleneck
        } else if self.window_suboptimal > 0 || bus_mode_mismatch || flash_mhz_shortfall {
            FlashXipVerdict::SuboptimalBusMode
        } else {
            FlashXipVerdict::Optimal
        };

        FlashXipBenchSnapshot {
            verdict,
            expected_bus_mode: self.cfg.expected_bus_mode,
            actual_bus_mode: self.actual_bus_mode,
            expected_flash_mhz: self.cfg.expected_flash_mhz,
            actual_flash_mhz: self.actual_flash_mhz,
            bus_mode_mismatch,
            flash_mhz_shortfall,
            expected_xip_peak_kb_s,
            actual_xip_peak_kb_s,
            bus_peak_ratio_permille,
            xip_efficiency_permille,
            required_xip_kb_s: self.cfg.required_xip_kb_s,
            required_ext_ram_kb_s: self.cfg.required_ext_ram_kb_s,
            max_icache_miss_permille: self.cfg.max_icache_miss_permille,
            max_xip_stall_us: self.cfg.max_xip_stall_us,
            window_samples: self.count as u32,
            lifetime_samples: self.lifetime_samples,
            window_suboptimal_samples: self.window_suboptimal,
            window_bottleneck_samples: self.window_bottleneck,
            lifetime_suboptimal_samples: self.lifetime_suboptimal,
            lifetime_bottleneck_samples: self.lifetime_bottleneck,
            xip_kb_s,
            ext_ram_kb_s,
            icache_miss_permille,
            xip_stall_us,
        }
    }
}

/// Serializes [`FlashXipBenchSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/platform/memory-bus` (strictly omitting `min` keys).
pub fn write_flash_xip_bench_json(
    out: &mut [u8],
    snap: &FlashXipBenchSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/platform/memory-bus\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"expected_bus_mode\":\"")?;
    w.bytes(snap.expected_bus_mode.as_str().as_bytes())?;
    w.bytes(b"\",\"actual_bus_mode\":\"")?;
    w.bytes(snap.actual_bus_mode.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(
        &mut w,
        b",\"expected_flash_mhz\":",
        snap.expected_flash_mhz as u32,
    )?;
    json_u32(
        &mut w,
        b",\"actual_flash_mhz\":",
        snap.actual_flash_mhz as u32,
    )?;
    w.bytes(b",\"bus_mode_mismatch\":")?;
    w.bool_lit(snap.bus_mode_mismatch)?;
    w.bytes(b",\"flash_mhz_shortfall\":")?;
    w.bool_lit(snap.flash_mhz_shortfall)?;
    json_u32(
        &mut w,
        b",\"expected_xip_peak_kb_s\":",
        snap.expected_xip_peak_kb_s,
    )?;
    json_u32(
        &mut w,
        b",\"actual_xip_peak_kb_s\":",
        snap.actual_xip_peak_kb_s,
    )?;
    json_u32(
        &mut w,
        b",\"bus_peak_ratio_permille\":",
        snap.bus_peak_ratio_permille as u32,
    )?;
    json_u32(
        &mut w,
        b",\"xip_efficiency_permille\":",
        snap.xip_efficiency_permille as u32,
    )?;
    json_u32(&mut w, b",\"required_xip_kb_s\":", snap.required_xip_kb_s)?;
    json_u32(
        &mut w,
        b",\"required_ext_ram_kb_s\":",
        snap.required_ext_ram_kb_s,
    )?;
    json_u32(
        &mut w,
        b",\"max_icache_miss_permille\":",
        snap.max_icache_miss_permille as u32,
    )?;
    json_u32(&mut w, b",\"max_xip_stall_us\":", snap.max_xip_stall_us)?;
    json_u32(&mut w, b",\"window_samples\":", snap.window_samples)?;
    json_u32(&mut w, b",\"lifetime_samples\":", snap.lifetime_samples)?;
    json_u32(
        &mut w,
        b",\"window_suboptimal_samples\":",
        snap.window_suboptimal_samples,
    )?;
    json_u32(
        &mut w,
        b",\"window_bottleneck_samples\":",
        snap.window_bottleneck_samples,
    )?;
    w.bytes(b",\"xip_kb_s\":")?;
    write_dist_stats_json(&mut w, &snap.xip_kb_s)?;
    w.bytes(b",\"ext_ram_kb_s\":")?;
    write_dist_stats_json(&mut w, &snap.ext_ram_kb_s)?;
    w.bytes(b",\"icache_miss_permille\":")?;
    write_dist_stats_json(&mut w, &snap.icache_miss_permille)?;
    w.bytes(b",\"xip_stall_us\":")?;
    write_dist_stats_json(&mut w, &snap.xip_stall_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
fn json_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_dist_stats_json(
    w: &mut ByteWriter<'_>,
    stats: &FlashXipDistStats,
) -> Result<(), WebFrameError> {
    json_u32(w, b"{\"samples\":", stats.samples)?;
    json_u32(w, b",\"avg\":", stats.avg)?;
    json_u32(w, b",\"p50\":", stats.p50)?;
    json_u32(w, b",\"p90\":", stats.p90)?;
    json_u32(w, b",\"p99\":", stats.p99)?;
    json_u32(w, b",\"max\":", stats.max)?;
    json_u32(w, b",\"lifetime_max\":", stats.lifetime_max)?;
    w.byte(b'}')
}

fn compute_dist_stats<const W: usize>(
    ring: &[u32; W],
    count: usize,
    lifetime_max: u32,
) -> FlashXipDistStats {
    if count == 0 || W == 0 {
        return FlashXipDistStats {
            samples: 0,
            avg: 0,
            p50: 0,
            p90: 0,
            p99: 0,
            max: 0,
            lifetime_max,
        };
    }
    let n = if count > W { W } else { count };
    let mut sorted = [0u32; W];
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

    let n_u32 = n as u32;
    let mut q_sum = 0u32;
    let mut r_sum = 0u32;
    let mut k = 0usize;
    while k < n {
        let v = sorted[k];
        q_sum = q_sum.saturating_add(v / n_u32);
        r_sum += v % n_u32;
        if r_sum >= n_u32 {
            q_sum = q_sum.saturating_add(1);
            r_sum -= n_u32;
        }
        k += 1;
    }

    FlashXipDistStats {
        samples: n_u32,
        avg: q_sum,
        p50: sorted[quantile_index(n, 50)],
        p90: sorted[quantile_index(n, 90)],
        p99: sorted[quantile_index(n, 99)],
        max: sorted[n - 1],
        lifetime_max,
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
