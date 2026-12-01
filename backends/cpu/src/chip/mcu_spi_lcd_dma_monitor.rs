//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! SPI-LCD DMA overlap, clock, and CPU-stall monitor ([`McuSpiLcdDmaMonitor`]).
//!
//! Ingests per-frame `(dma_tx_us, cpu_wait_us, bytes_sent, actual_spi_mhz)` samples in `O(1)`
//! time into fixed-capacity sliding windows of depth `W`, tracks exact monotonic
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `dma_tx_us` and
//! `cpu_wait_us`, computes pure-32-bit `overlap_permille`, `effective_throughput_kb_s`, and
//! `spi_underclocked`, classifies non-latching [`SpiLcdDmaVerdict`]
//! (`Overlapped | CpuStalled | BusUnderclocked`), and exports compact `/v1/display/spi-dma` JSON
//! via [`write_spi_lcd_dma_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in pushed LCD frames (`64`).
pub const DEFAULT_SPI_LCD_DMA_WINDOW: usize = 64;
/// Default expected SPI-LCD bus clock in MHz (`80 MHz`).
pub const DEFAULT_EXPECTED_SPI_MHZ: u16 = 80;
/// Default maximum tolerated SPI DMA frame push duration in microseconds (`15,000 us`).
pub const DEFAULT_MAX_DMA_TX_US: u32 = 15_000;
/// Default maximum tolerated CPU blocking wait on SPI DMA in microseconds (`1,500 us`).
pub const DEFAULT_MAX_CPU_WAIT_US: u32 = 1_500;
/// Default required CPU/DMA overlap ratio in permille (`800` = `80.0%`).
pub const DEFAULT_REQUIRED_OVERLAP_PERMILLE: u16 = 800;
/// Default maximum expected bytes per SPI-LCD frame (`110,080` bytes = `172x320` RGB565).
pub const DEFAULT_MAX_BYTES_PER_FRAME: u32 = 110_080;

const FLAG_STALLED: u8 = 1 << 0;
const FLAG_UNDERCLOCKED: u8 = 1 << 1;
const FLAG_OVERSIZED: u8 = 1 << 2;

/// Computes pure-32-bit CPU/DMA overlap in permille:
/// `(dma_tx_us - cpu_wait_us) * 1000 / dma_tx_us` (`1_000` when `dma_tx_us == 0`, `0` when
/// `cpu_wait_us >= dma_tx_us`).
#[inline]
pub const fn compute_dma_overlap_permille(dma_tx_us: u32, cpu_wait_us: u32) -> u16 {
    if dma_tx_us == 0 {
        return 1_000;
    }
    let overlapped = dma_tx_us.saturating_sub(cpu_wait_us);
    ratio_to_permille(overlapped, dma_tx_us)
}

/// Computes pure-32-bit effective SPI-LCD throughput in decimal kB/s (`bytes_sent * 1_000 /
/// dma_tx_us`) with zero floats, zero `div64`, and zero overflow.
pub const fn compute_effective_kb_s(bytes_sent: u32, dma_tx_us: u32) -> u32 {
    if dma_tx_us == 0 || bytes_sent == 0 {
        return 0;
    }
    let q = bytes_sent / dma_tx_us;
    let r = bytes_sent % dma_tx_us;
    let bits = 32 - r.leading_zeros();
    let shift = bits.saturating_sub(22);
    let rs = r >> shift;
    let ds = dma_tx_us >> shift;
    let frac = match (rs * 1_000 + (ds >> 1)).checked_div(ds) {
        Some(v) => v,
        None => 0,
    };
    q.saturating_mul(1_000).saturating_add(frac)
}

/// Non-latching SPI-LCD DMA overlap & bus-clock health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SpiLcdDmaVerdict {
    /// SPI bus clock meets target and DMA transfers overlap cleanly with CPU work.
    #[default]
    Overlapped = 0,
    /// CPU stalled waiting on DMA, overlap fell below floor, or frame push/size exceeded budget.
    CpuStalled = 1,
    /// Active SPI clock is below `expected_spi_mhz` (bus underclocked).
    BusUnderclocked = 2,
}

impl SpiLcdDmaVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Overlapped => "overlapped",
            Self::CpuStalled => "cpu_stalled",
            Self::BusUnderclocked => "bus_underclocked",
        }
    }
}

/// Configuration for [`McuSpiLcdDmaMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpiLcdDmaConfig {
    /// Expected SPI bus clock frequency in MHz (`>= 1`).
    pub expected_spi_mhz: u16,
    /// Maximum tolerated DMA transfer duration per frame in microseconds.
    pub max_dma_tx_us: u32,
    /// Maximum tolerated CPU blocking wait on DMA per frame in microseconds.
    pub max_cpu_wait_us: u32,
    /// Required CPU/DMA overlap floor in permille (`0..=1_000`).
    pub required_overlap_permille: u16,
    /// Maximum expected bytes transferred per frame (`0` disables byte-size check).
    pub max_bytes_per_frame: u32,
}

impl Default for SpiLcdDmaConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl SpiLcdDmaConfig {
    /// Default 80 MHz SPI-LCD DMA configuration (`15_000 us` DMA tx, `1_500 us` CPU wait,
    /// `800 pm` required overlap, `110_080 B` frame ceiling).
    pub const fn new() -> Self {
        Self {
            expected_spi_mhz: DEFAULT_EXPECTED_SPI_MHZ,
            max_dma_tx_us: DEFAULT_MAX_DMA_TX_US,
            max_cpu_wait_us: DEFAULT_MAX_CPU_WAIT_US,
            required_overlap_permille: DEFAULT_REQUIRED_OVERLAP_PERMILLE,
            max_bytes_per_frame: DEFAULT_MAX_BYTES_PER_FRAME,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.expected_spi_mhz == 0 {
            self.expected_spi_mhz = 1;
        }
        if self.required_overlap_permille > 1_000 {
            self.required_overlap_permille = 1_000;
        }
        self
    }
}

/// One per-frame SPI-LCD DMA transfer observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpiLcdDmaSample {
    /// Total DMA transfer time on the SPI bus in microseconds.
    pub dma_tx_us: u32,
    /// Time the CPU spent blocked waiting on SPI DMA completion in microseconds.
    pub cpu_wait_us: u32,
    /// Bytes pushed over SPI DMA for this frame.
    pub bytes_sent: u32,
    /// Active SPI peripheral clock in MHz.
    pub actual_spi_mhz: u16,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpiLcdDmaDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuSpiLcdDmaMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpiLcdDmaSnapshot {
    pub verdict: SpiLcdDmaVerdict,
    pub expected_spi_mhz: u16,
    pub actual_spi_mhz: u16,
    pub spi_underclocked: bool,
    pub overlap_permille: u16,
    pub effective_throughput_kb_s: u32,
    pub theoretical_spi_peak_kb_s: u32,
    pub bus_efficiency_permille: u16,
    pub window_frames: u32,
    pub lifetime_frames: u32,
    pub window_stalled_frames: u32,
    pub lifetime_stalled_frames: u32,
    pub window_oversized_frames: u32,
    pub max_bytes_observed: u32,
    pub lifetime_max_bytes: u32,
    pub max_dma_tx_us: u32,
    pub max_cpu_wait_us: u32,
    pub required_overlap_permille: u16,
    pub max_bytes_per_frame: u32,
    pub dma_tx_us: SpiLcdDmaDistStats,
    pub cpu_wait_us: SpiLcdDmaDistStats,
}

/// Zero-alloc `#![no_std]` SPI-LCD DMA overlap & bus-clock monitor with fixed sliding window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuSpiLcdDmaMonitor<const W: usize = DEFAULT_SPI_LCD_DMA_WINDOW> {
    cfg: SpiLcdDmaConfig,
    actual_spi_mhz: u16,
    dma_ring: [u32; W],
    wait_ring: [u32; W],
    bytes_ring: [u32; W],
    flags_ring: [u8; W],
    head: usize,
    count: usize,
    window_stalled: u32,
    window_underclocked: u32,
    window_oversized: u32,
    lifetime_frames: u32,
    lifetime_stalled: u32,
    lifetime_dma_max: u32,
    lifetime_wait_max: u32,
    lifetime_bytes_max: u32,
}

impl<const W: usize> Default for McuSpiLcdDmaMonitor<W> {
    fn default() -> Self {
        Self::new(SpiLcdDmaConfig::new())
    }
}

impl<const W: usize> McuSpiLcdDmaMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: SpiLcdDmaConfig) -> Self {
        let cfg = cfg.normalized();
        Self {
            cfg,
            actual_spi_mhz: cfg.expected_spi_mhz,
            dma_ring: [0; W],
            wait_ring: [0; W],
            bytes_ring: [0; W],
            flags_ring: [0; W],
            head: 0,
            count: 0,
            window_stalled: 0,
            window_underclocked: 0,
            window_oversized: 0,
            lifetime_frames: 0,
            lifetime_stalled: 0,
            lifetime_dma_max: 0,
            lifetime_wait_max: 0,
            lifetime_bytes_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &SpiLcdDmaConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: SpiLcdDmaConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`SpiLcdDmaSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: SpiLcdDmaSample) -> SpiLcdDmaVerdict {
        self.record(
            sample.dma_tx_us,
            sample.cpu_wait_us,
            sample.bytes_sent,
            sample.actual_spi_mhz,
        )
    }

    /// Ingests one frame's SPI-LCD DMA telemetry in `O(1)` time and returns this frame's instant
    /// [`SpiLcdDmaVerdict`].
    pub fn record(
        &mut self,
        dma_tx_us: u32,
        cpu_wait_us: u32,
        bytes_sent: u32,
        actual_spi_mhz: u16,
    ) -> SpiLcdDmaVerdict {
        self.actual_spi_mhz = actual_spi_mhz;
        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        if dma_tx_us > self.lifetime_dma_max {
            self.lifetime_dma_max = dma_tx_us;
        }
        if cpu_wait_us > self.lifetime_wait_max {
            self.lifetime_wait_max = cpu_wait_us;
        }
        if bytes_sent > self.lifetime_bytes_max {
            self.lifetime_bytes_max = bytes_sent;
        }

        let underclocked = actual_spi_mhz < self.cfg.expected_spi_mhz;
        let overlap = compute_dma_overlap_permille(dma_tx_us, cpu_wait_us);
        let oversized =
            self.cfg.max_bytes_per_frame > 0 && bytes_sent > self.cfg.max_bytes_per_frame;
        let stalled = dma_tx_us > self.cfg.max_dma_tx_us
            || cpu_wait_us > self.cfg.max_cpu_wait_us
            || overlap < self.cfg.required_overlap_permille
            || oversized;

        let mut flags = 0u8;
        if stalled {
            flags |= FLAG_STALLED;
            self.lifetime_stalled = self.lifetime_stalled.saturating_add(1);
        }
        if underclocked {
            flags |= FLAG_UNDERCLOCKED;
        }
        if oversized {
            flags |= FLAG_OVERSIZED;
        }

        if W > 0 {
            if self.count == W {
                let evicted = self.flags_ring[self.head];
                if (evicted & FLAG_STALLED) != 0 {
                    self.window_stalled = self.window_stalled.saturating_sub(1);
                }
                if (evicted & FLAG_UNDERCLOCKED) != 0 {
                    self.window_underclocked = self.window_underclocked.saturating_sub(1);
                }
                if (evicted & FLAG_OVERSIZED) != 0 {
                    self.window_oversized = self.window_oversized.saturating_sub(1);
                }
            } else {
                self.count += 1;
            }
            self.dma_ring[self.head] = dma_tx_us;
            self.wait_ring[self.head] = cpu_wait_us;
            self.bytes_ring[self.head] = bytes_sent;
            self.flags_ring[self.head] = flags;
            if stalled {
                self.window_stalled = self.window_stalled.saturating_add(1);
            }
            if underclocked {
                self.window_underclocked = self.window_underclocked.saturating_add(1);
            }
            if oversized {
                self.window_oversized = self.window_oversized.saturating_add(1);
            }
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        if underclocked {
            SpiLcdDmaVerdict::BusUnderclocked
        } else if stalled {
            SpiLcdDmaVerdict::CpuStalled
        } else {
            SpiLcdDmaVerdict::Overlapped
        }
    }

    /// Captures a complete point-in-time snapshot with monotonic sliding-window distributions,
    /// overlap ratio, effective throughput, `spi_underclocked`, and non-latching
    /// [`SpiLcdDmaVerdict`].
    pub fn snapshot(&self) -> SpiLcdDmaSnapshot {
        let dma_tx_us = compute_dist_stats(&self.dma_ring, self.count, self.lifetime_dma_max);
        let cpu_wait_us = compute_dist_stats(&self.wait_ring, self.count, self.lifetime_wait_max);
        let bytes_stats = compute_dist_stats(&self.bytes_ring, self.count, self.lifetime_bytes_max);

        let spi_underclocked = self.count > 0 && self.actual_spi_mhz < self.cfg.expected_spi_mhz;
        let overlap_permille = compute_dma_overlap_permille(dma_tx_us.avg, cpu_wait_us.avg);
        let effective_throughput_kb_s = compute_effective_kb_s(bytes_stats.avg, dma_tx_us.avg);
        let theoretical_spi_peak_kb_s = (self.actual_spi_mhz as u32) * 125;
        let bus_efficiency_permille =
            ratio_to_permille(effective_throughput_kb_s, theoretical_spi_peak_kb_s);

        let verdict = if self.count == 0 {
            SpiLcdDmaVerdict::Overlapped
        } else if spi_underclocked || self.window_underclocked > 0 {
            SpiLcdDmaVerdict::BusUnderclocked
        } else if self.window_stalled > 0
            || self.window_oversized > 0
            || dma_tx_us.p99 > self.cfg.max_dma_tx_us
            || cpu_wait_us.p99 > self.cfg.max_cpu_wait_us
            || overlap_permille < self.cfg.required_overlap_permille
        {
            SpiLcdDmaVerdict::CpuStalled
        } else {
            SpiLcdDmaVerdict::Overlapped
        };

        SpiLcdDmaSnapshot {
            verdict,
            expected_spi_mhz: self.cfg.expected_spi_mhz,
            actual_spi_mhz: self.actual_spi_mhz,
            spi_underclocked,
            overlap_permille,
            effective_throughput_kb_s,
            theoretical_spi_peak_kb_s,
            bus_efficiency_permille,
            window_frames: self.count as u32,
            lifetime_frames: self.lifetime_frames,
            window_stalled_frames: self.window_stalled,
            lifetime_stalled_frames: self.lifetime_stalled,
            window_oversized_frames: self.window_oversized,
            max_bytes_observed: bytes_stats.max,
            lifetime_max_bytes: self.lifetime_bytes_max,
            max_dma_tx_us: self.cfg.max_dma_tx_us,
            max_cpu_wait_us: self.cfg.max_cpu_wait_us,
            required_overlap_permille: self.cfg.required_overlap_permille,
            max_bytes_per_frame: self.cfg.max_bytes_per_frame,
            dma_tx_us,
            cpu_wait_us,
        }
    }
}

/// Serializes [`SpiLcdDmaSnapshot`] as compact zero-`core::fmt` JSON for `/v1/display/spi-dma`
/// (strictly omitting `min` keys).
pub fn write_spi_lcd_dma_json(
    out: &mut [u8],
    snap: &SpiLcdDmaSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/display/spi-dma\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(
        &mut w,
        b",\"expected_spi_mhz\":",
        snap.expected_spi_mhz as u32,
    )?;
    json_u32(&mut w, b",\"actual_spi_mhz\":", snap.actual_spi_mhz as u32)?;
    w.bytes(b",\"spi_underclocked\":")?;
    w.bool_lit(snap.spi_underclocked)?;
    json_u32(
        &mut w,
        b",\"overlap_permille\":",
        snap.overlap_permille as u32,
    )?;
    json_u32(
        &mut w,
        b",\"effective_throughput_kb_s\":",
        snap.effective_throughput_kb_s,
    )?;
    json_u32(
        &mut w,
        b",\"theoretical_spi_peak_kb_s\":",
        snap.theoretical_spi_peak_kb_s,
    )?;
    json_u32(
        &mut w,
        b",\"bus_efficiency_permille\":",
        snap.bus_efficiency_permille as u32,
    )?;
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(
        &mut w,
        b",\"window_stalled_frames\":",
        snap.window_stalled_frames,
    )?;
    json_u32(
        &mut w,
        b",\"lifetime_stalled_frames\":",
        snap.lifetime_stalled_frames,
    )?;
    json_u32(
        &mut w,
        b",\"window_oversized_frames\":",
        snap.window_oversized_frames,
    )?;
    json_u32(&mut w, b",\"max_bytes_observed\":", snap.max_bytes_observed)?;
    json_u32(&mut w, b",\"lifetime_max_bytes\":", snap.lifetime_max_bytes)?;
    w.bytes(b",\"dma_tx_us\":")?;
    write_dist_stats_json(&mut w, &snap.dma_tx_us)?;
    w.bytes(b",\"cpu_wait_us\":")?;
    write_dist_stats_json(&mut w, &snap.cpu_wait_us)?;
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
    stats: &SpiLcdDmaDistStats,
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
) -> SpiLcdDmaDistStats {
    if count == 0 || W == 0 {
        return SpiLcdDmaDistStats {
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

    SpiLcdDmaDistStats {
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
