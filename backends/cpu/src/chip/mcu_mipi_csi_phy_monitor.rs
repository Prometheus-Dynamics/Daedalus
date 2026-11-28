//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! MIPI-CSI-2 PHY & VSYNC frame-capture monitor ([`McuMipiCsiPhyMonitor`]).
//!
//! Ingests per-frame `(vsync_interval_us, ecc_single_bit_errs, crc_errs, fifo_underruns,
//! actual_lane_mbps)` samples in `O(1)` time into fixed-capacity sliding windows of depth `W`,
//! tracks exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//! `min`) for `vsync_interval_us` and `abs_vsync_jitter_us = |vsync_interval_us -
//! nominal_vsync_us|`, maintains rolling and lifetime ECC, CRC, and FIFO underrun counters,
//! classifies non-latching [`MipiCsiPhyVerdict`] (`Locked | EccDegraded | LinkFaulted`), and
//! exports compact `/v1/vision/csi-phy` JSON via [`write_mipi_csi_phy_json`].

use super::stats::period_us_to_fps_x10;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in captured frames (`64`).
pub const DEFAULT_MIPI_CSI_WINDOW: usize = 64;
/// Default active MIPI-CSI-2 data-lane count (`2` lanes).
pub const DEFAULT_CSI_LANE_COUNT: u8 = 2;
/// Default expected per-lane HS bit rate in Mbps (`400 Mbps/lane`).
pub const DEFAULT_CSI_EXPECTED_LANE_MBPS: u16 = 400;
/// Default nominal VSYNC frame interval in microseconds (`20,000 us` = `50.0 FPS`).
pub const DEFAULT_CSI_NOMINAL_VSYNC_US: u32 = 20_000;
/// Default maximum tolerated `|vsync_interval_us - nominal_vsync_us|` jitter in microseconds.
pub const DEFAULT_CSI_MAX_VSYNC_JITTER_US: u32 = 1_000;
/// Default maximum tolerated single-bit ECC corrections per sliding window (`4`).
pub const DEFAULT_CSI_MAX_ECC_PER_WINDOW: u32 = 4;
/// Default maximum tolerated CRC errors per sliding window (`0` = any CRC error faults link).
pub const DEFAULT_CSI_MAX_CRC_ERRORS: u32 = 0;
/// Default maximum tolerated FIFO underruns per sliding window (`0` = any underrun faults link).
pub const DEFAULT_CSI_MAX_FIFO_UNDERRUNS: u32 = 0;

/// Non-latching MIPI-CSI-2 PHY & VSYNC capture link health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MipiCsiPhyVerdict {
    /// Lane rate, VSYNC jitter, ECC corrections, CRC errors, and FIFO underruns are all clean.
    #[default]
    Locked = 0,
    /// Elevated single-bit ECC corrections, VSYNC jitter, or lane bit-rate shortfall.
    EccDegraded = 1,
    /// Uncorrectable CRC errors, FIFO underruns, lost HS link, or severe VSYNC slip (> 2x jitter).
    LinkFaulted = 2,
}

impl MipiCsiPhyVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::EccDegraded => "ecc_degraded",
            Self::LinkFaulted => "link_faulted",
        }
    }
}

/// Configuration for [`McuMipiCsiPhyMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MipiCsiPhyConfig {
    /// Active MIPI-CSI-2 data-lane count (`1..=4`, `0` clamps to `1`).
    pub lane_count: u8,
    /// Expected per-lane HS data rate in Mbps (`>= 1`).
    pub expected_lane_mbps: u16,
    /// Expected nominal VSYNC frame interval in microseconds (`>= 1`).
    pub nominal_vsync_us: u32,
    /// Maximum tolerated `|vsync_interval_us - nominal_vsync_us|` jitter in microseconds.
    pub max_vsync_jitter_us: u32,
    /// Maximum tolerated single-bit ECC corrections across the sliding window.
    pub max_ecc_corrections_per_window: u32,
    /// Maximum tolerated CRC errors across the sliding window (`0` = fail on first CRC error).
    pub max_crc_errors: u32,
    /// Maximum tolerated CSI FIFO underruns across the sliding window (`0` = fail on first).
    pub max_fifo_underruns: u32,
}

impl Default for MipiCsiPhyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MipiCsiPhyConfig {
    /// Default 2-lane 400 Mbps/lane 50 Hz CSI-2 configuration (`20_000 us` VSYNC, `1_000 us`
    /// jitter limit, `4` ECC corrections/window, `0` CRC errors, `0` FIFO underruns).
    pub const fn new() -> Self {
        Self {
            lane_count: DEFAULT_CSI_LANE_COUNT,
            expected_lane_mbps: DEFAULT_CSI_EXPECTED_LANE_MBPS,
            nominal_vsync_us: DEFAULT_CSI_NOMINAL_VSYNC_US,
            max_vsync_jitter_us: DEFAULT_CSI_MAX_VSYNC_JITTER_US,
            max_ecc_corrections_per_window: DEFAULT_CSI_MAX_ECC_PER_WINDOW,
            max_crc_errors: DEFAULT_CSI_MAX_CRC_ERRORS,
            max_fifo_underruns: DEFAULT_CSI_MAX_FIFO_UNDERRUNS,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.lane_count == 0 {
            self.lane_count = 1;
        } else if self.lane_count > 4 {
            self.lane_count = 4;
        }
        if self.expected_lane_mbps == 0 {
            self.expected_lane_mbps = 1;
        }
        if self.nominal_vsync_us == 0 {
            self.nominal_vsync_us = 1;
        }
        self
    }
}

/// One per-frame MIPI-CSI-2 PHY & VSYNC capture observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MipiCsiPhySample {
    /// Measured VSYNC-to-VSYNC frame interval in microseconds.
    pub vsync_interval_us: u32,
    /// Single-bit ECC packet header corrections observed on this frame.
    pub ecc_single_bit_errs: u16,
    /// Uncorrectable payload CRC errors observed on this frame.
    pub crc_errs: u16,
    /// CSI RX FIFO underrun/overflow stalls observed on this frame.
    pub fifo_underruns: u16,
    /// Active per-lane HS bit rate in Mbps (`0` indicates lost HS clock).
    pub actual_lane_mbps: u16,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MipiCsiDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuMipiCsiPhyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MipiCsiPhySnapshot {
    pub verdict: MipiCsiPhyVerdict,
    pub lane_count: u8,
    pub expected_lane_mbps: u16,
    pub actual_lane_mbps: u16,
    pub aggregate_link_mbps: u32,
    pub lane_rate_shortfall: bool,
    pub nominal_vsync_us: u32,
    pub measured_fps_x10: u32,
    pub window_frames: u32,
    pub lifetime_frames: u32,
    pub window_ecc_corrections: u32,
    pub lifetime_ecc_corrections: u32,
    pub window_crc_errors: u32,
    pub lifetime_crc_errors: u32,
    pub window_fifo_underruns: u32,
    pub lifetime_fifo_underruns: u32,
    pub max_vsync_jitter_us: u32,
    pub max_ecc_corrections_per_window: u32,
    pub max_crc_errors: u32,
    pub max_fifo_underruns: u32,
    pub vsync_interval_us: MipiCsiDistStats,
    pub abs_vsync_jitter_us: MipiCsiDistStats,
}

/// Zero-alloc `#![no_std]` MIPI-CSI-2 PHY & VSYNC monitor with fixed sliding window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMipiCsiPhyMonitor<const W: usize = DEFAULT_MIPI_CSI_WINDOW> {
    cfg: MipiCsiPhyConfig,
    actual_lane_mbps: u16,
    vsync_ring: [u32; W],
    jitter_ring: [u32; W],
    ecc_ring: [u16; W],
    crc_ring: [u16; W],
    fifo_ring: [u16; W],
    head: usize,
    count: usize,
    window_ecc: u32,
    window_crc: u32,
    window_fifo: u32,
    lifetime_frames: u32,
    lifetime_ecc: u32,
    lifetime_crc: u32,
    lifetime_fifo: u32,
    lifetime_vsync_max: u32,
    lifetime_jitter_max: u32,
}

impl<const W: usize> Default for McuMipiCsiPhyMonitor<W> {
    fn default() -> Self {
        Self::new(MipiCsiPhyConfig::new())
    }
}

impl<const W: usize> McuMipiCsiPhyMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: MipiCsiPhyConfig) -> Self {
        let cfg = cfg.normalized();
        Self {
            cfg,
            actual_lane_mbps: cfg.expected_lane_mbps,
            vsync_ring: [0; W],
            jitter_ring: [0; W],
            ecc_ring: [0; W],
            crc_ring: [0; W],
            fifo_ring: [0; W],
            head: 0,
            count: 0,
            window_ecc: 0,
            window_crc: 0,
            window_fifo: 0,
            lifetime_frames: 0,
            lifetime_ecc: 0,
            lifetime_crc: 0,
            lifetime_fifo: 0,
            lifetime_vsync_max: 0,
            lifetime_jitter_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &MipiCsiPhyConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: MipiCsiPhyConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`MipiCsiPhySample`].
    #[inline]
    pub fn record_sample(&mut self, sample: MipiCsiPhySample) -> MipiCsiPhyVerdict {
        self.record(
            sample.vsync_interval_us,
            sample.ecc_single_bit_errs,
            sample.crc_errs,
            sample.fifo_underruns,
            sample.actual_lane_mbps,
        )
    }

    /// Ingests one captured frame's CSI-2 PHY counters in `O(1)` time and returns this frame's
    /// instant [`MipiCsiPhyVerdict`].
    pub fn record(
        &mut self,
        vsync_interval_us: u32,
        ecc_single_bit_errs: u16,
        crc_errs: u16,
        fifo_underruns: u16,
        actual_lane_mbps: u16,
    ) -> MipiCsiPhyVerdict {
        let abs_jitter = vsync_interval_us.abs_diff(self.cfg.nominal_vsync_us);
        self.actual_lane_mbps = actual_lane_mbps;
        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        self.lifetime_ecc = self.lifetime_ecc.saturating_add(ecc_single_bit_errs as u32);
        self.lifetime_crc = self.lifetime_crc.saturating_add(crc_errs as u32);
        self.lifetime_fifo = self.lifetime_fifo.saturating_add(fifo_underruns as u32);
        if vsync_interval_us > self.lifetime_vsync_max {
            self.lifetime_vsync_max = vsync_interval_us;
        }
        if abs_jitter > self.lifetime_jitter_max {
            self.lifetime_jitter_max = abs_jitter;
        }

        if W > 0 {
            if self.count == W {
                self.window_ecc = self
                    .window_ecc
                    .saturating_sub(self.ecc_ring[self.head] as u32);
                self.window_crc = self
                    .window_crc
                    .saturating_sub(self.crc_ring[self.head] as u32);
                self.window_fifo = self
                    .window_fifo
                    .saturating_sub(self.fifo_ring[self.head] as u32);
            } else {
                self.count += 1;
            }
            self.vsync_ring[self.head] = vsync_interval_us;
            self.jitter_ring[self.head] = abs_jitter;
            self.ecc_ring[self.head] = ecc_single_bit_errs;
            self.crc_ring[self.head] = crc_errs;
            self.fifo_ring[self.head] = fifo_underruns;
            self.window_ecc = self.window_ecc.saturating_add(ecc_single_bit_errs as u32);
            self.window_crc = self.window_crc.saturating_add(crc_errs as u32);
            self.window_fifo = self.window_fifo.saturating_add(fifo_underruns as u32);
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        let severe_jitter = self.cfg.max_vsync_jitter_us.saturating_mul(2);
        if self.window_crc > self.cfg.max_crc_errors
            || self.window_fifo > self.cfg.max_fifo_underruns
            || (crc_errs as u32) > self.cfg.max_crc_errors
            || (fifo_underruns as u32) > self.cfg.max_fifo_underruns
            || actual_lane_mbps == 0
            || abs_jitter > severe_jitter
        {
            MipiCsiPhyVerdict::LinkFaulted
        } else if self.window_ecc > self.cfg.max_ecc_corrections_per_window
            || (ecc_single_bit_errs as u32) > self.cfg.max_ecc_corrections_per_window
            || abs_jitter > self.cfg.max_vsync_jitter_us
            || actual_lane_mbps < self.cfg.expected_lane_mbps
        {
            MipiCsiPhyVerdict::EccDegraded
        } else {
            MipiCsiPhyVerdict::Locked
        }
    }

    /// Captures a complete point-in-time snapshot with monotonic sliding-window distributions,
    /// window/lifetime PHY error totals, measured FPS, and non-latching [`MipiCsiPhyVerdict`].
    pub fn snapshot(&self) -> MipiCsiPhySnapshot {
        let vsync_interval_us =
            compute_dist_stats(&self.vsync_ring, self.count, self.lifetime_vsync_max);
        let abs_vsync_jitter_us =
            compute_dist_stats(&self.jitter_ring, self.count, self.lifetime_jitter_max);
        let aggregate_link_mbps = (self.cfg.lane_count as u32) * (self.actual_lane_mbps as u32);
        let lane_rate_shortfall =
            self.count > 0 && self.actual_lane_mbps < self.cfg.expected_lane_mbps;
        let measured_fps_x10 = period_us_to_fps_x10(vsync_interval_us.avg);

        let severe_jitter = self.cfg.max_vsync_jitter_us.saturating_mul(2);
        let verdict = if self.count == 0 {
            MipiCsiPhyVerdict::Locked
        } else if self.window_crc > self.cfg.max_crc_errors
            || self.window_fifo > self.cfg.max_fifo_underruns
            || self.actual_lane_mbps == 0
            || abs_vsync_jitter_us.p99 > severe_jitter
        {
            MipiCsiPhyVerdict::LinkFaulted
        } else if self.window_ecc > self.cfg.max_ecc_corrections_per_window
            || abs_vsync_jitter_us.p99 > self.cfg.max_vsync_jitter_us
            || lane_rate_shortfall
        {
            MipiCsiPhyVerdict::EccDegraded
        } else {
            MipiCsiPhyVerdict::Locked
        };

        MipiCsiPhySnapshot {
            verdict,
            lane_count: self.cfg.lane_count,
            expected_lane_mbps: self.cfg.expected_lane_mbps,
            actual_lane_mbps: self.actual_lane_mbps,
            aggregate_link_mbps,
            lane_rate_shortfall,
            nominal_vsync_us: self.cfg.nominal_vsync_us,
            measured_fps_x10,
            window_frames: self.count as u32,
            lifetime_frames: self.lifetime_frames,
            window_ecc_corrections: self.window_ecc,
            lifetime_ecc_corrections: self.lifetime_ecc,
            window_crc_errors: self.window_crc,
            lifetime_crc_errors: self.lifetime_crc,
            window_fifo_underruns: self.window_fifo,
            lifetime_fifo_underruns: self.lifetime_fifo,
            max_vsync_jitter_us: self.cfg.max_vsync_jitter_us,
            max_ecc_corrections_per_window: self.cfg.max_ecc_corrections_per_window,
            max_crc_errors: self.cfg.max_crc_errors,
            max_fifo_underruns: self.cfg.max_fifo_underruns,
            vsync_interval_us,
            abs_vsync_jitter_us,
        }
    }
}

/// Serializes [`MipiCsiPhySnapshot`] as compact zero-`core::fmt` JSON for `/v1/vision/csi-phy`
/// (strictly omitting `min` keys).
pub fn write_mipi_csi_phy_json(
    out: &mut [u8],
    snap: &MipiCsiPhySnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/vision/csi-phy\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(&mut w, b",\"lane_count\":", snap.lane_count as u32)?;
    json_u32(
        &mut w,
        b",\"expected_lane_mbps\":",
        snap.expected_lane_mbps as u32,
    )?;
    json_u32(
        &mut w,
        b",\"actual_lane_mbps\":",
        snap.actual_lane_mbps as u32,
    )?;
    json_u32(
        &mut w,
        b",\"aggregate_link_mbps\":",
        snap.aggregate_link_mbps,
    )?;
    w.bytes(b",\"lane_rate_shortfall\":")?;
    w.bool_lit(snap.lane_rate_shortfall)?;
    json_u32(&mut w, b",\"nominal_vsync_us\":", snap.nominal_vsync_us)?;
    json_u32(&mut w, b",\"measured_fps_x10\":", snap.measured_fps_x10)?;
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(
        &mut w,
        b",\"window_ecc_corrections\":",
        snap.window_ecc_corrections,
    )?;
    json_u32(
        &mut w,
        b",\"lifetime_ecc_corrections\":",
        snap.lifetime_ecc_corrections,
    )?;
    json_u32(&mut w, b",\"window_crc_errors\":", snap.window_crc_errors)?;
    json_u32(
        &mut w,
        b",\"lifetime_crc_errors\":",
        snap.lifetime_crc_errors,
    )?;
    json_u32(
        &mut w,
        b",\"window_fifo_underruns\":",
        snap.window_fifo_underruns,
    )?;
    json_u32(
        &mut w,
        b",\"lifetime_fifo_underruns\":",
        snap.lifetime_fifo_underruns,
    )?;
    w.bytes(b",\"vsync_interval_us\":")?;
    write_dist_stats_json(&mut w, &snap.vsync_interval_us)?;
    w.bytes(b",\"abs_vsync_jitter_us\":")?;
    write_dist_stats_json(&mut w, &snap.abs_vsync_jitter_us)?;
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
    stats: &MipiCsiDistStats,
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
) -> MipiCsiDistStats {
    if count == 0 || W == 0 {
        return MipiCsiDistStats {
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

    MipiCsiDistStats {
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
