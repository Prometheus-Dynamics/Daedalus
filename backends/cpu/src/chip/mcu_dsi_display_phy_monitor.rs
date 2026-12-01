//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! MIPI-DSI display PHY, pixel-clock, underrun, and frame-commit monitor
//! ([`McuDsiDisplayPhyMonitor`]).
//!
//! Ingests per-frame `(commit_us, fifo_underruns, tear_events, actual_pclk_khz)` samples in
//! `O(1)` time into a fixed-capacity sliding window of depth `W`, tracks exact monotonic
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `commit_us`,
//! maintains rolling and lifetime underrun and tear counters, detects `pclk_shortfall`,
//! classifies non-latching [`DsiDisplayPhyVerdict`] (`Clean | CommitSlow | UnderrunFaulted`),
//! and exports compact `/v1/display/dsi-phy` JSON via [`write_dsi_display_phy_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in displayed frames (`64`).
pub const DEFAULT_DSI_PHY_WINDOW: usize = 64;
/// Default active MIPI-DSI data-lane count (`2` lanes).
pub const DEFAULT_DSI_LANE_COUNT: u8 = 2;
/// Default expected DSI pixel clock in kHz (`80,000 kHz` = `80 MHz`).
pub const DEFAULT_DSI_EXPECTED_PCLK_KHZ: u32 = 80_000;
/// Default expected display refresh rate in millihertz (`68,660 mHz` = `68.66 Hz`).
pub const DEFAULT_DSI_EXPECTED_REFRESH_MHZ: u32 = 68_660;
/// Default maximum tolerated frame-commit duration in microseconds (`12,000 us`).
pub const DEFAULT_DSI_MAX_COMMIT_US: u32 = 12_000;
/// Default maximum tolerated DSI FIFO underruns per sliding window (`0` = strict zero-underrun).
pub const DEFAULT_DSI_MAX_UNDERRUNS: u32 = 0;
/// Default maximum tolerated display tear events per sliding window (`0` = strict zero-tear).
pub const DEFAULT_DSI_MAX_TEAR_EVENTS: u32 = 0;

/// Converts display refresh rate in millihertz (`68_660` = `68.66 Hz`) to a rounded nominal
/// frame period in microseconds (`14_565 us`) using pure 32-bit integer arithmetic.
#[inline]
pub const fn refresh_mhz_to_period_us(refresh_mhz: u32) -> u32 {
    if refresh_mhz == 0 {
        return 0;
    }
    if refresh_mhz >= 1_000_000_000 {
        return 1;
    }
    (1_000_000_000 + (refresh_mhz >> 1)) / refresh_mhz
}

/// Non-latching MIPI-DSI display PHY & frame-commit health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DsiDisplayPhyVerdict {
    /// Pixel clock, frame commit latency, FIFO underruns, and tear count are all healthy.
    #[default]
    Clean = 0,
    /// Frame commit `p99` exceeded `max_commit_us` or active pixel clock fell below expected.
    CommitSlow = 1,
    /// DSI FIFO underruns or tear events breached tolerance, or pixel clock stopped (`0 kHz`).
    UnderrunFaulted = 2,
}

impl DsiDisplayPhyVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::CommitSlow => "commit_slow",
            Self::UnderrunFaulted => "underrun_faulted",
        }
    }
}

/// Configuration for [`McuDsiDisplayPhyMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DsiDisplayPhyConfig {
    /// Active MIPI-DSI data-lane count (`1..=4`, `0` clamps to `1`).
    pub lane_count: u8,
    /// Expected DSI pixel clock in kHz (`>= 1`).
    pub expected_pclk_khz: u32,
    /// Expected display refresh rate in millihertz (`>= 1`, e.g. `68_660` = `68.66 Hz`).
    pub expected_refresh_mhz: u32,
    /// Maximum tolerated frame-commit duration in microseconds.
    pub max_commit_us: u32,
    /// Maximum tolerated DSI FIFO underruns across the sliding window (`0` = fail on first).
    pub max_underruns: u32,
    /// Maximum tolerated display tear events across the sliding window (`0` = fail on first).
    pub max_tear_events: u32,
}

impl Default for DsiDisplayPhyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl DsiDisplayPhyConfig {
    /// Default 2-lane `80 MHz / 68.66 Hz` zero-underrun DSI-PHY configuration (`12_000 us`
    /// commit ceiling, `0` underruns, `0` tear events).
    pub const fn new() -> Self {
        Self {
            lane_count: DEFAULT_DSI_LANE_COUNT,
            expected_pclk_khz: DEFAULT_DSI_EXPECTED_PCLK_KHZ,
            expected_refresh_mhz: DEFAULT_DSI_EXPECTED_REFRESH_MHZ,
            max_commit_us: DEFAULT_DSI_MAX_COMMIT_US,
            max_underruns: DEFAULT_DSI_MAX_UNDERRUNS,
            max_tear_events: DEFAULT_DSI_MAX_TEAR_EVENTS,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.lane_count == 0 {
            self.lane_count = 1;
        } else if self.lane_count > 4 {
            self.lane_count = 4;
        }
        if self.expected_pclk_khz == 0 {
            self.expected_pclk_khz = 1;
        }
        if self.expected_refresh_mhz == 0 {
            self.expected_refresh_mhz = 1;
        }
        self
    }
}

/// One per-frame MIPI-DSI display PHY & commit observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DsiDisplayPhySample {
    /// End-to-end display buffer commit duration in microseconds.
    pub commit_us: u32,
    /// DSI DPI/DBI FIFO underrun count observed during this frame.
    pub fifo_underruns: u16,
    /// Display tearing-effect / swap-skew events observed during this frame.
    pub tear_events: u16,
    /// Active pixel clock frequency in kHz (`0` indicates stopped DSI clock).
    pub actual_pclk_khz: u32,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DsiDisplayDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuDsiDisplayPhyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DsiDisplayPhySnapshot {
    pub verdict: DsiDisplayPhyVerdict,
    pub lane_count: u8,
    pub expected_pclk_khz: u32,
    pub actual_pclk_khz: u32,
    pub pclk_shortfall: bool,
    pub expected_refresh_mhz: u32,
    pub nominal_frame_period_us: u32,
    pub commit_budget_util_permille: u16,
    pub window_frames: u32,
    pub lifetime_frames: u32,
    pub window_underruns: u32,
    pub lifetime_underruns: u32,
    pub window_tear_events: u32,
    pub lifetime_tear_events: u32,
    pub max_commit_us: u32,
    pub max_underruns: u32,
    pub max_tear_events: u32,
    pub commit_us: DsiDisplayDistStats,
}

/// Zero-alloc `#![no_std]` MIPI-DSI display PHY, pixel-clock, underrun, and commit monitor with
/// fixed sliding window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDsiDisplayPhyMonitor<const W: usize = DEFAULT_DSI_PHY_WINDOW> {
    cfg: DsiDisplayPhyConfig,
    actual_pclk_khz: u32,
    commit_ring: [u32; W],
    underrun_ring: [u16; W],
    tear_ring: [u16; W],
    head: usize,
    count: usize,
    window_underruns: u32,
    window_tears: u32,
    lifetime_frames: u32,
    lifetime_underruns: u32,
    lifetime_tears: u32,
    lifetime_commit_max: u32,
}

impl<const W: usize> Default for McuDsiDisplayPhyMonitor<W> {
    fn default() -> Self {
        Self::new(DsiDisplayPhyConfig::new())
    }
}

impl<const W: usize> McuDsiDisplayPhyMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: DsiDisplayPhyConfig) -> Self {
        let cfg = cfg.normalized();
        Self {
            cfg,
            actual_pclk_khz: cfg.expected_pclk_khz,
            commit_ring: [0; W],
            underrun_ring: [0; W],
            tear_ring: [0; W],
            head: 0,
            count: 0,
            window_underruns: 0,
            window_tears: 0,
            lifetime_frames: 0,
            lifetime_underruns: 0,
            lifetime_tears: 0,
            lifetime_commit_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &DsiDisplayPhyConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: DsiDisplayPhyConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`DsiDisplayPhySample`].
    #[inline]
    pub fn record_sample(&mut self, sample: DsiDisplayPhySample) -> DsiDisplayPhyVerdict {
        self.record(
            sample.commit_us,
            sample.fifo_underruns,
            sample.tear_events,
            sample.actual_pclk_khz,
        )
    }

    /// Ingests one displayed frame's DSI PHY & commit telemetry in `O(1)` time and returns this
    /// frame's instant [`DsiDisplayPhyVerdict`].
    pub fn record(
        &mut self,
        commit_us: u32,
        fifo_underruns: u16,
        tear_events: u16,
        actual_pclk_khz: u32,
    ) -> DsiDisplayPhyVerdict {
        self.actual_pclk_khz = actual_pclk_khz;
        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        self.lifetime_underruns = self
            .lifetime_underruns
            .saturating_add(fifo_underruns as u32);
        self.lifetime_tears = self.lifetime_tears.saturating_add(tear_events as u32);
        if commit_us > self.lifetime_commit_max {
            self.lifetime_commit_max = commit_us;
        }

        if W > 0 {
            if self.count == W {
                self.window_underruns = self
                    .window_underruns
                    .saturating_sub(self.underrun_ring[self.head] as u32);
                self.window_tears = self
                    .window_tears
                    .saturating_sub(self.tear_ring[self.head] as u32);
            } else {
                self.count += 1;
            }
            self.commit_ring[self.head] = commit_us;
            self.underrun_ring[self.head] = fifo_underruns;
            self.tear_ring[self.head] = tear_events;
            self.window_underruns = self.window_underruns.saturating_add(fifo_underruns as u32);
            self.window_tears = self.window_tears.saturating_add(tear_events as u32);
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        if self.window_underruns > self.cfg.max_underruns
            || self.window_tears > self.cfg.max_tear_events
            || (fifo_underruns as u32) > self.cfg.max_underruns
            || (tear_events as u32) > self.cfg.max_tear_events
            || actual_pclk_khz == 0
        {
            DsiDisplayPhyVerdict::UnderrunFaulted
        } else if commit_us > self.cfg.max_commit_us || actual_pclk_khz < self.cfg.expected_pclk_khz
        {
            DsiDisplayPhyVerdict::CommitSlow
        } else {
            DsiDisplayPhyVerdict::Clean
        }
    }

    /// Captures a complete point-in-time snapshot with monotonic sliding-window `commit_us`
    /// stats, underrun & tear totals, `pclk_shortfall`, and non-latching [`DsiDisplayPhyVerdict`].
    pub fn snapshot(&self) -> DsiDisplayPhySnapshot {
        let commit_us = compute_dist_stats(&self.commit_ring, self.count, self.lifetime_commit_max);
        let nominal_frame_period_us = refresh_mhz_to_period_us(self.cfg.expected_refresh_mhz);
        let commit_budget_util_permille = ratio_to_permille(commit_us.p99, nominal_frame_period_us);
        let pclk_shortfall = self.count > 0 && self.actual_pclk_khz < self.cfg.expected_pclk_khz;

        let verdict = if self.count == 0 {
            DsiDisplayPhyVerdict::Clean
        } else if self.window_underruns > self.cfg.max_underruns
            || self.window_tears > self.cfg.max_tear_events
            || self.actual_pclk_khz == 0
        {
            DsiDisplayPhyVerdict::UnderrunFaulted
        } else if commit_us.p99 > self.cfg.max_commit_us || pclk_shortfall {
            DsiDisplayPhyVerdict::CommitSlow
        } else {
            DsiDisplayPhyVerdict::Clean
        };

        DsiDisplayPhySnapshot {
            verdict,
            lane_count: self.cfg.lane_count,
            expected_pclk_khz: self.cfg.expected_pclk_khz,
            actual_pclk_khz: self.actual_pclk_khz,
            pclk_shortfall,
            expected_refresh_mhz: self.cfg.expected_refresh_mhz,
            nominal_frame_period_us,
            commit_budget_util_permille,
            window_frames: self.count as u32,
            lifetime_frames: self.lifetime_frames,
            window_underruns: self.window_underruns,
            lifetime_underruns: self.lifetime_underruns,
            window_tear_events: self.window_tears,
            lifetime_tear_events: self.lifetime_tears,
            max_commit_us: self.cfg.max_commit_us,
            max_underruns: self.cfg.max_underruns,
            max_tear_events: self.cfg.max_tear_events,
            commit_us,
        }
    }
}

/// Serializes [`DsiDisplayPhySnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/display/dsi-phy` (strictly omitting `min` keys).
pub fn write_dsi_display_phy_json(
    out: &mut [u8],
    snap: &DsiDisplayPhySnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/display/dsi-phy\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(&mut w, b",\"lane_count\":", snap.lane_count as u32)?;
    json_u32(&mut w, b",\"expected_pclk_khz\":", snap.expected_pclk_khz)?;
    json_u32(&mut w, b",\"actual_pclk_khz\":", snap.actual_pclk_khz)?;
    w.bytes(b",\"pclk_shortfall\":")?;
    w.bool_lit(snap.pclk_shortfall)?;
    json_u32(
        &mut w,
        b",\"expected_refresh_mhz\":",
        snap.expected_refresh_mhz,
    )?;
    json_u32(
        &mut w,
        b",\"nominal_frame_period_us\":",
        snap.nominal_frame_period_us,
    )?;
    json_u32(
        &mut w,
        b",\"commit_budget_util_permille\":",
        snap.commit_budget_util_permille as u32,
    )?;
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(&mut w, b",\"window_underruns\":", snap.window_underruns)?;
    json_u32(&mut w, b",\"lifetime_underruns\":", snap.lifetime_underruns)?;
    json_u32(&mut w, b",\"window_tear_events\":", snap.window_tear_events)?;
    json_u32(
        &mut w,
        b",\"lifetime_tear_events\":",
        snap.lifetime_tear_events,
    )?;
    json_u32(&mut w, b",\"max_commit_us\":", snap.max_commit_us)?;
    json_u32(&mut w, b",\"max_underruns\":", snap.max_underruns)?;
    json_u32(&mut w, b",\"max_tear_events\":", snap.max_tear_events)?;
    w.bytes(b",\"commit_us\":")?;
    write_dist_stats_json(&mut w, &snap.commit_us)?;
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
    stats: &DsiDisplayDistStats,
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
) -> DsiDisplayDistStats {
    if count == 0 || W == 0 {
        return DsiDisplayDistStats {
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

    DsiDisplayDistStats {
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
