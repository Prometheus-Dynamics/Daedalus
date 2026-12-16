//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! dual-core load-balance & barrier-skew monitor ([`McuDualCoreBarrierMonitor`]).
//!
//! Ingests per-frame `(core0_busy_us, core1_busy_us, frame_period_us, barrier_wait_us,
//! barrier_count)` samples in `O(1)` time into fixed-capacity sliding windows of depth `W`,
//! computes exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//! `min`) for `core0_util_permille`, `core1_util_permille`, `imbalance_permille` (`|c0 - c1|`),
//! and `barrier_wait_us`, identifies `overloaded_core_idx: Option<u8>`, counts
//! `skewed_frame_count`, classifies non-latching [`DualCoreBalanceVerdict`]
//! (`Balanced | Skewed | Saturated`), and exports compact `/v1/runtime/dual-core` JSON via
//! [`write_dual_core_balance_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in frames (`64`).
pub const DEFAULT_DUAL_CORE_BARRIER_WINDOW: usize = 64;
/// Default maximum tolerated per-core utilization in permille (`850` = `85.0%`).
pub const DEFAULT_MAX_CORE_UTIL_PERMILLE: u16 = 850;
/// Default maximum tolerated `|core0 - core1|` utilization imbalance in permille (`250` = `25.0%`).
pub const DEFAULT_MAX_IMBALANCE_PERMILLE: u16 = 250;
/// Default maximum tolerated inter-core barrier wait latency in microseconds (`1,500 us`).
pub const DEFAULT_MAX_BARRIER_WAIT_US: u32 = 1_500;
/// Default maximum tolerated inter-core barriers per frame (`8`).
pub const DEFAULT_MAX_BARRIERS_PER_FRAME: u16 = 8;

const FLAG_SATURATED: u8 = 1 << 0;
const FLAG_SKEWED: u8 = 1 << 1;
const FLAG_BARRIER_COUNT_OVER: u8 = 1 << 2;

/// Non-latching dual-core load-balance & barrier-skew verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DualCoreBalanceVerdict {
    /// Both cores are below utilization ceiling with balanced work and low barrier stalls.
    #[default]
    Balanced = 0,
    /// Work imbalance, barrier wait latency, or barrier count per frame exceeded threshold.
    Skewed = 1,
    /// At least one core exceeded `max_core_util_permille`.
    Saturated = 2,
}

impl DualCoreBalanceVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::Skewed => "skewed",
            Self::Saturated => "saturated",
        }
    }
}

/// Configuration for [`McuDualCoreBarrierMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DualCoreBarrierConfig {
    /// Maximum tolerated per-core utilization in permille (`0..=1_000`).
    pub max_core_util_permille: u16,
    /// Maximum tolerated `|core0_util - core1_util|` imbalance in permille (`0..=1_000`).
    pub max_imbalance_permille: u16,
    /// Maximum tolerated inter-core barrier wait latency in microseconds.
    pub max_barrier_wait_us: u32,
    /// Maximum tolerated inter-core barriers per frame (`0` disables barrier-count check).
    pub max_barriers_per_frame: u16,
}

impl Default for DualCoreBarrierConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl DualCoreBarrierConfig {
    /// Default configuration (`850 pm` core util, `250 pm` imbalance, `1_500 us` barrier wait,
    /// `8` barriers/frame).
    pub const fn new() -> Self {
        Self {
            max_core_util_permille: DEFAULT_MAX_CORE_UTIL_PERMILLE,
            max_imbalance_permille: DEFAULT_MAX_IMBALANCE_PERMILLE,
            max_barrier_wait_us: DEFAULT_MAX_BARRIER_WAIT_US,
            max_barriers_per_frame: DEFAULT_MAX_BARRIERS_PER_FRAME,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.max_core_util_permille > 1_000 {
            self.max_core_util_permille = 1_000;
        }
        if self.max_imbalance_permille > 1_000 {
            self.max_imbalance_permille = 1_000;
        }
        self
    }
}

/// One per-frame dual-core execution & barrier timing sample.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DualCoreBarrierSample {
    /// Active busy time on core 0 in microseconds.
    pub core0_busy_us: u32,
    /// Active busy time on core 1 in microseconds.
    pub core1_busy_us: u32,
    /// Total frame period in microseconds (`0` maps utilizations to `0`).
    pub frame_period_us: u32,
    /// Aggregate inter-core barrier wait latency on this frame in microseconds.
    pub barrier_wait_us: u32,
    /// Number of inter-core synchronization barriers executed on this frame.
    pub barrier_count: u16,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DualCoreDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuDualCoreBarrierMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DualCoreBarrierSnapshot {
    pub verdict: DualCoreBalanceVerdict,
    pub overloaded_core_idx: Option<u8>,
    pub window_frames: u32,
    pub lifetime_frames: u32,
    pub skewed_frame_count: u32,
    pub lifetime_skewed_frames: u32,
    pub saturated_frame_count: u32,
    pub lifetime_saturated_frames: u32,
    pub barrier_count_overruns: u32,
    pub max_barrier_count_observed: u16,
    pub lifetime_max_barrier_count: u16,
    pub max_core_util_permille: u16,
    pub max_imbalance_permille: u16,
    pub max_barrier_wait_us: u32,
    pub max_barriers_per_frame: u16,
    pub core0_util_permille: DualCoreDistStats,
    pub core1_util_permille: DualCoreDistStats,
    pub imbalance_permille: DualCoreDistStats,
    pub barrier_wait_us: DualCoreDistStats,
}

/// Zero-alloc `#![no_std]` dual-core load-balance & barrier-skew monitor with fixed sliding
/// window `W`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDualCoreBarrierMonitor<const W: usize = DEFAULT_DUAL_CORE_BARRIER_WINDOW> {
    cfg: DualCoreBarrierConfig,
    c0_ring: [u32; W],
    c1_ring: [u32; W],
    imb_ring: [u32; W],
    wait_ring: [u32; W],
    bcount_ring: [u16; W],
    flags_ring: [u8; W],
    head: usize,
    count: usize,
    window_saturated: u32,
    window_skewed: u32,
    window_bcount_over: u32,
    lifetime_frames: u32,
    lifetime_saturated: u32,
    lifetime_skewed: u32,
    lifetime_c0_max: u32,
    lifetime_c1_max: u32,
    lifetime_imb_max: u32,
    lifetime_wait_max: u32,
    lifetime_bcount_max: u16,
}

impl<const W: usize> Default for McuDualCoreBarrierMonitor<W> {
    fn default() -> Self {
        Self::new(DualCoreBarrierConfig::new())
    }
}

impl<const W: usize> McuDualCoreBarrierMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: DualCoreBarrierConfig) -> Self {
        Self {
            cfg: cfg.normalized(),
            c0_ring: [0; W],
            c1_ring: [0; W],
            imb_ring: [0; W],
            wait_ring: [0; W],
            bcount_ring: [0; W],
            flags_ring: [0; W],
            head: 0,
            count: 0,
            window_saturated: 0,
            window_skewed: 0,
            window_bcount_over: 0,
            lifetime_frames: 0,
            lifetime_saturated: 0,
            lifetime_skewed: 0,
            lifetime_c0_max: 0,
            lifetime_c1_max: 0,
            lifetime_imb_max: 0,
            lifetime_wait_max: 0,
            lifetime_bcount_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &DualCoreBarrierConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: DualCoreBarrierConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`DualCoreBarrierSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: DualCoreBarrierSample) -> DualCoreBalanceVerdict {
        self.record(
            sample.core0_busy_us,
            sample.core1_busy_us,
            sample.frame_period_us,
            sample.barrier_wait_us,
            sample.barrier_count,
        )
    }

    /// Ingests one frame's dual-core & barrier timings in `O(1)` time and returns this frame's
    /// instant [`DualCoreBalanceVerdict`].
    pub fn record(
        &mut self,
        core0_busy_us: u32,
        core1_busy_us: u32,
        frame_period_us: u32,
        barrier_wait_us: u32,
        barrier_count: u16,
    ) -> DualCoreBalanceVerdict {
        let c0 = ratio_to_permille(core0_busy_us, frame_period_us);
        let c1 = ratio_to_permille(core1_busy_us, frame_period_us);
        let imb = c0.abs_diff(c1);

        let c0_u32 = c0 as u32;
        let c1_u32 = c1 as u32;
        let imb_u32 = imb as u32;

        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        if c0_u32 > self.lifetime_c0_max {
            self.lifetime_c0_max = c0_u32;
        }
        if c1_u32 > self.lifetime_c1_max {
            self.lifetime_c1_max = c1_u32;
        }
        if imb_u32 > self.lifetime_imb_max {
            self.lifetime_imb_max = imb_u32;
        }
        if barrier_wait_us > self.lifetime_wait_max {
            self.lifetime_wait_max = barrier_wait_us;
        }
        if barrier_count > self.lifetime_bcount_max {
            self.lifetime_bcount_max = barrier_count;
        }

        let saturated =
            c0 > self.cfg.max_core_util_permille || c1 > self.cfg.max_core_util_permille;
        let bcount_over =
            self.cfg.max_barriers_per_frame > 0 && barrier_count > self.cfg.max_barriers_per_frame;
        let skewed = imb > self.cfg.max_imbalance_permille
            || barrier_wait_us > self.cfg.max_barrier_wait_us
            || bcount_over;

        let mut flags = 0u8;
        if saturated {
            flags |= FLAG_SATURATED;
            self.lifetime_saturated = self.lifetime_saturated.saturating_add(1);
        }
        if skewed {
            flags |= FLAG_SKEWED;
            self.lifetime_skewed = self.lifetime_skewed.saturating_add(1);
        }
        if bcount_over {
            flags |= FLAG_BARRIER_COUNT_OVER;
        }

        if W > 0 {
            if self.count == W {
                let evicted = self.flags_ring[self.head];
                if (evicted & FLAG_SATURATED) != 0 {
                    self.window_saturated = self.window_saturated.saturating_sub(1);
                }
                if (evicted & FLAG_SKEWED) != 0 {
                    self.window_skewed = self.window_skewed.saturating_sub(1);
                }
                if (evicted & FLAG_BARRIER_COUNT_OVER) != 0 {
                    self.window_bcount_over = self.window_bcount_over.saturating_sub(1);
                }
            } else {
                self.count += 1;
            }
            self.c0_ring[self.head] = c0_u32;
            self.c1_ring[self.head] = c1_u32;
            self.imb_ring[self.head] = imb_u32;
            self.wait_ring[self.head] = barrier_wait_us;
            self.bcount_ring[self.head] = barrier_count;
            self.flags_ring[self.head] = flags;
            if saturated {
                self.window_saturated = self.window_saturated.saturating_add(1);
            }
            if skewed {
                self.window_skewed = self.window_skewed.saturating_add(1);
            }
            if bcount_over {
                self.window_bcount_over = self.window_bcount_over.saturating_add(1);
            }
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        if saturated {
            DualCoreBalanceVerdict::Saturated
        } else if skewed {
            DualCoreBalanceVerdict::Skewed
        } else {
            DualCoreBalanceVerdict::Balanced
        }
    }

    /// Captures a complete point-in-time snapshot with monotonic sliding-window distributions,
    /// `overloaded_core_idx`, `skewed_frame_count`, and non-latching [`DualCoreBalanceVerdict`].
    pub fn snapshot(&self) -> DualCoreBarrierSnapshot {
        let core0_util_permille =
            compute_dist_stats(&self.c0_ring, self.count, self.lifetime_c0_max);
        let core1_util_permille =
            compute_dist_stats(&self.c1_ring, self.count, self.lifetime_c1_max);
        let imbalance_permille =
            compute_dist_stats(&self.imb_ring, self.count, self.lifetime_imb_max);
        let barrier_wait_us =
            compute_dist_stats(&self.wait_ring, self.count, self.lifetime_wait_max);

        let mut max_barrier_count_observed = 0u16;
        let mut i = 0usize;
        while i < self.count {
            if self.bcount_ring[i] > max_barrier_count_observed {
                max_barrier_count_observed = self.bcount_ring[i];
            }
            i += 1;
        }

        let util_ceil = self.cfg.max_core_util_permille as u32;
        let c0_over = self.count > 0 && core0_util_permille.p99 > util_ceil;
        let c1_over = self.count > 0 && core1_util_permille.p99 > util_ceil;
        let overloaded_core_idx = match (c0_over, c1_over) {
            (true, true) => {
                if core1_util_permille.p99 > core0_util_permille.p99
                    || (core1_util_permille.p99 == core0_util_permille.p99
                        && core1_util_permille.avg > core0_util_permille.avg)
                {
                    Some(1)
                } else {
                    Some(0)
                }
            }
            (true, false) => Some(0),
            (false, true) => Some(1),
            (false, false) => None,
        };

        let verdict = if self.count == 0 {
            DualCoreBalanceVerdict::Balanced
        } else if overloaded_core_idx.is_some() || self.window_saturated > 0 {
            DualCoreBalanceVerdict::Saturated
        } else if self.window_skewed > 0
            || imbalance_permille.p99 > self.cfg.max_imbalance_permille as u32
            || barrier_wait_us.p99 > self.cfg.max_barrier_wait_us
            || self.window_bcount_over > 0
        {
            DualCoreBalanceVerdict::Skewed
        } else {
            DualCoreBalanceVerdict::Balanced
        };

        DualCoreBarrierSnapshot {
            verdict,
            overloaded_core_idx,
            window_frames: self.count as u32,
            lifetime_frames: self.lifetime_frames,
            skewed_frame_count: self.window_skewed,
            lifetime_skewed_frames: self.lifetime_skewed,
            saturated_frame_count: self.window_saturated,
            lifetime_saturated_frames: self.lifetime_saturated,
            barrier_count_overruns: self.window_bcount_over,
            max_barrier_count_observed,
            lifetime_max_barrier_count: self.lifetime_bcount_max,
            max_core_util_permille: self.cfg.max_core_util_permille,
            max_imbalance_permille: self.cfg.max_imbalance_permille,
            max_barrier_wait_us: self.cfg.max_barrier_wait_us,
            max_barriers_per_frame: self.cfg.max_barriers_per_frame,
            core0_util_permille,
            core1_util_permille,
            imbalance_permille,
            barrier_wait_us,
        }
    }
}

/// Serializes [`DualCoreBarrierSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/runtime/dual-core` (strictly omitting `min` keys).
pub fn write_dual_core_balance_json(
    out: &mut [u8],
    snap: &DualCoreBarrierSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/runtime/dual-core\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"overloaded_core_idx\":")?;
    match snap.overloaded_core_idx {
        Some(idx) => w.u32(idx as u32)?,
        None => w.bytes(b"null")?,
    }
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(&mut w, b",\"skewed_frame_count\":", snap.skewed_frame_count)?;
    json_u32(
        &mut w,
        b",\"lifetime_skewed_frames\":",
        snap.lifetime_skewed_frames,
    )?;
    json_u32(
        &mut w,
        b",\"saturated_frame_count\":",
        snap.saturated_frame_count,
    )?;
    json_u32(
        &mut w,
        b",\"barrier_count_overruns\":",
        snap.barrier_count_overruns,
    )?;
    json_u32(
        &mut w,
        b",\"max_barrier_count_observed\":",
        snap.max_barrier_count_observed as u32,
    )?;
    json_u32(
        &mut w,
        b",\"lifetime_max_barrier_count\":",
        snap.lifetime_max_barrier_count as u32,
    )?;
    json_u32(
        &mut w,
        b",\"max_core_util_permille\":",
        snap.max_core_util_permille as u32,
    )?;
    json_u32(
        &mut w,
        b",\"max_imbalance_permille\":",
        snap.max_imbalance_permille as u32,
    )?;
    json_u32(
        &mut w,
        b",\"max_barrier_wait_us\":",
        snap.max_barrier_wait_us,
    )?;
    json_u32(
        &mut w,
        b",\"max_barriers_per_frame\":",
        snap.max_barriers_per_frame as u32,
    )?;
    w.bytes(b",\"core0_util_permille\":")?;
    write_dist_stats_json(&mut w, &snap.core0_util_permille)?;
    w.bytes(b",\"core1_util_permille\":")?;
    write_dist_stats_json(&mut w, &snap.core1_util_permille)?;
    w.bytes(b",\"imbalance_permille\":")?;
    write_dist_stats_json(&mut w, &snap.imbalance_permille)?;
    w.bytes(b",\"barrier_wait_us\":")?;
    write_dist_stats_json(&mut w, &snap.barrier_wait_us)?;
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
    stats: &DualCoreDistStats,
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
) -> DualCoreDistStats {
    if count == 0 || W == 0 {
        return DualCoreDistStats {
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

    DualCoreDistStats {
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
