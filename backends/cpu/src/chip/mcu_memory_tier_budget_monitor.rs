//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! internal IRAM/DRAM vs external-RAM tier & steady-state heap-drift monitor
//! ([`McuMemoryTierBudgetMonitor`]).
//!
//! Ingests per-window `(internal_sram_used_bytes, hot_iram_text_bytes, ext_ram_used_bytes,
//! steady_heap_delta_bytes, hot_buffer_ext_spills)` samples in `O(1)` time into fixed-capacity
//! sliding windows of depth `W`, tracks exact monotonic `AVG / P50 / P90 / P99 / MAX` +
//! `lifetime_max` (strictly omitting `min`) for `internal_sram_used_bytes` and
//! `abs_steady_heap_delta_bytes`, computes `internal_util_permille`, `ext_util_permille`, and
//! `hot_iram_shortfall`, classifies non-latching [`MemoryTierVerdict`]
//! (`InternalOptimal | ExtRamSpill | HeapDrift`), and exports compact `/v1/platform/memory-tiers`
//! JSON via [`write_memory_tier_budget_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth in telemetry windows (`64`).
pub const DEFAULT_MEMORY_TIER_WINDOW: usize = 64;
/// Default total internal SRAM capacity in bytes (`768 KiB`).
pub const DEFAULT_INTERNAL_SRAM_TOTAL_BYTES: u32 = 768 * 1024;
/// Default maximum tolerated internal SRAM usage in bytes (`640 KiB`).
pub const DEFAULT_MAX_INTERNAL_SRAM_USED_BYTES: u32 = 640 * 1024;
/// Default expected hot code footprint pinned in internal instruction RAM (`16 KiB`).
pub const DEFAULT_EXPECTED_HOT_IRAM_TEXT_BYTES: u32 = 16 * 1024;
/// Default total external RAM capacity in bytes (`32 MiB`).
pub const DEFAULT_EXT_RAM_TOTAL_BYTES: u32 = 32 * 1024 * 1024;
/// Default maximum tolerated external RAM usage in bytes (`24 MiB`).
pub const DEFAULT_MAX_EXT_RAM_USED_BYTES: u32 = 24 * 1024 * 1024;
/// Default maximum tolerated absolute steady-state heap delta per window (`0` bytes).
pub const DEFAULT_MAX_STEADY_HEAP_DELTA_BYTES: u32 = 0;
/// Default maximum tolerated hot-buffer spills into external RAM per sliding window (`0`).
pub const DEFAULT_MAX_HOT_BUFFER_EXT_SPILLS: u32 = 0;

const FLAG_DRIFT: u8 = 1 << 0;
const FLAG_SPILL_OR_TIER: u8 = 1 << 1;

/// Non-latching internal-SRAM vs external-RAM tier & steady-state heap-drift verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MemoryTierVerdict {
    /// Hot code pinned in internal RAM, zero excess spills, both RAM tiers in budget, zero drift.
    #[default]
    InternalOptimal = 0,
    /// Hot buffers spilled to external RAM, IRAM hot-text shortfall, or RAM tier ceiling exceeded.
    ExtRamSpill = 1,
    /// Steady-state heap delta exceeded `max_steady_heap_delta_bytes` inside the sliding window.
    HeapDrift = 2,
}

impl MemoryTierVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InternalOptimal => "internal_optimal",
            Self::ExtRamSpill => "ext_ram_spill",
            Self::HeapDrift => "heap_drift",
        }
    }
}

/// Configuration for [`McuMemoryTierBudgetMonitor`] (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryTierBudgetConfig {
    /// Total internal SRAM capacity in bytes (`>= 1`).
    pub internal_sram_total_bytes: u32,
    /// Maximum tolerated internal SRAM usage in bytes.
    pub max_internal_sram_used_bytes: u32,
    /// Expected hot code bytes pinned in internal instruction RAM.
    pub expected_hot_iram_text_bytes: u32,
    /// Total external RAM capacity in bytes (`>= 1`).
    pub ext_ram_total_bytes: u32,
    /// Maximum tolerated external RAM usage in bytes.
    pub max_ext_ram_used_bytes: u32,
    /// Maximum tolerated `|steady_heap_delta_bytes|` per window (`0` = strict zero-drift).
    pub max_steady_heap_delta_bytes: u32,
    /// Maximum tolerated hot-buffer external-RAM spills across the sliding window (`0` = strict).
    pub max_hot_buffer_ext_spills: u32,
}

impl Default for MemoryTierBudgetConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryTierBudgetConfig {
    /// Default 768 KiB internal / 32 MiB external zero-drift, zero-spill configuration.
    pub const fn new() -> Self {
        Self {
            internal_sram_total_bytes: DEFAULT_INTERNAL_SRAM_TOTAL_BYTES,
            max_internal_sram_used_bytes: DEFAULT_MAX_INTERNAL_SRAM_USED_BYTES,
            expected_hot_iram_text_bytes: DEFAULT_EXPECTED_HOT_IRAM_TEXT_BYTES,
            ext_ram_total_bytes: DEFAULT_EXT_RAM_TOTAL_BYTES,
            max_ext_ram_used_bytes: DEFAULT_MAX_EXT_RAM_USED_BYTES,
            max_steady_heap_delta_bytes: DEFAULT_MAX_STEADY_HEAP_DELTA_BYTES,
            max_hot_buffer_ext_spills: DEFAULT_MAX_HOT_BUFFER_EXT_SPILLS,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.internal_sram_total_bytes == 0 {
            self.internal_sram_total_bytes = 1;
        }
        if self.ext_ram_total_bytes == 0 {
            self.ext_ram_total_bytes = 1;
        }
        self
    }
}

/// One memory-tier & steady-state heap observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryTierSample {
    /// Bytes currently used in internal SRAM (IRAM + DRAM).
    pub internal_sram_used_bytes: u32,
    /// Bytes of hot code currently resident in internal instruction RAM.
    pub hot_iram_text_bytes: u32,
    /// Bytes currently used in external RAM.
    pub ext_ram_used_bytes: u32,
    /// Signed steady-state heap delta over the measurement window in bytes.
    pub steady_heap_delta_bytes: i32,
    /// Count of hot buffers that spilled out of internal SRAM into external RAM.
    pub hot_buffer_ext_spills: u16,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryTierDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Complete point-in-time snapshot of [`McuMemoryTierBudgetMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryTierBudgetSnapshot {
    pub verdict: MemoryTierVerdict,
    pub internal_sram_total_bytes: u32,
    pub max_internal_sram_used_bytes: u32,
    pub expected_hot_iram_text_bytes: u32,
    pub actual_hot_iram_text_bytes: u32,
    pub hot_iram_shortfall: bool,
    pub ext_ram_total_bytes: u32,
    pub max_ext_ram_used_bytes: u32,
    pub latest_ext_ram_used_bytes: u32,
    pub internal_util_permille: u16,
    pub ext_util_permille: u16,
    pub window_net_heap_delta_bytes: i32,
    pub lifetime_net_heap_delta_bytes: i32,
    pub window_samples: u32,
    pub lifetime_samples: u32,
    pub window_ext_spills: u32,
    pub lifetime_ext_spills: u32,
    pub window_drift_samples: u32,
    pub lifetime_drift_samples: u32,
    pub max_steady_heap_delta_bytes: u32,
    pub max_hot_buffer_ext_spills: u32,
    pub internal_sram_used_bytes: MemoryTierDistStats,
    pub abs_steady_heap_delta_bytes: MemoryTierDistStats,
}

/// Zero-alloc `#![no_std]` internal-SRAM vs external-RAM tier & steady-state heap-drift monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMemoryTierBudgetMonitor<const W: usize = DEFAULT_MEMORY_TIER_WINDOW> {
    cfg: MemoryTierBudgetConfig,
    actual_hot_iram_text_bytes: u32,
    latest_ext_ram_used_bytes: u32,
    sram_ring: [u32; W],
    ext_ring: [u32; W],
    abs_delta_ring: [u32; W],
    signed_delta_ring: [i32; W],
    spill_ring: [u16; W],
    flags_ring: [u8; W],
    head: usize,
    count: usize,
    window_ext_spills: u32,
    window_drift_samples: u32,
    window_spill_or_tier_samples: u32,
    lifetime_samples: u32,
    lifetime_ext_spills: u32,
    lifetime_drift_samples: u32,
    lifetime_net_heap_delta: i32,
    lifetime_sram_max: u32,
    lifetime_abs_delta_max: u32,
}

impl<const W: usize> Default for McuMemoryTierBudgetMonitor<W> {
    fn default() -> Self {
        Self::new(MemoryTierBudgetConfig::new())
    }
}

impl<const W: usize> McuMemoryTierBudgetMonitor<W> {
    /// Creates an empty monitor with normalized `cfg`.
    pub const fn new(cfg: MemoryTierBudgetConfig) -> Self {
        let cfg = cfg.normalized();
        Self {
            cfg,
            actual_hot_iram_text_bytes: cfg.expected_hot_iram_text_bytes,
            latest_ext_ram_used_bytes: 0,
            sram_ring: [0; W],
            ext_ring: [0; W],
            abs_delta_ring: [0; W],
            signed_delta_ring: [0; W],
            spill_ring: [0; W],
            flags_ring: [0; W],
            head: 0,
            count: 0,
            window_ext_spills: 0,
            window_drift_samples: 0,
            window_spill_or_tier_samples: 0,
            lifetime_samples: 0,
            lifetime_ext_spills: 0,
            lifetime_drift_samples: 0,
            lifetime_net_heap_delta: 0,
            lifetime_sram_max: 0,
            lifetime_abs_delta_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &MemoryTierBudgetConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: MemoryTierBudgetConfig) {
        self.cfg = cfg.normalized();
    }

    /// Resets sliding windows and lifetime counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`MemoryTierSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: MemoryTierSample) -> MemoryTierVerdict {
        self.record(
            sample.internal_sram_used_bytes,
            sample.hot_iram_text_bytes,
            sample.ext_ram_used_bytes,
            sample.steady_heap_delta_bytes,
            sample.hot_buffer_ext_spills,
        )
    }

    /// Ingests one memory-tier & heap-delta window sample in `O(1)` time and returns this
    /// sample's instant [`MemoryTierVerdict`].
    pub fn record(
        &mut self,
        internal_sram_used_bytes: u32,
        hot_iram_text_bytes: u32,
        ext_ram_used_bytes: u32,
        steady_heap_delta_bytes: i32,
        hot_buffer_ext_spills: u16,
    ) -> MemoryTierVerdict {
        let abs_delta = steady_heap_delta_bytes.unsigned_abs();
        self.actual_hot_iram_text_bytes = hot_iram_text_bytes;
        self.latest_ext_ram_used_bytes = ext_ram_used_bytes;
        self.lifetime_samples = self.lifetime_samples.saturating_add(1);
        self.lifetime_ext_spills = self
            .lifetime_ext_spills
            .saturating_add(hot_buffer_ext_spills as u32);
        self.lifetime_net_heap_delta = self
            .lifetime_net_heap_delta
            .saturating_add(steady_heap_delta_bytes);
        if internal_sram_used_bytes > self.lifetime_sram_max {
            self.lifetime_sram_max = internal_sram_used_bytes;
        }
        if abs_delta > self.lifetime_abs_delta_max {
            self.lifetime_abs_delta_max = abs_delta;
        }

        let drift = abs_delta > self.cfg.max_steady_heap_delta_bytes;
        let iram_shortfall = hot_iram_text_bytes < self.cfg.expected_hot_iram_text_bytes;
        let tier_over = (self.cfg.max_internal_sram_used_bytes > 0
            && internal_sram_used_bytes > self.cfg.max_internal_sram_used_bytes)
            || (self.cfg.max_ext_ram_used_bytes > 0
                && ext_ram_used_bytes > self.cfg.max_ext_ram_used_bytes);
        let spill_or_tier = iram_shortfall || tier_over;

        let mut flags = 0u8;
        if drift {
            flags |= FLAG_DRIFT;
            self.lifetime_drift_samples = self.lifetime_drift_samples.saturating_add(1);
        }
        if spill_or_tier {
            flags |= FLAG_SPILL_OR_TIER;
        }

        if W > 0 {
            if self.count == W {
                self.window_ext_spills = self
                    .window_ext_spills
                    .saturating_sub(self.spill_ring[self.head] as u32);
                let evicted = self.flags_ring[self.head];
                if (evicted & FLAG_DRIFT) != 0 {
                    self.window_drift_samples = self.window_drift_samples.saturating_sub(1);
                }
                if (evicted & FLAG_SPILL_OR_TIER) != 0 {
                    self.window_spill_or_tier_samples =
                        self.window_spill_or_tier_samples.saturating_sub(1);
                }
            } else {
                self.count += 1;
            }
            self.sram_ring[self.head] = internal_sram_used_bytes;
            self.ext_ring[self.head] = ext_ram_used_bytes;
            self.abs_delta_ring[self.head] = abs_delta;
            self.signed_delta_ring[self.head] = steady_heap_delta_bytes;
            self.spill_ring[self.head] = hot_buffer_ext_spills;
            self.flags_ring[self.head] = flags;
            self.window_ext_spills = self
                .window_ext_spills
                .saturating_add(hot_buffer_ext_spills as u32);
            if drift {
                self.window_drift_samples = self.window_drift_samples.saturating_add(1);
            }
            if spill_or_tier {
                self.window_spill_or_tier_samples =
                    self.window_spill_or_tier_samples.saturating_add(1);
            }
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        if drift {
            MemoryTierVerdict::HeapDrift
        } else if spill_or_tier
            || (hot_buffer_ext_spills as u32) > self.cfg.max_hot_buffer_ext_spills
        {
            MemoryTierVerdict::ExtRamSpill
        } else {
            MemoryTierVerdict::InternalOptimal
        }
    }

    /// Captures a complete point-in-time snapshot with monotonic sliding-window stats, RAM tier
    /// utilization permilles, `hot_iram_shortfall`, and non-latching [`MemoryTierVerdict`].
    pub fn snapshot(&self) -> MemoryTierBudgetSnapshot {
        let internal_sram_used_bytes =
            compute_dist_stats(&self.sram_ring, self.count, self.lifetime_sram_max);
        let abs_steady_heap_delta_bytes = compute_dist_stats(
            &self.abs_delta_ring,
            self.count,
            self.lifetime_abs_delta_max,
        );

        let mut window_ext_max = 0u32;
        let mut window_net_heap_delta = 0i32;
        let mut i = 0usize;
        while i < self.count {
            if self.ext_ring[i] > window_ext_max {
                window_ext_max = self.ext_ring[i];
            }
            window_net_heap_delta = window_net_heap_delta.saturating_add(self.signed_delta_ring[i]);
            i += 1;
        }

        let internal_util_permille = ratio_to_permille(
            internal_sram_used_bytes.p99,
            self.cfg.internal_sram_total_bytes,
        );
        let ext_util_permille = ratio_to_permille(window_ext_max, self.cfg.ext_ram_total_bytes);
        let hot_iram_shortfall = self.count > 0
            && self.actual_hot_iram_text_bytes < self.cfg.expected_hot_iram_text_bytes;

        let verdict = if self.count == 0 {
            MemoryTierVerdict::InternalOptimal
        } else if self.window_drift_samples > 0
            || abs_steady_heap_delta_bytes.p99 > self.cfg.max_steady_heap_delta_bytes
        {
            MemoryTierVerdict::HeapDrift
        } else if self.window_ext_spills > self.cfg.max_hot_buffer_ext_spills
            || self.window_spill_or_tier_samples > 0
            || hot_iram_shortfall
            || (self.cfg.max_internal_sram_used_bytes > 0
                && internal_sram_used_bytes.p99 > self.cfg.max_internal_sram_used_bytes)
            || (self.cfg.max_ext_ram_used_bytes > 0
                && window_ext_max > self.cfg.max_ext_ram_used_bytes)
        {
            MemoryTierVerdict::ExtRamSpill
        } else {
            MemoryTierVerdict::InternalOptimal
        };

        MemoryTierBudgetSnapshot {
            verdict,
            internal_sram_total_bytes: self.cfg.internal_sram_total_bytes,
            max_internal_sram_used_bytes: self.cfg.max_internal_sram_used_bytes,
            expected_hot_iram_text_bytes: self.cfg.expected_hot_iram_text_bytes,
            actual_hot_iram_text_bytes: self.actual_hot_iram_text_bytes,
            hot_iram_shortfall,
            ext_ram_total_bytes: self.cfg.ext_ram_total_bytes,
            max_ext_ram_used_bytes: self.cfg.max_ext_ram_used_bytes,
            latest_ext_ram_used_bytes: self.latest_ext_ram_used_bytes,
            internal_util_permille,
            ext_util_permille,
            window_net_heap_delta_bytes: window_net_heap_delta,
            lifetime_net_heap_delta_bytes: self.lifetime_net_heap_delta,
            window_samples: self.count as u32,
            lifetime_samples: self.lifetime_samples,
            window_ext_spills: self.window_ext_spills,
            lifetime_ext_spills: self.lifetime_ext_spills,
            window_drift_samples: self.window_drift_samples,
            lifetime_drift_samples: self.lifetime_drift_samples,
            max_steady_heap_delta_bytes: self.cfg.max_steady_heap_delta_bytes,
            max_hot_buffer_ext_spills: self.cfg.max_hot_buffer_ext_spills,
            internal_sram_used_bytes,
            abs_steady_heap_delta_bytes,
        }
    }
}

/// Serializes [`MemoryTierBudgetSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/platform/memory-tiers` (strictly omitting `min` keys).
pub fn write_memory_tier_budget_json(
    out: &mut [u8],
    snap: &MemoryTierBudgetSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/platform/memory-tiers\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(
        &mut w,
        b",\"internal_sram_total_bytes\":",
        snap.internal_sram_total_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"max_internal_sram_used_bytes\":",
        snap.max_internal_sram_used_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"expected_hot_iram_text_bytes\":",
        snap.expected_hot_iram_text_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"actual_hot_iram_text_bytes\":",
        snap.actual_hot_iram_text_bytes,
    )?;
    w.bytes(b",\"hot_iram_shortfall\":")?;
    w.bool_lit(snap.hot_iram_shortfall)?;
    json_u32(
        &mut w,
        b",\"ext_ram_total_bytes\":",
        snap.ext_ram_total_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"max_ext_ram_used_bytes\":",
        snap.max_ext_ram_used_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"latest_ext_ram_used_bytes\":",
        snap.latest_ext_ram_used_bytes,
    )?;
    json_u32(
        &mut w,
        b",\"internal_util_permille\":",
        snap.internal_util_permille as u32,
    )?;
    json_u32(
        &mut w,
        b",\"ext_util_permille\":",
        snap.ext_util_permille as u32,
    )?;
    json_i32(
        &mut w,
        b",\"window_net_heap_delta_bytes\":",
        snap.window_net_heap_delta_bytes,
    )?;
    json_i32(
        &mut w,
        b",\"lifetime_net_heap_delta_bytes\":",
        snap.lifetime_net_heap_delta_bytes,
    )?;
    json_u32(&mut w, b",\"window_samples\":", snap.window_samples)?;
    json_u32(&mut w, b",\"lifetime_samples\":", snap.lifetime_samples)?;
    json_u32(&mut w, b",\"window_ext_spills\":", snap.window_ext_spills)?;
    json_u32(
        &mut w,
        b",\"lifetime_ext_spills\":",
        snap.lifetime_ext_spills,
    )?;
    json_u32(
        &mut w,
        b",\"window_drift_samples\":",
        snap.window_drift_samples,
    )?;
    json_u32(
        &mut w,
        b",\"lifetime_drift_samples\":",
        snap.lifetime_drift_samples,
    )?;
    w.bytes(b",\"internal_sram_used_bytes\":")?;
    write_dist_stats_json(&mut w, &snap.internal_sram_used_bytes)?;
    w.bytes(b",\"abs_steady_heap_delta_bytes\":")?;
    write_dist_stats_json(&mut w, &snap.abs_steady_heap_delta_bytes)?;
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

fn write_dist_stats_json(
    w: &mut ByteWriter<'_>,
    stats: &MemoryTierDistStats,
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
) -> MemoryTierDistStats {
    if count == 0 || W == 0 {
        return MemoryTierDistStats {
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

    MemoryTierDistStats {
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
