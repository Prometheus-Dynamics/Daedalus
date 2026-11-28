//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! MCU memory headroom, fragmentation, stack watermark, and OOM monitor
//! ([`McuMemoryHeadroomMonitor`]).
//!
//! Tracks internal SRAM, optional external PSRAM (`0` bytes on 0-PSRAM chips), and per-core
//! stack watermarks (up to 2 cores) over double-buffered rolling windows: computes rolling
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for SRAM used KiB,
//! PSRAM used KiB, and stack peak bytes via [`RollingLogLinearHist`], pure-32-bit utilization &
//! heap fragmentation permille, OOM event counts, non-latching [`MemoryHealth`] classification
//! (`Nominal | Tight | Critical | Exhausted`), and zero-`core::fmt` JSON export via
//! [`write_memory_headroom_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Maximum number of tracked CPU cores for stack watermark accounting (`2`).
pub const MAX_MEMORY_CORES: usize = 2;
/// Default log-linear histogram octave count (`16`, covering `0..262_143` units at `base_shift=0`).
pub const DEFAULT_MEM_HEADROOM_OCTAVES: usize = 16;
/// Default rolling window length in samples (`120`).
pub const DEFAULT_MEM_HEADROOM_WINDOW: u32 = 120;
/// Default SRAM utilization permille for [`MemoryHealth::Tight`] (`75.0%`).
pub const DEFAULT_SRAM_TIGHT_PERMILLE: u16 = 750;
/// Default SRAM utilization permille for [`MemoryHealth::Critical`] (`90.0%`).
pub const DEFAULT_SRAM_CRITICAL_PERMILLE: u16 = 900;
/// Default SRAM utilization permille for [`MemoryHealth::Exhausted`] (`98.0%`).
pub const DEFAULT_SRAM_EXHAUSTED_PERMILLE: u16 = 980;
/// Default PSRAM utilization permille for [`MemoryHealth::Tight`] (`75.0%`).
pub const DEFAULT_PSRAM_TIGHT_PERMILLE: u16 = 750;
/// Default PSRAM utilization permille for [`MemoryHealth::Critical`] (`90.0%`).
pub const DEFAULT_PSRAM_CRITICAL_PERMILLE: u16 = 900;
/// Default PSRAM utilization permille for [`MemoryHealth::Exhausted`] (`98.0%`).
pub const DEFAULT_PSRAM_EXHAUSTED_PERMILLE: u16 = 980;
/// Default stack watermark permille for [`MemoryHealth::Tight`] (`70.0%`).
pub const DEFAULT_STACK_TIGHT_PERMILLE: u16 = 700;
/// Default stack watermark permille for [`MemoryHealth::Critical`] (`85.0%`).
pub const DEFAULT_STACK_CRITICAL_PERMILLE: u16 = 850;
/// Default stack watermark permille for [`MemoryHealth::Exhausted`] (`95.0%`).
pub const DEFAULT_STACK_EXHAUSTED_PERMILLE: u16 = 950;
/// Default rolling OOM event count triggering [`MemoryHealth::Exhausted`] (`1`).
pub const DEFAULT_EXHAUSTED_OOM_EVENTS: u32 = 1;

/// Overall MCU memory headroom health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MemoryHealth {
    #[default]
    Nominal = 0,
    Tight = 1,
    Critical = 2,
    Exhausted = 3,
}

impl MemoryHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Tight => "tight",
            Self::Critical => "critical",
            Self::Exhausted => "exhausted",
        }
    }
}

/// Configuration thresholds for [`McuMemoryHeadroomMonitor`] (`0` disables any threshold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryHeadroomConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub sram_tight_permille: u16,
    pub sram_critical_permille: u16,
    pub sram_exhausted_permille: u16,
    pub psram_tight_permille: u16,
    pub psram_critical_permille: u16,
    pub psram_exhausted_permille: u16,
    pub stack_tight_permille: u16,
    pub stack_critical_permille: u16,
    pub stack_exhausted_permille: u16,
    pub exhausted_oom_events: u32,
}

impl Default for MemoryHeadroomConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryHeadroomConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_MEM_HEADROOM_WINDOW,
            base_shift: 0,
            sram_tight_permille: DEFAULT_SRAM_TIGHT_PERMILLE,
            sram_critical_permille: DEFAULT_SRAM_CRITICAL_PERMILLE,
            sram_exhausted_permille: DEFAULT_SRAM_EXHAUSTED_PERMILLE,
            psram_tight_permille: DEFAULT_PSRAM_TIGHT_PERMILLE,
            psram_critical_permille: DEFAULT_PSRAM_CRITICAL_PERMILLE,
            psram_exhausted_permille: DEFAULT_PSRAM_EXHAUSTED_PERMILLE,
            stack_tight_permille: DEFAULT_STACK_TIGHT_PERMILLE,
            stack_critical_permille: DEFAULT_STACK_CRITICAL_PERMILLE,
            stack_exhausted_permille: DEFAULT_STACK_EXHAUSTED_PERMILLE,
            exhausted_oom_events: DEFAULT_EXHAUSTED_OOM_EVENTS,
        }
    }
}

/// Stack total and high-water used bytes for one CPU core (`total_bytes = 0` when unused).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreStackSample {
    pub total_bytes: u32,
    pub used_bytes: u32,
}

impl CoreStackSample {
    pub const EMPTY: Self = Self {
        total_bytes: 0,
        used_bytes: 0,
    };

    #[inline]
    pub const fn util_permille(&self) -> u16 {
        permille_u32(self.used_bytes, self.total_bytes)
    }
}

/// One memory headroom observation fed into [`McuMemoryHeadroomMonitor::record_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryHeadroomSample {
    pub sram_total_bytes: u32,
    pub sram_used_bytes: u32,
    pub sram_largest_free_bytes: u32,
    pub psram_total_bytes: u32,
    pub psram_used_bytes: u32,
    pub psram_largest_free_bytes: u32,
    pub cores: [CoreStackSample; MAX_MEMORY_CORES],
    pub oom_events_delta: u32,
}

/// Outcome returned by [`McuMemoryHeadroomMonitor::record_sample`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryHeadroomOutcome {
    pub health: MemoryHealth,
    pub sram_util_permille: u16,
    pub psram_util_permille: u16,
    pub stack_util_permille: u16,
    pub sram_frag_permille: u16,
    pub psram_frag_permille: u16,
    pub window_closed: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`). Units are KiB for SRAM/PSRAM and bytes for stack peak.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryUsageStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl MemoryUsageStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: 0,
        p50: 0,
        p90: 0,
        p99: 0,
        max: 0,
        lifetime_max: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg: cur.avg_us(),
            p50: cur.p50_us(),
            p90: cur.p90_us(),
            p99: cur.p99_us(),
            max: cur.max_us(),
            lifetime_max: hist.lifetime_max_us(),
        }
    }
}

/// Point-in-time snapshot of one heap region (internal SRAM or external PSRAM).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeapRegionSnapshot {
    pub total_bytes: u32,
    pub used_bytes: u32,
    pub free_bytes: u32,
    pub largest_free_bytes: u32,
    pub util_permille: u16,
    pub window_max_util_permille: u16,
    pub frag_permille: u16,
    pub window_max_frag_permille: u16,
    pub used_kb: MemoryUsageStats,
}

/// Point-in-time snapshot of one CPU core's stack watermark.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreStackSnapshot {
    pub total_bytes: u32,
    pub used_bytes: u32,
    pub util_permille: u16,
    pub lifetime_peak_bytes: u32,
}

/// Complete point-in-time snapshot of [`McuMemoryHeadroomMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryHeadroomSnapshot {
    pub health: MemoryHealth,
    pub samples: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub oom_events: u32,
    pub lifetime_oom_events: u32,
    pub sram: HeapRegionSnapshot,
    pub psram: HeapRegionSnapshot,
    pub stack_util_permille: u16,
    pub stack_window_max_util_permille: u16,
    pub cores: [CoreStackSnapshot; MAX_MEMORY_CORES],
    pub stack_peak_bytes: MemoryUsageStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WindowPeaks {
    sram_max_util_permille: u16,
    psram_max_util_permille: u16,
    stack_max_util_permille: u16,
    sram_max_frag_permille: u16,
    psram_max_frag_permille: u16,
    oom_events: u32,
}

impl WindowPeaks {
    const EMPTY: Self = Self {
        sram_max_util_permille: 0,
        psram_max_util_permille: 0,
        stack_max_util_permille: 0,
        sram_max_frag_permille: 0,
        psram_max_frag_permille: 0,
        oom_events: 0,
    };
}

/// Zero-alloc `#![no_std]` MCU internal SRAM, external PSRAM, and dual-core stack headroom
/// monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuMemoryHeadroomMonitor<const OCTAVES: usize = DEFAULT_MEM_HEADROOM_OCTAVES> {
    cfg: MemoryHeadroomConfig,
    samples: u32,
    last: MemoryHeadroomSample,
    core_lifetime_peaks: [u32; MAX_MEMORY_CORES],
    lifetime_oom_events: u32,
    active_peaks: WindowPeaks,
    published_peaks: WindowPeaks,
    sram_used_kb_hist: RollingLogLinearHist<OCTAVES>,
    psram_used_kb_hist: RollingLogLinearHist<OCTAVES>,
    stack_peak_bytes_hist: RollingLogLinearHist<OCTAVES>,
}

impl<const OCTAVES: usize> Default for McuMemoryHeadroomMonitor<OCTAVES> {
    fn default() -> Self {
        Self::new(MemoryHeadroomConfig::default())
    }
}

impl<const OCTAVES: usize> McuMemoryHeadroomMonitor<OCTAVES> {
    /// Creates an empty headroom monitor with `cfg`.
    pub const fn new(cfg: MemoryHeadroomConfig) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            samples: 0,
            last: MemoryHeadroomSample {
                sram_total_bytes: 0,
                sram_used_bytes: 0,
                sram_largest_free_bytes: 0,
                psram_total_bytes: 0,
                psram_used_bytes: 0,
                psram_largest_free_bytes: 0,
                cores: [CoreStackSample::EMPTY; MAX_MEMORY_CORES],
                oom_events_delta: 0,
            },
            core_lifetime_peaks: [0; MAX_MEMORY_CORES],
            lifetime_oom_events: 0,
            active_peaks: WindowPeaks::EMPTY,
            published_peaks: WindowPeaks::EMPTY,
            sram_used_kb_hist: hist,
            psram_used_kb_hist: hist,
            stack_peak_bytes_hist: hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &MemoryHeadroomConfig {
        &self.cfg
    }

    /// Replaces configuration thresholds and updates rolling window length across all histograms.
    pub fn set_config(&mut self, cfg: MemoryHeadroomConfig) {
        self.cfg = cfg;
        self.sram_used_kb_hist
            .set_window_samples(cfg.window_samples);
        self.psram_used_kb_hist
            .set_window_samples(cfg.window_samples);
        self.stack_peak_bytes_hist
            .set_window_samples(cfg.window_samples);
    }

    /// Records one memory observation (`O(1)`, zero heap, zero float, zero `div64`).
    ///
    /// SRAM and PSRAM usage are recorded into rolling histograms in KiB (`used_bytes >> 10`);
    /// stack peak is recorded in exact bytes (`max(core0.used_bytes, core1.used_bytes)`).
    pub fn record_sample(&mut self, sample: MemoryHeadroomSample) -> MemoryHeadroomOutcome {
        self.samples = self.samples.saturating_add(1);
        self.last = sample;

        let sram_util = permille_u32(sample.sram_used_bytes, sample.sram_total_bytes);
        let psram_util = permille_u32(sample.psram_used_bytes, sample.psram_total_bytes);
        let sram_frag = heap_frag_permille(
            sample.sram_total_bytes,
            sample.sram_used_bytes,
            sample.sram_largest_free_bytes,
        );
        let psram_frag = heap_frag_permille(
            sample.psram_total_bytes,
            sample.psram_used_bytes,
            sample.psram_largest_free_bytes,
        );

        let mut stack_util = 0u16;
        let mut stack_peak_bytes = 0u32;
        for (core, lt_peak) in sample.cores.iter().zip(self.core_lifetime_peaks.iter_mut()) {
            let u = core.util_permille();
            if u > stack_util {
                stack_util = u;
            }
            if core.used_bytes > stack_peak_bytes {
                stack_peak_bytes = core.used_bytes;
            }
            if core.used_bytes > *lt_peak {
                *lt_peak = core.used_bytes;
            }
        }

        if sram_util > self.active_peaks.sram_max_util_permille {
            self.active_peaks.sram_max_util_permille = sram_util;
        }
        if psram_util > self.active_peaks.psram_max_util_permille {
            self.active_peaks.psram_max_util_permille = psram_util;
        }
        if stack_util > self.active_peaks.stack_max_util_permille {
            self.active_peaks.stack_max_util_permille = stack_util;
        }
        if sram_frag > self.active_peaks.sram_max_frag_permille {
            self.active_peaks.sram_max_frag_permille = sram_frag;
        }
        if psram_frag > self.active_peaks.psram_max_frag_permille {
            self.active_peaks.psram_max_frag_permille = psram_frag;
        }
        if sample.oom_events_delta > 0 {
            self.active_peaks.oom_events = self
                .active_peaks
                .oom_events
                .saturating_add(sample.oom_events_delta);
            self.lifetime_oom_events = self
                .lifetime_oom_events
                .saturating_add(sample.oom_events_delta);
        }

        let psram_kb = if sample.psram_total_bytes > 0 {
            sample.psram_used_bytes >> 10
        } else {
            0
        };
        let _ = self.psram_used_kb_hist.record(psram_kb);
        let _ = self.stack_peak_bytes_hist.record(stack_peak_bytes);
        let window_closed = self.sram_used_kb_hist.record(sample.sram_used_bytes >> 10);

        if window_closed {
            if self.psram_used_kb_hist.active_count() > 0 {
                let _ = self.psram_used_kb_hist.flush();
            }
            if self.stack_peak_bytes_hist.active_count() > 0 {
                let _ = self.stack_peak_bytes_hist.flush();
            }
            self.published_peaks = self.active_peaks;
            self.active_peaks = WindowPeaks::EMPTY;
        }

        MemoryHeadroomOutcome {
            health: self.health(),
            sram_util_permille: sram_util,
            psram_util_permille: psram_util,
            stack_util_permille: stack_util,
            sram_frag_permille: sram_frag,
            psram_frag_permille: psram_frag,
            window_closed,
        }
    }

    /// Records a standalone out-of-memory allocation failure event.
    #[inline]
    pub fn record_oom(&mut self) {
        self.active_peaks.oom_events = self.active_peaks.oom_events.saturating_add(1);
        self.lifetime_oom_events = self.lifetime_oom_events.saturating_add(1);
    }

    /// Promotes the in-progress active window to `published` early if non-empty.
    pub fn flush_window(&mut self) -> bool {
        if !self.sram_used_kb_hist.flush() {
            return false;
        }
        let _ = self.psram_used_kb_hist.flush();
        let _ = self.stack_peak_bytes_hist.flush();
        self.published_peaks = self.active_peaks;
        self.active_peaks = WindowPeaks::EMPTY;
        true
    }

    /// Clears all runtime observations, peaks, OOM counts, and histograms while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    const fn current_peaks(&self) -> &WindowPeaks {
        if self.sram_used_kb_hist.has_published() {
            &self.published_peaks
        } else {
            &self.active_peaks
        }
    }

    /// Rolling window OOM event count (`published` once a window closes, else `active`).
    #[inline]
    pub const fn oom_events(&self) -> u32 {
        self.current_peaks().oom_events
    }

    #[inline]
    pub const fn lifetime_oom_events(&self) -> u32 {
        self.lifetime_oom_events
    }

    #[inline]
    pub fn sram_used_kb_stats(&self) -> MemoryUsageStats {
        MemoryUsageStats::from_rolling(&self.sram_used_kb_hist)
    }

    #[inline]
    pub fn psram_used_kb_stats(&self) -> MemoryUsageStats {
        MemoryUsageStats::from_rolling(&self.psram_used_kb_hist)
    }

    #[inline]
    pub fn stack_peak_bytes_stats(&self) -> MemoryUsageStats {
        MemoryUsageStats::from_rolling(&self.stack_peak_bytes_hist)
    }

    /// Evaluates [`MemoryHealth`] (`Nominal | Tight | Critical | Exhausted`) from the current
    /// rolling window's peak utilization permilles and OOM events. Recovers cleanly once a
    /// healthy window completes without permanent latching.
    pub const fn health(&self) -> MemoryHealth {
        let p = self.current_peaks();
        let c = &self.cfg;

        if (c.exhausted_oom_events > 0 && p.oom_events >= c.exhausted_oom_events)
            || (c.sram_exhausted_permille > 0
                && p.sram_max_util_permille >= c.sram_exhausted_permille)
            || (c.psram_exhausted_permille > 0
                && p.psram_max_util_permille >= c.psram_exhausted_permille)
            || (c.stack_exhausted_permille > 0
                && p.stack_max_util_permille >= c.stack_exhausted_permille)
        {
            return MemoryHealth::Exhausted;
        }
        if (c.sram_critical_permille > 0 && p.sram_max_util_permille >= c.sram_critical_permille)
            || (c.psram_critical_permille > 0
                && p.psram_max_util_permille >= c.psram_critical_permille)
            || (c.stack_critical_permille > 0
                && p.stack_max_util_permille >= c.stack_critical_permille)
        {
            return MemoryHealth::Critical;
        }
        if (c.sram_tight_permille > 0 && p.sram_max_util_permille >= c.sram_tight_permille)
            || (c.psram_tight_permille > 0 && p.psram_max_util_permille >= c.psram_tight_permille)
            || (c.stack_tight_permille > 0 && p.stack_max_util_permille >= c.stack_tight_permille)
        {
            return MemoryHealth::Tight;
        }
        MemoryHealth::Nominal
    }

    /// Captures a complete point-in-time [`MemoryHeadroomSnapshot`].
    pub fn snapshot(&self) -> MemoryHeadroomSnapshot {
        let p = self.current_peaks();
        let l = &self.last;

        let sram_free = l.sram_total_bytes.saturating_sub(l.sram_used_bytes);
        let psram_free = l.psram_total_bytes.saturating_sub(l.psram_used_bytes);

        let mut cores = [CoreStackSnapshot::default(); MAX_MEMORY_CORES];
        let mut stack_util = 0u16;
        let mut i = 0;
        while i < MAX_MEMORY_CORES {
            let u = l.cores[i].util_permille();
            if u > stack_util {
                stack_util = u;
            }
            cores[i] = CoreStackSnapshot {
                total_bytes: l.cores[i].total_bytes,
                used_bytes: l.cores[i].used_bytes,
                util_permille: u,
                lifetime_peak_bytes: self.core_lifetime_peaks[i],
            };
            i += 1;
        }

        MemoryHeadroomSnapshot {
            health: self.health(),
            samples: self.samples,
            window_samples: self.sram_used_kb_hist.window_samples(),
            windows_completed: self.sram_used_kb_hist.windows_completed(),
            oom_events: p.oom_events,
            lifetime_oom_events: self.lifetime_oom_events,
            sram: HeapRegionSnapshot {
                total_bytes: l.sram_total_bytes,
                used_bytes: l.sram_used_bytes,
                free_bytes: sram_free,
                largest_free_bytes: l.sram_largest_free_bytes.min(sram_free),
                util_permille: permille_u32(l.sram_used_bytes, l.sram_total_bytes),
                window_max_util_permille: p.sram_max_util_permille,
                frag_permille: heap_frag_permille(
                    l.sram_total_bytes,
                    l.sram_used_bytes,
                    l.sram_largest_free_bytes,
                ),
                window_max_frag_permille: p.sram_max_frag_permille,
                used_kb: self.sram_used_kb_stats(),
            },
            psram: HeapRegionSnapshot {
                total_bytes: l.psram_total_bytes,
                used_bytes: l.psram_used_bytes,
                free_bytes: psram_free,
                largest_free_bytes: l.psram_largest_free_bytes.min(psram_free),
                util_permille: permille_u32(l.psram_used_bytes, l.psram_total_bytes),
                window_max_util_permille: p.psram_max_util_permille,
                frag_permille: heap_frag_permille(
                    l.psram_total_bytes,
                    l.psram_used_bytes,
                    l.psram_largest_free_bytes,
                ),
                window_max_frag_permille: p.psram_max_frag_permille,
                used_kb: self.psram_used_kb_stats(),
            },
            stack_util_permille: stack_util,
            stack_window_max_util_permille: p.stack_max_util_permille,
            cores,
            stack_peak_bytes: self.stack_peak_bytes_stats(),
        }
    }

    /// Serializes current memory headroom telemetry into `out` as zero-`core::fmt` JSON (strictly
    /// omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_memory_headroom_json(self, out)
    }
}

/// Computes heap fragmentation permille `(free - largest_free) * 1000 / free` (`0` when `total ==
/// 0` or `free == 0`; clamps `largest_free` to `free`).
#[inline]
pub const fn heap_frag_permille(total_bytes: u32, used_bytes: u32, largest_free_bytes: u32) -> u16 {
    if total_bytes == 0 {
        return 0;
    }
    let free = total_bytes.saturating_sub(used_bytes);
    if free == 0 {
        return 0;
    }
    let lf = if largest_free_bytes > free {
        free
    } else {
        largest_free_bytes
    };
    permille_u32(free - lf, free)
}

#[inline]
const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1000;
    }
    let val = if part <= (u32::MAX / 1000) {
        (part * 1000) / total
    } else {
        match ((part >> 10) * 1000).checked_div(total >> 10) {
            Some(v) => v,
            None => 1000,
        }
    };
    if val > 1000 { 1000 } else { val as u16 }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_usage_stats_json(
    w: &mut ByteWriter<'_>,
    st: &MemoryUsageStats,
) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", st.samples)?;
    kv_u32(w, b",\"avg\":", st.avg)?;
    kv_u32(w, b",\"p50\":", st.p50)?;
    kv_u32(w, b",\"p90\":", st.p90)?;
    kv_u32(w, b",\"p99\":", st.p99)?;
    kv_u32(w, b",\"max\":", st.max)?;
    kv_u32(w, b",\"lifetime_max\":", st.lifetime_max)?;
    w.byte(b'}')
}

fn write_region_json(
    w: &mut ByteWriter<'_>,
    r: &HeapRegionSnapshot,
    include_present: bool,
) -> Result<(), WebFrameError> {
    w.byte(b'{')?;
    if include_present {
        w.bytes(b"\"present\":")?;
        w.bool_lit(r.total_bytes > 0)?;
        w.byte(b',')?;
    }
    kv_u32(w, b"\"total_bytes\":", r.total_bytes)?;
    kv_u32(w, b",\"used_bytes\":", r.used_bytes)?;
    kv_u32(w, b",\"free_bytes\":", r.free_bytes)?;
    kv_u32(w, b",\"largest_free_bytes\":", r.largest_free_bytes)?;
    kv_u32(w, b",\"util_permille\":", u32::from(r.util_permille))?;
    kv_u32(
        w,
        b",\"window_max_util_permille\":",
        u32::from(r.window_max_util_permille),
    )?;
    kv_u32(w, b",\"frag_permille\":", u32::from(r.frag_permille))?;
    kv_u32(
        w,
        b",\"window_max_frag_permille\":",
        u32::from(r.window_max_frag_permille),
    )?;
    w.bytes(b",\"used_kb\":")?;
    write_usage_stats_json(w, &r.used_kb)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuMemoryHeadroomMonitor`] (strictly omitting any `min` keys).
pub fn write_memory_headroom_json<const OCTAVES: usize>(
    monitor: &McuMemoryHeadroomMonitor<OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = monitor.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(s.health.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(w, b",\"samples\":", s.samples)?;
    kv_u32(w, b",\"window_samples\":", s.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", s.windows_completed)?;
    kv_u32(w, b",\"oom_events\":", s.oom_events)?;
    kv_u32(w, b",\"lifetime_oom_events\":", s.lifetime_oom_events)?;
    w.bytes(b",\"sram\":")?;
    write_region_json(w, &s.sram, false)?;
    w.bytes(b",\"psram\":")?;
    write_region_json(w, &s.psram, true)?;
    w.bytes(b",\"stack\":{")?;
    kv_u32(w, b"\"util_permille\":", u32::from(s.stack_util_permille))?;
    kv_u32(
        w,
        b",\"window_max_util_permille\":",
        u32::from(s.stack_window_max_util_permille),
    )?;
    w.bytes(b",\"cores\":[")?;
    for (idx, c) in s.cores.iter().enumerate() {
        if idx > 0 {
            w.byte(b',')?;
        }
        kv_u32(w, b"{\"core\":", idx as u32)?;
        kv_u32(w, b",\"total_bytes\":", c.total_bytes)?;
        kv_u32(w, b",\"used_bytes\":", c.used_bytes)?;
        kv_u32(w, b",\"util_permille\":", u32::from(c.util_permille))?;
        kv_u32(w, b",\"lifetime_peak_bytes\":", c.lifetime_peak_bytes)?;
        w.byte(b'}')?;
    }
    w.bytes(b"],\"peak_bytes\":")?;
    write_usage_stats_json(w, &s.stack_peak_bytes)?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
