//! Per-core zero-float CPU utilization tracking ([`CoreLoadTracker`]) and fixed-width system
//! telemetry ([`SystemMetrics`], wire tag `0x07`) for bare-metal multi-core MCU dashboards.

use super::stats::CpuLoadMeter;
use super::str_buf::StrBuf;

/// Zero-alloc, zero-float per-core CPU utilization tracker wrapping `[CpuLoadMeter; CORES]`
/// (`12 * CORES` bytes RAM; `const fn` constructible for `static` storage).
///
/// Works identically for single-core (`CORES = 1`), dual-core (`CORES = 2`), or wider symmetric
/// and heterogeneous MCU topologies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreLoadTracker<const CORES: usize> {
    cores: [CpuLoadMeter; CORES],
}

impl<const CORES: usize> Default for CoreLoadTracker<CORES> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CORES: usize> CoreLoadTracker<CORES> {
    /// Creates an empty per-core tracker with [`CpuLoadMeter::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(CpuLoadMeter::DEFAULT_EMA_SHIFT)
    }

    /// Creates an empty per-core tracker with a custom EMA shift (`0..=15`) on every core.
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        Self {
            cores: [CpuLoadMeter::with_ema_shift(ema_shift); CORES],
        }
    }

    /// Number of tracked cores (`CORES`).
    #[inline]
    pub const fn core_count(&self) -> usize {
        CORES
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        CORES == 0
    }

    /// Records `(active_us, period_us)` for `core_idx` and returns `Some(updated_busy_permille)`
    /// (`0..=1000`), or `None` if `core_idx >= CORES`.
    #[inline]
    pub fn record_core(&mut self, core_idx: usize, active_us: u32, period_us: u32) -> Option<u16> {
        let meter = self.cores.get_mut(core_idx)?;
        Some(meter.record(active_us, period_us))
    }

    /// Records a precomputed permille utilization (`0..=1000`) for `core_idx`.
    #[inline]
    pub fn record_core_permille(&mut self, core_idx: usize, permille: u16) -> Option<u16> {
        let meter = self.cores.get_mut(core_idx)?;
        Some(meter.record_permille(permille))
    }

    /// Smoothed CPU utilization in permille (`0..=1000`) for `core_idx`, or `None` if out of
    /// bounds.
    #[inline]
    pub const fn core_permille(&self, core_idx: usize) -> Option<u16> {
        if core_idx >= CORES {
            None
        } else {
            Some(self.cores[core_idx].busy_permille())
        }
    }

    /// Peak observed CPU utilization in permille (`0..=1000`) for `core_idx`, or `None` if out of
    /// bounds.
    #[inline]
    pub const fn peak_core_permille(&self, core_idx: usize) -> Option<u16> {
        if core_idx >= CORES {
            None
        } else {
            Some(self.cores[core_idx].peak_permille())
        }
    }

    /// Direct reference to core `core_idx`'s underlying [`CpuLoadMeter`].
    #[inline]
    pub const fn core(&self, core_idx: usize) -> Option<&CpuLoadMeter> {
        if core_idx >= CORES {
            None
        } else {
            Some(&self.cores[core_idx])
        }
    }

    /// Rounded mean smoothed utilization across all `CORES` in permille (`0..=1000`; `0` when
    /// `CORES == 0`). Uses pure 32-bit unsigned arithmetic.
    #[inline]
    pub const fn aggregate_permille(&self) -> u16 {
        if CORES == 0 {
            return 0;
        }
        let mut sum = 0u32;
        let mut i = 0;
        while i < CORES {
            sum += self.cores[i].busy_permille() as u32;
            i += 1;
        }
        let count = CORES as u32;
        ((sum + (count >> 1)) / count) as u16
    }

    /// Highest current smoothed utilization across all `CORES` (`0..=1000`).
    #[inline]
    pub const fn max_core_permille(&self) -> u16 {
        let mut hi = 0u16;
        let mut i = 0;
        while i < CORES {
            let v = self.cores[i].busy_permille();
            if v > hi {
                hi = v;
            }
            i += 1;
        }
        hi
    }

    /// Packs up to 4 cores into `(core_count, [c0, c1, c2, c3])` for wire export.
    pub const fn to_core_array4(&self) -> (u8, [u16; 4]) {
        let count = if CORES > 4 { 4 } else { CORES };
        let mut arr = [0u16; 4];
        let mut i = 0;
        while i < count {
            arr[i] = self.cores[i].busy_permille();
            i += 1;
        }
        (count as u8, arr)
    }

    /// Formats a compact zero-`core::fmt`, zero-float per-core utilization string into `out`,
    /// e.g. `"C0:78.4% C1:42.1%"`. Returns `true` if the full label fit without truncation.
    pub fn format_cores_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = true;
        for (idx, meter) in self.cores.iter().enumerate() {
            if idx > 0 {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_byte(b'C');
            ok &= out.push_u32(idx as u32);
            ok &= out.push_byte(b':');
            ok &= out.push_tenths(u32::from(meter.busy_permille()));
            ok &= out.push_byte(b'%');
        }
        ok
    }

    /// Resets every core's peak utilization to its current smoothed utilization.
    pub fn clear_peaks(&mut self) {
        for meter in &mut self.cores {
            meter.clear_peak();
        }
    }

    /// Resets all core meters back to zero while keeping each meter's `ema_shift`.
    pub fn reset(&mut self) {
        for meter in &mut self.cores {
            meter.reset();
        }
    }
}
