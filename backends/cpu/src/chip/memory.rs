//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` memory breakdown helper
//! ([`MemoryBreakdown`]) for bare-metal MCUs with internal SRAM/L2, optional external PSRAM,
//! and optional stack high-water mark tracking.
//!
//! Computes rounded integer utilization percentages in tenths of a percent (`sram_pct_x10`,
//! `psram_pct_x10`, `stack_pct_x10` via [`ratio_to_permille`]), formats compact zero-`core::fmt`
//! HUD summaries into [`StrBuf`], and fills [`SystemMetrics`] (`0x07`) and [`DeviceContext`]
//! directly.

use super::chip_telemetry::DeviceContext;
use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;
use super::system_metrics::SystemMetrics;

/// Converts a byte count to rounded whole KiB (`(bytes + 512) / 1024`), saturating cleanly near
/// `u32::MAX`.
#[inline]
const fn bytes_to_kib(bytes: u32) -> u32 {
    bytes.saturating_add(512) >> 10
}

/// Compact zero-float MCU memory breakdown (`24` bytes, `Copy`, `Eq`, `const fn` constructible
/// for `static` storage) tracking internal SRAM/L2, external PSRAM, and optional stack high-water
/// mark.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct MemoryBreakdown {
    /// Used internal SRAM / L2 memory in bytes.
    pub sram_used_bytes: u32,
    /// Total internal SRAM / L2 memory in bytes (`0` when unknown).
    pub sram_total_bytes: u32,
    /// Used external PSRAM in bytes (`0` on chips without PSRAM).
    pub psram_used_bytes: u32,
    /// Total external PSRAM in bytes (`0` on chips without PSRAM).
    pub psram_total_bytes: u32,
    /// Peak observed stack usage (high-water mark) in bytes (`0` when unmeasured).
    pub stack_high_water_bytes: u32,
    /// Configured stack budget in bytes (`0` when unknown).
    pub stack_total_bytes: u32,
}

impl MemoryBreakdown {
    /// Zeroed memory breakdown with no SRAM, PSRAM, or stack measurements yet.
    pub const EMPTY: Self = Self {
        sram_used_bytes: 0,
        sram_total_bytes: 0,
        psram_used_bytes: 0,
        psram_total_bytes: 0,
        stack_high_water_bytes: 0,
        stack_total_bytes: 0,
    };

    /// Creates a memory breakdown from explicit SRAM and PSRAM byte counts (stack unmeasured).
    pub const fn new(
        sram_used_bytes: u32,
        sram_total_bytes: u32,
        psram_used_bytes: u32,
        psram_total_bytes: u32,
    ) -> Self {
        Self {
            sram_used_bytes,
            sram_total_bytes,
            psram_used_bytes,
            psram_total_bytes,
            stack_high_water_bytes: 0,
            stack_total_bytes: 0,
        }
    }

    /// Creates a memory breakdown from KiB counts (converting via saturating `* 1024`).
    pub const fn from_kb(
        sram_used_kb: u32,
        sram_total_kb: u32,
        psram_used_kb: u32,
        psram_total_kb: u32,
    ) -> Self {
        Self::new(
            sram_used_kb.saturating_mul(1024),
            sram_total_kb.saturating_mul(1024),
            psram_used_kb.saturating_mul(1024),
            psram_total_kb.saturating_mul(1024),
        )
    }

    /// Attaches a stack high-water mark and total stack budget in bytes.
    pub const fn with_stack(mut self, high_water_bytes: u32, total_bytes: u32) -> Self {
        self.stack_high_water_bytes = high_water_bytes;
        self.stack_total_bytes = total_bytes;
        self
    }

    /// Attaches a stack high-water mark in bytes without a total stack budget.
    pub const fn with_stack_high_water(mut self, high_water_bytes: u32) -> Self {
        self.stack_high_water_bytes = high_water_bytes;
        self
    }

    /// Updates internal SRAM / L2 used and total bytes directly.
    #[inline]
    pub fn set_sram(&mut self, used_bytes: u32, total_bytes: u32) {
        self.sram_used_bytes = used_bytes;
        self.sram_total_bytes = total_bytes;
    }

    /// Updates internal SRAM / L2 from allocator `free_bytes` and `total_bytes`.
    #[inline]
    pub fn set_sram_from_free(&mut self, free_bytes: u32, total_bytes: u32) {
        self.sram_total_bytes = total_bytes;
        self.sram_used_bytes = total_bytes.saturating_sub(free_bytes);
    }

    /// Updates external PSRAM used and total bytes directly.
    #[inline]
    pub fn set_psram(&mut self, used_bytes: u32, total_bytes: u32) {
        self.psram_used_bytes = used_bytes;
        self.psram_total_bytes = total_bytes;
    }

    /// Updates external PSRAM from allocator `free_bytes` and `total_bytes`.
    #[inline]
    pub fn set_psram_from_free(&mut self, free_bytes: u32, total_bytes: u32) {
        self.psram_total_bytes = total_bytes;
        self.psram_used_bytes = total_bytes.saturating_sub(free_bytes);
    }

    /// Records a stack usage sample in bytes, monotonically raising the high-water mark.
    #[inline]
    pub fn record_stack_bytes(&mut self, used_bytes: u32) {
        if used_bytes > self.stack_high_water_bytes {
            self.stack_high_water_bytes = used_bytes;
        }
    }

    /// Records a stack observation from RTOS minimum `free_bytes` and `total_bytes`, updating
    /// `stack_total_bytes` and monotonically raising `stack_high_water_bytes`.
    #[inline]
    pub fn record_stack_from_free(&mut self, free_bytes: u32, total_bytes: u32) {
        self.stack_total_bytes = total_bytes;
        self.record_stack_bytes(total_bytes.saturating_sub(free_bytes));
    }

    /// Sets the configured stack budget in bytes (`0` clears the budget).
    #[inline]
    pub fn set_stack_budget(&mut self, total_bytes: u32) {
        self.stack_total_bytes = total_bytes;
    }

    /// Resets the observed stack high-water mark to `0` while keeping `stack_total_bytes`.
    #[inline]
    pub fn clear_stack_high_water(&mut self) {
        self.stack_high_water_bytes = 0;
    }

    /// Free internal SRAM / L2 in bytes (`sram_total_bytes.saturating_sub(sram_used_bytes)`).
    #[inline]
    pub const fn sram_free_bytes(&self) -> u32 {
        self.sram_total_bytes.saturating_sub(self.sram_used_bytes)
    }

    /// Free external PSRAM in bytes (`psram_total_bytes.saturating_sub(psram_used_bytes)`).
    #[inline]
    pub const fn psram_free_bytes(&self) -> u32 {
        self.psram_total_bytes.saturating_sub(self.psram_used_bytes)
    }

    /// Used internal SRAM / L2 in rounded KiB.
    #[inline]
    pub const fn sram_used_kb(&self) -> u32 {
        bytes_to_kib(self.sram_used_bytes)
    }

    /// Total internal SRAM / L2 in rounded KiB.
    #[inline]
    pub const fn sram_total_kb(&self) -> u32 {
        bytes_to_kib(self.sram_total_bytes)
    }

    /// Used external PSRAM in rounded KiB.
    #[inline]
    pub const fn psram_used_kb(&self) -> u32 {
        bytes_to_kib(self.psram_used_bytes)
    }

    /// Total external PSRAM in rounded KiB.
    #[inline]
    pub const fn psram_total_kb(&self) -> u32 {
        bytes_to_kib(self.psram_total_bytes)
    }

    /// Returns `Some(high_water_bytes)` when a stack high-water mark has been recorded, or `None`
    /// when `stack_high_water_bytes == 0`.
    #[inline]
    pub const fn stack_high_water(&self) -> Option<u32> {
        if self.stack_high_water_bytes == 0 {
            None
        } else {
            Some(self.stack_high_water_bytes)
        }
    }

    /// Rounded internal SRAM / L2 utilization in tenths of a percent (`0..=1000`, where `754`
    /// means `75.4%`), or `0` when `sram_total_bytes == 0`. Pure 32-bit unsigned integer math.
    #[inline]
    pub const fn sram_pct_x10(&self) -> u16 {
        ratio_to_permille(self.sram_used_bytes, self.sram_total_bytes)
    }

    /// Rounded external PSRAM utilization in tenths of a percent (`0..=1000`, where `63` means
    /// `6.3%`), or `0` when `psram_total_bytes == 0`. Pure 32-bit unsigned integer math.
    #[inline]
    pub const fn psram_pct_x10(&self) -> u16 {
        ratio_to_permille(self.psram_used_bytes, self.psram_total_bytes)
    }

    /// Rounded stack high-water mark utilization in tenths of a percent (`0..=1000`), or `None`
    /// when `stack_total_bytes == 0`.
    #[inline]
    pub const fn stack_pct_x10(&self) -> Option<u16> {
        if self.stack_total_bytes == 0 {
            None
        } else {
            Some(ratio_to_permille(
                self.stack_high_water_bytes,
                self.stack_total_bytes,
            ))
        }
    }

    /// Copies rounded KiB SRAM and PSRAM counters directly into `metrics` without disturbing its
    /// per-core CPU load or temperature fields.
    #[inline]
    pub fn fill_system_metrics(&self, metrics: &mut SystemMetrics) {
        metrics.sram_used_kb = self.sram_used_kb();
        metrics.sram_total_kb = self.sram_total_kb();
        metrics.psram_used_kb = self.psram_used_kb();
        metrics.psram_total_kb = self.psram_total_kb();
    }

    /// Builds a [`SystemMetrics`] snapshot populated with rounded KiB SRAM and PSRAM counters
    /// (`..SystemMetrics::EMPTY`).
    #[inline]
    pub const fn to_system_metrics(&self) -> SystemMetrics {
        SystemMetrics {
            sram_used_kb: self.sram_used_kb(),
            sram_total_kb: self.sram_total_kb(),
            psram_used_kb: self.psram_used_kb(),
            psram_total_kb: self.psram_total_kb(),
            ..SystemMetrics::EMPTY
        }
    }

    /// Copies internal SRAM used and free bytes into `ctx.heap_used_bytes` /
    /// `ctx.heap_free_bytes`.
    #[inline]
    pub fn fill_device_context(&self, ctx: &mut DeviceContext) {
        ctx.heap_used_bytes = self.sram_used_bytes;
        ctx.heap_free_bytes = self.sram_free_bytes();
    }

    /// Formats a compact zero-`core::fmt`, zero-float memory HUD line into `out`, e.g.
    /// `"SRAM:128/512K(25.0%) PSRAM:2048/32768K(6.3%) STK:3500/8192B(42.7%)"`.
    ///
    /// Omits segments with zero usage and zero total. Returns `true` if the full line fit without
    /// truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = true;
        let mut need_space = false;

        if self.sram_total_bytes > 0 || self.sram_used_bytes > 0 {
            ok &= out.push_str("SRAM:");
            ok &= out.push_u32(self.sram_used_kb());
            if self.sram_total_bytes > 0 {
                ok &= out.push_byte(b'/');
                ok &= out.push_u32(self.sram_total_kb());
                ok &= out.push_str("K(");
                ok &= out.push_tenths(u32::from(self.sram_pct_x10()));
                ok &= out.push_str("%)");
            } else {
                ok &= out.push_byte(b'K');
            }
            need_space = true;
        }

        if self.psram_total_bytes > 0 || self.psram_used_bytes > 0 {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("PSRAM:");
            ok &= out.push_u32(self.psram_used_kb());
            if self.psram_total_bytes > 0 {
                ok &= out.push_byte(b'/');
                ok &= out.push_u32(self.psram_total_kb());
                ok &= out.push_str("K(");
                ok &= out.push_tenths(u32::from(self.psram_pct_x10()));
                ok &= out.push_str("%)");
            } else {
                ok &= out.push_byte(b'K');
            }
            need_space = true;
        }

        if self.stack_high_water_bytes > 0 {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("STK:");
            ok &= out.push_u32(self.stack_high_water_bytes);
            if let Some(pct) = self.stack_pct_x10() {
                ok &= out.push_byte(b'/');
                ok &= out.push_u32(self.stack_total_bytes);
                ok &= out.push_str("B(");
                ok &= out.push_tenths(u32::from(pct));
                ok &= out.push_str("%)");
            } else {
                ok &= out.push_byte(b'B');
            }
        }

        ok
    }
}
