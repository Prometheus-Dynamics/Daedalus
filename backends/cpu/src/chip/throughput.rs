//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` bus & link throughput meter
//! ([`ThroughputMeter`]) for bare-metal streaming buses (CSI, SPI, RGB DMA, UART, radio links).
//!
//! Tracks wraparound-safe windowed and EMA-smoothed bytes/second (`bps`) and packets/second
//! (`pps`), peak rates, cumulative byte/packet counters, and formats auto-scaled zero-`core::fmt`
//! HUD strings (e.g. `"1.4MB/s 1250p/s"`, `"420KB/s 60p/s"`, `"512B/s"`).

use super::str_buf::StrBuf;

/// Pure-32-bit exact rounded rate calculation `round(count * 1_000_000 / dt_us)` with zero
/// 64-bit division and zero floating point, overflow-safe across the full `u32` domain.
#[inline]
pub const fn rate_per_sec_from_us(count: u32, dt_us: u32) -> u32 {
    if count == 0 || dt_us == 0 {
        return 0;
    }
    if count <= u32::MAX / 1_000_000 {
        return (count * 1_000_000).saturating_add(dt_us >> 1) / dt_us;
    }
    // Split count = q * dt_us + r so count * 1e6 / dt_us = q * 1e6 + r * 1e6 / dt_us.
    let q = count / dt_us;
    let mut r = count % dt_us;
    let mut d = dt_us;
    while r > u32::MAX / 1_000 {
        r >>= 1;
        d >>= 1;
    }
    if d == 0 {
        return u32::MAX;
    }
    let m = r * 1_000;
    let q1 = m / d;
    let mut r1 = m % d;
    let mut d1 = d;
    while r1 > u32::MAX / 1_000 {
        r1 >>= 1;
        d1 >>= 1;
    }
    let q2 = match (r1 * 1_000).saturating_add(d1 >> 1).checked_div(d1) {
        Some(v) => v,
        None => 0,
    };
    q.saturating_mul(1_000_000)
        .saturating_add(q1.saturating_mul(1_000))
        .saturating_add(q2)
}

/// Formats an integer bytes-per-second rate with auto-scaled units (`B/s`, `KB/s`, `MB/s`) into
/// `out` without `core::fmt` or floats, e.g. `1_400_000 -> "1.4MB/s"`, `420_000 -> "420KB/s"`,
/// `512 -> "512B/s"`.
pub fn format_rate_bps<const N: usize>(bps: u32, out: &mut StrBuf<N>) -> bool {
    if bps >= 1_000_000 {
        let tenths_mb = bps.saturating_add(50_000) / 100_000;
        let a = out.push_tenths(tenths_mb);
        let b = out.push_str("MB/s");
        a && b
    } else if bps >= 1_000 {
        let kb = bps.saturating_add(500) / 1_000;
        if kb >= 1_000 {
            let a = out.push_str("1.0MB/s");
            return a;
        }
        let a = out.push_u32(kb);
        let b = out.push_str("KB/s");
        a && b
    } else {
        let a = out.push_u32(bps);
        let b = out.push_str("B/s");
        a && b
    }
}

/// Zero-alloc, zero-float, zero-64-bit-div windowed/EMA throughput meter (`64` bytes RAM;
/// `const fn` constructible for `static` storage).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThroughputMeter {
    total_bytes: u64,
    total_packets: u64,
    window_us: u32,
    window_start_us: u32,
    window_bytes: u32,
    window_packets: u32,
    last_bps: u32,
    ema_bps: u32,
    peak_bps: u32,
    last_pps: u32,
    ema_pps: u32,
    peak_pps: u32,
    windows_completed: u32,
    ema_shift: u8,
    primed: bool,
}

impl Default for ThroughputMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl ThroughputMeter {
    /// Default sampling window (`1_000_000 us` = 1 second).
    pub const DEFAULT_WINDOW_US: u32 = 1_000_000;
    /// Default EMA shift (`2` -> smoothing factor `1/4`).
    pub const DEFAULT_EMA_SHIFT: u8 = 2;

    /// Creates a throughput meter with [`Self::DEFAULT_WINDOW_US`] (1 s) and
    /// [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_config(Self::DEFAULT_WINDOW_US, Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates a throughput meter with an explicit `window_us` and [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn with_window_us(window_us: u32) -> Self {
        Self::with_config(window_us, Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates a throughput meter with explicit `window_us` and `ema_shift` (`0..=15`; `0` =
    /// unsmoothed latest window rate).
    pub const fn with_config(window_us: u32, ema_shift: u8) -> Self {
        let shift = if ema_shift > 15 { 15 } else { ema_shift };
        Self {
            total_bytes: 0,
            total_packets: 0,
            window_us,
            window_start_us: 0,
            window_bytes: 0,
            window_packets: 0,
            last_bps: 0,
            ema_bps: 0,
            peak_bps: 0,
            last_pps: 0,
            ema_pps: 0,
            peak_pps: 0,
            windows_completed: 0,
            ema_shift: shift,
            primed: false,
        }
    }

    /// Primes the window start timestamp without recording traffic (useful at bus startup so the
    /// first real packet has a valid elapsed interval immediately).
    #[inline]
    pub fn prime(&mut self, now_us: u32) {
        self.window_start_us = now_us;
        self.window_bytes = 0;
        self.window_packets = 0;
        self.primed = true;
    }

    /// Records `bytes` and `packets` observed at wrapping `u32` microsecond timestamp `now_us`.
    ///
    /// Returns `true` when the active window elapsed (`>= window_us`) and rate meters were
    /// refreshed.
    #[inline]
    pub fn record_at_us(&mut self, now_us: u32, bytes: u32, packets: u32) -> bool {
        self.total_bytes = self.total_bytes.saturating_add(u64::from(bytes));
        self.total_packets = self.total_packets.saturating_add(u64::from(packets));
        if !self.primed {
            self.window_start_us = now_us;
            self.window_bytes = bytes;
            self.window_packets = packets;
            self.primed = true;
            return false;
        }
        self.window_bytes = self.window_bytes.saturating_add(bytes);
        self.window_packets = self.window_packets.saturating_add(packets);
        let elapsed = now_us.wrapping_sub(self.window_start_us);
        if elapsed > 0 && elapsed >= self.window_us {
            let b = self.window_bytes;
            let p = self.window_packets;
            self.window_start_us = now_us;
            self.window_bytes = 0;
            self.window_packets = 0;
            self.update_rates(b, p, elapsed);
            true
        } else {
            false
        }
    }

    /// Forces an early window rate update at `now_us` if the meter is primed and time elapsed.
    pub fn flush_at_us(&mut self, now_us: u32) -> bool {
        if !self.primed {
            return false;
        }
        let elapsed = now_us.wrapping_sub(self.window_start_us);
        if elapsed == 0 {
            return false;
        }
        let b = self.window_bytes;
        let p = self.window_packets;
        self.window_start_us = now_us;
        self.window_bytes = 0;
        self.window_packets = 0;
        self.update_rates(b, p, elapsed);
        true
    }

    /// Records a transfer of `bytes` and `packets` over an explicit `dt_us` microsecond span
    /// (ideal when a caller already measured the DMA or frame duration).
    #[inline]
    pub fn record_span_us(&mut self, dt_us: u32, bytes: u32, packets: u32) {
        self.total_bytes = self.total_bytes.saturating_add(u64::from(bytes));
        self.total_packets = self.total_packets.saturating_add(u64::from(packets));
        if dt_us > 0 {
            self.update_rates(bytes, packets, dt_us);
        }
    }

    #[inline]
    fn update_rates(&mut self, bytes: u32, packets: u32, dt_us: u32) {
        let bps = rate_per_sec_from_us(bytes, dt_us);
        let pps = rate_per_sec_from_us(packets, dt_us);
        self.last_bps = bps;
        self.last_pps = pps;
        if bps > self.peak_bps {
            self.peak_bps = bps;
        }
        if pps > self.peak_pps {
            self.peak_pps = pps;
        }
        if self.windows_completed == 0 || self.ema_shift == 0 {
            self.ema_bps = bps;
            self.ema_pps = pps;
        } else {
            let s = u32::from(self.ema_shift);
            self.ema_bps = ema_step(self.ema_bps, bps, s);
            self.ema_pps = ema_step(self.ema_pps, pps, s);
        }
        self.windows_completed = self.windows_completed.saturating_add(1);
    }

    /// Smoothed bytes per second.
    #[inline]
    pub const fn bps(&self) -> u32 {
        self.ema_bps
    }

    /// Most recent window's instantaneous bytes per second.
    #[inline]
    pub const fn last_bps(&self) -> u32 {
        self.last_bps
    }

    /// Peak observed bytes per second.
    #[inline]
    pub const fn peak_bps(&self) -> u32 {
        self.peak_bps
    }

    /// Smoothed packets per second.
    #[inline]
    pub const fn pps(&self) -> u32 {
        self.ema_pps
    }

    /// Most recent window's instantaneous packets per second.
    #[inline]
    pub const fn last_pps(&self) -> u32 {
        self.last_pps
    }

    /// Peak observed packets per second.
    #[inline]
    pub const fn peak_pps(&self) -> u32 {
        self.peak_pps
    }

    /// Cumulative bytes observed since creation or [`Self::reset`].
    #[inline]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Cumulative packets observed since creation or [`Self::reset`].
    #[inline]
    pub const fn total_packets(&self) -> u64 {
        self.total_packets
    }

    #[inline]
    pub const fn window_us(&self) -> u32 {
        self.window_us
    }

    #[inline]
    pub const fn windows_completed(&self) -> u32 {
        self.windows_completed
    }

    /// Formats an auto-scaled zero-`core::fmt`, zero-float throughput HUD string into `out`,
    /// e.g. `"1.4MB/s 1250p/s"`, `"420KB/s 60p/s"`, or `"512B/s"` (omits `p/s` when `pps == 0`).
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = format_rate_bps(self.ema_bps, out);
        if self.ema_pps > 0 {
            ok &= out.push_byte(b' ');
            ok &= out.push_u32(self.ema_pps);
            ok &= out.push_str("p/s");
        }
        ok
    }

    /// Resets all counters, peaks, and window state while preserving `window_us` and `ema_shift`.
    pub fn reset(&mut self) {
        self.total_bytes = 0;
        self.total_packets = 0;
        self.window_start_us = 0;
        self.window_bytes = 0;
        self.window_packets = 0;
        self.last_bps = 0;
        self.ema_bps = 0;
        self.peak_bps = 0;
        self.last_pps = 0;
        self.ema_pps = 0;
        self.peak_pps = 0;
        self.windows_completed = 0;
        self.primed = false;
    }
}

#[inline]
const fn ema_step(prev: u32, sample: u32, shift: u32) -> u32 {
    if sample >= prev {
        prev.saturating_add((sample - prev) >> shift)
    } else {
        prev.saturating_sub((prev - sample) >> shift)
    }
}
