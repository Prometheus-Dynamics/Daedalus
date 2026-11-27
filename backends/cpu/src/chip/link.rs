//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` link & transport telemetry
//! ([`LinkMetrics`], wire tag `0x0A`, `36` bytes LE) for bare-metal MCU serial, bus, and radio
//! links.
//!
//! Carries smoothed transmit/receive throughput (`tx_bps`, `rx_bps`), frame counters, receive
//! errors, busy backpressure drops, reconnect count, and round-trip latency (`rtt_us`), with a
//! direct [`LinkMetrics::from_throughput`] bridge from [`ThroughputMeter`] and a compact
//! zero-`core::fmt` auto-scaled HUD formatter.

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;
use super::throughput::{ThroughputMeter, format_rate_bps};
use super::wire::{Reader, SliceWriter, TAG_LINK_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float transport & link telemetry snapshot (`36` bytes little-endian,
/// tag `0x0A`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct LinkMetrics {
    /// Smoothed transmit throughput in bytes per second.
    pub tx_bps: u32,
    /// Smoothed receive throughput in bytes per second.
    pub rx_bps: u32,
    /// Cumulative transmitted frames.
    pub tx_frames: u32,
    /// Cumulative cleanly received frames.
    pub rx_frames: u32,
    /// Cumulative receive framing / CRC / decode errors.
    pub rx_errors: u32,
    /// Cumulative transmit drops caused by busy queue / backpressure.
    pub busy_drops: u32,
    /// Cumulative link reconnect count.
    pub reconnects: u16,
    /// Link status bitmask ([`Self::FLAG_CONNECTED`], [`Self::FLAG_DEGRADED`]).
    pub flags: u16,
    /// Round-trip latency in microseconds (`0` when unmeasured).
    pub rtt_us: u32,
}

impl LinkMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `32`-byte body).
    pub const WIRE_LEN: usize = 36;
    /// Status flag bit: transport link is currently connected / up.
    pub const FLAG_CONNECTED: u16 = 0x0001;
    /// Status flag bit: transport link is operating in degraded / fallback mode.
    pub const FLAG_DEGRADED: u16 = 0x0002;

    /// Zeroed link telemetry snapshot.
    pub const EMPTY: Self = Self {
        tx_bps: 0,
        rx_bps: 0,
        tx_frames: 0,
        rx_frames: 0,
        rx_errors: 0,
        busy_drops: 0,
        reconnects: 0,
        flags: 0,
        rtt_us: 0,
    };

    /// Populates `tx_bps`, `rx_bps`, `tx_frames`, and `rx_frames` directly from a pair of
    /// [`ThroughputMeter`]s, saturating 64-bit totals cleanly at `u32::MAX`.
    pub const fn from_throughput(tx: &ThroughputMeter, rx: &ThroughputMeter) -> Self {
        let tx_f = tx.total_packets();
        let rx_f = rx.total_packets();
        Self {
            tx_bps: tx.bps(),
            rx_bps: rx.bps(),
            tx_frames: if tx_f > u32::MAX as u64 {
                u32::MAX
            } else {
                tx_f as u32
            },
            rx_frames: if rx_f > u32::MAX as u64 {
                u32::MAX
            } else {
                rx_f as u32
            },
            rx_errors: 0,
            busy_drops: 0,
            reconnects: 0,
            flags: 0,
            rtt_us: 0,
        }
    }

    #[inline]
    pub const fn is_connected(&self) -> bool {
        (self.flags & Self::FLAG_CONNECTED) != 0
    }

    #[inline]
    pub const fn is_degraded(&self) -> bool {
        (self.flags & Self::FLAG_DEGRADED) != 0
    }

    /// Rounded receive error rate in permille (`0..=1000`), pure 32-bit unsigned arithmetic.
    #[inline]
    pub const fn rx_error_permille(&self) -> u16 {
        ratio_to_permille(
            self.rx_errors,
            self.rx_frames.saturating_add(self.rx_errors),
        )
    }

    /// Rounded busy-drop rate in permille (`0..=1000`), pure 32-bit unsigned arithmetic.
    #[inline]
    pub const fn busy_drop_permille(&self) -> u16 {
        ratio_to_permille(
            self.busy_drops,
            self.tx_frames.saturating_add(self.busy_drops),
        )
    }

    /// Encodes a deterministic 36-byte little-endian `LinkMetrics` frame (`tag = 0x0A`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_LINK_METRICS, WIRE_VERSION]);
        out.u16_le(self.flags);
        out.u32_le(self.tx_bps);
        out.u32_le(self.rx_bps);
        out.u32_le(self.tx_frames);
        out.u32_le(self.rx_frames);
        out.u32_le(self.rx_errors);
        out.u32_le(self.busy_drops);
        out.u16_le(self.reconnects);
        out.u16_le(0);
        out.u32_le(self.rtt_us);
        out.finish()
    }

    /// Decodes a deterministic 36-byte little-endian `LinkMetrics` frame (`tag = 0x0A`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u16_le()?;
        let tx_bps = reader.u32_le()?;
        let rx_bps = reader.u32_le()?;
        let tx_frames = reader.u32_le()?;
        let rx_frames = reader.u32_le()?;
        let rx_errors = reader.u32_le()?;
        let busy_drops = reader.u32_le()?;
        let reconnects = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        let rtt_us = reader.u32_le()?;
        if tag != TAG_LINK_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            tx_bps,
            rx_bps,
            tx_frames,
            rx_frames,
            rx_errors,
            busy_drops,
            reconnects,
            flags,
            rtt_us,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float link status summary into `out`, e.g.
    /// `"TX:1.4MB/s RX:420KB/s ERR:2 DRP:1 RC:1 RTT:1.2ms"`.
    ///
    /// Omits `ERR`, `DRP`, `RC`, and `RTT` when zero. Returns `true` if the full summary fit
    /// without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("TX:");
        ok &= format_rate_bps(self.tx_bps, out);
        ok &= out.push_str(" RX:");
        ok &= format_rate_bps(self.rx_bps, out);
        if self.rx_errors > 0 {
            ok &= out.push_str(" ERR:");
            ok &= out.push_u32(self.rx_errors);
        }
        if self.busy_drops > 0 {
            ok &= out.push_str(" DRP:");
            ok &= out.push_u32(self.busy_drops);
        }
        if self.reconnects > 0 {
            ok &= out.push_str(" RC:");
            ok &= out.push_u32(u32::from(self.reconnects));
        }
        if self.rtt_us > 0 {
            ok &= out.push_str(" RTT:");
            ok &= out.push_ms_tenths(self.rtt_us);
            ok &= out.push_str("ms");
        }
        ok
    }
}
