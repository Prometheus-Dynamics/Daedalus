//! Zero-alloc, zero-`unsafe`, `#![no_std]` lock-free SPSC byte ring buffer with fail-loud
//! overflow & high-water-mark telemetry ([`McuAtomicByteRing`]).
//!
//! Designed for ISR-to-task and dual-core UART/USB/IPC RX/TX streaming where heap allocation and
//! mutexes are forbidden. Capacity `N` is enforced to be a power of two (`>= 2`) at compile time,
//! enabling full `N`-byte usable storage with monotonic wrapping `head`/`tail` indices and
//! single-writer acquire/release atomics that compile cleanly across both SMP targets and
//! single-core no-CAS targets (`riscv32imc`, `thumbv6m`).

use core::sync::atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering};

use super::web_frame::{ByteWriter, WebFrameError};

/// Point-in-time telemetry snapshot of an [`McuAtomicByteRing`] (strictly omitting any `min` key).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuRingStats {
    /// Total ring capacity in bytes (`N`).
    pub capacity: u32,
    /// Bytes currently queued for the consumer (`0..=capacity`).
    pub used: u32,
    /// Peak occupancy observed since boot (`0..=capacity`).
    pub high_water_mark: u32,
    /// Total bytes dropped due to producer overflow (`0` when healthy).
    pub dropped_bytes: u32,
    /// Number of overflow push calls (`try_push_byte` / `push_slice` calls that dropped >= 1 B).
    pub overflow_events: u32,
    /// `true` whenever `dropped_bytes > 0` (fail-loud latch for health/metrics endpoints).
    pub overflowed: bool,
}

impl McuRingStats {
    /// Free bytes currently available (`capacity - used`).
    #[inline]
    pub const fn free_space(&self) -> u32 {
        self.capacity.saturating_sub(self.used)
    }

    /// Peak ring fill ratio in permille (`0..=1000`, pure 32-bit integer arithmetic).
    #[inline]
    pub const fn peak_fill_permille(&self) -> u16 {
        let hwm = self.high_water_mark;
        let cap = self.capacity;
        let permille = if hwm <= (u32::MAX / 1000) {
            match (hwm * 1000).checked_div(cap) {
                Some(v) => v,
                None => 0,
            }
        } else {
            let scaled_hwm = hwm >> 10;
            let scaled_cap = cap >> 10;
            match (scaled_hwm * 1000).checked_div(scaled_cap) {
                Some(v) => v,
                None => 0,
            }
        };
        if permille > 1000 {
            1000
        } else {
            permille as u16
        }
    }
}

/// Lock-free, zero-`unsafe`, ISR-safe and dual-core-safe SPSC byte ring buffer of power-of-two
/// capacity `N` (`const fn new()` for direct `static` placement).
///
/// Safety / concurrency contract:
/// - At most one producer context (e.g. UART RX ISR or Core 1) calls [`Self::try_push_byte`] /
///   [`Self::push_slice`].
/// - At most one consumer context (e.g. Core 0 task) calls [`Self::try_pop_byte`] /
///   [`Self::peek_byte`] / [`Self::pop_slice`] / [`Self::clear`].
/// - Telemetry accessors ([`Self::len`], [`Self::free_space`], [`Self::dropped_bytes`],
///   [`Self::high_water_mark`], [`Self::snapshot`]) are wait-free from any core or ISR.
pub struct McuAtomicByteRing<const N: usize> {
    buf: [AtomicU8; N],
    head: AtomicUsize,
    tail: AtomicUsize,
    dropped_bytes: AtomicU32,
    overflow_events: AtomicU32,
    high_water_mark: AtomicUsize,
}

impl<const N: usize> Default for McuAtomicByteRing<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> McuAtomicByteRing<N> {
    const MASK: usize = {
        assert!(
            N >= 2 && N.is_power_of_two(),
            "McuAtomicByteRing capacity N must be a power of two >= 2"
        );
        N - 1
    };

    /// Creates an empty ring buffer at compile time for direct `static` or stack placement.
    ///
    /// Fails to compile if `N` is not a power of two `>= 2`.
    pub const fn new() -> Self {
        let _ = Self::MASK;
        Self {
            buf: [const { AtomicU8::new(0) }; N],
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
            dropped_bytes: AtomicU32::new(0),
            overflow_events: AtomicU32::new(0),
            high_water_mark: AtomicUsize::new(0),
        }
    }

    /// Fixed usable byte capacity (`N`).
    #[inline]
    pub const fn capacity(&self) -> usize {
        let _ = Self::MASK;
        N
    }

    /// Producer (ISR / Core 1): attempts to enqueue one byte.
    ///
    /// Returns `true` if queued, or `false` if full (atomically incrementing `dropped_bytes` and
    /// `overflow_events` so overflows never occur silently).
    #[inline]
    pub fn try_push_byte(&self, byte: u8) -> bool {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        let used = head.wrapping_sub(tail);
        if used >= N {
            self.record_drop(1);
            return false;
        }
        self.buf[head & Self::MASK].store(byte, Ordering::Relaxed);
        self.head.store(head.wrapping_add(1), Ordering::Release);
        self.update_high_water(used + 1);
        true
    }

    /// Producer (ISR / Core 1): enqueues as many bytes from `bytes` as currently fit.
    ///
    /// Returns the number of bytes written (`0..=bytes.len()`). Any tail bytes that could not fit
    /// are atomically accounted in `dropped_bytes` and `overflow_events`.
    pub fn push_slice(&self, bytes: &[u8]) -> usize {
        if bytes.is_empty() {
            return 0;
        }
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        let used = head.wrapping_sub(tail);
        let free = N.saturating_sub(used);
        let to_write = if bytes.len() <= free {
            bytes.len()
        } else {
            free
        };

        let mut i = 0usize;
        while i < to_write {
            self.buf[head.wrapping_add(i) & Self::MASK].store(bytes[i], Ordering::Relaxed);
            i += 1;
        }
        if to_write > 0 {
            self.head
                .store(head.wrapping_add(to_write), Ordering::Release);
            self.update_high_water(used + to_write);
        }

        let dropped = bytes.len() - to_write;
        if dropped > 0 {
            let dropped_u32 = u32::try_from(dropped).unwrap_or(u32::MAX);
            self.record_drop(dropped_u32);
        }
        to_write
    }

    /// Consumer (Core 0): dequeues the next byte, or returns `None` if empty.
    #[inline]
    pub fn try_pop_byte(&self) -> Option<u8> {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let byte = self.buf[tail & Self::MASK].load(Ordering::Relaxed);
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(byte)
    }

    /// Consumer (Core 0): peeks at the next queued byte without advancing `tail`.
    #[inline]
    pub fn peek_byte(&self) -> Option<u8> {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        Some(self.buf[tail & Self::MASK].load(Ordering::Relaxed))
    }

    /// Consumer (Core 0): dequeues up to `out.len()` bytes into `out`, returning the byte count
    /// copied.
    pub fn pop_slice(&self, out: &mut [u8]) -> usize {
        if out.is_empty() {
            return 0;
        }
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        let avail = head.wrapping_sub(tail);
        let to_read = if out.len() <= avail { out.len() } else { avail };

        let mut i = 0usize;
        while i < to_read {
            out[i] = self.buf[tail.wrapping_add(i) & Self::MASK].load(Ordering::Relaxed);
            i += 1;
        }
        if to_read > 0 {
            self.tail
                .store(tail.wrapping_add(to_read), Ordering::Release);
        }
        to_read
    }

    /// Consumer (Core 0): discards all currently queued bytes by advancing `tail` to `head`.
    ///
    /// Safe to invoke concurrently with an active producer because only `tail` is modified.
    /// Returns the number of queued bytes discarded.
    #[inline]
    pub fn clear(&self) -> usize {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        let avail = head.wrapping_sub(tail);
        if avail > 0 {
            self.tail.store(head, Ordering::Release);
        }
        avail
    }

    /// Approximate number of bytes currently queued (`0..=N`).
    #[inline]
    pub fn len(&self) -> usize {
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        head.wrapping_sub(tail).min(N)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.len() >= N
    }

    /// Approximate free capacity in bytes (`0..=N`).
    #[inline]
    pub fn free_space(&self) -> usize {
        N.saturating_sub(self.len())
    }

    /// Total bytes dropped due to producer overflow since boot.
    #[inline]
    pub fn dropped_bytes(&self) -> u32 {
        self.dropped_bytes.load(Ordering::Acquire)
    }

    /// Number of overflow push calls since boot.
    #[inline]
    pub fn overflow_events(&self) -> u32 {
        self.overflow_events.load(Ordering::Acquire)
    }

    /// Peak occupancy in bytes observed since boot (`0..=N`).
    #[inline]
    pub fn high_water_mark(&self) -> usize {
        self.high_water_mark.load(Ordering::Acquire).min(N)
    }

    /// Returns `true` if any byte has been dropped due to overflow.
    #[inline]
    pub fn has_overflowed(&self) -> bool {
        self.dropped_bytes() > 0
    }

    /// Captures a consistent telemetry snapshot for `/v1/metrics` or `/v1/health`.
    pub fn snapshot(&self) -> McuRingStats {
        let used = self.len() as u32;
        let hwm = self.high_water_mark() as u32;
        let dropped = self.dropped_bytes();
        let events = self.overflow_events();
        McuRingStats {
            capacity: N as u32,
            used,
            high_water_mark: if used > hwm { used } else { hwm },
            dropped_bytes: dropped,
            overflow_events: events,
            overflowed: dropped > 0,
        }
    }

    /// Serializes [`Self::snapshot`] to zero-`core::fmt` JSON into `out` (omitting any `min` key).
    pub fn write_stats_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_ring_stats_json(&snap, out)
    }

    #[inline]
    fn update_high_water(&self, used: usize) {
        let prev = self.high_water_mark.load(Ordering::Relaxed);
        if used > prev {
            self.high_water_mark.store(used, Ordering::Release);
        }
    }

    #[inline]
    fn record_drop(&self, count: u32) {
        let prev_bytes = self.dropped_bytes.load(Ordering::Relaxed);
        self.dropped_bytes
            .store(prev_bytes.saturating_add(count), Ordering::Release);
        let prev_ev = self.overflow_events.load(Ordering::Relaxed);
        self.overflow_events
            .store(prev_ev.saturating_add(1), Ordering::Release);
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuRingStats`] (strictly omitting any `min`
/// keys) suitable for `/v1/metrics` and `/v1/health`.
pub fn write_ring_stats_json(stats: &McuRingStats, out: &mut [u8]) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"capacity\":")?;
    w.u32(stats.capacity)?;
    w.bytes(b",\"used\":")?;
    w.u32(stats.used)?;
    w.bytes(b",\"free\":")?;
    w.u32(stats.free_space())?;
    w.bytes(b",\"high_water_mark\":")?;
    w.u32(stats.high_water_mark)?;
    w.bytes(b",\"peak_fill_permille\":")?;
    w.u32(u32::from(stats.peak_fill_permille()))?;
    w.bytes(b",\"dropped_bytes\":")?;
    w.u32(stats.dropped_bytes)?;
    w.bytes(b",\"overflow_events\":")?;
    w.u32(stats.overflow_events)?;
    w.bytes(b",\"overflowed\":")?;
    w.bool_lit(stats.overflowed)?;
    w.byte(b'}')?;
    Ok(w.len())
}
