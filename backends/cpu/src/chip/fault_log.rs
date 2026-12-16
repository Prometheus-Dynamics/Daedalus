//! Zero-alloc fixed-capacity diagnostic fault ring buffer ([`FaultLog`]) and deterministic
//! little-endian wire codec (`tag = 0x06`, `WIRE_VERSION = 1`) for bare-metal firmware.
//!
//! Records timestamped hardware and pipeline fault events while disconnected (overwriting the
//! oldest retained entry when full while tracking lifetime `total_recorded` and `dropped` counts),
//! and drains them cleanly to the host on reconnect via [`FaultLog::encode`] or MTU-sized chunks
//! via [`FaultLog::drain_into`].

#[cfg(feature = "alloc")]
use alloc::vec::Vec;

use super::wire::{Reader, SliceWriter, TAG_FAULT_LOG, WIRE_VERSION, WireError, Write};

/// Fixed-width 16-byte diagnostic fault record (`seq`, `timestamp_us`, `subsystem`, `severity`,
/// `code`, `detail`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FaultEvent {
    /// Monotonic 1-based sequence number assigned when recorded.
    pub seq: u32,
    /// Device timestamp in microseconds when the fault occurred.
    pub timestamp_us: u32,
    /// Caller-defined subsystem identifier (e.g. sensor, bus, display, link, pipeline).
    pub subsystem: u8,
    /// Severity level (`0` = info, `1` = warn, `2` = error, `3` = critical).
    pub severity: u8,
    /// Subsystem-specific fault code.
    pub code: u16,
    /// Optional 32-bit diagnostic detail (status register, error code, frame counter, etc.).
    pub detail: u32,
}

impl FaultEvent {
    /// Exact deterministic little-endian wire size of one [`FaultEvent`] in bytes.
    pub const WIRE_LEN: usize = 16;

    /// Severity constant for informational events.
    pub const SEVERITY_INFO: u8 = 0;
    /// Severity constant for recoverable warnings.
    pub const SEVERITY_WARN: u8 = 1;
    /// Severity constant for errors.
    pub const SEVERITY_ERROR: u8 = 2;
    /// Severity constant for critical faults.
    pub const SEVERITY_CRITICAL: u8 = 3;

    /// Zeroed placeholder entry.
    pub const EMPTY: Self = Self {
        seq: 0,
        timestamp_us: 0,
        subsystem: 0,
        severity: 0,
        code: 0,
        detail: 0,
    };

    /// Writes this event as 16 deterministic little-endian bytes.
    pub fn encode(&self, out: &mut impl Write) {
        out.u32_le(self.seq);
        out.u32_le(self.timestamp_us);
        out.put(&[self.subsystem, self.severity]);
        out.u16_le(self.code);
        out.u32_le(self.detail);
    }

    /// Reads 16 deterministic little-endian bytes into a [`FaultEvent`].
    pub fn decode_from(reader: &mut Reader<'_>) -> Result<Self, WireError> {
        Ok(Self {
            seq: reader.u32_le()?,
            timestamp_us: reader.u32_le()?,
            subsystem: reader.u8()?,
            severity: reader.u8()?,
            code: reader.u16_le()?,
            detail: reader.u32_le()?,
        })
    }
}

/// Zero-alloc, fixed-capacity ring buffer of [`FaultEvent`] entries (`16 * N` bytes of entry
/// storage plus fixed ring metadata).
///
/// Constructible in a `const` / `static` with [`Self::new`]. When full, [`Self::record`]
/// overwrites the oldest retained entry and increments [`Self::dropped`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultLog<const N: usize> {
    entries: [FaultEvent; N],
    head: usize,
    len: usize,
    next_seq: u32,
    total_recorded: u32,
    dropped: u32,
}

impl<const N: usize> Default for FaultLog<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> FaultLog<N> {
    /// Fixed-width little-endian frame header size in bytes
    /// (`tag(1) + version(1) + count(2) + total_recorded(4) + dropped(4)`).
    pub const HEADER_WIRE_LEN: usize = 12;

    /// Maximum wire size in bytes when all `N` slots are encoded in a single frame.
    pub const MAX_WIRE_LEN: usize = Self::HEADER_WIRE_LEN + N * FaultEvent::WIRE_LEN;

    /// Creates an empty fault log ready for `static` or stack placement.
    pub const fn new() -> Self {
        Self {
            entries: [FaultEvent::EMPTY; N],
            head: 0,
            len: 0,
            next_seq: 1,
            total_recorded: 0,
            dropped: 0,
        }
    }

    /// Maximum number of retained events (`N`).
    #[inline]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Number of events currently retained in the ring (`0..=N`).
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub const fn is_full(&self) -> bool {
        self.len == N
    }

    /// Lifetime count of faults recorded via [`Self::record`] (saturates at `u32::MAX`).
    #[inline]
    pub const fn total_recorded(&self) -> u32 {
        self.total_recorded
    }

    /// Lifetime count of faults overwritten or discarded because the ring was full (saturates at
    /// `u32::MAX`).
    #[inline]
    pub const fn dropped(&self) -> u32 {
        self.dropped
    }

    /// Exact wire length in bytes required by [`Self::encode`] for the currently retained entries.
    #[inline]
    pub const fn wire_len(&self) -> usize {
        Self::HEADER_WIRE_LEN + self.len * FaultEvent::WIRE_LEN
    }

    /// Records a new fault event, overwriting the oldest retained entry if the ring is full.
    pub fn record(
        &mut self,
        timestamp_us: u32,
        subsystem: u8,
        severity: u8,
        code: u16,
        detail: u32,
    ) -> FaultEvent {
        let seq = self.next_seq;
        let next = self.next_seq.wrapping_add(1);
        self.next_seq = if next == 0 { 1 } else { next };
        self.total_recorded = self.total_recorded.saturating_add(1);

        let event = FaultEvent {
            seq,
            timestamp_us,
            subsystem,
            severity,
            code,
            detail,
        };
        if N == 0 {
            self.dropped = self.dropped.saturating_add(1);
            return event;
        }
        if self.len == N {
            self.entries[self.head] = event;
            self.head = (self.head + 1) % N;
            self.dropped = self.dropped.saturating_add(1);
        } else {
            let tail = (self.head + self.len) % N;
            self.entries[tail] = event;
            self.len += 1;
        }
        event
    }

    /// Returns the `index`-th retained event (`0` = oldest, `len - 1` = newest).
    #[inline]
    pub fn get(&self, index: usize) -> Option<FaultEvent> {
        if index >= self.len || N == 0 {
            return None;
        }
        Some(self.entries[(self.head + index) % N])
    }

    /// Returns the most recently recorded retained event, if any.
    #[inline]
    pub fn latest(&self) -> Option<FaultEvent> {
        if self.len == 0 {
            None
        } else {
            self.get(self.len - 1)
        }
    }

    /// Removes and returns the oldest retained event without incrementing [`Self::dropped`].
    #[inline]
    pub fn pop_oldest(&mut self) -> Option<FaultEvent> {
        if self.len == 0 || N == 0 {
            return None;
        }
        let event = self.entries[self.head];
        self.head = (self.head + 1) % N;
        self.len -= 1;
        Some(event)
    }

    /// Iterates over retained events from oldest to newest without allocating.
    #[inline]
    pub fn iter(&self) -> FaultLogIter<'_, N> {
        FaultLogIter {
            log: self,
            offset: 0,
        }
    }

    /// Clears all retained events while preserving lifetime `total_recorded`, `dropped`, and
    /// monotonic sequence numbers.
    pub fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    /// Resets retained events and lifetime counters back to a fresh [`Self::new`] state.
    pub fn reset(&mut self) {
        self.head = 0;
        self.len = 0;
        self.next_seq = 1;
        self.total_recorded = 0;
        self.dropped = 0;
    }

    /// Encodes a non-destructive deterministic little-endian frame (`tag = 0x06`) containing all
    /// currently retained events into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let count = u16::try_from(self.len).map_err(|_| WireError)?;
        if buf.len() < self.wire_len() {
            return Err(WireError);
        }
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_FAULT_LOG, WIRE_VERSION]);
        out.u16_le(count);
        out.u32_le(self.total_recorded);
        out.u32_le(self.dropped);
        for event in self.iter() {
            event.encode(&mut out);
        }
        out.finish()
    }

    /// Encodes all retained events into `buf` and clears the ring only if encoding succeeds.
    pub fn encode_and_clear(&mut self, buf: &mut [u8]) -> Result<usize, WireError> {
        let written = self.encode(buf)?;
        self.clear();
        Ok(written)
    }

    /// Encodes as many oldest retained events as fit into `buf` (at least the 12-byte header) as a
    /// `tag = 0x06` frame and pops only the encoded events from the ring.
    ///
    /// Suitable for draining a fault backlog across a smaller transport MTU on reconnect without
    /// heap allocation or dropping unsent events.
    pub fn drain_into(&mut self, buf: &mut [u8]) -> Result<usize, WireError> {
        if buf.len() < Self::HEADER_WIRE_LEN {
            return Err(WireError);
        }
        let max_fit = (buf.len() - Self::HEADER_WIRE_LEN) / FaultEvent::WIRE_LEN;
        let to_send = self.len.min(max_fit).min(usize::from(u16::MAX));
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_FAULT_LOG, WIRE_VERSION]);
        out.u16_le(to_send as u16);
        out.u32_le(self.total_recorded);
        out.u32_le(self.dropped);
        for _ in 0..to_send {
            if let Some(event) = self.pop_oldest() {
                event.encode(&mut out);
            }
        }
        out.finish()
    }
}

/// Oldest-to-newest zero-alloc iterator over retained entries in a [`FaultLog`].
#[derive(Clone, Debug)]
pub struct FaultLogIter<'a, const N: usize> {
    log: &'a FaultLog<N>,
    offset: usize,
}

impl<const N: usize> Iterator for FaultLogIter<'_, N> {
    type Item = FaultEvent;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let item = self.log.get(self.offset)?;
        self.offset += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.log.len.saturating_sub(self.offset);
        (rem, Some(rem))
    }
}

impl<const N: usize> ExactSizeIterator for FaultLogIter<'_, N> {}

/// Host-side decoded [`FaultLog`] wire report (`tag = 0x06`, `WIRE_VERSION = 1`).
#[cfg(feature = "alloc")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultLogReport {
    pub total_recorded: u32,
    pub dropped: u32,
    pub events: Vec<FaultEvent>,
}

/// Decodes a deterministic little-endian [`FaultLog`] wire frame (`tag = 0x06`) produced by
/// [`FaultLog::encode`], [`FaultLog::encode_and_clear`], or [`FaultLog::drain_into`].
#[cfg(feature = "alloc")]
pub fn decode_fault_log(frame: &[u8]) -> Result<FaultLogReport, WireError> {
    let mut reader = Reader::new(frame);
    let tag = reader.u8()?;
    let version = reader.u8()?;
    let count = usize::from(reader.u16_le()?);
    let total_recorded = reader.u32_le()?;
    let dropped = reader.u32_le()?;
    if tag != TAG_FAULT_LOG || version != WIRE_VERSION {
        return Err(WireError);
    }
    let expected_body = count.checked_mul(FaultEvent::WIRE_LEN).ok_or(WireError)?;
    if reader.rest().len() != expected_body {
        return Err(WireError);
    }
    let mut events = Vec::with_capacity(count);
    for _ in 0..count {
        events.push(FaultEvent::decode_from(&mut reader)?);
    }
    reader.finish()?;
    Ok(FaultLogReport {
        total_recorded,
        dropped,
        events,
    })
}
