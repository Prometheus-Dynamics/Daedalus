//! Wait-free, 4-byte, heap-free 3-buffer latest-frame mailbox for bare-metal producer/consumer
//! handoff (e.g. DMA camera ISR / Core 0 capture -> Core 1 vision -> display VDMA).
//!
//! Three buffer indices (`0`, `1`, `2`) are partitioned at every instant:
//! - Writer exclusively owns `back` (initially `0`).
//! - Shared mailbox [`TripleSlot`] holds `ready` (initially `1`) and a `fresh` bit in one
//!   [`AtomicU32`] (4 bytes RAM).
//! - Reader exclusively owns `front` (initially `2`).
//!
//! On 32-bit atomic CAS targets (`riscv32imac`, `riscv32imafc`, `xtensa-esp32s3`, `thumbv7em`,
//! host), both [`TripleWriter::publish`] and [`TripleReader::acquire_latest`] complete in a
//! single wait-free `swap(AcqRel)` with zero loops, zero `Mutex`, and zero `unsafe`. On no-CAS
//! targets (`riscv32imc`, `thumbv6m`), exclusive-borrow [`TripleSlot::publish_mut`] and
//! [`TripleSlot::acquire_latest_mut`] provide the same state machine with pure loads/stores.

use core::sync::atomic::{AtomicU32, Ordering};

const SLOT_MASK: u32 = 0b11;
const FRESH_BIT: u32 = 1 << 2;

const INITIAL_BACK: u8 = 0;
const INITIAL_READY: u32 = 1;
const INITIAL_FRONT: u8 = 2;

/// Wait-free 3-buffer latest-frame mailbox occupying exactly 4 bytes (`AtomicU32`).
///
/// Construct in a `static` with [`Self::new`], then hand [`TripleWriter::new`] to the single
/// producer and [`TripleReader::new`] to the single consumer (or call [`Self::split`]).
pub struct TripleSlot {
    state: AtomicU32,
}

impl Default for TripleSlot {
    fn default() -> Self {
        Self::new()
    }
}

impl TripleSlot {
    /// Creates a mailbox with `back = 0`, `ready = 1` (stale), `front = 2`.
    pub const fn new() -> Self {
        Self {
            state: AtomicU32::new(INITIAL_READY),
        }
    }

    /// Splits a shared mailbox reference into its single producer and single consumer handles.
    ///
    /// Call at most once per [`TripleSlot`] lifecycle so writer (`back = 0`) and reader
    /// (`front = 2`) keep disjoint slot ownership.
    pub const fn split(&self) -> (TripleWriter<'_>, TripleReader<'_>) {
        (TripleWriter::new(self), TripleReader::new(self))
    }

    /// Returns `true` if the producer has published a frame that the reader has not acquired yet.
    #[inline]
    pub fn is_fresh(&self) -> bool {
        (self.state.load(Ordering::Acquire) & FRESH_BIT) != 0
    }

    /// Inspects the slot index currently parked in the mailbox (`0`, `1`, or `2`).
    #[inline]
    pub fn ready_slot(&self) -> u8 {
        (self.state.load(Ordering::Acquire) & SLOT_MASK) as u8
    }

    /// Resets the mailbox to `ready = 1` (stale) when exclusively borrowed.
    pub fn reset(&mut self) {
        self.state.store(INITIAL_READY, Ordering::Relaxed);
    }

    /// Wait-free producer swap (32-bit atomic targets): publishes `*back` as the new ready slot
    /// with the fresh bit set and replaces `*back` with the previously parked slot.
    ///
    /// Returns `true` if a previously unpublished-to-reader frame was superseded.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn publish_with(&self, back: &mut u8) -> bool {
        debug_assert!(*back < 3);
        let prev = self
            .state
            .swap(FRESH_BIT | u32::from(*back), Ordering::AcqRel);
        *back = (prev & SLOT_MASK) as u8;
        (prev & FRESH_BIT) != 0
    }

    /// Wait-free consumer swap (32-bit atomic targets): if a newer frame is ready, swaps `*front`
    /// into the mailbox (clearing the fresh bit) and returns `Some(new_front)`.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn acquire_latest_with(&self, front: &mut u8) -> Option<u8> {
        debug_assert!(*front < 3);
        if (self.state.load(Ordering::Acquire) & FRESH_BIT) == 0 {
            return None;
        }
        let prev = self.state.swap(u32::from(*front), Ordering::AcqRel);
        let next = (prev & SLOT_MASK) as u8;
        *front = next;
        Some(next)
    }

    /// Exclusive-borrow publish helper (works on every target including no-CAS MCUs).
    #[inline]
    pub fn publish_mut(&mut self, back: &mut u8) -> bool {
        debug_assert!(*back < 3);
        let prev = self.state.load(Ordering::Relaxed);
        self.state
            .store(FRESH_BIT | u32::from(*back), Ordering::Relaxed);
        *back = (prev & SLOT_MASK) as u8;
        (prev & FRESH_BIT) != 0
    }

    /// Exclusive-borrow acquire helper (works on every target including no-CAS MCUs).
    #[inline]
    pub fn acquire_latest_mut(&mut self, front: &mut u8) -> Option<u8> {
        debug_assert!(*front < 3);
        let prev = self.state.load(Ordering::Relaxed);
        if (prev & FRESH_BIT) == 0 {
            return None;
        }
        self.state.store(u32::from(*front), Ordering::Relaxed);
        let next = (prev & SLOT_MASK) as u8;
        *front = next;
        Some(next)
    }
}

/// Producer handle for a [`TripleSlot`]. Owns one private back buffer index (`0`, `1`, or `2`).
pub struct TripleWriter<'a> {
    slot: &'a TripleSlot,
    back: u8,
    published: u32,
    overwritten: u32,
}

impl<'a> TripleWriter<'a> {
    /// Creates the producer handle (`back = 0`) bound to a freshly initialized [`TripleSlot`].
    pub const fn new(slot: &'a TripleSlot) -> Self {
        Self {
            slot,
            back: INITIAL_BACK,
            published: 0,
            overwritten: 0,
        }
    }

    /// Buffer index (`0..3`) currently owned exclusively by the writer.
    #[inline]
    pub const fn back(&self) -> u8 {
        self.back
    }

    /// Underlying shared mailbox.
    #[inline]
    pub const fn mailbox(&self) -> &'a TripleSlot {
        self.slot
    }

    /// Total number of frames published by this writer.
    #[inline]
    pub const fn published(&self) -> u32 {
        self.published
    }

    /// Number of previously published frames superseded before the reader acquired them.
    #[inline]
    pub const fn overwritten(&self) -> u32 {
        self.overwritten
    }

    /// Atomically publishes the current back buffer and swaps in the next writable back buffer.
    ///
    /// Wait-free (one atomic `swap`, never blocks). Returns `true` if an unconsumed frame was
    /// superseded.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn publish(&mut self) -> bool {
        let superseded = self.slot.publish_with(&mut self.back);
        self.published = self.published.wrapping_add(1);
        if superseded {
            self.overwritten = self.overwritten.wrapping_add(1);
        }
        superseded
    }
}

/// Consumer handle for a [`TripleSlot`]. Owns one private front buffer index (`0`, `1`, or `2`).
pub struct TripleReader<'a> {
    slot: &'a TripleSlot,
    front: u8,
    acquired: u32,
}

impl<'a> TripleReader<'a> {
    /// Creates the consumer handle (`front = 2`) bound to a freshly initialized [`TripleSlot`].
    pub const fn new(slot: &'a TripleSlot) -> Self {
        Self {
            slot,
            front: INITIAL_FRONT,
            acquired: 0,
        }
    }

    /// Buffer index (`0..3`) currently owned exclusively by the reader.
    #[inline]
    pub const fn current(&self) -> u8 {
        self.front
    }

    /// Underlying shared mailbox.
    #[inline]
    pub const fn mailbox(&self) -> &'a TripleSlot {
        self.slot
    }

    /// Total number of fresh frames acquired by this reader.
    #[inline]
    pub const fn acquired(&self) -> u32 {
        self.acquired
    }

    /// If a newer frame has been published, atomically swaps it into [`Self::current`] and
    /// returns `Some(slot_index)`. Otherwise returns `None` without modifying the mailbox.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn acquire_latest(&mut self) -> Option<u8> {
        let next = self.slot.acquire_latest_with(&mut self.front)?;
        self.acquired = self.acquired.wrapping_add(1);
        Some(next)
    }
}
