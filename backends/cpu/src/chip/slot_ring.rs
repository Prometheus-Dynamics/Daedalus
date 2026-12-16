//! Lock-free, heap-free SPSC ring of `u16` slot indices for bare-metal producer/consumer handoff
//! (e.g. DMA ISR -> main loop or Core 0 capture -> Core 1 vision).
//!
//! Uses only `core::sync::atomic::AtomicU32` with zero `unsafe` and zero third-party crates:
//! - [`SlotRing::try_push`], [`SlotRing::try_pop`], and [`SlotRing::pop_latest_with`] work on
//!   every target, including no-CAS MCUs (`riscv32imc`, `thumbv6m`).
//! - [`SlotRing::push_overwrite`] (drop-oldest eviction returning the displaced slot index so
//!   buffers are never leaked) is available on all 32-bit atomic CAS targets (`riscv32imac`,
//!   `riscv32imafc`, `xtensa-esp32s3`, `thumbv7em`, host).

use core::sync::atomic::{AtomicU32, Ordering};

const EMPTY: u32 = 0;
const OCCUPIED_BIT: u32 = 1 << 16;
const SEQ_MASK: u32 = 0x7fff;

#[inline]
const fn pack(seq: u32, slot: u16) -> u32 {
    ((seq & SEQ_MASK) << 17) | OCCUPIED_BIT | (slot as u32)
}

#[cfg(target_has_atomic = "32")]
#[inline]
const fn matches_seq(cell: u32, seq: u32) -> bool {
    (cell & OCCUPIED_BIT) != 0 && (cell >> 17) == (seq & SEQ_MASK)
}

#[inline]
const fn unpack_slot(cell: u32) -> u16 {
    (cell & 0xffff) as u16
}

/// Lock-free, heap-free SPSC ring of `u16` slot indices (`1 <= N <= 16_384`).
///
/// Constructible in a `const` / `static` with [`Self::new`]. Safe to share across a single
/// producer and single consumer via `&SlotRing<N>` (zero `Mutex`, zero `unsafe`).
pub struct SlotRing<const N: usize> {
    head: AtomicU32,
    tail: AtomicU32,
    overwritten: AtomicU32,
    slots: [AtomicU32; N],
}

impl<const N: usize> Default for SlotRing<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> SlotRing<N> {
    /// Creates an empty ring. `const fn` so the ring can live directly in a `static`.
    pub const fn new() -> Self {
        // Keep `N` well below the 15-bit sequence period (`32_768`) so `(h + N) & SEQ_MASK != h & SEQ_MASK`.
        const {
            assert!(N <= 16_384, "SlotRing capacity N must be <= 16384");
        }
        Self {
            head: AtomicU32::new(0),
            tail: AtomicU32::new(0),
            overwritten: AtomicU32::new(0),
            slots: [const { AtomicU32::new(EMPTY) }; N],
        }
    }

    pub const fn capacity(&self) -> usize {
        N
    }

    /// Approximate number of queued slots (exact when quiescent).
    #[inline]
    pub fn len(&self) -> usize {
        let t = self.tail.load(Ordering::Acquire);
        let h = self.head.load(Ordering::Acquire);
        (t.wrapping_sub(h) as usize).min(N)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        N == 0 || self.len() >= N
    }

    /// Total number of slots evicted by overwrite operations since creation or [`Self::reset`].
    #[inline]
    pub fn overwritten(&self) -> u32 {
        self.overwritten.load(Ordering::Relaxed)
    }

    /// Resets the ring when exclusively borrowed (no concurrent producer/consumer).
    pub fn reset(&mut self) {
        self.head.store(0, Ordering::Relaxed);
        self.tail.store(0, Ordering::Relaxed);
        self.overwritten.store(0, Ordering::Relaxed);
        for cell in &mut self.slots {
            cell.store(EMPTY, Ordering::Relaxed);
        }
    }

    /// Producer: pushes `slot` if space is available, or returns `Err(slot)` if the ring is full.
    ///
    /// Uses only atomic loads/stores (lock-free and wait-free on every target, including no-CAS
    /// targets such as `riscv32imc` and `thumbv6m`).
    #[inline]
    pub fn try_push(&self, slot: u16) -> Result<(), u16> {
        if N == 0 {
            return Err(slot);
        }
        let t = self.tail.load(Ordering::Relaxed);
        let h = self.head.load(Ordering::Acquire);
        if t.wrapping_sub(h) >= N as u32 {
            return Err(slot);
        }
        self.slots[(t as usize) % N].store(pack(t, slot), Ordering::Release);
        self.tail.store(t.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Producer (32-bit atomic CAS targets): pushes `slot`, atomically evicting and returning the
    /// oldest unconsumed slot if the ring was full so capture never stalls and buffers never leak.
    ///
    /// Returns `None` if space was free (or the consumer popped the oldest slot concurrently), or
    /// `Some(evicted_slot)` if the producer displaced an unconsumed slot.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn push_overwrite(&self, slot: u16) -> Option<u16> {
        if N == 0 {
            return Some(slot);
        }
        let t = self.tail.load(Ordering::Relaxed);
        let h = self.head.load(Ordering::Acquire);
        let mut evicted = None;
        if t.wrapping_sub(h) >= N as u32 {
            let idx = (h as usize) % N;
            let cell = self.slots[idx].load(Ordering::Acquire);
            if matches_seq(cell, h)
                && self.slots[idx]
                    .compare_exchange(cell, EMPTY, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                evicted = Some(unpack_slot(cell));
                let prev = self.overwritten.load(Ordering::Relaxed);
                self.overwritten
                    .store(prev.wrapping_add(1), Ordering::Relaxed);
            }
            let _ = self.head.compare_exchange(
                h,
                h.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
        self.slots[(t as usize) % N].store(pack(t, slot), Ordering::Release);
        self.tail.store(t.wrapping_add(1), Ordering::Release);
        evicted
    }

    /// Exclusive-borrow overwrite-oldest helper (works on every target including no-CAS MCUs).
    #[inline]
    pub fn push_overwrite_mut(&mut self, slot: u16) -> Option<u16> {
        if N == 0 {
            return Some(slot);
        }
        let t = self.tail.load(Ordering::Relaxed);
        let h = self.head.load(Ordering::Relaxed);
        let mut evicted = None;
        if t.wrapping_sub(h) >= N as u32 {
            let idx = (h as usize) % N;
            let cell = self.slots[idx].load(Ordering::Relaxed);
            evicted = Some(unpack_slot(cell));
            self.slots[idx].store(EMPTY, Ordering::Relaxed);
            self.head.store(h.wrapping_add(1), Ordering::Relaxed);
            let prev = self.overwritten.load(Ordering::Relaxed);
            self.overwritten
                .store(prev.wrapping_add(1), Ordering::Relaxed);
        }
        self.slots[(t as usize) % N].store(pack(t, slot), Ordering::Relaxed);
        self.tail.store(t.wrapping_add(1), Ordering::Relaxed);
        evicted
    }

    /// Consumer: pops the oldest queued slot, or `None` if empty.
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn try_pop(&self) -> Option<u16> {
        if N == 0 {
            return None;
        }
        loop {
            let h = self.head.load(Ordering::Acquire);
            let t = self.tail.load(Ordering::Acquire);
            if h == t {
                return None;
            }
            let idx = (h as usize) % N;
            let cell = self.slots[idx].load(Ordering::Acquire);
            if matches_seq(cell, h) {
                if self.slots[idx]
                    .compare_exchange(cell, EMPTY, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    let _ = self.head.compare_exchange(
                        h,
                        h.wrapping_add(1),
                        Ordering::Release,
                        Ordering::Relaxed,
                    );
                    return Some(unpack_slot(cell));
                }
            } else {
                // Producer evicted `h` (or already advanced `head`); help advance past `h`.
                let _ = self.head.compare_exchange(
                    h,
                    h.wrapping_add(1),
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
        }
    }

    /// Consumer (no-CAS targets): pops the oldest queued slot using pure atomic loads/stores.
    #[cfg(not(target_has_atomic = "32"))]
    #[inline]
    pub fn try_pop(&self) -> Option<u16> {
        if N == 0 {
            return None;
        }
        let h = self.head.load(Ordering::Relaxed);
        let t = self.tail.load(Ordering::Acquire);
        if h == t {
            return None;
        }
        let idx = (h as usize) % N;
        let cell = self.slots[idx].load(Ordering::Acquire);
        self.slots[idx].store(EMPTY, Ordering::Relaxed);
        self.head.store(h.wrapping_add(1), Ordering::Release);
        Some(unpack_slot(cell))
    }

    /// Consumer: drains any stale slots and returns the newest available slot, invoking `on_drop`
    /// for each skipped older slot so callers can return skipped buffers to their free pool.
    #[inline]
    pub fn pop_latest_with(&self, mut on_drop: impl FnMut(u16)) -> Option<u16> {
        let mut latest = self.try_pop()?;
        while let Some(newer) = self.try_pop() {
            on_drop(latest);
            latest = newer;
        }
        Some(latest)
    }
}
