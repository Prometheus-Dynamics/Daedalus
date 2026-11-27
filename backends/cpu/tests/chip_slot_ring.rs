//! Lock-free, zero-alloc SPSC `SlotRing<N>` tests, including a 2-thread overwrite-oldest stress
//! test verifying exact slot conservation (zero leaks, zero duplicates, monotonic FIFO order).

#![cfg(feature = "chip")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::SlotRing;

#[test]
fn fifo_wraparound_full_u16_range_and_zero_alloc() {
    static RING: SlotRing<4> = SlotRing::new();
    assert_eq!(RING.capacity(), 4);
    assert!(RING.is_empty());
    assert!(!RING.is_full());

    let ((), allocated) = counted(|| {
        // Every u16 value including 0 and u16::MAX round-trips cleanly.
        assert_eq!(RING.try_push(0), Ok(()));
        assert_eq!(RING.try_push(1), Ok(()));
        assert_eq!(RING.try_push(42), Ok(()));
        assert_eq!(RING.try_push(u16::MAX), Ok(()));
        assert!(RING.is_full());
        assert_eq!(RING.len(), 4);
        assert_eq!(RING.try_push(99), Err(99));

        assert_eq!(RING.try_pop(), Some(0));
        assert_eq!(RING.try_pop(), Some(1));
        assert_eq!(RING.try_push(100), Ok(()));
        assert_eq!(RING.try_push(101), Ok(()));
        assert_eq!(RING.try_pop(), Some(42));
        assert_eq!(RING.try_pop(), Some(u16::MAX));
        assert_eq!(RING.try_pop(), Some(100));
        assert_eq!(RING.try_pop(), Some(101));
        assert_eq!(RING.try_pop(), None);
        assert!(RING.is_empty());
    });
    assert_eq!(allocated, 0);
}

#[test]
fn push_overwrite_evicts_oldest_and_pop_latest_recycles_stale_slots() {
    let mut ring = SlotRing::<3>::new();
    let ((), allocated) = counted(|| {
        assert_eq!(ring.push_overwrite(10), None);
        assert_eq!(ring.push_overwrite(11), None);
        assert_eq!(ring.push_overwrite(12), None);
        assert_eq!(ring.overwritten(), 0);

        // Ring is full: pushing 13 evicts oldest (10), pushing 14 evicts 11.
        assert_eq!(ring.push_overwrite(13), Some(10));
        assert_eq!(ring.push_overwrite(14), Some(11));
        assert_eq!(ring.overwritten(), 2);

        // pop_latest_with returns newest (14) and yields skipped 12, 13 in FIFO order.
        let mut dropped = [0u16; 4];
        let mut dropped_len = 0usize;
        let latest = ring.pop_latest_with(|slot| {
            dropped[dropped_len] = slot;
            dropped_len += 1;
        });
        assert_eq!(latest, Some(14));
        assert_eq!(&dropped[..dropped_len], &[12, 13]);
        assert!(ring.is_empty());

        // Exclusive-borrow overwrite helper works identically.
        assert_eq!(ring.push_overwrite_mut(1), None);
        assert_eq!(ring.push_overwrite_mut(2), None);
        assert_eq!(ring.push_overwrite_mut(3), None);
        assert_eq!(ring.push_overwrite_mut(4), Some(1));
        assert_eq!(ring.try_pop(), Some(2));
        ring.reset();
        assert!(ring.is_empty());
        assert_eq!(ring.overwritten(), 0);
    });
    assert_eq!(allocated, 0);
}

#[test]
fn two_thread_spsc_push_overwrite_conserves_every_slot_without_loss_or_duplicates() {
    // Models Core 0 capture pushing slot indices 0..SLOTS through a 4-deep SPSC `ready` ring to a
    // slower Core 1 consumer, while Core 1 returns consumed slots via a second SPSC `returned` ring.
    // Displaced slots from `push_overwrite` go straight back into Core 0's local free stack.
    const TOTAL_FRAMES: u32 = 100_000;
    const SLOTS: usize = 8;

    let ready = Arc::new(SlotRing::<4>::new());
    let returned = Arc::new(SlotRing::<SLOTS>::new());
    let done = Arc::new(AtomicBool::new(false));

    let c_ready = Arc::clone(&ready);
    let c_returned = Arc::clone(&returned);
    let c_done = Arc::clone(&done);
    let consumer = thread::spawn(move || {
        let mut popped = 0u32;
        loop {
            if let Some(slot) = c_ready.try_pop() {
                assert!(usize::from(slot) < SLOTS);
                popped += 1;
                c_returned
                    .try_push(slot)
                    .expect("returned ring has capacity SLOTS");
            } else if c_done.load(Ordering::Acquire) {
                while let Some(slot) = c_ready.try_pop() {
                    assert!(usize::from(slot) < SLOTS);
                    popped += 1;
                    c_returned
                        .try_push(slot)
                        .expect("returned ring has capacity SLOTS");
                }
                break;
            } else {
                thread::yield_now();
            }
        }
        popped
    });

    let mut local_free: Vec<u16> = (0..SLOTS as u16).collect();
    let mut evicted_count = 0u32;
    for _ in 0..TOTAL_FRAMES {
        // Acquire a free slot from local pool or returned ring.
        let slot = loop {
            if let Some(s) = local_free.pop() {
                break s;
            }
            if let Some(s) = returned.try_pop() {
                break s;
            }
            thread::yield_now();
        };
        if let Some(old) = ready.push_overwrite(slot) {
            evicted_count += 1;
            local_free.push(old);
        }
    }
    done.store(true, Ordering::Release);
    let popped_count = consumer.join().unwrap();

    while let Some(s) = returned.try_pop() {
        local_free.push(s);
    }

    // Exact slot conservation: every single pushed frame was either consumed or evicted.
    assert_eq!(popped_count + evicted_count, TOTAL_FRAMES);
    assert_eq!(evicted_count, ready.overwritten());
    assert!(ready.is_empty());

    // All SLOTS distinct buffer ids must be accounted for with zero duplicates and zero leaks.
    assert_eq!(local_free.len(), SLOTS);
    let mut seen = [false; SLOTS];
    for s in local_free {
        assert!(!seen[usize::from(s)], "duplicate slot id {s}");
        seen[usize::from(s)] = true;
    }
}
