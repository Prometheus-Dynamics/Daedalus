//! Wait-free 4-byte `TripleSlot` latest-frame mailbox tests, including a 2-thread 1,000,000-swap
//! stress proof verifying writer and reader never hold the same slot simultaneously.

#![cfg(feature = "chip")]

use core::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::thread;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{TripleReader, TripleSlot, TripleWriter};

#[test]
fn triple_slot_is_4_bytes_const_constructible_and_zero_alloc() {
    assert_eq!(size_of::<TripleSlot>(), 4);

    static MAILBOX: TripleSlot = TripleSlot::new();
    assert!(!MAILBOX.is_fresh());
    assert_eq!(MAILBOX.ready_slot(), 1);

    let ((), allocated) = counted(|| {
        let (mut writer, mut reader) = MAILBOX.split();
        assert_eq!(writer.back(), 0);
        assert_eq!(reader.current(), 2);
        assert_eq!(reader.acquire_latest(), None);

        // First publish moves slot 0 -> ready, writer gets 1; nothing superseded.
        assert!(!writer.publish());
        assert_eq!(writer.back(), 1);
        assert_eq!(writer.published(), 1);
        assert_eq!(writer.overwritten(), 0);
        assert!(MAILBOX.is_fresh());

        // Second publish before reader consumes supersedes slot 0 -> writer gets 0 back.
        assert!(writer.publish());
        assert_eq!(writer.back(), 0);
        assert_eq!(writer.published(), 2);
        assert_eq!(writer.overwritten(), 1);

        // Reader acquires latest (slot 1), parking slot 2 in mailbox.
        assert_eq!(reader.acquire_latest(), Some(1));
        assert_eq!(reader.current(), 1);
        assert_eq!(reader.acquired(), 1);
        assert!(!MAILBOX.is_fresh());
        assert_eq!(reader.acquire_latest(), None);

        // All three indices are still a permutation of {0, 1, 2}.
        let mut seen = [false; 3];
        seen[usize::from(writer.back())] = true;
        seen[usize::from(MAILBOX.ready_slot())] = true;
        seen[usize::from(reader.current())] = true;
        assert_eq!(seen, [true, true, true]);
    });
    assert_eq!(allocated, 0);

    // Exclusive-borrow helpers work identically (also available on no-CAS targets).
    let mut local = TripleSlot::new();
    let mut back = 0u8;
    let mut front = 2u8;
    assert!(!local.publish_mut(&mut back));
    assert_eq!(back, 1);
    assert_eq!(local.acquire_latest_mut(&mut front), Some(0));
    assert_eq!(front, 0);
    assert_eq!(local.acquire_latest_mut(&mut front), None);
    local.reset();
    assert!(!local.is_fresh());
    assert_eq!(local.ready_slot(), 1);
}

#[test]
fn two_thread_one_million_swaps_never_collide_and_stay_strictly_monotonic() {
    const TOTAL_SWAPS: u64 = 1_000_000;

    struct Bench {
        mailbox: TripleSlot,
        /// Active-holder reference count per slot (`0` or `1`; `>= 2` means collision!).
        holders: [AtomicU8; 3],
        /// Payload sequence stored in each buffer slot.
        payload: [AtomicU64; 3],
        done: AtomicBool,
    }

    let bench = Arc::new(Bench {
        mailbox: TripleSlot::new(),
        holders: [const { AtomicU8::new(0) }; 3],
        payload: [const { AtomicU64::new(0) }; 3],
        done: AtomicBool::new(false),
    });

    let r_bench = Arc::clone(&bench);
    let reader_thread = thread::spawn(move || {
        let mut reader = TripleReader::new(&r_bench.mailbox);
        let mut last_seq = 0u64;
        loop {
            if let Some(slot) = reader.acquire_latest() {
                let idx = usize::from(slot);
                let prev = r_bench.holders[idx].fetch_add(1, Ordering::AcqRel);
                assert_eq!(prev, 0, "reader/writer collision on slot {idx}");

                let seq = r_bench.payload[idx].load(Ordering::Relaxed);
                assert!(
                    seq > last_seq,
                    "stale or torn frame: got seq {seq} after {last_seq}"
                );
                last_seq = seq;

                let after = r_bench.holders[idx].fetch_sub(1, Ordering::AcqRel);
                assert_eq!(
                    after, 1,
                    "reader/writer collision during read on slot {idx}"
                );
            } else if r_bench.done.load(Ordering::Acquire) {
                if let Some(slot) = reader.acquire_latest() {
                    let idx = usize::from(slot);
                    let seq = r_bench.payload[idx].load(Ordering::Relaxed);
                    assert!(seq > last_seq);
                    last_seq = seq;
                }
                break;
            } else {
                thread::yield_now();
            }
        }
        (reader.acquired(), last_seq)
    });

    let mut writer = TripleWriter::new(&bench.mailbox);
    for seq in 1..=TOTAL_SWAPS {
        let idx = usize::from(writer.back());
        let prev = bench.holders[idx].fetch_add(1, Ordering::AcqRel);
        assert_eq!(prev, 0, "writer/reader collision on slot {idx}");

        bench.payload[idx].store(seq, Ordering::Relaxed);

        let after = bench.holders[idx].fetch_sub(1, Ordering::AcqRel);
        assert_eq!(
            after, 1,
            "writer/reader collision during write on slot {idx}"
        );

        writer.publish();
    }
    bench.done.store(true, Ordering::Release);

    let (acquired, last_seq) = reader_thread.join().unwrap();
    assert_eq!(writer.published() as u64, TOTAL_SWAPS);
    assert!(acquired > 0);
    assert_eq!(last_seq, TOTAL_SWAPS);
    // Every published frame was either acquired by reader or overwritten (minus at most 0 left fresh).
    assert_eq!(
        u64::from(acquired) + u64::from(writer.overwritten()),
        TOTAL_SWAPS
    );
}
