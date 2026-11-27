//! Zero-unsafe N-worker `EpochDispatch` barrier tests, including epoch wraparound and a 4-thread
//! 1,000,000-epoch stress proof verifying release/acquire ordering and exact completion counts
//! across varying `active_workers` (0, 1, 2, 3).

#![cfg(feature = "chip")]

use core::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{EpochDispatch, PollEpoch};

#[test]
fn epoch_dispatch_is_8_bytes_const_zero_alloc_and_handles_wraparound() {
    assert_eq!(size_of::<EpochDispatch>(), 8);

    static DISPATCH: EpochDispatch = EpochDispatch::new();
    assert_eq!(DISPATCH.epoch(), 0);
    assert_eq!(DISPATCH.active_workers(), 0);
    assert!(!DISPATCH.is_stopped());

    // Start 3 epochs before the 25-bit wraparound boundary to test wrap -> 0 cleanly.
    let mut wrapped = EpochDispatch::with_initial_epoch(EpochDispatch::EPOCH_MODULUS - 3);
    let mut w0_epoch = wrapped.epoch();
    let mut w1_epoch = wrapped.epoch();

    let ((), allocated) = counted(|| {
        // active_workers = 0 returns immediately from wait_done().
        let e = wrapped.dispatch(0);
        assert_eq!(e, EpochDispatch::EPOCH_MODULUS - 2);
        wrapped.wait_done();
        assert_eq!(wrapped.poll_epoch(0, &mut w0_epoch), PollEpoch::Idle);

        // Cross the wraparound boundary cleanly over 4 consecutive epochs.
        let mut expected_epochs = [EpochDispatch::EPOCH_MODULUS - 1, 0, 1, 2];
        for (step, expected) in expected_epochs.iter_mut().enumerate() {
            let active = if step % 2 == 0 { 1 } else { 2 };
            let published = wrapped.dispatch(active);
            assert_eq!(published, *expected);
            assert_eq!(wrapped.poll_epoch(0, &mut w0_epoch), PollEpoch::Run);
            wrapped.mark_done();
            if active == 2 {
                assert_eq!(wrapped.poll_epoch(1, &mut w1_epoch), PollEpoch::Run);
                wrapped.mark_done();
            } else {
                assert_eq!(wrapped.poll_epoch(1, &mut w1_epoch), PollEpoch::Idle);
            }
            wrapped.wait_done();
        }

        wrapped.stop();
        assert!(wrapped.is_stopped());
        assert_eq!(wrapped.poll_epoch(0, &mut w0_epoch), PollEpoch::Stopped);
        assert!(!wrapped.wait_epoch(1, &mut w1_epoch));
        wrapped.reset();
        assert_eq!(wrapped.epoch(), 0);
        assert!(!wrapped.is_stopped());
    });
    assert_eq!(allocated, 0);
}

#[test]
fn four_thread_one_million_epochs_preserve_ordering_and_exact_completion_counts() {
    const TOTAL_EPOCHS: u64 = 1_000_000;
    const WORKERS: usize = 3;

    struct Shared {
        barrier: EpochDispatch,
        /// Payload written by primary before `dispatch` (Relaxed: synchronized purely by barrier).
        input_epoch: AtomicU64,
        /// Per-worker output written before `mark_done` (Relaxed: synchronized purely by barrier).
        outputs: [AtomicU64; WORKERS],
    }

    let shared = Arc::new(Shared {
        barrier: EpochDispatch::new(),
        input_epoch: AtomicU64::new(0),
        outputs: [const { AtomicU64::new(0) }; WORKERS],
    });

    let mut handles = Vec::with_capacity(WORKERS);
    for worker_id in 0..WORKERS {
        let s = Arc::clone(&shared);
        handles.push(thread::spawn(move || {
            let mut last_epoch = 0u32;
            let mut executed = 0u64;
            while s.barrier.wait_epoch(worker_id as u32, &mut last_epoch) {
                let tag = s.input_epoch.load(Ordering::Relaxed);
                s.outputs[worker_id].store(
                    tag.wrapping_mul(31).wrapping_add(worker_id as u64 + 1),
                    Ordering::Relaxed,
                );
                executed += 1;
                s.barrier.mark_done();
            }
            executed
        }));
    }

    let mut expected_runs = [0u64; WORKERS];
    for seq in 1..=TOTAL_EPOCHS {
        // Cycle active secondary workers across 1, 2, 3, 1, 2, 3, 0, ...
        let active: u32 = match seq % 7 {
            0 => 0,
            1 | 4 => 1,
            2 | 5 => 2,
            _ => 3,
        };
        shared.input_epoch.store(seq, Ordering::Relaxed);
        shared.barrier.dispatch(active);
        shared.barrier.wait_done();

        for (w, expected_count) in expected_runs.iter_mut().enumerate().take(active as usize) {
            *expected_count += 1;
            let got = shared.outputs[w].load(Ordering::Relaxed);
            let want = seq.wrapping_mul(31).wrapping_add(w as u64 + 1);
            assert_eq!(got, want, "ordering mismatch on epoch {seq}, worker {w}");
        }
    }

    shared.barrier.stop();
    for (w, handle) in handles.into_iter().enumerate() {
        let executed = handle.join().unwrap();
        assert_eq!(
            executed, expected_runs[w],
            "worker {w} completion count mismatch"
        );
    }
}
