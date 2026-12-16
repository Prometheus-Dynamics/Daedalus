//! Serializes flushing `wgpu::Queue::write_buffer` staging writes before raw Vulkan submits.
//!
//! `Queue::write_buffer` only reaches the device when wgpu's queue submits, so a raw Vulkan
//! submit (such as a chained compute region) calls [`WriteFlush::flush`] first. A monotonic
//! generation pair (`write_gen` / `flushed_gen`) checked and advanced inside the device's
//! [`SubmitLock`] guarantees:
//!
//! - a second thread entering `flush` while a first thread's `queue.submit([])` is still in
//!   flight waits on `SubmitLock` instead of returning early and overtaking the staging copy, and
//! - a concurrent `note_write` arriving during an in-flight flush advances `write_gen` past the
//!   snapshot `flushed_gen` will store, so the newer write is never lost.

use std::sync::atomic::{AtomicU64, Ordering};

use daedalus_vk_sys::SubmitLock;

/// Bytes the queue may hold for writing before it is submitted. A 16 MiB write alone is over the
/// budget, so it is submitted with the write that made it.
pub(crate) const WRITE_BUDGET: u64 = 8 << 20;

#[derive(Default)]
pub(crate) struct WriteFlush {
    write_gen: AtomicU64,
    flushed_gen: AtomicU64,
    unsent_bytes: AtomicU64,
}

impl WriteFlush {
    /// Notes that `bytes` were given to `Queue::write_buffer`, and reports whether pending bytes
    /// reached [`WRITE_BUDGET`] and should be flushed now.
    pub(crate) fn note_write(&self, bytes: u64) -> bool {
        self.write_gen.fetch_add(1, Ordering::Release);
        let total = self.unsent_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        total >= WRITE_BUDGET
    }

    /// Whether any `write_buffer` call has not yet completed its flushing submit.
    pub(crate) fn has_unsent(&self) -> bool {
        let target = self.write_gen.load(Ordering::Acquire);
        self.flushed_gen.load(Ordering::Acquire) < target
    }

    /// Ensures every `note_write` completed before this call has been submitted under
    /// `submit_lock`, calling `submit` once if needed.
    pub(crate) fn flush(&self, submit_lock: &SubmitLock, submit: impl FnOnce()) {
        if !self.has_unsent() {
            return;
        }
        let _held = submit_lock.lock();
        let current = self.write_gen.load(Ordering::Acquire);
        if self.flushed_gen.load(Ordering::Acquire) < current {
            self.unsent_bytes.store(0, Ordering::Release);
            submit();
            self.flushed_gen.store(current, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    use super::*;

    #[test]
    fn flush_blocks_second_caller_until_in_flight_submit_completes() {
        let flush = Arc::new(WriteFlush::default());
        let lock = SubmitLock::default();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(AtomicBool::new(false));
        let submitted = Arc::new(AtomicBool::new(false));
        let submit_calls = Arc::new(AtomicUsize::new(0));

        assert!(!flush.note_write(4096));
        assert!(flush.has_unsent());

        let flusher = {
            let flush = Arc::clone(&flush);
            let lock = lock.clone();
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let submitted = Arc::clone(&submitted);
            let submit_calls = Arc::clone(&submit_calls);
            std::thread::spawn(move || {
                flush.flush(&lock, || {
                    submit_calls.fetch_add(1, Ordering::Relaxed);
                    entered.wait();
                    while !release.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    submitted.store(true, Ordering::Release);
                });
            })
        };

        // Thread 2 is now mid-submit inside `SubmitLock`.
        entered.wait();

        let waiter_done = Arc::new(AtomicBool::new(false));
        let waiter = {
            let flush = Arc::clone(&flush);
            let lock = lock.clone();
            let submitted = Arc::clone(&submitted);
            let submit_calls = Arc::clone(&submit_calls);
            let waiter_done = Arc::clone(&waiter_done);
            std::thread::spawn(move || {
                flush.flush(&lock, || {
                    submit_calls.fetch_add(1, Ordering::Relaxed);
                });
                assert!(
                    submitted.load(Ordering::Acquire),
                    "second flush must not return before in-flight queue.submit completes"
                );
                waiter_done.store(true, Ordering::Release);
            })
        };

        // Give the waiter a moment to enter `flush` and prove it blocks until `release`.
        std::thread::sleep(Duration::from_millis(5));
        assert!(
            !waiter_done.load(Ordering::Acquire),
            "second caller must wait while first submit is in flight"
        );

        release.store(true, Ordering::Release);
        flusher.join().expect("flusher thread");
        waiter.join().expect("waiter thread");
        assert_eq!(
            submit_calls.load(Ordering::Relaxed),
            1,
            "second caller must not trigger a redundant submit"
        );
        assert!(!flush.has_unsent());
    }

    #[test]
    fn concurrent_write_during_in_flight_flush_is_not_lost() {
        let flush = Arc::new(WriteFlush::default());
        let lock = SubmitLock::default();
        let entered = Arc::new(Barrier::new(2));
        let wrote_second = Arc::new(Barrier::new(2));
        let submit_calls = Arc::new(AtomicUsize::new(0));

        assert!(!flush.note_write(4096));

        let flusher = {
            let flush = Arc::clone(&flush);
            let lock = lock.clone();
            let entered = Arc::clone(&entered);
            let wrote_second = Arc::clone(&wrote_second);
            let submit_calls = Arc::clone(&submit_calls);
            std::thread::spawn(move || {
                flush.flush(&lock, || {
                    submit_calls.fetch_add(1, Ordering::Relaxed);
                    entered.wait();
                    wrote_second.wait();
                });
            })
        };

        entered.wait();
        // A second write arrives after the in-flight flush took its generation snapshot.
        assert!(!flush.note_write(4096));
        wrote_second.wait();
        flusher.join().expect("flusher thread");

        assert!(
            flush.has_unsent(),
            "write recorded during an in-flight flush must remain unsent"
        );
        flush.flush(&lock, || {
            submit_calls.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(submit_calls.load(Ordering::Relaxed), 2);
        assert!(!flush.has_unsent());
    }
}
