//! Zero-unsafe, zero-alloc bare-metal N-worker fork-join dispatcher (`8` bytes RAM).
//!
//! Primary core publishes a work epoch and active secondary-worker count via
//! [`EpochDispatch::dispatch`], runs its own slice, and waits in [`EpochDispatch::wait_done`]
//! until all `active_workers` secondary cores finish. Secondary cores (`worker_id = 0..`) call
//! [`EpochDispatch::wait_epoch`] (or non-blocking [`EpochDispatch::poll_epoch`]), execute their
//! slice when `worker_id < active_workers`, and call [`EpochDispatch::mark_done`].
//!
//! Packs `(epoch_25bit << 7) | (active_workers_6bit << 1) | stopped_1bit` into a single
//! `AtomicU32` so secondary cores observe `(epoch, active_workers, stopped)` atomically in one
//! acquire load — preventing any split-read race between consecutive epochs with different
//! `active_workers` counts.

use core::hint::spin_loop;
use core::sync::atomic::{AtomicU32, Ordering};

const STOPPED_BIT: u32 = 1;
const ACTIVE_SHIFT: u32 = 1;
const ACTIVE_MASK: u32 = 0x3f; // up to 63 secondary workers (64 cores total)
const EPOCH_SHIFT: u32 = 7;
const EPOCH_MASK: u32 = (1 << 25) - 1;

#[inline]
const fn pack(epoch: u32, active_workers: u32, stopped: bool) -> u32 {
    ((epoch & EPOCH_MASK) << EPOCH_SHIFT)
        | ((active_workers & ACTIVE_MASK) << ACTIVE_SHIFT)
        | (stopped as u32)
}

#[inline]
const fn unpack_epoch(word: u32) -> u32 {
    (word >> EPOCH_SHIFT) & EPOCH_MASK
}

#[inline]
const fn unpack_active(word: u32) -> u32 {
    (word >> ACTIVE_SHIFT) & ACTIVE_MASK
}

#[inline]
const fn unpack_stopped(word: u32) -> bool {
    (word & STOPPED_BIT) != 0
}

/// Non-blocking result of [`EpochDispatch::poll_epoch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PollEpoch {
    /// No work for this worker yet.
    Idle,
    /// Work is ready for this worker; caller must execute its slice and call `mark_done()`.
    Run,
    /// Dispatcher was stopped via [`EpochDispatch::stop`].
    Stopped,
}

/// Bare-metal N-worker fork-join barrier occupying 8 bytes (`2 * AtomicU32`).
///
/// Supports up to [`Self::MAX_WORKERS`] (`63`) secondary cores alongside the primary core.
/// Constructible in a `static` via [`Self::new`], with zero `unsafe` and zero heap allocation.
pub struct EpochDispatch {
    /// Packed `(epoch: 25 bits, active_workers: 6 bits, stopped: 1 bit)`.
    state: AtomicU32,
    /// Number of secondary workers that have completed the current epoch.
    done: AtomicU32,
}

impl Default for EpochDispatch {
    fn default() -> Self {
        Self::new()
    }
}

impl EpochDispatch {
    /// Maximum supported secondary workers (`63`, i.e. 64 total cores including primary).
    pub const MAX_WORKERS: u32 = ACTIVE_MASK;

    /// Epoch modulus (`2^25 = 33,554,432`); internal epoch wraps cleanly at this boundary.
    pub const EPOCH_MODULUS: u32 = EPOCH_MASK + 1;

    /// Creates an idle dispatcher at epoch `0`. `const fn` for `static` placement.
    pub const fn new() -> Self {
        Self::with_initial_epoch(0)
    }

    /// Creates an idle dispatcher starting at `initial_epoch & (EPOCH_MODULUS - 1)`.
    pub const fn with_initial_epoch(initial_epoch: u32) -> Self {
        Self {
            state: AtomicU32::new(pack(initial_epoch, 0, false)),
            done: AtomicU32::new(0),
        }
    }

    /// Current epoch number (`0..EPOCH_MODULUS`).
    #[inline]
    pub fn epoch(&self) -> u32 {
        unpack_epoch(self.state.load(Ordering::Acquire))
    }

    /// Active secondary worker count for the current epoch.
    #[inline]
    pub fn active_workers(&self) -> u32 {
        unpack_active(self.state.load(Ordering::Acquire))
    }

    /// Returns `true` after [`Self::stop`] has been called.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        unpack_stopped(self.state.load(Ordering::Acquire))
    }

    /// Primary core: publishes a new work epoch for `active_workers` secondary cores (`0..=63`).
    ///
    /// Must be called only after the previous epoch's [`Self::wait_done`] has returned (or on the
    /// very first epoch). All writes performed by the primary core before `dispatch` happen-before
    /// secondary cores return from [`Self::wait_epoch`] / [`Self::poll_epoch`].
    ///
    /// Returns the new epoch number (`0..EPOCH_MODULUS`). Panics in debug builds if
    /// `active_workers > Self::MAX_WORKERS`; clamps to `MAX_WORKERS` in release builds.
    #[inline]
    pub fn dispatch(&self, active_workers: u32) -> u32 {
        debug_assert!(active_workers <= Self::MAX_WORKERS);
        let active = active_workers.min(Self::MAX_WORKERS);
        let prev = self.state.load(Ordering::Relaxed);
        let next_epoch = unpack_epoch(prev).wrapping_add(1) & EPOCH_MASK;
        self.done.store(0, Ordering::Relaxed);
        self.state
            .store(pack(next_epoch, active, false), Ordering::Release);
        next_epoch
    }

    /// Primary core: waits until all `active_workers` secondary cores have called `mark_done()`,
    /// invoking `on_idle` between polls.
    ///
    /// All writes performed by active secondary cores before `mark_done()` happen-before
    /// `wait_done_with` returns.
    #[inline]
    pub fn wait_done_with(&self, mut on_idle: impl FnMut()) {
        let expected = unpack_active(self.state.load(Ordering::Relaxed));
        if expected == 0 {
            return;
        }
        while self.done.load(Ordering::Acquire) < expected {
            on_idle();
        }
    }

    /// Primary core: waits using [`core::hint::spin_loop`] until all active secondary workers
    /// finish the current epoch.
    #[inline]
    pub fn wait_done(&self) {
        self.wait_done_with(spin_loop);
    }

    /// Primary core: signals all secondary workers to exit [`Self::wait_epoch`].
    #[inline]
    pub fn stop(&self) {
        let prev = self.state.load(Ordering::Relaxed);
        let next_epoch = unpack_epoch(prev).wrapping_add(1) & EPOCH_MASK;
        self.state
            .store(pack(next_epoch, 0, true), Ordering::Release);
    }

    /// Resets the dispatcher to idle epoch `0` when exclusively borrowed.
    pub fn reset(&mut self) {
        self.done.store(0, Ordering::Relaxed);
        self.state.store(pack(0, 0, false), Ordering::Relaxed);
    }

    /// Secondary core (`worker_id = 0..`): non-blocking check for new work.
    ///
    /// Initialize `last_epoch` to [`Self::epoch`] before entering the worker loop (normally `0`).
    #[inline]
    pub fn poll_epoch(&self, worker_id: u32, last_epoch: &mut u32) -> PollEpoch {
        let word = self.state.load(Ordering::Acquire);
        if unpack_stopped(word) {
            return PollEpoch::Stopped;
        }
        let cur = unpack_epoch(word);
        if cur == *last_epoch {
            return PollEpoch::Idle;
        }
        *last_epoch = cur;
        if worker_id < unpack_active(word) {
            PollEpoch::Run
        } else {
            PollEpoch::Idle
        }
    }

    /// Secondary core (`worker_id = 0..`): waits until an epoch arrives with
    /// `worker_id < active_workers` (returning `true`) or until [`Self::stop`] is called
    /// (returning `false`), calling `on_idle` while waiting.
    #[inline]
    pub fn wait_epoch_with(
        &self,
        worker_id: u32,
        last_epoch: &mut u32,
        mut on_idle: impl FnMut(),
    ) -> bool {
        loop {
            match self.poll_epoch(worker_id, last_epoch) {
                PollEpoch::Run => return true,
                PollEpoch::Stopped => return false,
                PollEpoch::Idle => on_idle(),
            }
        }
    }

    /// Secondary core (`worker_id = 0..`): waits using [`core::hint::spin_loop`] for work or stop.
    #[inline]
    pub fn wait_epoch(&self, worker_id: u32, last_epoch: &mut u32) -> bool {
        self.wait_epoch_with(worker_id, last_epoch, spin_loop)
    }

    /// Secondary core (32-bit atomic CAS targets): marks this worker's slice complete for the
    /// current epoch with `Release` ordering so prior writes are visible to [`Self::wait_done`].
    #[cfg(target_has_atomic = "32")]
    #[inline]
    pub fn mark_done(&self) {
        self.done.fetch_add(1, Ordering::Release);
    }

    /// Single-core / exclusive-borrow completion helper (available on no-CAS targets too).
    #[inline]
    pub fn mark_done_mut(&mut self) {
        let prev = self.done.load(Ordering::Relaxed);
        self.done.store(prev.wrapping_add(1), Ordering::Release);
    }
}
