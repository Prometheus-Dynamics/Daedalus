//! The device's fence, attached to every dma-buf it uses in place.
//!
//! A Vulkan driver need not attach its work to an imported dma-buf (v3dv attaches nothing), so a
//! party outside the host's step ordering would see the buffer before the device is done with it:
//! a worker given it by descriptor, the host's caller, a CPU mapping inside the kernel's sync
//! bracket, another device, or the producer writing it again. So after every submit that used
//! such a buffer, the backend signals a sync fd once that submit is done and attaches it to the
//! buffer (`DMA_BUF_IOCTL_IMPORT_SYNC_FILE`): as a write where the device may have written the
//! buffer, as a read where its fd only allows reading. Everyone who honours a dma-buf's fences then
//! waits for the device, with nothing handed over beside the buffer.
//!
//! Where no sync fd can be had, the backend waits on the host for the device instead, and counts
//! it with its reason in [`SyncStats`]. That path is slower and still right.
//!
//! What the backend guarantees for a value made from an outside dma-buf: the value's owner (for a
//! frame, its lease on the producer's ring) is let go no earlier than the last submit that read or
//! wrote the buffer has finished, even when the value itself is dropped while that submit is
//! pending.

use std::any::Any;
use std::cell::RefCell;
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use daedalus_dma_sys::{Access, DmaBuf, SyncFence};

use crate::context::Context;

/// A dma-buf from outside, under one value's buffer on the device.
pub(crate) struct External {
    /// The buffer, by an fd of its own.
    pub(crate) dmabuf: DmaBuf,
    /// How the device's work is attached: `Read` where the value's fd only allows reading.
    pub(crate) access: Access,
    /// What keeps the value's memory its own, such as a lease on its producer's ring. Let go
    /// only once every submit that used the buffer has finished.
    _owner: Option<Arc<dyn Any + Send + Sync>>,
    /// The device the buffer was imported on.
    context: u64,
}

impl External {
    pub(crate) fn new(
        dmabuf: DmaBuf,
        read_only: bool,
        owner: Option<Arc<dyn Any + Send + Sync>>,
        context: &Context,
    ) -> External {
        External {
            dmabuf,
            access: if read_only {
                Access::Read
            } else {
                Access::Write
            },
            _owner: owner,
            context: context.key,
        }
    }
}

thread_local! {
    /// Outside buffers this thread has given a device since its last submit there. Recording
    /// and submitting happen on one thread, so a submit attaches to exactly what it was given;
    /// one recorded and never submitted is attached at the thread's next submit, which is later
    /// and so still right.
    static TOUCHED: RefCell<Vec<Arc<External>>> = const { RefCell::new(Vec::new()) };
}

/// Notes that `external` is bound into work being recorded on this thread.
pub(crate) fn touch(external: &Arc<External>) {
    TOUCHED.with_borrow_mut(|touched| {
        if !touched.iter().any(|have| Arc::ptr_eq(have, external)) {
            touched.push(Arc::clone(external));
        }
    });
}

/// Attaches the device's fence to every outside buffer this thread gave `context` since its last
/// submit there. Called right after each submit, with the submit lock let go. Costs one
/// thread-local look when there were none. Returns the sequence number of the held sync fence,
/// or `0` when nothing had to be held.
pub(crate) fn after_submit(context: &Context) -> u64 {
    let taken: Vec<Arc<External>> = TOUCHED.with_borrow_mut(|touched| {
        if touched.is_empty() {
            return Vec::new();
        }
        let (mine, rest) = std::mem::take(touched)
            .into_iter()
            .partition(|external| external.context == context.key);
        *touched = rest;
        mine
    });
    if taken.is_empty() {
        return 0;
    }
    let counts = &context.sync;
    counts.reap();
    if context.no_fence_attach {
        // Only for a figure: the owners stay until wgpu's own work so far is done.
        counts.skipped.fetch_add(1, Ordering::Relaxed);
        context.queue.on_submitted_work_done(move || drop(taken));
        return 0;
    }
    let started = Instant::now();
    let signalled = match context.sync_fd_signal() {
        Ok(signal) => signal
            .signal(&context.submit)
            .map_err(|error| error.to_string()),
        Err(why) => Err(why.to_string()),
    };
    settle_submit(context, taken, signalled, started)
}

/// Attaches the exported sync fd (if any) to every buffer in `taken`, or falls back to waiting
/// on the host when no sync fd could be had or the kernel refused it. When `signalled` is
/// `Ok(None)` (`fd == -1`), the submit had already completed on the queue so nothing remains to
/// attach or wait on.
pub(crate) fn settle_submit(
    context: &Context,
    taken: Vec<Arc<External>>,
    signalled: Result<Option<OwnedFd>, String>,
    started: Instant,
) -> u64 {
    let counts = &context.sync;
    let fence = match signalled {
        Ok(Some(fd)) => SyncFence::from_fd(fd).map_err(|error| error.to_string()),
        // The work had already finished: nothing is left for anyone to wait on, and the owners
        // can go.
        Ok(None) => {
            counts.already_done.fetch_add(1, Ordering::Relaxed);
            counts.note_time(started);
            return 0;
        }
        Err(why) => Err(why),
    };
    let attached = fence.and_then(|fence| {
        for external in &taken {
            external
                .dmabuf
                .as_ref()
                .import_fence(&fence, external.access)
                .map_err(|error| format!("the kernel refused the fence: {error}"))?;
        }
        Ok(fence)
    });
    let seq = match attached {
        Ok(fence) => {
            counts.attaches.fetch_add(1, Ordering::Relaxed);
            counts
                .buffers
                .fetch_add(taken.len() as u64, Ordering::Relaxed);
            counts.hold(fence, taken)
        }
        Err(why) => {
            // Nothing to attach: the device is waited for here, before anyone sees the buffers,
            // and the owners can go after it.
            counts.host_waits.fetch_add(1, Ordering::Relaxed);
            *counts.why.lock().unwrap_or_else(PoisonError::into_inner) = Some(why);
            let _ = context.wait("a dma-buf the device used, with no fence to attach");
            0
        }
    };
    counts.note_time(started);
    seq
}

/// A fence that holds one submit's outside-buffer owners until it signals.
enum HeldFence {
    Sync(SyncFence),
    #[cfg(test)]
    Flag(Arc<std::sync::atomic::AtomicBool>),
}

impl HeldFence {
    fn is_signaled(&self) -> bool {
        match self {
            HeldFence::Sync(fence) => fence.is_signaled().unwrap_or(true),
            #[cfg(test)]
            HeldFence::Flag(flag) => flag.load(Ordering::Acquire),
        }
    }

    fn wait(&self, timeout: Duration) -> bool {
        match self {
            HeldFence::Sync(fence) => fence.wait(timeout).unwrap_or(true),
            #[cfg(test)]
            HeldFence::Flag(flag) => {
                let deadline = Instant::now() + timeout;
                while !flag.load(Ordering::Acquire) {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_micros(50));
                }
                true
            }
        }
    }
}

/// Owners kept until their submit's sync fd signals.
enum HeldOwners {
    External {
        _owners: Vec<Arc<External>>,
    },
    #[cfg(test)]
    Any {
        _owner: Arc<dyn Any + Send + Sync>,
    },
}

/// One submit's owners held until the sync fd attached for that submit signals. That fd covers
/// every submit before it on the queue, raw ones included, which wgpu's own callback doesn't.
struct HeldEntry {
    seq: u64,
    fence: HeldFence,
    _owners: HeldOwners,
}

/// Waits, on the host, for what a dma-buf's producer still has pending on it before the device
/// is given the buffer. A CPU producer has nothing pending, which costs one ioctl and one poll.
pub(crate) fn before_first_use(context: &Context, dmabuf: &DmaBuf) {
    let Ok(fence) = dmabuf.as_ref().export_fence(Access::Read) else {
        // A kernel before 6.0 has no export: there is nothing to wait on.
        return;
    };
    if fence.is_signaled().unwrap_or(true) {
        return;
    }
    context.sync.producer_waits.fetch_add(1, Ordering::Relaxed);
    let _ = fence.wait(context.wait_timeout());
}

/// The counts behind [`SyncStats`].
#[derive(Default)]
pub(crate) struct Counters {
    attaches: AtomicU64,
    buffers: AtomicU64,
    already_done: AtomicU64,
    host_waits: AtomicU64,
    producer_waits: AtomicU64,
    skipped: AtomicU64,
    nanos: AtomicU64,
    why: Mutex<Option<String>>,
    next_seq: AtomicU64,
    held_count: AtomicUsize,
    /// Owners whose submit's sync fd has not yet been seen signalled.
    held: Mutex<Vec<HeldEntry>>,
}

impl Counters {
    /// Keeps `owners` until `fence` signals, returning the sequence number a submit's fence or
    /// ticket checks before resolving, or `0` if `fence` has already signalled.
    fn hold(&self, fence: SyncFence, owners: Vec<Arc<External>>) -> u64 {
        if fence.is_signaled().unwrap_or(true) {
            drop(owners);
            return 0;
        }
        self.push_held(
            HeldFence::Sync(fence),
            HeldOwners::External { _owners: owners },
        )
    }

    fn push_held(&self, fence: HeldFence, owners: HeldOwners) -> u64 {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.push(HeldEntry {
            seq,
            fence,
            _owners: owners,
        });
        self.held_count.fetch_add(1, Ordering::Release);
        seq
    }

    /// Test helper: holds `owner` behind an atomic flag, simulating an attached sync fd whose
    /// completion lags the queue submit callback.
    #[cfg(test)]
    pub(crate) fn hold_flag(
        &self,
        flag: Arc<std::sync::atomic::AtomicBool>,
        owner: Arc<dyn Any + Send + Sync>,
    ) -> u64 {
        self.push_held(HeldFence::Flag(flag), HeldOwners::Any { _owner: owner })
    }

    /// Lets go of every held entry whose fence has signalled, and reports whether every entry at
    /// or before `seq` is gone. `seq == 0` reaps whatever is ready and always returns `true`.
    /// Never blocks, and drops owners outside the lock.
    pub(crate) fn reap_through(&self, seq: u64) -> bool {
        if self.held_count.load(Ordering::Acquire) == 0 {
            return true;
        }
        loop {
            let ready = {
                let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
                let idx = held.iter().position(|entry| entry.fence.is_signaled());
                match idx {
                    Some(i) => {
                        let entry = held.swap_remove(i);
                        self.held_count.fetch_sub(1, Ordering::Release);
                        Some(entry)
                    }
                    None => {
                        return seq == 0 || !held.iter().any(|entry| entry.seq <= seq);
                    }
                }
            };
            drop(ready);
        }
    }

    /// Lets go of the owners whose fence has signalled.
    pub(crate) fn reap(&self) {
        let _ = self.reap_through(0);
    }

    /// Waits for every held entry at or before `seq` to signal, up to `timeout`, dropping their
    /// owners outside the lock as they finish. Returns `true` when none at or before `seq` remain.
    pub(crate) fn wait_through(&self, seq: u64, timeout: Duration) -> bool {
        if seq == 0 || self.reap_through(seq) {
            return true;
        }
        let deadline = Instant::now() + timeout;
        loop {
            let next = {
                let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
                let idx = held.iter().position(|entry| entry.seq <= seq);
                match idx {
                    Some(i) => {
                        let entry = held.swap_remove(i);
                        self.held_count.fetch_sub(1, Ordering::Release);
                        Some(entry)
                    }
                    None => return true,
                }
            };
            let Some(entry) = next else {
                return true;
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if entry.fence.wait(remaining) {
                drop(entry);
            } else {
                let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
                held.push(entry);
                self.held_count.fetch_add(1, Ordering::Release);
                return false;
            }
        }
    }

    fn note_time(&self, started: Instant) {
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    pub(crate) fn stats(&self) -> SyncStats {
        SyncStats {
            attaches: self.attaches.load(Ordering::Relaxed),
            buffers: self.buffers.load(Ordering::Relaxed),
            already_done: self.already_done.load(Ordering::Relaxed),
            host_waits: self.host_waits.load(Ordering::Relaxed),
            host_wait_reason: self
                .why
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
            producer_waits: self.producer_waits.load(Ordering::Relaxed),
            skipped: self.skipped.load(Ordering::Relaxed),
            host_nanos: self.nanos.load(Ordering::Relaxed),
        }
    }
}

/// How a device's work on dma-bufs from outside was made visible to everyone else. See
/// [`WgpuBackend::sync_stats`](crate::WgpuBackend::sync_stats).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    /// Submits whose fence was attached to the buffers they used.
    pub attaches: u64,
    /// Buffers those fences were attached to, one per buffer per submit.
    pub buffers: u64,
    /// Submits that had already finished when their fence was asked for, so nothing was attached.
    pub already_done: u64,
    /// Submits whose fence couldn't be had or attached, where the host waited for the device.
    pub host_waits: u64,
    /// Why the last host wait happened.
    pub host_wait_reason: Option<String>,
    /// Buffers whose producer still had work pending when the device was given them, waited for
    /// on the host.
    pub producer_waits: u64,
    /// Submits that attached nothing because the host turned attaching off.
    pub skipped: u64,
    /// Host time spent signalling and attaching, in nanoseconds, over all submits.
    pub host_nanos: u64,
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    #[test]
    fn reap_through_holds_owner_until_fence_signals_then_drops_it() {
        let counts = Counters::default();
        let flag = Arc::new(AtomicBool::new(false));
        let owner: Arc<dyn Any + Send + Sync> = Arc::new(());
        let kept = Arc::downgrade(&owner);
        let seq = counts.hold_flag(Arc::clone(&flag), owner);
        assert!(seq > 0);
        assert!(!counts.reap_through(seq));
        assert!(kept.upgrade().is_some(), "held while fence is unsignalled");

        flag.store(true, Ordering::Release);
        assert!(counts.reap_through(seq));
        assert!(
            kept.upgrade().is_none(),
            "owner dropped before reap_through returns ready"
        );
    }

    #[test]
    fn reap_through_resolves_earlier_submits_without_blocking_on_later_ones() {
        let counts = Counters::default();
        let flag1 = Arc::new(AtomicBool::new(false));
        let flag2 = Arc::new(AtomicBool::new(false));
        let owner1: Arc<dyn Any + Send + Sync> = Arc::new(1u32);
        let owner2: Arc<dyn Any + Send + Sync> = Arc::new(2u32);
        let kept1 = Arc::downgrade(&owner1);
        let kept2 = Arc::downgrade(&owner2);
        let seq1 = counts.hold_flag(Arc::clone(&flag1), owner1);
        let seq2 = counts.hold_flag(Arc::clone(&flag2), owner2);
        assert!(seq1 < seq2);

        flag1.store(true, Ordering::Release);
        assert!(counts.reap_through(seq1));
        assert!(kept1.upgrade().is_none(), "submit 1 owner dropped");
        assert!(kept2.upgrade().is_some(), "submit 2 owner still held");
        assert!(!counts.reap_through(seq2), "submit 2 still pending");

        flag2.store(true, Ordering::Release);
        assert!(counts.reap_through(seq2));
        assert!(kept2.upgrade().is_none(), "submit 2 owner dropped");
    }

    #[test]
    fn wait_through_waits_for_signal_and_drops_owner_before_returning() {
        let counts = Counters::default();
        let flag = Arc::new(AtomicBool::new(false));
        let owner: Arc<dyn Any + Send + Sync> = Arc::new(());
        let kept = Arc::downgrade(&owner);
        let seq = counts.hold_flag(Arc::clone(&flag), owner);

        let signal = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            flag.store(true, Ordering::Release);
        });

        assert!(counts.wait_through(seq, Duration::from_secs(2)));
        assert!(
            kept.upgrade().is_none(),
            "owner dropped before wait_through returns"
        );
        signal.join().expect("signal thread");
    }

    #[test]
    fn wait_through_times_out_and_keeps_unsignaled_owner() {
        let counts = Counters::default();
        let flag = Arc::new(AtomicBool::new(false));
        let owner: Arc<dyn Any + Send + Sync> = Arc::new(());
        let kept = Arc::downgrade(&owner);
        let seq = counts.hold_flag(Arc::clone(&flag), owner);

        assert!(!counts.wait_through(seq, Duration::from_millis(2)));
        assert!(
            kept.upgrade().is_some(),
            "unsignalled owner stays held after timeout"
        );

        flag.store(true, Ordering::Release);
        assert!(counts.reap_through(seq));
        assert!(kept.upgrade().is_none());
    }

    #[test]
    fn owner_drop_hook_can_reenter_reap_without_deadlocking() {
        struct Reenter(Arc<Counters>, Arc<AtomicBool>);
        impl Drop for Reenter {
            fn drop(&mut self) {
                self.0.reap();
                self.1.store(true, Ordering::Release);
            }
        }

        let counts = Arc::new(Counters::default());
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::new(AtomicBool::new(true));
        let owner: Arc<dyn Any + Send + Sync> =
            Arc::new(Reenter(Arc::clone(&counts), Arc::clone(&dropped)));
        let seq = counts.hold_flag(flag, owner);

        assert!(counts.reap_through(seq));
        assert!(dropped.load(Ordering::Acquire));
    }
}
