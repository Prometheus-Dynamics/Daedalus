//! Zero-overhead-when-untapped stage tap table.
//!
//! Each step's outputs have a flat index in [`TapTable`]. When no tap is attached to a run, the
//! runner holds `None` and the publish path pays a single predicted-not-taken null check. When
//! taps are attached, each tapped port stores its latest value in a 1-slot mailbox using
//! `try_lock` so readers never stall the runner thread, and heavy byte payloads are throttled so
//! high-rate runs stay smooth.

#![cfg(feature = "std")]

use std::boxed::Box;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::vec::Vec;

use daedalus_abi::Slot;

use crate::Forward;

/// Payloads larger than this (bytes) are throttled to at most one capture per [`TAP_THROTTLE_NS`].
pub const TAP_THROTTLE_BYTES: usize = 4096;

/// Minimum interval between captures of heavy payloads (~30 Hz).
pub const TAP_THROTTLE_NS: u64 = 33_000_000;

/// One captured output sample stored in a tapped port's 1-slot mailbox.
pub struct TapCapture {
    pub value: Forward,
    pub seq: u64,
    pub timestamp_ns: u64,
}

impl TapCapture {
    pub fn share(&self) -> TapCapture {
        TapCapture {
            value: self.value.share(),
            seq: self.seq,
            timestamp_ns: self.timestamp_ns,
        }
    }
}

struct PortTap {
    enabled: AtomicBool,
    last_ns: AtomicU64,
    seq: AtomicU64,
    latest: Mutex<Option<TapCapture>>,
}

impl PortTap {
    fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            last_ns: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            latest: Mutex::new(None),
        }
    }
}

/// Shared tap table for one loaded run.
pub struct TapTable {
    active: AtomicUsize,
    step_out_base: Box<[u32]>,
    entries: Box<[PortTap]>,
}

fn unix_now_ns() -> u64 {
    static ANCHOR: OnceLock<(Instant, u64)> = OnceLock::new();
    let &(base_instant, base_unix) = ANCHOR.get_or_init(|| {
        let now = Instant::now();
        let unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64);
        (now, unix)
    });
    let elapsed = base_instant.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    base_unix.saturating_add(elapsed)
}

impl TapTable {
    /// Builds a tap table with `step_out_counts[i]` output slots for step `i`.
    pub fn new(step_out_counts: &[u32]) -> Arc<TapTable> {
        let mut base = Vec::with_capacity(step_out_counts.len() + 1);
        let mut total = 0u32;
        for &count in step_out_counts {
            base.push(total);
            total = total.saturating_add(count);
        }
        base.push(total);
        let entries: Vec<PortTap> = (0..total as usize).map(|_| PortTap::new()).collect();
        Arc::new(TapTable {
            active: AtomicUsize::new(0),
            step_out_base: base.into_boxed_slice(),
            entries: entries.into_boxed_slice(),
        })
    }

    /// Whether any tap is currently active. Single relaxed atomic load.
    #[inline]
    pub fn has_active(&self) -> bool {
        self.active.load(Ordering::Relaxed) != 0
    }

    /// Number of currently enabled taps.
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    /// Enables tapping on `tap_index`. Idempotent.
    pub fn enable(&self, tap_index: usize) -> bool {
        let Some(entry) = self.entries.get(tap_index) else {
            return false;
        };
        if !entry.enabled.swap(true, Ordering::AcqRel) {
            self.active.fetch_add(1, Ordering::AcqRel);
        }
        true
    }

    /// Disables tapping on `tap_index` and releases any buffered payload immediately.
    pub fn disable(&self, tap_index: usize) -> bool {
        let Some(entry) = self.entries.get(tap_index) else {
            return false;
        };
        if entry.enabled.swap(false, Ordering::AcqRel) {
            self.active.fetch_sub(1, Ordering::AcqRel);
        }
        entry.last_ns.store(0, Ordering::Relaxed);
        if let Ok(mut guard) = entry.latest.lock() {
            *guard = None;
        }
        true
    }

    /// Whether `tap_index` is currently tapped.
    pub fn is_enabled(&self, tap_index: usize) -> bool {
        self.entries
            .get(tap_index)
            .is_some_and(|entry| entry.enabled.load(Ordering::Acquire))
    }

    /// Reads the latest captured sample for `tap_index`, non-destructively.
    pub fn read(&self, tap_index: usize) -> Option<TapCapture> {
        let entry = self.entries.get(tap_index)?;
        let guard = entry.latest.lock().ok()?;
        guard.as_ref().map(TapCapture::share)
    }

    /// Disables every tap and drops any held payloads.
    pub fn clear_all(&self) {
        for index in 0..self.entries.len() {
            self.disable(index);
        }
    }

    /// Captures a published output cell when its `(step, at)` port is tapped.
    #[cold]
    #[inline(never)]
    pub(crate) fn record(&self, step: usize, at: usize, cell: &Slot, now_ns: u64) {
        let Some(&base) = self.step_out_base.get(step) else {
            return;
        };
        let Some(&next) = self.step_out_base.get(step + 1) else {
            return;
        };
        let count = next.saturating_sub(base) as usize;
        if at >= count {
            return;
        }
        let Some(entry) = self.entries.get(base as usize + at) else {
            return;
        };
        if !entry.enabled.load(Ordering::Relaxed) {
            return;
        }
        let clock_ns = if now_ns != 0 { now_ns } else { unix_now_ns() };
        if cell.len > TAP_THROTTLE_BYTES {
            let last = entry.last_ns.load(Ordering::Relaxed);
            if last != 0 && clock_ns.saturating_sub(last) < TAP_THROTTLE_NS {
                return;
            }
        }
        // Never block the runner thread if a client is mid-read.
        let Ok(mut guard) = entry.latest.try_lock() else {
            return;
        };
        let Some(value) = Forward::capture_slot(cell) else {
            return;
        };
        let seq = entry.seq.fetch_add(1, Ordering::Relaxed) + 1;
        entry.last_ns.store(clock_ns, Ordering::Relaxed);
        *guard = Some(TapCapture {
            value,
            seq,
            timestamp_ns: unix_now_ns(),
        });
    }
}
