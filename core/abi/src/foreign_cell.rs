//! A value owned by code outside this build, in a cell: one count on a [`ForeignRecord`] that holds
//! its [`ForeignHandle`]. A cell that holds one has owner [`OWNER_FOREIGN`]: its `data` is the
//! handle's data, and its `cap` is the address of the record. Copying a cell counts on the record
//! and never calls into the code that made the handle; the last release lets the handle go, once.
//!
//! The record's tail is a hand-over record's: what it keeps alive (a plugin's generation, so the
//! handle's functions and interface text stay mapped until the last holder lets go), and where it
//! goes back to.

use core::mem::{ManuallyDrop, MaybeUninit};
use core::ptr::NonNull;
use core::sync::atomic::AtomicUsize;
#[cfg(target_has_atomic = "ptr")]
use core::sync::atomic::{Ordering, fence};

use core::fmt;

use crate::{ForeignHandle, Slot, SlotState, StepCx};

/// The cell owner code of a foreign value: `OwnerKind::Foreign` in daedalus-value. A test there
/// keeps the two equal.
pub const OWNER_FOREIGN: u32 = 7;

/// Set in `reserved` by a plugin on an output cell whose foreign handle it wrote into the room its
/// host lent (`StepCx::foreign_room`), at the index in the cell's `len`. The loader takes the
/// handle's reference over and writes the cell as a record right after the step returns.
pub const FOREIGN_PENDING: u32 = 8;

/// One foreign handle, counted. `refs` is how many cells and values hold it. The last release
/// lets the handle go (its owner's release, once), then calls `recycle`, then `keep_drop`.
#[repr(C)]
pub struct ForeignRecord {
    pub refs: AtomicUsize,
    /// The handle, with the one reference the record holds.
    pub handle: ManuallyDrop<ForeignHandle>,
    /// What the record keeps alive for as long as it lives: the plugin's generation, for example.
    /// Dropped by `keep_drop`, after the handle is let go.
    pub keep: *const (),
    pub keep_drop: Option<unsafe extern "C" fn(keep: *const ())>,
    /// Returns the record to the place it came from, or frees it. Called once, last but `keep_drop`.
    pub recycle: Option<unsafe extern "C" fn(record: *mut ForeignRecord)>,
    /// The place the record came from, for `recycle` to use. Opaque to everything else.
    pub home: *const (),
}

/// Takes one more count on `record`.
///
/// # Safety
/// `record` must be live: at least one count is held on it.
#[cfg(target_has_atomic = "ptr")]
pub unsafe fn foreign_retain(record: *const ForeignRecord) {
    // SAFETY: as the caller promises, `record` is live, so its counter is valid.
    unsafe { (*record).refs.fetch_add(1, Ordering::Relaxed) };
}

/// A target without atomic counts holds no foreign value: no plugin loads there.
///
/// # Safety
/// `record` must be live.
#[cfg(not(target_has_atomic = "ptr"))]
pub unsafe fn foreign_retain(_record: *const ForeignRecord) {
    panic!("a foreign value needs atomic counts, which this target does not have");
}

/// Gives back one count on `record`. The last one lets the handle go, recycles the record, and
/// drops what it kept.
///
/// # Safety
/// `record` must be live, and the caller must own the count it gives back.
#[cfg(target_has_atomic = "ptr")]
pub unsafe fn foreign_release(record: *mut ForeignRecord) {
    // SAFETY: as the caller promises, `record` is live.
    if unsafe { (*record).refs.fetch_sub(1, Ordering::Release) } != 1 {
        return;
    }
    fence(Ordering::Acquire);
    // SAFETY: this was the last count, so nothing else reads or writes the record now.
    let fields = unsafe { &mut *record };
    // Everything after `recycle` is read first: `recycle` may hand the record to another thread.
    let (keep, keep_drop, recycle) = (fields.keep, fields.keep_drop, fields.recycle);
    // SAFETY: the record's one reference to the handle is given up here, once; the handle is not
    // read again until the record is filled anew.
    drop(unsafe { ManuallyDrop::take(&mut fields.handle) });
    if let Some(recycle) = recycle {
        // SAFETY: the record is no longer shared, and `recycle` takes it over.
        unsafe { recycle(record) };
    }
    if let Some(keep_drop) = keep_drop {
        // SAFETY: `keep` came from the same record, and this is its one drop.
        unsafe { keep_drop(keep) };
    }
}

/// As `foreign_retain`: no foreign value exists on such a target.
///
/// # Safety
/// `record` must be live, and the caller must own the count it gives back.
#[cfg(not(target_has_atomic = "ptr"))]
pub unsafe fn foreign_release(_record: *mut ForeignRecord) {
    panic!("a foreign value needs atomic counts, which this target does not have");
}

/// One count on a foreign record. Clone and drop take and give back counts; moving it moves the
/// count. It reads as the handle.
pub struct SharedForeign {
    record: NonNull<ForeignRecord>,
}

// SAFETY: a handle is `Send + Sync` (its value is, and its owner's functions are counting), and the
// record's count is atomic.
unsafe impl Send for SharedForeign {}
// SAFETY: as above.
unsafe impl Sync for SharedForeign {}

impl SharedForeign {
    /// Takes over one count on `record`.
    ///
    /// # Safety
    /// `record` must be live, and the count the caller holds on it moves into the result.
    pub unsafe fn from_record(record: NonNull<ForeignRecord>) -> SharedForeign {
        SharedForeign { record }
    }

    /// Gives the count up, as the raw record. The caller then owns it.
    pub fn into_record(self) -> NonNull<ForeignRecord> {
        let record = self.record;
        core::mem::forget(self);
        record
    }

    /// The handle.
    pub fn handle(&self) -> &ForeignHandle {
        // SAFETY: this value holds a count, so the record and its handle are live.
        unsafe { &self.record.as_ref().handle }
    }
}

impl Clone for SharedForeign {
    fn clone(&self) -> SharedForeign {
        // SAFETY: this value holds a count, so the record is live.
        unsafe { foreign_retain(self.record.as_ptr()) };
        SharedForeign {
            record: self.record,
        }
    }
}

impl Drop for SharedForeign {
    fn drop(&mut self) {
        // SAFETY: this value owns one count, and gives it back once.
        unsafe { foreign_release(self.record.as_ptr()) };
    }
}

impl core::ops::Deref for SharedForeign {
    type Target = ForeignHandle;
    fn deref(&self) -> &ForeignHandle {
        self.handle()
    }
}

impl fmt::Debug for SharedForeign {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedForeign").field(self.handle()).finish()
    }
}

/// A type whose values are held by a foreign handle: a newtype over a [`SharedForeign`], with an
/// opaque type key of its own. A `#[node]` parameter or result of such a type reads and writes the
/// handle as it is, in a host or in a plugin: its count moves or is shared, and the value behind it
/// is never copied.
pub trait ForeignTyped: Send + Sync + Sized + 'static {
    fn from_shared(shared: SharedForeign) -> Self;
    fn shared(&self) -> &SharedForeign;
    fn into_shared(self) -> SharedForeign;
}

/// Whether `shared`'s record came from this build's pool, so its functions are this build's: a
/// plugin hands such a value to its host through the room (`output_foreign`), never as a cell.
#[cfg(feature = "std")]
pub fn foreign_made_here(shared: &SharedForeign) -> bool {
    pool::made_here(shared)
}

/// A build with no pool makes no records.
#[cfg(not(feature = "std"))]
pub fn foreign_made_here(_shared: &SharedForeign) -> bool {
    false
}

/// The foreign value a full cell holds, for as long as the cell holds its count: a step's input.
/// `None` for any other cell, and for an output still waiting to be settled.
pub fn input_foreign(cell: &Slot) -> Option<&ForeignHandle> {
    if cell.state != SlotState::Full as u32
        || cell.owner != OWNER_FOREIGN
        || cell.reserved & FOREIGN_PENDING != 0
        || cell.cap == 0
    {
        return None;
    }
    let record = core::ptr::with_exposed_provenance::<ForeignRecord>(cell.cap);
    // SAFETY: a settled foreign cell's `cap` is a record it holds one count on, and the borrow of
    // the cell keeps that count for as long as the result lives.
    Some(unsafe { &(*record).handle })
}

/// One more count on the foreign value a full cell holds, to keep past the step.
pub fn retain_foreign(cell: &Slot) -> Option<SharedForeign> {
    input_foreign(cell)?;
    let record = core::ptr::with_exposed_provenance_mut::<ForeignRecord>(cell.cap);
    // SAFETY: `input_foreign` found the cell settled, so its record is live.
    unsafe { foreign_retain(record) };
    // SAFETY: the count just taken moves into the result.
    Some(unsafe { SharedForeign::from_record(NonNull::new_unchecked(record)) })
}

/// Writes `handle` as output `k`, in `out`: into the room the host lent for this call, with the
/// cell marked for the host to settle. The handle's reference moves to the host. `Err` gives the
/// handle back when the host lent no room for output `k`.
pub fn output_foreign(
    cx: &mut StepCx,
    out: &mut Slot,
    k: usize,
    handle: ForeignHandle,
) -> Result<(), ForeignHandle> {
    let Some(room) = cx.foreign_room(k) else {
        return Err(handle);
    };
    room.write(handle);
    *out = Slot {
        state: SlotState::Full as u32,
        owner: OWNER_FOREIGN,
        reserved: FOREIGN_PENDING,
        len: k,
        ..Slot::EMPTY
    };
    Ok(())
}

/// Room for the foreign handles of a step's outputs, one entry per output, empty between calls.
pub type ForeignRoom = MaybeUninit<ForeignHandle>;

#[cfg(feature = "std")]
mod pool {
    //! Records for values made in this build, kept for reuse: a record whose last count goes
    //! returns here, so a steady stream of values allocates none once the pool has grown to it.
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{ForeignRecord, ManuallyDrop, NonNull, SharedForeign};
    use crate::ForeignHandle;

    /// Records kept at most: more than any steady stream holds at once.
    const KEPT: usize = 256;
    /// Free records, by address.
    static FREE: Mutex<Vec<usize>> = Mutex::new(Vec::new());
    /// Records made, in total.
    static MADE: AtomicUsize = AtomicUsize::new(0);
    /// The `home` of this pool's records: its address names this build.
    static HOME: u8 = 0;

    fn home() -> *const () {
        (&raw const HOME).cast()
    }

    pub(super) fn made_here(shared: &SharedForeign) -> bool {
        // SAFETY: `shared` holds a count, so its record is live.
        unsafe { shared.record.as_ref() }.home == home()
    }

    /// How many foreign records this build has made, in total. Flat in a steady stream.
    pub fn foreign_records_made() -> usize {
        MADE.load(Ordering::Relaxed)
    }

    impl SharedForeign {
        /// `handle` as a counted value with one count, in a record from the pool. Its reference
        /// moves into the record.
        pub fn new(handle: ForeignHandle) -> SharedForeign {
            SharedForeign::keeping(handle, core::ptr::null(), None)
        }

        /// As [`SharedForeign::new`], and the record keeps `keep` until after the handle is let
        /// go, then calls `keep_drop` on it once.
        pub fn keeping(
            handle: ForeignHandle,
            keep: *const (),
            keep_drop: Option<unsafe extern "C" fn(*const ())>,
        ) -> SharedForeign {
            let fields = ForeignRecord {
                refs: super::AtomicUsize::new(1),
                handle: ManuallyDrop::new(handle),
                keep,
                keep_drop,
                recycle: Some(recycle),
                home: home(),
            };
            let free = FREE.lock().unwrap_or_else(|e| e.into_inner()).pop();
            let record = match free {
                Some(address) => {
                    let record = std::ptr::with_exposed_provenance_mut::<ForeignRecord>(address);
                    // SAFETY: a free record is no one's: its handle was let go and nothing reads
                    // it, so it is overwritten whole without a drop.
                    unsafe { record.write(fields) };
                    record
                }
                None => {
                    MADE.fetch_add(1, Ordering::Relaxed);
                    Box::into_raw(Box::new(fields))
                }
            };
            // SAFETY: the record is live with the one count, which moves into the result.
            unsafe { SharedForeign::from_record(NonNull::new_unchecked(record)) }
        }
    }

    /// Puts a record whose last count went back in the pool, or frees it when the pool is full.
    ///
    /// # Safety
    /// `record` must be a record of this pool, released once, its handle already let go.
    unsafe extern "C" fn recycle(record: *mut ForeignRecord) {
        let mut free = FREE.lock().unwrap_or_else(|e| e.into_inner());
        if free.len() < KEPT {
            free.push(record.expose_provenance());
            return;
        }
        drop(free);
        // SAFETY: as the caller promises, the record came from `Box::into_raw` above and is no
        // one's; its handle was let go, and `ManuallyDrop` keeps the box from letting it go again.
        drop(unsafe { Box::from_raw(record) });
    }
}

#[cfg(feature = "std")]
pub use pool::foreign_records_made;
