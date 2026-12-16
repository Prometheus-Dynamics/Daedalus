//! Values owned outside the host, across a plugin's boundary: a cell of owner
//! [`OWNER_FOREIGN`] holds one count on a [`ForeignRecord`], whose handle the host and the plugin
//! both read in place.
//!
//! A plugin built with `StepCx::foreign_more` knows these cells; one built before it does not, and
//! is never given one: a node of it with a port of a type listed as foreign is refused when the
//! graph is planned (`PluginBackend::with_foreign`). A plugin that newer is refused by an older
//! host when it loads, by the shape check.
//!
//! A handle a plugin makes points into its library (the owner's functions, the table, the
//! interface's text), so its record keeps the plugin's generation until the handle is let go.

use std::mem::MaybeUninit;
use std::sync::Arc;

use daedalus_abi::{FOREIGN_PENDING, ForeignRoom, OWNER_FOREIGN, SharedForeign, Slot, SlotState};

use crate::owned::Holder;

/// Whether a plugin that describes itself with `shapes` knows foreign cells: its `StepCx` has the
/// room for them.
pub(crate) fn knows_foreign(shapes: &[daedalus_abi::ShapeDesc]) -> bool {
    let Some(ours) = daedalus_abi::SHAPES
        .iter()
        .find(|shape| shape.name == "StepCx")
    else {
        return false;
    };
    let Some(needed) = ours
        .fields
        .iter()
        .position(|field| field.name == "foreign_more_len")
    else {
        return false;
    };
    daedalus_abi::find(shapes, ours.id).is_some_and(|theirs| theirs.fields as usize > needed)
}

/// Room for the foreign handles of a step's outputs, lent to the step for each call. Every entry
/// is unwritten between calls: what a call writes is settled in that call.
pub(crate) struct ForeignOut(Vec<ForeignRoom>);

// SAFETY: between calls no entry holds a handle; what a plugin writes during a call is taken
// over in that same call, on the calling thread.
unsafe impl Send for ForeignOut {}

impl ForeignOut {
    pub(crate) fn new(outputs: usize) -> ForeignOut {
        ForeignOut((0..outputs).map(|_| MaybeUninit::uninit()).collect())
    }

    pub(crate) fn room(&mut self) -> &mut [ForeignRoom] {
        &mut self.0
    }

    /// Settles output cell `cell`, which the step marked as a foreign handle written into this
    /// room: the record takes the handle's reference over and keeps `holder` (so the plugin's
    /// generation) until the handle is let go. A mark with no handle behind it is a fault.
    pub(crate) fn settle(&mut self, cell: &mut Slot, holder: &Arc<Holder>) -> bool {
        let at = cell.len;
        let Some(entry) = self.0.get_mut(at) else {
            *cell = Slot::EMPTY;
            return false;
        };
        // SAFETY: the step marked the cell, which `output_foreign` does only after writing the
        // entry at `len`, and the entry is read once: the reference moves into the record.
        let handle = unsafe { entry.assume_init_read() };
        let keep = Arc::into_raw(Arc::clone(holder)).cast::<()>();
        let shared = SharedForeign::keeping(handle, keep, Some(drop_kept));
        let data = shared.handle().data();
        let record = shared.into_record();
        *cell = Slot {
            state: SlotState::Full as u32,
            owner: OWNER_FOREIGN,
            reserved: 0,
            data: data.cast::<u8>().cast_mut(),
            len: 0,
            cap: record.as_ptr().expose_provenance(),
            ..*cell
        };
        true
    }
}

/// Whether a cell is a foreign output still to be settled.
pub(crate) fn pending(cell: &Slot) -> bool {
    cell.owner == OWNER_FOREIGN && cell.reserved == FOREIGN_PENDING
}

/// Drops the holder a plugin-made foreign record kept, and with it, at the last, the generation.
///
/// # Safety
/// `keep` must be an `Arc<Holder>` from `Arc::into_raw`, dropped once.
unsafe extern "C" fn drop_kept(keep: *const ()) {
    // SAFETY: as the caller promises.
    drop(unsafe { Arc::from_raw(keep.cast::<Holder>()) });
}
