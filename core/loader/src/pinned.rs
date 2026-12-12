//! A plugin's step as the loader holds it: it forwards to the plugin's step, keeps its
//! generation open, and settles the values the step handed over.

use std::sync::Arc;

use daedalus_abi::{
    BytesC, HANDOVER_PENDING, OWNER_HANDED, OwnedStep, Slot, SlotState, Slots, Step, StepCx,
    StepEnd,
};

use crate::generation::Generation;
use crate::owned::Holder;

/// A step the loader holds: forwards to the plugin's step and keeps its generation open.
pub(crate) struct Pinned {
    pub(crate) step: Step,
    /// For a plugin built before constants could be patched across: alive while the step is,
    /// so its node is refused by name only while it runs.
    pub(crate) _alive: Option<Arc<()>>,
    pub(crate) _generation: Arc<Generation>,
    pub(crate) holder: Arc<Holder>,
    /// The frame's inputs come first, so output `k` is cell `inputs + k`.
    pub(crate) inputs: usize,
    pub(crate) outputs: usize,
    /// The type key of each output whose type refuses a copy, `None` for any other. A hand-over
    /// of one with the pool spent faults the step, named, instead of copying its bytes.
    #[cfg(not(daedalus_abi_baseline))]
    pub(crate) refused: Box<[Option<Box<str>>]>,
    /// Room for the hand-overs of outputs past the first two, lent to the step for each call.
    pub(crate) more: Room,
    /// Room for the foreign handles of its outputs, for a plugin that knows them.
    #[cfg(not(daedalus_abi_baseline))]
    pub(crate) foreign: Option<crate::foreign::ForeignOut>,
    /// The node this step runs, by the caller's number, for a fault to name. A plugin numbers
    /// the nodes it is given by their place in its region, so a fault it names is renamed to it.
    pub(crate) node: u32,
}

/// Hand-over entries, empty between calls: each call's entries are settled and cleared before
/// `run` returns, so no pointer in them outlives the call.
pub(crate) struct Room(pub(crate) Vec<BytesC>);

// SAFETY: between calls every entry is `NO_BYTES` (null pointers, no release); the pointers a
// plugin writes during a call are settled and cleared in that same call, on the calling thread.
unsafe impl Send for Room {}

impl OwnedStep for Pinned {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        // A step of two outputs or fewer hands them over in the context's own room.
        let more = !self.more.0.is_empty();
        if more {
            cx.lend_handover_room(&mut self.more.0);
        }
        #[cfg(not(daedalus_abi_baseline))]
        if let Some(room) = &mut self.foreign {
            cx.lend_foreign_room(room.room());
        }
        // SAFETY: the step's `run` and `data` belong together, and `_generation` keeps the code
        // loaded. The runner passes exclusive `slots` and `cx` for this call.
        let end = unsafe { (self.step.run)(self.step.data, slots, cx) };
        let fine = self.settle_handovers(slots, cx);
        #[cfg(not(daedalus_abi_baseline))]
        if self.foreign.is_some() {
            cx.end_foreign_room();
        }
        if more {
            // The room is this step's: no other step's call sees it, and it is left empty.
            cx.end_handover_room();
            self.more.0.fill(daedalus_abi::NO_BYTES);
        }
        if fine && !matches!(end, StepEnd::Fault) {
            return end;
        }
        self.faulted(cx)
    }
}

/// The owner word of a value held by an `Arc` of the build that wrote the cell. The host would
/// rebuild and drop a plugin's as its own, in its own layout and heap, so a plugin's output never
/// holds one: it hands its values over, through its own release.
#[cfg(not(daedalus_abi_baseline))]
const TYPED: u32 = daedalus_runner::OWNER_TYPED;

impl Pinned {
    /// The end of a step that faulted, or whose hand-overs did. A plugin's step runs one node,
    /// so a node its fault names is that one, by the plugin's number for it, which is its place
    /// in the region: the fault is renamed to the caller's number.
    #[cold]
    #[inline(never)]
    fn faulted(&self, cx: &mut StepCx) -> StepEnd {
        if cx.at != daedalus_abi::NO_NODE {
            cx.at = self.node;
        }
        StepEnd::Fault
    }

    /// Turns each output cell the step marked as a hand-over, or as a foreign handle, into a
    /// record. Every marked cell is settled, even when the step faulted, so no marked cell reaches
    /// the runner. A cell with an owner word this host doesn't know, or a foreign mark from a
    /// plugin given no room for it, is emptied and faults, named: read on, it would be nothing.
    /// `false` when one did.
    #[inline]
    fn settle_handovers(&mut self, slots: &mut Slots, cx: &mut StepCx) -> bool {
        #[cfg_attr(daedalus_abi_baseline, allow(unused_mut))]
        let mut fine = true;
        for k in 0..self.outputs {
            let Some(cell) = slots.cell(self.inputs + k) else {
                break;
            };
            if cell.owner == OWNER_HANDED && cell.reserved == HANDOVER_PENDING {
                if !self.settle(k, cell, cx.handed(k), cx) {
                    fine = false;
                }
                continue;
            }
            #[cfg(not(daedalus_abi_baseline))]
            if crate::foreign::pending(cell) {
                let settled = match &mut self.foreign {
                    Some(room) => room.settle(cell, &self.holder),
                    None => false,
                };
                if !settled {
                    *cell = Slot::EMPTY;
                    cx.fault(
                        Some(self.node),
                        "the plugin marked an output as a foreign handle it never wrote",
                    );
                    fine = false;
                }
                continue;
            }
            #[cfg(not(daedalus_abi_baseline))]
            if cell.state == SlotState::Full as u32
                && (!daedalus_runner::known_owner(cell.owner) || cell.owner == TYPED)
            {
                let word = cell.owner;
                *cell = Slot::EMPTY;
                let reason = match word {
                    TYPED => format!(
                        "the plugin wrote owner word {word} on output {k}, a value only the plugin's build can hold"
                    ),
                    _ => format!(
                        "the plugin wrote owner word {word} on output {k}, which this host does not know"
                    ),
                };
                cx.fault(Some(self.node), &reason);
                fine = false;
            }
        }
        fine
    }

    /// Settles output `k`, one cell the step marked as handed over, from what it handed. `false`
    /// when the step faults: a hand-over of a type that refuses a copy, with the pool spent.
    #[inline(never)]
    #[cfg_attr(daedalus_abi_baseline, allow(unused_variables))]
    fn settle(&self, k: usize, cell: &mut Slot, handed: Option<BytesC>, cx: &mut StepCx) -> bool {
        let Some(bytes) = handed.filter(|b| !b.ptr.is_null() || b.len == 0) else {
            *cell = Slot::EMPTY;
            return true;
        };
        let record = match self.holder.take(bytes) {
            Some(record) => record,
            // A hand-over of no bytes is a value only the plugin reads, which a copy would
            // lose: it is wrapped as it is, and the record keeps the library open as any does.
            None if bytes.len == 0 && !bytes.data.is_null() => self.holder.wrap(bytes),
            None => {
                #[cfg(not(daedalus_abi_baseline))]
                if let Some(Some(key)) = self.refused.get(k) {
                    // The one value a copy may not make: its bytes are let go, once, and the step
                    // faults, named. Nothing is copied.
                    if let Some(release) = bytes.release {
                        // SAFETY: the plugin handed `data` out with this release, and this is its
                        // one call.
                        unsafe { release(bytes.data) };
                    }
                    *cell = Slot::EMPTY;
                    cx.fault(
                        Some(self.node),
                        &format!("`{key}` refuses a copy: the hand-over pool is spent"),
                    );
                    return false;
                }
                // The pool has no record to spare: copy the bytes, and let the plugin free its own.
                let plugin = if bytes.len == 0 {
                    &[][..]
                } else {
                    // SAFETY: the plugin's bytes are `len` valid bytes until its release, which
                    // runs below, after the copy.
                    unsafe { std::slice::from_raw_parts(bytes.ptr, bytes.len) }
                };
                let record = self.holder.copy(plugin);
                if let Some(release) = bytes.release {
                    // SAFETY: the plugin handed `data` out with this release, and this is its one call.
                    unsafe { release(bytes.data) };
                }
                record
            }
        };
        cell.state = SlotState::Full as u32;
        cell.owner = OWNER_HANDED;
        cell.reserved = 0;
        // SAFETY: `record` holds one count for the cell, and the handle reads only that record.
        let fields = unsafe { record.as_ref() };
        cell.data = fields.bytes.ptr.cast_mut();
        cell.len = fields.bytes.len;
        cell.cap = record.as_ptr().expose_provenance();
        true
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        if let Some(release) = self.step.release {
            // SAFETY: `release` runs once, on the `data` it was stored with, while the library
            // is still held by `_generation`, which drops after this.
            unsafe { release(self.step.data) }
        }
    }
}
