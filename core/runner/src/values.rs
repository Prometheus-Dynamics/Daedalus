//! Moving whole values in and out of a loaded graph, and the helpers a step body uses to write an
//! owned output. The raw cells stay the step interface; this is the safe layer over them.

use daedalus_abi::{SharedForeign, Slot, SlotState};
use daedalus_types::{SpaceIndex, TypeIndex};
use daedalus_value::{Decision, DropReason, Value};

use crate::Runner;
use crate::error::RunError;
use crate::owned::{self, INLINE_BYTES};

impl Runner<'_> {
    /// The queue index for `slot`, or `NoSlot`.
    pub(crate) fn queue_index(&self, slot: u32) -> Result<usize, RunError> {
        let index = slot as usize;
        if index >= self.slots {
            return Err(RunError::NoSlot { slot });
        }
        Ok(index)
    }

    /// Makes room in `slot`'s queue for a value the host feeds, under the slot's pressure, as a
    /// step's publish does: a full `LatestOnly` or `Bounded` queue gives up its oldest value or the
    /// new one, as its overflow rule says, and a full FIFO, `error_on_full` or `block` queue
    /// refuses with `Overflow`. What is given up is counted in `dropped`.
    pub(crate) fn room(&mut self, slot: u32) -> Result<Fed, RunError> {
        let index = self.queue_index(slot)?;
        let now = self.cx.now_ns;
        let queue = &mut self.queues[index];
        if queue.hidden {
            return Err(RunError::Overflow { slot });
        }
        let fed = match queue
            .pressure
            .decide(queue.len, queue.cap, queue.opened_ns, now)
        {
            Decision::Store => {
                if queue.len == 0 {
                    queue.opened_ns = now;
                }
                return Ok(Fed::Kept);
            }
            Decision::Refuse => return Err(RunError::Overflow { slot }),
            Decision::Discard(reason) => Fed::Discarded(reason),
            Decision::Evict(reason) => {
                queue.opened_ns = now;
                self.drop_oldest(slot)?;
                Fed::Evicted(reason)
            }
        };
        self.counters.dropped += 1;
        Ok(fed)
    }

    /// Stores `value` at the back of `slot`'s queue, under the slot's pressure: see
    /// [`Fed`]. It doesn't wake consumers; the host does that. A typed payload is refused, since
    /// its concrete type is needed to store it: see [`Runner::feed_typed`].
    pub fn feed_value(&mut self, slot: u32, value: Value) -> Result<Fed, RunError> {
        let index = self.queue_index(slot)?;
        #[cfg(feature = "alloc")]
        if matches!(value.owner, daedalus_value::Owner::Typed(_)) {
            return Err(RunError::Untyped { slot });
        }
        let fed = self.room(slot)?;
        if fed.stored() {
            let at = self.queues[index].tail_index();
            let raw = owned::encode(value, &mut self.inline[at])
                .map_err(|owned::Untyped| RunError::Untyped { slot })?;
            self.queues[index].push(self.storage, raw);
        }
        Ok(fed)
    }

    /// Stores a typed payload of type `ty` in `space` at the back of `slot`'s queue, under the
    /// slot's pressure, as [`Runner::feed_value`] does.
    #[cfg(feature = "alloc")]
    pub fn feed_typed<T: Send + Sync + 'static>(
        &mut self,
        slot: u32,
        ty: TypeIndex,
        space: SpaceIndex,
        value: alloc::sync::Arc<T>,
    ) -> Result<Fed, RunError> {
        let index = self.queue_index(slot)?;
        let fed = self.room(slot)?;
        if fed.stored() {
            let raw = owned::typed_raw(ty, space, value);
            self.queues[index].push(self.storage, raw);
        }
        Ok(fed)
    }

    /// As [`Runner::feed_typed`], for a value whose concrete type the caller doesn't name, by
    /// `ops`, the table of that type ([`crate::ops_of`]). Refused as untyped, and nothing stored,
    /// when `ops` is another type's table.
    #[cfg(feature = "alloc")]
    pub fn feed_erased(
        &mut self,
        slot: u32,
        ty: TypeIndex,
        space: SpaceIndex,
        value: alloc::sync::Arc<dyn core::any::Any + Send + Sync>,
        ops: &'static owned::TypedOps,
    ) -> Result<Fed, RunError> {
        let index = self.queue_index(slot)?;
        // Checked before any room is made, as `erased_raw` checks it again.
        if ops.type_id != core::any::Any::type_id(&*value) {
            return Err(RunError::Untyped { slot });
        }
        let fed = self.room(slot)?;
        if fed.stored() {
            let raw =
                owned::erased_raw(ty, space, value, ops).map_err(|_| RunError::Untyped { slot })?;
            self.queues[index].push(self.storage, raw);
        }
        Ok(fed)
    }

    /// Takes the oldest value out of `slot`'s queue, and hands its ownership to the caller. A
    /// value a step is still working on isn't in the queue yet for any reader, so it is never
    /// the one taken: it appears when the step's fence is ready.
    pub fn take_value(&mut self, slot: u32) -> Option<Value> {
        let index = self.queue_index(slot).ok()?;
        let queue = self.queues[index];
        if queue.len == 0 {
            return None;
        }
        // SAFETY: the queue owns this entry, and it leaves the queue on the next line, so the
        // reference moves to the value and is released exactly once, by the value.
        let value = unsafe { owned::decode(&self.storage[queue.head_index()]) };
        self.queues[index].pop_head();
        Some(value)
    }

    /// Removes and releases the oldest value in `slot`, for a policy that gives it up.
    pub fn drop_oldest(&mut self, slot: u32) -> Result<(), RunError> {
        let index = self.queue_index(slot)?;
        let queue = self.queues[index];
        if queue.len > 0 {
            // SAFETY: the queue owns this entry, and the pop below forgets it.
            unsafe { owned::release(&self.storage[queue.head_index()]) };
            self.queues[index].pop_head();
        }
        Ok(())
    }

    /// Sets what pushes to `slot` do at capacity. A loader calls this with the edge's policy.
    pub fn set_pressure(
        &mut self,
        slot: u32,
        pressure: daedalus_value::Pressure,
    ) -> Result<(), RunError> {
        let index = self.queue_index(slot)?;
        self.queues[index].pressure = pressure;
        Ok(())
    }

    /// The type of the oldest value in `slot`, without taking it. A value a step is still
    /// working on isn't seen.
    pub fn peek_type(&self, slot: u32) -> Option<TypeIndex> {
        let index = self.queue_index(slot).ok()?;
        let queue = self.queues[index];
        (queue.len > 0).then(|| TypeIndex(self.storage[queue.head_index()].type_index))
    }
}

/// What a host feed did under its slot's pressure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fed {
    /// The value is stored, and nothing was given up.
    Kept,
    /// The value is stored, after the oldest one gave way.
    Evicted(DropReason),
    /// The value was given up, and the queue is as it was.
    Discarded(DropReason),
}

impl Fed {
    /// Why a value was given up, if one was.
    pub const fn dropped(self) -> Option<DropReason> {
        match self {
            Fed::Kept => None,
            Fed::Evicted(reason) | Fed::Discarded(reason) => Some(reason),
        }
    }

    /// Whether the fed value is in the queue.
    pub const fn stored(self) -> bool {
        !matches!(self, Fed::Discarded(_))
    }
}

/// Set in `reserved` of an input cell whose slot keeps its value, for its other readers or for
/// the next tick. The reference is the slot's, so it is not the step's to move: [`take_handed`]
/// and `take_typed` give the step another one and leave the cell full. A step that moves a value
/// by hand, by copying the cell and marking it `Moved`, must not do so to a lent cell.
pub const LENT: u32 = 1 << 1;

/// Writes an owned payload into an output cell, releasing what the cell owned before. The cell
/// must be one the step is writing: the view of an input owns nothing and must not be overwritten
/// this way.
#[inline]
pub fn put(cell: &mut Slot, raw: Slot) {
    if cell.state == SlotState::Full as u32 {
        // SAFETY: a `Full` output cell owns its reference (a body writes one only through these
        // helpers), and it is overwritten here, so the reference is released once.
        unsafe { owned::release(cell) };
    }
    *cell = raw;
}

/// Writes a typed payload into an output cell, releasing the cell's previous payload.
#[cfg(feature = "alloc")]
pub fn put_typed<T: Send + Sync + 'static>(
    cell: &mut Slot,
    ty: TypeIndex,
    space: SpaceIndex,
    value: alloc::sync::Arc<T>,
) {
    put(cell, owned::typed_raw(ty, space, value));
}

/// Writes handed bytes into an output cell, releasing the cell's previous payload. The handle's
/// count moves into the cell, with no copy and no allocation.
pub fn put_handed(
    cell: &mut Slot,
    ty: TypeIndex,
    space: SpaceIndex,
    bytes: daedalus_abi::SharedBytes,
) {
    let record = bytes.into_record();
    // SAFETY: the count just given up is still held by the record, so it is live.
    let fields = unsafe { record.as_ref() };
    let raw = Slot {
        state: SlotState::Full as u32,
        space: u32::from(space.0),
        type_index: ty.0,
        owner: daedalus_abi::OWNER_HANDED,
        version: 0,
        reserved: 0,
        data: fields.bytes.ptr.cast_mut(),
        len: fields.bytes.len,
        cap: record.as_ptr().expose_provenance(),
    };
    put(cell, raw);
}

/// Writes shared bytes into an output cell, releasing the cell's previous payload.
#[cfg(feature = "alloc")]
pub fn put_shared(
    cell: &mut Slot,
    ty: TypeIndex,
    space: SpaceIndex,
    bytes: alloc::sync::Arc<[u8]>,
) {
    let len = bytes.len();
    let data = alloc::sync::Arc::into_raw(bytes).cast::<u8>().cast_mut();
    put(
        cell,
        Slot {
            state: SlotState::Full as u32,
            space: u32::from(space.0),
            type_index: ty.0,
            owner: daedalus_value::OwnerKind::Shared as u32,
            version: 0,
            reserved: 0,
            data,
            len,
            cap: len,
        },
    );
}

/// Writes up to [`INLINE_BYTES`] bytes into an output cell. The bytes are copied when the step's
/// outputs are published, so they only need to live until the step returns. `None` when `bytes`
/// is too long.
pub fn put_inline(cell: &mut Slot, ty: TypeIndex, space: SpaceIndex, bytes: &[u8]) -> Option<()> {
    if bytes.len() > INLINE_BYTES {
        return None;
    }
    put(
        cell,
        Slot {
            state: SlotState::Full as u32,
            space: u32::from(space.0),
            type_index: ty.0,
            owner: daedalus_value::OwnerKind::Inline as u32,
            version: 0,
            reserved: 0,
            data: bytes.as_ptr().cast_mut(),
            len: bytes.len(),
            cap: bytes.len(),
        },
    );
    Some(())
}

/// Hands a full cell's value on to `out` as it is, whatever owns it: the cell's reference moves,
/// or from a [`LENT`] cell another reference is taken and the cell stays as it is. Nothing is
/// copied and nothing is read; an inline value's bytes are copied when the step's outputs are
/// published, as any inline output's are. Returns false for a cell that isn't full.
pub fn hand_on(cell: &mut Slot, out: &mut Slot) -> bool {
    if cell.state != SlotState::Full as u32 {
        return false;
    }
    let mut raw = *cell;
    if cell.reserved & LENT != 0 {
        // SAFETY: a full cell owns a live reference, and the output takes one of its own.
        unsafe { owned::retain(cell) };
        raw.reserved &= !LENT;
    } else {
        cell.state = SlotState::Moved as u32;
    }
    put(out, raw);
    true
}

/// Settles every output a step marked [`daedalus_abi::FORWARD_PENDING`]: each takes the value of
/// the input its `len` names, by [`hand_on`]. A mark naming no full input leaves the output
/// empty. `cells` are the step's inputs and then its outputs.
#[inline]
pub fn settle_forwards(cells: &mut [Slot], inputs: usize) {
    let (ins, outs) = cells.split_at_mut(inputs.min(cells.len()));
    for out in outs {
        if out.state != SlotState::Empty as u32 || out.reserved != daedalus_abi::FORWARD_PENDING {
            continue;
        }
        let from = out.len;
        *out = Slot::EMPTY;
        if let Some(input) = ins.get_mut(from) {
            hand_on(input, out);
        }
    }
}

/// Writes a foreign value into an output cell, releasing the cell's previous payload: the count
/// moves into the cell, whose `data` is the handle's data and whose `cap` is the record. In a
/// plugin, only a value whose record is not its own is written this way: one the plugin made goes
/// to its host through the room (`daedalus_abi::output_foreign`), so the host keeps the plugin
/// loaded while it holds the value.
pub fn put_foreign(cell: &mut Slot, ty: TypeIndex, space: SpaceIndex, value: SharedForeign) {
    let data = value.handle().data();
    let record = value.into_record();
    let raw = Slot {
        state: SlotState::Full as u32,
        space: u32::from(space.0),
        type_index: ty.0,
        owner: daedalus_abi::OWNER_FOREIGN,
        version: 0,
        reserved: 0,
        data: data.cast::<u8>().cast_mut(),
        len: 0,
        cap: record.as_ptr().expose_provenance(),
    };
    put(cell, raw);
}

/// Takes the count a full foreign cell holds, and leaves the cell moved, so the runner doesn't
/// release it again. From a [`LENT`] cell the value gets a count of its own, and the cell stays
/// as it is.
pub fn take_foreign(slot: &mut Slot) -> Option<SharedForeign> {
    if slot.reserved & LENT != 0 {
        return share_foreign(slot);
    }
    daedalus_abi::input_foreign(slot)?;
    let record = core::ptr::NonNull::new(core::ptr::with_exposed_provenance_mut::<
        daedalus_abi::ForeignRecord,
    >(slot.cap))?;
    slot.state = SlotState::Moved as u32;
    // SAFETY: the cell held one count on the record, and that count moves into the value, which
    // is what the cell now no longer holds.
    Some(unsafe { SharedForeign::from_record(record) })
}

/// Another count on a full foreign cell's value. The cell keeps its own.
pub fn share_foreign(slot: &Slot) -> Option<SharedForeign> {
    daedalus_abi::retain_foreign(slot)
}

/// Takes the count a full handed cell holds, and leaves the cell moved, so the runner doesn't
/// release it again. The count moves into the returned handle, with no copy and no allocation.
/// From a [`LENT`] cell the handle gets a count of its own, and the cell stays as it is.
pub fn take_handed(slot: &mut Slot) -> Option<daedalus_abi::SharedBytes> {
    if slot.state != SlotState::Full as u32 || slot.owner != daedalus_abi::OWNER_HANDED {
        return None;
    }
    if slot.reserved & LENT != 0 {
        return share_handed(slot);
    }
    let record = core::ptr::NonNull::new(core::ptr::with_exposed_provenance_mut::<
        daedalus_abi::HandedRecord,
    >(slot.cap))?;
    slot.state = SlotState::Moved as u32;
    // SAFETY: the cell held one count on the record, and that count moves into the handle, which
    // is what the cell now no longer holds.
    Some(unsafe { daedalus_abi::SharedBytes::from_record(record) })
}

/// Another handle on a full handed cell's bytes. The cell keeps its own count, and the new handle
/// takes one more, with no copy and no allocation.
pub fn share_handed(slot: &Slot) -> Option<daedalus_abi::SharedBytes> {
    if slot.state != SlotState::Full as u32 || slot.owner != daedalus_abi::OWNER_HANDED {
        return None;
    }
    let record = core::ptr::NonNull::new(core::ptr::with_exposed_provenance_mut::<
        daedalus_abi::HandedRecord,
    >(slot.cap))?;
    // SAFETY: the cell holds a count on the live record, and the new handle takes its own.
    unsafe { daedalus_abi::handed_retain(record.as_ptr()) };
    // SAFETY: the count just taken moves into the handle.
    Some(unsafe { daedalus_abi::SharedBytes::from_record(record) })
}
