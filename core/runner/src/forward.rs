//! A value leaving one runner for another. A typed payload's concrete type is erased here, so it
//! travels as its raw slot, and every extra holder is a reference count and never a copy.

#![cfg(feature = "alloc")]

use daedalus_abi::{Slot, SlotState};
use daedalus_types::{SpaceIndex, TypeIndex};
use daedalus_value::Value;

use crate::error::RunError;
use crate::owned::{self, InlineCell};
use crate::{Fed, Runner};

enum Held {
    Plain(Value),
    /// Owns one reference to the payload.
    Typed(Slot),
}

/// A value on its way to one or more other runners.
pub struct Forward(Option<Held>);

// SAFETY: a typed slot came from `typed_raw`, which requires `T: Send + Sync`, and the plain owners
// are `Send`. The handle owns its reference.
unsafe impl Send for Forward {}

// SAFETY: `Value` is `Sync` (checked by the assertion below) and a typed slot came from
// `typed_raw`, which requires `T: Send + Sync`. Shared references to `Forward` only read or
// atomically retain the underlying reference count.
unsafe impl Sync for Forward {}

const _: fn() = || {
    fn assert_sync<T: Sync>() {}
    assert_sync::<Value>();
};

impl Forward {
    /// Wraps a plain (non-`Owner::Typed`) runtime `Value` as a `Forward`.
    pub fn from_value(value: Value) -> Option<Forward> {
        if matches!(value.owner, daedalus_value::Owner::Typed(_)) {
            return None;
        }
        Some(Forward(Some(Held::Plain(value))))
    }

    /// Captures a second reference to a `Full` cell from a running step or publish path. Returns
    /// `None` when the cell is empty.
    pub fn capture_slot(slot: &Slot) -> Option<Forward> {
        if slot.state != SlotState::Full as u32 {
            return None;
        }
        // SAFETY: `slot` is a `Full` cell handed to the runner or step, so retaining it takes an
        // independent reference without disturbing the cell's own reference.
        unsafe { owned::retain(slot) };
        let held = if owned::is_typed(slot) {
            let mut copy = *slot;
            copy.reserved &= !crate::values::LENT;
            Held::Typed(copy)
        } else {
            // SAFETY: we just retained an independent reference above, which moves into `Value`.
            Held::Plain(unsafe { owned::decode(slot) })
        };
        Some(Forward(Some(held)))
    }

    /// Writes a retained copy of this value into `out`, using `inline` if the value is inline.
    /// Returns `false` when the forward is empty.
    pub fn write_to_slot(&self, out: &mut Slot, inline: &mut InlineCell) -> bool {
        let Some(held) = &self.0 else {
            return false;
        };
        match held {
            Held::Plain(value) => {
                let Ok(slot) = owned::encode(value.clone_inline(), inline) else {
                    return false;
                };
                *out = slot;
                true
            }
            Held::Typed(raw) => {
                // SAFETY: `raw` owns a live reference, so taking another for `out` is sound.
                unsafe { owned::retain(raw) };
                *out = *raw;
                out.state = SlotState::Full as u32;
                out.reserved &= !crate::values::LENT;
                true
            }
        }
    }

    /// Returns an owned `Value` sharing the same payload, for host inspection or serialization.
    pub fn to_value(&self) -> Option<Value> {
        match self.0.as_ref()? {
            Held::Plain(value) => Some(value.clone_inline()),
            Held::Typed(raw) => {
                // SAFETY: `raw` owns a live reference; retaining takes a fresh reference that
                // moves into the decoded `Value`.
                unsafe {
                    owned::retain(raw);
                    Some(owned::decode(raw))
                }
            }
        }
    }

    /// Approximate payload byte length, used for throttling heavy taps.
    pub fn byte_len(&self) -> usize {
        match self.0.as_ref() {
            Some(Held::Plain(value)) => value.bytes().map_or(0, |b| b.len()),
            Some(Held::Typed(raw)) => raw.len,
            None => 0,
        }
    }

    /// A second holder of the same payload.
    pub fn share(&self) -> Forward {
        Forward(self.0.as_ref().map(|held| match held {
            Held::Plain(value) => Held::Plain(value.clone_inline()),
            Held::Typed(raw) => {
                // SAFETY: `raw` owns a live reference, so taking another is sound. The new handle
                // releases it once.
                unsafe { owned::retain(raw) };
                Held::Typed(*raw)
            }
        }))
    }
}

impl Drop for Forward {
    fn drop(&mut self) {
        if let Some(Held::Typed(raw)) = &self.0 {
            // SAFETY: this handle owns one reference and is the only one to release it.
            unsafe { owned::release(raw) };
        }
    }
}

impl Runner<'_> {
    /// Takes the oldest value out of `slot`, ready to hand to other runners.
    pub fn take_forward(&mut self, slot: u32) -> Option<Forward> {
        let index = self.queue_index(slot).ok()?;
        let queue = self.queues[index];
        if queue.len == 0 {
            return None;
        }
        let raw = self.storage[queue.head_index()];
        let held = if owned::is_typed(&raw) {
            // The queue's reference moves to the handle, because the pop below forgets it.
            Held::Typed(raw)
        } else {
            // SAFETY: the queue owns this entry, and the pop below forgets it, so the reference
            // moves to the value.
            Held::Plain(unsafe { owned::decode(&raw) })
        };
        self.queues[index].pop_head();
        Some(Forward(Some(held)))
    }

    /// Stores a forwarded value at the back of `slot`, as this plan's type `ty` in `space`, under
    /// the slot's pressure as [`Runner::feed_value`] does. Two plans number the same type
    /// differently, so the caller has already compared their keys.
    pub fn feed_forward(
        &mut self,
        slot: u32,
        ty: TypeIndex,
        space: SpaceIndex,
        mut forward: Forward,
    ) -> Result<Fed, RunError> {
        let index = self.queue_index(slot)?;
        if forward.0.is_none() {
            return Ok(Fed::Kept);
        }
        let fed = self.room(slot)?;
        if !fed.stored() {
            // The handle releases what it holds as it goes.
            return Ok(fed);
        }
        match forward.0.take() {
            Some(Held::Plain(mut value)) => {
                value.ty = ty;
                value.space = space;
                let at = self.queues[index].tail_index();
                let raw = owned::encode(value, &mut self.inline[at])
                    .map_err(|owned::Untyped| RunError::Untyped { slot })?;
                self.queues[index].push(self.storage, raw);
            }
            Some(Held::Typed(mut raw)) => {
                raw.type_index = ty.0;
                raw.space = u32::from(space.0);
                self.queues[index].push(self.storage, raw);
            }
            None => {}
        }
        Ok(fed)
    }
}
