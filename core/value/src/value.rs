//! A type, a memory space and an owner.

use daedalus_abi::{Slot, SlotState};
use daedalus_types::{SpaceIndex, TypeIndex};

#[cfg(feature = "alloc")]
use crate::Carried;
use crate::Owner;

#[derive(Debug)]
pub struct Value {
    pub ty: TypeIndex,
    pub space: SpaceIndex,
    pub owner: Owner,
}

impl Value {
    /// The bytes, for owners made of bytes.
    pub fn bytes(&self) -> Option<&[u8]> {
        match &self.owner {
            Owner::Static(bytes) => Some(bytes),
            Owner::Inline(inline) => Some(inline.as_slice()),
            #[cfg(feature = "alloc")]
            Owner::Shared(bytes) => Some(bytes),
            Owner::Handed(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Reads the Rust value, if it is a `T`. A producer hands one out as it is, or in a cell it
    /// refills ([`Carried`]), which is read where it is and left for whoever takes it. `None` for a
    /// value of another type, and for a cell that was emptied already. A value from a separately
    /// built copy of the same type has a different `TypeId`, so it is refused.
    ///
    /// This and [`into_typed`](Value::into_typed) are the one place that knows both forms.
    #[cfg(feature = "alloc")]
    pub fn read<T: 'static, R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
        let Owner::Typed(payload) = &self.owner else {
            return None;
        };
        if let Some(value) = payload.downcast_ref::<T>() {
            return Some(read(value));
        }
        payload.downcast_ref::<Carried<T>>()?.read(read)
    }

    /// Takes the Rust value out, if it is a `T`: a value in a [`Carried`] cell is moved out of it,
    /// a sole holder gets the value back as it was, and a shared one is cloned. `Ok(None)` for a
    /// cell that was emptied already; the value back, unchanged, if it is not a `T`.
    #[cfg(feature = "alloc")]
    pub fn into_typed<T: Clone + Send + Sync + 'static>(self) -> Result<Option<T>, Value> {
        let Value { ty, space, owner } = self;
        let payload = match owner {
            Owner::Typed(payload) => payload,
            owner => return Err(Value { ty, space, owner }),
        };
        let payload = match payload.downcast::<Carried<T>>() {
            Ok(cell) => return Ok(cell.take()),
            Err(payload) => payload,
        };
        match payload.downcast::<T>() {
            Ok(value) => Ok(Some(
                alloc::sync::Arc::try_unwrap(value).unwrap_or_else(|shared| (*shared).clone()),
            )),
            Err(payload) => Err(Value {
                ty,
                space,
                owner: Owner::Typed(payload),
            }),
        }
    }

    /// A second holder of this value: an inline value is copied, an `Arc` is shared.
    pub fn clone_inline(&self) -> Value {
        Value {
            ty: self.ty,
            space: self.space,
            owner: self.owner.clone(),
        }
    }

    /// The raw description of this value, for code on the far side of the step interface. The
    /// pointer is valid for as long as this value stays where it is and isn't changed.
    pub fn raw(&self, version: u32) -> Slot {
        let (data, len) = match &self.owner {
            #[cfg(feature = "alloc")]
            Owner::Typed(value) => (alloc::sync::Arc::as_ptr(value).cast::<u8>().cast_mut(), 0),
            _ => self.bytes().map_or((core::ptr::null_mut(), 0), |b| {
                (b.as_ptr().cast_mut(), b.len())
            }),
        };
        Slot {
            state: SlotState::Full as u32,
            space: u32::from(self.space.0),
            type_index: self.ty.0,
            owner: self.owner.kind() as u32,
            version,
            reserved: 0,
            data,
            len,
            cap: len,
        }
    }
}
