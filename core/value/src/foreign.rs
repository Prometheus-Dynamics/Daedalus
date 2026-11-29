//! Values owned by code outside this build. The mechanism is in `daedalus-abi`, which may use
//! `unsafe`. This adds holding one in a [`Value`], and names no kind of value.

#![cfg(feature = "std")]

pub use daedalus_abi::{
    ForeignHandle, ForeignInterface, ForeignInterfaceInfo, ForeignInterfaceMismatch, ForeignOwner,
    ForeignRef, ForeignTyped, ProvideForeign, SharedForeign, foreign_layout_hash,
    foreign_records_made,
};
use daedalus_types::{SpaceIndex, TypeIndex};

use crate::{Owner, Value};

impl Value {
    /// A value owned through `handle`, in a cell of its own kind (`OwnerKind::Foreign`), so it can
    /// cross a plugin boundary. Cloning the value counts on it, and the last holder to let go
    /// releases the handle, once. Its record comes from a pool: a steady stream of values makes
    /// none once the pool has grown to it.
    pub fn foreign(ty: TypeIndex, space: SpaceIndex, handle: ForeignHandle) -> Value {
        Value {
            ty,
            space,
            owner: Owner::Foreign(SharedForeign::new(handle)),
        }
    }

    /// The handle, if this value is owned that way.
    pub fn foreign_handle(&self) -> Option<&ForeignHandle> {
        match &self.owner {
            Owner::Foreign(shared) => Some(shared.handle()),
            _ => None,
        }
    }
}
