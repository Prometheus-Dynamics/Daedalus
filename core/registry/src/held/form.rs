//! The half of a held form that holds Rust values on the heap.

#![cfg(feature = "std")]
#![cfg(feature = "held")]

use std::sync::Arc;
use std::vec::Vec;

use daedalus_value::Value;

use super::HeldForm;

/// A Rust value of a type its holder doesn't name, and the runner's table for that type, which
/// stores it in a port as that type.
pub type Erased = (
    Arc<dyn core::any::Any + Send + Sync>,
    &'static daedalus_runner::TypedOps,
);

impl HeldForm {
    /// The cell wire form of `value`, when it is held as this type.
    pub fn bytes(&self, value: &Value) -> Option<Vec<u8>> {
        let mut out = std::vec![0; (self.len)(value)?];
        let written = (self.write)(value, &mut out)?;
        out.truncate(written);
        Some(out)
    }
}

/// The held form of `T`.
pub(super) fn of<T: daedalus_types::WireForm + Send + Sync + 'static>() -> HeldForm {
    HeldForm {
        len: |value| value.read::<T, _>(T::cell_len),
        write: |value, out| value.read::<T, _>(|held| held.write_cell(out)),
        read: |bytes| {
            let value: Arc<dyn core::any::Any + Send + Sync> = Arc::new(T::read_cell(bytes)?);
            Some((value, daedalus_runner::ops_of::<T>()))
        },
    }
}
