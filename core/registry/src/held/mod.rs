//! How a linked type's Rust value and its cell's wire form turn into each other, for a host that
//! writes and reads values as bytes, as the service does, when the nodes that make and read them
//! hold them as Rust values.
//!
//! A `#[node]` port of a `Typed` type with a wire form ([`daedalus_types::WireForm`]) records one
//! of these for the type's key. A plugin's declaration records none: its values cross as bytes
//! already, and its Rust types are not this build's. A build without the `held` feature, which a
//! host turns on, records none either.

mod form;

#[cfg(feature = "held")]
use daedalus_value::Value;

#[cfg(feature = "held")]
pub use form::Erased;

/// The conversions of one linked type, monomorphized for it. Two compare equal: a function
/// pointer's address means nothing to compare, and the type's key and structure, compared beside
/// them, say which type it is.
#[derive(Clone, Copy)]
pub struct HeldForm {
    /// How many bytes the cell wire form of `value` takes. `None` when `value` is not held as
    /// this type.
    #[cfg(feature = "held")]
    pub len: fn(&Value) -> Option<usize>,
    /// Writes the cell wire form of `value` at the front of the slice, which holds at least
    /// `len` bytes, and gives how many it wrote. `None` when `value` is not held as this type.
    #[cfg(feature = "held")]
    pub write: fn(&Value, &mut [u8]) -> Option<usize>,
    /// The Rust value a cell's wire form holds, with its type's table. `None` for bytes that are
    /// not one whole value of the type.
    #[cfg(feature = "held")]
    pub read: fn(&[u8]) -> Option<Erased>,
}

impl PartialEq for HeldForm {
    fn eq(&self, _: &HeldForm) -> bool {
        true
    }
}

impl Eq for HeldForm {}

impl core::fmt::Debug for HeldForm {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("HeldForm")
    }
}

/// The held form of `T`. `None` in a build without the `held` feature: one with no allocator, or
/// one that stands for a plugin.
pub fn held_form<T: daedalus_types::WireForm + Send + Sync + 'static>() -> Option<HeldForm> {
    #[cfg(feature = "held")]
    {
        Some(form::of::<T>())
    }
    #[cfg(not(feature = "held"))]
    {
        None
    }
}
