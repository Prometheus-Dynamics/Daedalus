//! What the macros' generated code names.

pub use daedalus_abi::MetricId;
pub use daedalus_types::{
    Code, CopyRule, Error, Field, FromLiteral, Literal, Scalar, TypeExpr, TypeKey, Typed, Variant,
    WireForm, flat_layout, literal_field,
};
pub use daedalus_value::Access;

pub use crate::held::{HeldForm, held_form};
pub use crate::record::{TypedParts, TypedRule};

/// What a slice or `str` parameter's value is held as.
#[cfg(feature = "std")]
pub use std::{string::String, vec::Vec};

/// How a by-value parameter uses its value. A `Copy` type only reads it, so many consumers can
/// share one output with no copy step in between.
pub struct ByValue<T>(core::marker::PhantomData<T>);

impl<T: Copy> ByValue<T> {
    pub const ACCESS: Access = Access::Read;
}

/// The answer for a type that isn't `Copy`.
pub trait MovedByValue {
    const ACCESS: Access = Access::Move;
}

impl<T> MovedByValue for ByValue<T> {}

/// Whether a by-value parameter's type is held by a foreign handle: taking one takes a count on
/// the handle, so it only reads the value, as a `Copy` type does.
pub struct CountedByValue<T>(core::marker::PhantomData<T>);

impl<T: daedalus_abi::ForeignTyped> CountedByValue<T> {
    pub const COUNTED: bool = true;
}

/// The answer for a type that isn't held by a foreign handle.
pub trait NotCounted {
    const COUNTED: bool = false;
}

impl<T> NotCounted for CountedByValue<T> {}

const fn starts_with(text: &[u8], prefix: &[u8]) -> bool {
    if text.len() < prefix.len() {
        return false;
    }
    let mut at = 0;
    while at < prefix.len() {
        if text[at] != prefix[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// The first `::`-separated segment of `path` is the crate.
const fn same_crate(key: &[u8], module: &[u8]) -> bool {
    let mut at = 0;
    while at < module.len() && module[at] != b':' {
        if at >= key.len() || key[at] != module[at] {
            return false;
        }
        at += 1;
    }
    at + 1 < key.len() && key[at] == b':'
}

/// A default key holds the defining crate's path, so it means nothing as an interface to
/// another crate.
pub const fn require_local_key(key: &TypeKey, module: &str) {
    const PREFIX: &[u8] = b"rust:";
    let Some(text) = key.literal_text() else {
        return;
    };
    let text = text.as_bytes();
    if starts_with(text, PREFIX) {
        let (_, rest) = text.split_at(PREFIX.len());
        assert!(
            same_crate(rest, module.as_bytes()),
            "this type has a default key and comes from another crate: give it an explicit #[type_key]"
        );
    }
}
