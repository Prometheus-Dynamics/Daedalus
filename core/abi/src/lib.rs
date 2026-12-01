//! The types that cross a plugin boundary.
//!
//! Everything here is `repr(C)` or `repr(transparent)`, allocates nothing, and is covered by
//! [`SHAPES`], so a host and a plugin built apart can check they fit before any call: see
//! [`fits`].
//! A step is the unit of work: a function pointer and its data.
//!
//! Backends are written without `unsafe`, so [`Step::of`] and, with the `alloc` feature,
//! [`Step::boxed`] make a [`Step`] from safe code.

#![cfg_attr(not(feature = "std"), no_std)]

#[cfg(feature = "alloc")]
extern crate alloc;

mod backend;
#[cfg(feature = "count-alloc")]
pub mod counting;
mod features;
mod fence;
mod foreign;
mod foreign_cell;
mod guard;
mod handed;
mod handle;
#[cfg(feature = "std")]
mod held;
mod items;
#[cfg(not(daedalus_abi_baseline))]
mod kept;
mod layout;
mod message;
mod out;
mod patch;
mod plain;
mod shape;
mod slots;
mod status;
mod step;
mod step_cx;
#[cfg(feature = "test-run")]
pub mod testing;
#[cfg(all(feature = "std", not(daedalus_abi_baseline)))]
pub use kept::{KeptDetail, keep_detail};
mod version;
mod word;

#[cfg(not(daedalus_abi_baseline))]
pub use backend::TypeRuleC;
pub use backend::{
    BackendTable, BoundaryPort, ByteCodecFn, BytesC, BytesReleaseFn, CanTakeFn, CodecC, CompileFn,
    ConstC, DecodeC, ENTRY_SYMBOL, EntryFn, InnerEdgeC, NO_BYTES, NodeC, OLD_ENTRY_SYMBOL,
    PluginEntry, PortC, ProduceBytesFn, RULE_ALLOWED, RULE_REFUSED, RegionView, ReleaseEntryFn,
    SHAPES_SYMBOL, ShapesFn, Text, UnitOut,
};
pub use features::Features;
pub use fence::{Fence, FencePoll, FenceWord};
#[cfg(not(daedalus_abi_baseline))]
pub use foreign::{ForeignEntry, ForeignInterfaces, ForeignInterfacesTable, ProvideForeignSet};
pub use foreign::{
    ForeignHandle, ForeignInterface, ForeignInterfaceInfo, ForeignInterfaceMismatch, ForeignOwner,
    ForeignRef, ProvideForeign, foreign_layout_hash,
};
#[cfg(feature = "std")]
pub use foreign_cell::foreign_records_made;
pub use foreign_cell::{
    FOREIGN_PENDING, ForeignRecord, ForeignRoom, ForeignTyped, OWNER_FOREIGN, SharedForeign,
    foreign_made_here, foreign_release, foreign_retain, input_foreign, output_foreign,
    retain_foreign,
};
#[cfg(feature = "std")]
pub use guard::panic_message;
pub use guard::{guard, guard_or, guard_step};
pub use handed::{
    FORWARD_PENDING, HANDOVER_PENDING, HandedRecord, OWNER_HANDED, SharedBytes, forward,
    handed_release, handed_retain,
};
pub use handle::Handle;
#[cfg(feature = "std")]
pub use held::{HeldRegions, Lease, LeaseCounts, Lend, Regions, WritableRegions};
pub use items::{LeItem, le_items, le_items_mut};
pub use layout::{DESCRIPTORS, FROZEN_HASH, SHAPES, abi_desc, layout_hash};
pub use message::MessageSink;
pub use out::{Written, write_out, write_text};
pub use patch::{PatchC, PatchOfferFn, PatchReadsFn, PatchReleaseFn};
pub use plain::PlainData;
pub use shape::{
    AbiDesc, FieldInfo, Grown, Mismatch, ShapeDesc, ShapeInfo, find, fits, read_grown,
};
pub use slots::{NO_SLOT, Slot, SlotState, Slots};
pub use status::Status;
pub use step::OwnedStep;
pub use step::{Step, StepEnd, StepWord};
pub use step_cx::{
    CONSTS_MOVED, DetailSink, Fault, FixedError, MetricCell, MetricId, NO_NODE, OWN_CODE, Progress,
    REASON_CAPACITY, REASON_CUT, RESTART, StepCx, own,
};
pub use version::{ABI_SYMBOL, AbiVersion, DAEDALUS_ABI};
pub use word::Word;
