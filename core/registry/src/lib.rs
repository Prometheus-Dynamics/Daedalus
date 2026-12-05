//! The id is the node. A node's definition has two parts: what the graph sees, and how it runs.
//! Each `#[node]` emits one constant record holding both, and the registry joins records that
//! share an id. The records need no heap, so they can live in statics on any target. The registry
//! itself is built when a host starts.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

#[cfg(feature = "std")]
mod error;
#[cfg(feature = "std")]
mod expr_bytes;
mod held;
#[cfg(feature = "std")]
mod offer;
#[cfg(feature = "std")]
mod owned;
mod record;
#[cfg(feature = "std")]
mod registry;
#[cfg(feature = "std")]
mod requires;
pub mod self_check;
#[cfg(feature = "std")]
mod types;

#[cfg(feature = "std")]
pub use error::{KeyMismatch, RegError};
#[cfg(feature = "std")]
pub use expr_bytes::expr_from_bytes;
pub use held::HeldForm;
#[cfg(feature = "std")]
pub use offer::OfferData;
#[cfg(feature = "std")]
pub use owned::{
    OwnedBody, OwnedConfig, OwnedDecl, OwnedFanIn, OwnedMetric, OwnedPort, OwnedRule,
    promoted_declarations,
};
pub use record::{
    BodyRecord, ConfigDecl, Conversion, FanInDecl, Fire, MetricDecl, MetricUnit, NoCode, NodeDecl,
    NodeRecord, PortDecl, PortRule, Provider, SourceAt, StateDecl, TransferClass, TransferRecord,
    TypeRef, TypedParts, TypedRule, port_type,
};
#[cfg(feature = "std")]
pub use registry::{ConversionEntry, Entry, Registry, TakenOut};
#[cfg(feature = "std")]
pub use requires::RequireError;
#[cfg(feature = "std")]
pub use types::{TypeRecord, TypeTable};

/// What the macros' generated code names. Not part of the interface.
#[doc(hidden)]
pub mod __private;
