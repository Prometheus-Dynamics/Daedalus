//! A zero-alloc static tilt-to-threshold/mode graph with live host parameter overrides.
//!
//! ```text
//! host.accel_x (latest) -> smooth(alpha) -> threshold(base, span) -> host.threshold (latest)
//!                                        \-> mode(override_mode)  -> host.mode      (latest)
//! ```
//!
//! Default chip builds pull only `daedalus-cpu` (`chip-params`, zero third-party crates, zero proc
//! macros). Host-side planning (`--features plan`) regenerates and verifies `generated/tilt.rs`.

#![no_std]
#![forbid(unsafe_code)]

pub mod nodes;

/// The generated `Graph`, `PARAM_NAMES`, `PARAMS`, and `impl Tunable`.
pub mod tilt {
    include!("../generated/tilt.rs");
}

pub use tilt::{Graph, PARAM_NAMES, PARAMS};
