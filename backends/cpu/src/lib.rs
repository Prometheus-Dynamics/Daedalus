//! The CPU backend. A `#[node]` function becomes a step: a wrapper that binds each of its cells
//! to a parameter, calls the function, and writes what it returned.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "alloc")]
mod backend;
mod body;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_alerts;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_anomalies;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_bench;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_bench_diff;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_bench_report;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_capture_dir;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_csv;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_dashboard;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_diff;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_html;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_json;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_json_ext;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_log;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_log_merge;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_openmetrics;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_openmetrics_ext;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_serial;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_serial_parse;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_timeline_html;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_web;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_web_bundle;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_web_routes;
#[cfg(all(feature = "std", feature = "chip-params"))]
mod fleet_web_server;
#[cfg(all(feature = "std", feature = "chip-params"))]
pub mod param_host;
#[cfg(all(feature = "alloc", feature = "chip-params"))]
mod param_mark;
#[cfg(all(feature = "alloc", any(feature = "blob", feature = "source")))]
mod queue_shape;
pub mod scalar_kind;
pub mod shape;
pub mod steps;

#[cfg(feature = "blob")]
pub mod blob;
#[cfg(feature = "chip")]
pub mod chip;
// A node made at run time is registered as an owned record, which the registry has with `std`.
#[cfg(feature = "std")]
pub mod closure;
#[cfg(all(feature = "alloc", feature = "merge"))]
pub(crate) mod merge;
#[cfg(feature = "std")]
pub mod plugin;
#[cfg(feature = "source")]
pub mod source;
#[cfg(feature = "std")]
mod timed;

#[cfg(feature = "alloc")]
pub use backend::{BACKEND_ID, CpuBackend, HOST_SPACE};
pub use daedalus_abi::{Fault, FixedError, StepCx as Ctx};
pub use steps::ports::{FanIn, FanItem};
#[cfg(feature = "alloc")]
pub use steps::{ListView, OutView, Refused, literal_bytes_kept, values_held};
#[cfg(feature = "std")]
pub use timed::Timed;
