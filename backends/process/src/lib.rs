//! The process backend. A node whose body is served by a worker process runs there: the worker
//! speaks the wire protocol on its stdin and stdout, and this backend supervises it. A worker
//! that dies, hangs or faults makes its region report a fault. It respawns after a backoff capped
//! at 8 s, and never gives up on its own. An operator disables a backend by hand.
//!
//! The crate has no `unsafe`. Values cross as the bytes of their slots, read through
//! `daedalus_abi::Slot::bytes`.

#![forbid(unsafe_code)]

mod backoff;
mod child;
mod declare;
mod error;
mod log;
mod reader;
mod region;
mod spec;
mod supervise;
mod telemetry;
mod vet;
mod wire_space;

pub use backoff::{BASE_DELAY, MAX_DELAY, delay_after};
pub use daedalus_wire::LogLevel;
pub use declare::{owned_decl, type_expr};
pub use error::ProcessError;
pub use log::WorkerLog;
pub use region::{BACKEND_ID, Greeted, Greeter, HOST, LENT, ProcessBackend, WorkerStatus};
pub use spec::{STARTUP_BACKSTOP, WorkerSpec};
pub use telemetry::Snapshot;
pub use wire_space::{CPU_WIRE, FROM_WORKER, LENT_TO_CPU, TO_WORKER};
