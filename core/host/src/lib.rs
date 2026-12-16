//! The host around one loaded graph. A host feeds values into input ports, runs ticks, and takes
//! values out of output ports. It holds no `unsafe`: the runner's safe value API does the work.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]
// Errors carry their port and type names inline, so a refused call allocates nothing. That makes
// the error type large on purpose.
#![allow(clippy::result_large_err)]

#[cfg(not(feature = "std"))]
extern crate alloc as std;

#[cfg(feature = "alloc-probe")]
pub mod alloc_probe;
#[cfg(feature = "listen")]
pub mod builtins;
#[cfg(feature = "std")]
pub mod channel_bus;
mod config_cache;
#[cfg(feature = "std")]
mod control;
#[cfg(feature = "std")]
mod detail;
#[cfg(feature = "std")]
mod diagnostics;
#[cfg(feature = "std")]
pub mod domain;
#[cfg(feature = "std")]
mod drive;
#[cfg(feature = "std")]
mod edge_names;
#[cfg(feature = "std")]
mod fan_out;
#[cfg(feature = "std")]
mod fault;
mod freshness;
mod held;
mod inbound;
#[cfg(all(feature = "std", target_os = "linux"))]
pub mod inbound_fd;
mod inspect;
#[cfg(feature = "std")]
mod intern;
mod introspect;
mod io;
mod label;
mod lay_out;
#[cfg(feature = "listen")]
pub mod listen;
#[cfg(feature = "std")]
mod load;
#[cfg(feature = "std")]
mod patch;
mod ports;
#[cfg(feature = "std")]
mod progress;
#[cfg(feature = "std")]
mod recovery;
#[cfg(feature = "std")]
mod reload;
#[cfg(feature = "std")]
mod report;
mod serializers;
#[cfg(feature = "std")]
mod settle;
#[cfg(feature = "std")]
mod snapshot;
mod state;
#[cfg(feature = "std")]
pub mod stream;
#[cfg(feature = "std")]
pub mod sync_group;
mod take;
#[cfg(feature = "std")]
mod tap;
mod telemetry;
mod tick_overhead;
#[cfg(feature = "std")]
mod unmerged;
mod value;
#[cfg(feature = "std")]
mod wait;

pub use daedalus_runner::TickReport;

pub use config_cache::ConfigCache;
#[cfg(feature = "std")]
pub use control::ControlError;
#[cfg(feature = "std")]
pub use detail::FaultDetail;
#[cfg(feature = "std")]
pub use diagnostics::{PlanReport, StepReport, render_error};
#[cfg(feature = "std")]
pub use drive::StopHandle;
#[cfg(feature = "std")]
pub use fault::FaultReport;
pub use inbound::{Drops, PortPolicy};
pub use inspect::{PayloadInspection, PayloadSummary};
pub use introspect::PortInfo;
pub use io::{FeedOutcome, Host, HostError};
pub use label::{LABEL_BYTES, Label};
#[cfg(feature = "std")]
pub use load::{
    LoadError, LoadOptions, LoadedHost, METRIC_TRACE_CAP, MetricInfo, MetricRow, probe_clock,
};
#[cfg(feature = "std")]
pub use patch::{ConstTable, ConstValue, PatchError, PatchOutcome};
pub use ports::{Dir, PortSpec, Ports, PortsError};
#[cfg(feature = "std")]
pub use progress::NodeProgress;
#[cfg(feature = "std")]
pub use recovery::{RECOVERY_KEY, RETRIES_KEY};
#[cfg(feature = "std")]
pub use reload::ReloadError;
#[cfg(feature = "std")]
pub use report::ReloadReport;
pub use serializers::{SerializerEntry, ValueDeserializer, ValueSerializer, ValueSerializers};
#[cfg(feature = "std")]
pub use settle::{WaitOutcome, Waited};
pub use state::{Codec, StateCodec, StateStore};
#[cfg(feature = "std")]
pub use state::{SnapshotError, restore_json, snapshot_json};
#[cfg(feature = "std")]
pub use tap::TapPortMeta;
pub use telemetry::{Event, EventLog, ExecutionReport, Level, MetricEvent, NodeRow, Telemetry};
pub use tick_overhead::{TickOverheadReport, TickOverheadWindow};
#[cfg(feature = "std")]
pub use unmerged::UnmergedError;
pub use value::HostValue;
#[cfg(feature = "std")]
pub use wait::{InboundSignal, InboundWait, InboundWaiter};
