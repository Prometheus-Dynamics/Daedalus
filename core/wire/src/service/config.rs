//! Planning and start configuration types on the service wire.

use super::fields::{bad, flag, get_strs, put_strs};
use crate::WireError;
use crate::codec::{Reader, Writer};

/// The form a plan is asked for in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlanForm {
    #[default]
    Steps,
    Blob,
    Source,
}

impl PlanForm {
    pub const ALL: [PlanForm; 3] = [PlanForm::Steps, PlanForm::Blob, PlanForm::Source];

    pub const fn name(self) -> &'static str {
        match self {
            PlanForm::Steps => "steps",
            PlanForm::Blob => "blob",
            PlanForm::Source => "source",
        }
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<PlanForm, WireError> {
        let tag = input.u8()?;
        PlanForm::ALL
            .into_iter()
            .find(|form| *form as u8 == tag)
            .ok_or(bad("plan form", u32::from(tag)))
    }
}

/// How to plan a graph.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanOptions {
    pub form: PlanForm,
    /// Also return the plan's explanation as text.
    pub inspect: bool,
    /// Backend ids in the order ties go to. Empty leaves the host's own order.
    pub priority: Vec<String>,
}

impl PlanOptions {
    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.u8(self.form as u8);
            out.bool(self.inspect);
            put_strs(out, &self.priority)
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<PlanOptions, WireError> {
        input.record(|input| {
            Ok(PlanOptions {
                form: PlanForm::decode(input)?,
                inspect: flag(input, "inspect flag")?,
                priority: get_strs(input)?,
            })
        })
    }
}

/// How much a run records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TelemetryLevel {
    Off,
    #[default]
    Basic,
    Detailed,
    Trace,
}

impl TelemetryLevel {
    pub const ALL: [TelemetryLevel; 4] = [
        TelemetryLevel::Off,
        TelemetryLevel::Basic,
        TelemetryLevel::Detailed,
        TelemetryLevel::Trace,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            TelemetryLevel::Off => "off",
            TelemetryLevel::Basic => "basic",
            TelemetryLevel::Detailed => "detailed",
            TelemetryLevel::Trace => "trace",
        }
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<TelemetryLevel, WireError> {
        let tag = input.u8()?;
        TelemetryLevel::ALL
            .into_iter()
            .find(|level| *level as u8 == tag)
            .ok_or(bad("telemetry level", u32::from(tag)))
    }
}

/// How to start a run. A zero leaves the host's default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartConfig {
    /// The capacity of a FIFO edge that declares none.
    pub fifo_capacity: u32,
    /// How many failure reports the run keeps.
    pub fault_reports: u32,
    pub telemetry: TelemetryLevel,
    /// Run every node as its own step, for finding a faulty node.
    pub unmerged: bool,
    /// Backend ids in the order ties go to. Empty leaves the host's own order.
    pub priority: Vec<String>,
    /// Keep what the nodes' bodies report as their metrics, for the run's telemetry at the
    /// detailed level and above. Off unless asked: a client built before this field sends none,
    /// which is off.
    pub node_metrics: bool,
    /// How many ticks of overhead the run keeps, each step timed. Zero leaves the probe off, and
    /// it is the default: a client built before this field sends none, which is zero. A host
    /// refuses a value above its cap, naming both (see the host's `OVERHEAD_WINDOW_CAP`).
    pub overhead_window: u32,
    /// Drive the run continuously on a background thread in the host with no artificial pacing,
    /// snapshotting each host output port's latest value for non-destructive `Peek`. Off by
    /// default: a client built before this field sends none, which is off.
    pub auto_step: bool,
}

impl StartConfig {
    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.u32(self.fifo_capacity);
            out.u32(self.fault_reports);
            out.u8(self.telemetry as u8);
            out.bool(self.unmerged);
            put_strs(out, &self.priority)?;
            // Added after the first version: always written, so a later field at the end of this
            // record is read after them. A server built before them reads the record without.
            out.bool(self.node_metrics);
            out.u32(self.overhead_window);
            out.bool(self.auto_step);
            Ok(())
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<StartConfig, WireError> {
        input.record(|input| {
            let mut config = StartConfig {
                fifo_capacity: input.u32()?,
                fault_reports: input.u32()?,
                telemetry: TelemetryLevel::decode(input)?,
                unmerged: flag(input, "unmerged flag")?,
                priority: get_strs(input)?,
                ..StartConfig::default()
            };
            // Added together: both are there, or neither is, and neither is a client built before.
            if input.more() {
                config.node_metrics = flag(input, "node metrics flag")?;
                config.overhead_window = input.u32()?;
            }
            if input.more() {
                config.auto_step = flag(input, "auto step flag")?;
            }
            Ok(config)
        })
    }
}
