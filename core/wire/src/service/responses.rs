//! What the server answers.

use super::channels::{ChannelInfo, ChannelSample};
use super::config::{PlanForm, TelemetryLevel};
use super::errors::Diagnostic;
use super::fields::{
    TypedValue, bad, flag, get_list, get_opt_str, get_strs, put_list, put_opt_str, put_strs,
};
use super::metrics::{MetricRow, decode_tail, encode_tail};
use super::nodes::NodeInfo;
use super::requests::{RunId, SubId};
use super::tap::TapSample;
use super::trace::TraceEntry;
use crate::codec::{Reader, Writer};
use crate::{Schema, WireError};

/// A list of names cut at a bound, with the exact count.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Names {
    pub names: Vec<String>,
    pub total: u32,
}

impl Names {
    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            put_strs(out, &self.names)?;
            out.u32(self.total);
            Ok(())
        })
    }

    fn decode(input: &mut Reader<'_>) -> Result<Names, WireError> {
        input.record(|input| {
            Ok(Names {
                names: get_strs(input)?,
                total: input.u32()?,
            })
        })
    }
}

/// What a loaded plugin brought.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginInfo {
    pub name: String,
    pub generation: u32,
    pub nodes: Vec<String>,
    pub backends: Vec<String>,
}

/// What taking a plugin out took, and whether its library closed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PluginOut {
    pub name: String,
    /// The generation taken out: the load of the name it was.
    pub generation: u32,
    /// The nodes that left the registry with it, conversions among them.
    pub nodes: Vec<String>,
    /// The backends that left the host with it.
    pub backends: Vec<String>,
    /// True when the library was closed once the host let go of everything of it. False while a
    /// value from it is still held somewhere (bytes it made, a handle, a value a run took out):
    /// the library closes when the last one is dropped.
    pub library_closed: bool,
}

impl PluginOut {
    /// What taking out `name` at `generation` took, with nothing listed and the library open;
    /// the fields are set after.
    pub fn new(name: impl Into<String>, generation: u32) -> PluginOut {
        PluginOut {
            name: name.into(),
            generation,
            ..PluginOut::default()
        }
    }
}

/// What planning a graph gave.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanSummary {
    pub graph: String,
    pub hash: u64,
    pub form: PlanForm,
    pub nodes: u32,
    pub edges: u32,
    pub regions: u32,
    pub steps: u32,
    /// True when the plan came from the cache.
    pub cached: bool,
    /// What the lints found. Planning succeeded, so none is an error.
    pub diagnostics: Vec<Diagnostic>,
    /// The plan explained as text, when the request asked to inspect it.
    pub explain: Option<String>,
}

/// What a batch of ticks did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepSummary {
    /// Ticks run by this request.
    pub ticks: u32,
    /// The run's tick number after them.
    pub tick: u64,
    pub step_calls: u64,
    pub faults: u64,
    pub skipped: u64,
    /// True when the last tick had nothing to do.
    pub idle: bool,
}

/// The state carry report of a reload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CarryReport {
    /// Same body: state carried.
    pub carried: Names,
    /// Same node, new body: state started fresh.
    pub fresh: Names,
    pub added: Names,
    pub removed: Names,
    pub removed_ports: Names,
    /// Values dropped with removed ports.
    pub dropped_values: u32,
}

/// Where a run is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunState {
    Running,
    /// Cancel was asked. The run still exists until it is stopped.
    Cancelled,
    Stopped,
}

impl RunState {
    pub const ALL: [RunState; 3] = [RunState::Running, RunState::Cancelled, RunState::Stopped];

    pub const fn name(self) -> &'static str {
        match self {
            RunState::Running => "running",
            RunState::Cancelled => "cancelled",
            RunState::Stopped => "stopped",
        }
    }

    fn decode(input: &mut Reader<'_>) -> Result<RunState, WireError> {
        let tag = input.u8()?;
        RunState::ALL
            .into_iter()
            .find(|state| *state as u8 == tag)
            .ok_or(bad("run state", u32::from(tag)))
    }
}

/// One host port of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortInfo {
    pub name: String,
    pub input: bool,
    pub type_key: String,
}

/// One run, as inspect shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunInfo {
    pub run: RunId,
    pub session: String,
    pub graph: String,
    pub state: RunState,
    pub tick: u64,
    pub faults: u64,
    pub ports: Vec<PortInfo>,
    pub nodes: Vec<String>,
    /// The active run's plan explanation JSON (per-edge conversions, transfers, in-place status
    /// and concerns), when planned on this host. `None` for a made plan bound without the
    /// planner or from a server built before this field.
    pub plan_explain: Option<String>,
    /// True when the run is driven continuously by the host's background runner.
    pub auto_step: bool,
}

impl RunInfo {
    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.u64(self.run);
            out.str(&self.session)?;
            out.str(&self.graph)?;
            out.u8(self.state as u8);
            out.u64(self.tick);
            out.u64(self.faults);
            put_list(out, &self.ports, |out, port| {
                out.record(|out| {
                    out.str(&port.name)?;
                    out.bool(port.input);
                    out.str(&port.type_key)
                })
            })?;
            put_strs(out, &self.nodes)?;
            put_opt_str(out, &self.plan_explain)?;
            out.bool(self.auto_step);
            Ok(())
        })
    }

    fn decode(input: &mut Reader<'_>) -> Result<RunInfo, WireError> {
        input.record(|input| {
            let run = input.u64()?;
            let session = input.str()?;
            let graph = input.str()?;
            let state = RunState::decode(input)?;
            let tick = input.u64()?;
            let faults = input.u64()?;
            let ports = get_list(input, |input| {
                input.record(|input| {
                    Ok(PortInfo {
                        name: input.str()?,
                        input: flag(input, "port direction")?,
                        type_key: input.str()?,
                    })
                })
            })?;
            let nodes = get_strs(input)?;
            let plan_explain = if input.more() {
                get_opt_str(input)?
            } else {
                None
            };
            let auto_step = if input.more() {
                flag(input, "auto step flag")?
            } else {
                false
            };
            Ok(RunInfo {
                run,
                session,
                graph,
                state,
                tick,
                faults,
                ports,
                nodes,
                plan_explain,
                auto_step,
            })
        })
    }
}

/// The plan cache's counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheInfo {
    pub entries: u32,
    pub hits: u64,
    pub misses: u64,
}

/// One step's record in a run's telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelemetryRow {
    pub step: u32,
    /// The nodes the step covers.
    pub nodes: Vec<String>,
    pub calls: u32,
    pub failures: u32,
    pub backing_off: bool,
    pub disabled: bool,
    pub auto_off: bool,
    /// Runs of the step that were timed, the time they took together, and the bytes the step
    /// published. All zero when the run has no probe. Added together after the first version:
    /// a server built before them sends none.
    pub timed_runs: u32,
    pub time_ns: u64,
    pub bytes: u64,
    /// Per-step timing percentiles and exact maximum over timed runs, in nanoseconds. All zero
    /// when the run has no probe or from a server built before them.
    pub p50_ns: u64,
    pub p90_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
}

/// A run's telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelemetryInfo {
    pub run: RunId,
    pub level: TelemetryLevel,
    pub tick: u64,
    pub step_calls: u64,
    pub faults: u64,
    pub skipped: u64,
    /// One row per step. Empty below the detailed level.
    pub rows: Vec<TelemetryRow>,
    /// The metrics the run's nodes reported: one row per metric, in node order. Empty below the
    /// detailed level, and for a run started without node metrics. A server built before metrics
    /// sends none. Fills up to the reply's byte budget, and the rest are counted in
    /// `metrics_omitted`.
    pub metrics: Vec<MetricRow>,
    /// How many metric rows were left out of this reply because the rest would not fit its byte
    /// budget. The rows sent and this count add up to every metric row the run has. Zero when
    /// nothing was left out, and always zero from a server built before metrics.
    pub metrics_omitted: u32,
    /// Wall-clock nanoseconds since the run started (or last reloaded). Zero from an older server.
    pub elapsed_ns: u64,
    /// Sum of timed tick durations across the run, in nanoseconds, for computing each step's
    /// share of frame time. Zero when the probe is off or from an older server.
    pub timed_tick_ns: u64,
}

/// The host as a whole.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostInfo {
    pub sessions: Vec<String>,
    /// The graphs stored in the request's session.
    pub graphs: Vec<String>,
    /// Every run, whichever session started it.
    pub runs: Vec<RunBrief>,
    pub plugins: Vec<String>,
}

/// One run in a host listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunBrief {
    pub run: RunId,
    pub session: String,
    pub graph: String,
    pub state: RunState,
    /// True when the run is driven continuously by the host's background runner.
    pub auto_step: bool,
}

/// What an inspect found. A later build may add kinds, so a match needs a wildcard arm.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Inspection {
    Run(RunInfo),
    Graph {
        name: String,
        json: String,
    },
    Cache(CacheInfo),
    Telemetry(TelemetryInfo),
    Host(HostInfo),
    /// One page of the nodes the host can run, sorted by id. `next` is the last id on the page
    /// when more follow it, to send as the next request's `after`, and `None` on the last page.
    Nodes {
        nodes: Vec<NodeInfo>,
        next: Option<String>,
    },
}

impl Inspection {
    fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        match self {
            Inspection::Run(info) => {
                out.u8(0);
                info.encode(out)?;
            }
            Inspection::Graph { name, json } => {
                out.u8(1);
                out.str(name)?;
                out.str(json)?;
            }
            Inspection::Cache(info) => {
                out.u8(2);
                out.u32(info.entries);
                out.u64(info.hits);
                out.u64(info.misses);
            }
            Inspection::Telemetry(info) => {
                out.u8(3);
                out.u64(info.run);
                out.u8(info.level as u8);
                out.u64(info.tick);
                out.u64(info.step_calls);
                out.u64(info.faults);
                out.u64(info.skipped);
                put_list(out, &info.rows, |out, row| {
                    out.record(|out| {
                        out.u32(row.step);
                        put_strs(out, &row.nodes)?;
                        out.u32(row.calls);
                        out.u32(row.failures);
                        out.bool(row.backing_off);
                        out.bool(row.disabled);
                        out.bool(row.auto_off);
                        out.u32(row.timed_runs);
                        out.u64(row.time_ns);
                        out.u64(row.bytes);
                        out.u64(row.p50_ns);
                        out.u64(row.p90_ns);
                        out.u64(row.p99_ns);
                        out.u64(row.max_ns);
                        Ok(())
                    })
                })?;
                encode_tail(info, out)?;
            }
            Inspection::Host(info) => {
                out.u8(4);
                put_strs(out, &info.sessions)?;
                put_strs(out, &info.graphs)?;
                put_list(out, &info.runs, |out, run| {
                    out.record(|out| {
                        out.u64(run.run);
                        out.str(&run.session)?;
                        out.str(&run.graph)?;
                        out.u8(run.state as u8);
                        out.bool(run.auto_step);
                        Ok(())
                    })
                })?;
                put_strs(out, &info.plugins)?;
            }
            Inspection::Nodes { nodes, next } => {
                out.u8(5);
                super::nodes::encode_page(out, nodes, next)?;
            }
        }
        Ok(())
    }

    fn decode(input: &mut Reader<'_>) -> Result<Inspection, WireError> {
        Ok(match input.u8()? {
            0 => Inspection::Run(RunInfo::decode(input)?),
            1 => Inspection::Graph {
                name: input.str()?,
                json: input.str()?,
            },
            2 => Inspection::Cache(CacheInfo {
                entries: input.u32()?,
                hits: input.u64()?,
                misses: input.u64()?,
            }),
            3 => {
                let mut info = TelemetryInfo {
                    run: input.u64()?,
                    level: TelemetryLevel::decode(input)?,
                    tick: input.u64()?,
                    step_calls: input.u64()?,
                    faults: input.u64()?,
                    skipped: input.u64()?,
                    rows: get_list(input, |input| {
                        input.record(|input| {
                            let mut row = TelemetryRow {
                                step: input.u32()?,
                                nodes: get_strs(input)?,
                                calls: input.u32()?,
                                failures: input.u32()?,
                                backing_off: flag(input, "backing off")?,
                                disabled: flag(input, "disabled")?,
                                auto_off: flag(input, "auto off")?,
                                ..TelemetryRow::default()
                            };
                            // Added together: all three are there, or none is.
                            if input.more() {
                                row.timed_runs = input.u32()?;
                                row.time_ns = input.u64()?;
                                row.bytes = input.u64()?;
                            }
                            if input.more() {
                                row.p50_ns = input.u64()?;
                                row.p90_ns = input.u64()?;
                                row.p99_ns = input.u64()?;
                                row.max_ns = input.u64()?;
                            }
                            Ok(row)
                        })
                    })?,
                    ..TelemetryInfo::default()
                };
                decode_tail(input, &mut info)?;
                Inspection::Telemetry(info)
            }
            4 => Inspection::Host(HostInfo {
                sessions: get_strs(input)?,
                graphs: get_strs(input)?,
                runs: get_list(input, |input| {
                    input.record(|input| {
                        let run = input.u64()?;
                        let session = input.str()?;
                        let graph = input.str()?;
                        let state = RunState::decode(input)?;
                        let auto_step = if input.more() {
                            flag(input, "auto step flag")?
                        } else {
                            false
                        };
                        Ok(RunBrief {
                            run,
                            session,
                            graph,
                            state,
                            auto_step,
                        })
                    })
                })?,
                plugins: get_strs(input)?,
            }),
            5 => {
                let (nodes, next) = super::nodes::decode_page(input)?;
                Inspection::Nodes { nodes, next }
            }
            tag => return Err(bad("inspection", u32::from(tag))),
        })
    }
}

/// A successful answer. A later build may add variants, so a match needs a wildcard arm.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Reply {
    Pong {
        version: u32,
    },
    /// Done, with nothing to say: unwatch, cancel, cache clear.
    Ack,
    Plugin(PluginInfo),
    /// A graph was stored or patched. The diagnostics are what the lints found in it.
    Graph {
        name: String,
        diagnostics: Vec<Diagnostic>,
    },
    Plan(PlanSummary),
    Started {
        run: RunId,
    },
    /// A feed was taken. `dropped` is true when the port's policy gave a value up for it.
    Fed {
        woke: u32,
        dropped: bool,
    },
    Stepped(StepSummary),
    /// What a take found. `None` when the port had nothing.
    Value(Option<TypedValue>),
    Watching {
        sub: SubId,
    },
    Reloaded(CarryReport),
    /// A run stopped. `dropped` counts the values an immediate stop threw away. `timed_out` is
    /// true when a draining stop ran out of time and cancelled the run instead; a host built
    /// before it sends nothing, which reads as false.
    Stopped {
        run: RunId,
        tick: u64,
        dropped: u32,
        timed_out: bool,
    },
    Inspection(Inspection),
    Trace(Vec<TraceEntry>),
    /// A made plan, as the bytes a host loads, and a hash of them that names the plan.
    Made {
        hash: u64,
        bytes: Vec<u8>,
    },
    /// A plugin was taken out.
    PluginOut(PluginOut),
    /// Currently published inter-pipeline channels.
    Channels(Vec<ChannelInfo>),
    /// Latest captured sample from a stage tap (`None` when nothing has been captured yet).
    TapSample(Option<TapSample>),
    /// Latest value read from a bus channel (`None` when never published).
    ChannelSample(Option<ChannelSample>),
}

fn put_diagnostics(out: &mut Writer, items: &[Diagnostic]) -> Result<(), WireError> {
    put_list(out, items, |out, item| item.encode(out))
}

impl Reply {
    pub(crate) fn encode(&self, out: &mut Writer, codecs: &Schema) -> Result<(), WireError> {
        match self {
            Reply::Pong { version } => {
                out.u8(0);
                out.u32(*version);
            }
            Reply::Ack => out.u8(1),
            Reply::Plugin(info) => {
                out.u8(2);
                out.str(&info.name)?;
                out.u32(info.generation);
                put_strs(out, &info.nodes)?;
                put_strs(out, &info.backends)?;
            }
            Reply::Graph { name, diagnostics } => {
                out.u8(3);
                out.str(name)?;
                put_diagnostics(out, diagnostics)?;
            }
            Reply::Plan(plan) => {
                out.u8(4);
                out.str(&plan.graph)?;
                out.u64(plan.hash);
                out.u8(plan.form as u8);
                out.u32(plan.nodes);
                out.u32(plan.edges);
                out.u32(plan.regions);
                out.u32(plan.steps);
                out.bool(plan.cached);
                put_diagnostics(out, &plan.diagnostics)?;
                put_opt_str(out, &plan.explain)?;
            }
            Reply::Started { run } => {
                out.u8(5);
                out.u64(*run);
            }
            Reply::Fed { woke, dropped } => {
                out.u8(6);
                out.u32(*woke);
                out.bool(*dropped);
            }
            Reply::Stepped(summary) => {
                out.u8(7);
                out.u32(summary.ticks);
                out.u64(summary.tick);
                out.u64(summary.step_calls);
                out.u64(summary.faults);
                out.u64(summary.skipped);
                out.bool(summary.idle);
            }
            Reply::Value(value) => {
                out.u8(8);
                match value {
                    None => out.u8(0),
                    Some(value) => {
                        out.u8(1);
                        value.encode(out, codecs)?;
                    }
                }
            }
            Reply::Watching { sub } => {
                out.u8(9);
                out.u64(*sub);
            }
            Reply::Reloaded(report) => {
                out.u8(10);
                for names in [
                    &report.carried,
                    &report.fresh,
                    &report.added,
                    &report.removed,
                    &report.removed_ports,
                ] {
                    names.encode(out)?;
                }
                out.u32(report.dropped_values);
            }
            Reply::Stopped {
                run,
                tick,
                dropped,
                timed_out,
            } => {
                out.u8(11);
                out.u64(*run);
                out.u64(*tick);
                out.u32(*dropped);
                out.bool(*timed_out);
            }
            Reply::Inspection(inspection) => {
                out.u8(12);
                inspection.encode(out)?;
            }
            Reply::Trace(entries) => {
                out.u8(13);
                put_list(out, entries, |out, entry| entry.encode(out))?;
            }
            Reply::Made { hash, bytes } => {
                out.u8(14);
                out.u64(*hash);
                out.bytes(bytes)?;
            }
            Reply::PluginOut(taken) => {
                out.u8(15);
                out.str(&taken.name)?;
                out.u32(taken.generation);
                put_strs(out, &taken.nodes)?;
                put_strs(out, &taken.backends)?;
                out.bool(taken.library_closed);
            }
            Reply::Channels(channels) => {
                out.u8(16);
                put_list(out, channels, |out, channel| channel.encode(out))?;
            }
            Reply::TapSample(sample) => {
                out.u8(17);
                match sample {
                    None => out.u8(0),
                    Some(sample) => {
                        out.u8(1);
                        sample.encode(out)?;
                    }
                }
            }
            Reply::ChannelSample(sample) => {
                out.u8(18);
                match sample {
                    None => out.u8(0),
                    Some(sample) => {
                        out.u8(1);
                        sample.encode(out)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn decode(input: &mut Reader<'_>, codecs: &Schema) -> Result<Reply, WireError> {
        Ok(match input.u8()? {
            0 => Reply::Pong {
                version: input.u32()?,
            },
            1 => Reply::Ack,
            2 => Reply::Plugin(PluginInfo {
                name: input.str()?,
                generation: input.u32()?,
                nodes: get_strs(input)?,
                backends: get_strs(input)?,
            }),
            3 => Reply::Graph {
                name: input.str()?,
                diagnostics: get_list(input, Diagnostic::decode)?,
            },
            4 => Reply::Plan(PlanSummary {
                graph: input.str()?,
                hash: input.u64()?,
                form: PlanForm::decode(input)?,
                nodes: input.u32()?,
                edges: input.u32()?,
                regions: input.u32()?,
                steps: input.u32()?,
                cached: flag(input, "cached flag")?,
                diagnostics: get_list(input, Diagnostic::decode)?,
                explain: get_opt_str(input)?,
            }),
            5 => Reply::Started { run: input.u64()? },
            6 => Reply::Fed {
                woke: input.u32()?,
                dropped: flag(input, "dropped flag")?,
            },
            7 => Reply::Stepped(StepSummary {
                ticks: input.u32()?,
                tick: input.u64()?,
                step_calls: input.u64()?,
                faults: input.u64()?,
                skipped: input.u64()?,
                idle: flag(input, "idle flag")?,
            }),
            8 => Reply::Value(match flag(input, "value flag")? {
                false => None,
                true => Some(TypedValue::decode(input, codecs)?),
            }),
            9 => Reply::Watching { sub: input.u64()? },
            10 => Reply::Reloaded(CarryReport {
                carried: Names::decode(input)?,
                fresh: Names::decode(input)?,
                added: Names::decode(input)?,
                removed: Names::decode(input)?,
                removed_ports: Names::decode(input)?,
                dropped_values: input.u32()?,
            }),
            11 => Reply::Stopped {
                run: input.u64()?,
                tick: input.u64()?,
                dropped: input.u32()?,
                timed_out: input.more() && flag(input, "timed out flag")?,
            },
            12 => Reply::Inspection(Inspection::decode(input)?),
            13 => Reply::Trace(get_list(input, TraceEntry::decode)?),
            14 => Reply::Made {
                hash: input.u64()?,
                bytes: input.bytes()?,
            },
            15 => Reply::PluginOut(PluginOut {
                name: input.str()?,
                generation: input.u32()?,
                nodes: get_strs(input)?,
                backends: get_strs(input)?,
                library_closed: flag(input, "library closed flag")?,
            }),
            16 => Reply::Channels(get_list(input, ChannelInfo::decode)?),
            17 => Reply::TapSample(match flag(input, "tap sample flag")? {
                false => None,
                true => Some(TapSample::decode(input)?),
            }),
            18 => Reply::ChannelSample(match flag(input, "channel sample flag")? {
                false => None,
                true => Some(ChannelSample::decode(input)?),
            }),
            tag => return Err(bad("reply", u32::from(tag))),
        })
    }
}
