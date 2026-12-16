//! One typed method per op. Each sends the op in the client's session and waits for its answer.

use daedalus_wire::service::{
    CacheAction, CacheInfo, CarryReport, ChannelInfo, ChannelSample, Diagnostic, EventKinds,
    InspectTarget, Inspection, Op, OpRef, PlanOptions, PlanSummary, PluginInfo, PluginOut, Reply,
    RunId, SESSION_CAP, StartConfig, StepSummary, StopMode, TapSample, TraceEntry, TypedValue,
    WatchTarget,
};

use crate::connect::{Client, ClientError};
use crate::watch::Watch;

/// What a feed did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fed {
    /// How many consumer steps were woken.
    pub woke: u32,
    /// True when the port's policy gave a value up for this one.
    pub dropped: bool,
}

/// How a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stopped {
    /// The run's last tick.
    pub tick: u64,
    /// Values thrown away by an immediate stop.
    pub dropped: u32,
    /// True when a draining stop ran out of time and the run was cancelled instead.
    pub timed_out: bool,
}

fn unexpected<T>(op: &'static str, reply: Reply) -> Result<T, ClientError> {
    Err(ClientError::Unexpected {
        op,
        reply: format!("{reply:?}"),
    })
}

impl Client {
    /// The same connection, with requests in the session `name`. A session is a namespace for
    /// graph names. Runs are visible from every session.
    pub fn in_session(&self, name: &str) -> Result<Client, ClientError> {
        if name.is_empty() || name.len() > SESSION_CAP {
            return Err(ClientError::BadSession(name.len()));
        }
        Ok(self.with_session(name))
    }

    /// Asks the server for its protocol version.
    pub fn ping(&self) -> Result<u32, ClientError> {
        match self.call(Op::Ping)? {
            Reply::Pong { version } => Ok(version),
            other => unexpected("ping", other),
        }
    }

    pub fn load_plugin(&self, path: &str) -> Result<PluginInfo, ClientError> {
        let path = path.to_owned();
        match self.call(Op::LoadPlugin { path })? {
            Reply::Plugin(info) => Ok(info),
            other => unexpected("load_plugin", other),
        }
    }

    /// Takes the loaded plugin `name` out of the host: its nodes and backends go, and the answer
    /// says whether its library closed. Refused, naming them, while runs use it, and refused as
    /// `unsupported` by a host that loads no plugins or was built before the op.
    pub fn take_out_plugin(&self, name: &str) -> Result<PluginOut, ClientError> {
        let name = name.to_owned();
        match self.call(Op::TakeOutPlugin { name })? {
            Reply::PluginOut(taken) => Ok(taken),
            other => unexpected("take_out_plugin", other),
        }
    }

    /// Stores a graph document under `name`. Returns what the lints found in it.
    pub fn put_graph(&self, name: &str, json: &str) -> Result<Vec<Diagnostic>, ClientError> {
        let op = Op::PutGraph {
            name: name.to_owned(),
            json: json.to_owned(),
        };
        match self.call(op)? {
            Reply::Graph { diagnostics, .. } => Ok(diagnostics),
            other => unexpected("put_graph", other),
        }
    }

    /// Applies a patch document to a stored graph.
    pub fn patch_graph(&self, graph: &str, patch: &str) -> Result<Vec<Diagnostic>, ClientError> {
        let op = Op::PatchGraph {
            graph: graph.to_owned(),
            patch: patch.to_owned(),
        };
        match self.call(op)? {
            Reply::Graph { diagnostics, .. } => Ok(diagnostics),
            other => unexpected("patch_graph", other),
        }
    }

    /// Deletes a stored graph or made plan from the client's session. Running runs are untouched.
    pub fn delete_graph(&self, name: &str) -> Result<(), ClientError> {
        let op = Op::DeleteGraph {
            name: name.to_owned(),
        };
        match self.call(op)? {
            Reply::Ack => Ok(()),
            other => unexpected("delete_graph", other),
        }
    }

    /// Renames a stored graph or made plan within the client's session.
    pub fn rename_graph(&self, from: &str, to: &str) -> Result<(), ClientError> {
        let op = Op::RenameGraph {
            from: from.to_owned(),
            to: to.to_owned(),
        };
        match self.call(op)? {
            Reply::Ack => Ok(()),
            other => unexpected("rename_graph", other),
        }
    }

    pub fn plan(&self, graph: &str, options: PlanOptions) -> Result<PlanSummary, ClientError> {
        let graph = graph.to_owned();
        match self.call(Op::Plan { graph, options })? {
            Reply::Plan(summary) => Ok(summary),
            other => unexpected("plan", other),
        }
    }

    /// Plans a stored graph into a made plan. Returns its hash and its bytes, which a host loads
    /// with no planner.
    pub fn make_plan(
        &self,
        graph: &str,
        config: StartConfig,
    ) -> Result<(u64, Vec<u8>), ClientError> {
        let graph = graph.to_owned();
        match self.call(Op::MakePlan {
            graph,
            options: config,
        })? {
            Reply::Made { hash, bytes } => Ok((hash, bytes)),
            other => unexpected("make_plan", other),
        }
    }

    /// Stores a made plan under `name`. Its bytes are read when a run starts on it.
    pub fn put_plan(&self, name: &str, bytes: &[u8]) -> Result<(), ClientError> {
        let op = Op::PutPlan {
            name: name.to_owned(),
            bytes: bytes.to_vec(),
        };
        match self.call(op)? {
            Reply::Ack => Ok(()),
            other => unexpected("put_plan", other),
        }
    }

    /// Plans a stored graph and starts a run of it.
    pub fn start(&self, graph: &str, config: StartConfig) -> Result<RunId, ClientError> {
        let graph = graph.to_owned();
        match self.call(Op::Start { graph, config })? {
            Reply::Started { run } => Ok(run),
            other => unexpected("start", other),
        }
    }

    pub fn feed(&self, run: RunId, port: &str, value: TypedValue) -> Result<Fed, ClientError> {
        match self.call_ref(OpRef::Feed { run, port, value })? {
            Reply::Fed { woke, dropped } => Ok(Fed { woke, dropped }),
            other => unexpected("feed", other),
        }
    }

    /// Runs `count` ticks.
    pub fn step(&self, run: RunId, count: u32) -> Result<StepSummary, ClientError> {
        match self.call_ref(OpRef::Step { run, count })? {
            Reply::Stepped(summary) => Ok(summary),
            other => unexpected("step", other),
        }
    }

    /// Takes the oldest value out of an output port. `None` when the port is empty.
    pub fn take(&self, run: RunId, port: &str) -> Result<Option<TypedValue>, ClientError> {
        match self.call_ref(OpRef::Take { run, port })? {
            Reply::Value(value) => Ok(value),
            other => unexpected("take", other),
        }
    }

    /// Reads the latest value emitted on an output port without stealing it from other readers.
    pub fn peek(&self, run: RunId, port: &str) -> Result<Option<TypedValue>, ClientError> {
        match self.call_ref(OpRef::Peek { run, port })? {
            Reply::Value(value) => Ok(value),
            other => unexpected("peek", other),
        }
    }

    /// Subscribes to events of one run, or of every run.
    pub fn watch(&self, target: WatchTarget, kinds: EventKinds) -> Result<Watch, ClientError> {
        self.subscribe(target, kinds)
    }

    /// Replaces a run's graph with a stored one. Returns what happened to each node's state.
    pub fn reload(&self, run: RunId, graph: &str) -> Result<CarryReport, ClientError> {
        let graph = graph.to_owned();
        match self.call(Op::Reload { run, graph })? {
            Reply::Reloaded(report) => Ok(report),
            other => unexpected("reload", other),
        }
    }

    pub fn cancel(&self, run: RunId) -> Result<(), ClientError> {
        match self.call(Op::Cancel { run })? {
            Reply::Ack => Ok(()),
            other => unexpected("cancel", other),
        }
    }

    pub fn stop(&self, run: RunId, mode: StopMode) -> Result<Stopped, ClientError> {
        match self.call(Op::Stop { run, mode })? {
            Reply::Stopped {
                tick,
                dropped,
                timed_out,
                ..
            } => Ok(Stopped {
                tick,
                dropped,
                timed_out,
            }),
            other => unexpected("stop", other),
        }
    }

    pub fn inspect(&self, target: InspectTarget) -> Result<Inspection, ClientError> {
        match self.call(Op::Inspect { target })? {
            Reply::Inspection(inspection) => Ok(inspection),
            other => unexpected("inspect", other),
        }
    }

    /// The plan cache's counters.
    pub fn cache_inspect(&self) -> Result<CacheInfo, ClientError> {
        match self.inspect(InspectTarget::Cache)? {
            Inspection::Cache(info) => Ok(info),
            other => Err(ClientError::Unexpected {
                op: "inspect",
                reply: format!("{other:?}"),
            }),
        }
    }

    pub fn cache_clear(&self) -> Result<(), ClientError> {
        let action = CacheAction::Clear;
        match self.call(Op::Cache { action })? {
            Reply::Ack => Ok(()),
            other => unexpected("cache", other),
        }
    }

    /// The newest `limit` served requests, oldest first. Zero is all the server keeps.
    pub fn trace(&self, limit: u32) -> Result<Vec<TraceEntry>, ClientError> {
        match self.call(Op::Trace { limit })? {
            Reply::Trace(entries) => Ok(entries),
            other => unexpected("trace", other),
        }
    }

    /// Lists all currently published channels on the host's inter-pipeline channel bus.
    pub fn list_channels(&self) -> Result<Vec<ChannelInfo>, ClientError> {
        match self.call(Op::ListChannels)? {
            Reply::Channels(channels) => Ok(channels),
            other => unexpected("list_channels", other),
        }
    }

    /// Attaches a stage tap to `(run, node, port)` on a running graph.
    pub fn tap(&self, run: RunId, node: u32, port: &str) -> Result<(), ClientError> {
        let port = port.to_owned();
        match self.call(Op::Tap { run, node, port })? {
            Reply::Ack => Ok(()),
            other => unexpected("tap", other),
        }
    }

    /// Detaches a stage tap from `(run, node, port)`.
    pub fn untap(&self, run: RunId, node: u32, port: &str) -> Result<(), ClientError> {
        let port = port.to_owned();
        match self.call(Op::Untap { run, node, port })? {
            Reply::Ack => Ok(()),
            other => unexpected("untap", other),
        }
    }

    /// Reads the latest captured value from a tapped `(run, node, port)`.
    pub fn tap_read(
        &self,
        run: RunId,
        node: u32,
        port: &str,
    ) -> Result<Option<TapSample>, ClientError> {
        match self.call_ref(OpRef::TapRead { run, node, port })? {
            Reply::TapSample(sample) => Ok(sample),
            other => unexpected("tap_read", other),
        }
    }

    /// Pushes an externally sourced value onto the host's channel bus under `(topic, peer)`.
    pub fn push_channel(
        &self,
        topic: &str,
        peer: &str,
        type_expr: &str,
        value: TypedValue,
    ) -> Result<(), ClientError> {
        match self.call_ref(OpRef::PushChannel {
            topic,
            peer,
            type_expr,
            value,
        })? {
            Reply::Ack => Ok(()),
            other => unexpected("push_channel", other),
        }
    }

    /// Reads the latest published value from the host's channel bus for `(topic, peer)`.
    pub fn read_channel(
        &self,
        topic: &str,
        peer: &str,
    ) -> Result<Option<ChannelSample>, ClientError> {
        match self.call_ref(OpRef::ReadChannel { topic, peer })? {
            Reply::ChannelSample(sample) => Ok(sample),
            other => unexpected("read_channel", other),
        }
    }
}
