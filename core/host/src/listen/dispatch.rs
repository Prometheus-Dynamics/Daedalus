//! Each op, mapped onto the planner and the loaded hosts. A dispatch that panics is answered
//! with an error, and the host goes on.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::string::String;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::vec::Vec;

use daedalus_wire::service::{
    CacheAction, CarryReport, EndReason, ErrorCode, EventBody, EventKinds, HostInfo, InspectTarget,
    Inspection, Names, Op, OpRef, PluginInfo, Reply, RequestRef, Response, RunId, ServiceError,
    StartConfig, StepSummary, StopMode, TelemetryEvent, TypedValue,
};

use super::drain::Limit;
use super::runs::{DriverScratch, OVERHEAD_WINDOW_CAP, RunEntry};
use super::session::Session;
use super::values::{FeedRefusal, unread};
use super::watch::Watchers;
use super::{Engine, ServiceHost, lock, read_lock, write_lock};
use crate::report::BoundedNames;
use crate::{HostError, LoadOptions, LoadedHost, ReloadError, ReloadReport};

type Answer = Result<Reply, ServiceError>;

/// The first host port of a run whose type refuses a copy, in the planner's words for it. The
/// listener is built with and without the planner, so the words are written here.
fn wire_copy_refusal(
    registry: &daedalus_registry::Registry,
    host: &crate::Host<'_>,
) -> Option<String> {
    host.port_infos().find_map(|info| {
        let key = daedalus_types::TypeKey::shared(info.type_key).ok()?;
        (registry.copy_rule(&key) == daedalus_types::CopyRule::Refused).then(|| {
            std::format!(
                "`{}` refuses a copy: the host port `{}` is fed or taken over the service wire, \
                 which copies it",
                key.as_str(),
                info.name
            )
        })
    })
}

fn refuse(code: ErrorCode, message: impl Into<String>) -> ServiceError {
    ServiceError::new(code, message)
}

fn names(list: &BoundedNames) -> Names {
    Names {
        names: list.names().to_vec(),
        total: u32::try_from(list.total()).unwrap_or(u32::MAX),
    }
}

fn carry(report: &ReloadReport) -> CarryReport {
    CarryReport {
        carried: names(&report.carried),
        fresh: names(&report.fresh),
        added: names(&report.added),
        removed: names(&report.removed),
        removed_ports: names(&report.removed_ports),
        dropped_values: report.dropped_values,
    }
}

/// A port's type key, for a refusal's message.
fn port_key(host: &crate::Host<'static>, port: &str, dir: crate::Dir) -> String {
    host.port_type_key(port, dir)
        .map_or_else(String::new, String::from)
}

fn port_error(error: &HostError) -> ServiceError {
    let code = match error {
        HostError::UnknownPort { .. }
        | HostError::NotAnInput { .. }
        | HostError::NotAnOutput { .. } => ErrorCode::UnknownPort,
        HostError::Full { .. } => ErrorCode::Busy,
        HostError::Run(_) | HostError::EdgeFull { .. } => ErrorCode::InvalidRequest,
        _ => ErrorCode::ValueType,
    };
    refuse(code, crate::render_error(error))
}

const AUTO_STEP_IDLE_WAIT: Duration = Duration::from_millis(1);
const AUTO_STEP_TELEMETRY_PERIOD: Duration = Duration::from_millis(50);

impl ServiceHost {
    /// Serves one request. The answer always carries the request's id, whatever happens.
    pub(crate) fn dispatch(
        self: &Arc<Self>,
        session: &Arc<Session>,
        request: RequestRef<'_>,
    ) -> Response {
        let served = catch_unwind(AssertUnwindSafe(|| self.serve(session, &request)));
        let result = served.unwrap_or_else(|panic| {
            let what = daedalus_abi::panic_message(&*panic);
            Err(refuse(
                ErrorCode::InvalidRequest,
                std::format!("{} panicked in the host: {what}", request.op.kind().name()),
            ))
        });
        let code = result.as_ref().err().map(|error| error.code);
        lock(&self.trace).record_ref(&request, code);
        Response {
            id: request.id,
            result,
        }
    }

    fn run(&self, run: RunId) -> Result<Arc<RunEntry>, ServiceError> {
        read_lock(&self.runs)
            .get(&run)
            .cloned()
            .ok_or_else(|| refuse(ErrorCode::UnknownRun, std::format!("no run {run}")))
    }

    fn serve(self: &Arc<Self>, session: &Arc<Session>, request: &RequestRef<'_>) -> Answer {
        if self.is_stopping() {
            return Err(refuse(ErrorCode::Stopped, "the host is shutting down"));
        }
        let space = request.session;
        let op = match &request.op {
            OpRef::Feed { run, port, value } => return self.feed(&self.run(*run)?, port, value),
            OpRef::Step { run, count } => return self.step(&self.run(*run)?, *count),
            OpRef::Take { run, port } => return self.take(&self.run(*run)?, port),
            OpRef::Peek { run, port } => return self.peek(&self.run(*run)?, port),
            OpRef::TapRead { run, node, port } => {
                return self.tap_read(&self.run(*run)?, *node, port);
            }
            OpRef::PushChannel {
                topic,
                peer,
                type_expr,
                value,
            } => return self.push_channel(topic, peer, type_expr, value),
            OpRef::ReadChannel { topic, peer } => {
                return Ok(Reply::ChannelSample(self.read_channel(topic, peer)));
            }
            OpRef::Owned(op) => op,
        };
        // Every op the wire knows is handled above the wildcard arm. A new op fails this until
        // its arm is added and the count moved with it.
        const _: () = assert!(daedalus_wire::service::OpKind::ALL.len() == 29);
        match op {
            Op::Ping => Ok(Reply::Pong {
                version: daedalus_wire::service::SERVICE_VERSION,
            }),
            Op::LoadPlugin { path } => self.load_plugin(path).map(Reply::Plugin),
            Op::TakeOutPlugin { name } => self.take_out_plugin(name).map(Reply::PluginOut),
            Op::PutGraph { name, json } => self.put_graph(space, name, json),
            Op::PatchGraph { graph, patch } => self.patch_graph(space, graph, patch),
            Op::DeleteGraph { name } => self.delete_graph(space, name),
            Op::RenameGraph { from, to } => self.rename_graph(space, from, to),
            Op::Plan { graph, options } => self.plan(space, graph, options),
            Op::MakePlan { graph, options } => self.make_plan(space, graph, options),
            Op::PutPlan { name, bytes } => self.put_plan(space, name, bytes).map(|()| Reply::Ack),
            Op::Start { graph, config } => self.start(space, graph, config),
            Op::Feed { run, port, value } => self.feed(&self.run(*run)?, port, value),
            Op::Step { run, count } => self.step(&self.run(*run)?, *count),
            Op::Take { run, port } => self.take(&self.run(*run)?, port),
            Op::Peek { run, port } => self.peek(&self.run(*run)?, port),
            Op::Watch { target, kinds } => {
                let run_counter = match target {
                    daedalus_wire::service::WatchTarget::Run(run) => {
                        Some(self.run(*run)?.output_watchers_counter())
                    }
                    daedalus_wire::service::WatchTarget::All => None,
                };
                let sub = lock(&self.watchers).add(session, *target, *kinds, run_counter);
                Ok(Reply::Watching { sub })
            }
            Op::Unwatch { sub } => match lock(&self.watchers).remove(session, *sub) {
                true => Ok(Reply::Ack),
                false => Err(refuse(
                    ErrorCode::InvalidRequest,
                    std::format!("this connection has no watch {sub}"),
                )),
            },
            Op::Reload { run, graph } => self.reload(space, &self.run(*run)?, graph),
            Op::Cancel { run } => {
                let entry = self.run(*run)?;
                entry.cancel();
                self.channel_bus.wake_all();
                lock(&self.watchers).end_run(entry.id, EndReason::Cancelled);
                Ok(Reply::Ack)
            }
            Op::Stop { run, mode } => self.stop(&self.run(*run)?, *mode),
            Op::Inspect { target } => self
                .inspect(space, target, session.cap)
                .map(Reply::Inspection),
            Op::Cache {
                action: CacheAction::Clear,
            } => self.clear_cache(),
            Op::Trace { limit } => Ok(Reply::Trace(lock(&self.trace).recent(*limit))),
            Op::ListChannels => Ok(Reply::Channels(self.list_channels())),
            Op::Tap { run, node, port } => self.tap(&self.run(*run)?, *node, port),
            Op::Untap { run, node, port } => self.untap(&self.run(*run)?, *node, port),
            Op::TapRead { run, node, port } => self.tap_read(&self.run(*run)?, *node, port),
            Op::PushChannel {
                topic,
                peer,
                type_expr,
                value,
            } => self.push_channel(topic, peer, type_expr, value),
            Op::ReadChannel { topic, peer } => {
                Ok(Reply::ChannelSample(self.read_channel(topic, peer)))
            }
            // `Op` is non_exhaustive for consumers; this host handles every op its wire knows,
            // which the count below holds it to.
            other => Err(refuse(
                ErrorCode::Unsupported,
                std::format!("this host has no handler for op {:?}", other.kind()),
            )),
        }
    }

    /// Loads a plugin through the host's loader, as the `load_plugin` op does. The embedder
    /// calls this for the plugins it loads at start.
    pub fn load_plugin(&self, path: &str) -> Result<PluginInfo, ServiceError> {
        let mut engine = lock(&self.engine);
        let Engine {
            registry,
            backends,
            plugins,
            loaded,
            taken_out,
            ..
        } = &mut *engine;
        let loader = super::loader(plugins)?;
        let info = loader
            .load(path, registry, backends)
            .map_err(|reason| refuse(ErrorCode::PluginError, reason))?;
        taken_out.remove(&info.name);
        if !loaded.contains(&info.name) {
            loaded.push(info.name.clone());
        }
        engine.env_epoch = engine.env_epoch.wrapping_add(1);
        Ok(info)
    }

    fn load_options(config: &StartConfig) -> LoadOptions {
        let defaults = LoadOptions::default();
        LoadOptions {
            fifo_capacity: match config.fifo_capacity {
                0 => defaults.fifo_capacity,
                capacity => capacity,
            },
            fault_reports: match config.fault_reports {
                0 => defaults.fault_reports,
                reports => reports as usize,
            },
            overhead_window: config.overhead_window as usize,
            fault_detail_bytes: defaults.fault_detail_bytes,
            node_metrics: config.node_metrics,
            // The service has no wire field for the metric trace, so it keeps the default bound.
            metric_trace: defaults.metric_trace,
        }
    }

    fn start(self: &Arc<Self>, session: &str, name: &str, config: &StartConfig) -> Answer {
        if config.overhead_window > OVERHEAD_WINDOW_CAP {
            return Err(refuse(
                ErrorCode::InvalidRequest,
                std::format!(
                    "overhead_window {} is over the cap of {OVERHEAD_WINDOW_CAP} ticks, which \
                     this host keeps for a run: a larger window is refused",
                    config.overhead_window
                ),
            ));
        }
        let limit = self.options().max_runs as usize;
        if limit > 0 && read_lock(&self.runs).len() >= limit {
            return Err(refuse(
                ErrorCode::Busy,
                std::format!("the host holds {limit} runs at once"),
            ));
        }
        // The engine stays locked until the run is listed, so a plugin's take-out either sees
        // the run and is refused, or comes first and this start finds its nodes gone.
        let engine = lock(&self.engine);
        let (bound, plan_explain) = engine.bound_explained(session, name, config)?;
        let uses = super::take_out::uses(&bound);
        let mut host = LoadedHost::load(bound, Self::load_options(config))
            .map_err(|error| ServiceError::planning(error.to_string(), Vec::new()))?;
        // A host port the service feeds or takes is copied over the wire: a type that refuses
        // that is refused here, at plan, rather than at its first value.
        if let Some(refused) = wire_copy_refusal(&engine.registry, host.host()) {
            return Err(refuse(ErrorCode::Unsupported, refused));
        }
        self.codecs.learn_loaded(&engine.registry, &host);
        let run = self.next_run();
        let entry = Arc::new(RunEntry::new(super::runs::RunInit {
            id: run,
            session,
            graph: name,
            host,
            config: config.clone(),
            uses,
            plan_explain,
            codecs: &self.codecs,
        }));
        if config.auto_step {
            self.spawn_auto_step(&entry);
        }
        {
            let mut runs = write_lock(&self.runs);
            if self.is_stopping() {
                drop(runs);
                drop(engine);
                entry.cancel();
                entry.join_driver();
                entry.clear_latest();
                return Err(refuse(ErrorCode::Stopped, "the host is shutting down"));
            }
            runs.insert(run, entry);
        }
        drop(engine);
        Ok(Reply::Started { run })
    }

    /// Starts the dedicated background stepping thread for a run launched with `auto_step: true`.
    /// There is no artificial frame-rate cap: busy ticks run back-to-back, and idle ticks wait on
    /// the run's wake condvar (waking immediately on `feed`, `reload`, `cancel`, or `stop`).
    fn spawn_auto_step(self: &Arc<Self>, entry: &Arc<RunEntry>) {
        let host = Arc::clone(self);
        let run = Arc::clone(entry);
        let name = std::format!("daedalus-run-{}", entry.id);
        if let Ok(handle) = std::thread::Builder::new().name(name).spawn(move || {
            let mut scratch = DriverScratch::default();
            let mut pending_calls = 0u64;
            let mut pending_faults = 0u64;
            let mut pending_skipped = 0u64;
            let mut pending_ticks = 0u64;
            let mut last_emit = Instant::now();
            while !host.is_stopping() && !run.driver_should_stop() {
                let mut wake_seen = run.wake_gen();
                let watched = || run.has_output_watchers() || host.has_all_output_watchers();
                match run.tick_and_capture(host.now_ns(), &mut scratch, watched) {
                    Ok(ticked) => {
                        pending_ticks += 1;
                        pending_calls += u64::from(ticked.report.step_calls);
                        pending_faults += u64::from(ticked.report.faults);
                        pending_skipped += u64::from(ticked.report.skipped);
                        if !ticked.faults.is_empty() && host.has_watchers() {
                            {
                                lock(&host.watchers).collect_targets(
                                    run.id,
                                    EventKinds::FAULT,
                                    &mut scratch.watch_targets,
                                );
                            }
                            if !scratch.watch_targets.is_empty() {
                                for fault in ticked.faults {
                                    let body = EventBody::Fault(fault);
                                    for &(sub, ref session) in &scratch.watch_targets {
                                        session.push_event(sub, body.clone());
                                    }
                                }
                                scratch.watch_targets.clear();
                            }
                        }
                        if !scratch.outputs.is_empty() {
                            {
                                lock(&host.watchers)
                                    .collect_output_targets(run.id, &mut scratch.watch_targets);
                            }
                            Watchers::dispatch_outputs(
                                &mut scratch.watch_targets,
                                &mut scratch.outputs,
                            );
                        }
                        if pending_ticks > 0
                            && host.has_watchers()
                            && last_emit.elapsed() >= AUTO_STEP_TELEMETRY_PERIOD
                        {
                            {
                                lock(&host.watchers).collect_targets(
                                    run.id,
                                    EventKinds::TELEMETRY,
                                    &mut scratch.watch_targets,
                                );
                            }
                            if !scratch.watch_targets.is_empty() {
                                let event = EventBody::Telemetry(TelemetryEvent {
                                    run: run.id,
                                    tick: ticked.tick,
                                    step_calls: pending_calls,
                                    faults: pending_faults,
                                    skipped: pending_skipped,
                                });
                                Watchers::dispatch_one(&mut scratch.watch_targets, event);
                            }
                            pending_ticks = 0;
                            pending_calls = 0;
                            pending_faults = 0;
                            pending_skipped = 0;
                            last_emit = Instant::now();
                        }
                        if ticked.report.idle && !run.driver_should_stop() {
                            run.wait_wake(&mut wake_seen, AUTO_STEP_IDLE_WAIT);
                        }
                    }
                    Err(_) => break,
                }
            }
        }) {
            *lock(&entry.driver) = Some(handle);
        }
    }

    fn feed(&self, entry: &Arc<RunEntry>, port: &str, value: &TypedValue) -> Answer {
        entry.live()?;
        let mut run = entry.lock_run();
        let host = run.host.host();
        // Looked up, not copied: the codec belongs to the service host, so nothing is held from
        // the run's host past this line. A refusal looks the key up again for its message.
        let codec = self.port_codec(host, port, crate::Dir::Input, entry.id)?;
        if codec.ty != value.ty {
            let key = port_key(host, port, crate::Dir::Input);
            return Err(refuse(
                ErrorCode::ValueType,
                std::format!(
                    "port `{port}` carries `{key}`, which travels as {}, not as {}",
                    super::values::shape_text(&codec.ty),
                    super::values::shape_text(&value.ty)
                ),
            ));
        }
        match (codec.feed)(host, port, &value.value) {
            Ok(outcome) => {
                drop(run);
                if entry.auto_step && outcome.woke > 0 {
                    entry.wake();
                }
                Ok(Reply::Fed {
                    woke: outcome.woke,
                    dropped: outcome.dropped.is_some(),
                })
            }
            Err(FeedRefusal::Shape) => {
                let key = port_key(host, port, crate::Dir::Input);
                Err(refuse(
                    ErrorCode::ValueType,
                    std::format!("port `{port}` carries `{key}`, and the value is not one"),
                ))
            }
            Err(FeedRefusal::Unread) => {
                let key = port_key(host, port, crate::Dir::Input);
                Err(refuse(
                    ErrorCode::ValueType,
                    std::format!(
                        "port `{port}` carries `{key}`, whose Rust type did not read the value's \
                         wire form"
                    ),
                ))
            }
            Err(FeedRefusal::Host(error)) => Err(port_error(&error)),
        }
    }

    /// The codec of a run's port, by the port's type key. Lookup only: a port the run doesn't
    /// have, or a key with no codec, is refused, and nothing is added anywhere.
    fn port_codec(
        &self,
        host: &crate::Host<'static>,
        port: &str,
        dir: crate::Dir,
        run: RunId,
    ) -> Result<Arc<super::WireCodec>, ServiceError> {
        let type_key = host.port_type_key(port, dir).ok_or_else(|| {
            let which = match dir {
                crate::Dir::Input => "input",
                crate::Dir::Output => "output",
            };
            refuse(
                ErrorCode::UnknownPort,
                std::format!("run {run} has no {which} port `{port}`"),
            )
        })?;
        self.codecs.get(type_key).ok_or_else(|| {
            refuse(
                ErrorCode::Unsupported,
                std::format!("port `{port}` carries `{type_key}`, which has no wire codec"),
            )
        })
    }

    fn step(&self, entry: &Arc<RunEntry>, count: u32) -> Answer {
        entry.live()?;
        let mut summary = StepSummary::default();
        for _ in 0..count {
            let ticked = entry.tick(self.now_ns())?;
            summary.tick = ticked.tick;
            summary.ticks += 1;
            summary.step_calls += u64::from(ticked.report.step_calls);
            summary.faults += u64::from(ticked.report.faults);
            summary.skipped += u64::from(ticked.report.skipped);
            summary.idle = ticked.report.idle;
            if !ticked.faults.is_empty() && self.has_watchers() {
                let mut watchers = lock(&self.watchers);
                for fault in ticked.faults {
                    watchers.emit(entry.id, EventKinds::FAULT, &EventBody::Fault(fault));
                }
            }
        }
        if count == 0 {
            summary.tick = entry.tick_count();
        }
        if summary.ticks > 0 && self.has_watchers() {
            let event = EventBody::Telemetry(TelemetryEvent {
                run: entry.id,
                tick: summary.tick,
                step_calls: summary.step_calls,
                faults: summary.faults,
                skipped: summary.skipped,
            });
            lock(&self.watchers).emit(entry.id, EventKinds::TELEMETRY, &event);
        }
        Ok(Reply::Stepped(summary))
    }

    fn take(&self, entry: &Arc<RunEntry>, port: &str) -> Answer {
        let mut run = entry.lock_run();
        let host = run.host.host();
        // Checked before the value is taken, so a refusal leaves it in the port.
        let codec = self.port_codec(host, port, crate::Dir::Output, entry.id)?;
        let Some(value) = host.take_value(port).map_err(|error| port_error(&error))? else {
            return Ok(Reply::Value(None));
        };
        let wire = (codec.read)(&value).ok_or_else(|| {
            let key = port_key(host, port, crate::Dir::Output);
            refuse(ErrorCode::ValueType, unread(port, &key))
        })?;
        Ok(Reply::Value(Some(TypedValue::new(codec.ty.clone(), wire))))
    }

    fn peek(&self, entry: &Arc<RunEntry>, port: &str) -> Answer {
        if entry.auto_step {
            return entry.peek_auto(port).map(Reply::Value);
        }
        let mut run = entry.lock_run();
        let host = run.host.host();
        let codec = self.port_codec(host, port, crate::Dir::Output, entry.id)?;
        let mut last = None;
        while let Some(value) = host.take_value(port).map_err(|error| port_error(&error))? {
            last = Some(value);
        }
        let updated = match last {
            None => None,
            Some(value) => {
                let wire = (codec.read)(&value).ok_or_else(|| {
                    let key = port_key(host, port, crate::Dir::Output);
                    refuse(ErrorCode::ValueType, unread(port, &key))
                })?;
                Some(TypedValue::new(codec.ty.clone(), wire))
            }
        };
        drop(run);
        Ok(Reply::Value(entry.manual_latest(port, updated)))
    }

    fn reload(&self, session: &str, entry: &Arc<RunEntry>, name: &str) -> Answer {
        entry.live()?;
        // The run first, then the engine, held through the reload as a start holds it, so a
        // take-out never races the new steps in. Not the other way round: a tick holds the run,
        // and the engine would wait on it for every session.
        let mut run = entry.lock_run();
        let config = run.config.clone();
        let engine = lock(&self.engine);
        let (bound, plan_explain) = engine.bound_explained(session, name, &config)?;
        let uses = super::take_out::uses(&bound);
        let report = run.host.reload(bound).map_err(|error| match error {
            ReloadError::OtherBridges { .. } => {
                refuse(ErrorCode::InvalidRequest, error.to_string())
            }
            ReloadError::Load(_) => ServiceError::planning(error.to_string(), Vec::new()),
        })?;
        run.started = Instant::now();
        self.codecs.learn_loaded(&engine.registry, &run.host);
        entry.refresh_after_reload(&mut run, &self.codecs, plan_explain);
        drop(run);
        *lock(&entry.graph) = String::from(name);
        *lock(&entry.uses) = uses;
        drop(engine);
        if entry.auto_step {
            entry.wake();
        }
        Ok(Reply::Reloaded(carry(&report)))
    }

    fn stop(&self, entry: &Arc<RunEntry>, mode: StopMode) -> Answer {
        let mut timed_out = false;
        if mode == StopMode::Drain {
            // A tick that never ends, as a source blocked on a peer that went away is in, would
            // hold the stop for ever: past the limit the run is cancelled.
            let limit = Limit::arm(entry, self.options().drain_limit);
            // Pause any background driver cleanly before running the bounded drain ticks.
            entry.pause_driver();
            entry.join_driver();
            // Finish what is waiting: tick until nothing is. A source that runs every tick keeps
            // a run from going idle but leaves nothing waiting, so it doesn't hold the stop. A
            // graph that never settles is stopped after the bound, and a cancelled run is not
            // ticked at all.
            for _ in 0..self.options().drain_ticks {
                match entry.tick(self.now_ns()) {
                    Ok(ticked) if ticked.report.idle || entry.drained() => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            timed_out = limit.disarm();
        }
        entry.mark_stopped();
        entry.cancel();
        self.channel_bus.wake_all();
        entry.join_driver();
        entry.clear_latest();
        let removed = write_lock(&self.runs).remove(&entry.id).is_some();
        if !removed {
            return Err(refuse(
                ErrorCode::Stopped,
                std::format!("run {} was already stopped", entry.id),
            ));
        }
        let tick = entry.tick_count();
        let dropped = entry.queued();
        lock(&self.watchers).end_run(entry.id, EndReason::Stopped);
        Ok(Reply::Stopped {
            run: entry.id,
            tick,
            dropped,
            timed_out,
        })
    }

    /// `cap` is the packet cap of the client that asks: an answer is kept under it.
    fn inspect(
        &self,
        session: &str,
        target: &InspectTarget,
        cap: u32,
    ) -> Result<Inspection, ServiceError> {
        Ok(match target {
            InspectTarget::Run(run) => Inspection::Run(self.run(*run)?.info()),
            InspectTarget::Telemetry(run) => {
                // The answer is kept under the packet cap of the client that asks, and under the
                // host's own bound when that is smaller.
                let budget = self.telemetry_bytes.min(cap as usize);
                Inspection::Telemetry(self.run(*run)?.telemetry(budget)?)
            }
            InspectTarget::Graph(name) => self.inspect_graph(session, name)?,
            InspectTarget::Cache => self.inspect_cache()?,
            InspectTarget::Host => {
                let runs = read_lock(&self.runs)
                    .values()
                    .map(|run| run.brief())
                    .collect();
                let engine = lock(&self.engine);
                Inspection::Host(HostInfo {
                    sessions: engine.stored_sessions(),
                    graphs: engine.stored_names(session),
                    runs,
                    plugins: engine
                        .loaded
                        .iter()
                        .cloned()
                        .chain(
                            engine
                                .plugins
                                .as_ref()
                                .map_or_else(Vec::new, |p| p.listing()),
                        )
                        .collect(),
                })
            }
            InspectTarget::Nodes {
                plugin,
                prefix,
                after,
                limit,
            } => {
                let query = super::nodes::NodeQuery {
                    plugin: plugin.as_deref(),
                    prefix: prefix.as_deref(),
                    after: after.as_deref(),
                    limit: *limit,
                };
                let budget = self.node_page_bytes.min(cap as usize);
                let (nodes, next) = lock(&self.engine).node_page(&query, budget)?;
                Inspection::Nodes { nodes, next }
            }
            other => {
                return Err(refuse(
                    ErrorCode::Unsupported,
                    std::format!("this host has no answer for inspect target {other:?}"),
                ));
            }
        })
    }
}
