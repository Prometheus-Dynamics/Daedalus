//! A run: one loaded graph the host holds. It is stepped by whoever asks, one tick at a time, so
//! a cancel from another client lands between two ticks, or inside one through the cancel word.

use std::string::String;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::vec::Vec;

use daedalus_runner::owned_run::CancelHandle;
use daedalus_runner::{RunError, TickReport};
use daedalus_value::Value;
use daedalus_wire::service::{
    ErrorCode, FaultEvent, MetricRow, OutputEvent, PortInfo, RunBrief, RunId, RunInfo, RunState,
    ServiceError, StartConfig, SubId, TelemetryInfo, TelemetryLevel, TelemetryRow, TypedValue,
    telemetry_answer_len,
};

use super::lock;
use super::session::Session;
use super::values::{WireCodec, WireCodecs, unread};
use crate::{Dir, HostError, Level, LoadedHost, Telemetry};

/// An output's latest value as it crosses the wire, or the words of why its codec could not read it.
pub(crate) type Captured = Result<TypedValue, String>;

/// Cached metadata and codec for one host output port of a run, resolved at start and reload.
pub(crate) struct OutputSlot {
    pub(crate) name: String,
    pub(crate) type_key: String,
    pub(crate) codec: Option<Arc<WireCodec>>,
}

/// Latest output held for `peek`: stored raw on the hot tick path and encoded lazily on `peek`,
/// or stored already-encoded when an `OUTPUT` watch already serialized it.
pub(crate) enum LatestSlot {
    Raw(Value),
    Encoded(Captured),
}

/// Output ports and their latest snapshots, kept together under one lock so `peek` validates and
/// reads without contending on `Run`.
pub(crate) struct LatestState {
    pub(crate) generation: u64,
    pub(crate) ports: Arc<[OutputSlot]>,
    pub(crate) values: Vec<Option<LatestSlot>>,
}

/// Scratch buffers owned by one auto-step driver thread and reused across ticks to avoid per-tick
/// heap allocations.
#[derive(Default)]
pub(crate) struct DriverScratch {
    raw_latest: Vec<(usize, Value)>,
    raw_events: Vec<(usize, Value)>,
    encoded_latest: Vec<(usize, Captured)>,
    pub(crate) outputs: Vec<OutputEvent>,
    pub(crate) watch_targets: Vec<(SubId, Arc<Session>)>,
}

/// The most ticks of overhead a run may keep, `StartConfig::overhead_window`. A window keeps one
/// sample a tick, of `TickSample` (24 bytes), and is sized once when the plan loads, so this
/// cap bounds it at 1.5 MiB a run: the most a client can ask one run to hold. A larger value is
/// refused when the run starts, and the refusal names the value and this cap.
pub const OVERHEAD_WINDOW_CAP: u32 = 65_536;

/// Most bytes a telemetry answer takes as a packet, unless the host is built with another bound.
/// The answer is kept under the packet cap of the client that asks too. The metric rows fill
/// it up to this; the rest are counted in `metrics_omitted`.
pub const TELEMETRY_BYTES: usize = 1024 * 1024;

/// The graph and the totals of one run.
pub(crate) struct Run {
    pub(crate) host: LoadedHost,
    pub(crate) config: StartConfig,
    pub(crate) started: Instant,
    pub(crate) tick: u64,
    pub(crate) step_calls: u64,
    pub(crate) faults: u64,
    pub(crate) skipped: u64,
    /// Output port table indices in the exact index order of `output_slots`.
    pub(crate) output_ports: Vec<usize>,
    /// Shared immutable output port metadata/codecs so auto-step drivers encode outside `latest`.
    pub(crate) output_slots: Arc<[OutputSlot]>,
    /// Bumped on every reload so captured indices never cross a reload boundary.
    pub(crate) output_generation: u64,
}

/// A run and what can be asked of it without waiting for a tick to end.
pub(crate) struct RunEntry {
    pub(crate) id: RunId,
    pub(crate) session: String,
    pub(crate) graph: Mutex<String>,
    /// The backends the run's steps were compiled by, sorted: what a plugin's take-out is
    /// refused over. Set under the engine's lock, where the run starts and reloads.
    pub(crate) uses: Mutex<Vec<String>>,
    /// The active run's served plan explanation JSON, captured at start and reload.
    pub(crate) plan_explain: Mutex<Option<String>>,
    /// Cached output port codecs and latest snapshots for non-destructive `peek`.
    pub(crate) latest: Mutex<LatestState>,
    /// Live per-run `WatchTarget::Run(id)` output watcher count for lock-free fast path.
    output_watchers: Arc<AtomicUsize>,
    /// True when this run is driven continuously by its background driver thread.
    pub(crate) auto_step: bool,
    cancel: CancelHandle,
    cancelled: AtomicBool,
    stopped: AtomicBool,
    /// Set by `StopMode::Drain` to ask the background driver thread to exit cleanly before drain
    /// ticks run, without raising the run's cancel word.
    driver_paused: AtomicBool,
    wake_gen: AtomicU64,
    driver_sleeping: AtomicBool,
    wake_lock: Mutex<()>,
    wake_cv: Condvar,
    pub(crate) driver: Mutex<Option<JoinHandle<()>>>,
    /// The run. A request takes it with [`RunEntry::lock_run`], and the driver with
    /// [`RunEntry::lock_for_tick`], which lets every waiting request in first.
    run: Mutex<Run>,
    /// Requests waiting for `run`. `Mutex` hands no lock over in order: a driver that ticks back
    /// to back takes `run` again before a waiting request wakes, and a feed could wait for ever.
    waiting: AtomicUsize,
    /// True while the driver is parked on `gate_cv` waiting for `waiting` to hit zero.
    driver_waiting: AtomicBool,
    /// Where the driver waits for `waiting` to fall to zero.
    gate: Mutex<()>,
    gate_cv: Condvar,
}

fn collect_output_slots(
    host: &mut LoadedHost,
    codecs: &WireCodecs,
) -> (Vec<usize>, Arc<[OutputSlot]>) {
    let mut indices = Vec::new();
    let mut slots = Vec::new();
    for (port_index, name, type_key) in host.host().output_port_indices() {
        indices.push(port_index);
        slots.push(OutputSlot {
            name: String::from(name),
            type_key: String::from(type_key),
            codec: codecs.get(type_key),
        });
    }
    (indices, Arc::from(slots))
}

fn captured_reply(captured: &Captured) -> Result<Option<TypedValue>, ServiceError> {
    match captured {
        Ok(typed) => Ok(Some(typed.clone())),
        Err(words) => Err(ServiceError::new(ErrorCode::ValueType, words.clone())),
    }
}

fn read_slot(slot: &OutputSlot, value: &Value) -> Option<Captured> {
    let codec = slot.codec.as_ref()?;
    Some(
        (codec.read)(value)
            .map(|wire| TypedValue::new(codec.ty.clone(), wire))
            .ok_or_else(|| unread(&slot.name, &slot.type_key)),
    )
}

fn level(level: TelemetryLevel) -> Level {
    match level {
        TelemetryLevel::Off => Level::Off,
        TelemetryLevel::Basic => Level::Basic,
        TelemetryLevel::Detailed => Level::Detailed,
        TelemetryLevel::Trace => Level::Trace,
    }
}

/// What one tick did, for the caller's totals and for watchers.
pub(crate) struct Ticked {
    pub(crate) tick: u64,
    pub(crate) report: TickReport,
    pub(crate) faults: Vec<FaultEvent>,
}

pub(crate) struct RunInit<'a> {
    pub(crate) id: RunId,
    pub(crate) session: &'a str,
    pub(crate) graph: &'a str,
    pub(crate) host: LoadedHost,
    pub(crate) config: StartConfig,
    pub(crate) uses: Vec<String>,
    pub(crate) plan_explain: Option<String>,
    pub(crate) codecs: &'a WireCodecs,
}

impl RunEntry {
    pub(crate) fn new(init: RunInit<'_>) -> RunEntry {
        let RunInit {
            id,
            session,
            graph,
            mut host,
            config,
            uses,
            plan_explain,
            codecs,
        } = init;
        let (output_ports, output_slots) = collect_output_slots(&mut host, codecs);
        let values = (0..output_slots.len()).map(|_| None).collect();
        let auto_step = config.auto_step;
        let cancel = host.cancel_handle();
        RunEntry {
            id,
            session: String::from(session),
            graph: Mutex::new(String::from(graph)),
            uses: Mutex::new(uses),
            plan_explain: Mutex::new(plan_explain),
            latest: Mutex::new(LatestState {
                generation: 0,
                ports: Arc::clone(&output_slots),
                values,
            }),
            output_watchers: Arc::new(AtomicUsize::new(0)),
            auto_step,
            cancel,
            cancelled: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            driver_paused: AtomicBool::new(false),
            wake_gen: AtomicU64::new(0),
            driver_sleeping: AtomicBool::new(false),
            wake_lock: Mutex::new(()),
            wake_cv: Condvar::new(),
            driver: Mutex::new(None),
            waiting: AtomicUsize::new(0),
            driver_waiting: AtomicBool::new(false),
            gate: Mutex::new(()),
            gate_cv: Condvar::new(),
            run: Mutex::new(Run {
                host,
                config,
                started: Instant::now(),
                tick: 0,
                step_calls: 0,
                faults: 0,
                skipped: 0,
                output_ports,
                output_slots,
                output_generation: 0,
            }),
        }
    }

    pub(crate) fn output_watchers_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.output_watchers)
    }

    pub(crate) fn has_output_watchers(&self) -> bool {
        self.output_watchers.load(Ordering::Acquire) != 0
    }

    pub(crate) fn refresh_output_ports(&self, run: &mut Run, codecs: &WireCodecs) {
        let (ports, slots) = collect_output_slots(&mut run.host, codecs);
        run.output_ports = ports;
        run.output_slots = Arc::clone(&slots);
        run.output_generation = run.output_generation.wrapping_add(1);
        let mut latest = lock(&self.latest);
        latest.generation = run.output_generation;
        latest.values = (0..slots.len()).map(|_| None).collect();
        latest.ports = slots;
    }

    /// Drops every cached output snapshot (including any un-peeked raw `Value`s) so plugin
    /// libraries can close cleanly on stop.
    pub(crate) fn clear_latest(&self) {
        let mut latest = lock(&self.latest);
        for slot in &mut latest.values {
            *slot = None;
        }
    }

    /// Wakes a waiting background driver thread immediately (e.g. after a feed, reload, cancel or
    /// stop). Skips the wake mutex and condvar syscall when the driver is already running.
    pub(crate) fn wake(&self) {
        self.wake_gen.fetch_add(1, Ordering::SeqCst);
        if self.driver_sleeping.load(Ordering::SeqCst) {
            let _guard = lock(&self.wake_lock);
            self.wake_cv.notify_one();
        }
    }

    pub(crate) fn wake_gen(&self) -> u64 {
        self.wake_gen.load(Ordering::Acquire)
    }

    /// Waits until [`wake`](Self::wake) advances the generation past `*seen`, or `timeout` elapses.
    pub(crate) fn wait_wake(&self, seen: &mut u64, timeout: Duration) {
        let current = self.wake_gen.load(Ordering::SeqCst);
        if current != *seen {
            *seen = current;
            return;
        }
        let guard = lock(&self.wake_lock);
        self.driver_sleeping.store(true, Ordering::SeqCst);
        let current = self.wake_gen.load(Ordering::SeqCst);
        if current != *seen {
            self.driver_sleeping.store(false, Ordering::Release);
            *seen = current;
            return;
        }
        let (_guard, _) = self
            .wake_cv
            .wait_timeout(guard, timeout)
            .unwrap_or_else(|poison| poison.into_inner());
        self.driver_sleeping.store(false, Ordering::Release);
        *seen = self.wake_gen.load(Ordering::Acquire);
    }

    /// Asks the background driver thread to exit without cancelling the run.
    pub(crate) fn pause_driver(&self) {
        self.driver_paused.store(true, Ordering::Release);
        self.wake();
    }

    pub(crate) fn driver_should_stop(&self) -> bool {
        self.driver_paused.load(Ordering::Acquire)
            || self.cancelled.load(Ordering::Acquire)
            || self.stopped.load(Ordering::Acquire)
    }

    /// Waits for the background driver thread (if any) to exit.
    pub(crate) fn join_driver(&self) {
        if let Some(handle) = lock(&self.driver).take() {
            let _ = handle.join();
        }
    }

    /// The words a refused take-out names the run with: its graph, number and state.
    pub(crate) fn named(&self) -> String {
        let state = match self.state() {
            RunState::Running => "running",
            // Cancelled and not stopped: no longer stepped, and still loaded.
            RunState::Cancelled => "cancelled and still loaded",
            RunState::Stopped => "stopping",
        };
        std::format!("`{}` (run {}, {state})", lock(&self.graph), self.id)
    }

    pub(crate) fn state(&self) -> RunState {
        if self.stopped.load(Ordering::Acquire) {
            RunState::Stopped
        } else if self.cancelled.load(Ordering::Acquire) {
            RunState::Cancelled
        } else {
            RunState::Running
        }
    }

    /// Refuses a request that needs a run that is still going.
    pub(crate) fn live(&self) -> Result<(), ServiceError> {
        match self.state() {
            RunState::Running => Ok(()),
            RunState::Cancelled => Err(ServiceError::new(
                ErrorCode::Cancelled,
                std::format!("run {} was cancelled", self.id),
            )),
            RunState::Stopped => Err(ServiceError::new(
                ErrorCode::Stopped,
                std::format!("run {} was stopped", self.id),
            )),
        }
    }

    /// Cancels the run. A tick in progress stops at its next step boundary, and a body that
    /// checks for a cancel stops sooner. The run takes no more feeds or steps.
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.cancel.cancel();
        self.wake();
    }

    pub(crate) fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::Release);
        self.wake();
    }

    /// The run, for a request. A request waits for the tick in progress at most: the driver
    /// starts no tick while a request is waiting. Runs without `auto_step` take `self.run`
    /// directly with zero gate overhead.
    pub(crate) fn lock_run(&self) -> MutexGuard<'_, Run> {
        if !self.auto_step {
            return lock(&self.run);
        }
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let run = lock(&self.run);
        if self.waiting.fetch_sub(1, Ordering::SeqCst) == 1
            && self.driver_waiting.load(Ordering::SeqCst)
        {
            // Under the gate's lock, so a driver between its check and its wait can't miss it.
            let _gate = lock(&self.gate);
            self.gate_cv.notify_one();
        }
        run
    }

    /// The run, for the driver's next tick, once no request is waiting for it.
    fn lock_for_tick(&self) -> MutexGuard<'_, Run> {
        if self.waiting.load(Ordering::SeqCst) > 0 {
            let mut gate = lock(&self.gate);
            self.driver_waiting.store(true, Ordering::SeqCst);
            while self.waiting.load(Ordering::SeqCst) > 0 {
                gate = self
                    .gate_cv
                    .wait(gate)
                    .unwrap_or_else(|poison| poison.into_inner());
            }
            self.driver_waiting.store(false, Ordering::SeqCst);
        }
        lock(&self.run)
    }

    /// How many requests are waiting for the run. A test pins the order of a request and a tick
    /// with it.
    pub(crate) fn requests_waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    /// Runs one tick at the host time `now_ns`.
    pub(crate) fn tick(&self, now_ns: u64) -> Result<Ticked, ServiceError> {
        self.live()?;
        let mut run = self.lock_run();
        self.tick_locked(&mut run, now_ns)
    }

    /// Runs one tick for an auto-stepping run and snapshots the newest value of any host output
    /// port that produced output on this tick so concurrent `peek` callers read it without
    /// starving each other or contending with the tick loop. When `watched` says a watch asks for
    /// outputs, every value the tick produced is pushed into `scratch.outputs` in order, encoded
    /// outside `self.run` once per value and shared with `peek`. When no watch asks for outputs,
    /// raw values are moved into `latest` with zero codec work on the tick path and encoded lazily
    /// on `peek`.
    pub(crate) fn tick_and_capture(
        &self,
        now_ns: u64,
        scratch: &mut DriverScratch,
        watched: impl FnOnce() -> bool,
    ) -> Result<Ticked, ServiceError> {
        self.live()?;
        scratch.outputs.clear();
        let mut run = self.lock_for_tick();
        run.host.host().wake_queued_inputs();
        let ticked = self.tick_locked(&mut run, now_ns)?;
        if run.output_ports.is_empty() {
            return Ok(ticked);
        }
        let tick = run.tick;
        let generation = run.output_generation;
        let Run {
            host, output_ports, ..
        } = &mut *run;
        let host = host.host();
        let has_output = output_ports
            .iter()
            .any(|&port_idx| host.output_queued_at(port_idx) > 0);
        if !has_output {
            return Ok(ticked);
        }
        // Asked under `self.run` right after the tick so a watch made before a feed sees the
        // value that feed makes.
        let watched = watched();
        scratch.raw_latest.clear();
        scratch.raw_events.clear();
        for (idx, &port_idx) in output_ports.iter().enumerate() {
            if host.output_queued_at(port_idx) == 0 {
                continue;
            }
            let mut last = None;
            while let Ok(Some(value)) = host.take_output_at(port_idx) {
                if watched {
                    scratch.raw_events.push((idx, value));
                } else {
                    last = Some(value);
                }
            }
            if let Some(value) = last {
                scratch.raw_latest.push((idx, value));
            }
        }
        let slots = watched.then(|| Arc::clone(&run.output_slots));
        drop(run);

        if let Some(slots) = slots
            && !scratch.raw_events.is_empty()
        {
            scratch.encoded_latest.clear();
            for (idx, value) in scratch.raw_events.drain(..) {
                let Some(slot) = slots.get(idx) else { continue };
                if let Some(captured) = read_slot(slot, &value) {
                    scratch.encoded_latest.push((idx, captured.clone()));
                    scratch.outputs.push(OutputEvent {
                        run: self.id,
                        tick,
                        port: slot.name.clone(),
                        value: captured,
                    });
                }
            }
            if !scratch.encoded_latest.is_empty() {
                let mut latest = lock(&self.latest);
                if latest.generation == generation {
                    for (idx, captured) in scratch.encoded_latest.drain(..) {
                        if let Some(cell) = latest.values.get_mut(idx) {
                            *cell = Some(LatestSlot::Encoded(captured));
                        }
                    }
                }
            }
        } else if !scratch.raw_latest.is_empty() {
            let mut latest = lock(&self.latest);
            if latest.generation == generation {
                for (idx, value) in scratch.raw_latest.drain(..) {
                    if let Some(slot) = latest.values.get_mut(idx) {
                        *slot = Some(LatestSlot::Raw(value));
                    }
                }
            }
        }
        Ok(ticked)
    }

    /// Reads the latest value for `port` on an auto-stepping run without touching `self.run`,
    /// lazily encoding a raw snapshot outside `self.latest` and caching the result for readers.
    pub(crate) fn peek_auto(&self, port: &str) -> Result<Option<TypedValue>, ServiceError> {
        let (idx, generation, slots, raw) = {
            let mut latest = lock(&self.latest);
            let Some(idx) = latest.ports.iter().position(|slot| slot.name == port) else {
                return Err(ServiceError::new(
                    ErrorCode::UnknownPort,
                    std::format!("run {} has no output port `{port}`", self.id),
                ));
            };
            if latest.ports[idx].codec.is_none() {
                return Err(ServiceError::new(
                    ErrorCode::Unsupported,
                    std::format!(
                        "port `{port}` carries `{}`, which has no wire codec",
                        latest.ports[idx].type_key
                    ),
                ));
            }
            match latest.values[idx].take() {
                None => return Ok(None),
                Some(LatestSlot::Encoded(captured)) => {
                    let reply = captured_reply(&captured);
                    latest.values[idx] = Some(LatestSlot::Encoded(captured));
                    return reply;
                }
                Some(LatestSlot::Raw(raw)) => {
                    (idx, latest.generation, Arc::clone(&latest.ports), raw)
                }
            }
        };
        let encoded = read_slot(&slots[idx], &raw).expect("codec checked above");
        let reply = captured_reply(&encoded);
        let mut latest = lock(&self.latest);
        if latest.generation == generation
            && let Some(cell) = latest.values.get_mut(idx)
            && cell.is_none()
        {
            *cell = Some(LatestSlot::Encoded(encoded));
        }
        reply
    }

    /// Updates or reads the cached latest value for `port` on a manually-stepped run.
    pub(crate) fn manual_latest(
        &self,
        port: &str,
        updated: Option<TypedValue>,
    ) -> Option<TypedValue> {
        let mut latest = lock(&self.latest);
        let idx = latest.ports.iter().position(|slot| slot.name == port)?;
        if let Some(typed) = updated {
            latest.values[idx] = Some(LatestSlot::Encoded(Ok(typed.clone())));
            Some(typed)
        } else {
            match latest.values[idx].as_ref() {
                Some(LatestSlot::Encoded(Ok(typed))) => Some(typed.clone()),
                _ => None,
            }
        }
    }

    fn tick_locked(&self, run: &mut Run, now_ns: u64) -> Result<Ticked, ServiceError> {
        run.host.host().set_clock(now_ns);
        let report = match run.host.step() {
            Ok(report) => report,
            Err(HostError::Run(RunError::Cancelled { .. })) => {
                return Err(ServiceError::new(
                    ErrorCode::Cancelled,
                    std::format!("run {} was cancelled during a tick", self.id),
                ));
            }
            Err(error) => {
                return Err(ServiceError::new(
                    ErrorCode::InvalidRequest,
                    std::format!(
                        "run {} could not tick: {}",
                        self.id,
                        crate::render_error(&error)
                    ),
                ));
            }
        };
        run.tick += 1;
        run.step_calls += u64::from(report.step_calls);
        run.faults += u64::from(report.faults);
        run.skipped += u64::from(report.skipped);
        let faults = if report.faults == 0 {
            Vec::new()
        } else {
            let id = self.id;
            let failed: Vec<crate::FaultReport> = run
                .host
                .fault_reports()
                .filter(|fault| fault.tick == report.tick)
                .copied()
                .collect();
            failed
                .iter()
                .map(|fault| {
                    // The detail is the step's last failure's, which is this one.
                    let (detail, detail_cut) = match run.host.fault_detail(fault.step) {
                        Some(detail) if fault.detail && detail.tick == fault.tick => {
                            (String::from(detail.text), detail.cut)
                        }
                        _ => (String::new(), false),
                    };
                    FaultEvent {
                        run: id,
                        tick: fault.tick,
                        step: fault.step,
                        node: fault.node().map(String::from),
                        covers: fault
                            .covers
                            .iter()
                            .map(|name| String::from(*name))
                            .collect(),
                        consecutive: fault.consecutive,
                        reason: String::from(fault.reason()),
                        reason_cut: fault.reason_cut,
                        detail,
                        detail_cut,
                        code: fault.code,
                        own_code: fault.own_code,
                    }
                })
                .collect()
        };
        Ok(Ticked {
            tick: run.tick,
            report,
            faults,
        })
    }

    pub(crate) fn brief(&self) -> RunBrief {
        RunBrief {
            run: self.id,
            session: self.session.clone(),
            graph: lock(&self.graph).clone(),
            state: self.state(),
            auto_step: self.auto_step,
        }
    }

    pub(crate) fn info(&self) -> RunInfo {
        let state = self.state();
        let graph = lock(&self.graph).clone();
        let plan_explain = lock(&self.plan_explain).clone();
        let mut run = self.lock_run();
        let ports = run
            .host
            .host()
            .port_infos()
            .map(|port| PortInfo {
                name: String::from(port.name),
                input: port.dir == Dir::Input,
                type_key: String::from(port.type_key),
            })
            .collect();
        RunInfo {
            run: self.id,
            session: self.session.clone(),
            graph,
            state,
            tick: run.tick,
            faults: run.faults,
            ports,
            nodes: run.host.node_keys().map(String::from).collect(),
            plan_explain,
            auto_step: self.auto_step,
        }
    }

    /// The run's telemetry, at most `budget` bytes as an answer: the metric rows fill up to it,
    /// and the rest are counted in `metrics_omitted`. See [`TELEMETRY_BYTES`].
    pub(crate) fn telemetry(&self, budget: usize) -> Result<TelemetryInfo, ServiceError> {
        let mut run = self.lock_run();
        let wanted = run.config.telemetry;
        let elapsed_ns = u64::try_from(run.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let timed_tick_ns = run.host.timed_tick_ns();
        let covers: Vec<Vec<String>> = run
            .host
            .covers
            .iter()
            .map(|covers| covers.iter().map(|name| String::from(*name)).collect())
            .collect();
        let report = Telemetry::new(level(wanted)).report(run.host.host().runner());
        let rows = report
            .nodes
            .iter()
            .map(|row| TelemetryRow {
                step: row.step,
                nodes: covers.get(row.step as usize).cloned().unwrap_or_default(),
                calls: row.calls,
                failures: row.failures,
                backing_off: row.backing_off,
                disabled: row.disabled,
                auto_off: row.auto_off,
                timed_runs: row.timed_runs,
                time_ns: row.time_ns,
                bytes: row.bytes,
                p50_ns: row.p50_ns,
                p90_ns: row.p90_ns,
                p99_ns: row.p99_ns,
                max_ns: row.max_ns,
            })
            .collect();
        let mut info = TelemetryInfo {
            run: self.id,
            level: wanted,
            tick: run.tick,
            step_calls: run.step_calls,
            faults: run.faults,
            skipped: run.skipped,
            rows,
            elapsed_ns,
            timed_tick_ns,
            ..TelemetryInfo::default()
        };
        // Metrics come at the detailed level and above, and only for a run loaded to keep them.
        let detailed = matches!(wanted, TelemetryLevel::Detailed | TelemetryLevel::Trace);
        if detailed && run.config.node_metrics {
            let rows = run.host.metric_rows();
            fill_metrics(&mut info, rows, budget)?;
        }
        Ok(info)
    }

    /// How many values wait in the run's host ports.
    pub(crate) fn queued(&self) -> u32 {
        let mut run = self.lock_run();
        run.host.host().port_infos().map(|port| port.queued).sum()
    }
}

/// Fills `info`'s metric rows, in order, while the answer stays within `budget` bytes. A row
/// that does not fit stops the fill: it and the rest are counted in `metrics_omitted`, so the
/// rows sent and the count add up to every row the run has. Nothing is dropped silently, and the
/// reply is never failed for its metrics.
fn fill_metrics(
    info: &mut TelemetryInfo,
    rows: Vec<crate::MetricRow>,
    budget: usize,
) -> Result<(), ServiceError> {
    let total = rows.len();
    let mut used = telemetry_answer_len(info).map_err(|error| ServiceError::from_wire(&error))?;
    for row in rows {
        let wire = MetricRow::new(
            row.node,
            row.name,
            row.unit.word(),
            row.sum,
            row.count,
            row.max,
        );
        let len = wire
            .wire_len()
            .map_err(|error| ServiceError::from_wire(&error))?;
        if used.saturating_add(len) > budget {
            break;
        }
        used += len;
        info.metrics.push(wire);
    }
    let omitted = total - info.metrics.len();
    info.metrics_omitted = u32::try_from(omitted).unwrap_or(u32::MAX);
    Ok(())
}
