//! A run: one loaded graph the host holds. It is stepped by whoever asks, one tick at a time, so
//! a cancel from another client lands between two ticks, or inside one through the cancel word.

use std::collections::BTreeMap;
use std::string::String;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::vec::Vec;

use daedalus_runner::owned_run::CancelHandle;
use daedalus_runner::{RunError, TickReport};
use daedalus_wire::service::{
    ErrorCode, FaultEvent, MetricRow, OutputEvent, PortInfo, RunBrief, RunId, RunInfo, RunState,
    ServiceError, StartConfig, TelemetryInfo, TelemetryLevel, TelemetryRow, TypedValue,
    telemetry_answer_len,
};

use super::lock;
use super::values::{WireCodecs, unread};
use crate::{Dir, HostError, Level, LoadedHost, Telemetry};

/// An output's latest value as it crosses the wire, or the words of why its codec could not read it.
pub(crate) type Captured = Result<TypedValue, String>;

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
    /// Output ports (name -> type_key) cached at start and reload so `peek` on an auto-stepping
    /// run validates the port without contending on `self.run`.
    pub(crate) output_ports: Mutex<BTreeMap<String, String>>,
    /// Latest wire-encoded value observed on each output port, for non-destructive `peek`, or
    /// why the latest value could not be read.
    pub(crate) latest: Mutex<BTreeMap<String, Captured>>,
    /// True when this run is driven continuously by its background driver thread.
    pub(crate) auto_step: bool,
    cancel: CancelHandle,
    cancelled: AtomicBool,
    stopped: AtomicBool,
    /// Set by `StopMode::Drain` to ask the background driver thread to exit cleanly before drain
    /// ticks run, without raising the run's cancel word.
    driver_paused: AtomicBool,
    wake_lock: Mutex<u64>,
    wake_cv: Condvar,
    pub(crate) driver: Mutex<Option<JoinHandle<()>>>,
    /// The run. A request takes it with [`RunEntry::lock_run`], and the driver with
    /// [`RunEntry::lock_for_tick`], which lets every waiting request in first.
    run: Mutex<Run>,
    /// Requests waiting for `run`. `Mutex` hands no lock over in order: a driver that ticks back
    /// to back takes `run` again before a waiting request wakes, and a feed could wait for ever.
    waiting: AtomicUsize,
    /// Where the driver waits for `waiting` to fall to zero.
    gate: Mutex<()>,
    gate_cv: Condvar,
}

fn collect_output_ports(host: &mut LoadedHost) -> BTreeMap<String, String> {
    host.host()
        .port_infos()
        .filter(|info| info.dir == Dir::Output)
        .map(|info| (String::from(info.name), String::from(info.type_key)))
        .collect()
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
    pub(crate) report: TickReport,
    pub(crate) faults: Vec<FaultEvent>,
    /// Every value the run's output ports produced this tick, in order, when a watch asks for
    /// outputs. Empty otherwise.
    pub(crate) outputs: Vec<OutputEvent>,
}

impl RunEntry {
    pub(crate) fn new(
        id: RunId,
        session: &str,
        graph: &str,
        mut host: LoadedHost,
        config: StartConfig,
        uses: Vec<String>,
        plan_explain: Option<String>,
    ) -> RunEntry {
        let output_ports = collect_output_ports(&mut host);
        let auto_step = config.auto_step;
        let cancel = host.cancel_handle();
        RunEntry {
            id,
            session: String::from(session),
            graph: Mutex::new(String::from(graph)),
            uses: Mutex::new(uses),
            plan_explain: Mutex::new(plan_explain),
            output_ports: Mutex::new(output_ports),
            latest: Mutex::new(BTreeMap::new()),
            auto_step,
            cancel,
            cancelled: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            driver_paused: AtomicBool::new(false),
            wake_lock: Mutex::new(0),
            wake_cv: Condvar::new(),
            driver: Mutex::new(None),
            waiting: AtomicUsize::new(0),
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
            }),
        }
    }

    pub(crate) fn refresh_output_ports(&self, host: &mut LoadedHost) {
        *lock(&self.output_ports) = collect_output_ports(host);
        lock(&self.latest).clear();
    }

    /// Wakes a waiting background driver thread immediately (e.g. after a feed, reload, cancel or
    /// stop).
    pub(crate) fn wake(&self) {
        let mut generation = lock(&self.wake_lock);
        *generation = generation.wrapping_add(1);
        self.wake_cv.notify_all();
    }

    /// Waits until [`wake`](Self::wake) advances the generation past `*seen`, or `timeout` elapses.
    pub(crate) fn wait_wake(&self, seen: &mut u64, timeout: Duration) {
        let guard = lock(&self.wake_lock);
        if *guard != *seen {
            *seen = *guard;
            return;
        }
        let (guard, _) = self
            .wake_cv
            .wait_timeout(guard, timeout)
            .unwrap_or_else(|poison| poison.into_inner());
        *seen = *guard;
    }

    /// Asks the background driver thread to exit without cancelling the run.
    pub(crate) fn pause_driver(&self) {
        self.driver_paused.store(true, Ordering::SeqCst);
        self.wake();
    }

    pub(crate) fn driver_should_stop(&self) -> bool {
        self.driver_paused.load(Ordering::SeqCst)
            || self.cancelled.load(Ordering::SeqCst)
            || self.stopped.load(Ordering::SeqCst)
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
        if self.stopped.load(Ordering::SeqCst) {
            RunState::Stopped
        } else if self.cancelled.load(Ordering::SeqCst) {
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
        self.cancelled.store(true, Ordering::SeqCst);
        self.cancel.cancel();
        self.wake();
    }

    pub(crate) fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.wake();
    }

    /// The run, for a request. A request waits for the tick in progress at most: the driver
    /// starts no tick while a request is waiting.
    pub(crate) fn lock_run(&self) -> MutexGuard<'_, Run> {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let run = lock(&self.run);
        if self.waiting.fetch_sub(1, Ordering::SeqCst) == 1 {
            // Under the gate's lock, so a driver between its check and its wait can't miss it.
            let _gate = lock(&self.gate);
            self.gate_cv.notify_all();
        }
        run
    }

    /// The run, for the driver's next tick, once no request is waiting for it.
    fn lock_for_tick(&self) -> MutexGuard<'_, Run> {
        let mut gate = lock(&self.gate);
        while self.waiting.load(Ordering::SeqCst) > 0 {
            gate = self
                .gate_cv
                .wait(gate)
                .unwrap_or_else(|poison| poison.into_inner());
        }
        drop(gate);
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
    /// outputs, every value the tick produced comes back in [`Ticked::outputs`] too, in order.
    /// It is asked after the tick, under the run's lock: a watch made before a feed sees the
    /// value that feed makes.
    pub(crate) fn tick_and_capture(
        &self,
        now_ns: u64,
        codecs: &WireCodecs,
        watched: impl FnOnce() -> bool,
    ) -> Result<Ticked, ServiceError> {
        self.live()?;
        let mut run = self.lock_for_tick();
        run.host.host().wake_queued_inputs();
        let mut ticked = self.tick_locked(&mut run, now_ns)?;
        let tick = run.tick;
        let host = run.host.host();
        let has_output = host
            .port_infos()
            .any(|info| info.dir == Dir::Output && info.queued > 0);
        if !has_output {
            return Ok(ticked);
        }
        let watched = watched();
        let ready: Vec<(String, String)> = host
            .port_infos()
            .filter(|info| info.dir == Dir::Output && info.queued > 0)
            .map(|info| (String::from(info.name), String::from(info.type_key)))
            .collect();
        let mut updates = Vec::with_capacity(ready.len());
        for (port, type_key) in ready {
            // A value its own key's codec reads nothing of is a fault: a peek answers it, naming
            // the port and the key, until a value that reads replaces it.
            let read = |value: &daedalus_value::Value| -> Option<Captured> {
                let codec = codecs.get(&type_key)?;
                Some(
                    (codec.read)(value)
                        .map(|wire| TypedValue::new(codec.ty.clone(), wire))
                        .ok_or_else(|| unread(&port, &type_key)),
                )
            };
            let mut last = None;
            while let Ok(Some(value)) = host.take_value(&port) {
                if watched && let Some(value) = read(&value) {
                    ticked.outputs.push(OutputEvent {
                        run: self.id,
                        tick,
                        port: port.clone(),
                        value,
                    });
                }
                last = Some(value);
            }
            if let Some(value) = last
                && let Some(captured) = read(&value)
            {
                updates.push((port, captured));
            }
        }
        drop(run);
        if !updates.is_empty() {
            let mut latest = lock(&self.latest);
            for (port, typed) in updates {
                latest.insert(port, typed);
            }
        }
        Ok(ticked)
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
            report,
            faults,
            outputs: Vec::new(),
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
