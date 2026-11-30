//! A run: one loaded graph the host holds. It is stepped by whoever asks, one tick at a time, so
//! a cancel from another client lands between two ticks, or inside one through the cancel word.

use std::string::String;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::vec::Vec;

use daedalus_runner::owned_run::CancelHandle;
use daedalus_runner::{RunError, TickReport};
use daedalus_wire::service::{
    ErrorCode, FaultEvent, MetricRow, PortInfo, RunBrief, RunId, RunInfo, RunState, ServiceError,
    StartConfig, TelemetryInfo, TelemetryLevel, TelemetryRow, telemetry_answer_len,
};

use super::lock;
use crate::{Dir, HostError, Level, LoadedHost, Telemetry};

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
    cancel: CancelHandle,
    cancelled: AtomicBool,
    stopped: AtomicBool,
    pub(crate) run: Mutex<Run>,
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
}

impl RunEntry {
    pub(crate) fn new(
        id: RunId,
        session: &str,
        graph: &str,
        host: LoadedHost,
        config: StartConfig,
        uses: Vec<String>,
    ) -> RunEntry {
        RunEntry {
            id,
            session: String::from(session),
            graph: Mutex::new(String::from(graph)),
            uses: Mutex::new(uses),
            cancel: host.cancel_handle(),
            cancelled: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            run: Mutex::new(Run {
                host,
                config,
                tick: 0,
                step_calls: 0,
                faults: 0,
                skipped: 0,
            }),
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
    }

    pub(crate) fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    /// Runs one tick at the host time `now_ns`.
    pub(crate) fn tick(&self, now_ns: u64) -> Result<Ticked, ServiceError> {
        self.live()?;
        let mut run = lock(&self.run);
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
        Ok(Ticked { report, faults })
    }

    pub(crate) fn brief(&self) -> RunBrief {
        RunBrief {
            run: self.id,
            session: self.session.clone(),
            graph: lock(&self.graph).clone(),
            state: self.state(),
        }
    }

    pub(crate) fn info(&self) -> RunInfo {
        let state = self.state();
        let graph = lock(&self.graph).clone();
        let mut run = lock(&self.run);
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
        }
    }

    /// The run's telemetry, at most `budget` bytes as an answer: the metric rows fill up to it,
    /// and the rest are counted in `metrics_omitted`. See [`TELEMETRY_BYTES`].
    pub(crate) fn telemetry(&self, budget: usize) -> Result<TelemetryInfo, ServiceError> {
        let mut run = lock(&self.run);
        let wanted = run.config.telemetry;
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
        let mut run = lock(&self.run);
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
