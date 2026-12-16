//! Lock-free run metadata, `inspect run`, and `inspect telemetry` snapshot builders.
//!
//! Static metadata (`ports`, `nodes`, step `covers`, `plan_explain`, and atomic handles to the
//! runner's per-step histograms and health mirror) is built once at start/reload into an immutable
//! [`RunMeta`]. Steady-state `inspect run` and `inspect telemetry` (when `node_metrics` is off)
//! read atomic counters and histograms directly without acquiring `RunEntry`'s tick lock.

use std::string::String;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use std::vec::Vec;

use daedalus_runner::{AtomicStepHealth, StepHistogram};
use daedalus_wire::service::{
    MetricRow, PortInfo, RunBrief, RunInfo, ServiceError, TelemetryInfo, TelemetryLevel,
    TelemetryRow, telemetry_answer_len,
};

use super::runs::RunEntry;
use super::{lock, read_lock};
use crate::{Dir, LoadedHost};

/// Immutable metadata and lock-free telemetry handles for one loaded version of a run.
/// Rebuilt only on start and reload so `inspect run` and `inspect telemetry` never rebuild port,
/// node, or cover lists or stall auto-step ticks.
pub(crate) struct RunMeta {
    pub(crate) ports: Arc<[PortInfo]>,
    pub(crate) nodes: Arc<[String]>,
    pub(crate) covers: Arc<[Vec<String>]>,
    pub(crate) plan_explain: Option<Arc<str>>,
    pub(crate) telemetry_level: TelemetryLevel,
    pub(crate) node_metrics: bool,
    pub(crate) started: Instant,
    pub(crate) figures: Arc<[StepHistogram]>,
    pub(crate) health: Arc<[AtomicStepHealth]>,
}

impl RunMeta {
    pub(crate) fn build(
        host: &mut LoadedHost,
        telemetry_level: TelemetryLevel,
        node_metrics: bool,
        started: Instant,
        plan_explain: Option<String>,
    ) -> Arc<RunMeta> {
        let ports: Vec<PortInfo> = host
            .host()
            .port_infos()
            .map(|port| PortInfo {
                name: String::from(port.name),
                input: port.dir == Dir::Input,
                type_key: String::from(port.type_key),
            })
            .collect();
        let nodes: Vec<String> = host.node_keys().map(String::from).collect();
        let covers: Vec<Vec<String>> = host
            .covers
            .iter()
            .map(|step_covers| step_covers.iter().map(|name| String::from(*name)).collect())
            .collect();
        let figures = host.figures_handle();
        let health = host.health_handle();
        Arc::new(RunMeta {
            ports: Arc::from(ports),
            nodes: Arc::from(nodes),
            covers: Arc::from(covers),
            plan_explain: plan_explain.map(Arc::from),
            telemetry_level,
            node_metrics,
            started,
            figures,
            health,
        })
    }
}

impl RunEntry {
    pub(crate) fn brief(&self) -> RunBrief {
        RunBrief {
            run: self.id,
            session: self.session.clone(),
            graph: lock(&self.graph).clone(),
            state: self.state(),
            auto_step: self.auto_step,
        }
    }

    /// Snapshot of run metadata and live counters, without acquiring `self.run` or stalling ticks.
    pub(crate) fn info(&self) -> RunInfo {
        let state = self.state();
        let graph = lock(&self.graph).clone();
        let meta = Arc::clone(&read_lock(&self.meta));
        RunInfo {
            run: self.id,
            session: self.session.clone(),
            graph,
            state,
            tick: self.live_tick.load(Ordering::Acquire),
            faults: self.live_faults.load(Ordering::Acquire),
            ports: meta.ports.to_vec(),
            nodes: meta.nodes.to_vec(),
            plan_explain: meta.plan_explain.as_deref().map(String::from),
            auto_step: self.auto_step,
        }
    }

    /// The run's telemetry, at most `budget` bytes as an answer: the metric rows fill up to it,
    /// and the rest are counted in `metrics_omitted`. See [`super::TELEMETRY_BYTES`].
    ///
    /// Reads atomic counters, lock-free per-step health mirrors, and lock-free timing histograms
    /// without acquiring `self.run` unless `node_metrics` is enabled at Detailed/Trace.
    pub(crate) fn telemetry(&self, budget: usize) -> Result<TelemetryInfo, ServiceError> {
        let meta = Arc::clone(&read_lock(&self.meta));
        let wanted = meta.telemetry_level;
        let detailed = matches!(wanted, TelemetryLevel::Detailed | TelemetryLevel::Trace);
        let elapsed_ns = u64::try_from(meta.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let rows = if detailed {
            let mut out = Vec::with_capacity(meta.health.len());
            for (step, health_cell) in meta.health.iter().enumerate() {
                let health = health_cell.load();
                let figures = meta
                    .figures
                    .get(step)
                    .map(StepHistogram::figures)
                    .unwrap_or_default();
                out.push(TelemetryRow {
                    step: step as u32,
                    nodes: meta.covers.get(step).cloned().unwrap_or_default(),
                    calls: health.calls,
                    failures: health.failures,
                    backing_off: health.backing_off,
                    disabled: health.disabled,
                    auto_off: health.auto_off,
                    timed_runs: figures.timed_runs,
                    time_ns: figures.time_ns,
                    bytes: figures.bytes,
                    p50_ns: figures.p50_ns,
                    p90_ns: figures.p90_ns,
                    p99_ns: figures.p99_ns,
                    max_ns: figures.max_ns,
                });
            }
            out
        } else {
            Vec::new()
        };
        let mut info = TelemetryInfo {
            run: self.id,
            level: wanted,
            tick: self.live_tick.load(Ordering::Acquire),
            step_calls: self.live_step_calls.load(Ordering::Acquire),
            faults: self.live_faults.load(Ordering::Acquire),
            skipped: self.live_skipped.load(Ordering::Acquire),
            rows,
            elapsed_ns,
            timed_tick_ns: self.live_timed_tick_ns.load(Ordering::Acquire),
            ..TelemetryInfo::default()
        };
        // Node metrics cells are non-atomic and read between ticks under `self.run`.
        if detailed && meta.node_metrics {
            let metric_rows = {
                let run = self.lock_run();
                run.host.metric_rows()
            };
            fill_metrics(&mut info, metric_rows, budget)?;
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
