//! A run's timing as rows to show: one row per step, with its average, its percentiles and its
//! share of the tick, worked out from a telemetry answer. This is display arithmetic, so it lives
//! here and not in the wire crate, whose functions may keep no panic path.

use crate::protocol::TelemetryInfo;

/// One step's timing, worked out from a [`TelemetryInfo`].
#[derive(Clone, Debug, PartialEq)]
pub struct HeatmapRow {
    /// Display identifier: the node name for a single-node step, `a+b` for a merged step, or
    /// `step:N` when unnamed.
    pub node_id: String,
    pub step: u32,
    pub nodes: Vec<String>,
    pub calls: u32,
    pub timed_runs: u32,
    pub avg_us: f64,
    pub p50_us: f64,
    pub p90_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
    /// Percentage of total timed tick time spent in this step.
    pub pct_of_tick: f64,
    pub runs_per_sec: f64,
}

/// The timing rows of a telemetry answer, one per step, in the answer's order.
pub fn heatmap(info: &TelemetryInfo) -> Vec<HeatmapRow> {
    let total_tick_ns: u64 = if info.timed_tick_ns > 0 {
        info.timed_tick_ns
    } else {
        info.rows.iter().map(|row| row.time_ns).sum()
    };
    let elapsed_s = info.elapsed_ns as f64 / 1e9;
    info.rows
        .iter()
        .map(|row| {
            let node_id = match row.nodes.as_slice() {
                [] => format!("step:{}", row.step),
                [only] => only.clone(),
                many => many.join("+"),
            };
            let avg_us = if row.timed_runs > 0 {
                (row.time_ns as f64 / f64::from(row.timed_runs)) / 1_000.0
            } else {
                0.0
            };
            let pct_of_tick = if total_tick_ns > 0 {
                (row.time_ns as f64 / total_tick_ns as f64) * 100.0
            } else {
                0.0
            };
            let runs_per_sec = if elapsed_s > 0.0 {
                f64::from(row.calls) / elapsed_s
            } else {
                0.0
            };
            HeatmapRow {
                node_id,
                step: row.step,
                nodes: row.nodes.clone(),
                calls: row.calls,
                timed_runs: row.timed_runs,
                avg_us,
                p50_us: row.p50_ns as f64 / 1_000.0,
                p90_us: row.p90_ns as f64 / 1_000.0,
                p99_us: row.p99_ns as f64 / 1_000.0,
                max_us: row.max_ns as f64 / 1_000.0,
                pct_of_tick,
                runs_per_sec,
            }
        })
        .collect()
}
