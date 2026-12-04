//! A node's metrics in a run's telemetry: one row per metric a node reports, and the size an
//! answer takes, so a host can fill rows to a byte budget.

use super::fields::{get_list, put_list};
use super::responses::TelemetryInfo;
use super::{Inspection, Reply, Response, ServerMsg};
use crate::codec::{Reader, Writer};
use crate::{Schema, WireError};

/// One metric of one node, as a run's telemetry gives it: what the node's body reported since the
/// run was loaded.
///
/// The three figures are `u64`. `sum` is the values added up and `count` how many there were: both
/// saturate at `u64::MAX` and never wrap, so a figure at the top reads as the top. `max` is the
/// largest value reported, and is exact. `unit` is the unit's word, `ns` or `count`; a word a
/// newer build adds is passed on as it is.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricRow {
    /// The node, as the host names it.
    pub node: String,
    pub name: String,
    pub unit: String,
    pub sum: u64,
    pub count: u64,
    pub max: u64,
}

impl MetricRow {
    /// A row with the given node, name, unit word and figures.
    pub fn new(
        node: impl Into<String>,
        name: impl Into<String>,
        unit: impl Into<String>,
        sum: u64,
        count: u64,
        max: u64,
    ) -> MetricRow {
        MetricRow {
            node: node.into(),
            name: name.into(),
            unit: unit.into(),
            sum,
            count,
            max,
        }
    }

    /// The bytes this row takes in a telemetry answer, its record included.
    pub fn wire_len(&self) -> Result<usize, WireError> {
        let mut out = Writer::new();
        self.encode(&mut out)?;
        Ok(out.buf.len())
    }

    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.str(&self.node)?;
            out.str(&self.name)?;
            out.str(&self.unit)?;
            out.u64(self.sum);
            out.u64(self.count);
            out.u64(self.max);
            Ok(())
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<MetricRow, WireError> {
        input.record(|input| {
            Ok(MetricRow {
                node: input.str()?,
                name: input.str()?,
                unit: input.str()?,
                sum: input.u64()?,
                count: input.u64()?,
                max: input.u64()?,
            })
        })
    }
}

/// One step's derived timing heatmap entry, computed from a [`TelemetryInfo`] snapshot.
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

impl TelemetryInfo {
    /// Per-step execution timing heatmap derived from this telemetry snapshot.
    pub fn heatmap(&self) -> Vec<HeatmapRow> {
        let total_tick_ns: u64 = if self.timed_tick_ns > 0 {
            self.timed_tick_ns
        } else {
            self.rows.iter().map(|row| row.time_ns).sum()
        };
        let elapsed_s = self.elapsed_ns as f64 / 1e9;
        self.rows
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
}

/// The metric rows and timing totals of a telemetry answer, encoded at the end of it. Always
/// written, as every record's fields are: a later field after it is read after these.
pub(crate) fn encode_tail(info: &TelemetryInfo, out: &mut Writer) -> Result<(), WireError> {
    out.record(|out| {
        put_list(out, &info.metrics, |out, row| row.encode(out))?;
        out.u32(info.metrics_omitted);
        out.u64(info.elapsed_ns);
        out.u64(info.timed_tick_ns);
        Ok(())
    })
}

/// The tail a telemetry answer ends with, read when the bytes are there: a server built before
/// metrics sends none, and the answer has none and nothing omitted.
pub(crate) fn decode_tail(
    input: &mut Reader<'_>,
    info: &mut TelemetryInfo,
) -> Result<(), WireError> {
    if !input.more() {
        return Ok(());
    }
    input.record(|input| {
        info.metrics = get_list(input, MetricRow::decode)?;
        info.metrics_omitted = input.u32()?;
        if input.more() {
            info.elapsed_ns = input.u64()?;
            info.timed_tick_ns = input.u64()?;
        }
        Ok(())
    })
}

/// The bytes a whole telemetry answer takes as a packet's body, with the metric rows `info`
/// holds left out: the answer around its step rows and its (empty) metrics tail. A host adds each
/// metric row's [`MetricRow::wire_len`] to it, to fill rows to a budget.
pub fn telemetry_answer_len(info: &TelemetryInfo) -> Result<usize, WireError> {
    let mut bare = info.clone();
    bare.metrics.clear();
    bare.metrics_omitted = 0;
    let message = ServerMsg::Response(Response {
        id: 0,
        result: Ok(Reply::Inspection(Inspection::Telemetry(bare))),
    });
    Ok(message.encode(&Schema::new())?.len())
}
