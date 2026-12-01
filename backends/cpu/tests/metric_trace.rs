//! The metric trace: what each tick added to each node's metrics, kept in a bounded ring when a
//! host turns it on. Every record is a per-tick delta of a cell the body reported into, so the
//! values here are the ones the node reported, tick by tick.

use std::sync::Arc;

use daedalus_abi::counting::counted;
use daedalus_cpu::{CpuBackend, Ctx};
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadError, LoadOptions, LoadedHost, METRIC_TRACE_CAP, MetricEvent};
use daedalus_macros::node;
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::{NodeRecord, Registry};

/// Reports `x` as its `seen` metric when `x` is not zero, so a zero input is a tick that reports
/// nothing. `idle` is declared and never reported.
#[node(
    id = "t.trace",
    inputs(x),
    outputs(out),
    metrics(seen = "count", idle = "count")
)]
fn trace(x: i64, ctx: &Ctx) -> i64 {
    if x != 0 {
        ctx.metric(TraceMetric::Seen, x as u64);
    }
    x
}

const NODES: [&NodeRecord; 1] = [&TRACE_NODE];

fn edge(from: u32, from_port: &str, to: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

fn planned() -> Planned {
    let mut registry = Registry::new();
    registry.register_all(&NODES).unwrap();
    let mut host = NodeDoc::new("host");
    host.kind = NodeKindDoc::HostBridge;
    host.port_types.insert("x".into(), "i64".into());
    host.port_types.insert("out".into(), "i64".into());
    let graph = GraphBody {
        nodes: vec![host, NodeDoc::new("t.trace")],
        edges: vec![edge(0, "x", 1, "x"), edge(1, "out", 0, "out")],
        groups: Vec::new(),
    };
    plan(&graph, &registry, &[&CpuBackend], &Config::default()).unwrap()
}

fn load(metric_trace: usize, node_metrics: bool) -> LoadedHost {
    let options = LoadOptions {
        node_metrics,
        metric_trace,
        ..LoadOptions::default()
    };
    LoadedHost::load(planned(), options).unwrap()
}

/// Feeds `x` and takes one tick, as a host does.
fn tick(host: &mut LoadedHost, x: i64) {
    host.host().feed_typed("x", Arc::new(x)).unwrap();
    host.step().unwrap();
    let _ = host.host().take_copy::<i64>("out").unwrap();
}

/// The index of the `seen` metric among the host's metrics.
fn seen(host: &LoadedHost) -> u32 {
    host.metrics()
        .iter()
        .position(|metric| metric.name == "seen")
        .expect("the node declares `seen`") as u32
}

/// The records as (tick, metric, sum added, count added), oldest first.
fn records(host: &LoadedHost) -> Vec<(u64, u32, u64, u64)> {
    host.metric_trace()
        .map(|event: &MetricEvent| (event.tick, event.metric, event.sum_added, event.count_added))
        .collect()
}

#[test]
fn records_are_the_per_tick_deltas_of_a_known_sequence() {
    let mut host = load(16, true);
    let seen = seen(&host);
    host.set_metric_trace(true);
    for x in [4, 0, 9, 2] {
        tick(&mut host, x);
    }
    // Tick 2 reports nothing, so `idle` and a silent tick push nothing.
    assert_eq!(
        records(&host),
        [(1, seen, 4, 1), (3, seen, 9, 1), (4, seen, 2, 1)]
    );
    assert_eq!(host.metric_trace_dropped(), 0);
}

#[test]
fn a_metric_that_does_not_report_in_a_tick_pushes_nothing() {
    let mut host = load(16, true);
    host.set_metric_trace(true);
    for _ in 0..3 {
        tick(&mut host, 0);
    }
    assert!(records(&host).is_empty());
}

#[test]
fn trace_turned_on_mid_run_starts_from_the_current_values() {
    let mut host = load(16, true);
    let seen = seen(&host);
    tick(&mut host, 4);
    tick(&mut host, 9);
    assert!(
        records(&host).is_empty(),
        "nothing is kept while the trace is off"
    );
    host.set_metric_trace(true);
    tick(&mut host, 2);
    // The first record is this tick's delta, not the 15 reported before the trace was on.
    assert_eq!(records(&host), [(3, seen, 2, 1)]);
    host.set_metric_trace(false);
    assert!(records(&host).is_empty(), "turning it off clears the ring");
    tick(&mut host, 7);
    assert!(
        records(&host).is_empty(),
        "nothing is recorded once it is off"
    );
}

#[test]
fn overflow_drops_the_oldest_and_counts_the_drops_exactly() {
    let mut host = load(2, true);
    let seen = seen(&host);
    host.set_metric_trace(true);
    for x in [1, 2, 3, 4, 5] {
        tick(&mut host, x);
    }
    assert_eq!(records(&host), [(4, seen, 4, 1), (5, seen, 5, 1)]);
    assert_eq!(host.metric_trace_dropped(), 3);
}

#[test]
fn a_cell_at_the_top_adds_nothing_when_it_cannot_grow() {
    let mut host = load(16, true);
    let seen = seen(&host);
    host.set_metric_trace(true);
    // -1 is u64::MAX as the node reports it: the sum saturates at the top on the first tick.
    tick(&mut host, -1);
    tick(&mut host, -1);
    assert_eq!(
        records(&host),
        [(1, seen, u64::MAX, 1), (2, seen, 0, 1)],
        "a saturated sum adds 0, never a wrap"
    );
    let rows = host.metric_rows();
    let row = rows.iter().find(|row| row.name == "seen").unwrap();
    assert_eq!((row.sum, row.count), (u64::MAX, 2));
}

#[test]
fn a_capacity_over_the_cap_is_refused_in_words() {
    let asked = METRIC_TRACE_CAP + 1;
    let options = LoadOptions {
        node_metrics: true,
        metric_trace: asked,
        ..LoadOptions::default()
    };
    let error = LoadedHost::load(planned(), options).expect_err("over the cap");
    assert!(matches!(error, LoadError::MetricTrace { .. }), "{error:?}");
    let words = error.to_string();
    assert!(words.contains(&asked.to_string()), "{words}");
    assert!(words.contains(&METRIC_TRACE_CAP.to_string()), "{words}");
    let at_cap = LoadOptions {
        node_metrics: true,
        metric_trace: METRIC_TRACE_CAP,
        ..LoadOptions::default()
    };
    assert!(LoadedHost::load(planned(), at_cap).is_ok());
}

#[test]
fn a_record_is_thirty_two_bytes() {
    assert_eq!(std::mem::size_of::<MetricEvent>(), 32);
}

#[test]
fn a_tick_with_the_trace_off_records_nothing_and_allocates_nothing() {
    for (trace_on, node_metrics) in [(false, true), (true, false)] {
        let mut host = load(16, node_metrics);
        host.set_metric_trace(trace_on);
        tick(&mut host, 1);
        let mut allocations = 0;
        for x in 2_i64..1002 {
            host.host().feed_typed("x", Arc::new(x)).unwrap();
            let ((), counted_now) = counted(|| {
                host.step().unwrap();
            });
            allocations += counted_now;
            let _ = host.host().take_copy::<i64>("out").unwrap();
        }
        assert_eq!(
            allocations, 0,
            "trace {trace_on}, node metrics {node_metrics}"
        );
        assert!(
            records(&host).is_empty(),
            "trace {trace_on}, node metrics {node_metrics}"
        );
    }
}

#[test]
fn a_steady_trace_allocates_nothing_per_tick_including_overflow_pops() {
    let mut host = load(8, true);
    host.set_metric_trace(true);
    // Warm up past the capacity, so the ring is full and every push also pops.
    for x in 1_i64..=20 {
        tick(&mut host, x);
    }
    assert_eq!(records(&host).len(), 8);
    let mut allocations = 0;
    for x in 21_i64..1021 {
        host.host().feed_typed("x", Arc::new(x)).unwrap();
        let ((), counted_now) = counted(|| {
            host.step().unwrap();
        });
        allocations += counted_now;
        let _ = host.host().take_copy::<i64>("out").unwrap();
    }
    assert_eq!(allocations, 0);
    assert_eq!(records(&host).len(), 8);
    // 20 records in a ring of 8 drop 12 during warm-up; 1000 more drop 1000.
    assert_eq!(host.metric_trace_dropped(), 1012);
}
