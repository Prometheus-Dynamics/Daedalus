//! Node metrics and the overhead window over the service: what a run started with them reports in
//! `inspect telemetry`, what the byte budget leaves out and says so, and the cap on the window.

mod listen_support;

use std::net::SocketAddr;
use std::sync::Arc;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_host::listen::{ListenOptions, OVERHEAD_WINDOW_CAP, ServiceHost};
use daedalus_runner::TickSample;
use daedalus_wire::service::{
    ErrorCode, InspectTarget, Inspection, MetricRow, StartConfig, TelemetryInfo, TelemetryLevel,
    telemetry_answer_len,
};
use listen_support::{FakeLoader, TestBackend, graph, registry, u32_value};

/// The label of the node the graph runs, which is its key in a run's metric rows.
const NODE: &str = "work";

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

/// A host on a loopback port that keeps `telemetry_bytes` as its telemetry bound, if given.
fn serving_with(telemetry_bytes: Option<usize>) -> (Arc<ServiceHost>, SocketAddr) {
    let mut builder = ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(FakeLoader))
        .options(ListenOptions::default());
    if let Some(bytes) = telemetry_bytes {
        builder = builder.telemetry_bytes(bytes);
    }
    let host = builder.build();
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    (host, addr)
}

/// Stores the metered graph and starts a run of it with `config`.
fn start(client: &Client, config: StartConfig) -> u64 {
    assert!(
        client
            .put_graph("m", &graph("t.metered"))
            .unwrap()
            .is_empty()
    );
    client.start("m", config).unwrap()
}

/// Feeds `value` to the run and takes one tick.
fn tick(client: &Client, run: u64, value: u32) {
    client.feed(run, "in", u32_value(value)).unwrap();
    client.step(run, 1).unwrap();
}

fn telemetry(client: &Client, run: u64) -> TelemetryInfo {
    match client.inspect(InspectTarget::Telemetry(run)).unwrap() {
        Inspection::Telemetry(info) => info,
        other => panic!("expected telemetry, got {other:?}"),
    }
}

fn detailed(node_metrics: bool, overhead_window: u32) -> StartConfig {
    StartConfig {
        telemetry: TelemetryLevel::Detailed,
        node_metrics,
        overhead_window,
        ..StartConfig::default()
    }
}

#[test]
fn a_run_started_with_node_metrics_reports_each_metric_at_the_detailed_level() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    let run = start(&client, detailed(true, 0));
    tick(&client, run, 21);
    tick(&client, run, 4);
    let info = telemetry(&client, run);
    // `seen` counts the two values; `span` is the same values ten times over; the maximum is the
    // largest value, and the sum is both added up.
    assert_eq!(
        info.metrics,
        [
            MetricRow::new(NODE, "seen", "count", 25, 2, 21),
            MetricRow::new(NODE, "span", "ns", 250, 2, 210),
        ]
    );
    assert_eq!(info.metrics_omitted, 0);
}

#[test]
fn metrics_are_off_unless_asked_and_empty_below_the_detailed_level() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    let off = start(&client, detailed(false, 0));
    tick(&client, off, 21);
    assert!(telemetry(&client, off).metrics.is_empty());

    let basic = start(
        &client,
        StartConfig {
            telemetry: TelemetryLevel::Basic,
            node_metrics: true,
            ..StartConfig::default()
        },
    );
    tick(&client, basic, 21);
    let info = telemetry(&client, basic);
    assert!(info.metrics.is_empty());
    assert_eq!(info.metrics_omitted, 0);
}

#[test]
fn an_overhead_window_over_the_service_times_each_step_and_none_times_nothing() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    let timed = start(&client, detailed(false, 8));
    tick(&client, timed, 21);
    let rows = telemetry(&client, timed).rows;
    assert!(
        rows.iter().any(|row| row.timed_runs > 0 && row.time_ns > 0),
        "a window times a step: {rows:?}"
    );

    let untimed = start(&client, detailed(false, 0));
    tick(&client, untimed, 21);
    let rows = telemetry(&client, untimed).rows;
    assert!(
        rows.iter()
            .all(|row| row.timed_runs == 0 && row.time_ns == 0),
        "no window times nothing: {rows:?}"
    );
}

fn refused(result: Result<u64, ClientError>) -> (ErrorCode, String) {
    match result {
        Err(ClientError::Service(error)) => (error.code, error.message),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn an_overhead_window_above_the_cap_is_refused_naming_it_and_the_cap_is_accepted() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    assert!(
        client
            .put_graph("m", &graph("t.metered"))
            .unwrap()
            .is_empty()
    );
    let over = OVERHEAD_WINDOW_CAP + 1;
    let (code, message) = refused(client.start(
        "m",
        StartConfig {
            overhead_window: over,
            ..StartConfig::default()
        },
    ));
    assert_eq!(code, ErrorCode::InvalidRequest);
    assert!(message.contains(&over.to_string()), "{message}");
    assert!(
        message.contains(&OVERHEAD_WINDOW_CAP.to_string()),
        "{message}"
    );
    // The cap itself is a window the host keeps.
    client
        .start(
            "m",
            StartConfig {
                overhead_window: OVERHEAD_WINDOW_CAP,
                ..StartConfig::default()
            },
        )
        .expect("the cap is accepted");
}

/// The cap's reason, checked: a window of the cap's ticks holds under 1.5 MiB of samples.
#[test]
fn the_overhead_window_cap_keeps_its_samples_under_a_mebibyte_and_a_half() {
    let bytes = OVERHEAD_WINDOW_CAP as usize * std::mem::size_of::<TickSample>();
    assert!(bytes <= 3 * 512 * 1024, "{bytes} bytes of samples");
}

#[test]
fn metric_rows_fill_to_the_budget_and_the_rest_are_counted_never_dropped() {
    // The whole answer first, to measure what the budget has to hold.
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    let run = start(&client, detailed(true, 0));
    tick(&client, run, 21);
    let full = telemetry(&client, run);
    assert_eq!(full.metrics.len(), 2);
    let base = telemetry_answer_len(&full).unwrap();
    let first = full.metrics[0].wire_len().unwrap();

    // A budget for exactly the answer and the first row: that row is sent, the second counted.
    let (_host, addr) = serving_with(Some(base + first));
    let client = connect(addr);
    let run = start(&client, detailed(true, 0));
    tick(&client, run, 21);
    let info = telemetry(&client, run);
    assert_eq!(info.metrics, &full.metrics[..1]);
    assert_eq!(info.metrics_omitted, 1);
    assert_eq!(
        info.metrics.len() as u32 + info.metrics_omitted,
        full.metrics.len() as u32
    );

    // A budget for the answer alone: no row fits, and both are counted, the reply still answers.
    let (_host, addr) = serving_with(Some(base));
    let client = connect(addr);
    let run = start(&client, detailed(true, 0));
    tick(&client, run, 21);
    let info = telemetry(&client, run);
    assert!(info.metrics.is_empty());
    assert_eq!(info.metrics_omitted, 2);
    assert_eq!(info.rows.len(), full.rows.len(), "the step rows still come");
}
