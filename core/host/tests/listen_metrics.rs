//! Node metrics and the overhead window over the service: what a run started with them reports in
//! `inspect telemetry`, what the byte budget leaves out and says so, and the cap on the window.

mod listen_support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use daedalus_client::{Client, ClientError, Endpoint, Options, WatchPoll};
use daedalus_host::listen::{
    ListenOptions, OVERHEAD_WINDOW_CAP, ServiceHost, WireCodec, WireCodecs,
};
use daedalus_runner::TickSample;
use daedalus_types::Scalar;
use daedalus_value::InlineBytes;
use daedalus_wire::service::{
    ErrorCode, Event, EventBody, EventKinds, InspectTarget, Inspection, MetricRow, OutputEvent,
    StartConfig, StopMode, TelemetryInfo, TelemetryLevel, TypedValue, WatchTarget,
    telemetry_answer_len,
};
use daedalus_wire::{WireType, WireValue};
use listen_support::{
    DOORBELL, FakeLoader, TestBackend, graph, graph_doorbell, graph_typed, registry, u32_value,
};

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

fn refused<T: std::fmt::Debug>(result: Result<T, ClientError>) -> (ErrorCode, String) {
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

#[test]
fn graph_rename_and_delete_work_live_without_disrupting_active_runs() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    assert!(
        client
            .put_graph("alpha", &graph("t.double"))
            .unwrap()
            .is_empty()
    );
    let run = client.start("alpha", StartConfig::default()).unwrap();

    // Rename while active run is ticking.
    client.rename_graph("alpha", "beta").unwrap();
    let graphs = match client.inspect(InspectTarget::Host).unwrap() {
        Inspection::Host(info) => info.graphs,
        other => panic!("expected host, got {other:?}"),
    };
    assert_eq!(graphs, ["beta"]);

    // Collision and missing source are refused cleanly.
    assert!(
        client
            .put_graph("gamma", &graph("t.double"))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        refused(client.rename_graph("beta", "gamma")).0,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        refused(client.rename_graph("missing", "delta")).0,
        ErrorCode::UnknownGraph
    );

    // Delete stored graphs while active run keeps running.
    client.delete_graph("beta").unwrap();
    assert_eq!(
        refused(client.delete_graph("beta")).0,
        ErrorCode::UnknownGraph
    );
    client.feed(run, "in", u32_value(21)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(client.take(run, "out").unwrap(), Some(u32_value(42)));
    client.stop(run, StopMode::Immediate).unwrap();
}

#[test]
fn active_run_exposes_plan_explain_and_per_step_timing_heatmap() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    let run = start(&client, detailed(true, 1024));
    for value in 1..=64u32 {
        tick(&client, run, value);
    }

    // Active run inspection carries structured plan_explain JSON with edges and concerns.
    let run_info = match client.inspect(InspectTarget::Run(run)).unwrap() {
        Inspection::Run(info) => info,
        other => panic!("expected run info, got {other:?}"),
    };
    assert!(!run_info.auto_step);
    let explain_str = run_info
        .plan_explain
        .as_deref()
        .expect("plan_explain populated at start");
    let explain: serde_json::Value = serde_json::from_str(explain_str).expect("valid JSON");
    assert!(
        explain["edges"].is_array() && !explain["edges"].as_array().unwrap().is_empty(),
        "plan_explain lists active edges: {explain}"
    );
    assert!(explain["concerns"].is_array());

    // Telemetry exposes monotonic percentiles, elapsed_ns, timed_tick_ns, and derived heatmap.
    let info = telemetry(&client, run);
    assert!(info.elapsed_ns > 0, "elapsed_ns recorded");
    assert!(info.timed_tick_ns > 0, "timed_tick_ns recorded");
    let heatmap = daedalus_client::heatmap(&info);
    assert_eq!(heatmap.len(), info.rows.len());
    let row = &info.rows[0];
    assert_eq!(row.timed_runs, 64);
    assert!(row.max_ns > 0, "max_ns recorded");
    assert!(
        row.p50_ns <= row.p90_ns && row.p90_ns <= row.p99_ns && row.p99_ns <= row.max_ns,
        "monotonic percentiles: {row:?}"
    );
    let hm = &heatmap[0];
    assert_eq!(hm.node_id, NODE);
    assert!(hm.avg_us > 0.0 && hm.max_us >= hm.p99_us && hm.p99_us >= hm.p50_us);
    assert!(hm.pct_of_tick > 0.0 && hm.pct_of_tick <= 100.1, "{hm:?}");
    assert!(hm.runs_per_sec > 0.0, "{hm:?}");
}

#[test]
fn auto_step_runs_continuously_and_peek_shares_latest_outputs_across_clients() {
    let (_host, addr) = serving_with(None);
    let client_a = connect(addr);
    let client_b = connect(addr);

    // Preview bytes graph + structured JSON string graph, both running with auto_step: true.
    assert!(
        client_a
            .put_graph("preview", &graph_typed("t.typed.bytes", "bytes"))
            .unwrap()
            .is_empty()
    );
    assert!(
        client_a
            .put_graph("detections", &graph_typed("t.typed.string", "string"))
            .unwrap()
            .is_empty()
    );
    let auto_cfg = StartConfig {
        telemetry: TelemetryLevel::Detailed,
        overhead_window: 256,
        auto_step: true,
        ..StartConfig::default()
    };
    let preview_run = client_a.start("preview", auto_cfg.clone()).unwrap();
    let json_run = client_a.start("detections", auto_cfg).unwrap();

    // Host and run inspection report auto_step: true.
    let host_info = match client_a.inspect(InspectTarget::Host).unwrap() {
        Inspection::Host(info) => info,
        other => panic!("expected host, got {other:?}"),
    };
    assert!(host_info.runs.iter().all(|r| r.auto_step));

    // Feed values WITHOUT calling step(): background drivers process them immediately.
    let raw_bytes = vec![0xff, 0xd8, 0xff, 0xe0, 1, 2, 3, 4];
    let expected_bytes = TypedValue::new(
        WireType::Scalar(Scalar::Bytes),
        WireValue::Bytes(raw_bytes.iter().rev().copied().collect()),
    );
    let preview_bytes =
        TypedValue::new(WireType::Scalar(Scalar::Bytes), WireValue::Bytes(raw_bytes));
    let raw_json = r#"{"tags":[{"id":7,"tx":0.12}]}"#;
    let det_json = TypedValue::new(
        WireType::Scalar(Scalar::String),
        WireValue::String(raw_json.to_owned()),
    );
    let expected_json = TypedValue::new(
        WireType::Scalar(Scalar::String),
        WireValue::String(format!("{raw_json}!")),
    );
    client_a.feed(preview_run, "in", preview_bytes).unwrap();
    client_a.feed(json_run, "in", det_json).unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let p = client_a.peek(preview_run, "out").unwrap();
        let j = client_a.peek(json_run, "out").unwrap();
        if p == Some(expected_bytes.clone()) && j == Some(expected_json.clone()) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "auto_step driver produced latest outputs: preview={p:?} json={j:?}",
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // Two concurrent readers peek the same latest outputs repeatedly without stealing.
    for _ in 0..5 {
        assert_eq!(
            client_a.peek(preview_run, "out").unwrap(),
            Some(expected_bytes.clone())
        );
        assert_eq!(
            client_b.peek(preview_run, "out").unwrap(),
            Some(expected_bytes.clone())
        );
        assert_eq!(
            client_a.peek(json_run, "out").unwrap(),
            Some(expected_json.clone())
        );
        assert_eq!(
            client_b.peek(json_run, "out").unwrap(),
            Some(expected_json.clone())
        );
    }

    // Clean stop in both Drain and Immediate modes joins the background drivers.
    client_a.stop(preview_run, StopMode::Drain).unwrap();
    client_a.stop(json_run, StopMode::Immediate).unwrap();
}

#[test]
fn an_output_its_codec_reads_nothing_of_makes_a_peek_refuse_naming_port_and_key() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    client
        .put_graph("mislabeled", &graph_typed("t.mislabeled", "string"))
        .unwrap();
    let auto = StartConfig {
        auto_step: true,
        ..StartConfig::default()
    };
    let run = client.start("mislabeled", auto).unwrap();
    let text = TypedValue::new(
        WireType::Scalar(Scalar::String),
        WireValue::String("seven".to_owned()),
    );
    client.feed(run, "in", text).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let refused = loop {
        match client.peek(run, "out") {
            Ok(None) => {}
            Ok(Some(value)) => panic!("a value its codec can't read crossed: {value:?}"),
            Err(error) => break error,
        }
        assert!(Instant::now() < deadline, "the peek never said why");
        std::thread::sleep(Duration::from_millis(5));
    };
    match refused {
        ClientError::Service(error) => {
            assert_eq!(error.code, ErrorCode::ValueType);
            assert_eq!(
                error.message,
                "the value in `out` is not held as a `string`: its codec read nothing of it"
            );
        }
        other => panic!("expected a service refusal, got {other:?}"),
    }
    client.stop(run, StopMode::Immediate).unwrap();
}

#[test]
fn a_feed_gets_in_between_two_ticks_of_a_run_that_never_idles() {
    let (host, addr) = serving_with(None);
    let driver = connect(addr);
    driver.put_graph("doorbell", &graph_doorbell()).unwrap();
    let auto = StartConfig {
        auto_step: true,
        ..StartConfig::default()
    };
    let run = driver.start("doorbell", auto).unwrap();

    // Tick 1 is held in its step, with the run's lock. A feed from another client waits for it.
    DOORBELL.wait_for(1);
    let feeder = std::thread::spawn(move || connect(addr).feed(run, "in", u32_value(21)));
    while host.requests_waiting(run) != Some(1) {
        std::thread::yield_now();
    }

    // Tick 1 ends. The feed goes before tick 2 starts: by the time tick 2 is in its step, no
    // request is waiting, and the feed is answered.
    DOORBELL.let_through(1);
    DOORBELL.wait_for(2);
    assert_eq!(
        host.requests_waiting(run),
        Some(0),
        "the feed waited past a tick"
    );
    DOORBELL.let_through(u32::MAX);
    let fed = feeder.join().unwrap().expect("the feed is taken");
    assert!(!fed.dropped);

    // And it reached its node: tick 2 doubled it.
    let deadline = Instant::now() + Duration::from_secs(5);
    while driver.peek(run, "out").unwrap() != Some(u32_value(42)) {
        assert!(Instant::now() < deadline, "the fed value never came out");
        std::thread::yield_now();
    }
    driver.stop(run, StopMode::Immediate).unwrap();
}

fn auto() -> StartConfig {
    StartConfig {
        auto_step: true,
        ..StartConfig::default()
    }
}

/// The output event a watch's wait found, or a panic naming what it found instead.
fn output(woken: WatchPoll) -> OutputEvent {
    match woken {
        WatchPoll::Event(Event {
            body: EventBody::Output(output),
            ..
        }) => output,
        other => panic!("the wait found {other:?}, not an output"),
    }
}

#[test]
fn a_fed_self_stepping_run_wakes_a_taker_waiting_on_its_next_output_at_once() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    client.put_graph("double", &graph("t.double")).unwrap();
    let run = client.start("double", auto()).unwrap();
    let watch = client
        .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
        .unwrap();

    // Nothing fed, nothing comes: the wait ends at its bound, and the watch stays open.
    assert_eq!(
        watch.next_event_timeout(Duration::from_millis(20)),
        WatchPoll::Timeout
    );

    // A taker waits with a bound far longer than the run takes. The feed wakes it with the value,
    // long before the bound: it is woken when the value comes, not when its wait runs out.
    let bound = Duration::from_secs(60);
    let taker = std::thread::spawn(move || {
        let woken = watch.next_event_timeout(bound);
        (woken, Instant::now(), watch)
    });
    let fed = Instant::now();
    client.feed(run, "in", u32_value(21)).unwrap();
    let (woken, at, watch) = taker.join().unwrap();
    let first = output(woken);
    assert_eq!(
        (first.run, first.port.as_str(), first.value),
        (run, "out", Ok(u32_value(42)))
    );
    assert!(
        at.duration_since(fed) < bound / 10,
        "the taker was woken {:?} after the feed",
        at.duration_since(fed)
    );

    // Every value comes, in order, and a peek reads the newest after its event.
    for n in [1, 2, 3] {
        client.feed(run, "in", u32_value(n)).unwrap();
        let next = output(watch.next_event_timeout(bound));
        assert_eq!(next.value, Ok(u32_value(n * 2)));
        assert!(next.tick > first.tick);
    }
    assert_eq!(client.peek(run, "out").unwrap(), Some(u32_value(6)));
    client.stop(run, StopMode::Immediate).unwrap();
}

#[test]
fn an_output_its_codec_reads_nothing_of_wakes_the_taker_with_the_words_of_why() {
    let (_host, addr) = serving_with(None);
    let client = connect(addr);
    client
        .put_graph("mislabeled", &graph_typed("t.mislabeled", "string"))
        .unwrap();
    let run = client.start("mislabeled", auto()).unwrap();
    let watch = client
        .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
        .unwrap();
    let text = TypedValue::new(
        WireType::Scalar(Scalar::String),
        WireValue::String("seven".to_owned()),
    );
    client.feed(run, "in", text).unwrap();
    let woken = output(watch.next_event_timeout(Duration::from_secs(60)));
    assert_eq!(
        woken.value,
        Err(
            "the value in `out` is not held as a `string`: its codec read nothing of it".to_owned()
        )
    );
    client.stop(run, StopMode::Immediate).unwrap();
}

#[test]
fn auto_step_encodes_outputs_lazily_and_once_when_watched() {
    let reads = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&reads);
    let mut codecs = WireCodecs::scalars();
    codecs.insert(
        &Scalar::U32.key(),
        WireCodec::inline(
            WireType::Scalar(Scalar::U32),
            move |bytes| {
                count.fetch_add(1, Ordering::SeqCst);
                let arr: [u8; 4] = bytes.try_into().ok()?;
                Some(WireValue::U32(u32::from_le_bytes(arr)))
            },
            |value| match value {
                WireValue::U32(n) => InlineBytes::from_slice(&n.to_le_bytes()),
                _ => None,
            },
        ),
    );
    let host = ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(FakeLoader))
        .codecs(codecs)
        .options(ListenOptions::default())
        .build();
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    let client = connect(addr);
    client.put_graph("double", &graph("t.double")).unwrap();
    let run = client
        .start(
            "double",
            StartConfig {
                fifo_capacity: 32,
                telemetry: TelemetryLevel::Detailed,
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    // Unwatched ticks hold only the latest raw value and invoke no wire codec.
    for n in 1..=10u32 {
        client.feed(run, "in", u32_value(n)).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while telemetry(&client, run).step_calls < 10 {
        assert!(
            Instant::now() < deadline,
            "auto_step never finished 10 ticks"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    // The first peek encodes once; a second peek of the same output reuses the cached encoding.
    assert_eq!(client.peek(run, "out").unwrap(), Some(u32_value(20)));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(client.peek(run, "out").unwrap(), Some(u32_value(20)));
    assert_eq!(reads.load(Ordering::SeqCst), 1);

    // An OUTPUT watch encodes each produced output once and shares that encoding with peek.
    let watch = client
        .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
        .unwrap();
    client.feed(run, "in", u32_value(50)).unwrap();
    let woken = output(watch.next_event_timeout(Duration::from_secs(10)));
    assert_eq!(woken.value, Ok(u32_value(100)));
    assert_eq!(client.peek(run, "out").unwrap(), Some(u32_value(100)));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    client.stop(run, StopMode::Immediate).unwrap();
}
