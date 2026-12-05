//! Nodes linked into a service host, run by the CPU backend, crossing the service wire: a node's
//! output reaches a client however the backend holds it (as it is, or in a cell it refills, which
//! is how it hands a value to its one taker), and a structured value a client feeds reaches a
//! node's typed parameter decoded. Nothing on a codec's boundary turns into nothing without a word.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use daedalus_client::protocol::{ErrorCode, StartConfig, StopMode, TypedValue};
use daedalus_client::{Client, ClientError, Endpoint, Options, WireType, WireValue};
use daedalus_cpu::CpuBackend;
use daedalus_derive::{Type, WireForm};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::listen::ServiceHost;
use daedalus_macros::node;
use daedalus_registry::Registry;
use daedalus_types::Scalar;

const VIEWS: &str = "t.view_ids";

/// A struct with a list, keyed, with its wire form: a `u32` count, then each id as an `i64`.
#[derive(Clone, Debug, PartialEq, Type, WireForm)]
#[type_key("t.view_ids")]
struct ViewIds {
    views: Vec<i64>,
}

#[node(id = "t.say", inputs(n), outputs(text))]
fn say(n: i64) -> String {
    format!("seen {n}")
}

#[node(id = "t.views", inputs(n), outputs(views))]
fn views_of(n: i64) -> ViewIds {
    ViewIds {
        views: vec![n, n + 1],
    }
}

/// How many views it was given, or `-1` for none: a value that arrived as nothing shows.
#[node(id = "t.count_views", inputs(drop_views), outputs(count))]
fn count_views(drop_views: Option<ViewIds>) -> i64 {
    drop_views.map_or(-1, |given| {
        given.views.iter().sum::<i64>() * 100 + given.views.len() as i64
    })
}

fn int() -> String {
    Scalar::Int.key().as_str().to_string()
}

/// `host.in -> node -> host.out`, the host's ports of `input` and `output`.
fn graph(node: &str, (input, from): (&str, String), (output, to): (&str, String)) -> String {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("in".to_string(), from);
    bridge.port_types.insert("out".to_string(), to);
    let edge = |from: u32, from_port: &str, to: u32, to_port: &str| EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    };
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new(node)],
        edges: vec![edge(0, "in", 1, input), edge(1, output, 0, "out")],
        groups: Vec::new(),
    };
    GraphDoc::new(body).to_json().unwrap()
}

/// A host as an application that links its nodes builds it: the CPU backend and the scalar codecs.
fn serving() -> (Arc<ServiceHost>, Client) {
    let mut registry = Registry::new();
    registry
        .register_all(&[&SAY_NODE, &VIEWS_OF_NODE, &COUNT_VIEWS_NODE])
        .expect("the linked nodes register");
    let host = ServiceHost::builder(registry)
        .backend(Arc::new(CpuBackend))
        .build();
    let (_listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (host, client)
}

fn auto() -> StartConfig {
    StartConfig {
        auto_step: true,
        ..StartConfig::default()
    }
}

fn number(n: i64) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::Int), WireValue::I64(n))
}

fn structure() -> WireType {
    WireType::Struct(vec![(
        "views".to_string(),
        WireType::List(Box::new(WireType::Scalar(Scalar::Int))),
    )])
}

fn view_ids(ids: &[i64]) -> TypedValue {
    TypedValue::new(
        structure(),
        WireValue::Struct(vec![WireValue::List(
            ids.iter().map(|&id| WireValue::I64(id)).collect(),
        )]),
    )
}

/// Peeks `port` until it holds `want`.
fn peeked(client: &Client, run: u64, port: &str, want: &TypedValue) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let seen = client.peek(run, port).expect("a peek is answered");
        if seen.as_ref() == Some(want) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "peek gave {seen:?}, not {want:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_linked_nodes_text_reaches_a_peek_of_an_auto_stepped_run() {
    let (host, client) = serving();
    let text = Scalar::String.key().as_str().to_string();
    client
        .put_graph("say", &graph("t.say", ("n", int()), ("text", text)))
        .unwrap();
    let run = client.start("say", auto()).unwrap();
    for n in [7, 8] {
        client.feed(run, "in", number(n)).unwrap();
        let want = TypedValue::new(
            WireType::Scalar(Scalar::String),
            WireValue::String(format!("seen {n}")),
        );
        peeked(&client, run, "out", &want);
        // A peek leaves the value for the next peek.
        assert_eq!(client.peek(run, "out").unwrap(), Some(want));
    }
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}

#[test]
fn a_linked_nodes_struct_reaches_a_peek_and_a_take_as_its_structure() {
    let (host, client) = serving();
    let graph = graph("t.views", ("n", int()), ("views", VIEWS.to_string()));
    client.put_graph("views", &graph).unwrap();
    let run = client.start("views", auto()).unwrap();
    client.feed(run, "in", number(3)).unwrap();
    peeked(&client, run, "out", &view_ids(&[3, 4]));
    client.stop(run, StopMode::Immediate).unwrap();

    // Stepped by hand, a take reads it too.
    let run = client.start("views", StartConfig::default()).unwrap();
    client.feed(run, "in", number(-9)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(client.take(run, "out").unwrap(), Some(view_ids(&[-9, -8])));
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}

#[test]
fn a_struct_a_client_feeds_reaches_a_linked_nodes_typed_parameter_decoded() {
    let (host, client) = serving();
    let graph = graph(
        "t.count_views",
        ("drop_views", VIEWS.to_string()),
        ("count", int()),
    );
    client.put_graph("count", &graph).unwrap();
    let run = client.start("count", StartConfig::default()).unwrap();
    for (ids, want) in [(&[][..], 0), (&[3, 7][..], 1002), (&[1, 2, 3][..], 603)] {
        client.feed(run, "in", view_ids(ids)).unwrap();
        let summary = client.step(run, 1).unwrap();
        assert_eq!((summary.step_calls, summary.faults), (1, 0), "{ids:?}");
        assert_eq!(
            client.take(run, "out").unwrap(),
            Some(number(want)),
            "{ids:?}"
        );
    }

    // A value of another structure is refused naming the port and the key, and nothing runs.
    let narrow = TypedValue::new(
        WireType::List(Box::new(WireType::Scalar(Scalar::Int))),
        WireValue::List(vec![WireValue::I64(3)]),
    );
    match client.feed(run, "in", narrow) {
        Err(ClientError::Service(error)) => {
            assert_eq!(error.code, ErrorCode::ValueType);
            assert!(
                error.message.contains("port `in` carries `t.view_ids`"),
                "{}",
                error.message
            );
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(client.step(run, 1).unwrap().step_calls, 0);
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}
