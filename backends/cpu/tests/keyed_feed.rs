//! A host feeds a value of a type with no `Typed` impl (one from a crate that doesn't depend on
//! Daedalus, which the orphan rule keeps from a key anywhere else) under a key it names: the
//! port's, or the value is refused and nothing is stored. A node reads it as the port declares.

use std::sync::Arc;

use daedalus_cpu::CpuBackend;
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{HostError, LoadOptions, LoadedHost};
use daedalus_macros::node;
use daedalus_planner::{Config, plan};
use daedalus_registry::{NodeRecord, Registry};
use daedalus_types::{SpaceIndex, TypeIndex};
use daedalus_value::{Owner, Value};

/// What a vision crate would make: no key of its own.
struct Contours {
    count: i64,
}

/// Another of that crate's types.
struct KeyPoints;

const KEY: &str = "kf.contours";

#[node(
    id = "kf.count",
    inputs(port(name = "contours", type_key = "kf.contours")),
    outputs(n)
)]
fn count(contours: &Contours) -> i64 {
    contours.count
}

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

/// `host.x` (of the key) through `kf.count` to `host.out`.
fn load() -> LoadedHost {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), KEY.to_string());
    bridge
        .port_types
        .insert("out".to_string(), "i64".to_string());
    let graph = GraphBody {
        nodes: vec![bridge, NodeDoc::new("kf.count")],
        edges: vec![edge(0, "x", 1, "contours"), edge(1, "n", 0, "out")],
        groups: Vec::new(),
    };
    let mut registry = Registry::new();
    let nodes: [&NodeRecord; 1] = [&COUNT_NODE];
    registry.register_all(&nodes).expect("the node registers");
    let planned = plan(&graph, &registry, &[&CpuBackend], &Config::default()).expect("it plans");
    LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads")
}

#[test]
fn a_value_with_no_typed_impl_is_fed_under_its_named_key_and_read_by_a_node() {
    let mut host = load();
    // The way there was: a typed value as a `Value` is refused, whatever index the port's type
    // has, since a typed payload needs its concrete type to be stored.
    let untyped = (0..32).filter(|at| {
        let value = Value {
            ty: TypeIndex(*at),
            space: SpaceIndex(0),
            owner: Owner::Typed(Arc::new(Contours { count: 1 })),
        };
        matches!(host.host().feed("x", value), Err(HostError::Untyped { .. }))
    });
    assert_eq!(
        untyped.count(),
        1,
        "the port's own type, refused as untyped"
    );
    host.step().expect("a tick");
    assert_eq!(host.host().take_copy::<i64>("out").expect("a take"), None);

    for count in [3, 7] {
        let contours = Arc::new(Contours { count });
        host.host()
            .feed_typed_as("x", KEY, Arc::clone(&contours))
            .expect("stored under the port's key");
        host.step().expect("a tick");
        assert_eq!(
            host.host().take_copy::<i64>("out").expect("a take"),
            Some(count),
            "the node read it"
        );
        assert_eq!(Arc::strong_count(&contours), 1, "and let it go");
    }
}

#[test]
fn a_key_that_is_not_the_ports_is_refused_and_nothing_is_stored() {
    let mut host = load();
    let contours = Arc::new(Contours { count: 3 });
    let refused = host
        .host()
        .feed_typed_as("x", "kf.keypoints", Arc::clone(&contours))
        .expect_err("another key");
    let words = refused.to_string();
    assert!(
        matches!(refused, HostError::FedType { .. })
            && words.contains("kf.contours")
            && words.contains("kf.keypoints"),
        "{words}"
    );
    assert_eq!(Arc::strong_count(&contours), 1, "nothing kept");
    let report = host.step().expect("a tick");
    assert_eq!(report.faults, 0);
    assert_eq!(host.host().take_copy::<i64>("out").expect("a take"), None);
}

#[test]
fn a_value_of_another_type_under_the_ports_key_is_never_read_as_the_port_type() {
    let mut host = load();
    // Nothing records which Rust type a key stands for, so the caller vouches for it. A node
    // checks the type it takes out, so the wrong one fails its step: it is never misread.
    let wrong = Arc::new(KeyPoints);
    host.host()
        .feed_typed_as("x", KEY, Arc::clone(&wrong))
        .expect("the key is the port's");
    let report = host.step().expect("a tick");
    assert_eq!(report.faults, 1, "the reading node's step fails");
    assert_eq!(host.host().take_copy::<i64>("out").expect("a take"), None);
    drop(host);
    assert_eq!(Arc::strong_count(&wrong), 1, "let go");
}
