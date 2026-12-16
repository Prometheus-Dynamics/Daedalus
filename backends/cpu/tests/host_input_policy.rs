//! End-to-end `CpuBackend` (`#[node]`, merged and unmerged) + `Domain` regression tests for host
//! input policies:
//! - B11: `HostInputPolicy::Held` / `Shared` is honoured for single-consumer slots.
//! - B14: fan-out `HostInputPolicy::Consume` host inputs are treated as work (not held), so a
//!   `Domain` ticks once per value and goes idle afterwards.

use std::sync::Arc;

use daedalus_backend::Backend;
use daedalus_cpu::CpuBackend;
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, HostInputPolicy, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::domain::Domain;
use daedalus_host::{Dir, LoadOptions, LoadedHost};
use daedalus_macros::node;
use daedalus_made::encode;
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::Registry;

#[node(id = "hp.add_cal", inputs(x, cal), outputs(y))]
fn add_cal(x: u32, cal: u32) -> u32 {
    x + cal
}

#[node(id = "hp.tag_bytes", inputs(x, prefix), outputs(y))]
fn tag_bytes(x: u32, prefix: &[u8]) -> u32 {
    x + prefix.iter().map(|&b| u32::from(b)).sum::<u32>()
}

#[node(id = "hp.mul2", inputs(x), outputs(y))]
fn mul2(x: u32) -> u32 {
    x * 2
}

#[node(id = "hp.add10", inputs(x), outputs(y))]
fn add10(x: u32) -> u32 {
    x + 10
}

#[node(id = "hp.pass", inputs(x), outputs(y))]
fn pass(x: u32) -> u32 {
    x
}

fn registry() -> Registry {
    let mut reg = Registry::new();
    reg.register(&ADD_CAL_NODE).unwrap();
    reg.register(&TAG_BYTES_NODE).unwrap();
    reg.register(&MUL2_NODE).unwrap();
    reg.register(&ADD10_NODE).unwrap();
    reg.register(&PASS_NODE).unwrap();
    reg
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

fn bridge(ports: &[(&str, &str)], policies: &[(&str, HostInputPolicy)]) -> NodeDoc {
    let mut doc = NodeDoc::new("host");
    doc.kind = NodeKindDoc::HostBridge;
    for &(name, ty) in ports {
        doc.port_types.insert(name.to_string(), ty.to_string());
    }
    for &(name, policy) in policies {
        doc.host_inputs.insert(name.to_string(), policy);
    }
    doc
}

fn plan_cpu(graph: &GraphBody, merge: bool) -> Planned {
    let cpu = CpuBackend;
    let cfg = Config {
        merge,
        ..Config::default()
    };
    plan(graph, &registry(), &[&cpu], &cfg).unwrap()
}

fn load_variants(graph: &GraphBody) -> Vec<LoadedHost> {
    let reg = registry();
    let cpu = CpuBackend;
    let mut out = Vec::new();
    for merge in [true, false] {
        let planned = plan_cpu(graph, merge);
        let bytes = encode(&planned.made().unwrap()).unwrap();
        out.push(LoadedHost::load(planned, LoadOptions::default()).unwrap());
        out.push(
            LoadedHost::load_made(
                &bytes,
                &reg,
                &[&cpu as &dyn Backend],
                LoadOptions::default(),
            )
            .unwrap(),
        );
    }
    out
}

fn take_u32(host: &mut LoadedHost, port: &str) -> Option<u32> {
    host.host().take_copy::<u32>(port).unwrap()
}

fn is_held(host: &mut LoadedHost, port: &str) -> bool {
    host.host()
        .port_infos()
        .find(|info| info.name == port && info.dir == Dir::Input)
        .unwrap()
        .held
}

#[test]
fn b11_single_consumer_held_and_shared_inputs_persist_on_cpu_backend() {
    for policy in [HostInputPolicy::Held, HostInputPolicy::Shared] {
        let graph = GraphBody {
            nodes: vec![
                bridge(
                    &[("x", "u32"), ("cal", "u32"), ("y", "u32")],
                    &[("cal", policy)],
                ),
                NodeDoc::new("hp.add_cal"),
            ],
            edges: vec![
                edge(0, "x", 1, "x"),
                edge(0, "cal", 1, "cal"),
                edge(1, "y", 0, "y"),
            ],
            groups: Vec::new(),
        };
        for mut host in load_variants(&graph) {
            assert!(is_held(&mut host, "cal"));
            assert!(!is_held(&mut host, "x"));

            let fed = host.host().feed_typed("cal", Arc::new(40_u32)).unwrap();
            assert_eq!(fed.woke, 0, "context feed must wake nothing");

            for round in 1..=4_u32 {
                host.host().feed_typed("x", Arc::new(round)).unwrap();
                host.step().unwrap();
                assert_eq!(take_u32(&mut host, "y"), Some(40 + round), "round {round}");
            }
        }
    }
}

#[test]
fn b11_single_consumer_held_bytes_input_persists_across_ticks() {
    let graph = GraphBody {
        nodes: vec![
            bridge(
                &[("x", "u32"), ("prefix", "list<u8>"), ("y", "u32")],
                &[("prefix", HostInputPolicy::Held)],
            ),
            NodeDoc::new("hp.tag_bytes"),
        ],
        edges: vec![
            edge(0, "x", 1, "x"),
            edge(0, "prefix", 1, "prefix"),
            edge(1, "y", 0, "y"),
        ],
        groups: Vec::new(),
    };
    for mut host in load_variants(&graph) {
        assert!(is_held(&mut host, "prefix"));
        let bytes = Arc::new(vec![10_u8, 20, 30]);
        let fed = host.host().feed_typed("prefix", bytes).unwrap();
        assert_eq!(fed.woke, 0);

        for round in 1..=3_u32 {
            host.host().feed_typed("x", Arc::new(round)).unwrap();
            host.step().unwrap();
            assert_eq!(take_u32(&mut host, "y"), Some(60 + round));
        }
    }
}

#[test]
fn b14_fan_out_consumed_host_input_ticks_domain_once_per_value_on_cpu_backend() {
    let graph = GraphBody {
        nodes: vec![
            bridge(&[("x", "u32"), ("y", "u32"), ("z", "u32")], &[]),
            NodeDoc::new("hp.mul2"),
            NodeDoc::new("hp.add10"),
        ],
        edges: vec![
            edge(0, "x", 1, "x"),
            edge(0, "x", 2, "x"),
            edge(1, "y", 0, "y"),
            edge(2, "y", 0, "z"),
        ],
        groups: Vec::new(),
    };
    for host in load_variants(&graph) {
        let mut domain = Domain::new();
        domain.add("fan", host).unwrap();
        assert!(!is_held(domain.graph("fan").unwrap(), "x"));

        for round in 1..=3_u32 {
            domain.push_typed("fan", "x", Arc::new(round)).unwrap();
            let tick = domain.tick();
            assert_eq!((tick.ran, tick.idle, tick.failed), (1, 0, 0));
            let g = domain.graph("fan").unwrap();
            assert_eq!(take_u32(g, "y"), Some(round * 2));
            assert_eq!(take_u32(g, "z"), Some(round + 10));

            let idle = domain.tick();
            assert_eq!((idle.ran, idle.idle, idle.failed), (0, 1, 0));
        }
    }
}

#[test]
fn b11_and_b14_combined_linked_upstream_to_fan_out_and_held_input_in_domain() {
    let src_graph = GraphBody {
        nodes: vec![
            bridge(&[("in", "u32"), ("out", "u32")], &[]),
            NodeDoc::new("hp.pass"),
        ],
        edges: vec![edge(0, "in", 1, "x"), edge(1, "y", 0, "out")],
        groups: Vec::new(),
    };
    let fan_graph = GraphBody {
        nodes: vec![
            bridge(
                &[("x", "u32"), ("cal", "u32"), ("y", "u32"), ("z", "u32")],
                &[("cal", HostInputPolicy::Held)],
            ),
            NodeDoc::new("hp.add_cal"),
            NodeDoc::new("hp.mul2"),
        ],
        edges: vec![
            edge(0, "x", 1, "x"),
            edge(0, "cal", 1, "cal"),
            edge(0, "x", 2, "x"),
            edge(1, "y", 0, "y"),
            edge(2, "y", 0, "z"),
        ],
        groups: Vec::new(),
    };

    for merge in [true, false] {
        let mut domain = Domain::new();
        domain
            .add(
                "src",
                LoadedHost::load(plan_cpu(&src_graph, merge), LoadOptions::default()).unwrap(),
            )
            .unwrap();
        domain
            .add(
                "fan",
                LoadedHost::load(plan_cpu(&fan_graph, merge), LoadOptions::default()).unwrap(),
            )
            .unwrap();
        domain.link("src", "out", "fan", "x").unwrap();

        let fan = domain.graph("fan").unwrap();
        assert!(is_held(fan, "cal"));
        assert!(!is_held(fan, "x"));

        // Feeding only the held context input must not tick either graph.
        domain.push_typed("fan", "cal", Arc::new(100_u32)).unwrap();
        let tick = domain.tick();
        assert_eq!((tick.ran, tick.idle, tick.failed), (0, 2, 0));

        // Each upstream push drives both graphs once, reading both fan-out branches and held `cal`.
        for round in 1..=3_u32 {
            domain.push_typed("src", "in", Arc::new(round)).unwrap();
            let tick = domain.tick();
            assert_eq!((tick.ran, tick.idle, tick.failed), (2, 0, 0));
            let fan = domain.graph("fan").unwrap();
            assert_eq!(take_u32(fan, "y"), Some(100 + round));
            assert_eq!(take_u32(fan, "z"), Some(round * 2));

            let idle = domain.tick();
            assert_eq!((idle.ran, idle.idle, idle.failed), (0, 2, 0));
        }
    }
}
