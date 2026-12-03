//! End-to-end `CpuBackend` regression tests for `#[node(..., conversion(...))]` on
//! `CopyRule::Refused` types:
//! - A same-backend CPU conversion that borrows a refused input by `&T` (`Access::Read`) to derive
//!   a distinct refused output type is allowed, spliced once across multiple readers, and runs.
//! - A wire/bytes codec conversion encoding a refused input to `Vec<u8>` (`bytes`) is still
//!   refused with `CopyKind::Decode`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use daedalus_cpu::CpuBackend;
use daedalus_derive::Type;
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_macros::node;
use daedalus_planner::copy::{CopyError, CopyKind};
use daedalus_planner::{Config, PlanError, plan};
use daedalus_registry::Registry;

#[derive(Clone, Debug, Type)]
#[type_key("conv:frame")]
#[type_rules(copy = "refused")]
struct RefusedFrame {
    id: u32,
}

#[derive(Clone, Debug, Type)]
#[type_key("conv:pyramid")]
#[type_rules(copy = "refused")]
struct RefusedPyramid {
    base_id: u32,
    levels: u32,
}

#[derive(Default)]
struct BuilderState {
    built: u32,
}

static BUILD_CALLS: AtomicU32 = AtomicU32::new(0);

#[node(id = "conv.make_frame", inputs(id), outputs(frame))]
fn make_frame(id: u32) -> RefusedFrame {
    RefusedFrame { id }
}

#[node(
    id = "conv.pyramid.build",
    inputs(frame),
    outputs(pyramid),
    conversion(cost = 10),
    state(BuilderState),
    metrics(build_ns = "ns")
)]
fn pyramid_build(frame: &RefusedFrame, state: &mut BuilderState) -> RefusedPyramid {
    state.built += 1;
    BUILD_CALLS.fetch_add(1, Ordering::Relaxed);
    RefusedPyramid {
        base_id: frame.id,
        levels: 4,
    }
}

#[node(
    id = "conv.encode_frame",
    inputs(frame),
    outputs(bytes),
    conversion(cost = 10)
)]
fn encode_frame(frame: &RefusedFrame) -> Vec<u8> {
    frame.id.to_le_bytes().to_vec()
}

#[node(id = "conv.read_a", inputs(pyramid), outputs(out))]
fn read_a(pyramid: &RefusedPyramid) -> u32 {
    pyramid.base_id * 10 + pyramid.levels
}

#[node(id = "conv.read_b", inputs(pyramid), outputs(out))]
fn read_b(pyramid: &RefusedPyramid) -> u32 {
    pyramid.base_id * 100 + pyramid.levels
}

#[node(id = "conv.read_bytes", inputs(bytes), outputs(out))]
fn read_bytes(bytes: &[u8]) -> u32 {
    bytes.len() as u32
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

#[test]
fn same_backend_borrowing_conversion_with_refused_in_and_out_runs_once_per_tick() {
    let mut reg = Registry::new();
    reg.register(&MAKE_FRAME_NODE).unwrap();
    reg.register(&PYRAMID_BUILD_NODE).unwrap();
    reg.register(&READ_A_NODE).unwrap();
    reg.register(&READ_B_NODE).unwrap();

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["id", "a", "b"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let graph = GraphBody {
        nodes: vec![
            bridge,
            NodeDoc::new("conv.make_frame"),
            NodeDoc::new("conv.read_a"),
            NodeDoc::new("conv.read_b"),
        ],
        edges: vec![
            edge(0, "id", 1, "id"),
            edge(1, "frame", 2, "pyramid"),
            edge(1, "frame", 3, "pyramid"),
            edge(2, "out", 0, "a"),
            edge(3, "out", 0, "b"),
        ],
        groups: Vec::new(),
    };

    for merge in [true, false] {
        let cfg = Config {
            merge,
            ..Config::default()
        };
        let planned = plan(&graph, &reg, &[&CpuBackend], &cfg).expect("borrowing conversion plans");
        let conv_count = planned
            .graph
            .nodes
            .iter()
            .filter(|n| n.doc.id == "conv.pyramid.build")
            .count();
        assert_eq!(conv_count, 1, "pyramid.build spliced once for two readers");

        let mut host = LoadedHost::load(planned, LoadOptions::default()).unwrap();
        let before = BUILD_CALLS.load(Ordering::Relaxed);
        host.host().feed_typed("id", Arc::new(7_u32)).unwrap();
        let report = host.step().unwrap();
        assert_eq!(report.faults, 0);
        assert_eq!(host.host().take_copy::<u32>("a").unwrap(), Some(74));
        assert_eq!(host.host().take_copy::<u32>("b").unwrap(), Some(704));
        assert_eq!(
            BUILD_CALLS.load(Ordering::Relaxed) - before,
            1,
            "pyramid.build ran exactly once for both readers (merge={merge})"
        );
    }
}

#[test]
fn bytes_codec_conversion_on_cpu_backend_is_still_refused() {
    let mut reg = Registry::new();
    reg.register(&MAKE_FRAME_NODE).unwrap();
    reg.register(&ENCODE_FRAME_NODE).unwrap();
    reg.register(&READ_BYTES_NODE).unwrap();

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["id", "out"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let graph = GraphBody {
        nodes: vec![
            bridge,
            NodeDoc::new("conv.make_frame"),
            NodeDoc::new("conv.read_bytes"),
        ],
        edges: vec![
            edge(0, "id", 1, "id"),
            edge(1, "frame", 2, "bytes"),
            edge(2, "out", 0, "out"),
        ],
        groups: Vec::new(),
    };

    let err = plan(&graph, &reg, &[&CpuBackend], &Config::default())
        .expect_err("bytes codec conversion of a refused type must still be refused");
    assert!(matches!(
        err,
        PlanError::Copy(ref c) if matches!(**c, CopyError::CopyRefused { copy: CopyKind::Decode, .. })
    ));
}
