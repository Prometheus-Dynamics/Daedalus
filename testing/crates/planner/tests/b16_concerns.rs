//! The explanation's `concerns`: a value that goes out of a memory space and comes back to it
//! through planner transfers, and a value a worker or plugin boundary copies in by a decode.

use std::borrow::Cow;

use daedalus_abi::Step;
use daedalus_backend::{
    Backend, CompileCx, Compiled, Decode, MemorySpace, NodeRef, Offer, Refusal, Region, SpaceKind,
    StepUnit, Transfer, TransferCost, UnitInfo,
};
use daedalus_graph::{EdgeDoc, GraphBody, NodeDoc, NodeKindDoc};
use daedalus_planner::explain::{ConcernRule, Explain, explain_plan, explain_served_plan, json};
use daedalus_planner::{Config, plan};
use daedalus_planner_tests::{decl, edge, node, u32_ty};
use daedalus_registry::Registry;

use super::c21_host_policy::{Sum, Test};

/// A backend with its own memory space. `moves` gives it the copies between it and the host
/// space `t.host`, as a device has. `wire` makes each input it reads a decode, as a worker or a
/// plugin's copy of a value does. `share` adds a handoff from the host space: a handle crossing.
struct Fake {
    id: &'static str,
    space: &'static str,
    kind: SpaceKind,
    moves: bool,
    wire: bool,
    share: bool,
}

fn copy(_: &CompileCx<'_>) -> Result<Step, Refusal> {
    Ok(Step::boxed(Sum))
}

impl Backend for Fake {
    fn id(&self) -> &str {
        self.id
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: self.space.into(),
            kind: self.kind,
            readable: true,
        }]
    }

    fn transfers(&self) -> Vec<Transfer> {
        let mut table = Vec::new();
        if self.share {
            table.push(Transfer {
                id: "share",
                key: None,
                from: "t.host".into(),
                to: self.space.into(),
                cost: TransferCost::Handoff,
                make: copy,
            });
        }
        if self.moves {
            table.push(Transfer {
                id: "h2d",
                key: None,
                from: "t.host".into(),
                to: self.space.into(),
                cost: TransferCost::Copy,
                make: copy,
            });
            table.push(Transfer {
                id: "d2h",
                key: None,
                from: self.space.into(),
                to: "t.host".into(),
                cost: TransferCost::Copy,
                make: copy,
            });
        }
        table
    }

    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        offer
            .nodes
            .iter()
            .map(|n| NodeRef {
                node: n.node,
                body: n.body,
            })
            .collect()
    }

    fn compile(&self, region: &Region<'_>, _: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let units = region
            .nodes
            .iter()
            .map(|&node| StepUnit {
                step: Step::boxed(Sum),
                info: UnitInfo {
                    covers: vec![node],
                    reads: region
                        .inputs
                        .iter()
                        .filter(|port| port.node == node)
                        .copied()
                        .collect(),
                    writes: region
                        .outputs
                        .iter()
                        .filter(|port| port.node == node)
                        .copied()
                        .collect(),
                    decodes: region
                        .inputs
                        .iter()
                        .filter(|port| self.wire && port.node == node)
                        .map(|port| Decode {
                            input: *port,
                            ty: Cow::Borrowed("u32"),
                            reason: Cow::Borrowed("decoded from its wire form"),
                        })
                        .collect(),
                    ..Default::default()
                },
                patch: None,
            })
            .collect();
        Ok(Compiled::Steps(units))
    }
}

fn gpu() -> Fake {
    Fake {
        id: "g",
        space: "g.dev",
        kind: SpaceKind::Device,
        moves: true,
        wire: false,
        share: false,
    }
}

/// A worker in the host's space, whose inputs are decodes and which has no handle to share.
fn worker() -> Fake {
    Fake {
        id: "w",
        space: "t.host",
        kind: SpaceKind::Host,
        moves: false,
        wire: true,
        share: false,
    }
}

/// A worker with its own space, which takes a handle of the host's values: the crossing it could
/// have used.
fn shared_worker() -> Fake {
    Fake {
        id: "w",
        space: "w.host",
        kind: SpaceKind::Host,
        moves: false,
        wire: true,
        share: true,
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    for (id, body) in [
        ("t.up", "t"),
        ("t.down", "t"),
        ("g.mid", "g"),
        ("w.take", "w"),
    ] {
        decl(id)
            .input("in", u32_ty())
            .output("out", u32_ty())
            .body(body)
            .add(&mut registry);
    }
    // A source only the device runs, and a sink only the device runs.
    decl("g.src")
        .output("out", u32_ty())
        .body("g")
        .add(&mut registry);
    decl("g.sink")
        .input("in", u32_ty())
        .body("g")
        .add(&mut registry);
    // A node the device or the host can run, with a second input from the device's source.
    decl("both.mid")
        .input("in", u32_ty())
        .input("in2", u32_ty())
        .output("out", u32_ty())
        .body("g")
        .body("t")
        .add(&mut registry);
    // A node only a worker in another process runs, and one it or this process can run.
    decl("process.take")
        .input("in", u32_ty())
        .output("out", u32_ty())
        .body("process")
        .add(&mut registry);
    decl("both.worker")
        .input("in", u32_ty())
        .output("out", u32_ty())
        .body("process")
        .body("t")
        .add(&mut registry);
    registry
}

/// A worker in another process, `process`: its own space, `p.dev`, that values reach by its moves
/// from this process's space, as a worker's wire does. With `wire`, its inputs are decodes too.
fn process_worker(wire: bool) -> Fake {
    Fake {
        id: "process",
        space: "p.dev",
        kind: SpaceKind::Device,
        moves: true,
        wire,
        share: false,
    }
}

/// The host's `frame` in, and its `y` out.
fn host() -> NodeDoc {
    let mut host = node("host");
    host.kind = NodeKindDoc::HostBridge;
    for port in ["frame", "y"] {
        host.port_types.insert(port.to_string(), "u32".to_string());
    }
    host
}

fn explained(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> Explain {
    explained_with(nodes, edges, &worker(), &Config::default())
}

fn explained_with(
    nodes: Vec<NodeDoc>,
    edges: Vec<EdgeDoc>,
    worker: &Fake,
    config: &Config,
) -> Explain {
    explain_plan(&planned_with(nodes, edges, worker, config))
}

fn planned_with(
    nodes: Vec<NodeDoc>,
    edges: Vec<EdgeDoc>,
    worker: &Fake,
    config: &Config,
) -> daedalus_planner::Planned {
    let graph = GraphBody {
        nodes,
        edges,
        groups: Vec::new(),
    };
    let gpu = gpu();
    let backends: [&dyn Backend; 3] = [&Test, &gpu, worker];
    plan(&graph, &registry(), &backends, config).unwrap()
}

/// host -> t.up -> g.mid -> t.down -> host: the value goes to the device and comes back.
fn round_trip() -> Explain {
    explained(
        vec![host(), node("t.up"), node("g.mid"), node("t.down")],
        vec![
            edge(0, "frame", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "in"),
            edge(3, "out", 0, "y"),
        ],
    )
}

#[test]
fn a_round_trip_between_spaces_is_reported_with_its_nodes_and_spaces() {
    let explain = round_trip();
    assert_eq!(explain.concerns.len(), 1, "{:?}", explain.concerns);
    let concern = &explain.concerns[0];
    assert_eq!(concern.rule, ConcernRule::RoundTrip);
    let nodes: Vec<(u32, &str)> = concern
        .nodes
        .iter()
        .map(|n| (n.node, n.id.as_str()))
        .collect();
    assert_eq!(nodes, [(1, "t.up"), (2, "g.mid"), (3, "t.down")]);
    assert_eq!(concern.spaces, ["t.host", "g.dev", "t.host"]);
    assert_eq!(concern.edges.len(), 2);
    assert_eq!(
        (concern.edges[0].from_node, concern.edges[0].to_node),
        (1, 2)
    );
    assert_eq!(
        (concern.edges[1].from_node, concern.edges[1].to_node),
        (2, 3)
    );
    assert_eq!(concern.type_key, None);
    assert_eq!(concern.avoidable, None, "g.mid has no candidate in t.host");
}

#[test]
fn a_round_trip_through_a_node_the_planner_could_have_run_where_the_value_was_is_avoidable() {
    // `both.mid` costs the same crossings on the device as on the host. The device is ranked
    // first, so the planner places it there, though the host could have run it.
    let config = Config {
        priority: vec!["g".to_string()],
        ..Config::default()
    };
    let explain = explained_with(
        vec![
            host(),
            node("t.up"),
            node("both.mid"),
            node("g.src"),
            node("g.sink"),
            node("t.down"),
        ],
        vec![
            edge(0, "frame", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(3, "out", 2, "in2"),
            edge(2, "out", 4, "in"),
            edge(2, "out", 5, "in"),
            edge(5, "out", 0, "y"),
        ],
        &worker(),
        &config,
    );
    assert_eq!(explain.nodes[2].backend.as_deref(), Some("g"));
    let trips: Vec<_> = explain
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::RoundTrip)
        .collect();
    assert_eq!(trips.len(), 1, "{:?}", explain.concerns);
    assert_eq!(trips[0].spaces, ["t.host", "g.dev", "t.host"]);
    assert_eq!(trips[0].avoidable, Some(true));
}

#[test]
fn a_one_way_transfer_is_not_a_round_trip() {
    // Ending on the device.
    let to_device = explained(
        vec![host(), node("t.up"), node("g.mid")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 2, "in")],
    );
    assert!(to_device.concerns.is_empty(), "{:?}", to_device.concerns);
    // Ending at a host port: the value leaves the plan there, and is not read back by a node.
    let to_host = explained(
        vec![host(), node("t.up"), node("g.mid")],
        vec![
            edge(0, "frame", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 0, "y"),
        ],
    );
    assert!(to_host.concerns.is_empty(), "{:?}", to_host.concerns);
}

#[test]
fn a_boundary_decode_is_reported_as_a_copy_with_its_type() {
    let explain = explained(
        vec![host(), node("w.take")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
    );
    let copies: Vec<_> = explain
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::BoundaryCopy)
        .collect();
    assert_eq!(copies.len(), 1, "{:?}", explain.concerns);
    let copy = copies[0];
    assert_eq!(copy.type_key.as_deref(), Some("u32"));
    assert_eq!(copy.nodes.iter().map(|n| n.node).collect::<Vec<_>>(), [1]);
    assert_eq!(copy.edges.len(), 1);
    assert_eq!(copy.avoidable, None, "no handle crossing is known for u32");
}

#[test]
fn a_copy_the_planner_could_have_taken_by_handle_is_avoidable() {
    let explain = explained_with(
        vec![host(), node("w.take")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
        &shared_worker(),
        &Config::default(),
    );
    let copy = explain
        .concerns
        .iter()
        .find(|c| c.rule == ConcernRule::BoundaryCopy)
        .unwrap_or_else(|| panic!("{:?}", explain.concerns));
    assert_eq!(copy.avoidable, Some(true));
}

#[test]
fn a_clean_plan_reports_no_concerns_and_no_key_in_its_json() {
    let explain = explained(
        vec![host(), node("t.up")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
    );
    assert!(explain.concerns.is_empty());
    let text = json::to_json(&explain).unwrap();
    assert!(!text.contains("concerns"), "an empty list is left out");
}

#[test]
fn concerns_survive_the_json_form() {
    let explain = round_trip();
    let text = json::to_json(&explain).unwrap();
    assert!(text.contains("\"round_trip\""), "{text}");
    assert_eq!(json::from_json(&text).unwrap(), explain);
}

#[test]
fn a_value_carried_to_a_worker_in_another_process_is_a_boundary_copy() {
    // host -> process.take -> host: the value goes into a worker and comes back out of it. The
    // worker reads no decode here, so the carriage is the only concern each way.
    let explain = explained_with(
        vec![host(), node("process.take")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
        &process_worker(false),
        &Config::default(),
    );
    assert_eq!(explain.nodes[1].backend.as_deref(), Some("process"));
    let copies: Vec<_> = explain
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::BoundaryCopy)
        .collect();
    assert_eq!(copies.len(), 2, "{:?}", explain.concerns);
    let into = copies
        .iter()
        .find(|c| c.nodes[0].node == 1)
        .unwrap_or_else(|| panic!("{:?}", explain.concerns));
    assert_eq!(into.nodes[0].id, "process.take");
    assert_eq!(into.type_key.as_deref(), Some("u32"));
    assert_eq!(into.edges.len(), 1);
    assert_eq!(
        (into.edges[0].from_node, into.edges[0].to_node),
        (0, 1),
        "the edge into the worker"
    );
    assert_eq!(
        into.why,
        "`process.take`.in is fed `u32` from this process, in a worker in another process: carried as its wire form"
    );
    assert_eq!(
        into.avoidable, None,
        "process.take has no candidate in this process"
    );
    let out = copies
        .iter()
        .find(|c| c.nodes[0].node == 0)
        .unwrap_or_else(|| panic!("{:?}", explain.concerns));
    assert_eq!(out.type_key.as_deref(), Some("u32"));
    assert_eq!(
        out.why,
        "`host`.y reads `u32` from a worker in another process: carried as its wire form"
    );
}

#[test]
fn the_same_graph_in_this_process_reports_no_carriage() {
    // host -> t.up -> host, with the worker there but unused: nothing is carried anywhere.
    let explain = explained_with(
        vec![host(), node("t.up")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
        &process_worker(false),
        &Config::default(),
    );
    assert_eq!(explain.nodes[1].backend.as_deref(), Some("t"));
    assert!(explain.concerns.is_empty(), "{:?}", explain.concerns);
}

#[test]
fn a_worker_carriage_is_avoidable_when_an_in_process_candidate_exists() {
    // `process.take` runs only in the worker, and `both.worker` after it runs in the worker too,
    // since its input is already there, though this process could run it: the carriage out of it
    // to the host is one this process could have avoided.
    let mut forced = node("both.worker");
    forced.backend = None;
    let explain = explained_with(
        vec![host(), node("process.take"), forced],
        vec![
            edge(0, "frame", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 0, "y"),
        ],
        &process_worker(false),
        &Config::default(),
    );
    assert_eq!(explain.nodes[2].backend.as_deref(), Some("process"));
    let out = explain
        .concerns
        .iter()
        .find(|c| c.rule == ConcernRule::BoundaryCopy && c.nodes[0].node == 0)
        .unwrap_or_else(|| panic!("{:?}", explain.concerns));
    assert_eq!(out.avoidable, Some(true));
}

#[test]
fn a_decoded_worker_input_is_one_copy_not_two() {
    // The worker's unit decodes what it reads, and the carriage into it is that same copy: the
    // decode names the input, and the carriage does not repeat it. The output taken back out of
    // the worker is a carriage of its own.
    let explain = explained_with(
        vec![host(), node("process.take")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
        &process_worker(true),
        &Config::default(),
    );
    let into: Vec<_> = explain
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::BoundaryCopy && c.nodes[0].node == 1)
        .collect();
    assert_eq!(into.len(), 1, "{:?}", explain.concerns);
    assert!(
        into[0].why.contains("decodes its input `in`"),
        "{}",
        into[0].why
    );
    assert_eq!(explain.concerns.len(), 2, "{:?}", explain.concerns);
}

#[test]
fn a_service_plan_names_each_host_port_value_as_a_copy_over_its_wire() {
    // host -> t.up -> host, planned for a service: the value is fed into the graph and taken out
    // of it over the service's wire, and each copy is a concern. The plan's own record has none.
    let (nodes, edges) = (
        vec![host(), node("t.up")],
        vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
    );
    let planned = planned_with(nodes, edges, &worker(), &Config::default());
    assert!(explain_plan(&planned).concerns.is_empty());
    let served = explain_served_plan(&planned);
    let copies: Vec<_> = served
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::BoundaryCopy)
        .collect();
    assert_eq!(copies.len(), 2, "{:?}", served.concerns);
    let feed = copies
        .iter()
        .find(|c| c.nodes[0].node == 1)
        .unwrap_or_else(|| panic!("{:?}", served.concerns));
    assert_eq!(feed.type_key.as_deref(), Some("u32"));
    assert_eq!(feed.edges.len(), 1);
    assert_eq!(feed.avoidable, None);
    assert_eq!(
        feed.why,
        "`t.up`.in is fed `u32` over the service's wire, which copies it"
    );
    let take = copies
        .iter()
        .find(|c| c.nodes[0].node == 0)
        .unwrap_or_else(|| panic!("{:?}", served.concerns));
    assert_eq!(take.type_key.as_deref(), Some("u32"));
    assert_eq!(
        take.why,
        "the host takes `u32` from `t.up`.out over the service's wire, which copies it"
    );
}

#[test]
fn a_refused_value_fed_into_a_worker_with_no_move_is_refused_as_its_carriage() {
    // The host's value is homed in the worker's space with no move, so no transfer shows the
    // carriage; the plan is refused all the same, as the concern above names it.
    let graph = GraphBody {
        nodes: vec![host(), node("process.take")],
        edges: vec![edge(0, "frame", 1, "in"), edge(1, "out", 0, "y")],
        groups: Vec::new(),
    };
    let worker = process_worker(false);
    let gpu = gpu();
    let backends: [&dyn Backend; 3] = [&Test, &gpu, &worker];
    let mut refusing = registry();
    refusing
        .refuse_copy(daedalus_types::TypeKey::shared("u32").unwrap())
        .unwrap();
    let error = plan(&graph, &refusing, &backends, &Config::default())
        .expect_err("the carriage of a refused value is refused");
    let daedalus_planner::PlanError::Copy(copy) = error else {
        panic!("expected a copy refusal, got {error:?}");
    };
    assert_eq!(
        copy.to_string(),
        "`u32` refuses a copy: `host`.frame is in this process and `process.take`.in reads it in a \
         worker in another process; no handle crosses to a worker: keep `process.take` in this \
         process"
    );
    assert!(plan(&graph, &registry(), &backends, &Config::default()).is_ok());
}
