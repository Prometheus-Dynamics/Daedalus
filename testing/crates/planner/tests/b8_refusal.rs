use daedalus_backend::Backend;
use daedalus_graph::Lit;
use daedalus_graph::{EdgeDoc, NodeDoc};
use daedalus_planner::assign::error::{AssignError, BodyState, BodyStatus};
use daedalus_planner::assign::{ASSIGN_BUDGET, Placed};
use daedalus_planner::regions::{Input, RegionError, Regions, build};
use daedalus_planner_tests::{
    Named, Refuser, Unmergeable, WholeRefuser, decl, edge, node, solved, str_ty, u8_ty, u32_ty,
};
use daedalus_registry::Registry;

fn registry() -> Registry {
    let mut registry = Registry::new();
    for id in ["t.x", "t.y", "t.z"] {
        decl(id)
            .optional("in", u8_ty())
            .output("out", u8_ty())
            .body("cpu")
            .body("gpu")
            .add(&mut registry);
    }
    registry
}

fn run(
    nodes: Vec<NodeDoc>,
    edges: Vec<EdgeDoc>,
    backends: &[&dyn Backend],
) -> Result<Regions, RegionError> {
    let registry = registry();
    let (graph, types) = solved(&registry, nodes, edges);
    build(&Input {
        graph: &graph,
        registry: &registry,
        backends,
        types: &types,
        budget: ASSIGN_BUDGET,
        merge_allowed: true,
        freeze_params: false,
        fifo_capacity: 4,
        wire_outputs: &[],
    })
}

fn rank(result: &Regions, node: usize) -> u8 {
    match result.assignment.placed[node] {
        Placed::Backend(index) => index.0,
        Placed::Host => panic!("on the host"),
    }
}

const GPU: Named = Named("gpu");

#[test]
fn refused_once_is_reassigned_and_succeeds() {
    let cpu = Refuser {
        id: "cpu",
        refuse: &["t.y"],
        whole: false,
    };
    let result = run(vec![node("t.y")], Vec::new(), &[&cpu, &GPU]).unwrap();
    assert_eq!((rank(&result, 0), result.rounds), (1, 2));
}

#[test]
fn refusals_repeat_until_none_left() {
    let cpu = Refuser {
        id: "cpu",
        refuse: &["t.x"],
        whole: false,
    };
    let gpu = Refuser {
        id: "gpu",
        refuse: &["t.y"],
        whole: false,
    };
    let result = run(
        vec![node("t.x"), node("t.y")],
        vec![edge(0, "out", 1, "in")],
        &[&cpu, &gpu],
    )
    .unwrap();
    assert_eq!((rank(&result, 0), rank(&result, 1)), (1, 0));
    assert!(result.rounds >= 2);
}

#[test]
fn no_candidates_left_lists_every_reason() {
    let cpu = Refuser {
        id: "cpu",
        refuse: &["t.z"],
        whole: false,
    };
    let gpu = Refuser {
        id: "gpu",
        refuse: &["t.z"],
        whole: false,
    };
    let error = run(vec![node("t.z")], Vec::new(), &[&cpu, &gpu]).unwrap_err();
    let RegionError::Assign(errors) = error else {
        panic!("{error:?}");
    };
    let [AssignError::NodeUnplaceable { bodies, .. }] = &errors[..] else {
        panic!("{errors:?}");
    };
    assert_eq!(bodies.len(), 2);
    assert!(
        bodies
            .iter()
            .all(|body| matches!(body.state, BodyState::Refused(_)))
    );
}

#[test]
fn forced_refusal_fails_at_once() {
    let cpu = Refuser {
        id: "cpu",
        refuse: &["t.x"],
        whole: false,
    };
    let mut doc = node("t.x");
    doc.backend = Some("cpu".to_string());
    let error = run(vec![doc], Vec::new(), &[&cpu, &GPU]).unwrap_err();
    assert!(
        matches!(error, RegionError::ForcedRefused { .. }),
        "{error:?}"
    );
}

#[test]
fn a_whole_region_refusal_is_laid_on_the_node_refused_alone() {
    // The only backend refuses the region `t.x -> t.y` whole, for `t.y`. Alone, `t.x` compiles
    // there, so `t.y` is the one node it can't place.
    let cpu = Refuser {
        id: "cpu",
        refuse: &["t.y"],
        whole: true,
    };
    let error = run(
        vec![node("t.x"), node("t.y")],
        vec![edge(0, "out", 1, "in")],
        &[&cpu],
    )
    .unwrap_err();
    let RegionError::Assign(errors) = error else {
        panic!("{error:?}");
    };
    let [AssignError::NodeUnplaceable { node, .. }] = &errors[..] else {
        panic!("{errors:?}");
    };
    assert_eq!(node, "t.y");
}

#[test]
fn a_whole_region_refusal_no_node_earns_alone_refuses_every_node_in_it() {
    // Each node compiles alone, so no one of them is at fault: all of them leave the backend.
    let result = run(
        vec![node("t.x"), node("t.y")],
        vec![edge(0, "out", 1, "in")],
        &[&Unmergeable("cpu"), &GPU],
    )
    .unwrap();
    assert_eq!((rank(&result, 0), rank(&result, 1)), (1, 1));
}

/// `t.in -> t.blur -> t.out`, each only on `plugin`, `t.blur` given `border` = "replicate", where
/// the plugin refuses any region holding `t.blur`, whole, saying what is wrong but not where.
#[test]
fn a_bad_constant_is_named_on_its_node_alone_with_its_value() {
    let mut registry = Registry::new();
    for id in ["t.in", "t.out"] {
        decl(id)
            .optional("in", u8_ty())
            .output("out", u8_ty())
            .body("plugin")
            .add(&mut registry);
    }
    decl("t.blur")
        .optional("in", u8_ty())
        .config("radius", u32_ty())
        .config("border", str_ty())
        .output("out", u8_ty())
        .body("plugin")
        .add(&mut registry);
    let mut blur = node("t.blur");
    blur.consts.insert("radius".to_string(), Lit::Int(2));
    blur.consts
        .insert("border".to_string(), Lit::Str("replicate".to_string()));
    let (graph, types) = solved(
        &registry,
        vec![node("t.in"), blur, node("t.out")],
        vec![edge(0, "out", 1, "in"), edge(1, "out", 2, "in")],
    );
    let plugin = WholeRefuser {
        id: "plugin",
        refuse: &["t.blur"],
        reason: "t.blur: invalid constant for parameter border",
    };
    let error = build(&Input {
        graph: &graph,
        registry: &registry,
        backends: &[&plugin],
        types: &types,
        budget: ASSIGN_BUDGET,
        merge_allowed: true,
        freeze_params: false,
        fifo_capacity: 4,
        wire_outputs: &[],
    })
    .unwrap_err();
    let RegionError::Assign(errors) = error else {
        panic!("{error:?}");
    };
    // One error, on the node at fault; nothing said of the nodes beside it.
    let [AssignError::NodeUnplaceable { node, bodies }] = &errors[..] else {
        panic!("{errors:?}");
    };
    assert_eq!(node, "t.blur");
    assert_eq!(
        bodies[..],
        [BodyStatus {
            backend: "plugin".to_string(),
            state: BodyState::Refused(
                "t.blur: invalid constant for parameter border \
                 (graph node 1, given `border` = \"replicate\")"
                    .to_string()
            ),
        }]
    );
}
