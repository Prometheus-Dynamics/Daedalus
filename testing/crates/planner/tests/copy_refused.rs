//! A type that refuses a copy: each of the five copies a plan can make of it is refused, a handle
//! route is taken instead where one exists, a count on a shared source is not a copy, and a patch
//! that would copy it is refused. The same graph with the type allowed plans as before.

use std::borrow::Cow;

use daedalus_backend::{
    Backend, CompileCx, Compiled, Decode, MemorySpace, NodeRef, Offer, Refusal, Region, SpaceKind,
    Transfer, TransferCost, UnitInfo,
};
use daedalus_graph::{GraphBody, GraphPatch, NodeDoc, NodeSelector, PatchOp};
use daedalus_planner::copy::{CopyError, CopyKind};
use daedalus_planner::edit::apply_patch;
use daedalus_planner::pipeline::SolveError;
use daedalus_planner::regions::RegionError;
use daedalus_planner::stitch::StitchError;
use daedalus_planner::{Config, Form, PlanError, plan};
use daedalus_planner_tests::{Mem, decl, edge, node, stitched};
use daedalus_registry::{Registry, TypeRef};
use daedalus_types::TypeKey;

const FRAME: &str = "styx:frame";

fn frame() -> TypeRef {
    TypeRef::Key(TypeKey::shared(FRAME).unwrap())
}

fn refused_key() -> TypeKey {
    TypeKey::shared(FRAME).unwrap()
}

/// `t.a` writes a frame on backend `a`; `t.b` reads one on backend `b`; `t.c` reads it by value
/// on `b`, and `t.mv` is `t.b` with its input taken by value.
fn registry(refused: bool) -> Registry {
    let mut registry = Registry::new();
    decl("t.a")
        .output("out", frame())
        .body("a")
        .add(&mut registry);
    decl("t.b").input("x", frame()).body("b").add(&mut registry);
    decl("t.c").input("x", frame()).body("b").add(&mut registry);
    decl("t.mv")
        .input_move("x", frame())
        .body("b")
        .add(&mut registry);
    decl("t.process")
        .input("x", frame())
        .body("process")
        .add(&mut registry);
    if refused {
        registry.refuse_copy(refused_key()).unwrap();
    }
    registry
}

fn space(id: &'static str) -> (&'static str, SpaceKind, bool) {
    (id, SpaceKind::Device, true)
}

/// Backend `a` with its own space `m.a`.
fn source() -> Mem {
    Mem {
        id: "a",
        spaces: vec![space("m.a")],
        ..Mem::default()
    }
}

/// Backend `id` with its own space `m.b`, or `m.p` for a worker's backend, and the moves a test
/// gives it.
fn sink(
    id: &'static str,
    moves: Vec<(&'static str, &'static str, &'static str, TransferCost)>,
) -> Mem {
    Mem {
        id,
        spaces: vec![space(if id == "process" { "m.p" } else { "m.b" })],
        moves,
        ..Mem::default()
    }
}

/// The one move `a`'s value needs to reach `b`, which reads it in place: a handle crossing.
fn handoff() -> Vec<(&'static str, &'static str, &'static str, TransferCost)> {
    vec![("t.handoff", "m.a", "m.b", TransferCost::Handoff)]
}

/// `t.a` feeds `t.b`, on backends `a` and `b`.
fn one_reader() -> (Vec<NodeDoc>, Vec<daedalus_graph::EdgeDoc>) {
    (vec![node("t.a"), node("t.b")], vec![edge(0, "out", 1, "x")])
}

fn copy_error(result: Result<impl Sized, RegionError>) -> CopyError {
    match result {
        Err(RegionError::Stitch(StitchError::Copy(error))) => *error,
        Err(other) => panic!("expected a copy refusal, got {other:?}"),
        Ok(_) => panic!("expected a copy refusal, the plan was made"),
    }
}

#[test]
fn a_copy_between_spaces_is_refused_when_the_type_refuses_one() {
    let a = source();
    let b = sink("b", vec![("t.copy", "m.a", "m.b", TransferCost::Copy)]);
    let (nodes, edges) = one_reader();

    let allowed = stitched(&registry(false), nodes.clone(), edges.clone(), &[&a, &b]).unwrap();
    assert_eq!(allowed.1.transfers.len(), 1);

    let error = copy_error(
        stitched(&registry(true), nodes, edges, &[&a, &b]).map(|(_, stitched)| stitched),
    );
    assert_eq!(
        error,
        CopyError::CopyRefused {
            node: "t.b".into(),
            port: "x".into(),
            ty: FRAME.into(),
            copy: CopyKind::Transfer,
            detail: "`t.a`.out is in `m.a` and `t.b`.x needs `m.b`".into(),
            instead: Some(
                "no handle crossing to `m.b`: register a transfer of cost handoff or import, or keep `t.b` on `m.a`"
                    .into()
            ),
        }
    );
    assert_eq!(
        error.to_string(),
        "`styx:frame` refuses a copy: `t.a`.out is in `m.a` and `t.b`.x needs `m.b`; no handle crossing to `m.b`: register a transfer of cost handoff or import, or keep `t.b` on `m.a`"
    );
}

#[test]
fn a_cached_copy_is_refused_too() {
    let a = source();
    let b = sink(
        "b",
        vec![("t.cached", "m.a", "m.b", TransferCost::CopyCached)],
    );
    let (nodes, edges) = one_reader();
    let error = copy_error(
        stitched(&registry(true), nodes, edges, &[&a, &b]).map(|(_, stitched)| stitched),
    );
    assert!(matches!(
        error,
        CopyError::CopyRefused {
            copy: CopyKind::Transfer,
            ..
        }
    ));
}

#[test]
fn a_handle_route_is_taken_for_a_refused_type_over_a_copy_listed_first() {
    let a = source();
    let b = sink(
        "b",
        vec![
            ("t.copy", "m.a", "m.b", TransferCost::Copy),
            ("t.handoff", "m.a", "m.b", TransferCost::Handoff),
        ],
    );
    let (nodes, edges) = one_reader();
    assert_eq!(
        moves_of(&registry(true), nodes.clone(), edges.clone(), &a, &b),
        ["t.handoff"]
    );

    let b = sink("b", vec![("t.import", "m.a", "m.b", TransferCost::Import)]);
    assert_eq!(
        moves_of(&registry(true), nodes, edges, &a, &b),
        ["t.import"]
    );
}

fn moves_of(
    registry: &Registry,
    nodes: Vec<NodeDoc>,
    edges: Vec<daedalus_graph::EdgeDoc>,
    a: &Mem,
    b: &Mem,
) -> Vec<String> {
    let (_, stitched) = stitched(registry, nodes, edges, &[a, b]).unwrap();
    stitched
        .transfers
        .iter()
        .map(|used| used.id.clone())
        .collect()
}

#[test]
fn a_worker_carriage_is_refused_with_its_own_words() {
    let a = source();
    // `process` is the backend a worker's moves belong to.
    let p = Mem {
        id: "process",
        spaces: vec![space("m.p")],
        moves: vec![("process.to", "m.a", "m.p", TransferCost::Copy)],
        ..Mem::default()
    };
    let nodes = vec![node("t.a"), node("t.process")];
    let edges = vec![edge(0, "out", 1, "x")];
    let error = copy_error(
        stitched(&registry(true), nodes, edges, &[&a, &p]).map(|(_, stitched)| stitched),
    );
    assert_eq!(
        error,
        CopyError::CopyRefused {
            node: "t.process".into(),
            port: "x".into(),
            ty: FRAME.into(),
            copy: CopyKind::Worker,
            detail:
                "`t.a`.out is in `m.a` and `t.process`.x is carried to `m.p` in another process"
                    .into(),
            instead: Some("no handle crosses to a worker: keep `t.process` in this process".into()),
        }
    );
}

/// `t.a` feeds `t.b` and `t.c`, all three on the plan's backends.
fn fan_out(reader: &str) -> (Vec<NodeDoc>, Vec<daedalus_graph::EdgeDoc>) {
    (
        vec![node("t.a"), node(reader), node("t.c")],
        vec![edge(0, "out", 1, "x"), edge(0, "out", 2, "x")],
    )
}

fn plan_of(
    registry: &Registry,
    nodes: Vec<NodeDoc>,
    edges: Vec<daedalus_graph::EdgeDoc>,
    backends: &[&dyn Backend],
) -> Result<daedalus_planner::Planned, PlanError> {
    let body = GraphBody {
        nodes,
        edges,
        groups: Vec::new(),
    };
    // A blob form: the test backends compile blobs, which the steps form would refuse.
    let config = Config {
        form: Form::Blob,
        ..Config::default()
    };
    plan(&body, registry, backends, &config)
}

#[test]
fn a_by_value_reader_of_a_shared_refused_value_is_refused_its_exclusive_take() {
    let a = source();
    let b = sink("b", handoff());
    let (nodes, edges) = fan_out("t.mv");
    let error = plan_of(&registry(true), nodes, edges, &[&a, &b])
        .err()
        .unwrap();
    let PlanError::Solve(errors) = error else {
        panic!("expected the solve stage to refuse, got {error:?}");
    };
    assert_eq!(
        errors,
        vec![SolveError::Copy(Box::new(CopyError::CopyRefused {
            node: "t.mv".into(),
            port: "x".into(),
            ty: FRAME.into(),
            copy: CopyKind::ExclusiveTake,
            detail: "`t.mv`.x takes it by value from a shared source, which copies it".into(),
            instead: Some("read `t.mv`.x by reference, or give the source one reader".into()),
        }))]
    );
    // The same graph, with the type allowed, is a copy the registry has no conversion for.
    let (nodes, edges) = fan_out("t.mv");
    let allowed = plan_of(&registry(false), nodes, edges, &[&a, &b])
        .err()
        .unwrap();
    assert!(matches!(allowed, PlanError::Solve(ref errors) if errors.len() == 1));
}

#[test]
fn a_counted_reader_of_a_shared_refused_value_is_not_a_copy() {
    // A reader that reads by count, as a foreign or typed owner's by-value port does, takes no
    // copy: the value is shared, and the planner adds nothing.
    let a = source();
    let b = sink("b", handoff());
    let (nodes, edges) = fan_out("t.b");
    let planned = plan_of(&registry(true), nodes, edges, &[&a, &b]);
    assert!(planned.is_ok(), "{:?}", planned.err());
}

#[test]
fn a_decode_of_a_refused_type_is_refused_at_plan() {
    /// A backend whose unit decodes its input from the wire form.
    struct Decoder(Mem);

    impl Backend for Decoder {
        fn id(&self) -> &str {
            self.0.id()
        }
        fn memory(&self) -> Vec<MemorySpace> {
            self.0.memory()
        }
        fn transfers(&self) -> Vec<Transfer> {
            self.0.transfers()
        }
        fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
            self.0.can_take(offer)
        }
        fn compile(&self, region: &Region<'_>, _: &CompileCx<'_>) -> Result<Compiled, Refusal> {
            Ok(Compiled::Blob {
                bytes: Vec::new(),
                units: vec![UnitInfo {
                    covers: region.nodes.to_vec(),
                    reads: region.inputs.to_vec(),
                    writes: region.outputs.to_vec(),
                    decodes: vec![Decode {
                        input: region.inputs[0],
                        ty: Cow::Borrowed(FRAME),
                        reason: Cow::Borrowed("decoded from its wire form in cpu.wire"),
                    }],
                    ..UnitInfo::default()
                }],
            })
        }
    }

    let a = source();
    let b = Decoder(sink(
        "b",
        vec![("t.handoff", "m.a", "m.b", TransferCost::Handoff)],
    ));
    let (nodes, edges) = one_reader();
    let error = plan_of(&registry(true), nodes.clone(), edges.clone(), &[&a, &b])
        .err()
        .unwrap();
    let PlanError::Copy(copy) = error else {
        panic!("expected the decode to be refused, got {error:?}");
    };
    assert_eq!(
        *copy,
        CopyError::CopyRefused {
            node: "t.b".into(),
            port: "x".into(),
            ty: FRAME.into(),
            copy: CopyKind::Decode,
            detail: "`t.b`.x decodes it: decoded from its wire form in cpu.wire".into(),
            instead: None,
        }
    );
    let planned = plan_of(&registry(false), nodes, edges, &[&a, &b]);
    assert!(planned.is_ok(), "{:?}", planned.err());
}

#[test]
fn a_patch_that_would_copy_a_refused_value_is_refused() {
    let a = source();
    let b = sink("b", handoff());
    let registry = registry(true);
    let (nodes, edges) = fan_out("t.b");
    let mut body = GraphBody {
        nodes,
        edges,
        groups: Vec::new(),
    };
    assert!(plan_of(&registry, body.nodes.clone(), body.edges.clone(), &[&a, &b]).is_ok());

    // Taking `t.b`'s input by value makes it a by-value reader of a shared source.
    let patch = GraphPatch {
        version: 1,
        ops: vec![PatchOp::ReplaceNodeId {
            // Selected by index: a node's `ui_id` is its label, which this graph does not set.
            node: NodeSelector {
                index: Some(1),
                id: None,
            },
            new_id: "t.mv".into(),
        }],
    };
    let report = apply_patch(&mut body, &patch).expect("the patch applies");
    assert!(report.not_found.is_empty());
    let error = plan_of(&registry, body.nodes.clone(), body.edges.clone(), &[&a, &b])
        .err()
        .unwrap();
    let PlanError::Solve(errors) = error else {
        panic!("expected the patched plan refused, got {error:?}");
    };
    assert!(matches!(
        errors.as_slice(),
        [SolveError::Copy(error)] if matches!(
            **error,
            CopyError::CopyRefused {
                copy: CopyKind::ExclusiveTake,
                ..
            }
        )
    ));
}

#[test]
fn a_refused_copy_carries_its_code_and_place_to_the_diagnostics() {
    let a = source();
    let b = sink("b", vec![("t.copy", "m.a", "m.b", TransferCost::Copy)]);
    let (nodes, edges) = one_reader();
    let error = plan_of(&registry(true), nodes, edges, &[&a, &b])
        .err()
        .unwrap();
    let diagnostics = error.diagnostics();
    let [diagnostic] = diagnostics.as_slice() else {
        panic!("one diagnostic, got {diagnostics:?}");
    };
    assert_eq!(
        diagnostic.code,
        daedalus_planner::diagnostic::Code::CopyRefused
    );
    assert_eq!(diagnostic.node.as_deref(), Some("t.b"));
    assert_eq!(diagnostic.port.as_deref(), Some("x"));
}

#[test]
fn a_same_backend_borrowing_conversion_of_refused_types_is_allowed_and_shared() {
    let pyramid = TypeRef::Key(TypeKey::shared("t:pyramid").unwrap());
    let mut reg = Registry::new();
    decl("t.src")
        .output("frame", frame())
        .body("a")
        .add(&mut reg);
    decl("t.pyramid_build")
        .input("frame", frame())
        .output("pyramid", pyramid.clone())
        .conversion(10, false)
        .body("a")
        .add(&mut reg);
    decl("t.det_a")
        .input("pyramid", pyramid.clone())
        .body("a")
        .add(&mut reg);
    decl("t.det_b")
        .input("pyramid", pyramid)
        .body("a")
        .add(&mut reg);
    reg.refuse_copy(refused_key()).unwrap();
    reg.refuse_copy(TypeKey::shared("t:pyramid").unwrap())
        .unwrap();

    let a = source();
    let nodes = vec![node("t.src"), node("t.det_a"), node("t.det_b")];
    let edges = vec![
        edge(0, "frame", 1, "pyramid"),
        edge(0, "frame", 2, "pyramid"),
    ];
    let planned = plan_of(&reg, nodes, edges, &[&a]).expect("borrowing conversion is allowed");
    let inserted: Vec<&str> = planned
        .graph
        .nodes
        .iter()
        .filter(|n| n.doc.id == "t.pyramid_build")
        .map(|n| n.doc.id.as_str())
        .collect();
    assert_eq!(
        inserted,
        ["t.pyramid_build"],
        "spliced once for both readers"
    );
}

#[test]
fn codec_by_value_and_cross_backend_conversions_of_refused_types_are_still_refused() {
    let bytes = TypeRef::Key(TypeKey::shared("bytes").unwrap());
    let pyramid = TypeRef::Key(TypeKey::shared("t:pyramid").unwrap());

    // 1. Wire/bytes codec conversion: refused.
    let mut reg = Registry::new();
    decl("t.src")
        .output("frame", frame())
        .body("a")
        .add(&mut reg);
    decl("t.encode_bytes")
        .input("frame", frame())
        .output("raw", bytes.clone())
        .conversion(10, false)
        .body("a")
        .add(&mut reg);
    decl("t.sink_bytes")
        .input("raw", bytes)
        .body("a")
        .add(&mut reg);
    reg.refuse_copy(refused_key()).unwrap();

    let a = source();
    let err = plan_of(
        &reg,
        vec![node("t.src"), node("t.sink_bytes")],
        vec![edge(0, "frame", 1, "raw")],
        &[&a],
    )
    .expect_err("bytes codec conversion must be refused");
    assert!(matches!(
        err,
        PlanError::Copy(ref c) if matches!(**c, CopyError::CopyRefused { copy: CopyKind::Decode, .. })
    ));

    // 2. By-value (`Access::Move`) conversion of a refused input: refused.
    let mut reg = Registry::new();
    decl("t.src")
        .output("frame", frame())
        .body("a")
        .add(&mut reg);
    decl("t.move_conv")
        .input_move("frame", frame())
        .output("pyramid", pyramid.clone())
        .conversion(10, false)
        .body("a")
        .add(&mut reg);
    decl("t.det")
        .input("pyramid", pyramid.clone())
        .body("a")
        .add(&mut reg);
    reg.refuse_copy(refused_key()).unwrap();

    let err = plan_of(
        &reg,
        vec![node("t.src"), node("t.det")],
        vec![edge(0, "frame", 1, "pyramid")],
        &[&a],
    )
    .expect_err("by-value conversion of a refused input must be refused");
    assert!(matches!(
        err,
        PlanError::Copy(ref c) if matches!(**c, CopyError::CopyRefused { copy: CopyKind::Decode, .. })
    ));

    // 3. Cross-backend conversion (producer on `a`, conversion + consumer on `b`): refused.
    let mut reg = Registry::new();
    decl("t.src")
        .output("frame", frame())
        .body("a")
        .add(&mut reg);
    decl("t.cross_conv")
        .input("frame", frame())
        .output("pyramid", pyramid.clone())
        .conversion(10, false)
        .body("b")
        .add(&mut reg);
    decl("t.det")
        .input("pyramid", pyramid)
        .body("b")
        .add(&mut reg);
    reg.refuse_copy(refused_key()).unwrap();

    let b = sink("b", handoff());
    let err = plan_of(
        &reg,
        vec![node("t.src"), node("t.det")],
        vec![edge(0, "frame", 1, "pyramid")],
        &[&a, &b],
    )
    .expect_err("cross-backend conversion of a refused input must be refused");
    assert!(matches!(
        err,
        PlanError::Copy(ref c) if matches!(**c, CopyError::CopyRefused { copy: CopyKind::Decode, .. })
    ));
}
