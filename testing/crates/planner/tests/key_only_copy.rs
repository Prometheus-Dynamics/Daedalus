//! A node that names its port's type by key alone still makes its type's copy rule known: the
//! rule the type's own Rust type records when the node is registered. A plan that copies a value
//! of a type its consumer refused is refused, though nothing else in the graph declares the type.

use daedalus_backend::{SpaceKind, TransferCost};
use daedalus_planner::copy::{CopyError, CopyKind};
use daedalus_planner::regions::RegionError;
use daedalus_planner::stitch::StitchError;
use daedalus_planner_tests::{Mem, decl, edge, node, stitched};
use daedalus_registry::{Registry, TypeRef, TypedParts, TypedRule};
use daedalus_types::{CopyRule, TypeExpr, TypeKey};

const TICKET: &str = "acme:ticket";

fn ticket() -> TypeRef {
    TypeRef::Key(TypeKey::shared(TICKET).unwrap())
}

/// What `Ticket`'s own Rust type records: its key and its refused copy rule.
fn ticket_refused() -> Option<TypedParts> {
    Some((
        TypeKey::new(TICKET),
        CopyRule::Refused,
        TypeExpr::Opaque(TypeKey::new(TICKET)),
        None,
    ))
}

/// `t.a` writes a ticket on backend `a`. `t.b` reads one on backend `b`: its port records
/// `ticket_refused` when `refused` is set, and nothing else in the graph says anything of the type.
fn registry(refused: bool) -> Registry {
    let mut registry = Registry::new();
    decl("t.a")
        .output("out", ticket())
        .body("a")
        .add(&mut registry);
    let reader = decl("t.b");
    let reader = match refused {
        true => reader.input_typed("x", ticket(), TypedRule::new(ticket_refused)),
        false => reader.input("x", ticket()),
    };
    reader.body("b").add(&mut registry);
    registry
}

fn space(id: &'static str) -> (&'static str, SpaceKind, bool) {
    (id, SpaceKind::Device, true)
}

fn source() -> Mem {
    Mem {
        id: "a",
        spaces: vec![space("m.a")],
        ..Mem::default()
    }
}

fn sink() -> Mem {
    Mem {
        id: "b",
        spaces: vec![space("m.b")],
        moves: vec![("t.copy", "m.a", "m.b", TransferCost::Copy)],
        ..Mem::default()
    }
}

#[test]
fn a_port_named_by_key_alone_refuses_a_copy_its_type_records() {
    let a = source();
    let b = sink();
    let (nodes, edges) = (vec![node("t.a"), node("t.b")], vec![edge(0, "out", 1, "x")]);

    let allowed = stitched(&registry(false), nodes.clone(), edges.clone(), &[&a, &b]);
    assert!(allowed.is_ok(), "a type that allows a copy plans");

    let refused = stitched(&registry(true), nodes, edges, &[&a, &b]);
    let error = match refused {
        Err(RegionError::Stitch(StitchError::Copy(error))) => *error,
        Err(other) => panic!("expected a copy refusal, got {other:?}"),
        Ok(_) => panic!("expected a copy refusal, the plan was made"),
    };
    assert!(
        matches!(
            &error,
            CopyError::CopyRefused { node, port, ty, copy: CopyKind::Transfer, .. }
                if node == "t.b" && port == "x" && ty == TICKET
        ),
        "{error:?}"
    );
}

#[test]
fn registering_the_reader_alone_records_the_refusal() {
    assert_eq!(
        registry(true).copy_rule(&TypeKey::new(TICKET)),
        CopyRule::Refused
    );
    assert_eq!(
        registry(false).copy_rule(&TypeKey::new(TICKET)),
        CopyRule::Allowed,
        "a reader whose port records nothing leaves the key allowed"
    );
}
