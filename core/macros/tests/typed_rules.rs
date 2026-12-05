//! What a port's Rust type records when its node is registered: the copy rule of a `Typed` type
//! a port names by key alone, the type's structure under its key, the refusal of a port whose
//! attribute names another key than its type's, and nothing at all for a type with no `Typed`
//! impl.

#![allow(dead_code)]

use daedalus_author_fixture as fixture;
use daedalus_macros::node;
use daedalus_registry::{KeyMismatch, RegError, Registry};
use daedalus_types::{CopyRule, Scalar, TypeExpr, TypeKey, Typed};

/// A type that refuses a copy, named by `acme:ticket`.
#[derive(daedalus_derive::Type)]
#[type_key("acme:ticket")]
#[type_rules(copy = "refused")]
pub struct Ticket(pub u32);

/// A struct that ends in a list, named by `acme:view_ids`.
#[derive(daedalus_derive::Type)]
#[type_key("acme:view_ids")]
pub struct ViewIds {
    pub views: Vec<i64>,
}

/// Another type under the same key, made of something else.
#[derive(daedalus_derive::Type)]
#[type_key("acme:view_ids")]
pub struct OtherViewIds {
    pub views: Vec<u8>,
}

/// A type with no `Typed` impl at all.
pub struct Opaque(pub u32);

fn key(text: &str) -> TypeKey {
    TypeKey::shared(text).unwrap()
}

#[node(id = "t.ticket_keyed", inputs(port(name = "ticket", type_key = "acme:ticket")), outputs(n), backend = fixture)]
fn ticket_keyed(ticket: &Ticket) -> u32 {
    ticket.0
}

#[node(id = "t.ticket_opt", inputs(port(name = "ticket", type_key = "acme:ticket")), outputs(n), backend = fixture)]
fn ticket_opt(ticket: Option<&Ticket>) -> u32 {
    ticket.map_or(0, |ticket| ticket.0)
}

#[node(id = "t.ticket_list", inputs(port(name = "tickets", type_key = "acme:ticket")), outputs(n), backend = fixture)]
fn ticket_list(tickets: &[Ticket]) -> u32 {
    tickets.len() as u32
}

#[node(id = "t.opaque_keyed", inputs(port(name = "opaque", type_key = "acme:opaque")), outputs(n), backend = fixture)]
fn opaque_keyed(opaque: &Opaque) -> u32 {
    opaque.0
}

#[node(id = "t.ticket_renamed", inputs(port(name = "ticket", type_key = "acme:other")), outputs(n), backend = fixture)]
fn ticket_renamed(ticket: &Ticket) -> u32 {
    ticket.0
}

#[node(id = "t.drop_views", inputs(views), outputs(n), backend = fixture)]
fn drop_views(views: Option<ViewIds>) -> u32 {
    views.map_or(0, |views| views.views.len() as u32)
}

#[node(id = "t.other_views", inputs(views), outputs(n), backend = fixture)]
fn other_views(views: &OtherViewIds) -> u32 {
    views.views.len() as u32
}

#[test]
fn a_port_records_its_keyed_types_structure() {
    let structure = TypeExpr::Struct(&[daedalus_types::Field {
        name: "views",
        ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::Int)),
    }]);
    assert_eq!(ViewIds::EXPR, structure);
    let rule = DROP_VIEWS_DECL.inputs[0].typed.expect("a typed rule");
    assert_eq!(rule.expr(), Some((key("acme:view_ids"), structure.clone())));
    let mut registry = Registry::new();
    registry.register(&DROP_VIEWS_NODE).unwrap();
    let known = registry
        .types()
        .get(&key("acme:view_ids"))
        .expect("recorded");
    assert_eq!(known.expr, structure);

    // One key has one structure: a node whose type says another is refused, and changes nothing.
    let error = registry
        .register(&OTHER_VIEWS_NODE)
        .expect_err("another structure under the same key is refused");
    assert!(matches!(error, RegError::TypeConflict { .. }), "{error:?}");
    assert!(registry.entry("t.other_views").is_none());
    assert_eq!(
        registry
            .types()
            .get(&key("acme:view_ids"))
            .map(|known| &known.expr),
        Some(&structure)
    );
}

#[test]
fn a_port_named_by_key_alone_records_its_typed_rule() {
    let mut registry = Registry::new();
    registry.register(&TICKET_KEYED_NODE).unwrap();
    assert_eq!(registry.copy_rule(&key("acme:ticket")), CopyRule::Refused);
    assert_eq!(
        TICKET_KEYED_DECL.inputs[0].typed_rule(),
        Some((key("acme:ticket"), CopyRule::Refused))
    );
}

#[test]
fn an_optional_port_records_the_rule_of_its_inner_type() {
    let mut registry = Registry::new();
    registry.register(&TICKET_OPT_NODE).unwrap();
    assert_eq!(registry.copy_rule(&key("acme:ticket")), CopyRule::Refused);
}

#[test]
fn a_list_port_records_its_elements_rule() {
    let mut registry = Registry::new();
    registry.register(&TICKET_LIST_NODE).unwrap();
    assert_eq!(registry.copy_rule(&key("acme:ticket")), CopyRule::Refused);
}

#[test]
fn a_port_whose_type_has_no_typed_impl_records_nothing() {
    let mut registry = Registry::new();
    registry.register(&OPAQUE_KEYED_NODE).unwrap();
    assert_eq!(registry.copy_rule(&key("acme:opaque")), CopyRule::Allowed);
    assert_eq!(OPAQUE_KEYED_DECL.inputs[0].typed_rule(), None);
}

#[test]
fn a_port_naming_another_key_than_its_type_is_refused_by_name() {
    let mut registry = Registry::new();
    let error = registry
        .register(&TICKET_RENAMED_NODE)
        .expect_err("a port that names a key its Rust type is not under is refused");
    let RegError::PortKeyMismatch(ref mismatch) = error else {
        panic!("expected a key mismatch, got {error:?}")
    };
    let KeyMismatch {
        node,
        port,
        named,
        typed,
        ..
    } = &**mismatch;
    assert_eq!(
        (node.as_str(), port.as_str(), named.as_str(), typed.as_str()),
        ("t.ticket_renamed", "ticket", "acme:other", "acme:ticket")
    );
    assert!(
        error.to_string().ends_with(
            "`ticket` names `acme:other` but its Rust type is `acme:ticket`; drop the `type_key`, \
             or give the type that key"
        ),
        "{error}"
    );
    assert_eq!(
        registry.copy_rule(&key("acme:ticket")),
        CopyRule::Allowed,
        "a refused record changes nothing"
    );
}
