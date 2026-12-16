//! A type that refuses a copy: the rule a port's type declares, the union of declarations, and a
//! conversion from a refused type to itself, which is a registration error.

use daedalus_registry::*;
use daedalus_types::{CopyRule, TypeExpr, TypeKey, Typed};

const TICKET: TypeKey = TypeKey::new("acme:ticket");

fn ticket() -> TypeRef {
    TypeRef::Key(TICKET)
}

fn leak<T>(value: T) -> &'static T {
    Box::leak(Box::new(value))
}

fn decl(id: &'static str, port: PortDecl) -> &'static NodeDecl {
    leak(NodeDecl {
        id,
        at: SourceAt("decl.rs:1"),
        label: "",
        summary: "",
        description: "",
        inputs: leak([port]).as_slice(),
        outputs: &[],
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: None,
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    })
}

fn record(decl: &'static NodeDecl, backend: &'static str) -> &'static NodeRecord {
    leak(NodeRecord {
        decl,
        body: BodyRecord {
            backend,
            at: SourceAt("body.rs:1"),
            needs: &[],
            state: None,
            ports: &[],
            memory: &[],
            code: &NoCode,
            text: "",
        },
    })
}

fn silent() -> PortDecl {
    PortDecl::new("ticket", ticket())
}

fn refused() -> PortDecl {
    PortDecl {
        copy: CopyRule::Refused,
        ..PortDecl::new("ticket", ticket())
    }
}

/// A one-in, one-out node that converts a value of `ty` to itself.
fn self_conversion(id: &'static str, port: PortDecl) -> &'static NodeRecord {
    let decl = leak(NodeDecl {
        id,
        at: SourceAt("conv.rs:9"),
        label: "",
        summary: "",
        description: "",
        inputs: leak([PortDecl {
            name: "in",
            ..port.clone()
        }])
        .as_slice(),
        outputs: leak([PortDecl {
            name: "out",
            ..port
        }])
        .as_slice(),
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: Some(Conversion {
            cost: 1,
            lossy: false,
        }),
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    });
    record(decl, "cpu")
}

#[test]
fn a_port_that_declares_a_refusal_refuses_its_key() {
    let mut registry = Registry::new();
    registry
        .register(record(decl("t.blur", refused()), "cpu"))
        .unwrap();
    assert_eq!(registry.copy_rule(&TICKET), CopyRule::Refused);
    assert_eq!(
        registry.copy_rule(&TypeKey::new("acme:other")),
        CopyRule::Allowed
    );
}

#[test]
fn a_silent_declaration_allows_the_copy() {
    let mut registry = Registry::new();
    registry
        .register(record(decl("t.blur", silent()), "cpu"))
        .unwrap();
    assert_eq!(registry.copy_rule(&TICKET), CopyRule::Allowed);
}

#[test]
fn a_refusal_anywhere_refuses_the_key_whichever_registers_first() {
    let silent_first = {
        let mut registry = Registry::new();
        registry
            .register(record(decl("t.a", silent()), "cpu"))
            .unwrap();
        registry
            .register(record(decl("t.b", refused()), "cpu"))
            .unwrap();
        registry.copy_rule(&TICKET)
    };
    let refused_first = {
        let mut registry = Registry::new();
        registry
            .register(record(decl("t.b", refused()), "cpu"))
            .unwrap();
        registry
            .register(record(decl("t.a", silent()), "cpu"))
            .unwrap();
        registry.copy_rule(&TICKET)
    };
    assert_eq!(silent_first, CopyRule::Refused);
    assert_eq!(refused_first, CopyRule::Refused);
}

#[test]
fn refuse_copy_names_only_the_key() {
    let mut registry = Registry::new();
    registry.refuse_copy(TICKET).unwrap();
    assert_eq!(registry.copy_rule(&TICKET), CopyRule::Refused);
}

#[test]
fn a_conversion_to_itself_is_refused_for_a_refused_type_in_either_order() {
    // The conversion first, then the refusal.
    let mut registry = Registry::new();
    let conv = self_conversion("conv.ticket", silent());
    registry.register(conv).unwrap();
    assert_eq!(
        registry.refuse_copy(TICKET),
        Err(RegError::CopyOfRefused {
            key: TICKET,
            at: SourceAt("conv.rs:9"),
        })
    );
    assert_eq!(registry.copy_rule(&TICKET), CopyRule::Allowed);

    // The refusal first, then the conversion.
    let mut registry = Registry::new();
    registry.refuse_copy(TICKET).unwrap();
    assert_eq!(
        registry.register(self_conversion("conv.ticket", silent())),
        Err(RegError::CopyOfRefused {
            key: TICKET,
            at: SourceAt("conv.rs:9"),
        })
    );
    assert!(registry.entry("conv.ticket").is_none());
}

#[test]
fn a_conversion_whose_own_port_refuses_is_refused_too() {
    let mut registry = Registry::new();
    assert_eq!(
        registry.register(self_conversion("conv.ticket", refused())),
        Err(RegError::CopyOfRefused {
            key: TICKET,
            at: SourceAt("conv.rs:9"),
        })
    );
    assert_eq!(registry.copy_rule(&TICKET), CopyRule::Allowed);
}

#[test]
fn a_conversion_between_different_types_is_not_a_copy() {
    let mut registry = Registry::new();
    registry.refuse_copy(TICKET).unwrap();
    let decl = leak(NodeDecl {
        id: "conv.cvt",
        at: SourceAt("conv.rs:20"),
        label: "",
        summary: "",
        description: "",
        inputs: leak([PortDecl::new("in", ticket())]).as_slice(),
        outputs: leak([PortDecl::new(
            "out",
            TypeRef::Key(TypeKey::new("acme:cells")),
        )])
        .as_slice(),
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: Some(Conversion {
            cost: 1,
            lossy: true,
        }),
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    });
    registry.register(record(decl, "cpu")).unwrap();
}

struct Ticket;

impl Typed for Ticket {
    const KEY: TypeKey = TypeKey::new("acme:ticket");
    const EXPR: TypeExpr = TypeExpr::Opaque(TypeKey::new("acme:ticket"));
    const COPY: CopyRule = CopyRule::Refused;
}

struct Plain;

impl Typed for Plain {
    const KEY: TypeKey = TypeKey::new("t:plain");
    const EXPR: TypeExpr = TypeExpr::Opaque(TypeKey::new("t:plain"));
}

#[test]
fn registering_a_type_records_its_rule() {
    let mut registry = Registry::new();
    registry
        .register_type::<Plain>(SourceAt("plain.rs:1"))
        .unwrap();
    registry
        .register_type::<Ticket>(SourceAt("ticket.rs:1"))
        .unwrap();
    assert_eq!(registry.copy_rule(&Plain::KEY), CopyRule::Allowed);
    assert_eq!(registry.copy_rule(&Ticket::KEY), CopyRule::Refused);
    assert_eq!(registry.types().records().count(), 2);
    assert!(registry.types().get(&Ticket::KEY).is_some());
}

#[test]
fn a_refused_type_registered_after_its_conversion_is_refused() {
    let mut registry = Registry::new();
    registry
        .register(self_conversion("conv.ticket", silent()))
        .unwrap();
    assert_eq!(
        registry.register_type::<Ticket>(SourceAt("ticket.rs:1")),
        Err(RegError::CopyOfRefused {
            key: TICKET,
            at: SourceAt("conv.rs:9"),
        })
    );
    assert!(registry.types().get(&Ticket::KEY).is_none());
}
