//! A port's keyed type says what it is made of across the plugin boundary: the plugin writes the
//! type's expression in the port's record, the host reads it back and records it for the key when
//! the declaration joins, so a service can write and read the type's values as bytes. A plugin built
//! before structures crossed writes none, and its key has none; bytes that are not one expression
//! are refused in words.

use daedalus_loader::decl::{FORMAT, MAGIC, node, port, read_decl, write_decl};
use daedalus_registry::{
    Fire, NodeDecl, OwnedBody, OwnedDecl, OwnedPort, PortDecl, Provider, RegError, Registry,
    SourceAt, TypeRef, TypedParts, TypedRule,
};
use daedalus_types::{CopyRule, Field, Scalar, TypeExpr, TypeKey};

const KEY: &str = "acme:view_ids";

const STRUCTURE: TypeExpr = TypeExpr::Struct(&[Field {
    name: "views",
    ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::Int)),
}]);

/// What a `#[node]` writes for a port of a `Typed` struct under [`KEY`].
fn view_ids() -> Option<TypedParts> {
    Some((TypeKey::new(KEY), CopyRule::Allowed, STRUCTURE, None))
}

const fn input(typed: Option<TypedRule>) -> [PortDecl; 1] {
    let mut port = PortDecl::new("drop_views", TypeRef::Key(TypeKey::new(KEY)));
    port.optional = true;
    port.typed = typed;
    [port]
}

static TYPED: [PortDecl; 1] = input(Some(TypedRule::new(view_ids)));
static KEYED: [PortDecl; 1] = input(None);
static OUT: [PortDecl; 1] = [PortDecl::new("n", TypeRef::Key(TypeKey::new("u32")))];

const fn declared(id: &'static str, inputs: &'static [PortDecl]) -> NodeDecl {
    NodeDecl {
        id,
        at: SourceAt("here"),
        label: "",
        summary: "",
        description: "",
        inputs,
        outputs: &OUT,
        config: &[],
        fanin: &[],
        fire: Fire::Any,
        reusable: false,
        shareable: false,
        conversion: None,
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    }
}

static WITH_STRUCTURE: NodeDecl = declared("t.drop_views", &TYPED);
static KEY_ALONE: NodeDecl = declared("t.keyed_views", &KEYED);

/// What the entry's `NodeC` gives of `decl`, as the loader starts from it.
fn from_entry(decl: &NodeDecl) -> OwnedDecl {
    let ports = |ports: &[PortDecl]| -> Vec<OwnedPort> {
        ports
            .iter()
            .map(|port| {
                let mut owned = OwnedPort::new(port.name, port.ty.clone());
                owned.optional = port.optional;
                owned
            })
            .collect()
    };
    OwnedDecl::new(
        decl.id,
        "plugin",
        ports(decl.inputs),
        ports(decl.outputs),
        OwnedBody::text("t", ""),
    )
}

fn crossed(decl: &NodeDecl) -> OwnedDecl {
    let bytes = write_decl(decl).expect("it writes");
    let mut owned = from_entry(decl);
    read_decl(&bytes, &mut owned).expect("it reads");
    owned
}

fn key() -> TypeKey {
    TypeKey::new(KEY)
}

#[test]
fn a_ports_structure_crosses_and_is_recorded_for_its_key() {
    let owned = crossed(&WITH_STRUCTURE);
    assert_eq!(owned.inputs[0].expr, Some(STRUCTURE));
    assert_eq!(
        owned.outputs[0].expr, None,
        "a port with no typed rule says none"
    );
    let mut registry = Registry::new();
    registry.register_owned(owned).expect("it joins");
    let known = registry
        .types()
        .get(&key())
        .expect("the structure is recorded");
    assert_eq!(known.expr, STRUCTURE);
}

#[test]
fn a_port_named_by_key_alone_says_no_structure() {
    let owned = crossed(&KEY_ALONE);
    assert_eq!(owned.inputs[0].expr, None);
    let mut registry = Registry::new();
    registry.register_owned(owned).expect("it joins");
    assert!(registry.types().get(&key()).is_none());
}

#[test]
fn another_structure_under_a_known_key_is_refused_at_join() {
    let mut registry = Registry::new();
    registry
        .register_owned(crossed(&WITH_STRUCTURE))
        .expect("it joins");
    let mut other = crossed(&KEY_ALONE);
    other.inputs[0].expr = Some(TypeExpr::Struct(&[Field {
        name: "views",
        ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::U8)),
    }]));
    let error = registry.register_owned(other).expect_err("refused");
    assert!(matches!(error, RegError::TypeConflict { .. }), "{error:?}");
    assert!(registry.entry("t.keyed_views").is_none(), "nothing joined");
}

#[test]
fn a_structure_that_is_not_one_expression_is_refused_in_words() {
    // A declaration of one input record, holding one structure record: a list of nothing.
    let mut structure = port::STRUCTURE.to_le_bytes().to_vec();
    structure.extend_from_slice(&1u32.to_le_bytes());
    structure.push(3);
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&FORMAT.to_le_bytes());
    bytes.extend_from_slice(&node::INPUT.to_le_bytes());
    bytes.extend_from_slice(&(structure.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&structure);
    let mut owned = from_entry(&KEY_ALONE);
    let error = read_decl(&bytes, &mut owned).expect_err("refused");
    assert!(
        error.0.contains("is not one whole type expression"),
        "{}",
        error.0
    );
}
