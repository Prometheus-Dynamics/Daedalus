//! The constant records a `#[node]` emits. Records are only ever read.

use core::any::Any;

use daedalus_graph::GroupDef;
use daedalus_types::{CopyRule, Literal, TypeExpr, TypeKey};
use daedalus_value::Access;

use crate::held::HeldForm;

/// `file:line`, written by the macro.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceAt(pub &'static str);

/// When a node runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Fire {
    /// When any input has a new value.
    Any,
    /// When every input has a new value.
    #[default]
    All,
}

/// The type a port of Rust type `T` declares: its key for a named type, and what it is made
/// of for a list, an optional value, a tuple or a map, which have no key of their own.
pub const fn port_type<T: daedalus_types::Typed>() -> TypeRef {
    if T::STRUCTURAL {
        TypeRef::Expr(T::EXPR)
    } else {
        TypeRef::Key(T::KEY)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeRef {
    Key(TypeKey),
    Expr(TypeExpr),
    /// Not in the attribute: the body supplies it.
    Body,
}

/// What a port's value may be, and how a control for it steps: the one place a planner's check
/// and a node editor both read. Every part is optional, and a port with none has [`PortRule::NONE`].
///
/// `min`, `max` and `odd` are limits. They are recorded here, for an input port and a config
/// field alike; nothing checks a value against them yet. `step` is a hint for a control and is
/// never a limit: a value need not be a multiple of it. `options` lists the named choices a
/// dropdown control offers (for example `["sgbm", "bm"]`), in declared order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PortRule {
    pub min: Option<Literal<'static>>,
    pub max: Option<Literal<'static>>,
    /// How far one step of a control moves the value.
    pub step: Option<Literal<'static>>,
    /// The value must be odd.
    pub odd: bool,
    pub policy: &'static str,
    /// Allowed choices for a discrete/enum parameter, in declared order. Empty when unconstrained.
    pub options: &'static [&'static str],
}

impl PortRule {
    /// No limit, no step and no choices.
    pub const NONE: PortRule = PortRule {
        min: None,
        max: None,
        step: None,
        odd: false,
        policy: "",
        options: &[],
    };

    /// Whether the rule says nothing.
    pub fn is_none(&self) -> bool {
        *self == PortRule::NONE
    }
}

/// What the function a `#[node]` writes for each port gives of the port's Rust type: its key, copy
/// rule and structure, and how its value and its wire form turn into each other when it has one.
pub type TypedParts = (TypeKey, CopyRule, TypeExpr, Option<HeldForm>);

/// The key, copy rule and structure of a port's Rust type, read by the function a `#[node]` writes
/// for each port: `Some` for a `Typed` type that is not structural, `None` for anything else. Two
/// are equal when they give the same rule: a function pointer's address means nothing to compare.
#[derive(Clone, Copy)]
pub struct TypedRule(fn() -> Option<TypedParts>);

impl TypedRule {
    pub const fn new(rule: fn() -> Option<TypedParts>) -> TypedRule {
        TypedRule(rule)
    }

    /// The key and copy rule the type records, when it is `Typed` and not structural.
    pub fn get(self) -> Option<(TypeKey, CopyRule)> {
        (self.0)().map(|(key, copy, _, _)| (key, copy))
    }

    /// The type's key and its expression, when it is `Typed` and not structural: what the type
    /// is made of, which is how its value is laid out as bytes.
    pub fn expr(self) -> Option<(TypeKey, TypeExpr)> {
        (self.0)().map(|(key, _, expr, _)| (key, expr))
    }

    /// The type's key, its expression, and its held form when it has a wire form.
    pub fn typing(self) -> Option<(TypeKey, TypeExpr, Option<HeldForm>)> {
        (self.0)().map(|(key, _, expr, held)| (key, expr, held))
    }
}

impl PartialEq for TypedRule {
    fn eq(&self, other: &TypedRule) -> bool {
        self.get() == other.get()
    }
}

impl Eq for TypedRule {}

impl core::fmt::Debug for TypedRule {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "TypedRule({:?})", self.get())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PortDecl {
    pub name: &'static str,
    pub ty: TypeRef,
    pub access: Access,
    /// An `Option` input.
    pub optional: bool,
    /// An `Option` output.
    pub conditional: bool,
    pub default: Option<Literal<'static>>,
    pub label: &'static str,
    pub unit: &'static str,
    pub group: &'static str,
    pub advanced: bool,
    pub description: &'static str,
    /// Where a config field's value comes from, by name. Empty for an ordinary port.
    pub source: &'static str,
    /// The value's limits and step.
    pub rule: PortRule,
    /// Whether the planner may copy the port's value: the port's type's `Typed::COPY`.
    pub copy: CopyRule,
    /// The port's Rust type's key and copy rule, when it has one. A port named by key alone has
    /// no rule of its own: its rule is the registry's for the key, which the type records.
    pub typed: Option<TypedRule>,
}

impl PortDecl {
    /// The key and copy rule the port's Rust type records, when it is `Typed`.
    pub fn typed_rule(&self) -> Option<(TypeKey, CopyRule)> {
        self.typed.and_then(TypedRule::get)
    }

    /// A port with every optional field empty.
    pub const fn new(name: &'static str, ty: TypeRef) -> PortDecl {
        PortDecl {
            name,
            ty,
            access: Access::Read,
            optional: false,
            conditional: false,
            default: None,
            label: "",
            unit: "",
            group: "",
            advanced: false,
            description: "",
            source: "",
            rule: PortRule::NONE,
            copy: CopyRule::Allowed,
            typed: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConfigDecl {
    pub name: &'static str,
    pub ty: TypeRef,
    /// One per field. A field's limits and step are its [`PortDecl::rule`].
    pub fields: &'static [PortDecl],
    /// Checks the config's own `Default` against its declaration, and reports each fault: see
    /// [`crate::self_check`]. [`crate::self_check::nothing`] for a declaration written by hand.
    pub self_check: fn(crate::self_check::Report<'_>),
}

/// Two declarations are the same when they say the same things. Their checks are code, and a
/// function has no identity to compare.
impl PartialEq for ConfigDecl {
    fn eq(&self, other: &ConfigDecl) -> bool {
        (self.name, &self.ty, self.fields) == (other.name, &other.ty, other.fields)
    }
}

/// Indexed fan-in ports: `prefix0`, `prefix1`, and so on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FanInDecl {
    pub prefix: &'static str,
    pub start: u32,
    pub ty: TypeRef,
    /// Whether the planner may copy the element's value: its type's `Typed::COPY`.
    pub copy: CopyRule,
    /// The element's Rust type's key and copy rule, when it has one: see [`PortDecl::typed`].
    pub typed: Option<TypedRule>,
}

impl FanInDecl {
    /// The key and copy rule the element's Rust type records, when it is `Typed`.
    pub fn typed_rule(&self) -> Option<(TypeKey, CopyRule)> {
        self.typed.and_then(TypedRule::get)
    }
}

/// Marks a one-in, one-out node as a conversion between its two types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Conversion {
    pub cost: u32,
    pub lossy: bool,
}

/// What a metric's number is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricUnit {
    /// A duration, in nanoseconds.
    Ns,
    /// How many of something.
    Count,
}

impl MetricUnit {
    /// The word a `#[node]` declaration and a report use.
    pub const fn word(self) -> &'static str {
        match self {
            MetricUnit::Ns => "ns",
            MetricUnit::Count => "count",
        }
    }

    pub fn parse(word: &str) -> Option<MetricUnit> {
        match word {
            "ns" => Some(MetricUnit::Ns),
            "count" => Some(MetricUnit::Count),
            _ => None,
        }
    }
}

/// A number a node's body reports about its own work, beside what the host measures for every
/// node: how long one of its stages took, how many candidates it found. Declared on the node, so a
/// host can list a graph's metrics without running it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricDecl {
    pub name: &'static str,
    pub unit: MetricUnit,
}

/// The package a node comes from, and its version: what a stored graph names when it says what
/// it needs of a host. `#[node]` fills it in from the crate that declares the node. A declaration
/// written by hand takes it from [`provider!`](crate::provider), which reads the calling crate's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Provider {
    pub name: &'static str,
    /// Empty when the provider has no version: a plugin's nodes carry the plugin's name alone.
    pub version: &'static str,
}

impl Provider {
    /// No provider: the node is nobody's to require.
    pub const NONE: Provider = Provider {
        name: "",
        version: "",
    };
}

/// The provider that is the crate this is written in: its package name and version.
#[macro_export]
macro_rules! provider {
    () => {
        $crate::Provider {
            name: ::core::env!("CARGO_PKG_NAME"),
            version: ::core::env!("CARGO_PKG_VERSION"),
        }
    };
}

/// What the graph sees. One per id, shared by every body.
#[derive(Clone, Debug)]
pub struct NodeDecl {
    pub id: &'static str,
    pub at: SourceAt,
    /// The node's short title, for a palette or a card: a few words, no sentence. Empty when it
    /// has none, and a node editor then shows its id.
    pub label: &'static str,
    pub summary: &'static str,
    pub description: &'static str,
    pub inputs: &'static [PortDecl],
    pub outputs: &'static [PortDecl],
    pub config: &'static [ConfigDecl],
    pub fanin: &'static [FanInDecl],
    pub fire: Fire,
    pub reusable: bool,
    /// Identical upstream nodes may be shared between graphs in one host.
    pub shareable: bool,
    pub conversion: Option<Conversion>,
    /// A node made of other nodes.
    pub group: Option<&'static GroupDef>,
    /// The numbers the node's body reports about its own work, in the order it numbers them.
    pub metrics: &'static [MetricDecl],
    /// The package the node comes from.
    pub provider: Provider,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateDecl {
    pub size: usize,
    pub align: usize,
    pub name: &'static str,
}

/// For a body with no code object of its own, held entirely in `text`.
#[derive(Clone, Copy, Debug)]
pub struct NoCode;

/// How a node runs on one backend.
#[derive(Clone, Debug)]
pub struct BodyRecord {
    pub backend: &'static str,
    pub at: SourceAt,
    /// The backend's own requirements, as text it reads in `can_take`.
    pub needs: &'static [&'static str],
    pub state: Option<StateDecl>,
    /// Port types this body supplies, for ports declared `TypeRef::Body`.
    pub ports: &'static [(&'static str, TypeRef)],
    /// Port to memory space, overriding the backend's own space. Almost nothing needs it.
    pub memory: &'static [(&'static str, &'static str)],
    /// The backend's own payload.
    pub code: &'static (dyn Any + Send + Sync),
    /// Source, for bodies written as text.
    pub text: &'static str,
}

impl BodyRecord {
    /// Adds what the node's attribute says about this body, which the backend's own macro
    /// doesn't see.
    pub const fn with_node(
        mut self,
        state: Option<StateDecl>,
        memory: &'static [(&'static str, &'static str)],
    ) -> BodyRecord {
        self.state = state;
        self.memory = memory;
        self
    }
}

#[derive(Clone, Debug)]
pub struct NodeRecord {
    pub decl: &'static NodeDecl,
    pub body: BodyRecord,
}

/// How expensive a memory handler is, cheapest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TransferClass {
    Handoff,
    Import,
    Copy,
}

/// A memory handler a `#[transfer]` function declares, listed by hand beside the nodes.
#[derive(Clone, Debug)]
pub struct TransferRecord {
    pub id: &'static str,
    pub at: SourceAt,
    /// The type it reads.
    pub key: TypeKey,
    /// The type it produces.
    pub output: TypeKey,
    pub from: &'static str,
    pub to: &'static str,
    pub class: TransferClass,
    pub body: BodyRecord,
}
