//! Declarations that arrive at run time, from a worker or a plugin starting up. Records are
//! `'static`, so an owned declaration is promoted once. The same declaration arriving again reuses
//! its record, so the promoted set grows with the distinct declarations and not with reloads.

#![cfg(feature = "std")]

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use daedalus_graph::Lit;
use daedalus_types::{Literal, TypeExpr};
use daedalus_value::Access;

use crate::{
    BodyRecord, ConfigDecl, Conversion, FanInDecl, Fire, MetricDecl, MetricUnit, NoCode, NodeDecl,
    NodeRecord, PortDecl, PortRule, RegError, Registry, SourceAt, TypeRef,
};

/// A port of a declaration that arrived at run time: [`PortDecl`] with its text and constants
/// owned, so nothing is kept for the life of the process until the declaration is promoted.
/// Built with [`OwnedPort::new`] and its fields set after, so a field added later breaks no one.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OwnedPort {
    pub name: String,
    pub ty: TypeRef,
    pub access: Access,
    pub optional: bool,
    pub conditional: bool,
    pub default: Option<Lit>,
    pub label: String,
    pub unit: String,
    pub group: String,
    pub advanced: bool,
    pub description: String,
    /// Where a config field's value comes from, by name. Empty for an ordinary port.
    pub source: String,
    pub rule: OwnedRule,
    /// What the port's keyed type is made of, when its maker said: the type's expression, by which
    /// its value is laid out as bytes. Joining the declaration records it for the key.
    pub expr: Option<TypeExpr>,
}

impl OwnedPort {
    /// A port with every optional field empty, as [`PortDecl::new`].
    pub fn new(name: impl Into<String>, ty: TypeRef) -> OwnedPort {
        OwnedPort {
            name: name.into(),
            ty,
            access: Access::Read,
            optional: false,
            conditional: false,
            default: None,
            label: String::new(),
            unit: String::new(),
            group: String::new(),
            advanced: false,
            description: String::new(),
            source: String::new(),
            rule: OwnedRule::default(),
            expr: None,
        }
    }
}

/// [`PortRule`], owned.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OwnedRule {
    pub min: Option<Lit>,
    pub max: Option<Lit>,
    pub step: Option<Lit>,
    pub odd: bool,
    pub policy: String,
    pub options: Vec<String>,
}

/// [`ConfigDecl`], owned. A promoted config has no check of its own to run: its checks are the
/// code of the place it was declared in, which did not arrive with it. What that code found
/// when it ran there arrives as `faults`, and [`Registry::config_faults`] reports them as it
/// reports a linked config's. Built with [`OwnedConfig::new`] and its fields set after, so a
/// field added later breaks no one.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OwnedConfig {
    pub name: String,
    pub ty: TypeRef,
    pub fields: Vec<OwnedPort>,
    /// The faults the config's own check found where it was declared, each as the field (empty
    /// for the config as a whole) and what is wrong. Empty when it found none, and when the maker
    /// ran no check: one built before a check's faults crossed sends none.
    pub faults: Vec<(String, String)>,
}

impl OwnedConfig {
    /// A config of its name, type and fields, with no faults.
    pub fn new(name: impl Into<String>, ty: TypeRef, fields: Vec<OwnedPort>) -> OwnedConfig {
        OwnedConfig {
            name: name.into(),
            ty,
            fields,
            faults: Vec::new(),
        }
    }
}

/// [`FanInDecl`], owned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedFanIn {
    pub prefix: String,
    pub start: u32,
    pub ty: TypeRef,
}

/// [`MetricDecl`], owned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedMetric {
    pub name: String,
    pub unit: MetricUnit,
}

#[derive(Clone)]
pub struct OwnedBody {
    pub backend: String,
    pub text: String,
    /// The backend's own payload, for a body whose code is in this process: what the backend
    /// named in `backend` reads as a body's code. `None` for a body that is only text, as a
    /// worker's is. The registry never looks inside it.
    pub code: Option<Arc<dyn Any + Send + Sync>>,
}

impl OwnedBody {
    /// A body that is only text: what a declaration that arrived as data has.
    pub fn text(backend: impl Into<String>, text: impl Into<String>) -> OwnedBody {
        OwnedBody {
            backend: backend.into(),
            text: text.into(),
            code: None,
        }
    }

    /// A body with a backend's payload, made in this process.
    pub fn code(
        backend: impl Into<String>,
        text: impl Into<String>,
        code: Arc<dyn Any + Send + Sync>,
    ) -> OwnedBody {
        OwnedBody {
            backend: backend.into(),
            text: text.into(),
            code: Some(code),
        }
    }
}

// The payload is named by where it is: two declarations with the same text and different code
// are different declarations.
impl fmt::Debug for OwnedBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedBody")
            .field("backend", &self.backend)
            .field("text", &self.text)
            .field(
                "code",
                &self
                    .code
                    .as_ref()
                    .map(|code| Arc::as_ptr(code).cast::<()>()),
            )
            .finish()
    }
}

/// A declaration that arrived at run time: [`NodeDecl`] and its body, owned, until
/// [`Registry::register_owned`] promotes it into the same `'static` record a linked node has.
/// Built with [`OwnedDecl::new`] and its fields set after, so a field added later breaks no one.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct OwnedDecl {
    pub id: String,
    pub source: String,
    /// The node's short title: see [`NodeDecl::label`].
    pub label: String,
    pub summary: String,
    pub description: String,
    pub inputs: Vec<OwnedPort>,
    pub outputs: Vec<OwnedPort>,
    pub config: Vec<OwnedConfig>,
    pub fanin: Vec<OwnedFanIn>,
    pub fire: Fire,
    pub reusable: bool,
    pub shareable: bool,
    pub metrics: Vec<OwnedMetric>,
    pub body: OwnedBody,
    /// Set for a one-in, one-out node that is a conversion between its two types.
    pub conversion: Option<Conversion>,
    /// Set for a declaration that arrived as its ports alone, from a maker built before the
    /// rest of a declaration crossed: the words a graph that gives the node anything its ports
    /// do not name is refused with. `None` for a whole declaration.
    pub ports_only: Option<String>,
}

impl OwnedDecl {
    /// A declaration of its id, source, ports and body, with every other part empty.
    pub fn new(
        id: impl Into<String>,
        source: impl Into<String>,
        inputs: Vec<OwnedPort>,
        outputs: Vec<OwnedPort>,
        body: OwnedBody,
    ) -> OwnedDecl {
        OwnedDecl {
            id: id.into(),
            source: source.into(),
            label: String::new(),
            summary: String::new(),
            description: String::new(),
            inputs,
            outputs,
            config: Vec::new(),
            fanin: Vec::new(),
            fire: Fire::default(),
            reusable: false,
            shareable: false,
            metrics: Vec::new(),
            body,
            conversion: None,
            ports_only: None,
        }
    }
}

pub(crate) fn leak(text: String) -> &'static str {
    Box::leak(text.into_boxed_str())
}

/// Text kept for the whole process. Empty text is the empty `'static` string, which costs
/// nothing.
fn text(text: String) -> &'static str {
    if text.is_empty() { "" } else { leak(text) }
}

pub(crate) fn leak_slice<T>(items: Vec<T>) -> &'static [T] {
    if items.is_empty() {
        &[]
    } else {
        Box::leak(items.into_boxed_slice())
    }
}

/// A constant kept for the whole process, as a linked declaration's is.
fn literal(lit: Lit) -> Literal<'static> {
    match lit {
        Lit::Unit => Literal::Unit,
        Lit::Bool(value) => Literal::Bool(value),
        Lit::Int(value) => Literal::Int(value),
        Lit::Float(value) => Literal::Float(value),
        Lit::Str(value) => Literal::Str(text(value)),
        Lit::Bytes(value) => Literal::Bytes(leak_slice(value)),
        Lit::List(items) => Literal::List(leak_slice(items.into_iter().map(literal).collect())),
        Lit::Struct(fields) => Literal::Struct(leak_slice(
            fields
                .into_iter()
                .map(|field| (text(field.name), literal(field.value)))
                .collect(),
        )),
        Lit::Enum { name, payload } => Literal::Enum(
            text(name),
            payload.map(|payload| &*Box::leak(Box::new(literal(*payload)))),
        ),
    }
}

fn port(port: OwnedPort) -> PortDecl {
    PortDecl {
        name: text(port.name),
        ty: port.ty,
        access: port.access,
        optional: port.optional,
        conditional: port.conditional,
        default: port.default.map(literal),
        label: text(port.label),
        unit: text(port.unit),
        group: text(port.group),
        advanced: port.advanced,
        description: text(port.description),
        source: text(port.source),
        rule: PortRule {
            min: port.rule.min.map(literal),
            max: port.rule.max.map(literal),
            step: port.rule.step.map(literal),
            odd: port.rule.odd,
            policy: text(port.rule.policy),
            options: leak_slice(port.rule.options.into_iter().map(text).collect()),
        },
        // A plugin's ports carry no copy rule yet: a plugin built before the flag declares none.
        copy: daedalus_types::CopyRule::Allowed,
        typed: None,
    }
}

fn ports(ports: Vec<OwnedPort>) -> &'static [PortDecl] {
    leak_slice(ports.into_iter().map(port).collect())
}

/// The declarations promoted so far, keyed by their full content. A plugin that is loaded again
/// finds its declarations here, so promotion happens once per distinct declaration.
fn promoted() -> &'static Mutex<BTreeMap<String, &'static NodeRecord>> {
    static PROMOTED: OnceLock<Mutex<BTreeMap<String, &'static NodeRecord>>> = OnceLock::new();
    PROMOTED.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// How many distinct declarations have been promoted into `'static` records. Loading an
/// unchanged plugin again adds none, so this does not grow with reloads. A plugin taken out
/// ([`Registry::take_out`]) leaves its declarations here: they are text and constants, never its
/// code, and the same plugin loaded again finds them, so taking out and loading again adds none
/// either.
pub fn promoted_declarations() -> usize {
    promoted()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len()
}

/// Promotes a declaration into records that live for the whole process. Its words for a
/// ports-only declaration stay with the registry entry, not the record.
fn promote(decl: OwnedDecl) -> &'static NodeRecord {
    let at = SourceAt(leak(decl.source));
    let node: &'static NodeDecl = Box::leak(Box::new(NodeDecl {
        id: leak(decl.id),
        at,
        label: text(decl.label),
        summary: text(decl.summary),
        description: text(decl.description),
        inputs: ports(decl.inputs),
        outputs: ports(decl.outputs),
        config: leak_slice(
            decl.config
                .into_iter()
                .map(|config| ConfigDecl {
                    name: text(config.name),
                    ty: config.ty,
                    fields: ports(config.fields),
                    self_check: crate::self_check::nothing,
                })
                .collect(),
        ),
        fanin: leak_slice(
            decl.fanin
                .into_iter()
                .map(|fanin| FanInDecl {
                    prefix: text(fanin.prefix),
                    start: fanin.start,
                    ty: fanin.ty,
                    // A plugin's fan-in ports carry no copy rule yet, as its ports do not.
                    copy: daedalus_types::CopyRule::Allowed,
                    typed: None,
                })
                .collect(),
        ),
        fire: decl.fire,
        reusable: decl.reusable,
        shareable: decl.shareable,
        conversion: decl.conversion,
        group: None,
        metrics: leak_slice(
            decl.metrics
                .into_iter()
                .map(|metric| MetricDecl {
                    name: text(metric.name),
                    unit: metric.unit,
                })
                .collect(),
        ),
        // A plugin's or a worker's nodes are provided by it, by name. It gives no version.
        provider: crate::Provider {
            name: at.0,
            version: "",
        },
    }));
    Box::leak(Box::new(NodeRecord {
        decl: node,
        body: BodyRecord {
            backend: leak(decl.body.backend),
            at,
            needs: &[],
            state: None,
            ports: &[],
            memory: &[],
            // The record lives for the whole process, so its payload does too.
            code: match decl.body.code {
                Some(code) => &**Box::leak(Box::new(code)),
                None => &NoCode,
            },
            text: leak(decl.body.text),
        },
    }))
}

impl Registry {
    /// Joins a declaration a worker sent, under the same rules as a compiled-in record. The
    /// promoted record is reused when the same declaration arrives again.
    pub fn register_owned(&mut self, decl: OwnedDecl) -> Result<(), RegError> {
        let key = format!("{decl:?}");
        let types = owned_types(&decl);
        let ports_only = decl.ports_only.clone();
        let faults: Vec<(String, String, String)> = decl
            .config
            .iter()
            .flat_map(|config| {
                let name = &config.name;
                let faults = config.faults.iter();
                faults.map(|(field, what)| (name.clone(), field.clone(), what.clone()))
            })
            .collect();
        let record = {
            let mut known = promoted().lock().unwrap_or_else(PoisonError::into_inner);
            match known.get(&key) {
                Some(record) => *record,
                None => {
                    let record = promote(decl);
                    known.insert(key, record);
                    record
                }
            }
        };
        self.check_types(&types, record.decl.at)?;
        self.register(record)?;
        self.record_types(types, record.decl.at);
        if let Some(words) = ports_only {
            self.mark_ports_only(record, words);
        }
        if !faults.is_empty() {
            self.mark_config_faults(record, faults);
        }
        Ok(())
    }
}

/// The keyed types a declaration's ports, fan-ins' and config fields say the structure of.
fn owned_types(decl: &OwnedDecl) -> Vec<crate::registry::Typing> {
    let fields = decl.config.iter().flat_map(|config| &config.fields);
    decl.inputs
        .iter()
        .chain(&decl.outputs)
        .chain(fields)
        .filter_map(|port| match (&port.ty, &port.expr) {
            (TypeRef::Key(key), Some(expr)) => Some((key.clone(), expr.clone(), None)),
            _ => None,
        })
        .collect()
}
