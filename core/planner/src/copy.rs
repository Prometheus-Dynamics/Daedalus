//! Copies the planner refuses: a copy of a value whose type refuses one ([`CopyRule::Refused`]).
//! There are five ways a plan copies a value, and a refused type has none of them. The planner
//! checks the first three itself: a transfer between memory spaces ([`crate::stitch`]), a decode
//! a unit makes ([`check_decodes`]), and an exclusive take ([`crate::solve::exclusive`]). A worker
//! in another process and a service's feed or take are the other two; a worker's move is a
//! transfer of the `process` backend, so the transfer check names it, and a value carried to or
//! from a worker with no move at all is refused by `check_worker_ends`.

use std::fmt;

use daedalus_backend::{Compiled, UnitInfo};
use daedalus_registry::{Registry, TypeRef};
use daedalus_types::{CopyRule, Scalar, TypeExpr, TypeKey};
use daedalus_value::Access;

use crate::assign::Placed;
use crate::regions::Regions;
use crate::solve::{Graph, Inserted};
use crate::stitch::transfers::WORKER_BACKEND;

/// Which of the five copies a plan would make of a refused value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CopyKind {
    /// A transfer between memory spaces with cost copy or copy-cached.
    Transfer,
    /// A wire-form decode a unit makes on an input.
    Decode,
    /// The copy a by-value reader of a shared source makes: a conversion from the type to itself.
    ExclusiveTake,
    /// A value carried to or from a worker in another process.
    Worker,
    /// A host port fed or taken over the service's wire.
    Service,
}

/// A copy of a refused type the plan would make. `detail` says where it is in the plan, in
/// words; `instead`, where the planner can tell, says what would be needed in its place.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CopyError {
    CopyRefused {
        /// The node that reads the value.
        node: String,
        /// The input it reads.
        port: String,
        /// The refused type's key.
        ty: String,
        copy: CopyKind,
        detail: String,
        instead: Option<String>,
    },
}

impl fmt::Display for CopyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CopyError::CopyRefused {
                ty,
                detail,
                instead,
                ..
            } => {
                write!(f, "`{ty}` refuses a copy: {detail}")?;
                match instead {
                    Some(instead) => write!(f, "; {instead}"),
                    None => Ok(()),
                }
            }
        }
    }
}

impl std::error::Error for CopyError {}

/// The first key a type refuses a copy of: the type's own key, or one it is made of.
pub(crate) fn refused_key(registry: &Registry, ty: &TypeRef) -> Option<TypeKey> {
    match ty {
        TypeRef::Key(key) => (registry.copy_rule(key) == CopyRule::Refused).then(|| key.clone()),
        TypeRef::Expr(expr) => refused_in(registry, expr),
        TypeRef::Body => None,
    }
}

fn refused_in(registry: &Registry, expr: &TypeExpr) -> Option<TypeKey> {
    let mut found = None;
    each_key(expr, &mut |key| {
        if found.is_none() && registry.copy_rule(key) == CopyRule::Refused {
            found = Some(key.clone());
        }
    });
    found
}

fn each_key(expr: &TypeExpr, visit: &mut dyn FnMut(&TypeKey)) {
    match expr {
        TypeExpr::Scalar(_) => {}
        TypeExpr::Opaque(key) => visit(key),
        TypeExpr::Optional(inner) | TypeExpr::List(inner) => each_key(inner, visit),
        TypeExpr::Map(key, value) => {
            each_key(key, visit);
            each_key(value, visit);
        }
        TypeExpr::Tuple(items) => items.iter().for_each(|item| each_key(item, visit)),
        TypeExpr::Struct(fields) => fields.iter().for_each(|field| each_key(&field.ty, visit)),
        TypeExpr::Enum(variants) => variants
            .iter()
            .filter_map(|variant| variant.payload.as_ref())
            .for_each(|payload| each_key(payload, visit)),
    }
}

/// The error for a refused value of `key` that a plan copies, with its kind's words.
pub(crate) fn refusal(
    copy: CopyKind,
    node: &str,
    port: &str,
    key: &TypeKey,
    detail: String,
    instead: Option<String>,
) -> CopyError {
    CopyError::CopyRefused {
        node: node.to_string(),
        port: port.to_string(),
        ty: key.as_str().to_string(),
        copy,
        detail,
        instead,
    }
}

/// Refuses a plan whose units decode a refused type from its wire form. Each decode is reported
/// by the unit that makes it, with the type's key as text.
pub fn check_decodes(
    graph: &Graph,
    regions: &Regions,
    registry: &Registry,
) -> Result<(), CopyError> {
    let check_unit = |info: &UnitInfo| -> Result<(), CopyError> {
        for decode in &info.decodes {
            let Ok(key) = TypeKey::shared(&decode.ty) else {
                continue;
            };
            if registry.copy_rule(&key) == CopyRule::Refused {
                let node = &graph.nodes[decode.input.node.0 as usize];
                let port = &node.inputs[decode.input.port.0 as usize].name;
                return Err(refusal(
                    CopyKind::Decode,
                    &node.doc.id,
                    port,
                    &key,
                    format!("`{}`.{port} decodes it: {}", node.doc.id, decode.reason),
                    None,
                ));
            }
        }
        Ok(())
    };
    for region in &regions.regions {
        match &region.compiled {
            Compiled::Steps(units) => {
                for unit in units {
                    check_unit(&unit.info)?;
                }
            }
            Compiled::Blob { units, .. } | Compiled::Source { units, .. } => {
                for info in units {
                    check_unit(info)?;
                }
            }
        }
    }
    // A conversion the planner inserts (a codec's decode, or an encode) copies the value it
    // converts, so a conversion of a refused type is refused unless it is a same-backend,
    // non-codec node that borrows its input by `Access::Read` to derive a distinct type.
    for (index, node) in graph.nodes.iter().enumerate() {
        if node.inserted != Inserted::Conversion {
            continue;
        }
        if is_borrowing_conversion(graph, regions, registry, index) {
            continue;
        }
        let served = graph
            .edges
            .iter()
            .find(|edge| edge.from.node as usize == index);
        for port in node.inputs.iter().chain(&node.outputs) {
            let TypeRef::Key(key) = &port.ty else {
                continue;
            };
            if registry.copy_rule(key) == CopyRule::Refused {
                let (node_id, port_name) = match served {
                    Some(edge) => {
                        let to = &graph.nodes[edge.to.node as usize];
                        (to.doc.id.as_str(), edge.to.port.as_str())
                    }
                    None => (node.doc.id.as_str(), port.name.as_str()),
                };
                let detail = format!(
                    "`{node_id}`.{port_name} is fed through `{}`, a conversion the planner \
                     inserted: it decodes or encodes the value, which copies it",
                    node.doc.id
                );
                return Err(refusal(
                    CopyKind::Decode,
                    node_id,
                    port_name,
                    key,
                    detail,
                    None,
                ));
            }
        }
    }
    // A value of a refused type crosses an edge only as itself: an edge that takes it to another
    // form is a conversion, refused as the copy it is.
    for edge in &graph.edges {
        let from = &graph.nodes[edge.from.node as usize];
        let to = &graph.nodes[edge.to.node as usize];
        let from_port = from.outputs.iter().find(|port| port.name == edge.from.port);
        let to_port = to.inputs.iter().find(|port| port.name == edge.to.port);
        let (Some(from_port), Some(to_port)) = (from_port, to_port) else {
            continue;
        };
        if from_port.ty == to_port.ty {
            continue;
        }
        for (node, port) in [(from, from_port), (to, to_port)] {
            let TypeRef::Key(key) = &port.ty else {
                continue;
            };
            if registry.copy_rule(key) == CopyRule::Refused {
                return Err(refusal(
                    CopyKind::Decode,
                    &node.doc.id,
                    &port.name,
                    key,
                    format!(
                        "`{}`.{} converts it between `{}` and `{}`, which decodes or encodes the \
                         value: a copy",
                        node.doc.id,
                        port.name,
                        text(&from_port.ty),
                        text(&to_port.ty),
                    ),
                    None,
                ));
            }
        }
    }
    Ok(())
}

/// Refuses a plan that carries a refused value between this process and a worker in another
/// process with no move to show it: a host's value fed into a worker's node is homed in the
/// worker's space with an empty path, and a worker's output read here is read in place. Either is
/// carried over the worker's wire, which copies it. A carriage the planner routes through the
/// worker's moves is refused where it is routed (`stitch`), in its own words. `backend_ids` are
/// the plan's backends, as the assignment indexes them.
pub(crate) fn check_worker_ends(
    graph: &Graph,
    regions: &Regions,
    registry: &Registry,
    backend_ids: &[&str],
) -> Result<(), CopyError> {
    let Some(worker_idx) = backend_ids.iter().position(|&id| id == WORKER_BACKEND) else {
        return Ok(());
    };
    let in_worker = |node: u32| match regions.assignment.placed[node as usize] {
        Placed::Backend(backend) => usize::from(backend.0) == worker_idx,
        Placed::Host => false,
    };
    for edge in &graph.edges {
        let (from, to) = (edge.from.node, edge.to.node);
        if in_worker(from) == in_worker(to) {
            continue;
        }
        let producer = &graph.nodes[from as usize];
        let consumer = &graph.nodes[to as usize];
        let ty = producer
            .outputs
            .iter()
            .find(|port| port.name == edge.from.port)
            .or_else(|| {
                consumer
                    .inputs
                    .iter()
                    .find(|port| port.name == edge.to.port)
            })
            .map(|port| &port.ty);
        let Some(key) = ty.and_then(|ty| refused_key(registry, ty)) else {
            continue;
        };
        let (detail, worker) = if in_worker(to) {
            (
                format!(
                    "`{}`.{} is in this process and `{}`.{} reads it in a worker in another process",
                    producer.doc.id, edge.from.port, consumer.doc.id, edge.to.port
                ),
                &consumer.doc.id,
            )
        } else {
            (
                format!(
                    "`{}`.{} is in a worker in another process and `{}`.{} reads it in this process",
                    producer.doc.id, edge.from.port, consumer.doc.id, edge.to.port
                ),
                &producer.doc.id,
            )
        };
        return Err(refusal(
            CopyKind::Worker,
            &consumer.doc.id,
            &edge.to.port,
            &key,
            detail,
            Some(format!(
                "no handle crosses to a worker: keep `{worker}` in this process"
            )),
        ));
    }
    Ok(())
}

/// Whether `ty` is raw wire bytes (`bytes` / `Scalar::Bytes`): converting a copy-refused type to
/// or from bytes encodes or decodes it, which is a copy.
fn is_bytes_type(ty: &TypeRef) -> bool {
    match ty {
        TypeRef::Key(key) | TypeRef::Expr(TypeExpr::Opaque(key)) => key.as_str() == "bytes",
        TypeRef::Expr(TypeExpr::Scalar(Scalar::Bytes)) => true,
        _ => false,
    }
}

/// Whether `id` is a plugin codec conversion (`{key}.to_value` / `.from_value` / `.to_bytes` /
/// `.from_bytes`), which encodes or decodes its value across a wire or host value representation.
fn is_codec_conversion(registry: &Registry, id: &str) -> bool {
    const SUFFIXES: [(&str, &str); 4] = [
        (".to_value", "to_value"),
        (".from_value", "from_value"),
        (".to_bytes", "to_bytes"),
        (".from_bytes", "from_bytes"),
    ];
    let Some((_, kind)) = SUFFIXES.iter().find(|(suffix, _)| id.ends_with(suffix)) else {
        return false;
    };
    registry
        .entry(id)
        .is_some_and(|entry| entry.bodies.iter().any(|body| body.text == *kind))
}

/// Whether an `Inserted::Conversion` node at `index` is a same-backend, non-codec node that
/// borrows its input by `Access::Read` (zero copy) to produce a distinct output type.
fn is_borrowing_conversion(
    graph: &Graph,
    regions: &Regions,
    registry: &Registry,
    index: usize,
) -> bool {
    let node = &graph.nodes[index];
    let ([input], [output]) = (node.inputs.as_slice(), node.outputs.as_slice()) else {
        return false;
    };
    if input.ty == output.ty || input.access != Access::Read {
        return false;
    }
    if is_bytes_type(&input.ty) || is_bytes_type(&output.ty) {
        return false;
    }
    if is_codec_conversion(registry, &node.doc.id) {
        return false;
    }
    let Placed::Backend(conv_backend) = regions.assignment.placed[index] else {
        return false;
    };
    let same_backend = |other: usize| match regions.assignment.placed[other] {
        Placed::Backend(b) => b == conv_backend,
        Placed::Host => true,
    };
    graph.edges.iter().all(|edge| {
        if edge.to.node as usize == index {
            same_backend(edge.from.node as usize)
        } else if edge.from.node as usize == index {
            same_backend(edge.to.node as usize)
        } else {
            true
        }
    })
}

/// A port's type as the words of a refusal name it.
fn text(ty: &TypeRef) -> String {
    match ty {
        TypeRef::Key(key) => key.as_str().to_owned(),
        _ => "a structure".to_owned(),
    }
}
