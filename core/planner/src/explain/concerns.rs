//! The concerns an explanation raises, read off the edges and decodes it already lists: a value
//! that leaves a memory space and comes back to it through planner transfers, and a value a
//! worker or plugin boundary copies in by a decode. A reader need not work them out by eye.

use daedalus_backend::TransferCost;
use serde::{Deserialize, Serialize};

use super::{DecodeExplain, EdgeExplain, NodeExplain};
use crate::api::Planned;

/// The most transfers one round trip chains. The planner's own paths are no longer than this.
const MAX_HOPS: usize = 6;

/// What a concern is.
///
/// A round trip is a value that goes out of one memory space through planner transfers and comes
/// back to it. A boundary copy is a value that a worker or plugin boundary copies in by a decode,
/// rather than reading it in place or by handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ConcernRule {
    RoundTrip,
    BoundaryCopy,
}

/// A node a concern involves, by its index in the plan and its id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcernNode {
    pub node: u32,
    pub id: String,
}

/// An edge a concern involves, by its endpoints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcernEdge {
    pub from_node: u32,
    pub from_port: String,
    pub to_node: u32,
    pub to_port: String,
}

/// One concern in the plan. Left out of the explanation when there are none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ConcernExplain {
    pub rule: ConcernRule,
    /// Whether the planner could have avoided it.
    ///
    /// `Some(true)` when the planner's candidates show a way round. For a round trip, every node
    /// the value passes through could have been placed on a backend with the space the value left
    /// (the registry has a body for it there, and the planner offered it). For a boundary copy, the
    /// type has a handle or in-place crossing (a transfer with cost `handoff` or `import`) the
    /// planner knows of. `Some(false)` would say the planner can show a crossing is needed; no rule
    /// reports it yet. `None` when the planner can't tell, which is the usual case.
    pub avoidable: Option<bool>,
    /// The nodes involved. For a round trip, the producer, each node the value passes through, and
    /// the node it returns to. For a copy, the node that reads the copied input.
    pub nodes: Vec<ConcernNode>,
    /// The edges the value takes, in order. For a copy, the edge into the copied input, when the
    /// explanation has one.
    pub edges: Vec<ConcernEdge>,
    /// For a round trip, the spaces in order, from the space the value leaves back to it. Empty
    /// for a copy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spaces: Vec<String>,
    /// For a copy, the type copied. `None` for a round trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub type_key: Option<String>,
    /// One line of words on why this is a concern.
    pub why: String,
}

impl ConcernNode {
    fn of(nodes: &[NodeExplain], node: u32) -> ConcernNode {
        ConcernNode {
            node,
            id: nodes[node as usize].id.clone(),
        }
    }
}

impl ConcernEdge {
    fn of(edge: &EdgeExplain) -> ConcernEdge {
        ConcernEdge {
            from_node: edge.from_node,
            from_port: edge.from_port.clone(),
            to_node: edge.to_node,
            to_port: edge.to_port.clone(),
        }
    }
}

/// The spaces an edge's value leaves and reaches through planner transfers, when it leaves its
/// space. An edge with no transfer, or whose value stays where it is, carries nothing out.
fn carries(edge: &EdgeExplain) -> Option<(&str, &str)> {
    let written = edge.written_in.as_deref()?;
    let read = edge.read_in.as_deref()?;
    (!edge.transfer.is_empty() && written != read).then_some((written, read))
}

/// Every round trip, each as the indexes of its edges in order. A chain is a round trip when each
/// edge carries its value out of the space the previous one left it in, through a node that runs
/// on a backend, and the last one reads it back where the first wrote it. From each first edge
/// only the shortest such chain is kept, and a chain of at most `MAX_HOPS` transfers is looked for.
fn chains(nodes: &[NodeExplain], edges: &[EdgeExplain]) -> Vec<Vec<usize>> {
    let mut found = Vec::new();
    for start in 0..edges.len() {
        if carries(&edges[start]).is_some() {
            extend(nodes, edges, &mut vec![start], &mut found);
        }
    }
    found
}

fn extend(
    nodes: &[NodeExplain],
    edges: &[EdgeExplain],
    path: &mut Vec<usize>,
    found: &mut Vec<Vec<usize>>,
) {
    let Some((origin, _)) = carries(&edges[path[0]]) else {
        return;
    };
    let last = &edges[path[path.len() - 1]];
    let Some((_, left)) = carries(last) else {
        return;
    };
    // A value that ends at a host port is not read back by a node, and nothing follows it.
    if path.len() == MAX_HOPS || nodes[last.to_node as usize].backend.is_none() {
        return;
    }
    for (next_at, next) in edges.iter().enumerate() {
        if next.from_node != last.to_node || path.contains(&next_at) {
            continue;
        }
        let Some((written, read)) = carries(next) else {
            continue;
        };
        // The node in between reads the value where the one before it left it.
        if written != left || nodes[next.to_node as usize].backend.is_none() {
            continue;
        }
        path.push(next_at);
        if read == origin {
            found.push(path.clone());
        } else {
            extend(nodes, edges, path, found);
        }
        path.pop();
    }
}

/// Whether a node the value passes through could have run where the value was: a backend the
/// planner offered it to, with the space in its memory.
fn could_be_in(planned: &Planned, node: u32, space: &str) -> bool {
    let candidates = planned
        .regions
        .assignment
        .candidates
        .get(node as usize)
        .map_or(&[][..], Vec::as_slice);
    candidates.iter().any(|&rank| {
        planned
            .backend_spaces
            .get(usize::from(rank))
            .is_some_and(|spaces| spaces.iter().any(|name| name == space))
    })
}

fn round_trips(
    planned: &Planned,
    nodes: &[NodeExplain],
    edges: &[EdgeExplain],
) -> Vec<ConcernExplain> {
    chains(nodes, edges)
        .into_iter()
        .map(|path| {
            let origin = carries(&edges[path[0]]).map_or("", |(written, _)| written);
            let mut spaces = vec![origin.to_string()];
            spaces.extend(
                path.iter()
                    .filter_map(|&at| carries(&edges[at]).map(|(_, read)| read.to_string())),
            );
            let mut involved = vec![ConcernNode::of(nodes, edges[path[0]].from_node)];
            involved.extend(path.iter().map(|&at| ConcernNode::of(nodes, edges[at].to_node)));
            // Every node but the last is one the value passes through.
            let avoidable = path[..path.len() - 1]
                .iter()
                .all(|&at| could_be_in(planned, edges[at].to_node, origin))
                .then_some(true);
            let last = involved.last().map_or("", |node| node.id.as_str()).to_string();
            ConcernExplain {
                rule: ConcernRule::RoundTrip,
                avoidable,
                nodes: involved,
                edges: path.iter().map(|&at| ConcernEdge::of(&edges[at])).collect(),
                why: format!(
                    "the value goes {} through planner transfers, and is read back in {origin} at `{last}`",
                    spaces.join(" to ")
                ),
                spaces,
                type_key: None,
            }
        })
        .collect()
}

/// Whether the planner knows a crossing for this type that is a handle or in place (a transfer
/// with cost handoff or import), rather than a copy.
fn handle_crossing(planned: &Planned, ty: &str) -> bool {
    planned.regions.routing.table.iter().any(|entry| {
        matches!(entry.cost, TransferCost::Handoff | TransferCost::Import)
            && entry.key.as_ref().is_none_or(|key| key.as_str() == ty)
    })
}

fn boundary_copies(
    planned: &Planned,
    nodes: &[NodeExplain],
    edges: &[EdgeExplain],
    decodes: &[DecodeExplain],
) -> Vec<ConcernExplain> {
    decodes
        .iter()
        .map(|decode| {
            let into = edges
                .iter()
                .find(|edge| edge.to_node == decode.node && edge.to_port == decode.port);
            ConcernExplain {
                rule: ConcernRule::BoundaryCopy,
                avoidable: handle_crossing(planned, &decode.ty).then_some(true),
                nodes: vec![ConcernNode::of(nodes, decode.node)],
                edges: into.map(ConcernEdge::of).into_iter().collect(),
                spaces: Vec::new(),
                type_key: Some(decode.ty.clone()),
                why: format!(
                    "`{}` decodes its input `{}` as {}: {}",
                    nodes[decode.node as usize].id, decode.port, decode.ty, decode.reason
                ),
            }
        })
        .collect()
}

/// Every concern in the plan: its round trips, then its boundary copies.
pub(super) fn find(
    planned: &Planned,
    nodes: &[NodeExplain],
    edges: &[EdgeExplain],
    decodes: &[DecodeExplain],
) -> Vec<ConcernExplain> {
    let mut out = round_trips(planned, nodes, edges);
    out.extend(boundary_copies(planned, nodes, edges, decodes));
    out
}
