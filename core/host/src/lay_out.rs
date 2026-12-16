//! The layout of a plan's steps: each step's slots, its wake edges, its join rule and the pressure
//! each edge declared. Built once, when a plan loads, and nothing here runs on a tick.

#![cfg(feature = "std")]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem;
use std::sync::Arc;
use std::vec;
use std::vec::Vec;

use daedalus_abi::{NO_SLOT, Step};
use daedalus_backend::{Repatch, StepUnit, UnitInfo};
use daedalus_graph::{EdgePolicyDoc, OverflowDoc};
use daedalus_made::{Bound, Item, Stitched};
use daedalus_plan::Span;
use daedalus_runner::{Fire, Recovery, SlotKind, SlotSpec, SlotStamp, StepMeta};
use daedalus_types::{SpaceIndex, TypeIndex};
use daedalus_value::{Keep, Overflow, Pressure};

use crate::intern::intern;
use crate::load::{LoadError, LoadOptions, NodeEntry, node_entries, take_steps, type_text};
use crate::recovery::step_recovery;
use crate::tap::TapPortMeta;

pub(crate) struct Built {
    pub(crate) steps: Vec<Step>,
    pub(crate) meta: Vec<StepMeta>,
    pub(crate) table: Vec<u32>,
    pub(crate) slots: Vec<SlotSpec>,
    pub(crate) edges: EdgeRules,
    pub(crate) covers: Vec<Vec<u32>>,
    pub(crate) same_as: Vec<Option<String>>,
    pub(crate) transfers: Vec<Option<&'static str>>,
    /// How a later value for a constant reaches the steps that can take one.
    pub(crate) patchers: Vec<Arc<dyn Repatch>>,
    /// The slots that keep their value: see [`kept_slots`].
    pub(crate) kept: Vec<u32>,
    /// The slots added to the plan's own, one for each queue a fan-out needs: for each, the plan
    /// slot whose values it carries.
    pub(crate) extra: Vec<u32>,
    /// The outputs a fan-out added to their producers, sorted by step.
    pub(crate) fans: Vec<daedalus_runner::FanOut>,
    /// What each edge's slot is called, sorted by slot.
    pub(crate) edge_names: Vec<(u32, crate::io::EdgeName)>,
    /// Output count per step, for sizing [`daedalus_runner::TapTable`].
    pub(crate) step_out_counts: Vec<u32>,
    /// Tappable `(node_index, port_name)` metadata mapped to flat tap indices.
    pub(crate) tap_ports: BTreeMap<(u32, String), TapPortMeta>,
}

/// The pressure each edge declared, by the slot it lands on.
pub(crate) type EdgeRules = BTreeMap<u32, EdgeRule>;

#[derive(Clone, Copy)]
pub(crate) struct EdgeRule {
    pub(crate) pressure: Pressure,
    pub(crate) blocking: bool,
    /// The slot's value lives for the tick it was written in.
    pub(crate) per_tick: bool,
}

/// One step's wiring while it's being laid out.
pub(crate) struct Draft {
    pub(crate) reads: Vec<u32>,
    pub(crate) writes: Vec<u32>,
    pub(crate) may_pend: bool,
    pub(crate) fire: Fire,
    pub(crate) required: Vec<u32>,
    pub(crate) reuse: bool,
    pub(crate) always: bool,
    pub(crate) recovery: Recovery,
    /// The reads that an edge feeds: the read's position, and the edge.
    pub(crate) connected: Vec<(usize, usize)>,
    /// What each output the body writes is called, as `node.port`.
    pub(crate) write_names: Vec<String>,
}

fn span(table: &mut Vec<u32>, values: &[u32]) -> Span {
    let start = table.len() as u32;
    table.extend_from_slice(values);
    Span {
        start,
        len: values.len() as u32,
    }
}

/// Builds the plan's steps in layout order, with each step's slots and join rules.
pub(crate) fn lay_out(bound: &mut Bound, options: LoadOptions) -> Result<Built, LoadError> {
    let mut units = take_steps(bound);
    let mut move_steps = mem::take(&mut bound.move_steps);
    let stitched = &bound.facts.stitched;
    let mut steps = Vec::new();
    let mut drafts: Vec<Draft> = Vec::new();
    let mut step_covers = Vec::new();
    let mut same_as = Vec::new();
    let mut transfers = Vec::new();
    let mut patchers = Vec::new();
    let entries = node_entries(bound);
    let mut edges = EdgeRules::new();
    let host_spaces = host_spaces(stitched);
    let wire_slots = collect_wire_slots(bound, &units);
    let mut step_writes_info: Vec<Vec<daedalus_backend::PortRef>> = Vec::new();
    for item in &stitched.layout {
        match item {
            Item::Run {
                unit,
                covers,
                reads,
                writes,
            } => {
                let Some(StepUnit { step, info, patch }) = units[unit.region as usize]
                    .get_mut(unit.unit as usize)
                    .and_then(Option::take)
                else {
                    return Err(LoadError::NotSteps);
                };
                steps.push(step);
                patchers.extend(patch);
                step_covers.push(covers.clone());
                same_as.push(Some(same_step(
                    bound,
                    &entries,
                    covers,
                    &info,
                    reads,
                    writes,
                    &wire_slots,
                )));
                transfers.push(None);
                step_writes_info.push(info.writes.clone());
                let recovery = step_recovery(bound, covers)?;
                drafts.push(Draft {
                    write_names: info
                        .writes
                        .iter()
                        .map(|port| crate::edge_names::output(bound, &entries, *port))
                        .collect(),
                    connected: connected_reads(bound, &info, reads),
                    reads: reads.clone(),
                    writes: writes.clone(),
                    may_pend: info.may_pend,
                    always: reads.iter().all(|slot| *slot == NO_SLOT),
                    fire: Fire::Any,
                    required: Vec::new(),
                    reuse: covers.len() == 1
                        && bound.facts.nodes[covers[0] as usize].reusable
                        && writes.iter().filter(|slot| **slot != NO_SLOT).all(|slot| {
                            host_spaces.contains(&stitched.slots[*slot as usize].space)
                        }),
                    recovery,
                });
            }
            Item::Move {
                from_slot,
                to_slot,
                transfer,
            } => {
                let id = &stitched.transfers[*transfer as usize].id;
                let Some(step) = move_steps
                    .get_mut(*transfer as usize)
                    .and_then(Option::take)
                else {
                    return Err(LoadError::TransferUnbound { id: id.clone() });
                };
                steps.push(step);
                step_covers.push(Vec::new());
                same_as.push(None);
                transfers.push(Some(intern(id)));
                step_writes_info.push(Vec::new());
                drafts.push(Draft {
                    write_names: vec![std::format!("the transfer {id}")],
                    connected: Vec::new(),
                    reads: vec![*from_slot],
                    writes: vec![*to_slot],
                    may_pend: false,
                    fire: Fire::Any,
                    required: Vec::new(),
                    reuse: false,
                    always: false,
                    recovery: Recovery::Fail,
                });
            }
            // A step that returned `Pending` already holds its consumers back until its fence
            // is ready, so a wait needs no step of its own.
            Item::Wait { .. } => {}
        }
    }
    bound.move_steps = move_steps;
    // The body's own outputs come first: a fan-out adds slots after them.
    let fanned = crate::fan_out::fan_out(&bound.facts.stitched, &mut drafts);
    // Each read's edge says how its slot queues and whether its step waits for it. A reader of
    // a fanned output has a slot of its own by now, so its edge's policy is its alone.
    for (draft, covers) in drafts.iter_mut().zip(&step_covers) {
        let connected: Vec<(u32, usize)> = draft
            .connected
            .iter()
            .map(|&(at, edge)| (draft.reads[at], edge))
            .collect();
        (draft.fire, draft.required) = join_for(bound, covers, &connected);
        for (slot, edge) in &connected {
            apply_edge(&mut edges, *slot, &bound.facts.edges[*edge].policy)?;
        }
    }
    let mut kept = kept_slots(&bound.facts.stitched);
    kept.retain(|slot| !fanned.slots.contains(slot));
    let slots = slot_specs(bound, options, &edges, &kept, fanned.extra.len());
    let (meta, table) = wire(&drafts);
    let edge_names = crate::edge_names::edge_names(bound, &entries, &drafts, &slots, &fanned.extra);
    let step_out_counts: Vec<u32> = drafts.iter().map(|d| d.writes.len() as u32).collect();
    let tap_ports = collect_tap_ports(bound, &drafts, &step_writes_info);
    Ok(Built {
        edge_names,
        kept,
        extra: fanned.extra,
        fans: fanned.fans,
        steps,
        meta,
        table,
        slots,
        edges,
        covers: step_covers,
        same_as,
        transfers,
        patchers,
        step_out_counts,
        tap_ports,
    })
}

/// Collects every slot written by a port in `bound.wire_outputs` (empty when untapped).
fn collect_wire_slots(bound: &Bound, units: &[Vec<Option<StepUnit>>]) -> BTreeSet<u32> {
    let mut slots = BTreeSet::new();
    if bound.wire_outputs.is_empty() {
        return slots;
    }
    for item in &bound.facts.stitched.layout {
        let Item::Run { unit, writes, .. } = item else {
            continue;
        };
        let Some(Some(step_unit)) = units
            .get(unit.region as usize)
            .and_then(|r| r.get(unit.unit as usize))
        else {
            continue;
        };
        for (port_ref, &slot) in step_unit.info.writes.iter().zip(writes) {
            if slot != NO_SLOT && bound.wire_outputs.contains(port_ref) {
                slots.insert(slot);
            }
        }
    }
    slots
}

/// Returns true when `(node_idx, slot)` is an internal edge inside a `plugin.host` region whose
/// readers all stay on the same backend (so the plugin may hand it over as an opaque pointer
/// unless forced to wire form by a stage tap).
fn is_plugin_inner(bound: &Bound, node_idx: u32, slot: u32) -> bool {
    if slot == NO_SLOT {
        return false;
    }
    let stitched = &bound.facts.stitched;
    let Some(slot_info) = stitched.slots.get(slot as usize) else {
        return false;
    };
    if stitched
        .spaces
        .get(slot_info.space as usize)
        .map(String::as_str)
        != Some("plugin.host")
    {
        return false;
    }
    if stitched.host_outputs.iter().any(|h| h.slot == slot) {
        return false;
    }
    let Some(prod_backend) = bound
        .facts
        .nodes
        .get(node_idx as usize)
        .and_then(|n| n.backend)
    else {
        return false;
    };
    let mut has_reader = false;
    for item in &stitched.layout {
        match item {
            Item::Move { from_slot, .. } if *from_slot == slot => return false,
            Item::Run { covers, reads, .. } if reads.contains(&slot) => {
                has_reader = true;
                if !covers.iter().all(|&c| {
                    bound.facts.nodes.get(c as usize).and_then(|n| n.backend) == Some(prod_backend)
                }) {
                    return false;
                }
            }
            _ => {}
        }
    }
    has_reader
}

/// Maps every step output `(node_index, port_name)` to its flat index in [`daedalus_runner::TapTable`].
fn collect_tap_ports(
    bound: &Bound,
    drafts: &[Draft],
    step_writes_info: &[Vec<daedalus_backend::PortRef>],
) -> BTreeMap<(u32, String), TapPortMeta> {
    let mut out = BTreeMap::new();
    let stitched = &bound.facts.stitched;
    let mut base = 0usize;
    for (draft, writes_info) in drafts.iter().zip(step_writes_info) {
        for (at, port_ref) in writes_info.iter().enumerate() {
            let node_idx = port_ref.node.0;
            let Some(node_facts) = bound.facts.nodes.get(node_idx as usize) else {
                continue;
            };
            let Some(port_name) = node_facts.outputs.get(usize::from(port_ref.port.0)) else {
                continue;
            };
            let slot = draft.writes.get(at).copied().unwrap_or(NO_SLOT);
            let plugin_inner = is_plugin_inner(bound, node_idx, slot);
            let type_expr = if slot != NO_SLOT {
                stitched
                    .slots
                    .get(slot as usize)
                    .and_then(|s| s.ty)
                    .and_then(|ty| bound.facts.types.get(ty as usize))
                    .cloned()
                    .unwrap_or_else(|| {
                        daedalus_types::TypeExpr::Opaque(daedalus_types::TypeKey::new("unknown"))
                    })
            } else {
                daedalus_types::TypeExpr::Opaque(daedalus_types::TypeKey::new("unknown"))
            };
            let type_key = type_text(&type_expr);
            out.insert(
                (node_idx, port_name.clone()),
                TapPortMeta {
                    tap_index: base + at,
                    port_index: port_ref.port.0,
                    slot,
                    plugin_inner,
                    type_key,
                    type_expr,
                },
            );
        }
        base += draft.writes.len();
    }
    out
}

/// What has to be equal for a step of one plan to stand in for a step of another: the nodes it
/// covers, at the same places in the graph, with the same bodies and constants, and the same
/// ports in the same order. A step holds its nodes' state and constants, so a step that matches
/// is moved across a reload as it is, and one that doesn't starts fresh.
fn same_step(
    bound: &Bound,
    entries: &[NodeEntry],
    covers: &[u32],
    info: &UnitInfo,
    reads: &[u32],
    writes: &[u32],
    wire_slots: &BTreeSet<u32>,
) -> String {
    let nodes: Vec<_> = covers
        .iter()
        .map(|&node| {
            let entry = &entries[node as usize];
            let consts = &bound.facts.nodes[node as usize].consts;
            (node, &entry.key, &entry.body, consts)
        })
        .collect();
    if wire_slots.is_empty() {
        return std::format!("{nodes:?} {info:?}");
    }
    let wire_r: Vec<u32> = reads
        .iter()
        .copied()
        .filter(|s| wire_slots.contains(s))
        .collect();
    let wire_w: Vec<u32> = writes
        .iter()
        .copied()
        .filter(|s| wire_slots.contains(s))
        .collect();
    if wire_r.is_empty() && wire_w.is_empty() {
        std::format!("{nodes:?} {info:?}")
    } else {
        std::format!("{nodes:?} {info:?} wire:{wire_r:?}:{wire_w:?}")
    }
}

/// The spaces a host port lives in. Reuse keeps an output between runs, which only a value the
/// process owns can do, so a reusable node stays reusable only when it writes into one of these.
fn host_spaces(stitched: &Stitched) -> Vec<u32> {
    stitched
        .host_inputs
        .iter()
        .chain(&stitched.host_outputs)
        .map(|port| stitched.slots[port.slot as usize].space)
        .collect()
}

/// The unit's reads that have a slot and an edge, as (slot, edge). The layout's `reads` line up
/// with the unit's, with `NO_SLOT` at a port nothing feeds.
fn connected_reads(bound: &Bound, info: &UnitInfo, reads: &[u32]) -> Vec<(usize, usize)> {
    let edges = &bound.facts.edges;
    let edge_of = |input: &daedalus_backend::PortRef| {
        let node = input.node.0;
        let port = bound.facts.nodes[node as usize]
            .inputs
            .get(usize::from(input.port.0))?;
        edges
            .iter()
            .position(|edge| edge.to_node == node && edge.to_port == *port)
    };
    info.reads
        .iter()
        .zip(reads)
        .enumerate()
        .filter(|(_, (_, slot))| **slot != NO_SLOT)
        .filter_map(|(at, (input, _))| Some((at, edge_of(input)?)))
        .collect()
}

/// The join rule of a unit: whether a partial set waits, and the slots its nodes require.
fn join_for(bound: &Bound, covers: &[u32], connected: &[(u32, usize)]) -> (Fire, Vec<u32>) {
    let nodes = &bound.facts.nodes;
    let fire = if covers.iter().any(|&node| nodes[node as usize].fire_all) {
        Fire::All
    } else {
        Fire::Any
    };
    let required = connected
        .iter()
        .filter(|(_, edge)| {
            let to = &bound.facts.edges[*edge];
            covers.contains(&to.to_node)
                && nodes[to.to_node as usize].required.contains(&to.to_port)
        })
        .map(|(slot, _)| *slot)
        .collect();
    (fire, required)
}

/// Records what an edge declared, for the slot it lands on. FIFO is the plain default. A bounded
/// edge whose overflow word names no rule is refused: the planner refuses it first, so this is a
/// plan that was changed by hand.
fn apply_edge(rules: &mut EdgeRules, slot: u32, policy: &EdgePolicyDoc) -> Result<(), LoadError> {
    let mut blocking = false;
    let pressure = match policy {
        EdgePolicyDoc::Fifo => return Ok(()),
        EdgePolicyDoc::LatestOnly | EdgePolicyDoc::PerTick => Pressure::LatestOnly,
        EdgePolicyDoc::Bounded { capacity, overflow } => {
            let rule = OverflowDoc::parse(overflow).ok_or_else(|| LoadError::Overflow {
                overflow: overflow.clone(),
            })?;
            blocking = rule == OverflowDoc::Block;
            Pressure::Bounded {
                cap: (*capacity).max(1),
                overflow: match rule {
                    OverflowDoc::DropOldest => Overflow::DropOldest,
                    OverflowDoc::DropNewest => Overflow::DropNewest,
                    OverflowDoc::ErrorOnFull | OverflowDoc::Block => Overflow::ErrorOnFull,
                    OverflowDoc::Coalesce => Overflow::Coalesce {
                        keep: Keep::Newest,
                        window_ns: 0,
                    },
                },
            }
        }
    };
    let per_tick = matches!(policy, EdgePolicyDoc::PerTick);
    let rule = EdgeRule {
        pressure,
        blocking,
        per_tick,
    };
    rules.insert(slot, rule);
    Ok(())
}

/// The slots that keep their value: one with several readers keeps it for all of them, and a held
/// or shared host input keeps it for every tick, whatever number of readers it has.
pub(crate) fn kept_slots(stitched: &Stitched) -> Vec<u32> {
    let mut kept: Vec<u32> = stitched
        .slots
        .iter()
        .enumerate()
        .filter(|(_, info)| info.consumers > 1)
        .map(|(at, _)| at as u32)
        .chain(
            stitched
                .host_inputs
                .iter()
                .filter(|port| port.policy.is_context())
                .map(|port| port.slot),
        )
        .collect();
    kept.sort_unstable();
    kept.dedup();
    kept
}

/// Each slot's capacity and read rule. A kept slot ([`kept_slots`]) has one cell, and an edge
/// that declared a bound gets exactly that many cells.
fn slot_specs(
    bound: &Bound,
    options: LoadOptions,
    edges: &EdgeRules,
    kept: &[u32],
    extra: usize,
) -> Vec<SlotSpec> {
    (0..bound.facts.stitched.slots.len() + extra)
        .map(|at| {
            if kept.binary_search(&(at as u32)).is_ok() {
                return SlotSpec {
                    cap: 1,
                    kind: SlotKind::Held,
                };
            }
            let cap = match edges.get(&(at as u32)).map(|rule| rule.pressure) {
                Some(Pressure::Bounded { cap, .. }) => cap,
                Some(Pressure::LatestOnly) => 1,
                _ => options.fifo_capacity.max(1),
            };
            SlotSpec {
                cap,
                kind: SlotKind::Fifo,
            }
        })
        .collect()
}

/// The step records, with a wake edge from each producer to the readers of what it wrote.
fn wire(drafts: &[Draft]) -> (Vec<StepMeta>, Vec<u32>) {
    let mut last_writer: HashMap<u32, usize> = HashMap::new();
    let mut wakes: Vec<Vec<u32>> = vec![Vec::new(); drafts.len()];
    for (at, draft) in drafts.iter().enumerate() {
        for slot in draft.reads.iter().filter(|slot| **slot != NO_SLOT) {
            if let Some(&writer) = last_writer.get(slot)
                && writer != at
            {
                wakes[writer].push(at as u32);
            }
        }
        for slot in draft.writes.iter().filter(|slot| **slot != NO_SLOT) {
            last_writer.insert(*slot, at);
        }
    }
    let mut table = Vec::new();
    let meta = drafts
        .iter()
        .zip(wakes)
        .map(|(draft, mut wake)| {
            wake.sort_unstable();
            wake.dedup();
            StepMeta {
                wake: span(&mut table, &wake),
                inputs: span(&mut table, &draft.reads),
                outputs: span(&mut table, &draft.writes),
                always: draft.always,
                may_pend: draft.may_pend,
                recovery: draft.recovery,
                fire: draft.fire,
                required: span(&mut table, &draft.required),
                reuse: draft.reuse,
            }
        })
        .collect();
    (meta, table)
}

/// The sorted port table. Interned, so loading the same graph again adds nothing.
/// What each slot's values are. A compiled step doesn't know these numbers, so the runner writes
/// them on what the step publishes.
pub(crate) fn slot_stamps(stitched: &Stitched) -> Vec<SlotStamp> {
    stitched
        .slots
        .iter()
        .map(|info| SlotStamp {
            ty: TypeIndex(info.ty.unwrap_or(0)),
            space: SpaceIndex(info.space as u16),
        })
        .collect()
}
