//! Assign, form, compile; when a backend refuses, take that choice away and go again.

use daedalus_backend::{Compiled, Refusal};
use daedalus_graph::Lit;
use daedalus_made::recipe::RegionRecipe;
use daedalus_types::NodeIndex;

use super::compile::{Compiling, check_contract, region_recipe};
use super::form::{form, rank};
use super::{CompiledRegion, Formed, Input, RegionError, Regions, rules};
use crate::assign::{self, Assignment, Removed};
use crate::stitch::transfers::route;

fn discard(compiled: Compiled) {
    if let Compiled::Steps(steps) = compiled {
        for unit in steps {
            unit.step.discard();
        }
    }
}

/// The nodes a refusal names, checked against its region.
fn refused_nodes(
    refusal: &Refusal,
    formed: &Formed,
    region: u32,
    backend: &str,
) -> Result<Vec<u32>, RegionError> {
    if refusal.nodes.is_empty() {
        return Ok(formed.nodes.clone());
    }
    let mut nodes = Vec::with_capacity(refusal.nodes.len());
    for &NodeIndex(node) in &refusal.nodes {
        if !formed.nodes.contains(&node) {
            return Err(RegionError::BackendContract {
                backend: backend.to_string(),
                region,
                rule: "refusal",
                detail: format!("refused node {node}, which isn't in the region"),
            });
        }
        nodes.push(node);
    }
    Ok(nodes)
}

/// `reason` with the reader of each output it names (`output `<port>` of <node>`) that a node
/// outside the region reads, appended as `read by <node>.<port>`: a backend knows its own nodes,
/// not who reads them, so a refused edge across the region's border is named from both ends.
/// A node is named by its label, or by its id when it has none.
fn with_readers(graph: &crate::solve::Graph, region: &Formed, reason: &str) -> String {
    let name = |node: u32| {
        let doc = &graph.nodes[node as usize].doc;
        doc.label.clone().unwrap_or_else(|| doc.id.clone())
    };
    let readers: Vec<String> = graph
        .edges
        .iter()
        .filter(|edge| {
            region.nodes.contains(&edge.from.node)
                && !region.nodes.contains(&edge.to.node)
                && reason.contains(&format!(
                    "output `{}` of {}",
                    edge.from.port, graph.nodes[edge.from.node as usize].doc.id
                ))
        })
        .map(|edge| format!("{}.{}", name(edge.to.node), edge.to.port))
        .collect();
    match readers.is_empty() {
        true => reason.to_string(),
        false => format!("{reason}; read by {}", readers.join(", ")),
    }
}

fn discard_all(done: Vec<(RegionRecipe, Compiled)>) {
    done.into_iter().for_each(|(_, compiled)| discard(compiled));
}

/// Whether `text` holds `word` as a word of its own, not inside a longer name.
fn names(text: &str, word: &str) -> bool {
    let part = |c: char| c.is_alphanumeric() || c == '_';
    !word.is_empty()
        && text.match_indices(word).any(|(at, _)| {
            !text[..at].chars().next_back().is_some_and(part)
                && !text[at + word.len()..].chars().next().is_some_and(part)
        })
}

/// A constant as a graph's author would write it: `2`, `0.6`, `"replicate"`, `[1, 2]`,
/// `{high: "plenty"}`, `Some(3)`.
fn shown(value: &Lit) -> String {
    let all = |values: &mut dyn Iterator<Item = String>| values.collect::<Vec<_>>().join(", ");
    match value {
        Lit::Unit => "()".to_string(),
        Lit::Bool(value) => value.to_string(),
        Lit::Int(value) => value.to_string(),
        Lit::Float(value) => value.to_string(),
        Lit::Str(value) => format!("{value:?}"),
        Lit::Bytes(bytes) => {
            let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("0x{hex}")
        }
        Lit::List(values) => format!("[{}]", all(&mut values.iter().map(shown))),
        Lit::Struct(fields) => format!(
            "{{{}}}",
            all(&mut fields
                .iter()
                .map(|field| format!("{}: {}", field.name, shown(&field.value))))
        ),
        Lit::Enum {
            name,
            payload: None,
        } => name.clone(),
        Lit::Enum {
            name,
            payload: Some(payload),
        } => format!("{name}({})", shown(payload)),
    }
}

/// `reason`, refusing one node, with where that node is in the graph and each constant it was
/// given that the reason names: `(graph node 1, given `border` = "replicate")`. A backend's
/// reason names a parameter, not the value the graph gave it, nor which of two nodes of one id.
fn on_node(graph: &crate::solve::Graph, node: u32, reason: &str) -> String {
    let given: Vec<String> = graph.nodes[node as usize]
        .consts
        .iter()
        .filter(|(name, _)| names(reason, name))
        .map(|(name, value)| format!("`{name}` = {}", shown(value)))
        .collect();
    match given.is_empty() {
        true => format!("{reason} (graph node {node})"),
        false => format!("{reason} (graph node {node}, given {})", given.join(", ")),
    }
}

/// The nodes of a region its backend refused whole that it refuses alone, each with its own
/// reason. A refusal of a whole region says what is wrong but not where, and the planner would
/// otherwise take every node of it off the backend, each blamed for the one at fault. So each
/// node is compiled alone, on the same backend, its neighbours placed as they are. None when
/// every node compiles alone: the fault is in the nodes together, and the whole region goes.
fn refused_alone(
    input: &Input<'_>,
    cx: &Compiling<'_>,
    assignment: &Assignment,
    region: &Formed,
) -> Option<Vec<(u32, String)>> {
    if region.nodes.len() < 2 {
        return None;
    }
    let (apart, _) = form(input.graph, assignment, &region.nodes);
    let routing = route(input.graph, &apart, input.backends, input.registry).ok()?;
    let backend = input.backends[rank(region.backend)];
    let mut refused = Vec::new();
    for (at, one) in apart.iter().enumerate() {
        let [node] = one.nodes[..] else {
            continue;
        };
        if !region.nodes.contains(&node) {
            continue;
        }
        let recipe = region_recipe(
            cx,
            one,
            backend,
            &routing.incoming_of(at),
            &routing.placed_of(&one.outputs),
            &routing.read_in_of(&one.inputs),
        );
        match recipe.compile_with_wire_outputs(
            input.backends,
            input.registry,
            input.types.exprs(),
            input.wire_outputs,
        ) {
            Ok(compiled) => discard(compiled),
            Err(refusal) => refused.push((node, with_readers(input.graph, one, &refusal.reason))),
        }
    }
    (!refused.is_empty()).then_some(refused)
}

pub fn build(input: &Input<'_>) -> Result<Regions, RegionError> {
    let Input {
        graph,
        registry,
        backends,
        types,
        budget,
        merge_allowed,
        freeze_params,
        fifo_capacity,
        wire_outputs,
    } = *input;
    let mut removed = Removed::new();
    let mut rounds = 0;
    loop {
        rounds += 1;
        let assignment = assign::assign(&assign::Input {
            graph,
            registry,
            backends,
            types,
            budget,
            removed: &removed,
        })
        .map_err(RegionError::Assign)?;
        let (formed, rates) = form(graph, &assignment, &[]);
        for (region, one) in formed.iter().enumerate() {
            if let Err(rule) = rules::check(graph, &one.nodes) {
                return Err(RegionError::RuleBroken {
                    rule,
                    region: region as u32,
                });
            }
        }
        let routing = route(graph, &formed, backends, registry).map_err(RegionError::Stitch)?;
        let cx = Compiling {
            graph,
            backends,
            registry,
            assignment: &assignment,
            merge_allowed,
            freeze_params,
            fifo_capacity,
        };
        let mut done = Vec::with_capacity(formed.len());
        let mut refusals = Vec::new();
        let mut failure = None;
        for (region, one) in formed.iter().enumerate() {
            let backend = backends[rank(one.backend)];
            let placed = routing.placed_of(&one.outputs);
            let recipe = region_recipe(
                &cx,
                one,
                backend,
                &routing.incoming_of(region),
                &placed,
                &routing.read_in_of(&one.inputs),
            );
            match recipe.compile_with_wire_outputs(backends, registry, types.exprs(), wire_outputs)
            {
                Ok(compiled) => {
                    if let Err(error) = check_contract(one, region as u32, backend.id(), &compiled)
                    {
                        failure.get_or_insert(error);
                    }
                    done.push((recipe, compiled));
                }
                Err(refusal) => refusals.push((region, refusal)),
            }
        }
        if let Some(error) = failure {
            discard_all(done);
            return Err(error);
        }
        if refusals.is_empty() {
            let regions = formed
                .into_iter()
                .zip(done)
                .map(|(formed, (recipe, compiled))| CompiledRegion {
                    formed,
                    compiled,
                    recipe,
                })
                .collect();
            return Ok(Regions {
                assignment,
                regions,
                rates,
                rounds,
                routing,
            });
        }
        discard_all(done);
        for (region, refusal) in &refusals {
            let one = &formed[*region];
            let name = backends[rank(one.backend)].id();
            let blamed = match refusal.nodes.is_empty() {
                true => refused_alone(input, &cx, &assignment, one),
                false => None,
            };
            let refused: Vec<(u32, String)> = match blamed {
                Some(blamed) => blamed
                    .into_iter()
                    .map(|(node, reason)| (node, on_node(graph, node, &reason)))
                    .collect(),
                None => {
                    let reason = with_readers(graph, one, &refusal.reason);
                    let nodes = refused_nodes(refusal, one, *region as u32, name)?;
                    let alone = nodes.len() == 1;
                    nodes
                        .into_iter()
                        .map(|node| match alone {
                            true => (node, on_node(graph, node, &reason)),
                            false => (node, reason.clone()),
                        })
                        .collect()
                }
            };
            for (node, reason) in refused {
                let solved = &graph.nodes[node as usize];
                if solved.doc.backend.is_some() {
                    return Err(RegionError::ForcedRefused {
                        node: solved.doc.id.clone(),
                        backend: name.to_string(),
                        reason,
                    });
                }
                removed.insert((node, one.backend.0), reason);
            }
        }
    }
}
