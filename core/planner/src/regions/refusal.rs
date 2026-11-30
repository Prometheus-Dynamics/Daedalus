//! Assign, form, compile; when a backend refuses, take that choice away and go again.

use daedalus_backend::{Compiled, Refusal};
use daedalus_made::recipe::RegionRecipe;
use daedalus_types::NodeIndex;

use super::compile::{Compiling, check_contract, region_recipe};
use super::form::{form, rank};
use super::{CompiledRegion, Formed, Input, RegionError, Regions, rules};
use crate::assign::{self, Removed};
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
        let (formed, rates) = form(graph, &assignment);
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
            match recipe.compile(backends, registry, types.exprs()) {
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
            let reason = with_readers(graph, one, &refusal.reason);
            for node in refused_nodes(refusal, one, *region as u32, name)? {
                let solved = &graph.nodes[node as usize];
                if solved.doc.backend.is_some() {
                    return Err(RegionError::ForcedRefused {
                        node: solved.doc.id.clone(),
                        backend: name.to_string(),
                        reason: reason.clone(),
                    });
                }
                removed.insert((node, one.backend.0), reason.clone());
            }
        }
    }
}
