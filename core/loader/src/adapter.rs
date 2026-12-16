//! A plugin's backend as the planner's `Backend`: what a host puts in the list it plans with.

use std::sync::Arc;
#[cfg(not(daedalus_abi_baseline))]
use std::sync::Mutex;

use std::borrow::Cow;

use daedalus_abi::{BoundaryPort, InnerEdgeC, OwnedStep, SlotState, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{
    CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, Repatch, SpaceKind,
    StepUnit, Transfer, TransferCost, UnitInfo,
};
use daedalus_types::{NodeIndex, PortIndex};

use crate::codec::{Codec, Direction};
use crate::convert::{Convert, direction_of};
use crate::{ConstIn, Plugin, RegionIn};

/// The memory every plugin backend's values live in. They share it, so a value passes from one
/// plugin's node to another's with no transfer. A value reaches it from a node linked into the
/// host, and leaves it for one, through [`CPU_WIRE`].
pub const PLUGIN_SPACE: &str = "plugin.host";

/// The CPU backend's space whose cells hold their type's wire form: the form a value has when it
/// crosses between a node linked into the host and a plugin's node.
pub const CPU_WIRE: &str = "cpu.wire";

pub const TO_PLUGIN: &str = "plugin.from_cpu_wire";
pub const FROM_PLUGIN: &str = "plugin.to_cpu_wire";

/// The two moves between the CPU backend and the plugin space, for any type. Each hands the
/// cell on as it is: the linked node on one side wrote, or reads, its type's wire form, and a
/// plugin's node reads and writes that form. Nothing is copied by the move.
///
/// From `cpu.host`, where a cell holds a Rust value in the host's memory, only bytes reach a
/// plugin, handed over as they are (see `bytes_move`). Any other value goes through `cpu.wire`;
/// a linked node whose output has no wire form is refused when its step is built, by the node,
/// the output and the type.
fn transfers() -> Vec<Transfer> {
    let entry = |id, from, to| Transfer {
        id,
        key: None,
        from: Cow::Borrowed(from),
        to: Cow::Borrowed(to),
        cost: TransferCost::Handoff,
        make: hand,
    };
    let moves = vec![
        entry(TO_PLUGIN, CPU_WIRE, PLUGIN_SPACE),
        entry(FROM_PLUGIN, PLUGIN_SPACE, CPU_WIRE),
    ];
    #[cfg(not(daedalus_abi_baseline))]
    let moves = {
        let mut moves = moves;
        moves.push(crate::bytes_move::transfer());
        moves
    };
    moves
}

fn hand(_: &CompileCx<'_>) -> Result<Step, Refusal> {
    Ok(Step::boxed(Hand))
}

/// Hands a cell on from one space to the other, as it is: the output is marked to take the
/// input's value by reference, which the runner settles when the step returns.
struct Hand;

impl OwnedStep for Hand {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        let cells = slots.as_mut_slice();
        let [input, out] = cells else {
            cx.fault(None, "a plugin move has one input and one output");
            return StepEnd::Fault;
        };
        if input.state != SlotState::Full as u32 {
            cx.fault(None, "a plugin move was given no value");
            return StepEnd::Fault;
        }
        daedalus_abi::forward(out, 0);
        StepEnd::Done
    }
}

/// One backend of a loaded plugin, as the planner sees it. It keeps the plugin, so the library
/// stays open while a planner or a host holds the backend.
pub struct PluginBackend {
    plugin: Arc<Plugin>,
    index: usize,
    /// The types whose values cross to and from the plugin as foreign handles.
    #[cfg(not(daedalus_abi_baseline))]
    foreign: Vec<daedalus_types::TypeKey>,
    /// Shared foreign-handle types maintained by a [`PluginSet`](crate::PluginSet), checked at
    /// compile time so plugins loaded in any order see foreign types declared by the rest.
    #[cfg(not(daedalus_abi_baseline))]
    shared_foreign: Option<Arc<Mutex<Vec<daedalus_types::TypeKey>>>>,
    /// Room for the decodes a compile reports, when not one for each of the region's inputs.
    decode_room: Option<usize>,
}

impl PluginBackend {
    /// The backend at `index` of `plugin`'s [`Plugin::backends`].
    pub fn new(plugin: Arc<Plugin>, index: usize) -> PluginBackend {
        #[cfg(not(daedalus_abi_baseline))]
        let foreign = plugin.foreign_types().to_vec();
        PluginBackend {
            plugin,
            index,
            #[cfg(not(daedalus_abi_baseline))]
            foreign,
            #[cfg(not(daedalus_abi_baseline))]
            shared_foreign: None,
            decode_room: None,
        }
    }

    /// Attaches a shared foreign-handle list maintained by [`PluginSet`](crate::PluginSet).
    #[cfg(not(daedalus_abi_baseline))]
    pub(crate) fn with_shared_foreign(
        mut self,
        shared: Arc<Mutex<Vec<daedalus_types::TypeKey>>>,
    ) -> PluginBackend {
        self.shared_foreign = Some(shared);
        self
    }

    /// Lends room for `room` decodes when the plugin compiles, in place of one for each of the
    /// region's inputs, which is every one there can be. Those past the room are counted, and
    /// `explain_plan` says how many it does not show.
    #[must_use]
    pub fn with_decode_room(mut self, room: usize) -> PluginBackend {
        self.decode_room = Some(room);
        self
    }

    /// Lists `key` as a type whose values are held by foreign handles
    /// (`daedalus_value::Value::foreign`, `Host::feed_foreign`). Such a value reaches a plugin's
    /// node as it is, by reference, with no copy. A plugin built before foreign cells can't read
    /// one, so a node of it with a port of a listed type is refused when the graph is planned,
    /// naming the node, the port and the type.
    #[cfg(not(daedalus_abi_baseline))]
    #[must_use]
    pub fn with_foreign(mut self, key: daedalus_types::TypeKey) -> PluginBackend {
        if !self.foreign.contains(&key) {
            self.foreign.push(key);
        }
        self
    }

    /// Every backend `plugin` brings, wrapped.
    pub fn all(plugin: &Arc<Plugin>) -> Vec<PluginBackend> {
        (0..plugin.backends().len())
            .map(|index| PluginBackend::new(Arc::clone(plugin), index))
            .collect()
    }

    fn inner(&self) -> &crate::Backend {
        &self.plugin.backends()[self.index]
    }
}

/// A region's ports as the plugin is told them: by the node's place in the region.
fn ports(nodes: &[NodeIndex], refs: impl Iterator<Item = PortRef>) -> Vec<BoundaryPort> {
    let mut ports: Vec<BoundaryPort> = refs
        .filter_map(|port| {
            let at = nodes.iter().position(|node| *node == port.node)?;
            Some(BoundaryPort {
                node: at as u32,
                port: port.port.0,
                reserved: 0,
                type_index: 0,
                slot: 0,
            })
        })
        .collect();
    ports.sort_by_key(|port| (port.node, port.port));
    ports.dedup_by_key(|port| (port.node, port.port));
    ports
}

/// The edges between two of the plugin's nodes whose value no other node reads, with each node
/// named by its place among `theirs`. Such a value may stay in the plugin's own form. An output
/// read by any node that is not the plugin's, here or past the region, crosses for all its
/// readers, and none of its edges is listed.
fn inner_edges(theirs: &[NodeIndex], region: &Region<'_>, cx: &CompileCx<'_>) -> Vec<InnerEdgeC> {
    let place = |node: NodeIndex| theirs.iter().position(|one| *one == node);
    let stays = |from: PortRef| {
        !region.outputs.contains(&from)
            && !cx.wire_outputs.contains(&from)
            && cx
                .edges
                .iter()
                .filter(|edge| edge.from == from)
                .all(|edge| place(edge.to.node).is_some())
    };
    cx.edges
        .iter()
        .filter(|edge| place(edge.from.node).is_some() && stays(edge.from))
        .filter_map(|edge| {
            Some(InnerEdgeC {
                from_node: place(edge.from.node)? as u32,
                to_node: place(edge.to.node)? as u32,
                from_port: edge.from.port.0,
                to_port: edge.to.port.0,
                reserved: 0,
            })
        })
        .collect()
}

impl daedalus_backend::Backend for PluginBackend {
    fn id(&self) -> &str {
        self.inner().id()
    }

    /// A reloaded plugin is another generation, and a plan made with the old one is not reused.
    fn version(&self) -> u64 {
        self.plugin.generation().number()
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: PLUGIN_SPACE.into(),
            kind: SpaceKind::Host,
            readable: true,
        }]
    }

    fn transfers(&self) -> Vec<Transfer> {
        transfers()
    }

    /// An offer carries no node ids, so everything with a body for this backend is taken here.
    /// A node the plugin does not serve is refused when its region is compiled.
    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        offer
            .nodes
            .iter()
            .map(|node| NodeRef {
                node: node.node,
                body: node.body,
            })
            .collect()
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let id_of = |node: &NodeIndex| {
            cx.bodies
                .iter()
                .find(|body| body.node == *node)
                .map_or("", |body| body.id)
        };
        // A codec's conversion is the host's to run, with the codec's own function: the plugin's
        // backend has no step for one. The rest are the plugin's nodes.
        let mut units = Vec::new();
        let mut theirs: Vec<NodeIndex> = Vec::new();
        for node in region.nodes {
            match self.conversion(id_of(node)) {
                Some((codec, direction)) => units.push(conversion_unit(codec, direction, *node)),
                None => theirs.push(*node),
            }
        }
        #[cfg(not(daedalus_abi_baseline))]
        self.refuse_foreign(&theirs, id_of)?;
        if !theirs.is_empty() {
            units.extend(self.compile_theirs(&theirs, region, cx, id_of)?);
        }
        Ok(Compiled::Steps(units))
    }
}

impl PluginBackend {
    /// A plugin built before foreign cells is never given one: a node of it with a port of a type
    /// listed as foreign (`with_foreign`) is refused, by the node, the port and the type. A value
    /// a host port feeds reaches the plugin's space with no move, so the moves alone can't keep it
    /// out.
    #[cfg(not(daedalus_abi_baseline))]
    fn refuse_foreign<'n>(
        &self,
        theirs: &[NodeIndex],
        id_of: impl Fn(&NodeIndex) -> &'n str,
    ) -> Result<(), Refusal> {
        if self.inner().knows_foreign() {
            return Ok(());
        }
        let shared = self
            .shared_foreign
            .as_ref()
            .map(|list| list.lock().unwrap_or_else(|e| e.into_inner()).clone())
            .unwrap_or_default();
        if self.foreign.is_empty() && shared.is_empty() {
            return Ok(());
        }
        for node in theirs {
            let id = id_of(node);
            let Some(decl) = self.plugin.nodes().iter().find(|decl| decl.id == id) else {
                continue;
            };
            for port in decl.inputs.iter().chain(&decl.outputs) {
                let daedalus_registry::TypeRef::Key(key) = &port.ty else {
                    continue;
                };
                if self.foreign.contains(key) || shared.contains(key) {
                    let reason = format!(
                        "{id}.{}: its type `{}` is held by foreign handles, and the plugin was \
                         built before foreign cells; build it again",
                        port.name,
                        key.as_str()
                    );
                    return Err(Refusal::new(vec![*node], &reason));
                }
            }
        }
        Ok(())
    }
}

/// A conversion node as a unit: one input, one output, run by the host.
fn conversion_unit(codec: &Codec, direction: Direction, node: NodeIndex) -> StepUnit {
    let port = PortRef {
        node,
        port: PortIndex(0),
    };
    StepUnit {
        step: Step::boxed(Convert::new(codec.clone(), direction, node.0)),
        info: UnitInfo {
            covers: vec![node],
            reads: vec![port],
            writes: vec![port],
            absorbed: Vec::new(),
            may_pend: false,
            decodes: Vec::new(),
            ..Default::default()
        },
        patch: None,
    }
}

impl PluginBackend {
    /// Which of the plugin's codecs' conversions the node `id` is, if it is one.
    fn conversion(&self, id: &str) -> Option<(&Codec, Direction)> {
        let codecs = self.plugin.codecs().iter();
        codecs
            .filter_map(|codec| Some((codec, direction_of(codec, id)?)))
            .next()
    }

    /// Compiles the plugin's own nodes of a region, `theirs`, through its backend.
    fn compile_theirs<'a>(
        &self,
        theirs: &[NodeIndex],
        region: &Region<'_>,
        cx: &CompileCx<'a>,
        id_of: impl Fn(&NodeIndex) -> &'a str,
    ) -> Result<Vec<StepUnit>, Refusal> {
        let ids: Vec<&str> = theirs.iter().map(id_of).collect();
        // A plugin's steps are one a node, so each node's ports are named: the region's
        // boundary, and both ends of every edge inside it. Every declared input and output a node
        // has is named, wired or not, so a step finds input `k` and output `j` at their declared
        // positions: an input given a constant or left unwired, or an unwired output on a
        // multi-output node, has its cell too.
        let declared_inputs = cx
            .bodies
            .iter()
            .filter(|body| theirs.contains(&body.node))
            .flat_map(|body| {
                (0..body.inputs).map(|port| PortRef {
                    node: body.node,
                    port: PortIndex(port),
                })
            });
        let declared_outputs = cx
            .bodies
            .iter()
            .filter(|body| theirs.contains(&body.node))
            .flat_map(|body| {
                (0..body.outputs).map(|port| PortRef {
                    node: body.node,
                    port: PortIndex(port),
                })
            });
        let inputs = ports(
            theirs,
            region
                .inputs
                .iter()
                .copied()
                .chain(cx.edges.iter().map(|edge| edge.to))
                .chain(declared_inputs),
        );
        let outputs = ports(
            theirs,
            region
                .outputs
                .iter()
                .copied()
                .chain(cx.edges.iter().map(|edge| edge.from))
                .chain(declared_outputs),
        );
        // The constants the graph gives these nodes, each as a stored plan keeps it, with the
        // node named by its place among those the plugin is given.
        let mut values = Vec::new();
        for one in cx.consts {
            let Some(place) = theirs.iter().position(|node| *node == one.node) else {
                continue;
            };
            let bytes = daedalus_made::lit_bytes(one.value)
                .map_err(|error| Refusal::new(vec![one.node], &error.to_string()))?;
            values.push((place as u32, one.port, bytes));
        }
        let consts: Vec<ConstIn<'_>> = values
            .iter()
            .map(|(node, port, value)| ConstIn {
                node: *node,
                port,
                value,
            })
            .collect();
        let inner = inner_edges(theirs, region, cx);
        let view = RegionIn {
            nodes: &ids,
            inputs: &inputs,
            outputs: &outputs,
            consts: &consts,
            inner: &inner,
        };
        let backend = self.inner();
        let takes = backend
            .can_take(&view)
            .map_err(|error| Refusal::new(Vec::new(), &error.to_string()))?;
        let refused: Vec<NodeIndex> = theirs
            .iter()
            .zip(&takes)
            .filter(|(_, takes)| !**takes)
            .map(|(node, _)| *node)
            .collect();
        if !refused.is_empty() {
            return Err(Refusal::new(
                refused,
                &format!("plugin backend `{}` does not serve this node", backend.id()),
            ));
        }
        let mut units = backend
            .compile_numbered(&view, self.decode_room.unwrap_or(view.inputs.len()), theirs)
            .map_err(|error| Refusal::new(Vec::new(), &error.to_string()))?;
        // The loader numbers nodes by their place among those it was given. The planner wants
        // its own. Only inputs with an incoming edge can actually read from `cpu.wire`: unwired
        // `NodeDoc.consts` and unwired optional inputs never cross the wire and must not report a
        // `boundary_copy` decode.
        let mut wired_inputs: Vec<PortRef> = region
            .inputs
            .iter()
            .copied()
            .chain(cx.edges.iter().map(|edge| edge.to))
            .collect();
        wired_inputs.sort_unstable();
        wired_inputs.dedup();
        let graph_node = |local: NodeIndex| theirs.get(local.0 as usize).copied().unwrap_or(local);
        for unit in &mut units {
            for node in &mut unit.info.covers {
                *node = graph_node(*node);
            }
            for port in unit.info.reads.iter_mut().chain(&mut unit.info.writes) {
                port.node = graph_node(port.node);
            }
            for decode in &mut unit.info.decodes {
                decode.input.node = graph_node(decode.input.node);
            }
            unit.info
                .decodes
                .retain(|decode| wired_inputs.binary_search(&decode.input).is_ok());
        }
        // A patch is offered by the planner's node number; one way in shared by several units
        // stays one.
        let mut renumbered: Vec<(Arc<dyn Repatch>, Arc<dyn Repatch>)> = Vec::new();
        for patch in units.iter_mut().filter_map(|unit| unit.patch.as_mut()) {
            let known = renumbered.iter().find(|(from, _)| Arc::ptr_eq(from, patch));
            let to = match known {
                Some((_, to)) => Arc::clone(to),
                None => {
                    let to: Arc<dyn Repatch> = Arc::new(crate::patch::Renumbered {
                        inner: Arc::clone(patch),
                        theirs: theirs.to_vec(),
                    });
                    renumbered.push((Arc::clone(patch), Arc::clone(&to)));
                    to
                }
            };
            *patch = to;
        }
        Ok(units)
    }
}
