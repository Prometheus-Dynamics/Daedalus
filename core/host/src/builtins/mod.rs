//! Built-in generic runtime nodes and backend (`daedalus.builtin`).
//!
//! Provides zero-duplicate-compute inter-pipeline pub/sub (`daedalus:pipeline.publish`,
//! `daedalus:pipeline.subscribe`), generic JSON serialization (`daedalus:data.to_json`), and
//! conditional routing (`daedalus:logic.{switch,gate,coalesce,compare}`).

#![cfg(feature = "listen")]

mod decls;
pub(crate) mod json;
mod steps;

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::string::String;
use std::sync::{Arc, Mutex, PoisonError};
use std::vec;
use std::vec::Vec;

use daedalus_abi::Step;
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_graph::Lit;
use daedalus_types::{NodeIndex, PortIndex, TypeExpr};

pub use decls::{
    ALL_BUILTIN_NODES, NODE_DATA_TO_JSON, NODE_LOGIC_COALESCE, NODE_LOGIC_COMPARE, NODE_LOGIC_GATE,
    NODE_LOGIC_SWITCH, NODE_PIPELINE_PUBLISH, NODE_PIPELINE_SUBSCRIBE, register_builtins,
    register_topic_nodes,
};

use crate::channel_bus::ChannelBus;
use crate::listen::WireCodecs;
use json::CompareOp;
use steps::{
    CoalesceStep, CompareStep, GateStep, PublishStep, SubscribeStep, SwitchStep, ToJsonStep,
    ZERO_INLINE,
};

/// Backend identifier for built-in runtime nodes.
pub const BUILTIN_BACKEND_ID: &str = "daedalus.builtin";

const SPACE_CPU_HOST: &str = "cpu.host";
const SPACE_PLUGIN_HOST: &str = "plugin.host";
const SPACE_CPU_WIRE: &str = "cpu.wire";

/// Backend that compiles and executes built-in runtime nodes in-process.
pub struct BuiltinBackend {
    bus: Arc<ChannelBus>,
    codecs: Arc<WireCodecs>,
    active_graph: Mutex<String>,
    topic_publish_ids: Vec<String>,
    topic_subscribe_ids: Vec<String>,
}

impl BuiltinBackend {
    pub fn new(bus: Arc<ChannelBus>, codecs: Arc<WireCodecs>) -> Arc<BuiltinBackend> {
        Self::with_topic_aliases(bus, codecs, Vec::new(), Vec::new())
    }

    pub fn with_topic_aliases(
        bus: Arc<ChannelBus>,
        codecs: Arc<WireCodecs>,
        topic_publish_ids: Vec<String>,
        topic_subscribe_ids: Vec<String>,
    ) -> Arc<BuiltinBackend> {
        Arc::new(BuiltinBackend {
            bus,
            codecs,
            active_graph: Mutex::new(String::from("default")),
            topic_publish_ids,
            topic_subscribe_ids,
        })
    }

    /// Sets the name of the graph currently being planned/bound so `daedalus:pipeline.publish`
    /// publishes under `<graph>.<channel>`.
    pub fn set_active_graph(&self, name: &str) {
        let mut guard = self
            .active_graph
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.clear();
        guard.push_str(name);
    }

    fn current_graph(&self) -> String {
        self.active_graph
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

fn resolve_topic(graph: &str, raw: &str) -> String {
    if raw.contains('/') || raw.contains('.') {
        String::from(raw)
    } else if graph.is_empty() {
        std::format!("vision.{raw}")
    } else {
        std::format!("vision.{graph}.{raw}")
    }
}

fn const_str(cx: &CompileCx<'_>, node: NodeIndex, port: &str, default: &str) -> String {
    cx.consts
        .iter()
        .find(|c| c.node == node && c.port == port)
        .and_then(|c| match c.value {
            Lit::Str(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_else(|| String::from(default))
}

fn const_bool(cx: &CompileCx<'_>, node: NodeIndex, port: &str, default: bool) -> bool {
    cx.consts
        .iter()
        .find(|c| c.node == node && c.port == port)
        .and_then(|c| match c.value {
            Lit::Bool(b) => Some(*b),
            _ => None,
        })
        .unwrap_or(default)
}

fn const_u32(cx: &CompileCx<'_>, node: NodeIndex, port: &str, default: u32) -> u32 {
    cx.consts
        .iter()
        .find(|c| c.node == node && c.port == port)
        .and_then(|c| match c.value {
            Lit::Int(v) => u32::try_from(*v).ok(),
            _ => None,
        })
        .unwrap_or(default)
}

/// Topologically orders `region.nodes` using `cx.edges` so producers precede consumers.
fn topo_nodes(region: &Region<'_>, cx: &CompileCx<'_>) -> Vec<NodeIndex> {
    let nodes = region.nodes;
    let mut placed = vec![false; nodes.len()];
    let mut order = Vec::with_capacity(nodes.len());
    let mut deps: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); nodes.len()];
    for edge in cx.edges {
        if let (Some(from), Some(to)) = (
            nodes.iter().position(|n| *n == edge.from.node),
            nodes.iter().position(|n| *n == edge.to.node),
        ) && from != to
        {
            deps[to].insert(from);
        }
    }
    while order.len() < nodes.len() {
        let Some(next) =
            (0..nodes.len()).find(|&i| !placed[i] && deps[i].iter().all(|&d| placed[d]))
        else {
            for (i, &node) in nodes.iter().enumerate() {
                if !placed[i] {
                    order.push(node);
                }
            }
            break;
        };
        placed[next] = true;
        order.push(nodes[next]);
    }
    order
}

impl Backend for BuiltinBackend {
    fn id(&self) -> &str {
        BUILTIN_BACKEND_ID
    }

    /// Declares host memory spaces matching CPU, plugins, and workers so built-in nodes compose
    /// with zero unnecessary copies or transfers.
    fn memory(&self) -> Vec<MemorySpace> {
        vec![
            MemorySpace {
                id: Cow::Borrowed(SPACE_CPU_HOST),
                kind: SpaceKind::Host,
                readable: true,
            },
            MemorySpace {
                id: Cow::Borrowed(SPACE_PLUGIN_HOST),
                kind: SpaceKind::Host,
                readable: true,
            },
            MemorySpace {
                id: Cow::Borrowed(SPACE_CPU_WIRE),
                kind: SpaceKind::Host,
                readable: true,
            },
        ]
    }

    fn placements(&self) -> Vec<Cow<'static, str>> {
        vec![
            Cow::Borrowed(SPACE_PLUGIN_HOST),
            Cow::Borrowed(SPACE_CPU_WIRE),
        ]
    }

    fn transfers(&self) -> Vec<Transfer> {
        Vec::new()
    }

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
        let types: Arc<[TypeExpr]> = Arc::from(cx.types);
        let graph = self.current_graph();
        let mut units = Vec::with_capacity(region.nodes.len());
        for node in topo_nodes(region, cx) {
            let Some(body) = cx.bodies.iter().find(|b| b.node == node) else {
                return Err(Refusal::whole_region("missing node body in region"));
            };
            let input_count = usize::from(body.inputs);
            let reads: Vec<PortRef> = (0..body.inputs)
                .map(|p| PortRef {
                    node,
                    port: PortIndex(p),
                })
                .collect();
            let writes: Vec<PortRef> = (0..body.outputs)
                .map(|p| PortRef {
                    node,
                    port: PortIndex(p),
                })
                .collect();
            let is_topic_pub = self.topic_publish_ids.iter().any(|id| id == body.id);
            let is_topic_sub = self.topic_subscribe_ids.iter().any(|id| id == body.id);
            let step = match body.id {
                NODE_PIPELINE_PUBLISH => {
                    let topic_const = const_str(cx, node, "topic", "");
                    let channel = const_str(cx, node, "channel", "out");
                    let topic = if !topic_const.is_empty() {
                        resolve_topic(&graph, &topic_const)
                    } else if graph.is_empty() {
                        channel.clone()
                    } else {
                        std::format!("{graph}.{channel}")
                    };
                    let slot = self.bus.slot(&topic, "");
                    Step::boxed(PublishStep {
                        slot,
                        graph: graph.clone(),
                        channel,
                        types: Arc::clone(&types),
                        cached_type: None,
                        input_count,
                    })
                }
                _ if is_topic_pub => {
                    let topic_explicit = cx
                        .consts
                        .iter()
                        .find(|c| c.node == node && c.port == "topic")
                        .and_then(|c| match c.value {
                            Lit::Str(s) if !s.is_empty() => Some(s.clone()),
                            _ => None,
                        });
                    let channel_const = const_str(cx, node, "channel", "");
                    let raw = match (topic_explicit, channel_const.is_empty()) {
                        (Some(t), _) if t != "out" || channel_const.is_empty() => t,
                        (_, false) => channel_const.clone(),
                        _ => String::from("out"),
                    };
                    let topic = resolve_topic(&graph, &raw);
                    let slot = self.bus.slot(&topic, "");
                    Step::boxed(PublishStep {
                        slot,
                        graph: graph.clone(),
                        channel: raw,
                        types: Arc::clone(&types),
                        cached_type: None,
                        input_count,
                    })
                }
                NODE_PIPELINE_SUBSCRIBE => {
                    let topic_const = const_str(cx, node, "topic", "");
                    let peer = const_str(cx, node, "peer", "");
                    let topic = if !topic_const.is_empty() {
                        topic_const
                    } else {
                        let source_pipeline = const_str(cx, node, "source_pipeline", "");
                        let channel = const_str(cx, node, "channel", "out");
                        if source_pipeline.is_empty() {
                            channel
                        } else {
                            std::format!("{source_pipeline}.{channel}")
                        }
                    };
                    let slot = self.bus.slot(&topic, &peer);
                    Step::boxed(SubscribeStep {
                        slot,
                        max_age_ms: const_u32(cx, node, "max_age_ms", 500),
                        wait_ms: const_u32(cx, node, "wait_ms", 0).min(5000),
                        last_seq: 0,
                        input_count,
                        out_value_inline: ZERO_INLINE,
                        out_avail_inline: ZERO_INLINE,
                        out_age_inline: ZERO_INLINE,
                    })
                }
                _ if is_topic_sub => {
                    let topic_const = const_str(cx, node, "topic", "");
                    let peer = const_str(cx, node, "peer", "");
                    let topic = if !topic_const.is_empty() {
                        topic_const
                    } else {
                        let source_pipeline = const_str(cx, node, "source_pipeline", "");
                        let channel = const_str(cx, node, "channel", "out");
                        if source_pipeline.is_empty() {
                            channel
                        } else {
                            std::format!("{source_pipeline}.{channel}")
                        }
                    };
                    let slot = self.bus.slot(&topic, &peer);
                    Step::boxed(SubscribeStep {
                        slot,
                        max_age_ms: const_u32(cx, node, "max_age_ms", 500),
                        wait_ms: const_u32(cx, node, "wait_ms", 0).min(5000),
                        last_seq: 0,
                        input_count,
                        out_value_inline: ZERO_INLINE,
                        out_avail_inline: ZERO_INLINE,
                        out_age_inline: ZERO_INLINE,
                    })
                }
                NODE_DATA_TO_JSON => Step::boxed(ToJsonStep {
                    pretty: const_bool(cx, node, "pretty", false),
                    types: Arc::clone(&types),
                    codecs: Arc::clone(&self.codecs),
                    input_count,
                }),
                NODE_LOGIC_SWITCH => Step::boxed(SwitchStep { input_count }),
                NODE_LOGIC_GATE => Step::boxed(GateStep { input_count }),
                NODE_LOGIC_COALESCE => Step::boxed(CoalesceStep {
                    types: Arc::clone(&types),
                    codecs: Arc::clone(&self.codecs),
                    input_count,
                    out_flag_inline: ZERO_INLINE,
                }),
                NODE_LOGIC_COMPARE => {
                    let op_text = const_str(cx, node, "op", "eq");
                    let Some(op) = CompareOp::parse(&op_text) else {
                        let msg = std::format!("unknown compare operator `{op_text}`");
                        return Err(Refusal::whole_region(&msg));
                    };
                    let const_a = cx
                        .consts
                        .iter()
                        .find(|c| c.node == node && c.port == "a")
                        .map(|c| c.value.clone());
                    let const_b = cx
                        .consts
                        .iter()
                        .find(|c| c.node == node && c.port == "b")
                        .map(|c| c.value.clone());
                    Step::boxed(CompareStep {
                        op,
                        const_a,
                        const_b,
                        types: Arc::clone(&types),
                        codecs: Arc::clone(&self.codecs),
                        input_count,
                        out_inline: ZERO_INLINE,
                    })
                }
                other => {
                    let msg = std::format!("builtin backend does not serve `{other}`");
                    return Err(Refusal::whole_region(&msg));
                }
            };
            units.push(StepUnit {
                step,
                info: UnitInfo {
                    covers: vec![node],
                    reads,
                    writes,
                    absorbed: Vec::new(),
                    may_pend: false,
                    decodes: Vec::new(),
                    ..Default::default()
                },
                patch: None,
            });
        }
        Ok(Compiled::Steps(units))
    }
}
