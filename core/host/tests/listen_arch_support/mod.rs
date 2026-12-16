//! Support fixtures (test backend, registry, and graph helpers) for `listen_architecture.rs`.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use daedalus_abi::{OwnedStep, SlotState, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_client::protocol::TypedValue;
use daedalus_client::{Client, Endpoint, Options, WireType, WireValue};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, Lit, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::listen::{Listener, ServiceHost, WireCodecs};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_runner::{INLINE_BYTES, put_shared, read_inline, write_inline};
use daedalus_types::{Field, PortIndex, Scalar, SpaceIndex, TypeExpr, TypeIndex, TypeKey};
use daedalus_wire::codec::Writer;
use daedalus_wire::{Schema, encode_bare};

struct ComputeBackend {
    calls: Arc<AtomicUsize>,
}

struct DoubleStep {
    calls: Arc<AtomicUsize>,
    out: [u8; INLINE_BYTES],
}

impl OwnedStep for DoubleStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(val) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(out) = slots.cell(1) {
            write_inline(&(val * 2), &mut self.out, out);
        }
        StepEnd::Done
    }
}

struct EmitStructStep;

impl OwnedStep for EmitStructStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(score_int) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        let wire_ty = WireType::from_expr(&DET_EXPR);
        let wire_val = WireValue::Struct(vec![
            WireValue::String("target".to_owned()),
            WireValue::F32(score_int as f32 / 10.0),
            WireValue::List(vec![WireValue::U32(1), WireValue::U32(score_int)]),
        ]);
        let mut w = Writer::new();
        encode_bare(&wire_ty, &wire_val, &Schema::new(), &mut w).expect("encode det");
        if let Some(out) = slots.cell(1) {
            put_shared(out, TypeIndex(0), SpaceIndex(0), Arc::from(w.buf));
        }
        StepEnd::Done
    }
}

struct EmitRasterStep;

impl OwnedStep for EmitRasterStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(seed) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        let wire_ty = WireType::from_expr(&RASTER_EXPR);
        let b = (seed & 0xFF) as u8;
        let raw = vec![b, 0, 0, 255, 0, b, 0, 255, 0, 0, b, 255, b, b, b, 255];
        let wire_val = WireValue::Struct(vec![
            WireValue::U32(2),
            WireValue::U32(2),
            WireValue::Bytes(raw),
        ]);
        let mut w = Writer::new();
        encode_bare(&wire_ty, &wire_val, &Schema::new(), &mut w).expect("encode raster");
        if let Some(out) = slots.cell(1) {
            put_shared(out, TypeIndex(0), SpaceIndex(0), Arc::from(w.buf));
        }
        StepEnd::Done
    }
}

struct PassThroughStep;

impl OwnedStep for PassThroughStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let slice = slots.as_mut_slice();
        if slice.len() < 2 || slice[0].state != SlotState::Full as u32 {
            return StepEnd::Skipped;
        }
        let (inputs, outputs) = slice.split_at_mut(1);
        daedalus_runner::hand_on(&mut inputs[0], &mut outputs[0]);
        StepEnd::Done
    }
}

const DET_EXPR: TypeExpr = TypeExpr::Struct(&[
    Field {
        name: "label",
        ty: TypeExpr::Scalar(Scalar::String),
    },
    Field {
        name: "score",
        ty: TypeExpr::Scalar(Scalar::F32),
    },
    Field {
        name: "tags",
        ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::U32)),
    },
]);

const RASTER_EXPR: TypeExpr = TypeExpr::Struct(&[
    Field {
        name: "width",
        ty: TypeExpr::Scalar(Scalar::U32),
    },
    Field {
        name: "height",
        ty: TypeExpr::Scalar(Scalar::U32),
    },
    Field {
        name: "data",
        ty: TypeExpr::Scalar(Scalar::Bytes),
    },
]);

fn det_key() -> TypeKey {
    TypeKey::new("arch.det")
}

fn raster_key() -> TypeKey {
    TypeKey::new("arch.raster")
}

impl Backend for ComputeBackend {
    fn id(&self) -> &str {
        "arch.cpu"
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: Cow::Borrowed("cpu.host"),
            kind: SpaceKind::Host,
            readable: true,
        }]
    }

    fn transfers(&self) -> Vec<Transfer> {
        Vec::new()
    }

    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        offer
            .nodes
            .iter()
            .map(|n| NodeRef {
                node: n.node,
                body: n.body,
            })
            .collect()
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let mut units = Vec::with_capacity(region.nodes.len());
        for &node in region.nodes {
            let body = cx
                .bodies
                .iter()
                .find(|b| b.node == node)
                .ok_or_else(|| Refusal::whole_region("missing body"))?;
            let step = match body.id {
                "arch.compute" => Step::boxed(DoubleStep {
                    calls: Arc::clone(&self.calls),
                    out: [0; INLINE_BYTES],
                }),
                "arch.emit_det" => Step::boxed(EmitStructStep),
                "arch.emit_raster" => Step::boxed(EmitRasterStep),
                "arch.pass_raster" => Step::boxed(PassThroughStep),
                other => {
                    let msg = format!("unknown arch node `{other}`");
                    return Err(Refusal::whole_region(&msg));
                }
            };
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

fn arch_registry() -> Registry {
    let mut reg = Registry::new();

    let mut add = |id: &str,
                   in_ty: TypeRef,
                   in_expr: Option<TypeExpr>,
                   out_ty: TypeRef,
                   out_expr: Option<TypeExpr>| {
        let mut p_in = OwnedPort::new("in", in_ty);
        p_in.expr = in_expr;
        let mut p_out = OwnedPort::new("out", out_ty);
        p_out.expr = out_expr;
        let decl = OwnedDecl::new(
            id,
            "arch.cpu",
            vec![p_in],
            vec![p_out],
            OwnedBody::text("arch.cpu", ""),
        );
        reg.register_owned(decl).expect("register decl");
    };
    add(
        "arch.compute",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(Scalar::U32.key()),
        None,
    );
    add(
        "arch.emit_det",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(det_key()),
        Some(DET_EXPR),
    );
    add(
        "arch.emit_raster",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(raster_key()),
        Some(RASTER_EXPR),
    );
    add(
        "arch.pass_raster",
        TypeRef::Key(raster_key()),
        Some(RASTER_EXPR),
        TypeRef::Key(raster_key()),
        Some(RASTER_EXPR),
    );
    reg
}

pub fn start_host() -> (Arc<ServiceHost>, Arc<AtomicUsize>, Listener, Client) {
    let calls = Arc::new(AtomicUsize::new(0));
    let host = ServiceHost::builder(arch_registry())
        .backend(Arc::new(ComputeBackend {
            calls: Arc::clone(&calls),
        }))
        .with_builtins()
        .with_topic_nodes("bus.publish", "bus.subscribe")
        .codecs(WireCodecs::byte_form())
        .build();
    let (listener, addr) = host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (host, calls, listener, client)
}

pub fn bridge(id: &str, ports: &[(&str, &str)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    node.kind = NodeKindDoc::HostBridge;
    for (name, ty) in ports {
        node.port_types.insert((*name).to_owned(), (*ty).to_owned());
    }
    node
}

pub fn node_with_consts(id: &str, consts: &[(&str, Lit)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    for (k, v) in consts {
        node.consts.insert((*k).to_owned(), v.clone());
    }
    node
}

pub fn edge(from_node: u32, from_port: &str, to_node: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from_node,
            port: from_port.to_owned(),
        },
        to: PortRefDoc {
            node: to_node,
            port: to_port.to_owned(),
        },
        policy: EdgePolicyDoc::Fifo,
    }
}

pub fn graph_body(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> GraphBody {
    GraphBody {
        nodes,
        edges,
        ..GraphBody::default()
    }
}

pub fn doc_json(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> String {
    GraphDoc::new(graph_body(nodes, edges))
        .to_json()
        .expect("graph json")
}

pub fn u32_val(v: u32) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(v))
}

pub fn bool_val(v: bool) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::Bool), WireValue::Bool(v))
}
