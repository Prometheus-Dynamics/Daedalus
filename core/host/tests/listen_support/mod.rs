//! A backend, a registry and graphs for the listener tests. A core crate can't use a real
//! backend, so this one is written here, without `unsafe`, on `OwnedStep`.

#![allow(dead_code)] // Each test uses part of this module.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use daedalus_abi::{OwnedStep, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::listen::{ListenOptions, PluginLoader, ServiceHost};
use daedalus_registry::{
    MetricUnit, OwnedBody, OwnedDecl, OwnedMetric, OwnedPort, Registry, TypeRef,
};
use daedalus_runner::{
    INLINE_BYTES, put_inline, put_shared, put_typed, read_inline, skip_cancelled, take_typed,
    write_inline,
};
use daedalus_types::{Scalar, SpaceIndex, TypeIndex, TypeKey};
use daedalus_wire::service::{
    ClientMsg, Op, PluginInfo, PluginOut, Request, ServerMsg, ServiceHello, TypedValue,
};
use daedalus_wire::{DEFAULT_CAP, Schema, WireType, WireValue, read_packet, write_packet};
use std::net::{SocketAddr, TcpStream};

/// Set when the waiting node's body is running.
pub static WAITING: AtomicBool = AtomicBool::new(false);

/// How many bodies of the node `t.probe` are alive: compiled and not yet released.
pub static PROBES: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

enum Kind {
    Double,
    Boom,
    /// Runs until the run is cancelled.
    Wait,
    /// Copies its input's bytes to its output, whatever the type: the way a backend that
    /// reads a cell's bytes works.
    Echo,
    /// Hands a typed `String` or `Vec<u8>` on, the way a node written as a Rust function does.
    Typed,
    /// Takes a typed `String` and hands its length on as a typed `u32`, on a port keyed `string`:
    /// a value its key's codec reads nothing of.
    Mislabeled,
    /// Has no input, so it runs every tick, and waits at [`DOORBELL`] each time, the way a source
    /// that waits for its device's doorbell does.
    Doorbell,
    /// Has no input, so it runs every tick, and takes 16 ms each time, the way a source that
    /// waits on its ring for the next frame does: a run of it never goes idle.
    Source,
    /// Doubles its input, and reports it on its two metrics: `seen` counts it and `span` takes it
    /// ten times over, the way a body reports its own work.
    Metered,
}

struct Body {
    kind: Kind,
    node: u32,
    probe: bool,
    /// Where the output's bytes are kept until the runner has taken them.
    out: [u8; INLINE_BYTES],
}

impl Drop for Body {
    fn drop(&mut self) {
        if self.probe {
            PROBES.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl OwnedStep for Body {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        // A number arrives in place, as its bytes, and leaves the same way.
        match self.kind {
            Kind::Echo => return self.echo(slots),
            Kind::Typed => return typed(slots),
            Kind::Mislabeled => return mislabeled(slots),
            Kind::Doorbell => return DOORBELL.ring(slots),
            Kind::Source => return source(slots),
            _ => {}
        }
        let Some(input) = slots.cell(0).and_then(|cell| read_inline::<u32>(cell)) else {
            return StepEnd::Skipped;
        };
        match self.kind {
            Kind::Double => {
                let Some(cell) = slots.cell(1) else {
                    return StepEnd::Fault;
                };
                write_inline(&(input * 2), &mut self.out, cell);
                StepEnd::Done
            }
            Kind::Metered => {
                cx.metric(0u16, u64::from(input));
                cx.metric(1u16, u64::from(input) * 10);
                let Some(cell) = slots.cell(1) else {
                    return StepEnd::Fault;
                };
                write_inline(&(input * 2), &mut self.out, cell);
                StepEnd::Done
            }
            Kind::Boom => {
                cx.detail("boom: the input was ");
                cx.detail_fmt(format_args!("{input}, and that is all it takes"));
                cx.fault(Some(self.node), "boom: the node failed on purpose");
                cx.code = 42;
                StepEnd::Fault
            }
            Kind::Echo | Kind::Typed | Kind::Mislabeled | Kind::Doorbell | Kind::Source => {
                StepEnd::Fault
            }
            Kind::Wait => {
                WAITING.store(true, Ordering::SeqCst);
                while !cx.cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                skip_cancelled(cx)
            }
        }
    }
}

impl Body {
    fn echo(&mut self, slots: &mut Slots) -> StepEnd {
        let Some(bytes) = slots
            .cell(0)
            .and_then(|cell| cell.bytes().map(<[u8]>::to_vec))
        else {
            return StepEnd::Skipped;
        };
        let Some(cell) = slots.cell(1) else {
            return StepEnd::Fault;
        };
        if bytes.len() <= INLINE_BYTES {
            self.out[..bytes.len()].copy_from_slice(&bytes);
            let kept = &self.out[..bytes.len()];
            put_inline(cell, TypeIndex(0), SpaceIndex(0), kept);
        } else {
            put_shared(cell, TypeIndex(0), SpaceIndex(0), Arc::from(bytes));
        }
        StepEnd::Done
    }
}

fn typed(slots: &mut Slots) -> StepEnd {
    let Some(input) = slots.cell(0) else {
        return StepEnd::Fault;
    };
    if let Some(text) = take_typed::<String>(input) {
        let Some(cell) = slots.cell(1) else {
            return StepEnd::Fault;
        };
        put_typed(
            cell,
            TypeIndex(0),
            SpaceIndex(0),
            Arc::new(format!("{text}!")),
        );
        return StepEnd::Done;
    }
    let Some(bytes) = slots.cell(0).and_then(take_typed::<Vec<u8>>) else {
        return StepEnd::Skipped;
    };
    let Some(cell) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    let reversed: Vec<u8> = bytes.iter().rev().copied().collect();
    put_typed(cell, TypeIndex(0), SpaceIndex(0), Arc::new(reversed));
    StepEnd::Done
}

fn mislabeled(slots: &mut Slots) -> StepEnd {
    let Some(text) = slots.cell(0).and_then(take_typed::<String>) else {
        return StepEnd::Skipped;
    };
    let Some(cell) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    put_typed(
        cell,
        TypeIndex(0),
        SpaceIndex(0),
        Arc::new(text.len() as u32),
    );
    StepEnd::Done
}

/// The step hook of `t.doorbell`: each tick's step counts itself in and waits until the test lets
/// that many ticks through, so a test knows which tick is running and holds it there.
pub struct Doorbell {
    ticks: Mutex<(u32, u32)>,
    moved: Condvar,
}

pub static DOORBELL: Doorbell = Doorbell {
    ticks: Mutex::new((0, 0)),
    moved: Condvar::new(),
};

/// Waits for a frame that never comes, and so hands nothing on: the run never goes idle, and
/// nothing it holds fills up.
fn source(_slots: &mut Slots) -> StepEnd {
    std::thread::sleep(Duration::from_millis(16));
    StepEnd::Done
}

impl Doorbell {
    fn ring(&self, slots: &mut Slots) -> StepEnd {
        let mut ticks = self.ticks.lock().unwrap_or_else(|p| p.into_inner());
        ticks.0 += 1;
        let tick = ticks.0;
        self.moved.notify_all();
        while ticks.1 < tick {
            ticks = self.moved.wait(ticks).unwrap_or_else(|p| p.into_inner());
        }
        drop(ticks);
        match slots.cell(0) {
            Some(cell) => {
                put_inline(cell, TypeIndex(0), SpaceIndex(0), &tick.to_le_bytes());
                StepEnd::Done
            }
            None => StepEnd::Fault,
        }
    }

    /// Waits until the step of tick `tick` is running: held, until [`let_through`] lets it go.
    pub fn wait_for(&self, tick: u32) {
        let mut ticks = self.ticks.lock().unwrap_or_else(|p| p.into_inner());
        while ticks.0 < tick {
            ticks = self.moved.wait(ticks).unwrap_or_else(|p| p.into_inner());
        }
    }

    /// Lets every tick up to `tick` finish its step.
    pub fn let_through(&self, tick: u32) {
        let mut ticks = self.ticks.lock().unwrap_or_else(|p| p.into_inner());
        ticks.1 = ticks.1.max(tick);
        self.moved.notify_all();
    }
}

pub struct TestBackend;

impl Backend for TestBackend {
    fn id(&self) -> &str {
        "t"
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: "t.host".into(),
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
            .map(|node| NodeRef {
                node: node.node,
                body: node.body,
            })
            .collect()
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let [node] = region.nodes else {
            return Err(Refusal::new(Vec::new(), "one node a region"));
        };
        let id = cx
            .bodies
            .iter()
            .find(|body| body.node == *node)
            .map_or("", |body| body.id);
        let kind = match id {
            "t.double" | "t.blob" | "t.probe" | "p.double" => Kind::Double,
            "t.boom" => Kind::Boom,
            "t.metered" => Kind::Metered,
            "t.mislabeled" => Kind::Mislabeled,
            "t.doorbell" => Kind::Doorbell,
            "t.source" => Kind::Source,
            id if id.starts_with("t.echo.") => Kind::Echo,
            id if id.starts_with("t.typed.") => Kind::Typed,
            _ => Kind::Wait,
        };
        let info = UnitInfo {
            covers: region.nodes.to_vec(),
            reads: region.inputs.to_vec(),
            writes: region.outputs.to_vec(),
            absorbed: Vec::new(),
            may_pend: false,
            decodes: Vec::new(),
            ..Default::default()
        };
        let probe = id == "t.probe";
        if probe {
            PROBES.fetch_add(1, Ordering::SeqCst);
        }
        let step = Step::boxed(Body {
            kind,
            node: node.0,
            probe,
            out: [0; INLINE_BYTES],
        });
        Ok(Compiled::Steps(vec![StepUnit {
            step,
            info,
            patch: None,
        }]))
    }
}

/// The scalars the echo node is registered for, as `t.echo.<type key>`.
pub const ECHOED: [Scalar; 9] = [
    Scalar::Unit,
    Scalar::Bool,
    Scalar::I8,
    Scalar::Int,
    Scalar::U64,
    Scalar::F32,
    Scalar::Float,
    Scalar::String,
    Scalar::Bytes,
];

pub fn registry() -> Registry {
    let mut registry = Registry::new();
    let u32_ty = || TypeRef::Key(Scalar::U32.key());
    let blob = || TypeRef::Key(TypeKey::shared("t:blob").unwrap());
    let scalar = |scalar: Scalar| move || TypeRef::Key(scalar.key());
    let nodes: Vec<(String, Box<dyn Fn() -> TypeRef>)> = vec![
        ("t.double".to_string(), Box::new(u32_ty)),
        ("t.boom".to_string(), Box::new(u32_ty)),
        ("t.wait".to_string(), Box::new(u32_ty)),
        ("t.probe".to_string(), Box::new(u32_ty)),
        ("t.metered".to_string(), Box::new(u32_ty)),
        ("t.blob".to_string(), Box::new(blob)),
        (
            "t.typed.string".to_string(),
            Box::new(scalar(Scalar::String)),
        ),
        ("t.typed.bytes".to_string(), Box::new(scalar(Scalar::Bytes))),
        ("t.mislabeled".to_string(), Box::new(scalar(Scalar::String))),
    ];
    let echoes = ECHOED
        .iter()
        .map(|kind| -> (String, Box<dyn Fn() -> TypeRef>) {
            (
                format!("t.echo.{}", kind.key().as_str()),
                Box::new(scalar(*kind)),
            )
        });
    for (id, ty) in nodes.into_iter().chain(echoes) {
        let id = id.as_str();
        let mut decl = OwnedDecl::new(
            id.to_string(),
            "listen test",
            vec![OwnedPort::new("in", ty())],
            vec![OwnedPort::new("out", ty())],
            OwnedBody {
                backend: "t".to_string(),
                text: id.to_string(),
                code: None,
            },
        );
        if id == "t.metered" {
            decl.metrics = vec![
                OwnedMetric {
                    name: "seen".to_string(),
                    unit: MetricUnit::Count,
                },
                OwnedMetric {
                    name: "span".to_string(),
                    unit: MetricUnit::Ns,
                },
            ];
        }
        registry.register_owned(decl).unwrap();
    }
    for id in ["t.doorbell", "t.source"] {
        registry
            .register_owned(OwnedDecl::new(
                id,
                "listen test",
                Vec::new(),
                vec![OwnedPort::new("out", u32_ty())],
                OwnedBody {
                    backend: "t".to_string(),
                    text: id.to_string(),
                    code: None,
                },
            ))
            .unwrap();
    }
    registry
}

/// `t.source -> host.out`: a run that never goes idle, as a camera's source graph doesn't.
pub fn graph_source() -> String {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let edge = EdgeDoc {
        from: PortRefDoc {
            node: 1,
            port: "out".to_string(),
        },
        to: PortRefDoc {
            node: 0,
            port: "out".to_string(),
        },
        policy: EdgePolicyDoc::default(),
    };
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new("t.source")],
        edges: vec![edge],
        groups: Vec::new(),
    };
    GraphDoc::new(body).to_json().unwrap()
}

/// `host.in -> t.double -> host.out`, beside `t.doorbell -> host.bell`: a run that ticks
/// continuously, and an input a feed reaches between two of its ticks.
pub fn graph_doorbell() -> String {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["in", "out", "bell"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let edge = |from: u32, from_port: &str, to: u32, to_port: &str| EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    };
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new("t.double"), NodeDoc::new("t.doorbell")],
        edges: vec![
            edge(0, "in", 1, "in"),
            edge(1, "out", 0, "out"),
            edge(2, "out", 0, "bell"),
        ],
        groups: Vec::new(),
    };
    GraphDoc::new(body).to_json().unwrap()
}

/// A graph document: a host bridge with ports `in` and `out`, around one node.
pub fn graph(node: &str) -> String {
    graph_typed(node, "u32")
}

pub fn graph_typed(node: &str, key: &str) -> String {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.label = Some("io".to_string());
    for port in ["in", "out"] {
        bridge.port_types.insert(port.to_string(), key.to_string());
    }
    let mut inner = NodeDoc::new(node);
    inner.label = Some("work".to_string());
    let edge = |from: u32, from_port: &str, to: u32, to_port: &str| EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    };
    let body = GraphBody {
        nodes: vec![bridge, inner],
        edges: vec![edge(0, "in", 1, "in"), edge(1, "out", 0, "out")],
        groups: Vec::new(),
    };
    GraphDoc::new(body).to_json().unwrap()
}

/// A loader that panics on the path `panic`, fails on `bad`, and otherwise reports a plugin
/// named after the path.
pub struct FakeLoader;

impl PluginLoader for FakeLoader {
    fn load(
        &mut self,
        path: &str,
        _: &mut Registry,
        _: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<PluginInfo, String> {
        match path {
            "panic" => panic!("the loader panicked on purpose"),
            "bad" => Err("not a plugin".to_string()),
            path => Ok(PluginInfo {
                name: path.to_string(),
                generation: 1,
                nodes: Vec::new(),
                backends: Vec::new(),
            }),
        }
    }
}

pub fn host(options: ListenOptions) -> Arc<ServiceHost> {
    ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(FakeLoader))
        .options(options)
        .build()
}

/// A raw connection that has said hello.
pub fn raw(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect");
    let hello = ClientMsg::Hello(ServiceHello::client())
        .encode(&Schema::new())
        .unwrap();
    write_packet(&mut stream, &hello, DEFAULT_CAP).unwrap();
    let mut buf = Vec::new();
    read_packet(&mut stream, DEFAULT_CAP, &mut buf).unwrap();
    assert!(matches!(
        ServerMsg::decode(&buf, &Schema::new()),
        Ok(ServerMsg::Hello(_))
    ));
    stream
}

pub fn request(id: u64, op: Op) -> Vec<u8> {
    ClientMsg::Request(Request::new(id, op))
        .encode(&Schema::new())
        .unwrap()
}

/// A host listening on a loopback port, and how to reach it.
pub fn serving(options: ListenOptions) -> (Arc<ServiceHost>, SocketAddr) {
    let host = host(options);
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    (host, addr)
}

pub fn u32_value(value: u32) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(value))
}

/// Waits for `done`, however slow the machine is. Fails only if it never happens.
pub fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(180);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// The backend [`OutLoader`]'s plugin `p` brings: [`TestBackend`] under the id `p`, holding
/// the plugin's token as a loaded plugin's backend holds its library.
struct PluginLike {
    _token: Arc<()>,
}

impl Backend for PluginLike {
    fn id(&self) -> &str {
        "p"
    }

    fn memory(&self) -> Vec<MemorySpace> {
        TestBackend.memory()
    }

    fn transfers(&self) -> Vec<Transfer> {
        Vec::new()
    }

    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        TestBackend.can_take(offer)
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        TestBackend.compile(region, cx)
    }
}

/// A loader with one plugin, `p`, loaded from the path `p`: its node `p.double` doubles on its
/// backend `p`. Its library is a token: open while anything holds it.
#[derive(Default)]
pub struct OutLoader {
    loaded: Option<(u32, std::sync::Weak<()>)>,
    generation: u32,
}

impl PluginLoader for OutLoader {
    fn load(
        &mut self,
        path: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<PluginInfo, String> {
        if path != "p" {
            return Err(format!("{path}: no such plugin"));
        }
        let u32_ty = || TypeRef::Key(Scalar::U32.key());
        match registry.register_owned(OwnedDecl::new(
            "p.double",
            "plugin p",
            vec![OwnedPort::new("in", u32_ty())],
            vec![OwnedPort::new("out", u32_ty())],
            OwnedBody::text("p", "p.double"),
        )) {
            Ok(()) | Err(daedalus_registry::RegError::DuplicateBody { .. }) => {}
            Err(error) => return Err(error.to_string()),
        }
        let token = Arc::new(());
        self.generation += 1;
        self.loaded = Some((self.generation, Arc::downgrade(&token)));
        backends.retain(|known| known.id() != "p");
        backends.push(Arc::new(PluginLike { _token: token }));
        Ok(PluginInfo {
            name: "p".to_string(),
            generation: self.generation,
            nodes: vec!["p.double".to_string()],
            backends: vec!["p".to_string()],
        })
    }

    fn plugin_backends(&self, name: &str) -> Option<Vec<String>> {
        (name == "p" && self.loaded.is_some()).then(|| vec!["p".to_string()])
    }

    fn take_out(
        &mut self,
        name: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Option<PluginOut> {
        if name != "p" {
            return None;
        }
        let (generation, probe) = self.loaded.take()?;
        let taken = registry.take_out(&["p"]);
        backends.retain(|known| known.id() != "p");
        let mut out = PluginOut::new(name, generation);
        out.nodes = taken.nodes.iter().map(|id| id.to_string()).collect();
        out.backends = vec!["p".to_string()];
        out.library_closed = probe.strong_count() == 0;
        Some(out)
    }
}

/// A host with [`OutLoader`], listening on a loopback port.
pub fn serving_plugins() -> (Arc<ServiceHost>, SocketAddr) {
    let host = ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(OutLoader::default()))
        .build();
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    (host, addr)
}
