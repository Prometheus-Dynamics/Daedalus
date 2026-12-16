//! Round 2 performance & allocation benchmark suite.
//!
//! Marked `#[ignore]` so regular CI stays fast; run in release mode with:
//! `cargo test --release -p daedalus-host --all-features --test listen_perf_r2 -- --ignored --nocapture`

#![cfg(all(feature = "listen", feature = "planner"))]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use daedalus_abi::counting::{CountingAlloc, counted};
use daedalus_abi::{OwnedStep, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_client::protocol::{
    EventBody, EventKinds, InspectTarget, Inspection, OpKind, PlanOptions, StartConfig, StopMode,
    TelemetryLevel, TypedValue, WatchTarget,
};
use daedalus_client::{Client, Endpoint, Options, WatchPoll};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, Lit, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::channel_bus::{ChannelBus, PublishTopic};
use daedalus_host::listen::{Listener, ServiceHost, WireCodecs};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_planner::{Config as PlanConfig, plan as plan_graph};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_runner::{Forward, INLINE_BYTES, put_shared, read_inline, write_inline};
use daedalus_types::{Field, PortIndex, Scalar, SpaceIndex, TypeExpr, TypeIndex, TypeKey};
use daedalus_value::{Owner, Value};
use daedalus_wire::codec::Writer;
use daedalus_wire::{Schema, WireType, WireValue, encode_bare};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

const U32_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::U32);
const F32_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::F32);
const ITEM_FIELDS: &[Field] = &[
    Field {
        name: "id",
        ty: U32_EXPR,
    },
    Field {
        name: "score",
        ty: F32_EXPR,
    },
];
const ITEM_EXPR: TypeExpr = TypeExpr::Struct(ITEM_FIELDS);
const BATCH_FIELDS: &[Field] = &[
    Field {
        name: "count",
        ty: U32_EXPR,
    },
    Field {
        name: "items",
        ty: TypeExpr::List(&ITEM_EXPR),
    },
];
const BATCH_EXPR: TypeExpr = TypeExpr::Struct(BATCH_FIELDS);

struct TickSource {
    counter: u32,
    out: [u8; INLINE_BYTES],
}

impl OwnedStep for TickSource {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        self.counter = self.counter.wrapping_add(1);
        if let Some(cell) = slots.cell(0) {
            write_inline(&self.counter, &mut self.out, cell);
        }
        StepEnd::Done
    }
}

struct AddOne {
    out: [u8; INLINE_BYTES],
}

impl OwnedStep for AddOne {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(v) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        if let Some(out) = slots.cell(1) {
            write_inline(&v.wrapping_add(1), &mut self.out, out);
        }
        StepEnd::Done
    }
}

struct BatchEcho {
    encoded: Arc<[u8]>,
}

impl OwnedStep for BatchEcho {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(_v) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        if let Some(out) = slots.cell(1) {
            put_shared(out, TypeIndex(0), SpaceIndex(0), Arc::clone(&self.encoded));
        }
        StepEnd::Done
    }
}

struct BenchBackend {
    batch_bytes: Arc<[u8]>,
}

impl Backend for BenchBackend {
    fn id(&self) -> &str {
        "bench.r2"
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: "cpu.host".into(),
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
        let mut units = Vec::new();
        for &node in region.nodes {
            let body = cx
                .bodies
                .iter()
                .find(|b| b.node == node)
                .ok_or_else(|| Refusal::whole_region("missing body"))?;
            let step = match body.id {
                "r2.source" => Step::boxed(TickSource {
                    counter: 0,
                    out: [0u8; INLINE_BYTES],
                }),
                "r2.add" => Step::boxed(AddOne {
                    out: [0u8; INLINE_BYTES],
                }),
                "r2.batch" => Step::boxed(BatchEcho {
                    encoded: Arc::clone(&self.batch_bytes),
                }),
                other => return Err(Refusal::whole_region(other)),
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
                    ..Default::default()
                },
                patch: None,
            });
        }
        Ok(Compiled::Steps(units))
    }
}

fn sample_batch_wire() -> (WireType, WireValue, Arc<[u8]>) {
    let batch_ty = WireType::from_expr(&BATCH_EXPR);
    let batch_val = WireValue::Struct(vec![
        WireValue::U32(8),
        WireValue::List(
            (0..8)
                .map(|i| {
                    WireValue::Struct(vec![
                        WireValue::U32(i),
                        WireValue::F32(0.5 + i as f32 * 0.1),
                    ])
                })
                .collect(),
        ),
    ]);
    let mut writer = Writer::new();
    encode_bare(&batch_ty, &batch_val, &Schema::new(), &mut writer).unwrap();
    (batch_ty, batch_val, Arc::from(writer.buf))
}

fn build_registry() -> Registry {
    let mut reg = Registry::new();
    let decl_src = OwnedDecl::new(
        "r2.source",
        "bench.r2",
        vec![],
        vec![OwnedPort::new("out", TypeRef::Key(Scalar::U32.key()))],
        OwnedBody::text("bench.r2", ""),
    );
    reg.register_owned(decl_src).unwrap();

    let decl_add = OwnedDecl::new(
        "r2.add",
        "bench.r2",
        vec![OwnedPort::new("in", TypeRef::Key(Scalar::U32.key()))],
        vec![OwnedPort::new("out", TypeRef::Key(Scalar::U32.key()))],
        OwnedBody::text("bench.r2", ""),
    );
    reg.register_owned(decl_add).unwrap();

    let mut p_out = OwnedPort::new("out", TypeRef::Key(TypeKey::new("r2.batch")));
    p_out.expr = Some(BATCH_EXPR);
    let decl_batch = OwnedDecl::new(
        "r2.batch",
        "bench.r2",
        vec![OwnedPort::new("in", TypeRef::Key(Scalar::U32.key()))],
        vec![p_out],
        OwnedBody::text("bench.r2", ""),
    );
    reg.register_owned(decl_batch).unwrap();
    reg
}

fn edge(from: u32, fp: &str, to: u32, tp: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: fp.to_owned(),
        },
        to: PortRefDoc {
            node: to,
            port: tp.to_owned(),
        },
        policy: EdgePolicyDoc::Fifo,
    }
}

fn chain_graph(stages: usize) -> GraphBody {
    let mut nodes = vec![NodeDoc::new("r2.source")];
    let mut edges = Vec::new();
    for i in 0..stages {
        nodes.push(NodeDoc::new("r2.add"));
        edges.push(edge(i as u32, "out", (i + 1) as u32, "in"));
    }
    GraphBody {
        nodes,
        edges,
        groups: Vec::new(),
    }
}

fn batch_bridge_graph() -> String {
    let mut host_node = NodeDoc::new("io.host");
    host_node.kind = NodeKindDoc::HostBridge;
    host_node.label = Some("io".to_owned());
    host_node
        .port_types
        .insert("in".to_owned(), "u32".to_owned());
    host_node
        .port_types
        .insert("out".to_owned(), "r2.batch".to_owned());
    let mut pub_node = NodeDoc::new("bus.publish");
    pub_node
        .consts
        .insert("topic".to_owned(), Lit::Str("b".to_owned()));
    let body = GraphBody {
        nodes: vec![host_node, NodeDoc::new("r2.batch"), pub_node],
        edges: vec![
            edge(0, "in", 1, "in"),
            edge(1, "out", 2, "value"),
            edge(2, "out", 0, "out"),
        ],
        groups: Vec::new(),
    };
    GraphDoc::new(body).to_json().unwrap()
}

fn start_bench_host(batch_bytes: Arc<[u8]>) -> (Arc<ServiceHost>, Listener, SocketAddr) {
    let reg = build_registry();
    let backend = Arc::new(BenchBackend { batch_bytes });
    let host = ServiceHost::builder(reg)
        .with_topic_nodes("bus.publish", "bus.subscribe")
        .backend(backend)
        .codecs(WireCodecs::byte_form())
        .build();
    let (listener, addr) = host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    (host, listener, addr)
}

#[test]
#[ignore]
#[allow(clippy::print_stderr)]
fn bench_round2_full_suite() {
    let (batch_ty, batch_val, batch_bytes) = sample_batch_wire();
    let fwd_template = Forward::from_value(Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner: Owner::Shared(Arc::clone(&batch_bytes)),
    })
    .unwrap();

    // 1. ChannelBus 5-thread concurrent pub+sub (via bus & pre-resolved TopicSlot) + allocs/pair
    let bus = ChannelBus::new();
    let iters = 100_000usize;
    let total_pairs = 5 * iters;

    let allocs_bus = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    std::thread::scope(|s| {
        for g in 0..5usize {
            let bus = Arc::clone(&bus);
            let fwd = fwd_template.share();
            let allocs = Arc::clone(&allocs_bus);
            s.spawn(move || {
                let graph = format!("g{g}");
                let topic = format!("vision.g{g}.detections");
                let make_pub = || PublishTopic {
                    source_graph: &graph,
                    channel: "detections",
                    topic: &topic,
                    peer: "",
                    type_name: "r2.batch",
                    type_expr: "r2.batch",
                    parsed_expr: Some(BATCH_EXPR),
                    json_hint: None,
                };
                bus.publish_topic(make_pub(), fwd.share());
                let (_, n) = counted(|| {
                    for _ in 0..iters {
                        bus.publish_topic(make_pub(), fwd.share());
                        let _ = bus.subscribe_topic(&topic, "");
                    }
                });
                allocs.fetch_add(n as u64, Ordering::Relaxed);
            });
        }
    });
    let elapsed_bus = t0.elapsed();
    let ns_bus = elapsed_bus.as_nanos() as f64 / total_pairs as f64;
    let allocs_per_bus = allocs_bus.load(Ordering::Relaxed) as f64 / total_pairs as f64;
    eprintln!(
        "[r2] ChannelBus 5-thread pub+sub via bus: {ns_bus:.1} ns/pair ({:.2}M pairs/s), {allocs_per_bus:.2} allocs/pair",
        total_pairs as f64 / elapsed_bus.as_secs_f64() / 1e6
    );

    let allocs_slot = Arc::new(AtomicU64::new(0));
    let t0_slot = Instant::now();
    std::thread::scope(|s| {
        for g in 0..5usize {
            let slot = bus.slot(&format!("vision.fast_{g}.detections"), "");
            let fwd = fwd_template.share();
            let allocs = Arc::clone(&allocs_slot);
            s.spawn(move || {
                let graph = format!("fast_{g}");
                let pub_one = || {
                    slot.publish_fast(
                        &graph,
                        "detections",
                        "r2.batch",
                        "r2.batch",
                        Some(&BATCH_EXPR),
                        None,
                        fwd.share(),
                    );
                };
                pub_one();
                let (_, n) = counted(|| {
                    for _ in 0..iters {
                        pub_one();
                        let _ = slot.read_fast();
                    }
                });
                allocs.fetch_add(n as u64, Ordering::Relaxed);
            });
        }
    });
    let elapsed_slot = t0_slot.elapsed();
    let ns_slot = elapsed_slot.as_nanos() as f64 / total_pairs as f64;
    let allocs_per_slot = allocs_slot.load(Ordering::Relaxed) as f64 / total_pairs as f64;
    eprintln!(
        "[r2] TopicSlot 5-thread pub+sub (hot path): {ns_slot:.1} ns/pair ({:.2}M pairs/s), {allocs_per_slot:.2} allocs/pair",
        total_pairs as f64 / elapsed_slot.as_secs_f64() / 1e6
    );

    // 2. Event-driven wakeup under 4 noisy publishers
    let stop_noise = Arc::new(AtomicBool::new(false));
    let mut wakeup_us = Vec::with_capacity(500);
    std::thread::scope(|s| {
        let mut noise_handles = Vec::new();
        for n in 0..4usize {
            let slot = bus.slot(&format!("vision.noisy_{n}.out"), "");
            let stop = Arc::clone(&stop_noise);
            let fwd = fwd_template.share();
            noise_handles.push(s.spawn(move || {
                let graph = format!("noisy_{n}");
                while !stop.load(Ordering::Relaxed) {
                    slot.publish_fast(&graph, "out", "u32", "u32", None, None, fwd.share());
                    std::thread::sleep(Duration::from_micros(500));
                }
            }));
        }
        let target_slot = bus.slot("vision.target.pose", "");
        let (tx, rx) = std::sync::mpsc::channel::<Instant>();
        let sub_slot = Arc::clone(&target_slot);
        let sub_handle = s.spawn(move || {
            let mut last_seq = 0u64;
            for _ in 0..500 {
                let r = sub_slot
                    .wait_for_fresh(last_seq, 5000, Duration::from_secs(2), || false)
                    .expect("fresh sample");
                let woke = Instant::now();
                last_seq = r.seq;
                let _ = tx.send(woke);
            }
        });
        std::thread::sleep(Duration::from_millis(5));
        for _ in 0..500 {
            let sent = Instant::now();
            target_slot.publish_fast(
                "target",
                "pose",
                "r2.batch",
                "r2.batch",
                Some(&BATCH_EXPR),
                None,
                fwd_template.share(),
            );
            let woke = rx.recv().unwrap();
            wakeup_us.push(woke.saturating_duration_since(sent).as_nanos() as f64 / 1000.0);
            std::thread::sleep(Duration::from_micros(200));
        }
        stop_noise.store(true, Ordering::Relaxed);
        sub_handle.join().unwrap();
        for h in noise_handles {
            h.join().unwrap();
        }
    });
    wakeup_us.sort_by(f64::total_cmp);
    eprintln!(
        "[r2] Event wakeup (4 noisy pubs): p50={:.1} us p95={:.1} us p99={:.1} us",
        wakeup_us[wakeup_us.len() / 2],
        wakeup_us[(wakeup_us.len() * 95) / 100],
        wakeup_us[(wakeup_us.len() * 99) / 100],
    );

    // 3. Direct runtime 8-stage pipeline step throughput (with TickProbe enabled, overhead_window=256)
    {
        let reg = build_registry();
        let backend = BenchBackend {
            batch_bytes: Arc::clone(&batch_bytes),
        };
        let body = chain_graph(7);
        let planned = plan_graph(&body, &reg, &[&backend], &PlanConfig::default()).unwrap();
        let mut loaded = LoadedHost::load(
            planned,
            LoadOptions {
                overhead_window: 256,
                ..LoadOptions::default()
            },
        )
        .unwrap();
        // Warm up.
        for _ in 0..1_000 {
            loaded.step().unwrap();
        }
        let step_iters = 200_000usize;
        let t_step = Instant::now();
        let (_, step_allocs) = counted(|| {
            for _ in 0..step_iters {
                loaded.step().unwrap();
            }
        });
        let step_elapsed = t_step.elapsed();
        let ns_per_tick = step_elapsed.as_nanos() as f64 / step_iters as f64;
        let khz = step_iters as f64 / step_elapsed.as_secs_f64() / 1e3;
        eprintln!(
            "[r2] Runtime 8-node graph step (probe on): {ns_per_tick:.1} ns/tick ({khz:.1} kHz), {step_allocs} total allocs"
        );
    }

    // 4. ServiceHost RPCs: read_channel, push_channel, inspect run, inspect telemetry, plan(inspect=true), watched outputs
    let (host, listener, addr) = start_bench_host(Arc::clone(&batch_bytes));
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    let chain_json = GraphDoc::new(chain_graph(7)).to_json().unwrap();
    client.put_graph("chain", &chain_json).unwrap();
    client.put_graph("batch_g", &batch_bridge_graph()).unwrap();

    let run_chain = client
        .start(
            "chain",
            StartConfig {
                telemetry: TelemetryLevel::Detailed,
                overhead_window: 256,
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    let run_batch = client
        .start(
            "batch_g",
            StartConfig {
                telemetry: TelemetryLevel::Detailed,
                overhead_window: 256,
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    // Seed batch_g channel and warm up
    let u32_val = TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(7));
    client.feed(run_batch, "in", u32_val.clone()).unwrap();
    std::thread::sleep(Duration::from_millis(20));

    let typed_batch = TypedValue::new(batch_ty, batch_val);
    client
        .push_channel("vision.bench.batch", "", "r2.batch", typed_batch.clone())
        .unwrap();

    // 4a. read_channel (unchanged seq)
    for _ in 0..50 {
        let _ = client.read_channel("vision.batch_g.b", "").unwrap();
    }
    let before_read = host.socket_allocations();
    let read_iters = 2_000usize;
    let t_read = Instant::now();
    for _ in 0..read_iters {
        let s = client
            .read_channel("vision.batch_g.b", "")
            .unwrap()
            .unwrap();
        assert!(s.json.is_some());
    }
    let read_us = t_read.elapsed().as_nanos() as f64 / (read_iters as f64 * 1000.0);
    let after_read = host.socket_allocations();
    let read_srv_allocs = (after_read.reader(OpKind::ReadChannel)
        - before_read.reader(OpKind::ReadChannel)) as f64
        / read_iters as f64;
    eprintln!(
        "[r2] read_channel (unchanged seq): {read_us:.2} us/call, {read_srv_allocs:.2} srv allocs/call"
    );

    // 4b. push_channel (8-item struct)
    for _ in 0..50 {
        client
            .push_channel("vision.bench.batch", "", "r2.batch", typed_batch.clone())
            .unwrap();
    }
    let before_push = host.socket_allocations();
    let push_iters = 2_000usize;
    let t_push = Instant::now();
    for _ in 0..push_iters {
        client
            .push_channel("vision.bench.batch", "", "r2.batch", typed_batch.clone())
            .unwrap();
    }
    let push_us = t_push.elapsed().as_nanos() as f64 / (push_iters as f64 * 1000.0);
    let after_push = host.socket_allocations();
    let push_srv_allocs = (after_push.reader(OpKind::PushChannel)
        - before_push.reader(OpKind::PushChannel)) as f64
        / push_iters as f64;
    eprintln!(
        "[r2] push_channel (8-item struct): {push_us:.2} us/call, {push_srv_allocs:.2} srv allocs/call"
    );

    // 4c. inspect telemetry (heatmap snapshot on active auto-stepping 8-node graph)
    for _ in 0..20 {
        let _ = client.inspect(InspectTarget::Telemetry(run_chain)).unwrap();
    }
    let before_tel = host.socket_allocations();
    let tel_iters = 1_000usize;
    let t_tel = Instant::now();
    for _ in 0..tel_iters {
        let Inspection::Telemetry(info) =
            client.inspect(InspectTarget::Telemetry(run_chain)).unwrap()
        else {
            panic!("expected telemetry");
        };
        assert_eq!(info.rows.len(), 8);
    }
    let tel_us = t_tel.elapsed().as_nanos() as f64 / (tel_iters as f64 * 1000.0);
    let after_tel = host.socket_allocations();
    let tel_srv_allocs = (after_tel.reader(OpKind::Inspect) - before_tel.reader(OpKind::Inspect))
        as f64
        / tel_iters as f64;
    eprintln!(
        "[r2] inspect telemetry (8-node auto-step): {tel_us:.2} us/call, {tel_srv_allocs:.2} srv allocs/call"
    );

    // 4d. inspect run (plan_explain + ports + nodes on active auto-stepping graph)
    for _ in 0..20 {
        let _ = client.inspect(InspectTarget::Run(run_chain)).unwrap();
    }
    let before_run = host.socket_allocations();
    let run_iters = 1_000usize;
    let t_run = Instant::now();
    for _ in 0..run_iters {
        let Inspection::Run(info) = client.inspect(InspectTarget::Run(run_chain)).unwrap() else {
            panic!("expected run info");
        };
        assert!(info.plan_explain.is_some());
    }
    let run_us = t_run.elapsed().as_nanos() as f64 / (run_iters as f64 * 1000.0);
    let after_run = host.socket_allocations();
    let run_srv_allocs = (after_run.reader(OpKind::Inspect) - before_run.reader(OpKind::Inspect))
        as f64
        / run_iters as f64;
    eprintln!(
        "[r2] inspect run (8-node auto-step): {run_us:.2} us/call, {run_srv_allocs:.2} srv allocs/call"
    );

    // 4e. plan(inspect=true) on unchanged graph
    let inspect_opts = PlanOptions {
        inspect: true,
        ..PlanOptions::default()
    };
    let _ = client.plan("chain", inspect_opts.clone()).unwrap();
    let before_plan = host.socket_allocations();
    let plan_iters = 500usize;
    let t_plan = Instant::now();
    for _ in 0..plan_iters {
        let p = client.plan("chain", inspect_opts.clone()).unwrap();
        assert!(p.explain.is_some());
    }
    let plan_us = t_plan.elapsed().as_nanos() as f64 / (plan_iters as f64 * 1000.0);
    let after_plan = host.socket_allocations();
    let plan_srv_allocs = (after_plan.reader(OpKind::Plan) - before_plan.reader(OpKind::Plan))
        as f64
        / plan_iters as f64;
    eprintln!(
        "[r2] plan(inspect=true, unchanged): {plan_us:.2} us/call, {plan_srv_allocs:.2} srv allocs/call"
    );

    // 4f. Watched auto_step output delivery (structured 8-item batch payload)
    let watcher = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    let watch = watcher
        .watch(WatchTarget::Run(run_batch), EventKinds::OUTPUT)
        .unwrap();
    let watch_iters = 500usize;
    let t_watch = Instant::now();
    for i in 0..watch_iters {
        let v = TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(i as u32));
        client.feed(run_batch, "in", v).unwrap();
        let WatchPoll::Event(ev) = watch.next_event_timeout(Duration::from_secs(2)) else {
            panic!("expected output event");
        };
        assert!(matches!(ev.body, EventBody::Output(_)));
    }
    let watch_us = t_watch.elapsed().as_nanos() as f64 / (watch_iters as f64 * 1000.0);
    eprintln!("[r2] watched output roundtrip (8-item batch): {watch_us:.2} us/event");

    drop(watch);
    client.stop(run_chain, StopMode::Immediate).unwrap();
    client.stop(run_batch, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn round2_zero_alloc_topic_slot_and_lock_free_inspect_and_plan_cache() {
    let (_batch_ty, _batch_val, batch_bytes) = sample_batch_wire();
    let fwd = Forward::from_value(Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner: Owner::Shared(Arc::clone(&batch_bytes)),
    })
    .unwrap();

    // 1. Steady-state TopicSlot publish_fast + read_fast allocates zero heap memory.
    let bus = ChannelBus::new();
    let slot = bus.slot("vision.zero_alloc.batch", "");
    let pub_one = || {
        slot.publish_fast(
            "zero_alloc",
            "batch",
            "r2.batch",
            "r2.batch",
            Some(&BATCH_EXPR),
            None,
            fwd.share(),
        );
    };
    pub_one();
    let (_, allocs) = counted(|| {
        for _ in 0..10_000 {
            pub_one();
            let r = slot.read_fast().expect("reading");
            assert!(r.seq > 1);
        }
    });
    assert_eq!(
        allocs, 0,
        "TopicSlot hot path must allocate zero heap memory"
    );

    // 2. Lock-free inspect run + inspect telemetry + cached plan(inspect=true) + reload refresh.
    let (host, listener, addr) = start_bench_host(batch_bytes);
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    let chain_4 = GraphDoc::new(chain_graph(3)).to_json().unwrap();
    let chain_6 = GraphDoc::new(chain_graph(5)).to_json().unwrap();
    client.put_graph("c4", &chain_4).unwrap();
    client.put_graph("c6", &chain_6).unwrap();

    // plan(inspect=true) caches explain on unchanged graph.
    let opts = PlanOptions {
        inspect: true,
        ..PlanOptions::default()
    };
    let p1 = client.plan("c4", opts.clone()).unwrap();
    assert!(!p1.cached);
    assert!(p1.explain.is_some());
    let p2 = client.plan("c4", opts).unwrap();
    assert!(p2.cached, "repeated plan(inspect=true) must hit PlanCache");
    assert_eq!(p2.explain, p1.explain);

    // Active auto-stepping run serves live lock-free telemetry & run info, and refreshes on reload.
    let run = client
        .start(
            "c4",
            StartConfig {
                telemetry: TelemetryLevel::Detailed,
                overhead_window: 128,
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let Inspection::Telemetry(t) = client.inspect(InspectTarget::Telemetry(run)).unwrap()
        else {
            panic!("expected telemetry");
        };
        if t.tick >= 10 && t.rows.len() == 4 && t.rows[0].calls >= 10 && t.rows[0].timed_runs > 0 {
            assert!(t.timed_tick_ns > 0);
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for auto_step");
        std::thread::sleep(Duration::from_millis(2));
    }
    let Inspection::Run(info) = client.inspect(InspectTarget::Run(run)).unwrap() else {
        panic!("expected run info");
    };
    assert_eq!(info.nodes.len(), 4);
    assert!(info.tick >= 10);
    assert!(info.plan_explain.is_some());

    client.reload(run, "c6").unwrap();
    let Inspection::Run(after_reload) = client.inspect(InspectTarget::Run(run)).unwrap() else {
        panic!("expected run info after reload");
    };
    assert_eq!(after_reload.nodes.len(), 6);
    assert_eq!(after_reload.graph, "c6");
    let Inspection::Telemetry(tel_after) = client.inspect(InspectTarget::Telemetry(run)).unwrap()
    else {
        panic!("expected telemetry after reload");
    };
    assert_eq!(tel_after.rows.len(), 6);

    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}
