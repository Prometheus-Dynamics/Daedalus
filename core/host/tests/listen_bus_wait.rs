//! Integration tests for pure zero-`HostBridge`, zero-`To JSON` topic pipelines and
//! event-driven `ChannelBus` wakeup via `wait_ms` on subscribe nodes.

#![cfg(all(feature = "listen", feature = "planner"))]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use daedalus_abi::{OwnedStep, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_client::protocol::{Severity, StartConfig, StopMode, TypedValue};
use daedalus_client::{Client, Endpoint, Options};
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, Lit, NodeDoc, PortRefDoc};
use daedalus_host::listen::{Listener, ServiceHost, WireCodecs};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_runner::{INLINE_BYTES, put_shared, read_inline, write_inline};
use daedalus_types::{Field, PortIndex, Scalar, SpaceIndex, TypeExpr, TypeIndex, TypeKey};
use daedalus_wire::codec::Writer;
use daedalus_wire::{Schema, WireType, WireValue, encode_bare};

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

struct PureSource {
    emitted: Arc<AtomicUsize>,
}

impl OwnedStep for PureSource {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        if self.emitted.load(Ordering::SeqCst) >= 1 {
            return StepEnd::Skipped;
        }
        self.emitted.fetch_add(1, Ordering::SeqCst);
        let batch_ty = WireType::from_expr(&BATCH_EXPR);
        let batch_val = WireValue::Struct(vec![
            WireValue::U32(1),
            WireValue::List(vec![WireValue::Struct(vec![
                WireValue::U32(42),
                WireValue::F32(0.75),
            ])]),
        ]);
        let mut writer = Writer::new();
        encode_bare(&batch_ty, &batch_val, &Schema::new(), &mut writer).unwrap();
        if let Some(cell) = slots.cell(0) {
            put_shared(cell, TypeIndex(0), SpaceIndex(0), Arc::from(writer.buf));
        }
        StepEnd::Done
    }
}

struct CountedDouble {
    calls: Arc<AtomicUsize>,
    out: [u8; INLINE_BYTES],
}

impl OwnedStep for CountedDouble {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(v) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(out) = slots.cell(1) {
            write_inline(&(v * 2), &mut self.out, out);
        }
        StepEnd::Done
    }
}

struct BusTestBackend {
    fusion_calls: Arc<AtomicUsize>,
    source_emitted: Arc<AtomicUsize>,
}

impl Backend for BusTestBackend {
    fn id(&self) -> &str {
        "bus.test"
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
                "bus.pure_source" => Step::boxed(PureSource {
                    emitted: Arc::clone(&self.source_emitted),
                }),
                "bus.counted_double" => Step::boxed(CountedDouble {
                    calls: Arc::clone(&self.fusion_calls),
                    out: [0u8; INLINE_BYTES],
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

fn start_bus_host() -> (Arc<ServiceHost>, Arc<AtomicUsize>, Listener, Client) {
    let mut reg = Registry::new();
    {
        let mut p_out = OwnedPort::new("out", TypeRef::Key(TypeKey::new("bus.batch")));
        p_out.expr = Some(BATCH_EXPR);
        let decl = OwnedDecl::new(
            "bus.pure_source",
            "bus.test",
            Vec::new(),
            vec![p_out],
            OwnedBody::text("bus.test", ""),
        );
        reg.register_owned(decl).expect("register pure_source");
    }
    {
        let decl = OwnedDecl::new(
            "bus.counted_double",
            "bus.test",
            vec![OwnedPort::new("in", TypeRef::Key(Scalar::U32.key()))],
            vec![OwnedPort::new("out", TypeRef::Key(Scalar::U32.key()))],
            OwnedBody::text("bus.test", ""),
        );
        reg.register_owned(decl).expect("register counted_double");
    }

    let fusion_calls = Arc::new(AtomicUsize::new(0));
    let source_emitted = Arc::new(AtomicUsize::new(0));
    let host = ServiceHost::builder(reg)
        .with_builtins()
        .with_topic_nodes("bus.publish", "bus.subscribe")
        .backend(Arc::new(BusTestBackend {
            fusion_calls: Arc::clone(&fusion_calls),
            source_emitted,
        }))
        .codecs(WireCodecs::byte_form())
        .build();
    let (listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (host, fusion_calls, listener, client)
}

fn node_with_consts(id: &str, consts: &[(&str, Lit)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    for (k, v) in consts {
        node.consts.insert((*k).to_owned(), v.clone());
    }
    node
}

fn edge(from_node: u32, from_port: &str, to_node: u32, to_port: &str) -> EdgeDoc {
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

fn doc_json(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> String {
    GraphDoc::new(GraphBody {
        nodes,
        edges,
        ..GraphBody::default()
    })
    .to_json()
    .unwrap()
}

fn u32_val(v: u32) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(v))
}

#[test]
fn zero_bridge_pure_topic_publish_and_event_driven_subscribe_wait_ms() {
    let (host, fusion_calls, listener, client) = start_bus_host();

    // 1. Graph A: ZERO `HostBridge` nodes and ZERO `To JSON` nodes — ends purely at `bus.publish`
    //    with its `out` port unwired!
    let pub_g = doc_json(
        vec![
            NodeDoc::new("bus.pure_source"),
            node_with_consts("bus.publish", &[("topic", Lit::Str("batch".to_owned()))]),
        ],
        vec![edge(0, "out", 1, "value")],
    );
    let diags = client.put_graph("pure_pub", &pub_g).unwrap();
    assert!(
        diags.iter().all(|d| d.severity != Severity::Error),
        "zero-bridge graph must plan with no errors: {diags:?}"
    );
    let run_a = client
        .start(
            "pure_pub",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let sample = loop {
        if let Some(s) = client.read_channel("vision.pure_pub.batch", "").unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "pure_pub did not publish");
        std::thread::sleep(Duration::from_millis(5));
    };
    let parsed: serde_json::Value =
        serde_json::from_str(sample.json.as_deref().expect("decoded json")).unwrap();
    assert_eq!(
        parsed,
        serde_json::json!({
            "count": 1,
            "items": [{"id": 42, "score": 0.75}]
        })
    );
    client.stop(run_a, StopMode::Immediate).unwrap();

    // 2. Graph B: ZERO `HostBridge` nodes and ZERO source nodes — pure event-driven bus fusion
    //    (`bus.subscribe(wait_ms = 500)` -> `bus.counted_double` -> `bus.publish(topic = "out")`).
    let fusion_g = doc_json(
        vec![
            node_with_consts(
                "bus.subscribe",
                &[
                    ("topic", Lit::Str("vision.feed.val".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                    ("wait_ms", Lit::Int(500)),
                ],
            ),
            NodeDoc::new("bus.counted_double"),
            node_with_consts("bus.publish", &[("topic", Lit::Str("out".to_owned()))]),
        ],
        vec![edge(0, "value", 1, "in"), edge(1, "out", 2, "value")],
    );
    let diags = client.put_graph("pure_fusion", &fusion_g).unwrap();
    assert!(
        diags.iter().all(|d| d.severity != Severity::Error),
        "zero-bridge fusion graph must plan with no errors: {diags:?}"
    );
    let run_b = client
        .start(
            "pure_fusion",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    // Idle: no samples published yet -> downstream must NOT spin or publish!
    std::thread::sleep(Duration::from_millis(40));
    assert_eq!(fusion_calls.load(Ordering::SeqCst), 0);
    assert!(
        client
            .read_channel("vision.pure_fusion.out", "")
            .unwrap()
            .is_none()
    );

    // Push 3 samples onto `vision.feed.val`: each wakes Graph B immediately and executes 1:1.
    for (idx, input) in [10u32, 25, 100].into_iter().enumerate() {
        let expected_seq = (idx + 1) as u64;
        let expected_json = (input * 2).to_string();
        let t0 = Instant::now();
        client
            .push_channel("vision.feed.val", "", "u32", u32_val(input))
            .unwrap();
        let wait_until = Instant::now() + Duration::from_secs(2);
        let out = loop {
            if let Some(s) = client.read_channel("vision.pure_fusion.out", "").unwrap()
                && s.seq >= expected_seq
            {
                break s;
            }
            assert!(
                Instant::now() < wait_until,
                "fusion did not wake for {input}"
            );
            std::thread::sleep(Duration::from_millis(2));
        };
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "expected event-driven wakeup well under wait_ms=500, took {:?}",
            t0.elapsed()
        );
        assert_eq!(out.seq, expected_seq);
        assert_eq!(out.json.as_deref(), Some(expected_json.as_str()));
    }

    // Idle again: must NOT duplicate-process or spin!
    std::thread::sleep(Duration::from_millis(40));
    assert_eq!(
        fusion_calls.load(Ordering::SeqCst),
        3,
        "event-driven subscriber must run exactly 1:1 with published samples"
    );

    // StopMode::Immediate while parked in wait_ms=500 must wake and stop promptly!
    let t_stop = Instant::now();
    client.stop(run_b, StopMode::Immediate).unwrap();
    assert!(
        t_stop.elapsed() < Duration::from_millis(150),
        "StopMode::Immediate must wake blocked subscriber promptly, took {:?}",
        t_stop.elapsed()
    );

    host.shutdown();
    listener.join();
}

/// Release microbenchmark simulating 5 concurrent 120 Hz graphs on the host channel bus,
/// measuring:
/// 1. 5-topic concurrent `ChannelBus` publish + subscribe throughput (ns/op),
/// 2. Event-driven pub->sub wakeup latency under 4 noisy concurrent publishers (p50/p95/p99 us),
/// 3. Repeated `read_channel` polling latency for an unchanged `seq` (ns/op),
/// 4. Inbound `push_channel` throughput for external topics (ns/op).
///
/// Run with:
/// `cargo test -p daedalus-host --all-features --release --test listen_bus_wait -- --ignored --nocapture`
#[test]
#[ignore = "latency and throughput benchmark; run with --release -- --ignored --nocapture"]
#[allow(clippy::print_stderr)]
fn bench_five_graph_bus_and_tap_latency() {
    use daedalus_host::channel_bus::{ChannelBus, PublishTopic};
    use daedalus_runner::Forward;
    use daedalus_value::{Owner, Value};

    // 1. 5-thread concurrent publish + subscribe throughput on ChannelBus.
    let bus = ChannelBus::new();
    let payload: Arc<[u8]> = Arc::from(vec![0xABu8; 256]);
    let fwd_template = Forward::from_value(Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner: Owner::Shared(Arc::clone(&payload)),
    })
    .unwrap();

    let iters = 50_000usize;
    let t0 = Instant::now();
    std::thread::scope(|s| {
        for g in 0..5usize {
            let bus = Arc::clone(&bus);
            let fwd = fwd_template.share();
            s.spawn(move || {
                let graph = format!("graph_{g}");
                let topic = format!("vision.graph_{g}.detections");
                for _ in 0..iters {
                    bus.publish_topic(
                        PublishTopic {
                            source_graph: &graph,
                            channel: "detections",
                            topic: &topic,
                            peer: "",
                            type_name: "bus.batch",
                            type_expr: "bus.batch",
                            parsed_expr: Some(BATCH_EXPR),
                            json_hint: None,
                        },
                        fwd.share(),
                    );
                    let _ = bus.subscribe_topic(&topic, "");
                }
            });
        }
    });
    let elapsed_5 = t0.elapsed();
    let total_pairs = 5 * iters;
    let ns_per_pair = elapsed_5.as_nanos() as f64 / total_pairs as f64;
    eprintln!(
        "[bench] 5-thread concurrent pub+sub via bus ({total_pairs} pairs): {:.1} ns/pair ({:.0} pairs/s)",
        ns_per_pair,
        total_pairs as f64 / elapsed_5.as_secs_f64()
    );

    // 1b. Pre-resolved `TopicSlot` fast path (exact hot path used by PublishStep + SubscribeStep).
    let t0_fast = Instant::now();
    std::thread::scope(|s| {
        for g in 0..5usize {
            let slot = bus.slot(&format!("vision.fast_{g}.detections"), "");
            let fwd = fwd_template.share();
            s.spawn(move || {
                let graph = format!("fast_{g}");
                for _ in 0..iters {
                    slot.publish_fast(
                        &graph,
                        "detections",
                        "bus.batch",
                        "bus.batch",
                        Some(&BATCH_EXPR),
                        None,
                        fwd.share(),
                    );
                    let _ = slot.read_fast();
                }
            });
        }
    });
    let elapsed_fast = t0_fast.elapsed();
    let ns_fast = elapsed_fast.as_nanos() as f64 / total_pairs as f64;
    eprintln!(
        "[bench] 5-thread pre-resolved TopicSlot pub+sub ({total_pairs} pairs): {:.1} ns/pair ({:.0} pairs/s)",
        ns_fast,
        total_pairs as f64 / elapsed_fast.as_secs_f64()
    );

    // 2. Event-driven pub->sub wakeup latency with 4 noisy concurrent publishers on other topics
    //    (using pre-resolved `TopicSlot`, matching real 5-graph steady state).
    let stop_noise = Arc::new(std::sync::atomic::AtomicBool::new(false));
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
                "bus.batch",
                "bus.batch",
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
    let p50 = wakeup_us[wakeup_us.len() / 2];
    let p95 = wakeup_us[(wakeup_us.len() * 95) / 100];
    let p99 = wakeup_us[(wakeup_us.len() * 99) / 100];
    eprintln!(
        "[bench] event-driven wakeup under 4 noisy publishers: p50={p50:.1} us p95={p95:.1} us p99={p99:.1} us"
    );

    // 3. Repeated `read_channel` polling for unchanged `seq` + inbound `push_channel` throughput.
    let (host, _fusion_calls, listener, client) = start_bus_host();
    let batch_ty = WireType::from_expr(&BATCH_EXPR);
    let batch_val = TypedValue::new(
        batch_ty,
        WireValue::Struct(vec![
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
        ]),
    );
    client
        .push_channel("vision.bench.batch", "", "bus.batch", batch_val.clone())
        .unwrap();

    // Also publish via a pure graph (so `json_hint` is None, exercising Host JSON decode/cache!).
    let pub_g = doc_json(
        vec![
            NodeDoc::new("bus.pure_source"),
            node_with_consts("bus.publish", &[("topic", Lit::Str("b".to_owned()))]),
        ],
        vec![edge(0, "out", 1, "value")],
    );
    client.put_graph("bench_pub", &pub_g).unwrap();
    let run_p = client.start("bench_pub", StartConfig::default()).unwrap();
    client.step(run_p, 1).unwrap();

    let read_iters = 2_000usize;
    let t_read = Instant::now();
    for _ in 0..read_iters {
        let s = client
            .read_channel("vision.bench_pub.b", "")
            .unwrap()
            .unwrap();
        assert!(s.json.is_some());
    }
    let read_us = t_read.elapsed().as_nanos() as f64 / (read_iters as f64 * 1000.0);
    eprintln!("[bench] read_channel (unchanged seq, {read_iters} calls): {read_us:.2} us/call");

    let push_iters = 2_000usize;
    let t_push = Instant::now();
    for _ in 0..push_iters {
        client
            .push_channel("vision.bench.batch", "", "bus.batch", batch_val.clone())
            .unwrap();
    }
    let push_us = t_push.elapsed().as_nanos() as f64 / (push_iters as f64 * 1000.0);
    eprintln!("[bench] push_channel (8-item struct, {push_iters} calls): {push_us:.2} us/call");

    client.stop(run_p, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}
