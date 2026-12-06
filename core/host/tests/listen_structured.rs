//! A port of a keyed type whose structure the registry knows crosses the service as that
//! structure, with no codec written for the type: the client sends `{views: [3, 7]}` as a typed
//! struct, the port gets the type's wire form (a `u32` count, then each id as an `i64`), and a take
//! reads an output's wire form back into the struct. A value of another structure is refused in
//! words naming the type and both structures.

mod listen_support;

use std::net::SocketAddr;
use std::sync::Arc;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_host::listen::{ServiceHost, WireCodecs};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_types::{Field, Scalar, TypeExpr, TypeKey};
use daedalus_wire::service::{ErrorCode, StartConfig, StopMode, TypedValue};
use daedalus_wire::{WireType, WireValue};
use listen_support::{TestBackend, graph_typed};

const KEY: &str = "acme:view_ids";

const STRUCTURE: TypeExpr = TypeExpr::Struct(&[Field {
    name: "views",
    ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::Int)),
}]);

/// The support registry, and `t.echo.views`: its bytes in, the same bytes out, on ports of
/// [`KEY`], whose declaration says the type's structure as a loaded plugin's does.
fn registry() -> Registry {
    let mut registry = listen_support::registry();
    let port = |name: &str| {
        let mut port = OwnedPort::new(name, TypeRef::Key(TypeKey::new(KEY)));
        port.expr = Some(STRUCTURE);
        port
    };
    registry
        .register_owned(OwnedDecl::new(
            "t.echo.views",
            "listen test",
            vec![port("in")],
            vec![port("out")],
            OwnedBody {
                backend: "t".to_string(),
                text: "t.echo.views".to_string(),
                code: None,
            },
        ))
        .unwrap();
    registry
}

fn serving() -> (Arc<ServiceHost>, SocketAddr) {
    // A host whose backends read a cell's bytes, as a plugin's do, built as the daemon builds it.
    let host = ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .codecs(WireCodecs::byte_form())
        .build();
    let (_listener, addr) = host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    (host, addr)
}

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

fn structure() -> WireType {
    WireType::Struct(vec![(
        "views".to_string(),
        WireType::List(Box::new(WireType::Scalar(Scalar::Int))),
    )])
}

fn views(ids: &[i64]) -> TypedValue {
    TypedValue::new(
        structure(),
        WireValue::Struct(vec![WireValue::List(
            ids.iter().map(|&id| WireValue::I64(id)).collect(),
        )]),
    )
}

fn refusal<T: std::fmt::Debug>(result: Result<T, ClientError>) -> (ErrorCode, String) {
    match result {
        Err(ClientError::Service(error)) => (error.code, error.message),
        other => panic!("expected a service error, got {other:?}"),
    }
}

fn start(client: &Client) -> u64 {
    client
        .put_graph("views", &graph_typed("t.echo.views", KEY))
        .unwrap();
    client.start("views", StartConfig::default()).unwrap()
}

#[test]
fn a_struct_with_a_list_crosses_in_both_directions() {
    let (host, addr) = serving();
    let client = connect(addr);
    let run = start(&client);
    // Short and long: past sixteen bytes the wire form is shared, not held in place.
    for ids in [&[][..], &[3, 7], &[1, -2, i64::MAX, i64::MIN, 0, 42]] {
        client.feed(run, "in", views(ids)).unwrap();
        let summary = client.step(run, 1).unwrap();
        assert_eq!((summary.step_calls, summary.faults), (1, 0), "{ids:?}");
        let taken = client.take(run, "out").unwrap().expect("an output");
        assert_eq!(taken, views(ids), "{ids:?}");
    }
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}

#[test]
fn a_value_of_another_structure_is_refused_in_words() {
    let (host, addr) = serving();
    let client = connect(addr);
    let run = start(&client);
    let list = |item: WireType| WireType::List(Box::new(item));
    let refused = [
        // The list alone, without the struct around it.
        (
            TypedValue::new(
                list(WireType::Scalar(Scalar::Int)),
                WireValue::List(vec![WireValue::I64(3)]),
            ),
            "list<i64>",
        ),
        // Another field name.
        (
            TypedValue::new(
                WireType::Struct(vec![(
                    "view".to_string(),
                    list(WireType::Scalar(Scalar::Int)),
                )]),
                WireValue::Struct(vec![WireValue::List(vec![WireValue::I64(3)])]),
            ),
            "{view: list<i64>}",
        ),
        // Narrower ids.
        (
            TypedValue::new(
                WireType::Struct(vec![(
                    "views".to_string(),
                    list(WireType::Scalar(Scalar::I32)),
                )]),
                WireValue::Struct(vec![WireValue::List(vec![WireValue::I32(3)])]),
            ),
            "{views: list<i32>}",
        ),
    ];
    for (value, sent) in refused {
        let (code, words) = refusal(client.feed(run, "in", value));
        assert_eq!(code, ErrorCode::ValueType);
        assert_eq!(
            words,
            format!(
                "port `in` carries `acme:view_ids`, which travels as {{views: list<i64>}}, not as \
                 {sent}"
            )
        );
    }

    // A value that is not the type it is sent as never leaves the client.
    let wrong = TypedValue::new(
        structure(),
        WireValue::Struct(vec![WireValue::List(vec![
            WireValue::I64(3),
            WireValue::String("seven".to_string()),
        ])]),
    );
    assert!(
        matches!(client.feed(run, "in", wrong), Err(ClientError::Wire(_))),
        "refused before it is sent"
    );

    // Nothing was fed: the run has nothing to step.
    let summary = client.step(run, 1).unwrap();
    assert_eq!(summary.step_calls, 0);
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}

#[cfg(unix)]
mod bench_service {
    use std::io::Write;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use daedalus_abi::{OwnedStep, Slots, Step, StepCx, StepEnd};
    use daedalus_backend::{
        Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region,
        SpaceKind, StepUnit, Transfer, UnitInfo,
    };
    use daedalus_client::{Client, Endpoint, Options, WatchPoll};
    use daedalus_graph::{
        EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
    };
    use daedalus_host::listen::{ServiceHost, WireCodecs};
    use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
    use daedalus_runner::{INLINE_BYTES, read_inline, write_inline};
    use daedalus_types::{PortIndex, Scalar, TypeKey};
    use daedalus_wire::service::{
        Event, EventBody, EventKinds, StartConfig, StopMode, TypedValue, WatchTarget,
    };
    use daedalus_wire::{WireType, WireValue};

    use crate::listen_support::u32_value;

    struct StageStep {
        out: [u8; INLINE_BYTES],
    }

    impl OwnedStep for StageStep {
        fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
            let Some(x) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
                return StepEnd::Skipped;
            };
            if let Some(cell) = slots.cell(1) {
                write_inline(&x.wrapping_mul(2), &mut self.out, cell);
            }
            StepEnd::Done
        }
    }

    struct PairStep {
        out0: [u8; INLINE_BYTES],
        out1: [u8; INLINE_BYTES],
    }

    impl OwnedStep for PairStep {
        fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
            let Some(l) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
                return StepEnd::Skipped;
            };
            let Some(r) = slots.cell(1).and_then(|c| read_inline::<u32>(c)) else {
                return StepEnd::Skipped;
            };
            if let Some(cell) = slots.cell(2) {
                write_inline(&l.wrapping_add(r), &mut self.out0, cell);
            }
            if let Some(cell) = slots.cell(3) {
                write_inline(&l.wrapping_sub(r), &mut self.out1, cell);
            }
            StepEnd::Done
        }
    }

    struct PairBackend;

    impl Backend for PairBackend {
        fn id(&self) -> &str {
            "pair"
        }
        fn memory(&self) -> Vec<MemorySpace> {
            vec![MemorySpace {
                id: "pair.host".into(),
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
            let units = region
                .nodes
                .iter()
                .map(|&node| {
                    let body = cx.bodies.iter().find(|b| b.node == node).unwrap();
                    if body.id == "t.pair" {
                        StepUnit {
                            step: Step::boxed(PairStep {
                                out0: [0; INLINE_BYTES],
                                out1: [0; INLINE_BYTES],
                            }),
                            info: UnitInfo {
                                covers: vec![node],
                                reads: vec![
                                    PortRef {
                                        node,
                                        port: PortIndex(0),
                                    },
                                    PortRef {
                                        node,
                                        port: PortIndex(1),
                                    },
                                ],
                                writes: vec![
                                    PortRef {
                                        node,
                                        port: PortIndex(0),
                                    },
                                    PortRef {
                                        node,
                                        port: PortIndex(1),
                                    },
                                ],
                                ..Default::default()
                            },
                            patch: None,
                        }
                    } else {
                        StepUnit {
                            step: Step::boxed(StageStep {
                                out: [0; INLINE_BYTES],
                            }),
                            info: UnitInfo {
                                covers: vec![node],
                                reads: vec![PortRef {
                                    node,
                                    port: PortIndex(0),
                                }],
                                writes: vec![PortRef {
                                    node,
                                    port: PortIndex(0),
                                }],
                                ..Default::default()
                            },
                            patch: None,
                        }
                    }
                })
                .collect();
            Ok(Compiled::Steps(units))
        }
    }

    fn bench_registry() -> Registry {
        let mut reg = Registry::new();
        let u32_port = |name: &str| OwnedPort::new(name, TypeRef::Key(TypeKey::new("u32")));
        reg.register_owned(OwnedDecl::new(
            "t.stage",
            "bench",
            vec![u32_port("in")],
            vec![u32_port("out")],
            OwnedBody::text("pair", "t.stage"),
        ))
        .unwrap();
        reg.register_owned(OwnedDecl::new(
            "t.pair",
            "bench",
            vec![u32_port("left"), u32_port("right")],
            vec![u32_port("depth"), u32_port("meta")],
            OwnedBody::text("pair", "t.pair"),
        ))
        .unwrap();
        reg
    }

    fn edge(from: (u32, &str), to: (u32, &str)) -> EdgeDoc {
        EdgeDoc {
            from: PortRefDoc {
                node: from.0,
                port: from.1.into(),
            },
            to: PortRefDoc {
                node: to.0,
                port: to.1.into(),
            },
            policy: EdgePolicyDoc::default(),
        }
    }

    fn doc_json(body: GraphBody) -> String {
        serde_json::to_string(&GraphDoc {
            format: "daedalus.graph".into(),
            schema_version: 1,
            graph: body,
            metadata: Default::default(),
            requires: Default::default(),
        })
        .unwrap()
    }

    fn bridge(ports: &[&str]) -> NodeDoc {
        let mut host = NodeDoc::new("host");
        host.kind = NodeKindDoc::HostBridge;
        for &p in ports {
            host.port_types.insert(p.into(), "u32".into());
        }
        host
    }

    fn fanout_graph() -> String {
        doc_json(GraphBody {
            nodes: vec![
                bridge(&["in", "out_a", "out_b", "out_c"]),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.stage"),
            ],
            edges: vec![
                edge((0, "in"), (1, "in")),
                edge((1, "out"), (2, "in")),
                edge((2, "out"), (0, "out_a")),
                edge((1, "out"), (3, "in")),
                edge((3, "out"), (4, "in")),
                edge((4, "out"), (0, "out_b")),
                edge((3, "out"), (5, "in")),
                edge((5, "out"), (0, "out_c")),
            ],
            groups: Vec::new(),
        })
    }

    fn stereo_graph() -> String {
        doc_json(GraphBody {
            nodes: vec![
                bridge(&["left", "right", "out_depth", "out_meta"]),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.stage"),
                NodeDoc::new("t.pair"),
            ],
            edges: vec![
                edge((0, "left"), (1, "in")),
                edge((0, "right"), (2, "in")),
                edge((1, "out"), (3, "left")),
                edge((2, "out"), (3, "right")),
                edge((3, "depth"), (0, "out_depth")),
                edge((3, "meta"), (0, "out_meta")),
            ],
            groups: Vec::new(),
        })
    }

    fn print_stats(label: &str, mut samples_us: Vec<f64>, wall_s: f64) {
        samples_us.sort_by(f64::total_cmp);
        let n = samples_us.len();
        let avg = samples_us.iter().sum::<f64>() / n as f64;
        let pct = |p: usize| samples_us[(p * (n - 1)).div_ceil(100)];
        let mut out = std::io::stderr().lock();
        let _ = writeln!(
            out,
            "BENCH_SVC_{label} ticks={n} wall_ms={:.3} fps={:.1} avg_us={avg:.3} p50_us={:.3} p90_us={:.3} p99_us={:.3} max_us={:.3}",
            wall_s * 1_000.0,
            n as f64 / wall_s,
            pct(50),
            pct(90),
            pct(99),
            samples_us[n - 1],
        );
    }

    fn recv_n(watch: &daedalus_client::Watch, count: usize) {
        let bound = Duration::from_secs(10);
        for _ in 0..count {
            match watch.next_event_timeout(bound) {
                WatchPoll::Event(Event {
                    body: EventBody::Output(_),
                    ..
                }) => {}
                other => panic!("expected output event, got {other:?}"),
            }
        }
    }

    #[test]
    #[ignore = "service OUTPUT fan-out & stereo join benchmark; run with --release -- --ignored --nocapture"]
    fn bench_service_multi_output_fanout_and_stereo_watch() {
        let dir = std::env::temp_dir().join(format!("dd-svc-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("svc.sock");
        let host = ServiceHost::builder(bench_registry())
            .backend(Arc::new(PairBackend))
            .codecs(WireCodecs::byte_form())
            .build();
        let _listener = host.listen_unix(&sock).unwrap();
        let client = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
        let client2 = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();

        client.put_graph("fanout", &fanout_graph()).unwrap();
        client.put_graph("stereo", &stereo_graph()).unwrap();
        let cfg = StartConfig {
            unmerged: true,
            auto_step: true,
            ..StartConfig::default()
        };

        // 1. 5-node 3-output fan-out with 1 OUTPUT watcher (2,000 ticks = 6,000 events).
        let run = client.start("fanout", cfg.clone()).unwrap();
        let w1 = client
            .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
            .unwrap();
        for i in 0..32u32 {
            client.feed(run, "in", u32_value(i)).unwrap();
            recv_n(&w1, 3);
        }
        let mut samples = Vec::with_capacity(2_000);
        let wall = Instant::now();
        for i in 0..2_000u32 {
            let t0 = Instant::now();
            client.feed(run, "in", u32_value(i)).unwrap();
            recv_n(&w1, 3);
            samples.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        print_stats(
            "FANOUT_5NODE_3OUT_1W",
            samples,
            wall.elapsed().as_secs_f64(),
        );

        // 2. 5-node 3-output fan-out with 2 OUTPUT watchers (1,000 ticks = 6,000 events).
        let w2 = client2
            .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
            .unwrap();
        let mut samples = Vec::with_capacity(1_000);
        let wall = Instant::now();
        for i in 0..1_000u32 {
            let t0 = Instant::now();
            client.feed(run, "in", u32_value(i)).unwrap();
            recv_n(&w1, 3);
            recv_n(&w2, 3);
            samples.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        print_stats(
            "FANOUT_5NODE_3OUT_2W",
            samples,
            wall.elapsed().as_secs_f64(),
        );
        drop(w1);
        drop(w2);
        client.stop(run, StopMode::Immediate).unwrap();

        // 3. 2-input stereo join + 2 outputs with 1 OUTPUT watcher (2,000 ticks = 4,000 events).
        let run = client.start("stereo", cfg).unwrap();
        let ws = client
            .watch(WatchTarget::Run(run), EventKinds::OUTPUT)
            .unwrap();
        let u32_v = |n: u32| TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(n));
        for i in 0..32u32 {
            client.feed(run, "left", u32_v(i + 5)).unwrap();
            client.feed(run, "right", u32_v(i)).unwrap();
            recv_n(&ws, 2);
        }
        let mut samples = Vec::with_capacity(2_000);
        let wall = Instant::now();
        for i in 0..2_000u32 {
            let t0 = Instant::now();
            client.feed(run, "left", u32_v(i + 5)).unwrap();
            client.feed(run, "right", u32_v(i)).unwrap();
            recv_n(&ws, 2);
            samples.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        print_stats("STEREO_2IN_2OUT_1W", samples, wall.elapsed().as_secs_f64());
        drop(ws);
        client.stop(run, StopMode::Immediate).unwrap();
        host.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
