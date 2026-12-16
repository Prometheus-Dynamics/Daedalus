//! A draining stop has a time limit. A run whose tick never ends, as a source blocked on a peer
//! that went away is in, is cancelled once the limit runs out, and the answer says so.

mod listen_support;

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use daedalus_client::{Client, Endpoint, Options};
use daedalus_host::listen::ListenOptions;
use daedalus_wire::service::{EventKinds, StartConfig, StopMode, WatchTarget};
use listen_support::{PROBES, WAITING, graph, graph_source, serving, u32_value, until};

const LIMIT: Duration = Duration::from_millis(200);

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

fn stepping_itself(client: &Client, node: &str) -> u64 {
    client.put_graph("g", &graph(node)).unwrap();
    let run = client
        .start(
            "g",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    client.feed(run, "in", u32_value(1)).unwrap();
    run
}

#[test]
fn a_draining_stop_of_a_run_stuck_in_its_tick_cancels_it_at_the_limit_and_says_so() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: LIMIT,
        ..ListenOptions::default()
    });
    let client = connect(addr);
    let run = stepping_itself(&client, "t.wait");
    until("the body to be running", || WAITING.load(Ordering::SeqCst));

    let started = Instant::now();
    let (tx, rx) = mpsc::channel();
    let stopping = client.clone();
    thread::spawn(move || tx.send(stopping.stop(run, StopMode::Drain)));
    let stopped = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the stop answers")
        .expect("the stop is not refused");
    assert!(stopped.timed_out, "{stopped:?}");
    assert!(started.elapsed() >= LIMIT, "{:?}", started.elapsed());
    // The run is gone, as after any stop.
    assert!(client.stop(run, StopMode::Immediate).is_err());
}

#[test]
fn a_draining_stop_that_ends_in_time_does_not_say_it_ran_out() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: Duration::from_secs(60),
        ..ListenOptions::default()
    });
    let client = connect(addr);
    let run = stepping_itself(&client, "t.double");
    let stopped = client.stop(run, StopMode::Drain).unwrap();
    assert!(!stopped.timed_out, "{stopped:?}");
}

/// A stopped run holds nothing: its nodes are dropped when the stop answers, whether the run
/// stepped itself or was stepped, whether the stop drained or not, and while a client still
/// watches it. A node that holds a device lets it go then.
#[test]
fn a_stopped_run_drops_its_nodes_however_it_ran_and_stopped() {
    let live = || PROBES.load(Ordering::SeqCst);
    let (_host, addr) = serving(ListenOptions::default());
    let client = connect(addr);
    client.put_graph("p", &graph("t.probe")).unwrap();
    for auto_step in [false, true] {
        for mode in [StopMode::Drain, StopMode::Immediate] {
            let case = format!("auto_step {auto_step}, {mode:?}");
            let run = client
                .start(
                    "p",
                    StartConfig {
                        auto_step,
                        ..StartConfig::default()
                    },
                )
                .unwrap();
            assert_eq!(live(), 1, "{case}");
            let watch = client
                .watch(WatchTarget::Run(run), EventKinds::KNOWN)
                .unwrap();
            client.feed(run, "in", u32_value(2)).unwrap();
            if !auto_step {
                client.step(run, 1).unwrap();
            }
            until("the output", || client.peek(run, "out").unwrap().is_some());
            client.stop(run, mode).unwrap();
            assert_eq!(live(), 0, "a stopped run holds nothing: {case}");
            drop(watch);
        }
    }
}

/// A run that never goes idle, as a camera's source graph doesn't, drains what is waiting and
/// stops: a step that runs every tick leaves nothing waiting, so it doesn't hold the stop until
/// the drain's tick bound or its time limit.
#[test]
fn a_draining_stop_of_a_source_that_never_idles_ends_once_nothing_waits() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: Duration::from_secs(3),
        ..ListenOptions::default()
    });
    let client = connect(addr);
    client.put_graph("s", &graph_source()).unwrap();
    let run = client
        .start(
            "s",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    let stopped = client.stop(run, StopMode::Drain).unwrap();
    assert!(!stopped.timed_out, "{stopped:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

/// A conditional source under `auto_step: true` that emits a value on only 1 out of 4 ticks (and
/// leaves its output empty on the remaining ticks) must invoke downstream required-input nodes and
/// emit `OutputEvent`s strictly 1:1 with the frames it actually produced — never re-emitting
/// cached outputs or firing downstream nodes on empty ticks.
#[test]
fn auto_step_conditional_source_fires_downstream_and_emits_strictly_one_to_one() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use daedalus_abi::{OwnedStep, SlotState, Slots, Step, StepCx, StepEnd};
    use daedalus_backend::{
        Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, Refusal, Region, SpaceKind,
        StepUnit, Transfer, UnitInfo,
    };
    use daedalus_client::WatchPoll;
    use daedalus_graph::{
        EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
    };
    use daedalus_host::listen::ServiceHost;
    use daedalus_registry::{
        BodyRecord, Fire, NoCode, NodeDecl, NodeRecord, PortDecl, Provider, Registry, SourceAt,
        TypeRef,
    };
    use daedalus_runner::{INLINE_BYTES, write_inline};
    use daedalus_types::Scalar;
    use daedalus_wire::WireValue;
    use daedalus_wire::service::{
        Event, EventBody, EventKinds, InspectTarget, Inspection, TypedValue, WatchTarget,
    };

    static NO_CODE: NoCode = NoCode;

    struct PacedSource {
        polls: u32,
        emitted: u32,
        max_frames: u32,
        out: [u8; INLINE_BYTES],
    }

    impl OwnedStep for PacedSource {
        fn run(&mut self, slots: &mut Slots, _: &mut StepCx) -> StepEnd {
            self.polls += 1;
            std::thread::sleep(Duration::from_millis(1));
            if self.emitted < self.max_frames && self.polls.is_multiple_of(4) {
                self.emitted += 1;
                if let Some(cell) = slots.cell(0) {
                    write_inline(&self.emitted, &mut self.out, cell);
                }
            }
            StepEnd::Done
        }
    }

    struct DownstreamDouble {
        calls: Arc<AtomicUsize>,
        out: [u8; INLINE_BYTES],
    }

    impl OwnedStep for DownstreamDouble {
        fn run(&mut self, slots: &mut Slots, _: &mut StepCx) -> StepEnd {
            let Some(input) = slots.cell(0).copied() else {
                return StepEnd::Fault;
            };
            if input.state != SlotState::Full as u32 {
                return StepEnd::Skipped;
            }
            let value = daedalus_runner::read_inline::<u32>(&input).expect("u32");
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(out) = slots.cell(1) {
                let doubled = value.wrapping_mul(2);
                write_inline(&doubled, &mut self.out, out);
            }
            StepEnd::Done
        }
    }

    struct PacedBackend {
        downstream_calls: Arc<AtomicUsize>,
    }

    impl Backend for PacedBackend {
        fn id(&self) -> &str {
            "paced"
        }
        fn memory(&self) -> Vec<MemorySpace> {
            vec![MemorySpace {
                id: "paced.host".into(),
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
            use daedalus_backend::PortRef;
            use daedalus_types::PortIndex;

            let mut units = Vec::with_capacity(region.nodes.len());
            for &node in region.nodes {
                let id = cx
                    .bodies
                    .iter()
                    .find(|body| body.node == node)
                    .map_or("", |body| body.id);
                let (step, reads, writes) = match id {
                    "p.src" => (
                        Step::boxed(PacedSource {
                            polls: 0,
                            emitted: 0,
                            max_frames: 5,
                            out: [0; INLINE_BYTES],
                        }),
                        Vec::new(),
                        vec![PortRef {
                            node,
                            port: PortIndex(0),
                        }],
                    ),
                    "p.double" => (
                        Step::boxed(DownstreamDouble {
                            calls: Arc::clone(&self.downstream_calls),
                            out: [0; INLINE_BYTES],
                        }),
                        vec![PortRef {
                            node,
                            port: PortIndex(0),
                        }],
                        vec![PortRef {
                            node,
                            port: PortIndex(0),
                        }],
                    ),
                    _ => return Err(Refusal::new(vec![node], "unknown node")),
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

    let u32_ty = TypeRef::Key(Scalar::U32.key());
    let mut src_out = PortDecl::new("out", u32_ty.clone());
    src_out.conditional = true;
    let src_decl: &'static NodeDecl = Box::leak(Box::new(NodeDecl {
        id: "p.src",
        at: SourceAt("paced"),
        label: "",
        summary: "",
        description: "",
        inputs: &[],
        outputs: Box::leak(Box::new([src_out])),
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: None,
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    }));
    let dbl_decl: &'static NodeDecl = Box::leak(Box::new(NodeDecl {
        id: "p.double",
        at: SourceAt("paced"),
        label: "",
        summary: "",
        description: "",
        inputs: Box::leak(Box::new([PortDecl::new("in", u32_ty.clone())])),
        outputs: Box::leak(Box::new([PortDecl::new("out", u32_ty)])),
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: None,
        group: None,
        metrics: &[],
        provider: Provider::NONE,
    }));
    let body = || BodyRecord {
        backend: "paced",
        at: SourceAt("paced"),
        needs: &[],
        state: None,
        ports: &[],
        memory: &[],
        code: &NO_CODE,
        text: "",
    };
    let mut reg = Registry::new();
    reg.register(Box::leak(Box::new(NodeRecord {
        decl: src_decl,
        body: body(),
    })))
    .unwrap();
    reg.register(Box::leak(Box::new(NodeRecord {
        decl: dbl_decl,
        body: body(),
    })))
    .unwrap();

    let downstream_calls = Arc::new(AtomicUsize::new(0));
    let host = ServiceHost::builder(reg)
        .backend(Arc::new(PacedBackend {
            downstream_calls: Arc::clone(&downstream_calls),
        }))
        .options(ListenOptions::default())
        .build();
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    let client = connect(addr);

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.label = Some("io".to_string());
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let doc = GraphDoc::new(GraphBody {
        nodes: vec![bridge, NodeDoc::new("p.src"), NodeDoc::new("p.double")],
        edges: vec![
            EdgeDoc {
                from: PortRefDoc {
                    node: 1,
                    port: "out".to_string(),
                },
                to: PortRefDoc {
                    node: 2,
                    port: "in".to_string(),
                },
                policy: EdgePolicyDoc::LatestOnly,
            },
            EdgeDoc {
                from: PortRefDoc {
                    node: 2,
                    port: "out".to_string(),
                },
                to: PortRefDoc {
                    node: 0,
                    port: "out".to_string(),
                },
                policy: EdgePolicyDoc::Fifo,
            },
        ],
        groups: Vec::new(),
    });
    client.put_graph("paced", &doc.to_json().unwrap()).unwrap();
    let watch = client.watch(WatchTarget::All, EventKinds::OUTPUT).unwrap();
    let run = client
        .start(
            "paced",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < 5 {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for 5 outputs: {got:?}"
        );
        if let WatchPoll::Event(Event {
            body: EventBody::Output(ev),
            ..
        }) = watch.next_event_timeout(remaining)
            && let Ok(TypedValue {
                value: WireValue::U32(n),
                ..
            }) = ev.value
        {
            got.push(n);
        }
    }
    assert_eq!(got, vec![2, 4, 6, 8, 10]);

    let ticks = || match client.inspect(InspectTarget::Telemetry(run)).unwrap() {
        Inspection::Telemetry(info) => info.tick,
        other => panic!("expected telemetry, got {other:?}"),
    };
    let settle_deadline = Instant::now() + Duration::from_secs(5);
    while ticks() < 35 {
        assert!(Instant::now() < settle_deadline, "auto_step stalled");
        thread::sleep(Duration::from_millis(2));
    }
    assert!(
        matches!(
            watch.next_event_timeout(Duration::from_millis(50)),
            WatchPoll::Timeout
        ),
        "no spurious output event may fire on empty source ticks"
    );
    assert_eq!(
        downstream_calls.load(Ordering::SeqCst),
        5,
        "downstream node must fire strictly once per emitted source frame"
    );
    client.stop(run, StopMode::Immediate).unwrap();
}
