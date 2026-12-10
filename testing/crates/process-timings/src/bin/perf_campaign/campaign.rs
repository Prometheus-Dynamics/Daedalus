//! Structured performance campaign harness measuring P50/P90/P99/MAX latency and steady-state
//! allocations across Daedalus's hot paths:
//! 1. Runner & CPU single-stage scalar and 4-stage 64 KiB byte-pipeline ticks.
//! 2. `StreamGraph` continuous worker frame round-trips (64 KiB shared frames).
//! 3. Concurrent multi-graph `ServiceHost` scheduling jitter (fast 120 Hz graph alongside
//!    medium 100 Hz and heavy 25 Hz graphs with active watches).
//! 4. Wire packet framing, `Client` IPC round-trips, `json::hex`, and Linux SHM `Lender`
//!    zero-copy value handoff.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use daedalus_abi::counting::{CountingAlloc, counted};
use daedalus_client::protocol::{
    EventBody, EventKinds, Op, Reply, StartConfig, TypedValue, WatchTarget,
};
use daedalus_client::{Client, Endpoint, Options, WatchPoll, WireType, WireValue};
use daedalus_cpu::CpuBackend;
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::listen::{ListenOptions, ServiceHost, UnixAcceptor};
use daedalus_host::stream::{StreamGraph, StreamWorkerConfig};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_macros::node;
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::{NodeRecord, Registry};
use daedalus_types::Scalar;
use daedalus_value::{Owner, Value};

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

#[node(id = "perf.pass_i64", inputs(x), outputs(out))]
fn pass_i64(x: i64) -> i64 {
    x
}

#[node(id = "perf.pass_bytes", inputs(x), outputs(out))]
fn pass_bytes(x: Vec<u8>) -> Vec<u8> {
    x
}

#[node(id = "perf.burn_1ms", inputs(x), outputs(out))]
fn burn_1ms(x: i64) -> i64 {
    let start = Instant::now();
    let mut acc = x;
    while start.elapsed() < Duration::from_micros(1000) {
        acc = acc.wrapping_add(1);
        std::hint::black_box(acc);
    }
    x
}

#[node(id = "perf.burn_5ms_bytes", inputs(x), outputs(out))]
fn burn_5ms_bytes(x: Vec<u8>) -> Vec<u8> {
    let start = Instant::now();
    let mut acc = x.len() as u64;
    while start.elapsed() < Duration::from_micros(5000) {
        acc = acc.wrapping_add(1);
        std::hint::black_box(acc);
    }
    x
}

const NODES: [&NodeRecord; 4] = [
    &PASS_I64_NODE,
    &PASS_BYTES_NODE,
    &BURN_1MS_NODE,
    &BURN_5MS_BYTES_NODE,
];

fn edge(from: u32, from_port: &str, to: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

fn registry() -> Registry {
    let mut reg = Registry::new();
    reg.register_all(&NODES).expect("register perf nodes");
    reg
}

fn graph_chain(node_id: &str, port_type: &str, stages: usize) -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge
        .port_types
        .insert("x".to_string(), port_type.to_string());
    bridge
        .port_types
        .insert("out".to_string(), port_type.to_string());
    let mut nodes = vec![bridge];
    let mut edges = Vec::new();
    for s in 0..stages {
        nodes.push(NodeDoc::new(node_id));
        let idx = (s + 1) as u32;
        if s == 0 {
            edges.push(edge(0, "x", idx, "x"));
        } else {
            edges.push(edge(idx - 1, "out", idx, "x"));
        }
    }
    edges.push(edge(stages as u32, "out", 0, "out"));
    GraphBody {
        nodes,
        edges,
        groups: Vec::new(),
    }
}

fn plan_graph(graph: &GraphBody) -> Planned {
    let reg = registry();
    plan(graph, &reg, &[&CpuBackend], &Config::default()).expect("plan graph")
}

fn print_stats(name: &str, samples_ns: &mut [u64], allocs_per_op: f64) {
    samples_ns.sort_unstable();
    let n = samples_ns.len();
    let p = |pct: f64| -> f64 {
        let idx = (((n as f64) * pct).ceil() as usize)
            .saturating_sub(1)
            .min(n - 1);
        samples_ns[idx] as f64 / 1000.0
    };
    println!(
        "{name:<32} p50={:8.2}us  p90={:8.2}us  p99={:8.2}us  max={:8.2}us  allocs/op={allocs_per_op:.2}  n={n}",
        p(0.50),
        p(0.90),
        p(0.99),
        samples_ns[n - 1] as f64 / 1000.0,
    );
}

fn bench_runner_scalar() {
    let mut host = LoadedHost::load(
        plan_graph(&graph_chain("perf.pass_i64", "i64", 1)),
        LoadOptions::default(),
    )
    .expect("load scalar");
    let mut val = 0_i64;
    for _ in 0..2_000 {
        val += 1;
        let io = host.host();
        io.feed_inline("x", &val.to_le_bytes()).unwrap();
        io.step().unwrap();
        let out = io.take_copy::<i64>("out").unwrap().unwrap();
        assert_eq!(out, val);
    }
    const N: usize = 20_000;
    let mut samples = Vec::with_capacity(N);
    let ((), allocs) = counted(|| {
        for _ in 0..N {
            val += 1;
            let t0 = Instant::now();
            let io = host.host();
            io.feed_inline("x", &val.to_le_bytes()).unwrap();
            io.step().unwrap();
            let out = io.take_copy::<i64>("out").unwrap().unwrap();
            std::hint::black_box(out);
            samples.push(t0.elapsed().as_nanos() as u64);
        }
    });
    print_stats("runner_1stage_i64", &mut samples, allocs as f64 / N as f64);
}

fn bench_runner_4stage_64k() {
    let mut host = LoadedHost::load(
        plan_graph(&graph_chain("perf.pass_bytes", "bytes", 4)),
        LoadOptions::default(),
    )
    .expect("load bytes");
    let payload: Arc<Vec<u8>> = Arc::new(vec![0xABu8; 64 * 1024]);
    for _ in 0..200 {
        let io = host.host();
        io.feed_typed("x", Arc::clone(&payload)).unwrap();
        let rep = io.step().unwrap();
        assert_eq!(rep.faults, 0);
        let out = io.take::<Vec<u8>>("out").unwrap().unwrap();
        assert_eq!(out.len(), 64 * 1024);
    }
    const N: usize = 4_000;
    let mut samples = Vec::with_capacity(N);
    let ((), allocs) = counted(|| {
        for _ in 0..N {
            let t0 = Instant::now();
            let io = host.host();
            io.feed_typed("x", Arc::clone(&payload)).unwrap();
            io.step().unwrap();
            let out = io.take::<Vec<u8>>("out").unwrap().unwrap();
            std::hint::black_box(out);
            samples.push(t0.elapsed().as_nanos() as u64);
        }
    });
    print_stats(
        "runner_4stage_64k_typed",
        &mut samples,
        allocs as f64 / N as f64,
    );
}

fn bench_stream_graph_64k() {
    let mut loaded = LoadedHost::load(
        plan_graph(&graph_chain("perf.pass_i64", "i64", 1)),
        LoadOptions::default(),
    )
    .expect("load stream");
    let spec = loaded.host().ports().find("x").expect("port x");
    let ty = spec.ty;
    let space = spec.space;
    let mut stream = StreamGraph::new(loaded, &["x"], &["out"]);
    let input = stream.input("x").expect("input");
    let output = stream.output("out").expect("output");
    stream
        .spawn_continuous(StreamWorkerConfig::default().with_idle_sleep(Duration::from_millis(1)));

    for i in 0..50_i64 {
        let inline = daedalus_value::InlineBytes::from_slice(&i.to_le_bytes()).unwrap();
        input.feed(Value {
            ty,
            space,
            owner: Owner::Inline(inline),
        });
        let got = output
            .recv_timeout(Duration::from_secs(2))
            .expect("warm recv");
        std::hint::black_box(got);
    }
    const N: usize = 2_000;
    let mut samples = Vec::with_capacity(N);
    let ((), allocs) = counted(|| {
        for i in 0..N as i64 {
            let inline = daedalus_value::InlineBytes::from_slice(&i.to_le_bytes()).unwrap();
            let v = Value {
                ty,
                space,
                owner: Owner::Inline(inline),
            };
            let t0 = Instant::now();
            input.feed(v);
            let got = output.recv_timeout(Duration::from_secs(2)).expect("recv");
            samples.push(t0.elapsed().as_nanos() as u64);
            std::hint::black_box(got);
        }
    });
    stream.stop();
    print_stats(
        "stream_graph_i64_roundtrip",
        &mut samples,
        allocs as f64 / N as f64,
    );
}

fn bench_multi_graph_service() {
    let dir = std::env::temp_dir().join(format!("daedalus_perf_svc_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("svc.sock");

    let host = ServiceHost::builder(registry())
        .backend(Arc::new(CpuBackend))
        .options(ListenOptions::default())
        .build();
    let acceptor = UnixAcceptor::bind(&sock, Some(Duration::from_secs(5))).expect("bind unix");
    let _listener = host.listen_on(acceptor, std::thread::sleep);

    let client = Client::connect(Endpoint::unix(&sock), Options::default()).expect("connect");

    let put = |name: &str, body: &GraphBody| {
        let json = GraphDoc::new(body.clone()).to_json().expect("graph json");
        client
            .call(Op::PutGraph {
                name: name.to_string(),
                json,
            })
            .expect("put_graph");
    };
    put("fast_120hz", &graph_chain("perf.pass_i64", "i64", 1));
    put("med_100hz", &graph_chain("perf.burn_1ms", "i64", 1));
    put(
        "heavy_25hz",
        &graph_chain("perf.burn_5ms_bytes", "bytes", 1),
    );

    let start_auto = |name: &str| -> u64 {
        let Reply::Started { run } = client
            .call(Op::Start {
                graph: name.to_string(),
                config: StartConfig {
                    auto_step: true,
                    ..StartConfig::default()
                },
            })
            .expect("start")
        else {
            panic!("expected Started");
        };
        run
    };

    let fast_run = start_auto("fast_120hz");
    let med_run = start_auto("med_100hz");
    let heavy_run = start_auto("heavy_25hz");

    // Watch outputs on med and heavy (simulating streaming consumers on sibling graphs).
    let med_watch_client = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
    let heavy_watch_client = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
    let med_watch = med_watch_client
        .watch(WatchTarget::Run(med_run), EventKinds::OUTPUT)
        .unwrap();
    let heavy_watch = heavy_watch_client
        .watch(WatchTarget::Run(heavy_run), EventKinds::OUTPUT)
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let drain_med = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = med_watch.next_event_timeout(Duration::from_millis(5));
            }
        })
    };
    let drain_heavy = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = heavy_watch.next_event_timeout(Duration::from_millis(5));
            }
        })
    };

    // Drive medium (100 Hz) and heavy (25 Hz) graphs concurrently.
    let feed_med = {
        let stop = Arc::clone(&stop);
        let c = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
        thread::spawn(move || {
            let mut n = 0i64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let _ = c.call(Op::Feed {
                    run: med_run,
                    port: "x".to_string(),
                    value: TypedValue::new(WireType::Scalar(Scalar::Int), WireValue::I64(n)),
                });
                thread::sleep(Duration::from_millis(8));
            }
        })
    };
    let feed_heavy = {
        let stop = Arc::clone(&stop);
        let c = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
        thread::spawn(move || {
            let buf = vec![0x33u8; 64 * 1024];
            while !stop.load(Ordering::Relaxed) {
                let _ = c.call(Op::Feed {
                    run: heavy_run,
                    port: "x".to_string(),
                    value: TypedValue::new(
                        WireType::Scalar(Scalar::Bytes),
                        WireValue::Bytes(buf.clone()),
                    ),
                });
                thread::sleep(Duration::from_millis(30));
            }
        })
    };

    // Fast graph client: feed + wait for output event on fast_run.
    let fast_client = Client::connect(Endpoint::unix(&sock), Options::default()).unwrap();
    let fast_watch = fast_client
        .watch(WatchTarget::Run(fast_run), EventKinds::OUTPUT)
        .unwrap();

    for i in 0..50i64 {
        fast_client
            .call(Op::Feed {
                run: fast_run,
                port: "x".to_string(),
                value: TypedValue::new(WireType::Scalar(Scalar::Int), WireValue::I64(i)),
            })
            .unwrap();
        let WatchPoll::Event(ev) = fast_watch.next_event_timeout(Duration::from_secs(2)) else {
            panic!("expected warm output event");
        };
        assert!(matches!(ev.body, EventBody::Output(_)));
    }

    const N: usize = 600;
    let mut samples = Vec::with_capacity(N);
    let ((), watch_allocs) = counted(|| {
        for i in 0..N as i64 {
            let t0 = Instant::now();
            fast_client
                .call(Op::Feed {
                    run: fast_run,
                    port: "x".to_string(),
                    value: TypedValue::new(WireType::Scalar(Scalar::Int), WireValue::I64(i)),
                })
                .unwrap();
            let WatchPoll::Event(ev) = fast_watch.next_event_timeout(Duration::from_secs(2)) else {
                panic!("expected output event");
            };
            std::hint::black_box(ev);
            samples.push(t0.elapsed().as_nanos() as u64);
        }
    });

    // Also measure fast_run feed+peek (no output watch on fast_run while sibling watches stay active!).
    fast_watch.close();
    drop(fast_watch);
    thread::sleep(Duration::from_millis(10));
    let mut peek_samples = Vec::with_capacity(N);
    let ((), peek_allocs) = counted(|| {
        for i in 0..N as i64 {
            let t0 = Instant::now();
            fast_client
                .call(Op::Feed {
                    run: fast_run,
                    port: "x".to_string(),
                    value: TypedValue::new(
                        WireType::Scalar(Scalar::Int),
                        WireValue::I64(10_000 + i),
                    ),
                })
                .unwrap();
            let rep = fast_client
                .call(Op::Peek {
                    run: fast_run,
                    port: "out".to_string(),
                })
                .unwrap();
            std::hint::black_box(rep);
            peek_samples.push(t0.elapsed().as_nanos() as u64);
        }
    });

    stop.store(true, Ordering::Relaxed);
    let _ = feed_med.join();
    let _ = feed_heavy.join();
    let _ = drain_med.join();
    let _ = drain_heavy.join();
    host.shutdown();
    let _ = std::fs::remove_dir_all(&dir);

    print_stats(
        "svc_fast120_watch_under_load",
        &mut samples,
        watch_allocs as f64 / N as f64,
    );
    print_stats(
        "svc_fast120_feed_peek_under_load",
        &mut peek_samples,
        peek_allocs as f64 / N as f64,
    );
}

fn bench_wire_and_json() {
    // 1. json::hex on 64 KiB
    let blob = vec![0xA5u8; 64 * 1024];
    for _ in 0..10 {
        std::hint::black_box(daedalus_client::json::hex(&blob));
    }
    const NH: usize = 200;
    let mut hex_samples = Vec::with_capacity(NH);
    let ((), hex_allocs) = counted(|| {
        for _ in 0..NH {
            let t0 = Instant::now();
            let s = daedalus_client::json::hex(&blob);
            hex_samples.push(t0.elapsed().as_nanos() as u64);
            std::hint::black_box(s);
        }
    });
    print_stats(
        "client_json_hex_64k",
        &mut hex_samples,
        hex_allocs as f64 / NH as f64,
    );

    // 2. write_packet / read_packet round-trip on small 64B packets in memory
    let body = vec![0x42u8; 64];
    let mut wire = Vec::with_capacity(128);
    let mut read_buf = Vec::with_capacity(128);
    const NP: usize = 50_000;
    let mut pkt_samples = Vec::with_capacity(NP);
    let ((), pkt_allocs) = counted(|| {
        for _ in 0..NP {
            wire.clear();
            let t0 = Instant::now();
            daedalus_wire::write_packet(&mut wire, &body, daedalus_wire::DEFAULT_CAP).unwrap();
            let mut slice = wire.as_slice();
            daedalus_wire::read_packet(&mut slice, daedalus_wire::DEFAULT_CAP, &mut read_buf)
                .unwrap();
            pkt_samples.push(t0.elapsed().as_nanos() as u64);
            std::hint::black_box(&read_buf);
        }
    });
    print_stats(
        "wire_packet_64b_roundtrip",
        &mut pkt_samples,
        pkt_allocs as f64 / NP as f64,
    );
}

#[cfg(target_os = "linux")]
fn bench_shm_handoff() {
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;

    use daedalus_process_shm::{Borrower, Lender, recv_packet};
    use daedalus_wire::shared::{BY_REFERENCE, Shared};

    let (host_sock, worker_sock) = UnixStream::pair().expect("socketpair");
    let mut lender = Lender::with_values(1, 256 * 1024, 4).expect("lender");
    lender.grant(host_sock.as_fd()).expect("grant");
    let mut rbuf = vec![0u8; 4096];
    let (len, fds) = recv_packet(worker_sock.as_fd(), daedalus_wire::DEFAULT_CAP, &mut rbuf)
        .expect("recv grant");
    let grant = Shared::decode(&rbuf[..len]).expect("decode grant");
    let mut borrower = Borrower::attach(&grant, fds).expect("attach");
    lender
        .agree(host_sock.as_fd(), BY_REFERENCE)
        .expect("agree");
    let (len, _) = recv_packet(worker_sock.as_fd(), daedalus_wire::DEFAULT_CAP, &mut rbuf)
        .expect("recv agree");
    let agree = Shared::decode(&rbuf[..len]).expect("decode agree");
    borrower.agree(&agree);

    let payload = vec![0x7Cu8; 64 * 1024];
    let run_pkt = vec![0x11u8; 64];

    for _ in 0..100 {
        lender.begin_run();
        let out = lender.free_out();
        let place = lender.place(&payload, 0).expect("place");
        lender
            .send_run(host_sock.as_fd(), out, None, &run_pkt)
            .expect("send_run");
        let (n, fds) =
            recv_packet(worker_sock.as_fd(), daedalus_wire::DEFAULT_CAP, &mut rbuf).unwrap();
        let (note, _) = Shared::decode_note(&rbuf[..n]).unwrap();
        borrower.note(&note, fds).unwrap();
        let (reads, _) = borrower.split();
        let view = reads.bytes(&place).unwrap();
        std::hint::black_box(view.len());
    }

    const N: usize = 5_000;
    let mut samples = Vec::with_capacity(N);
    let ((), allocs) = counted(|| {
        for _ in 0..N {
            let t0 = Instant::now();
            lender.begin_run();
            let out = lender.free_out();
            let place = lender.place(&payload, 0).expect("place");
            lender
                .send_run(host_sock.as_fd(), out, None, &run_pkt)
                .expect("send_run");
            let (n, fds) =
                recv_packet(worker_sock.as_fd(), daedalus_wire::DEFAULT_CAP, &mut rbuf).unwrap();
            let (note, _) = Shared::decode_note(&rbuf[..n]).unwrap();
            borrower.note(&note, fds).unwrap();
            let (reads, _) = borrower.split();
            let view = reads.bytes(&place).unwrap();
            std::hint::black_box(view.len());
            samples.push(t0.elapsed().as_nanos() as u64);
        }
    });
    print_stats(
        "shm_64k_send_run_roundtrip",
        &mut samples,
        allocs as f64 / N as f64,
    );
}

pub(super) fn main() {
    println!("=== Daedalus Perf Campaign ===");
    bench_runner_scalar();
    bench_runner_4stage_64k();
    bench_stream_graph_64k();
    bench_multi_graph_service();
    bench_wire_and_json();
    #[cfg(target_os = "linux")]
    bench_shm_handoff();
}
