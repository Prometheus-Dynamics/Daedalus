//! A step allocates nothing once it's built.

use crate::common;

use common::{call, inline, step_of, value};
use daedalus_abi::counting::counted;
use daedalus_abi::{Slot, StepCx};
use daedalus_macros::node;

#[node(id = "t.mix", inputs(a, b), outputs(sum, flag))]
fn mix(a: u32, b: &u64) -> (u64, bool) {
    (u64::from(a) + b, a > 3)
}

#[test]
fn a_thousand_runs_allocate_nothing() {
    let mut step = step_of(&MIX_NODE);
    let mut cx = StepCx::new();
    let ((), allocations) = counted(|| {
        for round in 0..1000_u32 {
            let (mut a, mut b) = ([0; 16], [0; 16]);
            let mut cells = [
                inline(round, &mut a),
                inline(u64::from(round), &mut b),
                Slot::EMPTY,
                Slot::EMPTY,
            ];
            call(&mut step, &mut cells, &mut cx);
            assert_eq!(value::<u64>(&cells[2]), u64::from(round) * 2);
        }
    });
    assert_eq!(allocations, 0);
}

#[node(
    id = "t.staged",
    inputs(a),
    outputs(out),
    metrics(stage = "ns", found = "count")
)]
fn staged(a: u32, ctx: &daedalus_cpu::Ctx) -> u32 {
    use daedalus_cpu::Timed;
    let out = ctx.timed(StagedMetric::Stage, || a + 1);
    ctx.metric(StagedMetric::Found, u64::from(a));
    out
}

#[test]
fn reporting_a_metric_allocates_nothing_with_cells_or_without() {
    let cells = [
        daedalus_abi::MetricCell::new(),
        daedalus_abi::MetricCell::new(),
    ];
    for on in [false, true] {
        let mut step = step_of(&STAGED_NODE);
        let mut cx = StepCx::new();
        if on {
            cx.metrics = cells.as_ptr();
            cx.metrics_len = 2;
        }
        let ((), allocations) = counted(|| {
            for round in 0..1000_u32 {
                let mut a = [0; 16];
                let mut slots = [inline(round, &mut a), Slot::EMPTY];
                call(&mut step, &mut slots, &mut cx);
                assert_eq!(value::<u32>(&slots[1]), round + 1);
            }
        });
        assert_eq!(allocations, 0, "cells {on}");
    }
    // Only the run with cells wrote: a thousand values, 0 to 999.
    let (sum, count, max) = cells[1].read();
    assert_eq!((sum, count, max), (499_500, 1000, 999));
    assert_eq!(cells[0].read().1, 1000);
}

#[cfg(feature = "merge")]
mod multi_topology {
    use std::time::Instant;

    use daedalus_abi::counting::counted;
    use daedalus_cpu::CpuBackend;
    use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
    use daedalus_host::{LoadOptions, LoadedHost};
    use daedalus_macros::node;
    use daedalus_planner::{Config, plan};
    use daedalus_registry::Registry;
    use daedalus_types::{TypeExpr, TypeKey, Typed};

    /// Non-inline payload (> 16 B) so every edge exercises `Spare::Readers` / `Spare::Taker` pooling.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Payload([u64; 8]);

    impl Typed for Payload {
        const KEY: TypeKey = TypeKey::new("no_alloc:payload");
        const EXPR: TypeExpr = TypeExpr::Opaque(Self::KEY);
    }

    #[node(id = "na.stage1", inputs(x), outputs(out))]
    fn stage1(x: i64) -> Payload {
        Payload([x as u64, 1, 2, 3, 4, 5, 6, 7])
    }

    #[node(id = "na.stage2", inputs(p), outputs(out))]
    fn stage2(p: &Payload) -> Payload {
        let mut d = p.0;
        d[0] = d[0].wrapping_add(10);
        Payload(d)
    }

    #[node(id = "na.stage3", inputs(p), outputs(out))]
    fn stage3(p: &Payload) -> Payload {
        let mut d = p.0;
        d[0] = d[0].wrapping_add(100);
        Payload(d)
    }

    #[node(id = "na.export", inputs(p), outputs(out))]
    fn export(p: &Payload) -> Payload {
        let mut d = p.0;
        d[1] = d[0].wrapping_mul(3);
        Payload(d)
    }

    #[node(id = "na.pair", inputs(left, right), outputs(depth, meta))]
    fn pair(left: &Payload, right: &Payload) -> (Payload, Payload) {
        let mut depth = left.0;
        depth[0] = left.0[0].wrapping_add(right.0[0]);
        let mut meta = right.0;
        meta[0] = left.0[0].wrapping_sub(right.0[0]);
        (Payload(depth), Payload(meta))
    }

    fn registry() -> Registry {
        let mut reg = Registry::new();
        reg.register_all(&[
            &STAGE1_NODE,
            &STAGE2_NODE,
            &STAGE3_NODE,
            &EXPORT_NODE,
            &PAIR_NODE,
        ])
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

    fn load(body: GraphBody) -> LoadedHost {
        let reg = registry();
        let planned = plan(
            &body,
            &reg,
            &[&CpuBackend],
            &Config {
                merge: false,
                ..Config::default()
            },
        )
        .expect("plan");
        LoadedHost::load(planned, LoadOptions::default()).expect("load")
    }

    fn bridge(ports: &[(&str, &str)]) -> NodeDoc {
        let mut host = NodeDoc::new("host");
        host.kind = NodeKindDoc::HostBridge;
        for &(name, ty) in ports {
            host.port_types.insert(name.into(), ty.into());
        }
        host
    }

    /// 5-node fan-out graph with 3 simultaneous host outputs (`out_a`, `out_b`, `out_c`):
    /// host.in -> stage1 --+--> export_a -> host.out_a
    ///                     +--> stage2 --+--> export_b -> host.out_b
    ///                                   +--> stage3   -> host.out_c
    fn fanout_host() -> LoadedHost {
        let body = GraphBody {
            nodes: vec![
                bridge(&[
                    ("in", "i64"),
                    ("out_a", "no_alloc:payload"),
                    ("out_b", "no_alloc:payload"),
                    ("out_c", "no_alloc:payload"),
                ]),
                NodeDoc::new("na.stage1"),
                NodeDoc::new("na.export"),
                NodeDoc::new("na.stage2"),
                NodeDoc::new("na.export"),
                NodeDoc::new("na.stage3"),
            ],
            edges: vec![
                edge((0, "in"), (1, "x")),
                edge((1, "out"), (2, "p")),
                edge((2, "out"), (0, "out_a")),
                edge((1, "out"), (3, "p")),
                edge((3, "out"), (4, "p")),
                edge((4, "out"), (0, "out_b")),
                edge((3, "out"), (5, "p")),
                edge((5, "out"), (0, "out_c")),
            ],
            groups: Vec::new(),
        };
        load(body)
    }

    /// 2-input stereo join graph with 2 simultaneous host outputs (`out_depth`, `out_meta`):
    /// host.left  -> stage1_l --+
    ///                          +--> pair --+--> host.out_depth
    /// host.right -> stage1_r --+           +--> host.out_meta
    fn stereo_host() -> LoadedHost {
        let body = GraphBody {
            nodes: vec![
                bridge(&[
                    ("left", "i64"),
                    ("right", "i64"),
                    ("out_depth", "no_alloc:payload"),
                    ("out_meta", "no_alloc:payload"),
                ]),
                NodeDoc::new("na.stage1"),
                NodeDoc::new("na.stage1"),
                NodeDoc::new("na.pair"),
            ],
            edges: vec![
                edge((0, "left"), (1, "x")),
                edge((0, "right"), (2, "x")),
                edge((1, "out"), (3, "left")),
                edge((2, "out"), (3, "right")),
                edge((3, "depth"), (0, "out_depth")),
                edge((3, "meta"), (0, "out_meta")),
            ],
            groups: Vec::new(),
        };
        load(body)
    }

    fn run_fanout_tick(loaded: &mut LoadedHost, i: i64) {
        let host = loaded.host();
        host.feed_inline("in", &i.to_le_bytes()).unwrap();
        let report = loaded.step().unwrap();
        assert_eq!(report.step_calls, 5);
        assert_eq!(report.faults, 0);
        let a = loaded.host().take::<Payload>("out_a").unwrap().unwrap();
        let b = loaded.host().take::<Payload>("out_b").unwrap().unwrap();
        let c = loaded.host().take::<Payload>("out_c").unwrap().unwrap();
        assert_eq!(a.0[0], i as u64);
        assert_eq!(b.0[0], (i as u64).wrapping_add(10));
        assert_eq!(c.0[0], (i as u64).wrapping_add(110));
    }

    fn run_stereo_tick(loaded: &mut LoadedHost, i: i64) {
        let host = loaded.host();
        host.feed_inline("left", &(i + 5).to_le_bytes()).unwrap();
        host.feed_inline("right", &i.to_le_bytes()).unwrap();
        let report = loaded.step().unwrap();
        assert_eq!(report.step_calls, 3);
        assert_eq!(report.faults, 0);
        let d = loaded.host().take::<Payload>("out_depth").unwrap().unwrap();
        let m = loaded.host().take::<Payload>("out_meta").unwrap().unwrap();
        assert_eq!(d.0[0], (2 * i + 5) as u64);
        assert_eq!(m.0[0], 5);
    }

    #[test]
    fn multi_output_fanout_and_stereo_join_allocate_nothing_in_steady_state() {
        let mut fanout = fanout_host();
        for i in 0..16_i64 {
            run_fanout_tick(&mut fanout, i);
        }
        let ((), fanout_allocs) = counted(|| {
            for i in 16..1016_i64 {
                run_fanout_tick(&mut fanout, i);
            }
        });
        assert_eq!(
            fanout_allocs, 0,
            "5-node 3-output fan-out allocated {fanout_allocs} times over 1,000 steady ticks"
        );

        let mut stereo = stereo_host();
        for i in 0..16_i64 {
            run_stereo_tick(&mut stereo, i);
        }
        let ((), stereo_allocs) = counted(|| {
            for i in 16..1016_i64 {
                run_stereo_tick(&mut stereo, i);
            }
        });
        assert_eq!(
            stereo_allocs, 0,
            "2-input stereo join 2-output allocated {stereo_allocs} times over 1,000 steady ticks"
        );
    }

    #[test]
    #[ignore = "steady-state tick latency benchmark; run with --release -- --ignored --nocapture"]
    fn bench_multi_node_fanout_and_stereo_join() {
        use std::io::Write;
        const TICKS: usize = 10_000;
        let mut samples = Vec::with_capacity(TICKS);
        let mut report = |label: &str, f: &mut dyn FnMut(usize)| {
            samples.clear();
            let wall = Instant::now();
            for i in 0..TICKS {
                let t0 = Instant::now();
                f(i);
                samples.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
            }
            let wall_s = wall.elapsed().as_secs_f64();
            samples.sort_by(f64::total_cmp);
            let avg = samples.iter().sum::<f64>() / samples.len() as f64;
            let pct = |p: usize| samples[(p * (samples.len() - 1)).div_ceil(100)];
            let mut out = std::io::stderr().lock();
            let _ = writeln!(
                out,
                "BENCH_CPU_{label} ticks={TICKS} wall_ms={:.3} fps={:.1} avg_us={avg:.3} p50_us={:.3} p90_us={:.3} p99_us={:.3} max_us={:.3}",
                wall_s * 1_000.0,
                TICKS as f64 / wall_s,
                pct(50),
                pct(90),
                pct(99),
                samples[samples.len() - 1],
            );
        };

        let mut fanout = fanout_host();
        for i in 0..64_i64 {
            run_fanout_tick(&mut fanout, i);
        }
        report("FANOUT_5NODE_3OUT", &mut |i| {
            run_fanout_tick(&mut fanout, i as i64)
        });

        let mut stereo = stereo_host();
        for i in 0..64_i64 {
            run_stereo_tick(&mut stereo, i);
        }
        report("STEREO_2IN_2OUT", &mut |i| {
            run_stereo_tick(&mut stereo, i as i64)
        });
    }
}
