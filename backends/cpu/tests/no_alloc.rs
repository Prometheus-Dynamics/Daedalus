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

    /// Blocking-rate primary source: produces one non-inline payload every tick (`seq = 1, 2, ...`).
    #[node(id = "na.primary_src", outputs(out), state(u64))]
    fn primary_src(seq: &mut u64) -> Payload {
        *seq += 1;
        Payload([*seq, 10, 0, 0, 0, 0, 0, 0])
    }

    /// Non-blocking IMU source: produces `Some` every 3rd tick and `None` otherwise.
    #[node(id = "na.imu_src", outputs(out), state(u64))]
    fn imu_src(tick: &mut u64) -> Option<Payload> {
        *tick += 1;
        (*tick)
            .is_multiple_of(3)
            .then(|| Payload([*tick, 1_000 + *tick, 0, 0, 0, 0, 0, 0]))
    }

    /// Non-blocking orientation source: produces `Some` every 5th tick and `None` otherwise.
    #[node(id = "na.orient_src", outputs(out), state(u64))]
    fn orient_src(tick: &mut u64) -> Option<Payload> {
        *tick += 1;
        (*tick)
            .is_multiple_of(5)
            .then(|| Payload([*tick, 2_000 + *tick, 0, 0, 0, 0, 0, 0]))
    }

    #[derive(Default)]
    struct FuseState {
        last_imu: u64,
        last_orient: u64,
        imu_updates: u64,
        orient_updates: u64,
    }

    /// Joint fusion node mixing a required high-rate primary payload with optional multi-rate
    /// sensor payloads delivered over `LatestOnly` edges. Fresh sensor arrivals update state
    /// without double-integrating stale samples on ticks where a non-blocking sensor emits `None`.
    #[node(
        id = "na.imu_fuse",
        inputs(primary, imu, orient),
        outputs(fused),
        state(FuseState)
    )]
    fn imu_fuse(
        primary: &Payload,
        imu: Option<&Payload>,
        orient: Option<&Payload>,
        state: &mut FuseState,
    ) -> Payload {
        let imu_fresh = match imu {
            Some(s) => {
                state.last_imu = s.0[0];
                state.imu_updates += 1;
                s.0[0]
            }
            None => 0,
        };
        let orient_fresh = match orient {
            Some(s) => {
                state.last_orient = s.0[0];
                state.orient_updates += 1;
                s.0[0]
            }
            None => 0,
        };
        Payload([
            primary.0[0],
            imu_fresh,
            orient_fresh,
            state.last_imu,
            state.last_orient,
            state.imu_updates,
            state.orient_updates,
            0,
        ])
    }

    fn registry() -> Registry {
        let mut reg = Registry::new();
        reg.register_all(&[
            &STAGE1_NODE,
            &STAGE2_NODE,
            &STAGE3_NODE,
            &EXPORT_NODE,
            &PAIR_NODE,
            &PRIMARY_SRC_NODE,
            &IMU_SRC_NODE,
            &ORIENT_SRC_NODE,
            &IMU_FUSE_NODE,
        ])
        .unwrap();
        reg
    }

    fn edge(from: (u32, &str), to: (u32, &str)) -> EdgeDoc {
        edge_with(from, to, EdgePolicyDoc::default())
    }

    fn edge_with(from: (u32, &str), to: (u32, &str), policy: EdgePolicyDoc) -> EdgeDoc {
        EdgeDoc {
            from: PortRefDoc {
                node: from.0,
                port: from.1.into(),
            },
            to: PortRefDoc {
                node: to.0,
                port: to.1.into(),
            },
            policy,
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

    /// Multi-rate self-stepping sensor fusion graph:
    /// primary_src (every tick) -----> imu_fuse -> host.fused
    /// imu_src (every 3rd, LatestOnly) --^
    /// orient_src (every 5th, LatestOnly)-^
    fn multi_rate_sources_host() -> LoadedHost {
        let body = GraphBody {
            nodes: vec![
                bridge(&[("fused", "no_alloc:payload")]),
                NodeDoc::new("na.primary_src"),
                NodeDoc::new("na.imu_src"),
                NodeDoc::new("na.orient_src"),
                NodeDoc::new("na.imu_fuse"),
            ],
            edges: vec![
                edge((1, "out"), (4, "primary")),
                edge_with((2, "out"), (4, "imu"), EdgePolicyDoc::LatestOnly),
                edge_with((3, "out"), (4, "orient"), EdgePolicyDoc::LatestOnly),
                edge((4, "fused"), (0, "fused")),
            ],
            groups: Vec::new(),
        };
        load(body)
    }

    /// Host-fed burst/slow sensor fusion graph exercising `LatestOnly` backpressure safety:
    /// host.primary -> stage1 ------------> imu_fuse -> host.fused
    /// host.imu (LatestOnly, 5x bursts) ---^
    /// host.orient (LatestOnly, 1/4 rate) -^
    fn burst_sensor_fusion_host() -> LoadedHost {
        let body = GraphBody {
            nodes: vec![
                bridge(&[
                    ("primary", "i64"),
                    ("imu", "no_alloc:payload"),
                    ("orient", "no_alloc:payload"),
                    ("fused", "no_alloc:payload"),
                ]),
                NodeDoc::new("na.stage1"),
                NodeDoc::new("na.imu_fuse"),
            ],
            edges: vec![
                edge((0, "primary"), (1, "x")),
                edge((1, "out"), (2, "primary")),
                edge_with((0, "imu"), (2, "imu"), EdgePolicyDoc::LatestOnly),
                edge_with((0, "orient"), (2, "orient"), EdgePolicyDoc::LatestOnly),
                edge((2, "fused"), (0, "fused")),
            ],
            groups: Vec::new(),
        };
        load(body)
    }

    #[test]
    fn multi_rate_non_blocking_sensors_and_primary_source_fuse_with_zero_allocs() {
        let mut loaded = multi_rate_sources_host();
        // Verify startup before any IMU/orientation sample arrives (ticks 1..2), first arrivals
        // (ticks 3 and 5), no double-delivery on ticks where non-blocking sensors return None,
        // and zero starvation of the primary stream.
        for tick in 1..=20u64 {
            let report = loaded.step().unwrap();
            assert_eq!(report.faults, 0);
            assert_eq!(report.skipped, 0);
            let fused = loaded.host().take::<Payload>("fused").unwrap().unwrap();
            let want_imu_fresh = if tick.is_multiple_of(3) { tick } else { 0 };
            let want_orient_fresh = if tick.is_multiple_of(5) { tick } else { 0 };
            let want_last_imu = (tick / 3) * 3;
            let want_last_orient = (tick / 5) * 5;
            assert_eq!(fused.0[0], tick, "primary sequence mismatch at tick {tick}");
            assert_eq!(
                fused.0[1], want_imu_fresh,
                "fresh IMU arrival mismatch at tick {tick}"
            );
            assert_eq!(
                fused.0[2], want_orient_fresh,
                "fresh orientation arrival mismatch at tick {tick}"
            );
            assert_eq!(fused.0[3], want_last_imu);
            assert_eq!(fused.0[4], want_last_orient);
            assert_eq!(fused.0[5], tick / 3);
            assert_eq!(fused.0[6], tick / 5);
        }
        // Steady-state 1,000 ticks: zero starvation, zero stalls, zero heap allocations.
        let ((), allocs) = counted(|| {
            for tick in 21..=1020u64 {
                let report = loaded.step().unwrap();
                assert_eq!(report.faults, 0);
                assert_eq!(report.skipped, 0);
                let fused = loaded.host().take::<Payload>("fused").unwrap().unwrap();
                assert_eq!(fused.0[0], tick);
                assert_eq!(fused.0[1], if tick.is_multiple_of(3) { tick } else { 0 });
                assert_eq!(fused.0[2], if tick.is_multiple_of(5) { tick } else { 0 });
                assert_eq!(fused.0[3], (tick / 3) * 3);
                assert_eq!(fused.0[4], (tick / 5) * 5);
            }
        });
        assert_eq!(
            allocs, 0,
            "multi-rate 3-source sensor fusion allocated {allocs} times over 1,000 steady ticks"
        );

        // Over-speed burst IMU (5x per tick) + slow orientation (every 4th tick) over LatestOnly:
        // zero backpressure stalls (`EdgeFull`), newest burst value wins, zero dropped primary ticks.
        let mut burst = burst_sensor_fusion_host();
        let imu_samples: Vec<std::sync::Arc<Payload>> = (0..10u64)
            .map(|n| std::sync::Arc::new(Payload([n + 1, 100 + n, 0, 0, 0, 0, 0, 0])))
            .collect();
        let orient_samples: Vec<std::sync::Arc<Payload>> = (0..4u64)
            .map(|n| std::sync::Arc::new(Payload([n + 1, 200 + n, 0, 0, 0, 0, 0, 0])))
            .collect();

        let mut last_orient = 0u64;
        for tick in 1..=16u64 {
            // Burst 5 IMU samples before one primary tick: LatestOnly evicts older samples cleanly.
            let mut last_imu = 0u64;
            for b in 0..5usize {
                let idx = ((tick as usize) + b) % imu_samples.len();
                last_imu = imu_samples[idx].0[0];
                burst
                    .host()
                    .feed_typed("imu", std::sync::Arc::clone(&imu_samples[idx]))
                    .unwrap();
            }
            let mut orient_fresh = 0u64;
            if tick.is_multiple_of(4) {
                let idx = ((tick / 4) as usize) % orient_samples.len();
                orient_fresh = orient_samples[idx].0[0];
                last_orient = orient_fresh;
                burst
                    .host()
                    .feed_typed("orient", std::sync::Arc::clone(&orient_samples[idx]))
                    .unwrap();
            }
            burst
                .host()
                .feed_inline("primary", &(tick as i64).to_le_bytes())
                .unwrap();
            let report = burst.step().unwrap();
            assert_eq!(report.faults, 0);
            let fused = burst.host().take::<Payload>("fused").unwrap().unwrap();
            assert_eq!(fused.0[0], tick);
            assert_eq!(fused.0[1], last_imu);
            assert_eq!(fused.0[2], orient_fresh);
            assert_eq!(fused.0[4], last_orient);
        }
        let ((), burst_allocs) = counted(|| {
            for tick in 17..=1016u64 {
                let mut last_imu = 0u64;
                for b in 0..5usize {
                    let idx = ((tick as usize) + b) % imu_samples.len();
                    last_imu = imu_samples[idx].0[0];
                    burst
                        .host()
                        .feed_typed("imu", std::sync::Arc::clone(&imu_samples[idx]))
                        .unwrap();
                }
                let mut orient_fresh = 0u64;
                if tick.is_multiple_of(4) {
                    let idx = ((tick / 4) as usize) % orient_samples.len();
                    orient_fresh = orient_samples[idx].0[0];
                    last_orient = orient_fresh;
                    burst
                        .host()
                        .feed_typed("orient", std::sync::Arc::clone(&orient_samples[idx]))
                        .unwrap();
                }
                burst
                    .host()
                    .feed_inline("primary", &(tick as i64).to_le_bytes())
                    .unwrap();
                let report = burst.step().unwrap();
                assert_eq!(report.faults, 0);
                let fused = burst.host().take::<Payload>("fused").unwrap().unwrap();
                assert_eq!(fused.0[0], tick);
                assert_eq!(fused.0[1], last_imu);
                assert_eq!(fused.0[2], orient_fresh);
                assert_eq!(fused.0[4], last_orient);
            }
        });
        assert_eq!(
            burst_allocs, 0,
            "burst/slow multi-rate fusion allocated {burst_allocs} times over 1,000 steady ticks"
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
