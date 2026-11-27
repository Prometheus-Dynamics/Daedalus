//! End-to-end zero-alloc tests for the static tilt-to-threshold/mode chip graph, host batch
//! tuning, `ParamTable<4>` interop, and generated-source freshness.

#[path = "../examples/generate.rs"]
#[allow(dead_code)]
mod generate;

use core::cell::Cell;

use daedalus_abi::counting::{CountingAlloc, counted};
use daedalus_chip_tilt::{Graph, PARAM_NAMES, PARAMS, tilt_timed};
use daedalus_cpu::chip::{
    BudgetStatus, ParamError, ParamTable, ParamUpdate, PipelineBudget, Scalar, StageClock, Tunable,
};
use daedalus_cpu::param_host::{decode_updates, encode_updates};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

#[test]
fn generated_module_is_fresh() {
    let expected = generate::generate_source();
    let checked_in = include_str!("../generated/tilt.rs");
    assert_eq!(
        checked_in, expected,
        "generated/tilt.rs is stale; run `cargo run -p daedalus-chip-tilt --features plan --example generate`"
    );

    let expected_timed = generate::generate_timed_source();
    let checked_in_timed = include_str!("../generated/tilt_timed.rs");
    assert_eq!(
        checked_in_timed, expected_timed,
        "generated/tilt_timed.rs is stale; run `cargo run -p daedalus-chip-tilt --features plan --example generate`"
    );
}

#[test]
fn tilt_drives_clamped_threshold_and_auto_mode_with_live_host_overrides() {
    let mut graph = Graph::new();

    // Neutral tilt (0 g) -> threshold = base (128), auto mode = 1.
    graph.push_accel_x(0).unwrap();
    graph.tick().unwrap();
    assert_eq!(graph.pop_threshold(), Some(128));
    assert_eq!(graph.pop_mode(), Some(1));

    // Step to +1.0 g with alpha = 1.0 -> smoothed tilt = 1.0 -> threshold = 128 + 64 = 192,
    // auto mode = 2 (|tilt| >= 0.45).
    graph.set_smooth_alpha(1.0).unwrap();
    graph.push_accel_x(16_384).unwrap();
    graph.tick().unwrap();
    assert_eq!(graph.pop_threshold(), Some(192));
    assert_eq!(graph.pop_mode(), Some(2));

    // Host sends one batched byte payload updating base=240, span=64 (clamps to 255 at +1g),
    // and forcing mode.override_mode=3.
    let batch = encode_updates(
        &PARAM_NAMES,
        &PARAMS,
        &[
            ("threshold.base", Scalar::U8(240)),
            ("threshold.span", Scalar::U8(64)),
            ("mode.override_mode", Scalar::U8(3)),
        ],
    )
    .unwrap();
    assert_eq!(graph.apply_updates(&batch), Ok(3));

    graph.push_accel_x(16_384).unwrap();
    graph.tick().unwrap();
    assert_eq!(graph.pop_threshold(), Some(255));
    assert_eq!(graph.pop_mode(), Some(3));

    // Negative full-scale tilt (-1.0 g) with base=20, span=64 clamps to 0; clearing override
    // returns to auto mode 2.
    let clear = encode_updates(
        &PARAM_NAMES,
        &PARAMS,
        &[
            ("threshold.base", Scalar::U8(20)),
            ("mode.override_mode", Scalar::U8(0)),
        ],
    )
    .unwrap();
    assert_eq!(graph.apply_updates(&clear), Ok(2));

    graph.push_accel_x(-16_384).unwrap();
    graph.tick().unwrap();
    assert_eq!(graph.pop_threshold(), Some(0));
    assert_eq!(graph.pop_mode(), Some(2));
}

#[test]
fn steady_state_ticks_batch_updates_and_param_table_mirror_allocate_nothing() {
    let mut graph = Graph::new();
    let mut table = ParamTable::try_new(
        &PARAMS,
        [
            Scalar::F32(0.25),
            Scalar::U8(128),
            Scalar::U8(64),
            Scalar::U8(0),
        ],
    )
    .unwrap();

    let batch = encode_updates(
        &PARAM_NAMES,
        &PARAMS,
        &[
            ("smooth.alpha", Scalar::F32(0.5)),
            ("threshold.base", Scalar::U8(160)),
            ("mode.override_mode", Scalar::U8(4)),
        ],
    )
    .unwrap();

    // Out-of-range override (> 4) is rejected atomically by ParamTable.
    let mut bad = [0u8; 2 * ParamUpdate::MAX_LEN];
    let n1 = ParamUpdate {
        id: 1,
        value: Scalar::U8(10),
    }
    .to_slice(&mut bad)
    .unwrap();
    let n2 = ParamUpdate {
        id: 3,
        value: Scalar::U8(9),
    }
    .to_slice(&mut bad[n1..])
    .unwrap();

    let mut snap = [0u8; ParamTable::<4>::MAX_SNAPSHOT_LEN];
    let ((applied_table, applied_graph, bad_res, snap_len), allocated) = counted(|| {
        let a = table.apply_updates(&batch).unwrap();
        let b = graph.apply_updates(&batch).unwrap();
        let bad_res = table.apply_updates(&bad[..n1 + n2]);
        for i in 0..1000_i16 {
            graph.push_accel_x(i.wrapping_mul(17)).unwrap();
            graph.tick().unwrap();
            let _ = (graph.pop_threshold(), graph.pop_mode());
        }
        let len = graph.encode_snapshot(&mut snap).unwrap();
        (a, b, bad_res, len)
    });

    assert_eq!(allocated, 0);
    assert_eq!((applied_table, applied_graph), (3, 3));
    assert_eq!(bad_res, Err(ParamError::Range));
    assert_eq!(table.get::<u8>(1), Some(160));
    assert_eq!(table.get::<u8>(3), Some(4));

    assert_eq!(
        decode_updates(&PARAM_NAMES, &snap[..snap_len]).unwrap(),
        vec![
            ("smooth.alpha", Scalar::F32(0.5)),
            ("threshold.base", Scalar::U8(160)),
            ("threshold.span", Scalar::U8(64)),
            ("mode.override_mode", Scalar::U8(4)),
        ]
    );
}

struct StepClock<'a> {
    stamps: &'a [u32],
    cursor: Cell<usize>,
}

impl StageClock for StepClock<'_> {
    fn now_us(&self) -> u32 {
        let idx = self.cursor.get();
        self.cursor.set(idx + 1);
        self.stamps[idx]
    }
}

#[test]
fn timed_graph_records_per_stage_durations_and_allocates_nothing() {
    assert_eq!(tilt_timed::STAGE_COUNT, tilt_timed::NODE_IDS.len());
    assert_eq!(tilt_timed::STAGE_COUNT, 3);

    let mut plain = Graph::new();
    let mut timed = tilt_timed::Graph::new();
    let mut budget = PipelineBudget::<{ tilt_timed::STAGE_COUNT }>::new(1_000);

    // Each full tick reads `now_us` 8 times:
    // frame_start, stage0 start/end, stage1 start/end, stage2 start/end, frame_end.
    // Stage durations: smooth=120 us, threshold=80 us, mode=50 us; total=300 us (OnTime).
    let stamps_ok = [1_000, 1_010, 1_130, 1_140, 1_220, 1_230, 1_280, 1_300];
    let clock_ok = StepClock {
        stamps: &stamps_ok,
        cursor: Cell::new(0),
    };

    // Second frame overruns 1_000 us budget (1_250 us total), exercising wraparound around u32::MAX.
    let stamps_over = [
        u32::MAX - 99,
        u32::MAX - 89,
        210, // smooth = 300 us (90 across wrap + 210)
        220,
        620, // threshold = 400 us
        630,
        1_080, // mode = 450 us
        1_150, // total = 1_250 us (100 across wrap + 1_150)
    ];
    let clock_over = StepClock {
        stamps: &stamps_over,
        cursor: Cell::new(0),
    };

    // Third tick has no input pushed: nodes are skipped, only frame start/end are read (2 reads).
    let stamps_idle = [5_000, 5_015];
    let clock_idle = StepClock {
        stamps: &stamps_idle,
        cursor: Cell::new(0),
    };

    let ((st1, out1, st2, out2, st3, out3), allocated) = counted(|| {
        timed.push_accel_x(16_384).unwrap();
        let st1 = timed.step_timed(&clock_ok, &mut budget).unwrap();
        let out1 = (timed.pop_threshold(), timed.pop_mode());

        timed.push_accel_x(-8_192).unwrap();
        let st2 = timed.tick_at_timed(42, &clock_over, &mut budget).unwrap();
        let out2 = (timed.pop_threshold(), timed.pop_mode());

        let st3 = timed.step_timed(&clock_idle, &mut budget).unwrap();
        let out3 = (timed.pop_threshold(), timed.pop_mode());
        (st1, out1, st2, out2, st3, out3)
    });

    assert_eq!(allocated, 0);
    assert_eq!(
        st1,
        BudgetStatus {
            frame_us: 300,
            target_us: 1_000,
            overrun_us: 0,
        }
    );
    assert!(!st1.is_overrun());
    assert_eq!(st1.headroom_us(), 700);
    assert_eq!(
        st2,
        BudgetStatus {
            frame_us: 1_250,
            target_us: 1_000,
            overrun_us: 250,
        }
    );
    assert!(st2.is_overrun());
    assert_eq!(
        st3,
        BudgetStatus {
            frame_us: 15,
            target_us: 1_000,
            overrun_us: 0,
        }
    );
    assert_eq!(out3, (None, None));

    // Outputs must match plain Graph::tick() identically.
    plain.push_accel_x(16_384).unwrap();
    plain.tick().unwrap();
    assert_eq!(out1, (plain.pop_threshold(), plain.pop_mode()));
    plain.push_accel_x(-8_192).unwrap();
    plain.tick_at(42).unwrap();
    assert_eq!(out2, (plain.pop_threshold(), plain.pop_mode()));

    // Check recorded per-stage and frame metrics (only 2 executions per stage; idle tick skipped them).
    assert_eq!(budget.frame().count, 3);
    assert_eq!(budget.overruns(), 1);
    assert_eq!(budget.max_overrun_us(), 250);
    assert_eq!(budget.frame().last_us, 15);
    assert_eq!(budget.frame().min_us, 15);
    assert_eq!(budget.frame().max_us, 1_250);

    let metrics = budget.metrics();
    let s0 = metrics.stage(0).unwrap();
    assert_eq!(
        (s0.count, s0.last_us, s0.min_us, s0.max_us),
        (2, 300, 120, 300)
    );
    let s1 = metrics.stage(1).unwrap();
    assert_eq!(
        (s1.count, s1.last_us, s1.min_us, s1.max_us),
        (2, 400, 80, 400)
    );
    let s2 = metrics.stage(2).unwrap();
    assert_eq!(
        (s2.count, s2.last_us, s2.min_us, s2.max_us),
        (2, 450, 50, 450)
    );
    // EMA is primed to sample 1 (120, 80, 50), then shifts 1/8 toward sample 2 (300, 400, 450):
    // s0: 120 + (180 >> 3) = 142; s1: 80 + (320 >> 3) = 120; s2: 50 + (400 >> 3) = 100.
    assert_eq!(metrics.bottleneck(), Some((0, s0.ema_us)));
}

#[test]
fn full_observability_audit_rig_steps_and_drains_with_zero_alloc() {
    use daedalus_chip_tilt::audit::AuditRig;
    use daedalus_cpu::chip::StrBuf;

    let mut rig = AuditRig::new();
    let mut tx = [0u8; 160];
    let mut hud = StrBuf::<96>::new();

    let (total_bytes, allocated) = counted(|| {
        let mut bytes = 0usize;
        for tick in 1..=64u32 {
            bytes += rig.step(tick, &mut tx, &mut hud);
        }
        bytes
    });

    assert_eq!(allocated, 0);
    assert!(total_bytes > 0);
    assert!(hud.as_str().contains("30.0 FPS"));
    assert!(hud.as_str().contains("CPU:"));
    assert!(hud.as_str().contains("F:2"));
    assert_eq!(rig.telemetry.faults().total_recorded(), 2);
    assert!(rig.telemetry.faults().is_empty());
}
