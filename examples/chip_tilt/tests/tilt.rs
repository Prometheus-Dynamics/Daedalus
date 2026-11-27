//! End-to-end zero-alloc tests for the static tilt-to-threshold/mode chip graph, host batch
//! tuning, `ParamTable<4>` interop, and generated-source freshness.

#[path = "../examples/generate.rs"]
#[allow(dead_code)]
mod generate;

use daedalus_abi::counting::{CountingAlloc, counted};
use daedalus_chip_tilt::{Graph, PARAM_NAMES, PARAMS};
use daedalus_cpu::chip::{ParamError, ParamTable, ParamUpdate, Scalar, Tunable};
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
