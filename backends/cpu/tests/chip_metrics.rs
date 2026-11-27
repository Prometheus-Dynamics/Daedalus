//! Zero-alloc stage metrics, frame-budget overrun detection, and deterministic little-endian wire
//! encoding for bare-metal pipelines.

#![cfg(feature = "chip")]

use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_PIPELINE_BUDGET, TAG_STAGE_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    BudgetStatus, PipelineBudget, StageMetrics, StageStat, decode_pipeline_budget,
    decode_stage_metrics,
};

#[test]
fn structs_stay_compact_and_const_constructible() {
    const METRICS: StageMetrics<4> = StageMetrics::new();
    const BUDGET: PipelineBudget<4> = PipelineBudget::new(33_333);

    assert_eq!(METRICS.len(), 4);
    assert!(!METRICS.is_empty());
    assert_eq!(BUDGET.target_us(), 33_333);
    assert_eq!(BUDGET.frames(), 0);
    assert_eq!(BUDGET.overruns(), 0);

    assert_eq!(size_of::<StageStat>(), 20);
    assert!(size_of::<StageMetrics<4>>() <= 84);
    assert!(size_of::<PipelineBudget<4>>() <= 120);
    assert_eq!(StageMetrics::<4>::WIRE_LEN, 84);
    assert_eq!(PipelineBudget::<4>::WIRE_LEN, 116);
}

#[test]
fn integer_ema_tracks_min_max_bottleneck_and_converges_without_stalling() {
    let mut metrics = StageMetrics::<3>::with_ema_shift(3);
    assert_eq!(metrics.bottleneck(), None);

    // First sample primes min, max, and EMA.
    assert!(metrics.record(0, 1_000));
    assert!(metrics.record(1, 4_000));
    assert!(metrics.record(2, 2_000));
    assert!(!metrics.record(3, 500));

    assert_eq!(
        metrics.stage(1),
        Some(&StageStat {
            last_us: 4_000,
            min_us: 4_000,
            max_us: 4_000,
            ema_us: 4_000,
            count: 1,
        })
    );
    assert_eq!(metrics.bottleneck(), Some((1, 4_000)));
    assert_eq!(metrics.total_last_us(), 7_000);
    assert_eq!(metrics.total_ema_us(), 7_000);

    // Repeated 1_001 us samples converge all the way to 1_001 despite shift=3.
    for _ in 0..8 {
        metrics.record(0, 1_001);
    }
    let s0 = metrics.stage(0).unwrap();
    assert_eq!(s0.min_us, 1_000);
    assert_eq!(s0.max_us, 1_001);
    assert_eq!(s0.ema_us, 1_001);
    assert_eq!(s0.count, 9);

    // Step down converges cleanly as well.
    for _ in 0..64 {
        metrics.record(1, 2_000);
    }
    let s1 = metrics.stage(1).unwrap();
    assert_eq!(s1.min_us, 2_000);
    assert_eq!(s1.max_us, 4_000);
    assert_eq!(s1.ema_us, 2_000);

    metrics.reset();
    assert_eq!(metrics.bottleneck(), None);
    assert_eq!(metrics.stage(0), Some(&StageStat::EMPTY));
}

#[test]
fn pipeline_budget_detects_overruns_and_tracks_headroom() {
    // 4-stage pipeline: capture / demosaic / detect / blit against 30 FPS (33_333 us).
    let mut budget = PipelineBudget::<4>::new(33_333);

    // Frame 1: in budget (20_000 us total -> 13_333 us headroom).
    assert!(budget.record_stage(0, 4_000));
    assert!(budget.record_stage(1, 5_000));
    assert!(budget.record_stage(2, 8_000));
    assert!(budget.record_stage(3, 3_000));
    assert!(!budget.record_stage(4, 100));
    let s1 = budget.finish_frame();
    assert_eq!(
        s1,
        BudgetStatus {
            frame_us: 20_000,
            target_us: 33_333,
            overrun_us: 0,
        }
    );
    assert!(!s1.is_overrun());
    assert_eq!(s1.headroom_us(), 13_333);
    assert_eq!(budget.overruns(), 0);
    assert_eq!(budget.headroom_us(), 13_333);

    // Frame 2: overrun by 4_667 us via record_frame.
    let s2 = budget.record_frame(&[5_000, 6_000, 22_000, 5_000]);
    assert!(s2.is_overrun());
    assert_eq!(s2.frame_us, 38_000);
    assert_eq!(s2.overrun_us, 4_667);
    assert_eq!(s2.headroom_us(), 0);
    assert_eq!(budget.overruns(), 1);
    assert_eq!(budget.max_overrun_us(), 4_667);

    // Frame 3: externally timed wall-clock frame with larger overrun (41_333 us -> +8_000 us).
    let s3 = budget.finish_frame_with(41_333);
    assert_eq!(s3.overrun_us, 8_000);
    assert_eq!(budget.frames(), 3);
    assert_eq!(budget.overruns(), 2);
    assert_eq!(budget.max_overrun_us(), 8_000);
    assert_eq!(budget.metrics().bottleneck().map(|(i, _)| i), Some(2));

    // Retuning target frame period to 60 FPS (16_667 us) updates target immediately.
    budget.set_target_us(16_667);
    assert_eq!(budget.target_us(), 16_667);
    budget.reset();
    assert_eq!(budget.frames(), 0);
    assert_eq!(budget.overruns(), 0);
    assert_eq!(budget.max_overrun_us(), 0);
    assert_eq!(budget.target_us(), 16_667);
}

#[test]
fn metrics_and_budget_binary_wire_round_trip_with_zero_device_alloc() {
    let mut budget = PipelineBudget::<4>::new(33_333);
    let mut metrics_buf = [0u8; StageMetrics::<4>::WIRE_LEN];
    let mut budget_buf = [0u8; PipelineBudget::<4>::WIRE_LEN];

    let ((m_len, b_len, decoded_m, decoded_b), allocated) = counted(|| {
        budget.record_frame(&[3_200, 4_100, 11_500, 2_800]);
        budget.record_frame(&[3_500, 4_400, 24_000, 3_100]);
        let m_len = budget.metrics().encode(&mut metrics_buf).unwrap();
        let b_len = budget.encode(&mut budget_buf).unwrap();
        let decoded_m = StageMetrics::<4>::decode(&metrics_buf[..m_len]).unwrap();
        let decoded_b = PipelineBudget::<4>::decode(&budget_buf[..b_len]).unwrap();
        (m_len, b_len, decoded_m, decoded_b)
    });

    assert_eq!(allocated, 0);
    assert_eq!(m_len, StageMetrics::<4>::WIRE_LEN);
    assert_eq!(b_len, PipelineBudget::<4>::WIRE_LEN);
    assert_eq!(&metrics_buf[..4], &[TAG_STAGE_METRICS, WIRE_VERSION, 3, 4]);
    assert_eq!(&budget_buf[..4], &[TAG_PIPELINE_BUDGET, WIRE_VERSION, 3, 4]);
    assert_eq!(decoded_m, *budget.metrics());
    assert_eq!(decoded_b, budget);

    // Matching host-side dynamic decoders work without compile-time N.
    let host_m = decode_stage_metrics(&metrics_buf[..m_len]).unwrap();
    assert_eq!(host_m.ema_shift, 3);
    assert_eq!(host_m.stages.as_slice(), budget.metrics().stages());

    let host_b = decode_pipeline_budget(&budget_buf[..b_len]).unwrap();
    assert_eq!(host_b.target_us, 33_333);
    assert_eq!(host_b.overruns, 1);
    assert_eq!(host_b.max_overrun_us, 35_000 - 33_333);
    assert_eq!(host_b.frame, *budget.frame());
    assert_eq!(host_b.stages.as_slice(), budget.metrics().stages());

    // Error handling: bad tag, bad version, wrong stage count, truncation, trailing bytes, tiny buf.
    let mut bad_tag = budget_buf;
    bad_tag[0] = TAG_STAGE_METRICS;
    assert_eq!(PipelineBudget::<4>::decode(&bad_tag), Err(WireError));
    assert_eq!(decode_pipeline_budget(&bad_tag), Err(WireError));

    let mut bad_ver = metrics_buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(StageMetrics::<4>::decode(&bad_ver), Err(WireError));
    assert_eq!(decode_stage_metrics(&bad_ver), Err(WireError));

    assert_eq!(StageMetrics::<3>::decode(&metrics_buf), Err(WireError));
    assert_eq!(
        PipelineBudget::<4>::decode(&budget_buf[..b_len - 1]),
        Err(WireError)
    );
    let mut trailing = budget_buf.to_vec();
    trailing.push(0);
    assert_eq!(decode_pipeline_budget(&trailing), Err(WireError));

    let mut small = [0u8; 16];
    assert_eq!(budget.encode(&mut small), Err(WireError));
    assert_eq!(budget.metrics().encode(&mut small), Err(WireError));
}
