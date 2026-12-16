//! Integration tests for `#![no_std]` zero-alloc [`McuDualCoreBarrierMonitor`]:
//! - Balanced -> Skewed (imbalance, barrier_wait_us, barrier_count) -> Saturated
//!   (`overloaded_core_idx = Some(0) / Some(1)`) -> non-latching recovery to Balanced,
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`) for `core0_util_permille`, `core1_util_permille`, `imbalance_permille`, and
//!   `barrier_wait_us`,
//! - Zero-`core::fmt` `/v1/runtime/dual-core` JSON (`write_dual_core_balance_json`,
//!   `WebFrameError`, strictly zero `min` keys), `reset()`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DualCoreBalanceVerdict, DualCoreBarrierConfig, DualCoreBarrierSample,
    McuDualCoreBarrierMonitor, write_dual_core_balance_json,
};

#[test]
fn dual_core_balance_skew_saturation_and_non_latching_recovery() {
    let mut mon: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());

    // 8 balanced 50 Hz frames (20_000 us period): c0=600 pm, c1=550 pm, imb=50 pm, wait=400 us.
    for i in 0..8u32 {
        let v = mon.record(12_000 + i * 50, 11_000 + i * 50, 20_000, 350 + i * 20, 4);
        assert_eq!(v, DualCoreBalanceVerdict::Balanced);
    }
    let bal = mon.snapshot();
    assert_eq!(bal.verdict, DualCoreBalanceVerdict::Balanced);
    assert_eq!(bal.overloaded_core_idx, None);
    assert_eq!(bal.window_frames, 8);
    assert_eq!(bal.skewed_frame_count, 0);
    assert_eq!(bal.saturated_frame_count, 0);
    assert_eq!(bal.barrier_count_overruns, 0);
    assert_eq!(bal.max_barrier_count_observed, 4);
    for st in [
        bal.core0_util_permille,
        bal.core1_util_permille,
        bal.imbalance_permille,
        bal.barrier_wait_us,
    ] {
        assert!(st.p50 <= st.p90);
        assert!(st.p90 <= st.p99);
        assert!(st.p99 <= st.max);
        assert!(st.avg <= st.max);
        assert!(st.max <= st.lifetime_max);
    }

    // Skew via imbalance (c0=750 pm, c1=400 pm -> |c0 - c1| = 350 > 250).
    assert_eq!(
        mon.record(15_000, 8_000, 20_000, 400, 4),
        DualCoreBalanceVerdict::Skewed
    );
    // Skew via barrier_wait_us (2_200 us > 1_500 us).
    assert_eq!(
        mon.record(11_000, 11_000, 20_000, 2_200, 4),
        DualCoreBalanceVerdict::Skewed
    );
    // Skew via barrier_count (12 > 8).
    assert_eq!(
        mon.record_sample(DualCoreBarrierSample {
            core0_busy_us: 11_000,
            core1_busy_us: 11_000,
            frame_period_us: 20_000,
            barrier_wait_us: 400,
            barrier_count: 12,
        }),
        DualCoreBalanceVerdict::Skewed
    );
    let sk = mon.snapshot();
    assert_eq!(sk.verdict, DualCoreBalanceVerdict::Skewed);
    assert_eq!(sk.overloaded_core_idx, None);
    assert_eq!(sk.skewed_frame_count, 3);
    assert_eq!(sk.barrier_count_overruns, 1);
    assert_eq!(sk.max_barrier_count_observed, 12);
    assert_eq!(sk.imbalance_permille.max, 350);
    assert_eq!(sk.barrier_wait_us.max, 2_200);

    // Saturate core 1 (c1 = 920 pm > 850 pm, c0 = 600 pm) -> overloaded_core_idx = Some(1).
    assert_eq!(
        mon.record(12_000, 18_400, 20_000, 500, 4),
        DualCoreBalanceVerdict::Saturated
    );
    let sat1 = mon.snapshot();
    assert_eq!(sat1.verdict, DualCoreBalanceVerdict::Saturated);
    assert_eq!(sat1.overloaded_core_idx, Some(1));

    // Saturate core 0 higher (c0 = 960 pm > c1 = 920 pm) -> overloaded_core_idx = Some(0).
    assert_eq!(
        mon.record(19_200, 18_200, 20_000, 500, 4),
        DualCoreBalanceVerdict::Saturated
    );
    let sat0 = mon.snapshot();
    assert_eq!(sat0.verdict, DualCoreBalanceVerdict::Saturated);
    assert_eq!(sat0.overloaded_core_idx, Some(0));

    // Slide out all skewed & saturated frames with 8 balanced frames -> non-latching recovery,
    // while lifetime peaks and counters retain full history!
    for _ in 0..8 {
        assert_eq!(
            mon.record(11_000, 10_800, 20_000, 300, 3),
            DualCoreBalanceVerdict::Balanced
        );
    }
    let rec = mon.snapshot();
    assert_eq!(rec.verdict, DualCoreBalanceVerdict::Balanced);
    assert_eq!(rec.overloaded_core_idx, None);
    assert_eq!(rec.skewed_frame_count, 0);
    assert_eq!(rec.saturated_frame_count, 0);
    assert_eq!(rec.barrier_count_overruns, 0);
    assert_eq!(rec.max_barrier_count_observed, 3);
    assert_eq!(rec.lifetime_max_barrier_count, 12);
    assert_eq!(rec.core0_util_permille.lifetime_max, 960);
    assert_eq!(rec.core1_util_permille.lifetime_max, 920);
    assert_eq!(rec.barrier_wait_us.lifetime_max, 2_200);
    assert_eq!(rec.lifetime_saturated_frames, 2);
}

#[test]
fn dual_core_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuDualCoreBarrierMonitor<16> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let mut json_buf = [0u8; 1536];

    // Balanced snapshot serializes overloaded_core_idx: null.
    let _ = mon.record(10_000, 10_000, 20_000, 300, 4);
    let bal = mon.snapshot();
    let n_bal = write_dual_core_balance_json(&mut json_buf, &bal).unwrap();
    let s_bal = core::str::from_utf8(&json_buf[..n_bal]).unwrap();
    assert!(s_bal.starts_with("{\"endpoint\":\"/v1/runtime/dual-core\",\"verdict\":\"balanced\""));
    assert!(s_bal.contains("\"overloaded_core_idx\":null"));

    // Saturated core 1 serializes overloaded_core_idx: 1 and omits all min keys.
    let _ = mon.record(12_000, 18_800, 20_000, 1_900, 10);
    let sat = mon.snapshot();
    let n = write_dual_core_balance_json(&mut json_buf, &sat).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/runtime/dual-core\",\"verdict\":\"saturated\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"overloaded_core_idx\":1"));
    assert!(s.contains("\"skewed_frame_count\":1"));
    assert!(s.contains("\"barrier_count_overruns\":1"));
    assert!(s.contains("\"barrier_wait_us\":{\"samples\":2"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 48];
    assert_eq!(
        write_dual_core_balance_json(&mut tiny, &sat),
        Err(WebFrameError)
    );

    // reset() and degenerate W = 0 + frame_period_us = 0 safety.
    mon.reset();
    assert_eq!(mon.snapshot().window_frames, 0);
    assert_eq!(mon.snapshot().lifetime_frames, 0);
    assert_eq!(
        mon.record(10_000, 10_000, 0, 100, 2),
        DualCoreBalanceVerdict::Balanced
    );
    let mut zero_w: McuDualCoreBarrierMonitor<0> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    assert_eq!(
        zero_w.record(10_000, 10_000, 20_000, 200, 4),
        DualCoreBalanceVerdict::Balanced
    );
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuDualCoreBarrierMonitor<32> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let mut out = [0u8; 1536];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(11_000 + (i & 7) * 50, 10_800, 20_000, 350, 4);
        }
        let s = hot.snapshot();
        let len = write_dual_core_balance_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
