//! Integration tests for `#![no_std]` zero-alloc [`McuDualCoreBalanceMonitor`]: pure-32-bit
//! `core_imbalance_permille` & `core_parallel_efficiency_permille`, real-world `72.5% / 29.0%`
//! peer-starvation detection, all 4 non-latching [`CoreBalanceHealth`] states (`Balanced |
//! Skewed | Starved | Saturated`), rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max`
//! (strictly omitting `min`), `write_core_balance_json`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CoreBalanceConfig, CoreBalanceHealth, CoreBalanceSample, McuDualCoreBalanceMonitor,
    core_imbalance_permille, core_parallel_efficiency_permille, write_core_balance_json,
};

#[test]
fn imbalance_parallel_efficiency_health_states_and_recovery() {
    // Exact integer math checks.
    assert_eq!(core_imbalance_permille(0, 0), 0);
    assert_eq!(core_parallel_efficiency_permille(0, 0), 0);
    assert_eq!(core_imbalance_permille(10_000, 10_000), 0);
    assert_eq!(core_parallel_efficiency_permille(10_000, 10_000), 1_000);
    assert_eq!(core_imbalance_permille(10_000, 0), 1_000);
    assert_eq!(core_parallel_efficiency_permille(10_000, 0), 500);
    // Live bottleneck ratio: Core 0 = 72.5% (7250 us), Core 1 = 29.0% (2900 us) on 10 ms period.
    assert_eq!(core_imbalance_permille(7_250, 2_900), 600);
    assert_eq!(core_parallel_efficiency_permille(7_250, 2_900), 700);

    let mut cfg = CoreBalanceConfig::new();
    cfg.window_samples = 4;
    let mut mon: McuDualCoreBalanceMonitor = McuDualCoreBalanceMonitor::new(cfg);
    assert_eq!(mon.health(), CoreBalanceHealth::Balanced);

    // Window 1: Balanced 50%/50% split -> Balanced, efficiency = 1000.
    for i in 0..4u32 {
        let out = mon.record_frame(16_000, 16_000, 32_000);
        assert_eq!(out.core0_permille, 500);
        assert_eq!(out.core1_permille, 500);
        assert_eq!(out.imbalance_permille, 0);
        assert_eq!(out.parallel_efficiency_permille, 1_000);
        assert!(!out.starved_peer);
        assert_eq!(out.health, CoreBalanceHealth::Balanced);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), CoreBalanceHealth::Balanced);

    // Window 2: Skewed (60% / 30% -> imbalance = 500 >= 350, not starved since c0 < 70%).
    for _ in 0..4 {
        let out = mon.record_frame(12_000, 6_000, 20_000);
        assert_eq!(out.imbalance_permille, 500);
        assert_eq!(out.parallel_efficiency_permille, 750);
        assert!(!out.starved_peer);
    }
    assert_eq!(mon.health(), CoreBalanceHealth::Skewed);
    assert_eq!(mon.window_counts().skewed_frames, 4);

    // Window 3: Starved peer (Core 0 = 72.5%, Core 1 = 29.0% -> c0 >= 700 & c1 < 350!).
    for _ in 0..4 {
        let out = mon.record_frame(14_500, 5_800, 20_000);
        assert_eq!(out.core0_permille, 725);
        assert_eq!(out.core1_permille, 290);
        assert_eq!(out.imbalance_permille, 600);
        assert_eq!(out.parallel_efficiency_permille, 700);
        assert!(out.starved_peer);
    }
    assert_eq!(mon.health(), CoreBalanceHealth::Starved);
    assert_eq!(mon.window_counts().starved_peer_frames, 4);

    // Window 4: Saturated on Core 1 (95% >= 90%).
    for _ in 0..4 {
        let _ = mon.record_frame(10_000, 19_000, 20_000);
    }
    assert_eq!(mon.health(), CoreBalanceHealth::Saturated);
    assert_eq!(mon.window_counts().saturated_core1_frames, 4);

    // Window 5: Clean Balanced window recovers automatically while lifetime preserves history.
    for _ in 0..4 {
        let _ = mon.record_sample(CoreBalanceSample {
            core0_active_us: 10_000,
            core1_active_us: 9_600,
            frame_period_us: 20_000,
        });
    }
    assert_eq!(mon.health(), CoreBalanceHealth::Balanced);
    assert_eq!(mon.window_counts().starved_peer_frames, 0);
    assert_eq!(mon.lifetime_counts().starved_peer_frames, 4);
    assert_eq!(mon.lifetime_counts().saturated_core1_frames, 4);
    assert_eq!(mon.core1_stats().max, 480);
    assert_eq!(mon.core1_stats().lifetime_max, 950);

    // Early flush_window promotes active window cleanly.
    let _ = mon.record_frame(19_000, 5_000, 20_000);
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert_eq!(mon.health(), CoreBalanceHealth::Saturated);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = CoreBalanceConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuDualCoreBalanceMonitor = McuDualCoreBalanceMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        let _ = mon.record_frame(14_500, 5_800, 20_000); // 725 / 290, imb 600, eff 700
        let _ = mon.record_frame(15_000, 6_000, 20_000); // 750 / 300, imb 600, eff 700
        let _ = mon.record_frame(14_000, 5_600, 20_000); // 700 / 280, imb 600, eff 700
        let _ = mon.record_frame(14_500, 5_800, 20_000); // 725 / 290, imb 600, eff 700

        let c0 = mon.core0_stats();
        assert_eq!(c0.samples, 4);
        assert_eq!(c0.max, 750);
        assert!(c0.p50 <= c0.p90 && c0.p90 <= c0.p99 && c0.p99 <= c0.max);

        let c1 = mon.core1_stats();
        assert_eq!(c1.max, 300);
        assert!(c1.p50 <= c1.p90 && c1.p90 <= c1.p99 && c1.p99 <= c1.max);

        let imb = mon.imbalance_stats();
        assert_eq!(imb.max, 600);
        assert!(imb.p50 <= imb.p90 && imb.p90 <= imb.p99 && imb.p99 <= imb.max);

        let mut tiny = [0u8; 32];
        assert_eq!(write_core_balance_json(&mon, &mut tiny), Err(WebFrameError));
        let f_n = write_core_balance_json(&mon, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.health(), CoreBalanceHealth::Balanced);
        assert_eq!(mon.lifetime_counts().frames, 0);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuDualCoreBalanceMonitor must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"balanced\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"health\":\"starved\""));
    assert!(full_json.contains("\"parallel_efficiency_permille\":700"));
    assert!(full_json.contains("\"starved_peer_frames\":4"));
    assert!(full_json.contains("\"core0_permille\":{\"samples\":4,"));
    assert!(full_json.contains("\"core1_permille\":{\"samples\":4,"));
    assert!(full_json.contains("\"imbalance_permille\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":750,\"lifetime_max\":750"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
