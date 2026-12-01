//! Integration tests for `#![no_std]` zero-alloc [`McuMemoryTierBudgetMonitor`]:
//! - `InternalOptimal` (hot IRAM pinned, 0 spills, 0 B steady-state heap delta) ->
//!   `ExtRamSpill` (hot-buffer spill, hot-IRAM shortfall, SRAM/ext-RAM ceiling) ->
//!   `HeapDrift` (positive & negative steady-state heap deltas) -> non-latching recovery,
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`) for `internal_sram_used_bytes` and `abs_steady_heap_delta_bytes`,
//! - Zero-`core::fmt` `/v1/platform/memory-tiers` JSON (`write_memory_tier_budget_json`,
//!   `WebFrameError`, strictly zero `min` keys), `reset()`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuMemoryTierBudgetMonitor, MemoryTierBudgetConfig, MemoryTierSample, MemoryTierVerdict,
    write_memory_tier_budget_json,
};

#[test]
fn memory_tiers_optimal_spill_drift_and_non_latching_recovery() {
    let mut mon: McuMemoryTierBudgetMonitor<8> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());

    // 8 clean steady-state windows: 512 KiB internal SRAM, 20 KiB hot IRAM, 12 MiB ext RAM,
    // 0 B heap delta, 0 hot-buffer spills -> InternalOptimal.
    for i in 0..8u32 {
        assert_eq!(
            mon.record(512 * 1024 + i * 1024, 20 * 1024, 12 * 1024 * 1024, 0, 0),
            MemoryTierVerdict::InternalOptimal
        );
    }
    let opt = mon.snapshot();
    assert_eq!(opt.verdict, MemoryTierVerdict::InternalOptimal);
    assert!(!opt.hot_iram_shortfall);
    assert_eq!(opt.window_samples, 8);
    assert_eq!(opt.window_ext_spills, 0);
    assert_eq!(opt.window_drift_samples, 0);
    assert_eq!(opt.window_net_heap_delta_bytes, 0);
    assert!(opt.internal_util_permille > 650 && opt.internal_util_permille < 700);
    assert_eq!(opt.ext_util_permille, 375);
    for st in [
        opt.internal_sram_used_bytes,
        opt.abs_steady_heap_delta_bytes,
    ] {
        assert!(st.p50 <= st.p90);
        assert!(st.p90 <= st.p99);
        assert!(st.p99 <= st.max);
        assert!(st.avg <= st.max);
        assert!(st.max <= st.lifetime_max);
    }

    // Hot-buffer spill to ext RAM -> ExtRamSpill.
    assert_eq!(
        mon.record(520 * 1024, 20 * 1024, 12 * 1024 * 1024, 0, 2),
        MemoryTierVerdict::ExtRamSpill
    );
    // Hot IRAM text shortfall (8 KiB < 16 KiB expected) -> ExtRamSpill + hot_iram_shortfall.
    assert_eq!(
        mon.record_sample(MemoryTierSample {
            internal_sram_used_bytes: 520 * 1024,
            hot_iram_text_bytes: 8 * 1024,
            ext_ram_used_bytes: 12 * 1024 * 1024,
            steady_heap_delta_bytes: 0,
            hot_buffer_ext_spills: 0,
        }),
        MemoryTierVerdict::ExtRamSpill
    );
    let spill = mon.snapshot();
    assert_eq!(spill.verdict, MemoryTierVerdict::ExtRamSpill);
    assert!(spill.hot_iram_shortfall);
    assert_eq!(spill.window_ext_spills, 2);

    // Positive & negative steady-state heap drift -> HeapDrift.
    assert_eq!(
        mon.record(540 * 1024, 20 * 1024, 12 * 1024 * 1024, 1_024, 0),
        MemoryTierVerdict::HeapDrift
    );
    assert_eq!(
        mon.record(540 * 1024, 20 * 1024, 12 * 1024 * 1024, -512, 0),
        MemoryTierVerdict::HeapDrift
    );
    let drift = mon.snapshot();
    assert_eq!(drift.verdict, MemoryTierVerdict::HeapDrift);
    assert_eq!(drift.window_drift_samples, 2);
    assert_eq!(drift.window_net_heap_delta_bytes, 512);
    assert_eq!(drift.abs_steady_heap_delta_bytes.max, 1_024);

    // Slide all spills & drift out with 8 clean windows -> non-latching recovery to
    // InternalOptimal while lifetime counters & lifetime_max retain full history!
    for _ in 0..8 {
        assert_eq!(
            mon.record(500 * 1024, 20 * 1024, 10 * 1024 * 1024, 0, 0),
            MemoryTierVerdict::InternalOptimal
        );
    }
    let rec = mon.snapshot();
    assert_eq!(rec.verdict, MemoryTierVerdict::InternalOptimal);
    assert!(!rec.hot_iram_shortfall);
    assert_eq!(rec.window_ext_spills, 0);
    assert_eq!(rec.window_drift_samples, 0);
    assert_eq!(rec.window_net_heap_delta_bytes, 0);
    assert_eq!(rec.lifetime_ext_spills, 2);
    assert_eq!(rec.lifetime_drift_samples, 2);
    assert_eq!(rec.lifetime_net_heap_delta_bytes, 512);
    assert_eq!(rec.abs_steady_heap_delta_bytes.max, 0);
    assert_eq!(rec.abs_steady_heap_delta_bytes.lifetime_max, 1_024);
}

#[test]
fn memory_tiers_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuMemoryTierBudgetMonitor<16> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    let _ = mon.record(520 * 1024, 12 * 1024, 16 * 1024 * 1024, -256, 1);
    let snap = mon.snapshot();

    let mut json_buf = [0u8; 1536];
    let n = write_memory_tier_budget_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(
        s.starts_with("{\"endpoint\":\"/v1/platform/memory-tiers\",\"verdict\":\"heap_drift\"")
    );
    assert!(s.ends_with('}'));
    assert!(s.contains("\"hot_iram_shortfall\":true"));
    assert!(s.contains("\"ext_util_permille\":500"));
    assert!(s.contains("\"window_net_heap_delta_bytes\":-256"));
    assert!(s.contains("\"window_ext_spills\":1"));
    assert!(s.contains("\"window_drift_samples\":1"));
    assert!(s.contains("\"abs_steady_heap_delta_bytes\":{\"samples\":1"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 40];
    assert_eq!(
        write_memory_tier_budget_json(&mut tiny, &snap),
        Err(WebFrameError)
    );

    mon.reset();
    assert_eq!(mon.snapshot().window_samples, 0);
    assert_eq!(mon.snapshot().lifetime_samples, 0);

    let mut zero_w: McuMemoryTierBudgetMonitor<0> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    assert_eq!(
        zero_w.record(500 * 1024, 20 * 1024, 10 * 1024 * 1024, 0, 0),
        MemoryTierVerdict::InternalOptimal
    );
    assert_eq!(zero_w.snapshot().window_samples, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuMemoryTierBudgetMonitor<32> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    let mut out = [0u8; 1536];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(
                512 * 1024 + (i & 7) * 256,
                20 * 1024,
                12 * 1024 * 1024,
                0,
                0,
            );
        }
        let s = hot.snapshot();
        let len = write_memory_tier_budget_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
