//! Integration tests for `#![no_std]` zero-alloc [`McuCachePerfMonitor`]:
//! - L1I / L1D miss rate permille, `writeback_count`, `invalidate_count`, byte-accurate
//!   `sync_bytes_kib` (sub-KiB carry without `u64` or `div64`),
//! - Lockstep double-buffered [`LogLinearHist`] `sync_stall_us` (`AVG/P50/P90/P99/MAX` +
//!   `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`CachePerfVerdict`] (`Warm -> Thrashing -> Saturated -> Warm`),
//! - Zero-`core::fmt` `/v1/cache/health` JSON contract (`write_cache_perf_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CachePerfConfig, CachePerfSample, CachePerfVerdict, McuCachePerfMonitor,
    write_cache_perf_health_json,
};

#[test]
fn cache_perf_monitor_verdicts_kib_carry_and_recovery() {
    let mut cfg = CachePerfConfig::new();
    cfg.window_samples = 4;
    cfg.thrash_l1i_permille = 50; // 5.0%
    cfg.sat_l1i_permille = 150; // 15.0%
    cfg.thrash_l1d_permille = 80; // 8.0%
    cfg.sat_l1d_permille = 250; // 25.0%
    cfg.thrash_stall_p99_us = 500;
    cfg.sat_stall_p99_us = 2_000;

    let mut mon: McuCachePerfMonitor<16> = McuCachePerfMonitor::new(cfg);
    assert_eq!(mon.verdict(), CachePerfVerdict::Warm);

    // 1. Warm window: 2.0% L1I miss, 4.0% L1D miss, 4 * 768 B = 3_072 B = exact 3 KiB!
    for _ in 0..4 {
        let out = mon.record_sample(CachePerfSample {
            l1i_accesses: 1_000_000,
            l1i_misses: 20_000,
            l1d_accesses: 500_000,
            l1d_misses: 20_000,
            writebacks: 2,
            invalidates: 3,
            sync_bytes: 768,
            sync_stall_us: 120,
        });
        assert_eq!(out.l1i_miss_rate_permille, 20);
        assert_eq!(out.l1d_miss_rate_permille, 40);
        assert_eq!(out.verdict, CachePerfVerdict::Warm);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, CachePerfVerdict::Warm);
    assert_eq!(s1.l1i_miss_rate_permille, 20);
    assert_eq!(s1.l1d_miss_rate_permille, 40);
    assert_eq!(s1.writeback_count, 8);
    assert_eq!(s1.invalidate_count, 12);
    assert_eq!(s1.sync_bytes_kib, 3);
    assert_eq!(s1.sync_stall_us.max, 120);

    // 2. Thrashing window: 8.0% L1I miss (code-bloat thrash!) + 600 us sync stall -> Thrashing!
    for _ in 0..4 {
        let _ = mon.record_sample(CachePerfSample {
            l1i_accesses: 2_000_000,
            l1i_misses: 160_000, // 80 permille >= 50
            l1d_accesses: 500_000,
            l1d_misses: 30_000,
            writebacks: 4,
            invalidates: 4,
            sync_bytes: 65_536, // 64 KiB
            sync_stall_us: 600,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, CachePerfVerdict::Thrashing);
    assert_eq!(s2.l1i_miss_rate_permille, 80);
    assert_eq!(s2.sync_bytes_kib, 256);
    assert_eq!(s2.sync_stall_us.lifetime_max, 600);

    // 3. Saturated window: 30% L1D miss + 2_500 us PSRAM sync stall -> Saturated!
    for _ in 0..4 {
        let _ = mon.record_sample(CachePerfSample {
            l1i_accesses: 1_000_000,
            l1i_misses: 200_000, // 200 permille >= 150
            l1d_accesses: 1_000_000,
            l1d_misses: 300_000, // 300 permille >= 250
            writebacks: 8,
            invalidates: 8,
            sync_bytes: 262_144, // 256 KiB
            sync_stall_us: 2_500,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, CachePerfVerdict::Saturated);
    assert_eq!(s3.l1i_miss_rate_permille, 200);
    assert_eq!(s3.l1d_miss_rate_permille, 300);
    assert_eq!(s3.sync_bytes_kib, 1_024);
    assert_eq!(s3.sync_stall_us.lifetime_max, 2_500);

    // 4. Non-latching recovery back to Warm on a compact hot-loop window!
    for _ in 0..4 {
        let _ = mon.record_sample(CachePerfSample {
            l1i_accesses: 1_000_000,
            l1i_misses: 10_000,
            l1d_accesses: 1_000_000,
            l1d_misses: 20_000,
            writebacks: 1,
            invalidates: 1,
            sync_bytes: 4_096,
            sync_stall_us: 80,
        });
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, CachePerfVerdict::Warm);
    assert_eq!(s4.l1i_miss_rate_permille, 10);
    assert_eq!(s4.l1d_miss_rate_permille, 20);
    assert_eq!(s4.sync_stall_us.lifetime_max, 2_500);
    assert_eq!(s4.lifetime.sync_bytes_kib, 3 + 256 + 1_024 + 16);
}

#[test]
fn cache_perf_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = CachePerfConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuCachePerfMonitor<16> = McuCachePerfMonitor::new(cfg);

        for i in 0u32..4 {
            let _ = mon.record_sample(CachePerfSample {
                l1i_accesses: 100_000,
                l1i_misses: 1_500,
                l1d_accesses: 100_000,
                l1d_misses: 2_500,
                writebacks: 2,
                invalidates: 1,
                sync_bytes: 16_384,
                sync_stall_us: 100 + i * 25,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, CachePerfVerdict::Warm);
        assert_eq!(snap.sync_stall_us.samples, 4);
        assert_eq!(snap.sync_stall_us.max, 175);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_cache_perf_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, CachePerfVerdict::Warm);
        assert_eq!(cleared.lifetime.samples, 0);
        assert_eq!(cleared.sync_stall_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"warm\""));
    assert!(json.contains("\"l1i_miss_rate_permille\":15"));
    assert!(json.contains("\"l1d_miss_rate_permille\":25"));
    assert!(json.contains("\"writeback_count\":8"));
    assert!(json.contains("\"invalidate_count\":4"));
    assert!(json.contains("\"sync_bytes_kib\":64"));
    assert!(json.contains("\"sync_stall_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":175"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
