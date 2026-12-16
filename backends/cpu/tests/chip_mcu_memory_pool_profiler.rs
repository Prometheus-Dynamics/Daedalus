//! Integration tests for `#![no_std]` zero-alloc [`McuMemoryPoolProfiler`]:
//! - Multi-arena memory pool tracking (`sram`, `psram`, `dma_l2`, `scratch`), sanitized tags,
//!   bounds checks, `capacity_bytes`, `used_bytes`, `peak_used_bytes`, `largest_free_block_bytes`,
//!   `alloc_failures`, pure-32-bit `utilization_permille` & `fragmentation_permille`,
//! - Lockstep double-buffered [`LogLinearHist`] `utilization_permille` (`AVG/P50/P90/P99/MAX` +
//!   `lifetime_max`, strictly omitting `min`),
//! - Aggregate `total_capacity_bytes`, `total_used_bytes`, `worst_pool_idx`, and non-latching
//!   [`PoolHealthVerdict`] (`Healthy -> Fragmented -> Exhausted -> Healthy`),
//! - Zero-`core::fmt` `/v1/memory/pools` JSON contract (`write_memory_pool_profiler_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    MEMORY_POOL_NONE, McuMemoryPoolProfiler, MemoryPoolConfig, MemoryPoolError, MemoryPoolSample,
    PoolHealthVerdict, pool_frag_permille, write_memory_pool_profiler_json,
};

#[test]
fn memory_pool_profiler_multi_arena_verdicts_and_recovery() {
    // Pure-32-bit fragmentation helper checks.
    assert_eq!(pool_frag_permille(100_000, 100_000), 0);
    assert_eq!(pool_frag_permille(100_000, 60_000), 400); // 40.0% fragmented
    assert_eq!(pool_frag_permille(0, 0), 0);

    let mut cfg = MemoryPoolConfig::new();
    cfg.window_samples = 8;
    cfg.fragmented_permille = 350;
    cfg.high_util_permille = 800;
    cfg.exhausted_util_permille = 950;
    cfg.exhausted_alloc_failures = 1;

    let mut mon: McuMemoryPoolProfiler<4, 16> = McuMemoryPoolProfiler::new(cfg);
    mon.register_pool(0, b"SRAM-0", 256_000).unwrap();
    mon.register_pool(1, b"PSRAM.1", 8_000_000).unwrap();
    mon.register_pool(2, b"dma_l2", 512_000).unwrap();
    mon.register_pool(3, b"scratch", 64_000).unwrap();
    assert_eq!(
        mon.register_pool(4, b"bad", 1_024),
        Err(MemoryPoolError::InvalidPoolIndex)
    );
    assert_eq!(mon.verdict(), PoolHealthVerdict::Healthy);
    assert_eq!(mon.snapshot().worst_pool_idx, MEMORY_POOL_NONE);

    // 1. Healthy window across all 4 arenas (50% util, 10% frag, 0 failures).
    let caps = [256_000u32, 8_000_000, 512_000, 64_000];
    for i in 0..8usize {
        let pid = i % 4;
        let used = caps[pid] / 2;
        let free = caps[pid] - used;
        let v = mon
            .record_pool(MemoryPoolSample {
                pool_idx: pid,
                capacity_bytes: caps[pid],
                used_bytes: used,
                largest_free_block_bytes: (free * 9) / 10,
                alloc_failures: 0,
            })
            .unwrap();
        assert_eq!(v, PoolHealthVerdict::Healthy);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, PoolHealthVerdict::Healthy);
    assert_eq!(s1.enabled_pools, 4);
    assert_eq!(s1.total_capacity_bytes, 8_832_000);
    assert_eq!(s1.total_used_bytes, 4_416_000);
    assert_eq!(s1.total_utilization_permille, 500);
    assert_eq!(s1.pools[0].tag_str(), "sram-0");
    assert_eq!(s1.pools[1].tag_str(), "psram_1");
    assert_eq!(s1.pools[0].fragmentation_permille, 100);

    // 2. Fragmented window: dma_l2 free block drops to 50% of free space (500 permille >= 350)
    // while util stays 50% -> Fragmented, worst_pool_idx == 2!
    for i in 0..8usize {
        let pid = i % 4;
        let used = caps[pid] / 2;
        let free = caps[pid] - used;
        let largest = if pid == 2 { free / 2 } else { (free * 9) / 10 };
        let _ = mon
            .record_pool(MemoryPoolSample {
                pool_idx: pid,
                capacity_bytes: caps[pid],
                used_bytes: used,
                largest_free_block_bytes: largest,
                alloc_failures: 0,
            })
            .unwrap();
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, PoolHealthVerdict::Fragmented);
    assert_eq!(s2.worst_pool_idx, 2);
    assert_eq!(s2.pools[2].verdict, PoolHealthVerdict::Fragmented);
    assert_eq!(s2.pools[2].fragmentation_permille, 500);

    // 3. Exhausted window: scratch hits 96% util + 2 alloc failures -> Exhausted, worst_pool_idx == 3!
    for i in 0..8usize {
        let pid = i % 4;
        let used = if pid == 3 {
            (caps[pid] * 96) / 100
        } else {
            caps[pid] / 2
        };
        let free = caps[pid] - used;
        let _ = mon
            .record_pool(MemoryPoolSample {
                pool_idx: pid,
                capacity_bytes: caps[pid],
                used_bytes: used,
                largest_free_block_bytes: free,
                alloc_failures: if pid == 3 { 1 } else { 0 },
            })
            .unwrap();
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, PoolHealthVerdict::Exhausted);
    assert_eq!(s3.worst_pool_idx, 3);
    assert_eq!(s3.total_alloc_failures, 2);
    assert_eq!(s3.lifetime_alloc_failures, 2);
    assert_eq!(s3.pools[3].peak_used_bytes, (64_000 * 96) / 100);
    assert_eq!(s3.pools[3].utilization_stats.lifetime_max, 960);

    // 4. Non-latching recovery back to Healthy on a clean window!
    for i in 0..8usize {
        let pid = i % 4;
        let used = caps[pid] / 4;
        let free = caps[pid] - used;
        let _ = mon
            .record_pool(MemoryPoolSample {
                pool_idx: pid,
                capacity_bytes: caps[pid],
                used_bytes: used,
                largest_free_block_bytes: free,
                alloc_failures: 0,
            })
            .unwrap();
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, PoolHealthVerdict::Healthy);
    assert_eq!(s4.total_alloc_failures, 0);
    assert_eq!(s4.lifetime_alloc_failures, 2);
    assert_eq!(s4.pools[3].peak_used_bytes, (64_000 * 96) / 100);
    assert_eq!(s4.pools[3].utilization_stats.lifetime_max, 960);
}

#[test]
fn memory_pool_profiler_json_contract_and_zero_heap() {
    let mut buf = [0u8; 3_072];

    let (len, allocs) = counted(|| {
        let mut cfg = MemoryPoolConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuMemoryPoolProfiler<4, 16> = McuMemoryPoolProfiler::new(cfg);
        mon.register_pool(0, b"sram", 100_000).unwrap();
        mon.register_pool(1, b"psram", 1_000_000).unwrap();

        for i in 0..4usize {
            let pid = i & 1;
            let cap = if pid == 0 { 100_000 } else { 1_000_000 };
            let used = cap / 2;
            let _ = mon
                .record_pool(MemoryPoolSample {
                    pool_idx: pid,
                    capacity_bytes: cap,
                    used_bytes: used,
                    largest_free_block_bytes: cap - used,
                    alloc_failures: 0,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, PoolHealthVerdict::Healthy);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_memory_pool_profiler_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, PoolHealthVerdict::Healthy);
        assert_eq!(cleared.total_used_bytes, 0);
        assert_eq!(cleared.enabled_pools, 2);
        assert_eq!(cleared.worst_pool_idx, MEMORY_POOL_NONE);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"healthy\""));
    assert!(json.contains("\"enabled_pools\":2"));
    assert!(json.contains("\"total_capacity_bytes\":1100000"));
    assert!(json.contains("\"total_used_bytes\":550000"));
    assert!(json.contains("\"tag\":\"sram\""));
    assert!(json.contains("\"tag\":\"psram\""));
    assert!(json.contains("\"peak_used_bytes\":50000"));
    assert!(json.contains("\"utilization_stats\":{\"samples\":2"));
    assert!(json.contains("\"lifetime_max\":500"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
