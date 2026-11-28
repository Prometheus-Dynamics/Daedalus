//! Integration tests for `#![no_std]` zero-alloc borrowed 3-monitor hardware-platform composer
//! [`McuPlatformHealthReceipt`]:
//! - Partial subsets (`active_monitor_mask` bitmask `0x00`, `0x05`, `0x07`),
//! - All-3 healthy (`overall == Healthy`, `active_monitor_mask == 0x07`, `platform_score_permille
//!   == 1000`, `worst_monitor_str() == "none"`),
//! - Degraded & Critical escalations across `memory_pools`, `isr_latency`, and `cache_perf`,
//!   aggregating `worst_stall_p99_us`, `total_alloc_failures`, and `total_isr_overruns`,
//! - Zero-`core::fmt` `/v1/platform/health` JSON contract (`write_platform_health_receipt_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CachePerfConfig, CachePerfSample, IsrFireSample, IsrLatencyConfig, McuCachePerfMonitor,
    McuIsrLatencyMonitor, McuMemoryPoolProfiler, McuPlatformHealthReceipt, MemoryPoolConfig,
    MemoryPoolSample, PlatformHealthConfig, PlatformHealthInputs, PlatformHealthMonitor,
    PlatformHealthVerdict, write_platform_health_receipt_json,
};

#[test]
fn platform_health_receipt_composes_all_three_monitors_and_partial_subsets() {
    let composer = McuPlatformHealthReceipt::default();

    // 1. Empty inputs -> Healthy, mask 0x00, score 1000, worst_monitor "none".
    let empty = composer.compose(&PlatformHealthInputs::<4, 8>::default());
    assert_eq!(empty.overall, PlatformHealthVerdict::Healthy);
    assert_eq!(empty.active_monitor_mask, 0x00);
    assert_eq!(empty.healthy_count, 0);
    assert_eq!(empty.platform_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");
    assert_eq!(empty.worst_stall_p99_us, 0);
    assert_eq!(empty.total_alloc_failures, 0);
    assert_eq!(empty.total_isr_overruns, 0);

    // Build all 3 live monitors in clean state.
    let mut mcfg = MemoryPoolConfig::new();
    mcfg.window_samples = 4;
    let mut mem: McuMemoryPoolProfiler<4, 16> = McuMemoryPoolProfiler::new(mcfg);
    mem.register_pool(0, b"sram", 256_000).unwrap();

    let mut icfg = IsrLatencyConfig::new();
    icfg.window_samples = 4;
    let mut isr: McuIsrLatencyMonitor<8, 16> = McuIsrLatencyMonitor::new(icfg);
    isr.register_irq(0, b"csi_sof", 150).unwrap();

    let mut ccfg = CachePerfConfig::new();
    ccfg.window_samples = 4;
    let mut cache: McuCachePerfMonitor = McuCachePerfMonitor::new(ccfg);

    for i in 0u32..4 {
        let _ = mem
            .record_pool(MemoryPoolSample {
                pool_idx: 0,
                capacity_bytes: 256_000,
                used_bytes: 128_000,
                largest_free_block_bytes: 120_000,
                alloc_failures: 0,
            })
            .unwrap();
        let _ = isr
            .record_irq(IsrFireSample {
                irq_idx: 0,
                handler_us: 40,
                missed: 0,
                now_us: 1_000 + i * 1_000,
            })
            .unwrap();
        let _ = cache.record_sample(CachePerfSample {
            l1i_accesses: 1_000_000,
            l1i_misses: 10_000,
            l1d_accesses: 1_000_000,
            l1d_misses: 20_000,
            writebacks: 1,
            invalidates: 1,
            sync_bytes: 4_096,
            sync_stall_us: 100,
        });
    }

    let ms = mem.snapshot();
    let is = isr.snapshot();
    let cs = cache.snapshot();

    // 2. Partial subset (memory_pools + cache_perf -> mask 0x05).
    let partial = composer.compose(&PlatformHealthInputs::<4, 8> {
        memory_pools: Some(&ms),
        isr_latency: None,
        cache_perf: Some(&cs),
    });
    assert_eq!(partial.active_monitor_mask, 0x05);
    assert_eq!(partial.healthy_count, 2);
    assert_eq!(partial.overall, PlatformHealthVerdict::Healthy);

    // 3. All 3 healthy -> mask 0x07, score 1000, healthy_count 3.
    let all_ok = composer.compose(&PlatformHealthInputs {
        memory_pools: Some(&ms),
        isr_latency: Some(&is),
        cache_perf: Some(&cs),
    });
    assert_eq!(all_ok.active_monitor_mask, 0x07);
    assert_eq!(all_ok.overall, PlatformHealthVerdict::Healthy);
    assert_eq!(all_ok.healthy_count, 3);
    assert_eq!(all_ok.platform_score_permille, 1_000);
    assert_eq!(all_ok.worst_monitor_str(), "none");
    assert!(all_ok.worst_stall_p99_us >= 90);

    // 4. Escalate: memory_pools -> Exhausted (Critical, 2 alloc failures),
    // isr_latency -> Busy (Degraded, 2 overruns), cache_perf -> Saturated (Critical, 2_500 us stall).
    for i in 0u32..4 {
        let _ = mem
            .record_pool(MemoryPoolSample {
                pool_idx: 0,
                capacity_bytes: 256_000,
                used_bytes: 250_000,
                largest_free_block_bytes: 4_000,
                alloc_failures: if i < 2 { 1 } else { 0 },
            })
            .unwrap();
        let _ = isr
            .record_irq(IsrFireSample {
                irq_idx: 0,
                handler_us: if i < 2 { 180 } else { 50 }, // 2 overruns over 150 us budget -> Busy
                missed: 0,
                now_us: 10_000 + i * 2_000,
            })
            .unwrap();
        let _ = cache.record_sample(CachePerfSample {
            l1i_accesses: 1_000_000,
            l1i_misses: 200_000, // 200 permille -> Saturated
            l1d_accesses: 1_000_000,
            l1d_misses: 50_000,
            writebacks: 4,
            invalidates: 4,
            sync_bytes: 65_536,
            sync_stall_us: 2_500,
        });
    }
    let ms2 = mem.snapshot();
    let is2 = isr.snapshot();
    let cs2 = cache.snapshot();
    let faulted = composer.compose(&PlatformHealthInputs {
        memory_pools: Some(&ms2),
        isr_latency: Some(&is2),
        cache_perf: Some(&cs2),
    });
    assert_eq!(faulted.overall, PlatformHealthVerdict::Critical);
    assert_eq!(faulted.active_monitor_mask, 0x07);
    assert_eq!(faulted.healthy_count, 0);
    assert_eq!(faulted.degraded_count, 1);
    assert_eq!(faulted.critical_count, 2);
    // 1000 - 200 - 2*450 = 0 (saturating)
    assert_eq!(faulted.platform_score_permille, 0);
    assert_eq!(faulted.worst_monitor_str(), "memory");
    assert_eq!(
        faulted.monitor(PlatformHealthMonitor::MemoryPools).verdict,
        PlatformHealthVerdict::Critical
    );
    assert_eq!(
        faulted.monitor(PlatformHealthMonitor::IsrLatency).verdict,
        PlatformHealthVerdict::Degraded
    );
    assert_eq!(
        faulted.monitor(PlatformHealthMonitor::CachePerf).verdict,
        PlatformHealthVerdict::Critical
    );
    assert!(faulted.worst_stall_p99_us >= 2_400);
    assert_eq!(faulted.total_alloc_failures, 2);
    assert_eq!(faulted.total_isr_overruns, 2);
}

#[test]
fn platform_health_receipt_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut ccfg = CachePerfConfig::new();
        ccfg.window_samples = 2;
        let mut cache: McuCachePerfMonitor = McuCachePerfMonitor::new(ccfg);
        for _ in 0..2 {
            let _ = cache.record_sample(CachePerfSample {
                l1i_accesses: 100_000,
                l1i_misses: 8_000, // 80 permille -> Thrashing (Degraded)
                l1d_accesses: 100_000,
                l1d_misses: 2_000,
                writebacks: 1,
                invalidates: 1,
                sync_bytes: 8_192,
                sync_stall_us: 600,
            });
        }
        let cs = cache.snapshot();
        let composer = McuPlatformHealthReceipt::new(PlatformHealthConfig::new());
        let inputs = PlatformHealthInputs::<4, 8> {
            memory_pools: None,
            isr_latency: None,
            cache_perf: Some(&cs),
        };
        let receipt = composer.compose(&inputs);
        assert_eq!(receipt.overall, PlatformHealthVerdict::Degraded);
        assert_eq!(receipt.worst_monitor_str(), "cache");

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_platform_health_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        composer.write_json(&inputs, &mut buf).unwrap()
    });

    assert_eq!(allocs, 0, "steady-state compose + JSON must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"degraded\""));
    assert!(json.contains("\"worst_monitor\":\"cache\""));
    assert!(json.contains("\"active_monitor_mask\":4"));
    assert!(json.contains("\"degraded_count\":1"));
    assert!(json.contains("\"platform_score_permille\":800"));
    assert!(json.contains("\"worst_stall_p99_us\":"));
    assert!(json.contains("\"total_alloc_failures\":0"));
    assert!(json.contains("\"total_isr_overruns\":0"));
    assert!(json.contains("\"monitors\":{\"memory\":{\"present\":false"));
    assert!(json.contains(",\"isr\":{\"present\":false"));
    assert!(json.contains(",\"cache\":{\"present\":true"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
