//! Integration tests for `#![no_std]` zero-alloc [`McuMemoryHeadroomMonitor`]: internal SRAM,
//! optional external PSRAM (`0` for 0-PSRAM chips), dual-core stack watermarks, utilization &
//! fragmentation permille, rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly
//! omitting `min`), [`MemoryHealth`] (`Nominal | Tight | Critical | Exhausted`) with non-latching
//! recovery, `write_memory_headroom_json`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CoreStackSample, McuMemoryHeadroomMonitor, MemoryHeadroomConfig, MemoryHeadroomSample,
    MemoryHealth, heap_frag_permille, write_memory_headroom_json,
};

fn dual_core_sample(
    sram_used_kb: u32,
    sram_largest_kb: u32,
    psram_used_kb: u32,
    psram_largest_kb: u32,
    stack0_used: u32,
    stack1_used: u32,
    oom: u32,
) -> MemoryHeadroomSample {
    MemoryHeadroomSample {
        sram_total_bytes: 512 * 1024,
        sram_used_bytes: sram_used_kb * 1024,
        sram_largest_free_bytes: sram_largest_kb * 1024,
        psram_total_bytes: 16 * 1024 * 1024,
        psram_used_bytes: psram_used_kb * 1024,
        psram_largest_free_bytes: psram_largest_kb * 1024,
        cores: [
            CoreStackSample {
                total_bytes: 32 * 1024,
                used_bytes: stack0_used,
            },
            CoreStackSample {
                total_bytes: 16 * 1024,
                used_bytes: stack1_used,
            },
        ],
        oom_events_delta: oom,
    }
}

#[test]
fn health_states_fragmentation_and_clean_recovery() {
    // Verify exact heap_frag_permille math and boundary clamping.
    assert_eq!(heap_frag_permille(0, 0, 0), 0);
    assert_eq!(heap_frag_permille(512_000, 512_000, 0), 0);
    assert_eq!(heap_frag_permille(512_000, 256_000, 256_000), 0);
    assert_eq!(heap_frag_permille(512_000, 256_000, 64_000), 750);
    assert_eq!(heap_frag_permille(512_000, 256_000, 999_999), 0); // clamped to free

    let mut cfg = MemoryHeadroomConfig::new();
    cfg.window_samples = 4;
    let mut mon: McuMemoryHeadroomMonitor = McuMemoryHeadroomMonitor::new(cfg);

    // Window 1: Nominal (SRAM 50%, PSRAM 25%, stack 50%).
    for i in 0..4u32 {
        let out = mon.record_sample(dual_core_sample(
            256,
            200,
            4 * 1024,
            10 * 1024,
            16 * 1024,
            6 * 1024,
            0,
        ));
        assert_eq!(out.sram_util_permille, 500);
        assert_eq!(out.psram_util_permille, 250);
        assert_eq!(out.stack_util_permille, 500);
        assert_eq!(out.health, MemoryHealth::Nominal);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), MemoryHealth::Nominal);

    // Window 2: Tight via SRAM (80% >= 75%).
    for _ in 0..4 {
        let _ = mon.record_sample(dual_core_sample(
            410,
            64,
            4 * 1024,
            10 * 1024,
            16 * 1024,
            6 * 1024,
            0,
        ));
    }
    assert_eq!(mon.health(), MemoryHealth::Tight);

    // Window 3: Critical via core 1 stack watermark (14 KiB / 16 KiB = 875 permille >= 850).
    for _ in 0..4 {
        let _ = mon.record_sample(dual_core_sample(
            256,
            200,
            4 * 1024,
            10 * 1024,
            12 * 1024,
            14 * 1024,
            0,
        ));
    }
    assert_eq!(mon.health(), MemoryHealth::Critical);
    assert_eq!(mon.snapshot().stack_window_max_util_permille, 875);

    // Window 4: Exhausted via OOM event (even with nominal utilization!).
    for i in 0..4u32 {
        let _ = mon.record_sample(dual_core_sample(
            256,
            200,
            4 * 1024,
            10 * 1024,
            10 * 1024,
            6 * 1024,
            u32::from(i == 2),
        ));
    }
    assert_eq!(mon.oom_events(), 1);
    assert_eq!(mon.lifetime_oom_events(), 1);
    assert_eq!(mon.health(), MemoryHealth::Exhausted);

    // Window 5: Clean Nominal window recovers automatically (never permanently latched!) while
    // lifetime OOM count & lifetime peaks preserve history.
    for _ in 0..4 {
        let _ = mon.record_sample(dual_core_sample(
            200,
            300,
            2 * 1024,
            14 * 1024,
            10 * 1024,
            6 * 1024,
            0,
        ));
    }
    assert_eq!(mon.health(), MemoryHealth::Nominal);
    assert_eq!(mon.oom_events(), 0);
    assert_eq!(mon.lifetime_oom_events(), 1);
    let snap = mon.snapshot();
    assert_eq!(snap.sram.used_kb.max, 200);
    assert_eq!(snap.sram.used_kb.lifetime_max, 410);
    assert_eq!(snap.cores[1].lifetime_peak_bytes, 14 * 1024);

    // Standalone record_oom + flush_window transitions cleanly to Exhausted.
    let _ = mon.record_sample(dual_core_sample(
        200,
        300,
        2 * 1024,
        14 * 1024,
        8 * 1024,
        4 * 1024,
        0,
    ));
    mon.record_oom();
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert_eq!(mon.health(), MemoryHealth::Exhausted);
    assert_eq!(mon.lifetime_oom_events(), 2);
}

#[test]
fn zero_psram_single_core_and_zero_heap_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = MemoryHeadroomConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuMemoryHeadroomMonitor = McuMemoryHeadroomMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        // 0-PSRAM, single-core chip (e.g. 512 KiB SRAM, 0 PSRAM, 16 KiB core0 stack).
        let used_kbs = [128u32, 256, 384, 256];
        for (i, &kb) in used_kbs.iter().enumerate() {
            let free_b = (512 - kb) * 1024;
            let largest_b = free_b / 2; // exact 500 permille fragmentation
            let out = mon.record_sample(MemoryHeadroomSample {
                sram_total_bytes: 512 * 1024,
                sram_used_bytes: kb * 1024,
                sram_largest_free_bytes: largest_b,
                psram_total_bytes: 0,
                psram_used_bytes: 0,
                psram_largest_free_bytes: 0,
                cores: [
                    CoreStackSample {
                        total_bytes: 16 * 1024,
                        used_bytes: (4 + i as u32) * 1024,
                    },
                    CoreStackSample::EMPTY,
                ],
                oom_events_delta: 0,
            });
            assert_eq!(out.psram_util_permille, 0);
            assert_eq!(out.psram_frag_permille, 0);
            assert_eq!(out.sram_frag_permille, 500);
        }

        let sram_st = mon.sram_used_kb_stats();
        assert_eq!(sram_st.samples, 4);
        assert_eq!(sram_st.max, 384);
        assert!(
            sram_st.p50 <= sram_st.p90 && sram_st.p90 <= sram_st.p99 && sram_st.p99 <= sram_st.max
        );

        let stack_st = mon.stack_peak_bytes_stats();
        assert_eq!(stack_st.max, 7 * 1024);
        assert!(
            stack_st.p50 <= stack_st.p90
                && stack_st.p90 <= stack_st.p99
                && stack_st.p99 <= stack_st.max
        );

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_memory_headroom_json(&mon, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_memory_headroom_json(&mon, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.health(), MemoryHealth::Nominal);
        assert_eq!(mon.snapshot().samples, 0);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuMemoryHeadroomMonitor must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"nominal\",\"samples\":0"));
    assert!(empty_json.contains("\"psram\":{\"present\":false,"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains(
        "\"health\":\"tight\",\"samples\":4,\"window_samples\":4,\"windows_completed\":1"
    ));
    assert!(full_json.contains("\"frag_permille\":500,\"window_max_frag_permille\":500"));
    assert!(full_json.contains("\"psram\":{\"present\":false,\"total_bytes\":0"));
    assert!(full_json.contains("\"core\":0,\"total_bytes\":16384,\"used_bytes\":7168"));
    assert!(full_json.contains("\"core\":1,\"total_bytes\":0,\"used_bytes\":0"));
    assert!(full_json.contains("\"max\":384,\"lifetime_max\":384"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
