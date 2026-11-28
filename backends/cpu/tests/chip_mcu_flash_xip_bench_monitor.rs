//! Integration tests for `#![no_std]` zero-alloc [`McuFlashXipBenchMonitor`]:
//! - Pure-32-bit `theoretical_xip_peak_kb_s` across `Spi / Dual / Quad / Octal` (`Dual @ 40 MHz`
//!   = `10_000 kB/s` vs `Quad @ 80 MHz` = `40_000 kB/s`),
//! - Real-world flash header misconfiguration detection (`Dual @ 40 MHz` -> `SuboptimalBusMode`
//!   / `BandwidthBottleneck` -> non-latching recovery to `Optimal` at `Quad @ 80 MHz`),
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`), `/v1/platform/memory-bus` JSON (`WebFrameError`, zero `min` keys), and
//!   `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    FlashBusMode, FlashXipBenchConfig, FlashXipBenchSample, FlashXipVerdict,
    McuFlashXipBenchMonitor, theoretical_xip_peak_kb_s, write_flash_xip_bench_json,
};

#[test]
fn theoretical_peak_and_dual40_vs_quad80_detection_and_recovery() {
    assert_eq!(theoretical_xip_peak_kb_s(FlashBusMode::Spi, 40), 5_000);
    assert_eq!(theoretical_xip_peak_kb_s(FlashBusMode::Dual, 40), 10_000);
    assert_eq!(theoretical_xip_peak_kb_s(FlashBusMode::Quad, 80), 40_000);
    assert_eq!(theoretical_xip_peak_kb_s(FlashBusMode::Octal, 80), 80_000);
    assert_eq!(theoretical_xip_peak_kb_s(FlashBusMode::Spi, 26), 3_250);
    assert_eq!(
        theoretical_xip_peak_kb_s(FlashBusMode::Octal, u16::MAX),
        65_535_000
    );
    assert_eq!(FlashBusMode::from_width_bits(1), Some(FlashBusMode::Spi));
    assert_eq!(FlashBusMode::from_width_bits(2), Some(FlashBusMode::Dual));
    assert_eq!(FlashBusMode::from_width_bits(4), Some(FlashBusMode::Quad));
    assert_eq!(FlashBusMode::from_width_bits(8), Some(FlashBusMode::Octal));
    assert_eq!(FlashBusMode::from_width_bits(3), None);

    // Scenario 1: Dual @ 40 MHz when Quad @ 80 MHz is expected, throughput still meets a relaxed
    // floor -> catches SuboptimalBusMode immediately!
    let relaxed = FlashXipBenchConfig {
        expected_bus_mode: FlashBusMode::Quad,
        expected_flash_mhz: 80,
        required_xip_kb_s: 6_000,
        required_ext_ram_kb_s: 20_000,
        max_icache_miss_permille: 150,
        max_xip_stall_us: 500,
    };
    let mut sub_mon: McuFlashXipBenchMonitor<8> = McuFlashXipBenchMonitor::new(relaxed);
    assert_eq!(
        sub_mon.record(FlashBusMode::Dual, 40, 7_500, 32_000, 80, 220),
        FlashXipVerdict::SuboptimalBusMode
    );
    let sub_snap = sub_mon.snapshot();
    assert_eq!(sub_snap.verdict, FlashXipVerdict::SuboptimalBusMode);
    assert!(sub_snap.bus_mode_mismatch);
    assert!(sub_snap.flash_mhz_shortfall);
    assert_eq!(sub_snap.expected_xip_peak_kb_s, 40_000);
    assert_eq!(sub_snap.actual_xip_peak_kb_s, 10_000);
    assert_eq!(sub_snap.bus_peak_ratio_permille, 250);
    assert_eq!(sub_snap.xip_efficiency_permille, 750);

    // Scenario 2: Default strict Quad @ 80 MHz vision budget (16_000 kB/s XIP, 24_000 kB/s
    // ext-RAM, 150 pm I-cache miss, 500 us stall). Booting Dual @ 40 MHz causes BandwidthBottleneck
    // AND flags both bus_mode_mismatch and flash_mhz_shortfall.
    let mut mon: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    for i in 0..8u32 {
        let v = mon.record_sample(FlashXipBenchSample {
            actual_bus_mode: FlashBusMode::Dual,
            actual_flash_mhz: 40,
            xip_kb_s: 7_200 + i * 50,
            ext_ram_kb_s: 36_000,
            icache_miss_permille: 220 + (i as u16) * 5,
            xip_stall_us: 820 + i * 20,
        });
        assert_eq!(v, FlashXipVerdict::BandwidthBottleneck);
    }
    let bad = mon.snapshot();
    assert_eq!(bad.verdict, FlashXipVerdict::BandwidthBottleneck);
    assert!(bad.bus_mode_mismatch);
    assert!(bad.flash_mhz_shortfall);
    assert_eq!(bad.window_suboptimal_samples, 8);
    assert_eq!(bad.window_bottleneck_samples, 8);
    assert_eq!(bad.xip_stall_us.max, 960);
    assert_eq!(bad.xip_stall_us.lifetime_max, 960);
    assert_eq!(bad.icache_miss_permille.max, 255);
    assert!(bad.xip_stall_us.p50 <= bad.xip_stall_us.p90);
    assert!(bad.xip_stall_us.p90 <= bad.xip_stall_us.p99);
    assert!(bad.xip_stall_us.p99 <= bad.xip_stall_us.max);
    assert!(bad.icache_miss_permille.p50 <= bad.icache_miss_permille.p90);
    assert!(bad.icache_miss_permille.p90 <= bad.icache_miss_permille.p99);
    assert!(bad.icache_miss_permille.p99 <= bad.icache_miss_permille.max);

    // Fix boot header to Quad @ 80 MHz and feed 8 healthy samples -> non-latching recovery to
    // Optimal while lifetime_max preserves prior peak stall & miss rate!
    for i in 0..8u32 {
        let v = mon.record(
            FlashBusMode::Quad,
            80,
            28_000 + i * 100,
            42_000,
            40 + (i as u16) * 2,
            100 + i * 5,
        );
        assert_eq!(v, FlashXipVerdict::Optimal);
    }
    let ok = mon.snapshot();
    assert_eq!(ok.verdict, FlashXipVerdict::Optimal);
    assert!(!ok.bus_mode_mismatch);
    assert!(!ok.flash_mhz_shortfall);
    assert_eq!(ok.bus_peak_ratio_permille, 1_000);
    assert_eq!(ok.window_suboptimal_samples, 0);
    assert_eq!(ok.window_bottleneck_samples, 0);
    assert_eq!(ok.lifetime_suboptimal_samples, 8);
    assert_eq!(ok.lifetime_bottleneck_samples, 8);
    assert_eq!(ok.xip_stall_us.max, 135);
    assert_eq!(ok.xip_stall_us.lifetime_max, 960);
    assert_eq!(ok.icache_miss_permille.max, 54);
    assert_eq!(ok.icache_miss_permille.lifetime_max, 255);

    // Quad @ 80 MHz with ext_ram_kb_s shortfall -> BandwidthBottleneck with no bus mismatch.
    assert_eq!(
        mon.record(FlashBusMode::Quad, 80, 28_000, 12_000, 45, 110),
        FlashXipVerdict::BandwidthBottleneck
    );
    let ram_bad = mon.snapshot();
    assert_eq!(ram_bad.verdict, FlashXipVerdict::BandwidthBottleneck);
    assert!(!ram_bad.bus_mode_mismatch);
    assert!(!ram_bad.flash_mhz_shortfall);
}

#[test]
fn memory_bus_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuFlashXipBenchMonitor<16> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    // Verify permille > 1000 clamps cleanly to 1000.
    let _ = mon.record(FlashBusMode::Dual, 40, 7_500, 30_000, 2_500, 900);
    let snap = mon.snapshot();
    assert_eq!(snap.icache_miss_permille.max, 1_000);

    let mut json_buf = [0u8; 1536];
    let n = write_flash_xip_bench_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/platform/memory-bus\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"verdict\":\"bandwidth_bottleneck\""));
    assert!(s.contains("\"expected_bus_mode\":\"quad\""));
    assert!(s.contains("\"actual_bus_mode\":\"dual\""));
    assert!(s.contains("\"bus_mode_mismatch\":true"));
    assert!(s.contains("\"flash_mhz_shortfall\":true"));
    assert!(s.contains("\"expected_xip_peak_kb_s\":40000"));
    assert!(s.contains("\"actual_xip_peak_kb_s\":10000"));
    assert!(s.contains("\"bus_peak_ratio_permille\":250"));
    assert!(s.contains("\"xip_stall_us\":{\"samples\":1"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    // Short buffer returns WebFrameError cleanly.
    let mut tiny = [0u8; 48];
    assert_eq!(
        write_flash_xip_bench_json(&mut tiny, &snap),
        Err(WebFrameError)
    );

    // reset() clears state cleanly.
    mon.reset();
    let empty = mon.snapshot();
    assert_eq!(empty.verdict, FlashXipVerdict::Optimal);
    assert_eq!(empty.window_samples, 0);
    assert_eq!(empty.lifetime_samples, 0);

    // Degenerate W = 0 never panics.
    let mut zero_w: McuFlashXipBenchMonitor<0> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    assert_eq!(
        zero_w.record(FlashBusMode::Quad, 80, 28_000, 40_000, 40, 100),
        FlashXipVerdict::Optimal
    );
    assert_eq!(zero_w.snapshot().window_samples, 0);

    // CountingAlloc zero-heap-allocation proof across steady-state record + snapshot + JSON.
    let mut hot: McuFlashXipBenchMonitor<32> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let mut out = [0u8; 1536];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(
                FlashBusMode::Quad,
                80,
                28_000 + (i & 7) * 50,
                40_000,
                45,
                110 + (i & 7) * 5,
            );
        }
        let s = hot.snapshot();
        let len = write_flash_xip_bench_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
