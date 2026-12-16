//! Integration tests for `#![no_std]` zero-alloc [`McuSpiLcdDmaMonitor`]:
//! - Pure-32-bit `compute_dma_overlap_permille` and `compute_effective_kb_s`,
//! - `Overlapped` (80 MHz SPI DMA) -> `CpuStalled` (blocking wait / low overlap / oversized
//!   frame) -> `BusUnderclocked` (40 MHz vs 80 MHz) -> non-latching recovery to `Overlapped`,
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`) for `dma_tx_us` and `cpu_wait_us`, `/v1/display/spi-dma` JSON (`WebFrameError`, zero
//!   `min` keys), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuSpiLcdDmaMonitor, SpiLcdDmaConfig, SpiLcdDmaSample, SpiLcdDmaVerdict,
    compute_dma_overlap_permille, compute_effective_kb_s, write_spi_lcd_dma_json,
};

#[test]
fn spi_dma_overlap_stalled_underclocked_and_non_latching_recovery() {
    assert_eq!(compute_dma_overlap_permille(12_000, 1_200), 900);
    assert_eq!(compute_dma_overlap_permille(0, 0), 1_000);
    assert_eq!(compute_dma_overlap_permille(5_000, 6_000), 0);
    assert_eq!(compute_effective_kb_s(110_080, 11_008), 10_000);
    assert_eq!(compute_effective_kb_s(0, 10_000), 0);
    assert_eq!(compute_effective_kb_s(10_000, 0), 0);
    assert_eq!(compute_effective_kb_s(500_000_000, 250_000_000), 2_000);

    let mut mon: McuSpiLcdDmaMonitor<8> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());

    // 8 overlapped 80 MHz SPI-LCD DMA frames (110_080 B in 12_000 us, cpu_wait 600 us -> 950 pm).
    for i in 0..8u32 {
        assert_eq!(
            mon.record(11_800 + i * 50, 500 + i * 25, 110_080, 80),
            SpiLcdDmaVerdict::Overlapped
        );
    }
    let ov = mon.snapshot();
    assert_eq!(ov.verdict, SpiLcdDmaVerdict::Overlapped);
    assert_eq!(ov.expected_spi_mhz, 80);
    assert_eq!(ov.actual_spi_mhz, 80);
    assert!(!ov.spi_underclocked);
    assert!(ov.overlap_permille >= 940);
    assert_eq!(ov.theoretical_spi_peak_kb_s, 10_000);
    assert!(ov.effective_throughput_kb_s > 9_000);
    assert_eq!(ov.window_frames, 8);
    assert_eq!(ov.window_stalled_frames, 0);
    assert_eq!(ov.window_oversized_frames, 0);
    for st in [ov.dma_tx_us, ov.cpu_wait_us] {
        assert!(st.p50 <= st.p90);
        assert!(st.p90 <= st.p99);
        assert!(st.p99 <= st.max);
        assert!(st.avg <= st.max);
        assert!(st.max <= st.lifetime_max);
    }

    // CPU blocking wait stall (3_000 us > 1_500 us -> overlap 750 < 800) -> CpuStalled.
    assert_eq!(
        mon.record(12_000, 3_000, 110_080, 80),
        SpiLcdDmaVerdict::CpuStalled
    );
    // Oversized frame push (120_000 > 110_080) -> CpuStalled.
    assert_eq!(
        mon.record_sample(SpiLcdDmaSample {
            dma_tx_us: 13_000,
            cpu_wait_us: 500,
            bytes_sent: 120_000,
            actual_spi_mhz: 80,
        }),
        SpiLcdDmaVerdict::CpuStalled
    );
    let stalled = mon.snapshot();
    assert_eq!(stalled.verdict, SpiLcdDmaVerdict::CpuStalled);
    assert!(!stalled.spi_underclocked);
    assert_eq!(stalled.window_stalled_frames, 2);
    assert_eq!(stalled.window_oversized_frames, 1);
    assert_eq!(stalled.max_bytes_observed, 120_000);

    // Underclocked SPI bus (40 MHz < 80 MHz) -> BusUnderclocked.
    assert_eq!(
        mon.record(14_000, 700, 60_000, 40),
        SpiLcdDmaVerdict::BusUnderclocked
    );
    let uc = mon.snapshot();
    assert_eq!(uc.verdict, SpiLcdDmaVerdict::BusUnderclocked);
    assert!(uc.spi_underclocked);
    assert_eq!(uc.theoretical_spi_peak_kb_s, 5_000);

    // Slide out all bad samples with 8 clean 80 MHz overlapped frames -> non-latching recovery,
    // while lifetime counters & lifetime_max retain full history!
    for _ in 0..8 {
        let _ = mon.record(11_500, 400, 110_080, 80);
    }
    let rec = mon.snapshot();
    assert_eq!(rec.verdict, SpiLcdDmaVerdict::Overlapped);
    assert!(!rec.spi_underclocked);
    assert_eq!(rec.window_stalled_frames, 0);
    assert_eq!(rec.window_oversized_frames, 0);
    assert_eq!(rec.lifetime_stalled_frames, 2);
    assert_eq!(rec.max_bytes_observed, 110_080);
    assert_eq!(rec.lifetime_max_bytes, 120_000);
    assert_eq!(rec.cpu_wait_us.max, 400);
    assert_eq!(rec.cpu_wait_us.lifetime_max, 3_000);
}

#[test]
fn spi_dma_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuSpiLcdDmaMonitor<16> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    let _ = mon.record(12_000, 600, 110_080, 80);
    let _ = mon.record(14_000, 3_500, 110_080, 40);
    let snap = mon.snapshot();

    let mut json_buf = [0u8; 1280];
    let n = write_spi_lcd_dma_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(
        s.starts_with("{\"endpoint\":\"/v1/display/spi-dma\",\"verdict\":\"bus_underclocked\"")
    );
    assert!(s.ends_with('}'));
    assert!(s.contains("\"expected_spi_mhz\":80"));
    assert!(s.contains("\"actual_spi_mhz\":40"));
    assert!(s.contains("\"spi_underclocked\":true"));
    assert!(s.contains("\"theoretical_spi_peak_kb_s\":5000"));
    assert!(s.contains("\"window_stalled_frames\":1"));
    assert!(s.contains("\"dma_tx_us\":{\"samples\":2"));
    assert!(s.contains("\"cpu_wait_us\":{\"samples\":2"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 40];
    assert_eq!(write_spi_lcd_dma_json(&mut tiny, &snap), Err(WebFrameError));

    mon.reset();
    assert_eq!(mon.snapshot().window_frames, 0);
    assert_eq!(mon.snapshot().lifetime_frames, 0);

    let mut zero_w: McuSpiLcdDmaMonitor<0> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    assert_eq!(
        zero_w.record(11_500, 400, 110_080, 80),
        SpiLcdDmaVerdict::Overlapped
    );
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuSpiLcdDmaMonitor<32> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    let mut out = [0u8; 1280];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(11_500 + (i & 7) * 50, 450, 110_080, 80);
        }
        let s = hot.snapshot();
        let len = write_spi_lcd_dma_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
