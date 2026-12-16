//! Integration tests for `#![no_std]` zero-alloc [`McuDsiDisplayPhyMonitor`]:
//! - Pure-32-bit `refresh_mhz_to_period_us` (`68_660 mHz -> 14_565 us`),
//! - `Clean` (`80 MHz / 68.66 Hz`, `ur=0`) -> `CommitSlow` (`commit_us` / `pclk_shortfall`) ->
//!   `UnderrunFaulted` (FIFO underrun, tear event, stopped pixel clock) -> non-latching recovery,
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`) for `commit_us`, `/v1/display/dsi-phy` JSON (`WebFrameError`, zero `min` keys), and
//!   `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DsiDisplayPhyConfig, DsiDisplayPhySample, DsiDisplayPhyVerdict, McuDsiDisplayPhyMonitor,
    refresh_mhz_to_period_us, write_dsi_display_phy_json,
};

#[test]
fn dsi_phy_clean_commit_slow_underrun_faulted_and_non_latching_recovery() {
    assert_eq!(refresh_mhz_to_period_us(68_660), 14_565);
    assert_eq!(refresh_mhz_to_period_us(60_000), 16_667);
    assert_eq!(refresh_mhz_to_period_us(0), 0);
    assert_eq!(refresh_mhz_to_period_us(u32::MAX), 1);

    let mut mon: McuDsiDisplayPhyMonitor<8> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());

    // 8 clean 80 MHz / 68.66 Hz triple-buffered commits with zero underruns (ur=0).
    for i in 0..8u32 {
        assert_eq!(
            mon.record(6_200 + i * 100, 0, 0, 80_000),
            DsiDisplayPhyVerdict::Clean
        );
    }
    let clean = mon.snapshot();
    assert_eq!(clean.verdict, DsiDisplayPhyVerdict::Clean);
    assert_eq!(clean.lane_count, 2);
    assert_eq!(clean.expected_pclk_khz, 80_000);
    assert_eq!(clean.actual_pclk_khz, 80_000);
    assert!(!clean.pclk_shortfall);
    assert_eq!(clean.expected_refresh_mhz, 68_660);
    assert_eq!(clean.nominal_frame_period_us, 14_565);
    assert_eq!(clean.window_frames, 8);
    assert_eq!(clean.window_underruns, 0);
    assert_eq!(clean.window_tear_events, 0);
    assert!(clean.commit_us.p50 <= clean.commit_us.p90);
    assert!(clean.commit_us.p90 <= clean.commit_us.p99);
    assert!(clean.commit_us.p99 <= clean.commit_us.max);
    assert!(clean.commit_us.avg <= clean.commit_us.max);
    assert!(clean.commit_us.max <= clean.commit_us.lifetime_max);

    // Slow commit (> 12_000 us) -> CommitSlow.
    assert_eq!(
        mon.record(13_500, 0, 0, 80_000),
        DsiDisplayPhyVerdict::CommitSlow
    );
    assert_eq!(mon.snapshot().verdict, DsiDisplayPhyVerdict::CommitSlow);
    assert!(!mon.snapshot().pclk_shortfall);

    // Pixel clock shortfall (60 MHz < 80 MHz) -> CommitSlow + pclk_shortfall == true.
    assert_eq!(
        mon.record(6_500, 0, 0, 60_000),
        DsiDisplayPhyVerdict::CommitSlow
    );
    assert!(mon.snapshot().pclk_shortfall);

    // FIFO underrun -> UnderrunFaulted.
    assert_eq!(
        mon.record_sample(DsiDisplayPhySample {
            commit_us: 7_000,
            fifo_underruns: 1,
            tear_events: 0,
            actual_pclk_khz: 80_000,
        }),
        DsiDisplayPhyVerdict::UnderrunFaulted
    );
    // Tear event -> UnderrunFaulted.
    assert_eq!(
        mon.record(7_000, 0, 2, 80_000),
        DsiDisplayPhyVerdict::UnderrunFaulted
    );
    let fault = mon.snapshot();
    assert_eq!(fault.verdict, DsiDisplayPhyVerdict::UnderrunFaulted);
    assert_eq!(fault.window_underruns, 1);
    assert_eq!(fault.window_tear_events, 2);
    assert_eq!(fault.commit_us.lifetime_max, 13_500);

    // Slide out all bad samples with 8 clean frames -> non-latching recovery to Clean,
    // while lifetime counters and lifetime_max preserve full fault history!
    for _ in 0..8 {
        let _ = mon.record(6_400, 0, 0, 80_000);
    }
    let rec = mon.snapshot();
    assert_eq!(rec.verdict, DsiDisplayPhyVerdict::Clean);
    assert!(!rec.pclk_shortfall);
    assert_eq!(rec.window_underruns, 0);
    assert_eq!(rec.window_tear_events, 0);
    assert_eq!(rec.lifetime_underruns, 1);
    assert_eq!(rec.lifetime_tear_events, 2);
    assert_eq!(rec.commit_us.max, 6_400);
    assert_eq!(rec.commit_us.lifetime_max, 13_500);

    // Stopped pixel clock (0 kHz) -> UnderrunFaulted immediately.
    assert_eq!(
        mon.record(6_400, 0, 0, 0),
        DsiDisplayPhyVerdict::UnderrunFaulted
    );
    assert_eq!(
        mon.snapshot().verdict,
        DsiDisplayPhyVerdict::UnderrunFaulted
    );
}

#[test]
fn dsi_phy_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuDsiDisplayPhyMonitor<16> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    let _ = mon.record(7_000, 0, 0, 80_000);
    let _ = mon.record(13_200, 1, 1, 64_000);
    let snap = mon.snapshot();

    let mut json_buf = [0u8; 1024];
    let n = write_dsi_display_phy_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(
        s.starts_with("{\"endpoint\":\"/v1/display/dsi-phy\",\"verdict\":\"underrun_faulted\"")
    );
    assert!(s.ends_with('}'));
    assert!(s.contains("\"lane_count\":2"));
    assert!(s.contains("\"expected_pclk_khz\":80000"));
    assert!(s.contains("\"actual_pclk_khz\":64000"));
    assert!(s.contains("\"pclk_shortfall\":true"));
    assert!(s.contains("\"expected_refresh_mhz\":68660"));
    assert!(s.contains("\"nominal_frame_period_us\":14565"));
    assert!(s.contains("\"window_underruns\":1"));
    assert!(s.contains("\"window_tear_events\":1"));
    assert!(s.contains("\"commit_us\":{\"samples\":2"));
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
        write_dsi_display_phy_json(&mut tiny, &snap),
        Err(WebFrameError)
    );

    mon.reset();
    assert_eq!(mon.snapshot().window_frames, 0);
    assert_eq!(mon.snapshot().lifetime_frames, 0);

    let mut zero_w: McuDsiDisplayPhyMonitor<0> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    assert_eq!(
        zero_w.record(6_500, 0, 0, 80_000),
        DsiDisplayPhyVerdict::Clean
    );
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuDsiDisplayPhyMonitor<32> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    let mut out = [0u8; 1024];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(6_200 + (i & 7) * 50, 0, 0, 80_000);
        }
        let s = hot.snapshot();
        let len = write_dsi_display_phy_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
