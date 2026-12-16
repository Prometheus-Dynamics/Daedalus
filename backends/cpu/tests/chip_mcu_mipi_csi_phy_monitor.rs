//! Integration tests for `#![no_std]` zero-alloc [`McuMipiCsiPhyMonitor`]:
//! - Locked -> EccDegraded (ECC threshold, moderate VSYNC jitter, lane bit-rate shortfall) ->
//!   LinkFaulted (CRC error, FIFO underrun, lost HS link, severe VSYNC slip) -> non-latching
//!   recovery to Locked,
//! - Monotonic sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly zero
//!   `min`) for `vsync_interval_us` and `abs_vsync_jitter_us`,
//! - Zero-`core::fmt` `/v1/vision/csi-phy` JSON (`write_mipi_csi_phy_json`, `WebFrameError`,
//!   strictly zero `min` keys), `reset()`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuMipiCsiPhyMonitor, MipiCsiPhyConfig, MipiCsiPhySample, MipiCsiPhyVerdict,
    write_mipi_csi_phy_json,
};

#[test]
fn csi_phy_locked_ecc_degraded_link_faulted_and_non_latching_recovery() {
    let mut mon: McuMipiCsiPhyMonitor<8> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());

    // 8 clean 50 Hz frames on 2-lane 400 Mbps/lane CSI-2 link -> Locked.
    for i in 0..8u32 {
        let interval = if i % 2 == 0 {
            20_000 + i * 20
        } else {
            20_000 - i * 20
        };
        assert_eq!(
            mon.record(interval, 0, 0, 0, 400),
            MipiCsiPhyVerdict::Locked
        );
    }
    let locked = mon.snapshot();
    assert_eq!(locked.verdict, MipiCsiPhyVerdict::Locked);
    assert_eq!(locked.lane_count, 2);
    assert_eq!(locked.aggregate_link_mbps, 800);
    assert!(!locked.lane_rate_shortfall);
    assert_eq!(locked.measured_fps_x10, 500);
    assert_eq!(locked.window_frames, 8);
    assert_eq!(locked.window_ecc_corrections, 0);
    assert_eq!(locked.window_crc_errors, 0);
    assert_eq!(locked.window_fifo_underruns, 0);
    for st in [locked.vsync_interval_us, locked.abs_vsync_jitter_us] {
        assert!(st.p50 <= st.p90);
        assert!(st.p90 <= st.p99);
        assert!(st.p99 <= st.max);
        assert!(st.avg <= st.max);
        assert!(st.max <= st.lifetime_max);
    }

    // 5 single-bit ECC corrections across frames (> max_ecc_corrections_per_window = 4) -> EccDegraded.
    assert_eq!(mon.record(20_050, 3, 0, 0, 400), MipiCsiPhyVerdict::Locked);
    assert_eq!(
        mon.record(20_050, 2, 0, 0, 400),
        MipiCsiPhyVerdict::EccDegraded
    );
    let ecc_s = mon.snapshot();
    assert_eq!(ecc_s.verdict, MipiCsiPhyVerdict::EccDegraded);
    assert_eq!(ecc_s.window_ecc_corrections, 5);

    // Lane rate shortfall (300 < 400 Mbps) -> EccDegraded + lane_rate_shortfall == true.
    assert_eq!(
        mon.record(20_000, 0, 0, 0, 300),
        MipiCsiPhyVerdict::EccDegraded
    );
    assert!(mon.snapshot().lane_rate_shortfall);
    assert_eq!(mon.snapshot().aggregate_link_mbps, 600);

    // Payload CRC error -> LinkFaulted.
    assert_eq!(
        mon.record_sample(MipiCsiPhySample {
            vsync_interval_us: 20_000,
            ecc_single_bit_errs: 0,
            crc_errs: 1,
            fifo_underruns: 0,
            actual_lane_mbps: 400,
        }),
        MipiCsiPhyVerdict::LinkFaulted
    );
    // FIFO underrun -> LinkFaulted.
    assert_eq!(
        mon.record(20_000, 0, 0, 2, 400),
        MipiCsiPhyVerdict::LinkFaulted
    );
    // Severe VSYNC slip (missed SOF -> 40_000 us -> abs_jitter = 20_000 > 2_000) -> LinkFaulted.
    assert_eq!(
        mon.record(40_000, 0, 0, 0, 400),
        MipiCsiPhyVerdict::LinkFaulted
    );
    let fault = mon.snapshot();
    assert_eq!(fault.verdict, MipiCsiPhyVerdict::LinkFaulted);
    assert_eq!(fault.window_crc_errors, 1);
    assert_eq!(fault.window_fifo_underruns, 2);
    assert_eq!(fault.vsync_interval_us.lifetime_max, 40_000);
    assert_eq!(fault.abs_vsync_jitter_us.lifetime_max, 20_000);

    // Slide out all faulted/degraded frames with 8 clean frames -> non-latching recovery to Locked,
    // while lifetime counters & lifetime_max retain full history!
    for _ in 0..8 {
        let _ = mon.record(20_000, 0, 0, 0, 400);
    }
    let rec = mon.snapshot();
    assert_eq!(rec.verdict, MipiCsiPhyVerdict::Locked);
    assert_eq!(rec.window_ecc_corrections, 0);
    assert_eq!(rec.window_crc_errors, 0);
    assert_eq!(rec.window_fifo_underruns, 0);
    assert_eq!(rec.lifetime_ecc_corrections, 5);
    assert_eq!(rec.lifetime_crc_errors, 1);
    assert_eq!(rec.lifetime_fifo_underruns, 2);
    assert_eq!(rec.abs_vsync_jitter_us.max, 0);
    assert_eq!(rec.abs_vsync_jitter_us.lifetime_max, 20_000);

    // Lost HS link (actual_lane_mbps == 0) -> LinkFaulted immediately.
    assert_eq!(
        mon.record(20_000, 0, 0, 0, 0),
        MipiCsiPhyVerdict::LinkFaulted
    );
    assert_eq!(mon.snapshot().verdict, MipiCsiPhyVerdict::LinkFaulted);
}

#[test]
fn csi_phy_json_zero_min_keys_reset_and_counting_alloc_zero() {
    let mut mon: McuMipiCsiPhyMonitor<16> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    let _ = mon.record(20_100, 1, 0, 0, 400);
    let _ = mon.record(20_250, 0, 1, 1, 350);
    let snap = mon.snapshot();

    let mut json_buf = [0u8; 1024];
    let n = write_mipi_csi_phy_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/vision/csi-phy\",\"verdict\":\"link_faulted\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"lane_count\":2"));
    assert!(s.contains("\"expected_lane_mbps\":400"));
    assert!(s.contains("\"actual_lane_mbps\":350"));
    assert!(s.contains("\"aggregate_link_mbps\":700"));
    assert!(s.contains("\"lane_rate_shortfall\":true"));
    assert!(s.contains("\"window_crc_errors\":1"));
    assert!(s.contains("\"window_fifo_underruns\":1"));
    assert!(s.contains("\"abs_vsync_jitter_us\":{\"samples\":2"));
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
        write_mipi_csi_phy_json(&mut tiny, &snap),
        Err(WebFrameError)
    );

    mon.reset();
    assert_eq!(mon.snapshot().window_frames, 0);
    assert_eq!(mon.snapshot().lifetime_frames, 0);

    let mut zero_w: McuMipiCsiPhyMonitor<0> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    assert_eq!(
        zero_w.record(20_000, 0, 0, 0, 400),
        MipiCsiPhyVerdict::Locked
    );
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof.
    let mut hot: McuMipiCsiPhyMonitor<32> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    let mut out = [0u8; 1024];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record(20_000 + (i & 7) * 15, 0, 0, 0, 400);
        }
        let s = hot.snapshot();
        let len = write_mipi_csi_phy_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
