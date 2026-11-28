//! Integration tests for `#![no_std]` zero-alloc [`McuCameraFrameIntegrityMonitor`]:
//! - Capture & relay integrity accounting (`total_frames`, `sof_skip_count`, `frame_drop_count`,
//!   `crc_err_count`, `dma_underrun_count`, `stale_frame_count`),
//! - Pure-32-bit rolling `drop_rate_permille` and `crc_err_rate_permille`,
//! - Consecutive clean-frame streak (`clean_streak` and `max_clean_streak`),
//! - Inter-frame period jitter `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//!   `min`), including lockstep window rollover when `period_us == 0`,
//! - Non-latching [`IntegrityVerdict`] (`Clean -> Degraded -> Faulted -> Clean`) transitions,
//! - Zero-`core::fmt` `/v1/camera/integrity` JSON contract (`write_camera_frame_integrity_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CameraFrameIntegrityConfig, CameraFrameIntegritySample, DEFAULT_CAMERA_TARGET_PERIOD_US,
    IntegrityVerdict, McuCameraFrameIntegrityMonitor, write_camera_frame_integrity_json,
};

#[test]
fn camera_frame_integrity_verdict_transitions_streaks_and_recovery() {
    let mut cfg = CameraFrameIntegrityConfig::new(DEFAULT_CAMERA_TARGET_PERIOD_US);
    cfg.window_samples = 10;
    cfg.degraded_drop_rate_permille = 100; // >= 10% (1/10)
    cfg.faulted_drop_rate_permille = 300; // >= 30% (3/10)
    cfg.degraded_crc_rate_permille = 100;
    cfg.faulted_crc_rate_permille = 300;
    cfg.degraded_jitter_p99_us = 2_000;
    cfg.faulted_jitter_p99_us = 8_000;
    cfg.degraded_dma_underruns = 1;
    cfg.faulted_dma_underruns = 3;
    cfg.degraded_stale_frames = 2;
    cfg.faulted_stale_frames = 5;
    cfg.degraded_sof_skips = 2;
    cfg.faulted_sof_skips = 5;

    let mut mon: McuCameraFrameIntegrityMonitor = McuCameraFrameIntegrityMonitor::new(cfg);
    assert_eq!(mon.verdict(), IntegrityVerdict::Clean);
    assert_eq!(mon.clean_streak(), 0);

    // 1. Clean 50 Hz window (10 frames, jitter <= 300 us) -> Clean, streak = 10.
    for i in 0u32..10 {
        let period = 20_000 + (i % 4) * 100;
        let out = mon.record_clean(period);
        assert!(out.clean);
        assert_eq!(out.jitter_us, (i % 4) * 100);
        assert_eq!(out.clean_streak, i + 1);
        assert_eq!(out.verdict, IntegrityVerdict::Clean);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, IntegrityVerdict::Clean);
    assert_eq!(s1.total_frames, 10);
    assert_eq!(s1.drop_rate_permille, 0);
    assert_eq!(s1.crc_err_rate_permille, 0);
    assert_eq!(s1.clean_streak, 10);
    assert_eq!(s1.max_clean_streak, 10);
    assert_eq!(s1.jitter_us.samples, 10);
    assert_eq!(s1.jitter_us.max, 300);
    assert_eq!(s1.jitter_us.lifetime_max, 300);

    // 2. Degraded window: 1 drop (100 permille) + 1 DMA underrun + 1 CRC err -> Degraded.
    let bad1 = mon.record_frame(CameraFrameIntegritySample {
        period_us: 21_500,
        sof_skip: false,
        frame_drop: true,
        crc_err: false,
        dma_underrun: true,
        stale_frame: false,
    });
    assert!(!bad1.clean);
    assert_eq!(bad1.clean_streak, 0);
    assert_eq!(bad1.jitter_us, 1_500);
    let _ = mon.record_frame(CameraFrameIntegritySample {
        period_us: 19_200,
        sof_skip: true,
        frame_drop: false,
        crc_err: true,
        dma_underrun: false,
        stale_frame: true,
    });
    for _ in 0..8 {
        let _ = mon.record_clean(20_100);
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, IntegrityVerdict::Degraded);
    assert_eq!(s2.sof_skip_count, 1);
    assert_eq!(s2.frame_drop_count, 1);
    assert_eq!(s2.crc_err_count, 1);
    assert_eq!(s2.dma_underrun_count, 1);
    assert_eq!(s2.stale_frame_count, 1);
    assert_eq!(s2.drop_rate_permille, 100);
    assert_eq!(s2.crc_err_rate_permille, 100);
    assert_eq!(s2.clean_streak, 8);
    assert_eq!(s2.max_clean_streak, 10);
    assert_eq!(s2.jitter_us.lifetime_max, 1_500);

    // 3. Faulted window: 4 dropped frames (400 permille) + severe jitter spike (10_000 us) -> Faulted!
    for _ in 0..4 {
        let _ = mon.record_frame(CameraFrameIntegritySample {
            period_us: 30_000,
            sof_skip: true,
            frame_drop: true,
            crc_err: true,
            dma_underrun: true,
            stale_frame: true,
        });
    }
    for _ in 0..6 {
        let _ = mon.record_clean(20_050);
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, IntegrityVerdict::Faulted);
    assert_eq!(s3.frame_drop_count, 4);
    assert_eq!(s3.crc_err_count, 4);
    assert_eq!(s3.dma_underrun_count, 4);
    assert_eq!(s3.sof_skip_count, 4);
    assert_eq!(s3.stale_frame_count, 4);
    assert_eq!(s3.drop_rate_permille, 400);
    assert_eq!(s3.crc_err_rate_permille, 400);
    assert_eq!(s3.jitter_us.max, 10_000);
    assert_eq!(s3.jitter_us.lifetime_max, 10_000);
    assert_eq!(s3.lifetime.total_frames, 30);
    assert_eq!(s3.lifetime.frame_drop_count, 5);
    assert_eq!(s3.lifetime.crc_err_count, 5);

    // 4. Non-latching recovery back to Clean on a fresh jitter-free window (even with period_us == 0
    // on first frame).
    let first_zero = mon.record_clean(0);
    assert_eq!(first_zero.jitter_us, 0);
    for _ in 0..9 {
        let _ = mon.record_clean(20_050);
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.windows_completed, 4);
    assert_eq!(s4.verdict, IntegrityVerdict::Clean);
    assert_eq!(s4.frame_drop_count, 0);
    assert_eq!(s4.crc_err_count, 0);
    assert_eq!(s4.jitter_us.samples, 9);
    assert_eq!(s4.jitter_us.max, 50);
    assert_eq!(s4.jitter_us.lifetime_max, 10_000);
    assert_eq!(s4.clean_streak, 16);
    assert_eq!(s4.max_clean_streak, 16);
}

#[test]
fn camera_frame_integrity_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = CameraFrameIntegrityConfig::new(20_000);
        cfg.window_samples = 4;
        let mut mon: McuCameraFrameIntegrityMonitor = McuCameraFrameIntegrityMonitor::new(cfg);

        for p in [19_850u32, 20_100, 20_250, 20_000] {
            let _ = mon.record_clean(p);
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, IntegrityVerdict::Clean);
        assert_eq!(snap.clean_streak, 4);
        assert_eq!(snap.jitter_us.samples, 4);
        assert_eq!(snap.jitter_us.max, 250);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_camera_frame_integrity_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, IntegrityVerdict::Clean);
        assert_eq!(cleared.lifetime.total_frames, 0);
        assert_eq!(cleared.clean_streak, 0);
        assert_eq!(cleared.max_clean_streak, 0);
        assert_eq!(cleared.jitter_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"clean\""));
    assert!(json.contains("\"target_period_us\":20000"));
    assert!(json.contains("\"total_frames\":4"));
    assert!(json.contains("\"sof_skip_count\":0"));
    assert!(json.contains("\"frame_drop_count\":0"));
    assert!(json.contains("\"crc_err_count\":0"));
    assert!(json.contains("\"dma_underrun_count\":0"));
    assert!(json.contains("\"stale_frame_count\":0"));
    assert!(json.contains("\"drop_rate_permille\":0"));
    assert!(json.contains("\"crc_err_rate_permille\":0"));
    assert!(json.contains("\"clean_streak\":4"));
    assert!(json.contains("\"max_clean_streak\":4"));
    assert!(json.contains("\"window\":{"));
    assert!(json.contains("\"lifetime\":{"));
    assert!(json.contains("\"jitter_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":250"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
