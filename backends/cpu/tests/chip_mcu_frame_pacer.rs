//! Integration tests for `#![no_std]` zero-alloc [`McuFramePacerDiscipline`]: 30 Hz & 60 Hz
//! VSYNC slip classification (`OnTime | Jitter | SingleSlip | DoubleSlip | SevereSlip`),
//! [`FramePacingHealth`] verdicts (`Locked | Jittery | Slipping | Stalled`) with clean window
//! rollover & recovery, rolling `AVG / P50 / P90 / P99 / MAX` (strictly omitting `min`) for
//! `frame_period_us` / `capture_wait_us` / `display_vsync_us`, `write_frame_pacer_json`, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    FramePacerDisciplineConfig, FramePacingHealth, FramePacingSample, FrameSlipClass,
    McuFramePacerDiscipline, classify_frame_period, write_frame_pacer_json,
};

fn sample(period_us: u32, wait_us: u32, vsync_us: u32) -> FramePacingSample {
    FramePacingSample {
        frame_period_us: period_us,
        capture_wait_us: wait_us,
        display_vsync_us: vsync_us,
        vsync_timeout: false,
        underrun: false,
    }
}

#[test]
fn slip_bucket_boundaries_30hz_and_60hz() {
    // 30 Hz: nominal = 33_333 us, margin = 2_000 us -> on_time <= 35_333, 1.5x = 49_999,
    // 2.5x = 83_332, 3.5x = 116_665.
    assert_eq!(
        classify_frame_period(33_333, 33_333, 2_000),
        FrameSlipClass::OnTime
    );
    assert_eq!(
        classify_frame_period(35_333, 33_333, 2_000),
        FrameSlipClass::OnTime
    );
    assert_eq!(
        classify_frame_period(35_334, 33_333, 2_000),
        FrameSlipClass::Jitter
    );
    assert_eq!(
        classify_frame_period(49_998, 33_333, 2_000),
        FrameSlipClass::Jitter
    );
    assert_eq!(
        classify_frame_period(49_999, 33_333, 2_000),
        FrameSlipClass::SingleSlip
    );
    assert_eq!(
        classify_frame_period(66_667, 33_333, 2_000),
        FrameSlipClass::SingleSlip
    );
    assert_eq!(
        classify_frame_period(83_332, 33_333, 2_000),
        FrameSlipClass::DoubleSlip
    );
    assert_eq!(
        classify_frame_period(100_000, 33_333, 2_000),
        FrameSlipClass::DoubleSlip
    );
    assert_eq!(
        classify_frame_period(116_665, 33_333, 2_000),
        FrameSlipClass::SevereSlip
    );
    assert_eq!(
        classify_frame_period(150_000, 33_333, 2_000),
        FrameSlipClass::SevereSlip
    );

    // 60 Hz: nominal = 16_667 us, margin = 1_500 us -> on_time <= 18_167, 1.5x = 25_000,
    // 2.5x = 41_667, 3.5x = 58_334.
    assert_eq!(
        classify_frame_period(16_667, 16_667, 1_500),
        FrameSlipClass::OnTime
    );
    assert_eq!(
        classify_frame_period(18_167, 16_667, 1_500),
        FrameSlipClass::OnTime
    );
    assert_eq!(
        classify_frame_period(20_000, 16_667, 1_500),
        FrameSlipClass::Jitter
    );
    assert_eq!(
        classify_frame_period(33_333, 16_667, 1_500),
        FrameSlipClass::SingleSlip
    );
    assert_eq!(
        classify_frame_period(50_000, 16_667, 1_500),
        FrameSlipClass::DoubleSlip
    );
    assert_eq!(
        classify_frame_period(120_000, 16_667, 1_500),
        FrameSlipClass::SevereSlip
    );

    // Degenerate nominal = 0 clamps to 1 without panicking.
    assert_eq!(classify_frame_period(1, 0, 0), FrameSlipClass::OnTime);
    assert_eq!(classify_frame_period(10, 0, 0), FrameSlipClass::SevereSlip);
}

#[test]
fn verdicts_rollover_recovery_and_timeouts() {
    let mut cfg = FramePacerDisciplineConfig::PRESET_30HZ;
    cfg.window_samples = 8;
    let mut pacer: McuFramePacerDiscipline = McuFramePacerDiscipline::new(cfg);

    // Window 1: 8 clean 30 Hz frames -> Locked, 1000 permille.
    for i in 0..8u32 {
        let out = pacer.record_frame(sample(33_300 + (i % 3) * 100, 2_000, 1_200));
        assert_eq!(out.slip_class, FrameSlipClass::OnTime);
        assert_eq!(out.verdict, FramePacingHealth::Locked);
        assert_eq!(out.window_closed, i == 7);
    }
    assert_eq!(pacer.on_time_permille(), 1_000);
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Locked);

    // Window 2: 7 on-time + 1 minor jitter frame (40 ms) -> Jittery (on_time = 875? Wait: 7/8 = 875 < 900 -> Slipping!).
    // Use 16-frame window to cleanly isolate Jittery (15/16 = 937 >= 900, < 980).
    cfg.window_samples = 16;
    pacer.set_config(cfg);
    for i in 0..16u32 {
        let period = if i == 4 { 40_000 } else { 33_400 };
        let _ = pacer.record_frame(sample(period, 2_200, 1_400));
    }
    assert_eq!(pacer.window_counts().jitter_frames, 1);
    assert_eq!(pacer.on_time_permille(), 937);
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Jittery);

    // Window 3: 14 on-time + 2 single slips (66.7 ms) -> Slipping.
    for i in 0..16u32 {
        let period = if i == 2 || i == 9 { 66_700 } else { 33_300 };
        let _ = pacer.record_frame(sample(period, 4_000, 1_500));
    }
    assert_eq!(pacer.window_counts().single_slip_frames, 2);
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Slipping);

    // Window 4: 15 on-time + 1 severe 150 ms stall -> Stalled!
    for i in 0..16u32 {
        let period = if i == 7 { 150_000 } else { 33_300 };
        let wait = if i == 7 { 125_000 } else { 2_000 };
        let _ = pacer.record_frame(sample(period, wait, 1_500));
    }
    assert_eq!(pacer.window_counts().severe_slip_frames, 1);
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Stalled);
    assert_eq!(pacer.frame_period_stats().max_us, 150_000);
    assert_eq!(pacer.capture_wait_stats().max_us, 125_000);

    // Window 5: 16 clean on-time frames -> recovers automatically back to Locked while lifetime
    // preserves severe_slip_frames & lifetime_max_us!
    for _ in 0..16u32 {
        let _ = pacer.record_frame(sample(33_333, 2_100, 1_100));
    }
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Locked);
    assert_eq!(pacer.window_counts().severe_slip_frames, 0);
    assert_eq!(pacer.lifetime_counts().severe_slip_frames, 1);
    assert_eq!(pacer.frame_period_stats().max_us, 33_333);
    assert_eq!(pacer.frame_period_stats().lifetime_max_us, 150_000);

    // Standalone timeout + underrun + flush_window promote cleanly to published.
    let _ = pacer.record_frame(sample(33_333, 2_000, 1_000));
    pacer.record_underrun();
    assert!(pacer.flush_window());
    assert!(!pacer.flush_window());
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Slipping);
    assert_eq!(pacer.window_counts().underrun_count, 1);

    let _ = pacer.record_frame(sample(33_333, 2_000, 1_000));
    pacer.record_vsync_timeout();
    assert!(pacer.flush_window());
    assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Stalled);
    assert_eq!(pacer.window_counts().vsync_timeout_count, 1);
    assert_eq!(pacer.lifetime_counts().vsync_timeout_count, 1);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = FramePacerDisciplineConfig::PRESET_60HZ;
        cfg.window_samples = 4;
        let mut pacer: McuFramePacerDiscipline = McuFramePacerDiscipline::new(cfg);

        let e_n = pacer.write_json(&mut empty_buf).unwrap();

        let _ = pacer.record_frame(sample(16_667, 1_200, 900));
        let _ = pacer.record_frame(sample(33_333, 18_000, 1_100)); // single slip
        let _ = pacer.record_frame(FramePacingSample {
            frame_period_us: 50_000, // double slip
            capture_wait_us: 34_000,
            display_vsync_us: 1_500,
            vsync_timeout: false,
            underrun: true,
        });
        let _ = pacer.record_frame(FramePacingSample {
            frame_period_us: 120_000, // severe slip
            capture_wait_us: 98_000,
            display_vsync_us: 2_000,
            vsync_timeout: true,
            underrun: false,
        });

        let fp = pacer.frame_period_stats();
        assert_eq!(fp.samples, 4);
        assert_eq!(fp.max_us, 120_000);
        assert!(fp.p50_us <= fp.p90_us && fp.p90_us <= fp.p99_us && fp.p99_us <= fp.max_us);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_frame_pacer_json(&pacer, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_frame_pacer_json(&pacer, &mut full_buf).unwrap();

        pacer.reset();
        assert_eq!(pacer.lifetime_counts().frames, 0);
        assert_eq!(pacer.pacing_verdict(), FramePacingHealth::Locked);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuFramePacerDiscipline must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"nominal_period_us\":16667,\"margin_us\":1500"));
    assert!(empty_json.contains("\"pacing_verdict\":\"locked\",\"on_time_permille\":1000"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"pacing_verdict\":\"stalled\",\"on_time_permille\":250"));
    assert!(full_json.contains("\"on_time_frames\":1,\"jitter_frames\":0,\"single_slip_frames\":1,\"double_slip_frames\":1,\"severe_slip_frames\":1,\"vsync_timeout_count\":1,\"underrun_count\":1"));
    assert!(full_json.contains("\"frame_period_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"capture_wait_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"display_vsync_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"max_us\":120000,\"lifetime_max_us\":120000"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
