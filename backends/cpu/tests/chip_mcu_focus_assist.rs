//! Integration tests for `#![no_std]` zero-alloc [`McuFocusAssistMeter`]: `FlatScene` gating,
//! manual-lens `Sharpening -> NearPeak -> Locked (PeakLocked)` progression, hysteresis noise
//! immunity, `Softening` overshoot drop, `reset_peak()`, optional peak decay, and zero-`core::fmt`
//! JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    FocusAssistState, FocusTrend, McuFocusAssistConfig, McuFocusAssistMeter,
    write_focus_assist_json,
};

#[test]
fn focus_assist_sweep_peak_lock_hysteresis_overshoot_and_is_zero_alloc() {
    let mut meter = McuFocusAssistMeter::<16>::new(McuFocusAssistConfig::new());
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        // Covered lens / flat wall -> FlatScene + NeedsFocus without raising peak.
        assert_eq!(meter.record_sharpness(40, 4), FocusAssistState::NeedsFocus);
        assert_eq!(meter.trend(), FocusTrend::FlatScene);
        assert_eq!(meter.peak_sharpness_x100(), 0);

        // Sweep lens toward focus: 400 -> 800 -> 1400 -> 2000 (4 textured frames < lock_streak 5).
        assert_eq!(meter.record_sharpness(400, 80), FocusAssistState::NearPeak);
        assert_eq!(meter.record_sharpness(800, 100), FocusAssistState::NearPeak);
        assert_eq!(meter.trend(), FocusTrend::Sharpening);
        assert_eq!(
            meter.record_sharpness(1_400, 140),
            FocusAssistState::NearPeak
        );
        assert_eq!(meter.trend(), FocusTrend::Sharpening);
        assert_eq!(
            meter.record_sharpness(2_000, 180),
            FocusAssistState::NearPeak
        );
        assert_eq!(meter.trend(), FocusTrend::Sharpening);
        assert_eq!(meter.peak_sharpness_x100(), 2_000);
        assert_eq!(meter.relative_to_peak_permille(), 1_000);

        // 5th consecutive peak frame triggers Locked; holding steady settles to PeakLocked.
        assert_eq!(meter.record_sharpness(2_000, 180), FocusAssistState::Locked);
        assert_eq!(meter.lock_count(), 1);
        for _ in 0..8 {
            assert_eq!(meter.record_sharpness(2_000, 180), FocusAssistState::Locked);
        }
        assert_eq!(meter.trend(), FocusTrend::PeakLocked);

        // Small noise dip to 1840 (920 pm >= unlock_permille 900) stays Locked via hysteresis!
        assert_eq!(meter.record_sharpness(1_840, 170), FocusAssistState::Locked);
        assert_eq!(meter.relative_to_peak_permille(), 920);

        // Overshoot past focus: 1740 (870 pm) drops to NearPeak + Softening.
        assert_eq!(
            meter.record_sharpness(1_740, 150),
            FocusAssistState::NearPeak
        );
        assert_eq!(meter.trend(), FocusTrend::Softening);

        // Severe defocus: 1200 (600 pm < 850 pm) drops to NeedsFocus + Softening.
        assert_eq!(
            meter.record_sharpness(1_200, 110),
            FocusAssistState::NeedsFocus
        );
        assert_eq!(meter.trend(), FocusTrend::Softening);

        write_focus_assist_json(&meter, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state focus-assist tracking and JSON export must not allocate"
    );

    assert_eq!(meter.frames(), 17);
    assert_eq!(meter.lock_count(), 1);
    assert_eq!(meter.peak_sharpness_x100(), 2_000);
    assert_eq!(meter.relative_to_peak_permille(), 600);

    let st = meter.sharpness_stats();
    assert_eq!(st.samples, 17);
    assert_eq!(st.max_us, 2_000);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"state\":\"needs_focus\",\"trend\":\"softening\",\"frames\":17,\"lock_count\":1,"
    ));
    assert!(json.contains("\"peak_sharpness_x100\":2000"));
    assert!(json.contains("\"relative_to_peak_permille\":600"));
    assert!(json.contains("\"sharpness_x100\":{\"samples\":17,"));
    assert!(
        !json.contains("min"),
        "focus assist JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn focus_assist_reset_peak_decay_tiny_buf_and_full_reset() {
    let mut meter = McuFocusAssistMeter::<8>::new(McuFocusAssistConfig {
        peak_decay_permille: 50, // 5%/frame decay
        lock_streak_required: 3,
        ..McuFocusAssistConfig::new()
    });

    // High initial peak (2000), then move to a softer target (1000).
    assert_eq!(
        meter.record_sharpness(2_000, 180),
        FocusAssistState::NearPeak
    );
    assert_eq!(meter.peak_sharpness_x100(), 2_000);

    // With 5%/frame peak decay, peak decays from 2000 down to <= 1000 and re-locks on 1000.
    let mut final_state = FocusAssistState::NeedsFocus;
    for _ in 0..25 {
        final_state = meter.record_sharpness(1_000, 120);
    }
    assert_eq!(final_state, FocusAssistState::Locked);
    assert_eq!(meter.peak_sharpness_x100(), 1_000);

    // reset_peak clears session peak & lock streak while keeping frame count.
    let frames_before = meter.frames();
    meter.reset_peak();
    assert_eq!(meter.frames(), frames_before);
    assert_eq!(meter.peak_sharpness_x100(), 0);
    assert_eq!(meter.state(), FocusAssistState::NeedsFocus);
    assert_eq!(meter.lock_streak(), 0);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(meter.write_focus_assist_json(&mut tiny), Err(WebFrameError));

    // Full reset clears frames and rolling window while preserving config.
    let cfg = meter.config();
    meter.reset();
    assert_eq!(meter.frames(), 0);
    assert_eq!(meter.lock_count(), 0);
    assert_eq!(meter.sharpness_stats().samples, 0);
    assert_eq!(meter.config(), cfg);
}
