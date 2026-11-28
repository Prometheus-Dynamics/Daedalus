//! Integration tests for `#![no_std]` zero-alloc [`McuExposurePacer`]: 50/60 Hz anti-flicker
//! snapping, motion-blur shutter capping with EV-preserving gain shift, highlight-clip pull-down,
//! deadband hold, closed-loop convergence, `ManualLock`, and zero-`core::fmt` JSON export
//! (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AntiFlickerMode, ExposureConfig, ExposureMode, FLICKER_PERIOD_50HZ_US, FLICKER_PERIOD_60HZ_US,
    GAIN_Q8_UNIT, McuExposurePacer, write_exposure_json,
};

#[test]
fn exposure_pacer_blur_cap_flicker_snap_highlight_pull_deadband_and_zero_alloc() {
    let cfg = ExposureConfig::new();
    let mut pacer = McuExposurePacer::new(cfg, FLICKER_PERIOD_60HZ_US, GAIN_Q8_UNIT);
    let mut json_buf = [0u8; 1024];

    let (
        (
            cmd_snap,
            cmd_hold1,
            cmd_hold2,
            cmd_blur,
            ev_before_blur,
            cmd_clip,
            ev_after_clip,
            json_len,
        ),
        allocs,
    ) = counted(|| {
        // 1. Stationary dim scene: EV steps up and shutter snaps to 60 Hz multiples (8,333 us).
        let mut cmd_snap = pacer.step(60, 0, false);
        for _ in 0..3 {
            cmd_snap = pacer.step(75, 0, false);
        }
        assert!(cmd_snap.flicker_snapped);
        assert!(cmd_snap.exposure_us.is_multiple_of(FLICKER_PERIOD_60HZ_US));
        assert!(!cmd_snap.blur_capped);

        // 2. Deadband hold: inside 120 +/- 8 holds exposure & gain completely steady.
        let cmd_hold1 = pacer.step(122, 0, false);
        let cmd_hold2 = pacer.step(116, 0, false);
        assert!(cmd_hold1.settled);
        assert!(cmd_hold2.settled);
        assert_eq!(cmd_hold1.exposure_us, cmd_hold2.exposure_us);
        assert_eq!(cmd_hold1.gain_q8, cmd_hold2.gain_q8);

        // 3. Motion starts while settled: immediately caps exposure <= blur_cap_us (4,000 us)
        //    and shifts remaining EV into analog gain_q8 at near-constant effective EV!
        let ev_before_blur = pacer.effective_ev_us();
        let cmd_blur = pacer.step(120, 0, true);
        assert!(cmd_blur.blur_capped);
        assert!(cmd_blur.exposure_us <= cfg.blur_cap_us);
        assert!(cmd_blur.gain_q8 > cmd_hold2.gain_q8);

        // 4. Highlight clipping (> 30 pm) pulls EV down immediately even when mean luma is 120.
        let cmd_clip = pacer.step(120, 120, true);
        let ev_after_clip = pacer.effective_ev_us();
        assert!(cmd_clip.highlight_pulled);
        assert!(!cmd_clip.settled);
        assert!(cmd_clip.exposure_us <= cfg.blur_cap_us);

        let len = write_exposure_json(&pacer, &mut json_buf).expect("json fits");
        (
            cmd_snap,
            cmd_hold1,
            cmd_hold2,
            cmd_blur,
            ev_before_blur,
            cmd_clip,
            ev_after_clip,
            len,
        )
    });

    assert_eq!(
        allocs, 0,
        "steady-state exposure pacer stepping and JSON export must not allocate"
    );

    assert!(cmd_snap.exposure_us >= FLICKER_PERIOD_60HZ_US);
    assert_eq!(cmd_hold1.exposure_us, cmd_hold2.exposure_us);
    let ev_at_blur = (u64::from(cmd_blur.exposure_us) * u64::from(cmd_blur.gain_q8) + 128) >> 8;
    assert!(
        ev_at_blur.abs_diff(u64::from(ev_before_blur)) <= u64::from(ev_before_blur) / 50 + 32,
        "blur cap re-split should preserve EV: before={ev_before_blur}, after={ev_at_blur}"
    );
    assert!(ev_after_clip < ev_before_blur);
    assert!(cmd_clip.highlight_pulled);
    assert_eq!(pacer.highlight_pulls(), 1);
    assert_eq!(pacer.blur_cap_steps(), 2);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"mode\":\"auto\",\"anti_flicker\":\"hz60\","));
    assert!(json.contains("\"blur_capped\":true,\"highlight_pulled\":true"));
    assert!(json.contains("\"highlight_pulls\":1,\"blur_cap_steps\":2"));
    assert!(json.contains("\"floor_exposure_us\":200,\"ceiling_exposure_us\":25000"));
    assert!(
        !json.contains("min"),
        "exposure JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn exposure_pacer_hz50_manual_lock_closed_loop_convergence_and_tiny_buf() {
    // 50 Hz anti-flicker closed-loop convergence from dark start.
    let cfg50 = ExposureConfig {
        anti_flicker: AntiFlickerMode::Hz50,
        ..ExposureConfig::new()
    };
    let mut pacer = McuExposurePacer::new(cfg50, 2_000, GAIN_Q8_UNIT);
    let mut settled = false;
    for _ in 0..20 {
        // Synthetic linear scene: target luma 120 achieved at effective EV ~ 15_000 us.
        let ev = pacer.effective_ev_us();
        let luma = ((ev * 120) / 15_000).min(255) as u8;
        let cmd = pacer.step(luma, 0, false);
        if cmd.settled {
            settled = true;
            assert!(cmd.flicker_snapped);
            assert!(cmd.exposure_us.is_multiple_of(FLICKER_PERIOD_50HZ_US));
            break;
        }
    }
    assert!(settled, "closed-loop AE must settle inside deadband");

    // AntiFlickerMode::Off never sets flicker_snapped.
    let mut off = McuExposurePacer::new(
        ExposureConfig {
            anti_flicker: AntiFlickerMode::Off,
            ..ExposureConfig::new()
        },
        12_345,
        GAIN_Q8_UNIT,
    );
    let cmd_off = off.step(120, 0, false);
    assert!(!cmd_off.flicker_snapped);
    assert_eq!(cmd_off.exposure_us, 12_345);

    // ManualLock holds exact (exposure_us, gain_q8) regardless of extreme luma/clip/motion.
    pacer.set_manual(3_000, 512);
    assert_eq!(pacer.mode(), ExposureMode::ManualLock);
    let locked = pacer.step(5, 500, true);
    assert_eq!(locked.exposure_us, 3_000);
    assert_eq!(locked.gain_q8, 512);
    assert!(locked.settled);
    assert!(!locked.highlight_pulled);
    assert!(!locked.blur_capped);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(pacer.write_exposure_json(&mut tiny), Err(WebFrameError));
}
