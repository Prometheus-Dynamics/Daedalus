//! Integration tests for `#![no_std]` zero-alloc [`McuBudgetCappedAeController`]: exact pure-32-bit
//! Q8 arithmetic, strict FPS-preserving `exposure_us <= frame_period_us - vblank_guard_us` cap,
//! three-stage ladder (`exposure -> gain_q8 -> disp_boost_q8` and reverse unwind), damped deadband
//! (zero hunting), highlight-clipping backoff, 50 Hz / 60 Hz anti-flicker banding snapping,
//! rolling `RollingLogLinearHist` stats (`AVG/P50/P90/P99/MAX` + `lifetime_max`),
//! `write_ae_budget_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AE_UNITY_Q8, AeBudgetConfig, AeBudgetState, AeMeterSample, AntiFlickerMode,
    BANDING_50HZ_HALF_CYCLE_US, BANDING_60HZ_HALF_CYCLE_US, McuBudgetCappedAeController,
    mul_q8_round_u32, ratio_q8_u32, write_ae_budget_json,
};

#[test]
fn q8_helpers_match_64bit_reference() {
    for &v in &[0u32, 1, 100, 255, 256, 8_333, 15_667, 100_000, 2_000_000] {
        for &s in &[64u32, 128, 255, 256, 257, 384, 512, 1_024] {
            let expected = ((u64::from(v) * u64::from(s) + 128) >> 8) as u32;
            assert_eq!(mul_q8_round_u32(v, s), expected, "v={v} s={s}");
        }
    }
    for &num in &[1u32, 256, 8_333, 15_667, 30_000] {
        for &den in &[1u32, 256, 8_333, 10_000, 15_667] {
            let expected = ((u64::from(num) * 256 + u64::from(den / 2)) / u64::from(den)) as u32;
            assert_eq!(ratio_q8_u32(num, den), expected, "num={num} den={den}");
        }
    }
}

#[test]
fn fps_cap_three_stage_ladder_deadband_and_clip_backoff() {
    // 60 Hz sensor (16_667 us period, 1_000 us vblank guard => hard 15_667 us cap).
    let mut cfg = AeBudgetConfig::new(16_667, 1_000);
    cfg.initial_exposure_us = 4_000;
    cfg.gain_ceiling_q8 = 1_024; // 4.0x
    cfg.disp_boost_ceiling_q8 = 512; // 2.0x
    cfg.target_luma = 128;
    cfg.deadband_luma = 8;
    cfg.clip_limit_permille = 50;
    cfg.damping_shift = 1;

    let mut ae: McuBudgetCappedAeController = McuBudgetCappedAeController::new(cfg);

    // 1. Deadband stability: inside [120, 136] holds exact state with zero hunting.
    let c0 = ae.step(AeMeterSample {
        mean_luma: 124,
        bright_permille: 10,
    });
    assert_eq!(c0.state, AeBudgetState::Locked);
    assert_eq!(c0.exposure_us, 4_000);
    assert_eq!(c0.gain_q8, AE_UNITY_Q8);
    assert_eq!(c0.disp_boost_q8, AE_UNITY_Q8);

    // 2. Dark scene: exposure climbs up to 15_667 (NEVER above cap!), then gain climbs to 1_024
    // (before disp_boost moves!), then disp_boost climbs to 512 -> SaturatedDark.
    let mut saw_gain_limited = false;
    let mut saw_display_boosted = false;
    let mut saw_saturated = false;
    for _ in 0..40 {
        let cmd = ae.step(AeMeterSample {
            mean_luma: 12,
            bright_permille: 0,
        });
        assert!(
            cmd.exposure_us <= 15_667,
            "exposure {} breached 60 Hz cap 15_667",
            cmd.exposure_us
        );
        if cmd.gain_q8 > AE_UNITY_Q8 {
            assert_eq!(
                cmd.exposure_us, 15_667,
                "gain raised before exposure hit cap"
            );
        }
        if cmd.disp_boost_q8 > AE_UNITY_Q8 {
            assert_eq!(
                cmd.gain_q8, 1_024,
                "disp_boost raised before gain hit ceiling"
            );
        }
        if cmd.state == AeBudgetState::GainLimited {
            saw_gain_limited = true;
        }
        if cmd.state == AeBudgetState::DisplayBoosted {
            saw_display_boosted = true;
        }
        if cmd.state == AeBudgetState::SaturatedDark {
            saw_saturated = true;
        }
    }
    assert!(saw_gain_limited);
    assert!(saw_display_boosted);
    assert!(saw_saturated);
    assert_eq!(ae.last_command().exposure_us, 15_667);
    assert_eq!(ae.last_command().gain_q8, 1_024);
    assert_eq!(ae.last_command().disp_boost_q8, 512);

    // 3. Highlight-clipping backoff even when mean_luma is inside deadband!
    let pre_boost = ae.last_command().disp_boost_q8;
    let clipped = ae.step(AeMeterSample {
        mean_luma: 128,
        bright_permille: 200, // > 50 permille clip limit
    });
    assert!(clipped.clip_backoff);
    assert_eq!(clipped.state, AeBudgetState::ClipBackoff);
    assert!(clipped.disp_boost_q8 < pre_boost);

    // 4. Bright scene unwinds disp_boost -> gain -> exposure in exact reverse order!
    for _ in 0..40 {
        let cmd = ae.step(AeMeterSample {
            mean_luma: 245,
            bright_permille: 0,
        });
        if cmd.exposure_us < 15_667 {
            assert_eq!(cmd.gain_q8, AE_UNITY_Q8);
            assert_eq!(cmd.disp_boost_q8, AE_UNITY_Q8);
        } else if cmd.gain_q8 < 1_024 {
            assert_eq!(cmd.disp_boost_q8, AE_UNITY_Q8);
        }
    }
    assert!(ae.last_command().exposure_us < 4_000);
    assert_eq!(ae.last_command().gain_q8, AE_UNITY_Q8);
    assert_eq!(ae.last_command().disp_boost_q8, AE_UNITY_Q8);
}

#[test]
fn anti_flicker_50hz_and_60hz_snapping_preserves_cap_and_compensates_gain() {
    // 44 Hz sensor (22_727 us period, 1_000 us vblank guard => 21_727 us cap).
    let mut cfg = AeBudgetConfig::new(22_727, 1_000);
    cfg.initial_exposure_us = 12_000;
    cfg.anti_flicker = AntiFlickerMode::Hz60; // 8_333 us half-cycle
    let mut ae: McuBudgetCappedAeController = McuBudgetCappedAeController::new(cfg);

    let c60 = ae.step(AeMeterSample {
        mean_luma: 128,
        bright_permille: 0,
    });
    assert!(c60.banding_snapped);
    assert_eq!(c60.exposure_us, BANDING_60HZ_HALF_CYCLE_US);
    assert_eq!(c60.exposure_us % BANDING_60HZ_HALF_CYCLE_US, 0);
    // 12_000 / 8_333 = 1.44x => ~369 in Q8!
    assert!(
        (365..=375).contains(&c60.gain_q8),
        "gain_q8={}",
        c60.gain_q8
    );

    // Switch live to 50 Hz (10_000 us half-cycle): snaps cleanly to 10_000 us with 1.20x gain (~307).
    cfg.anti_flicker = AntiFlickerMode::Hz50;
    ae.set_config(cfg);
    let c50 = ae.step(AeMeterSample {
        mean_luma: 128,
        bright_permille: 0,
    });
    assert!(c50.banding_snapped);
    assert_eq!(c50.exposure_us, BANDING_50HZ_HALF_CYCLE_US);
    assert!(
        (305..=310).contains(&c50.gain_q8),
        "gain_q8={}",
        c50.gain_q8
    );
}

#[test]
fn ae_budget_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut cfg = AeBudgetConfig::new(16_667, 1_000);
        cfg.window_samples = 4;
        cfg.anti_flicker = AntiFlickerMode::Hz60;
        let mut ae: McuBudgetCappedAeController = McuBudgetCappedAeController::new(cfg);

        for luma in [60u8, 80, 110, 126] {
            let _ = ae.step(AeMeterSample {
                mean_luma: luma,
                bright_permille: 0,
            });
        }
        let snap = ae.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.abs_luma_err.samples, 4);
        assert_eq!(snap.exposure_us.samples, 4);
        assert!(snap.exposure_us.max <= 15_667);

        let mut tiny = [0u8; 32];
        assert_eq!(write_ae_budget_json(&snap, &mut tiny), Err(WebFrameError));
        let n = ae.write_json(&mut buf).unwrap();
        ae.reset();
        assert_eq!(ae.snapshot().frames_stepped, 0);
        n
    });

    assert_eq!(
        allocs, 0,
        "McuBudgetCappedAeController must allocate zero heap"
    );

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"anti_flicker\":\"hz60\""));
    assert!(json.contains("\"frame_period_us\":16667,\"exposure_cap_us\":15667"));
    assert!(json.contains("\"command\":{\"exposure_us\":"));
    assert!(json.contains("\"abs_luma_err\":{\"samples\":4"));
    assert!(json.contains("\"exposure_us\":{\"samples\":4"));
    assert!(
        !json.contains("\"min\":") && !json.contains("\"min_") && !json.contains("_min\":"),
        "JSON must strictly omit any min keys: {json}"
    );
}
