//! Integration tests for `#![no_std]` zero-alloc [`McuAwbGainController`]: damped Gray-World
//! convergence, dark-scene and single-color chroma guards, hardware `0x0FFF` / config clamping,
//! fixed presets (`Daylight`, `Tungsten`, `Fluorescent`), `Locked` mode, pure-integer CCT
//! estimation (`2700..=7500 K`), and zero-`core::fmt` JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AWB_CCT_CEILING_KELVIN, AWB_CCT_FLOOR_KELVIN, AWB_GAIN_Q8_HW_CEILING, AWB_GAIN_Q8_UNIT,
    AWB_PRESET_DAYLIGHT_Q8, AWB_PRESET_FLUORESCENT_Q8, AWB_PRESET_TUNGSTEN_Q8, AwbConfig, AwbMode,
    McuAwbGainController, estimate_cct_kelvin, write_awb_json,
};

#[test]
fn awb_gray_world_convergence_dark_chroma_guards_cct_and_zero_alloc() {
    let mut awb = McuAwbGainController::new(AwbConfig::new());
    let mut json_buf = [0u8; 1024];

    let ((settled_cmd, dark_cmd, chroma_cmd, json_len), allocs) = counted(|| {
        // Warm indoor tungsten cast (R=160, G=120, B=80) -> target R=192, G=256, B=384.
        let mut last = awb.step_rgb_means(160, 120, 80, 120);
        assert!(!last.settled);
        assert_eq!(last.gains_q8[1], AWB_GAIN_Q8_UNIT);
        for _ in 0..20 {
            last = awb.step_rgb_means(160, 120, 80, 120);
            if last.settled {
                break;
            }
        }
        assert!(last.settled, "Gray-World AWB must converge inside deadband");
        let settled_gains = last.gains_q8;

        // Dark scene (mean_luma < 24) holds gains steady with held_dark = true.
        let dark_cmd = awb.step_rgb_means(10, 20, 5, 12);
        assert!(dark_cmd.held_dark);
        assert!(dark_cmd.settled);
        assert_eq!(dark_cmd.gains_q8, settled_gains);

        // Saturated red object (chroma_pm = 840 > 650) triggers chroma guard & holds gains steady.
        let chroma_cmd = awb.step_rgb_means(220, 40, 35, 100);
        assert!(!chroma_cmd.held_dark);
        assert!(chroma_cmd.settled);
        assert!(awb.last_held_chroma());
        assert_eq!(chroma_cmd.gains_q8, settled_gains);

        let len = write_awb_json(&awb, &mut json_buf).expect("json fits");
        (last, dark_cmd, chroma_cmd, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state AWB stepping and JSON export must not allocate"
    );

    assert!((186..=198).contains(&settled_cmd.gains_q8[0]));
    assert_eq!(settled_cmd.gains_q8[1], AWB_GAIN_Q8_UNIT);
    assert!((378..=390).contains(&settled_cmd.gains_q8[2]));
    assert!(
        (2_700..=3_500).contains(&settled_cmd.cct_kelvin_est),
        "warm tungsten gains should yield warm CCT, got {}",
        settled_cmd.cct_kelvin_est
    );
    assert!(dark_cmd.held_dark);
    assert_eq!(chroma_cmd.gains_q8, settled_cmd.gains_q8);
    assert_eq!(awb.dark_holds(), 1);
    assert_eq!(awb.chroma_holds(), 1);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"mode\":\"auto\",\"steps\":"));
    assert!(json.contains("\"held_chroma\":true"));
    assert!(json.contains("\"dark_holds\":1,\"chroma_holds\":1"));
    assert!(json.contains("\"floor_gain_q8\":160,\"ceiling_gain_q8\":768"));
    assert!(
        !json.contains("min"),
        "AWB JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn awb_presets_locked_clamping_hw_ceiling_cct_monotonicity_and_tiny_buf() {
    let mut awb = McuAwbGainController::new(AwbConfig::new());

    awb.set_mode(AwbMode::Tungsten);
    let tung = awb.step_rgb_means(100, 100, 100, 100);
    assert_eq!(tung.gains_q8, AWB_PRESET_TUNGSTEN_Q8);

    awb.set_mode(AwbMode::Fluorescent);
    let fluo = awb.step_rgb_means(100, 100, 100, 100);
    assert_eq!(fluo.gains_q8, AWB_PRESET_FLUORESCENT_Q8);

    awb.set_mode(AwbMode::Daylight);
    let day = awb.step_rgb_means(100, 100, 100, 100);
    assert_eq!(day.gains_q8, AWB_PRESET_DAYLIGHT_Q8);

    assert!(tung.cct_kelvin_est < fluo.cct_kelvin_est);
    assert!(fluo.cct_kelvin_est < day.cct_kelvin_est);
    assert_eq!(estimate_cct_kelvin(100, 500), AWB_CCT_FLOOR_KELVIN);
    assert_eq!(estimate_cct_kelvin(600, 200), AWB_CCT_CEILING_KELVIN);

    // Locked mode clamps to [floor..=ceiling] and never drifts.
    awb.set_locked_gains([5_000, 256, 50]);
    assert_eq!(awb.mode(), AwbMode::Locked);
    let locked = awb.step_rgb_means(200, 80, 200, 150);
    assert_eq!(locked.gains_q8, [768, 256, 160]);
    assert!(locked.settled);

    // Hardware 0x0FFF ceiling is enforced even if config requests higher.
    let mut hw = McuAwbGainController::new(AwbConfig {
        floor_gain_q8: 160,
        ceiling_gain_q8: 5_000,
        chroma_guard_permille: 0,
        ..AwbConfig::new()
    });
    hw.set_locked_gains([u16::MAX, 256, 256]);
    assert_eq!(hw.gains_q8()[0], AWB_GAIN_Q8_HW_CEILING);

    // Auto clamping sets clamped = true when target exceeds ceiling_gain_q8.
    let mut clamp_awb = McuAwbGainController::new(AwbConfig {
        floor_gain_q8: 200,
        ceiling_gain_q8: 400,
        chroma_guard_permille: 0,
        ..AwbConfig::new()
    });
    let clamped = clamp_awb.step_rgb_means(120, 120, 40, 110);
    assert!(clamped.clamped);
    assert!(clamped.gains_q8[2] <= 400);
    assert_eq!(clamp_awb.clamp_steps(), 1);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(awb.write_awb_json(&mut tiny), Err(WebFrameError));
}
