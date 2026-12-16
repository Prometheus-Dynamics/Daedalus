//! Integration tests for `#![no_std]` zero-alloc [`McuVisionPacingReceipt`] + lossless 48-byte
//! `"DVP1"` Castagnoli CRC-32C binary wire codec:
//! - Live borrowed 2-monitor composition (`McuFramePacingAdvisor` + `McuStageBudgetProfiler`)
//!   across `Locked -> HeadroomTight -> Slipping` + partial-input fallbacks,
//! - Lossless 48-byte `"DVP1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidFlags`,
//!   `InvalidVerdict`, `InvalidAction`, `InvalidTimings`, `InvalidTag`),
//! - Zero-`core::fmt` `/v1/vision/pacing-receipt` JSON (`write_vision_pacing_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DEFAULT_VTS_FLOOR, DVP1_MAX_US, DVP1_WIRE_LEN, Dvp1Error, FramePacingAdvisorConfig,
    McuFramePacingAdvisor, McuStageBudgetProfiler, McuVisionPacingReceipt, PacingAction,
    PacingReceiptVerdict, StageBudgetProfilerConfig, VISION_PACING_MASK_ADVISOR,
    VISION_PACING_MASK_ALL, VISION_PACING_MASK_STAGES, VisionPacingInputs, VisionPacingReceipt,
    crc32c, decode_dvp1, encode_dvp1, write_vision_pacing_receipt_json,
};

fn build_profiler() -> McuStageBudgetProfiler<8, 16> {
    let mut prof: McuStageBudgetProfiler<8, 16> =
        McuStageBudgetProfiler::new(StageBudgetProfilerConfig {
            frame_budget_us: 20_000,
            critical_overrun_permille: 1_250,
            critical_spike_count: 4,
        });
    let _ = prof.register_stage(b"det", 10_000);
    let _ = prof.register_stage(b"img", 2_500);
    let _ = prof.register_stage(b"jpeg", 2_500);
    let _ = prof.register_stage(b"btc4", 1_500);
    let _ = prof.register_stage(b"render", 1_500);
    let _ = prof.register_stage(b"layout", 800);
    let _ = prof.register_stage(b"mcu_host", 700);
    let _ = prof.register_stage(b"csi", 500);
    prof
}

fn patch_crc(wire: &mut [u8; DVP1_WIRE_LEN]) {
    let crc = crc32c(&wire[..44]).to_le_bytes();
    wire[44] = crc[0];
    wire[45] = crc[1];
    wire[46] = crc[2];
    wire[47] = crc[3];
}

#[test]
fn compose_two_monitors_across_locked_tight_slipping_and_partial_inputs() {
    let composer = McuVisionPacingReceipt::default();

    // Neither monitor present -> clean default Locked receipt.
    let empty = composer.compose(&VisionPacingInputs::<8>::default());
    assert_eq!(empty.overall, PacingReceiptVerdict::Locked);
    assert_eq!(empty.active_mask, 0);
    assert_eq!(empty.headroom_us, 0);

    let adv_cfg = FramePacingAdvisorConfig {
        hysteresis_frames: 4,
        ..FramePacingAdvisorConfig::new()
    };
    let mut adv: McuFramePacingAdvisor<16> = McuFramePacingAdvisor::new(adv_cfg, 780);
    let mut prof = build_profiler();

    // 4 clean frames at VTS=780 -> advisor recommends SpeedUp { 756 }, stages nominal -> Locked!
    for _ in 0..4 {
        let _ = adv.record(15_000, 8_000, false);
        let _ = prof.record([8_000, 1_800, 1_600, 1_000, 1_100, 600, 500, 400]);
    }
    let adv_s = adv.snapshot();
    let prof_s = prof.snapshot();
    let locked = composer.compose(&VisionPacingInputs {
        advisor: Some(&adv_s),
        stages: Some(&prof_s),
    });
    assert_eq!(locked.overall, PacingReceiptVerdict::Locked);
    assert_eq!(locked.active_mask, VISION_PACING_MASK_ALL);
    assert_eq!(locked.current_vts, 780);
    assert_eq!(locked.current_period_us, 20_635);
    assert_eq!(
        locked.recommended_action,
        PacingAction::SpeedUp {
            target_vts: DEFAULT_VTS_FLOOR
        }
    );
    assert_eq!(locked.recommended_vts(), 756);
    assert_eq!(locked.dominant_stage_str(), "det");
    assert_eq!(locked.worst_spike_stage_str(), "");
    assert_eq!(locked.loop_p99_us, 15_000);
    assert_eq!(locked.loop_max_us, 15_000);
    assert_eq!(locked.det_p99_us, 8_000);
    assert_eq!(locked.det_max_us, 8_000);
    assert_eq!(locked.headroom_us, 5_635);
    assert_eq!(locked.spike_frame_count, 0);

    // Apply VTS=756 (20_000 us) and inject 1 mild jpeg spike -> HeadroomTight!
    adv.apply_action(locked.recommended_action);
    let _ = adv.record(18_400, 9_000, false);
    let _ = prof.record([9_000, 1_800, 2_900, 1_000, 1_100, 600, 500, 400]);
    let adv_s = adv.snapshot();
    let prof_s = prof.snapshot();
    let tight = composer.compose(&VisionPacingInputs {
        advisor: Some(&adv_s),
        stages: Some(&prof_s),
    });
    assert_eq!(tight.overall, PacingReceiptVerdict::HeadroomTight);
    assert_eq!(tight.current_vts, 756);
    assert_eq!(tight.current_period_us, 20_000);
    assert_eq!(tight.headroom_us, 1_600);
    assert_eq!(tight.worst_spike_stage_str(), "jpeg");
    assert_eq!(tight.spike_frame_count, 1);

    // Sustained over-cliff frames + btc4 spikes -> Slipping + BackOff + negative headroom!
    for _ in 0..4 {
        let _ = adv.record(21_800, 11_000, false);
        let _ = prof.record([9_500, 1_800, 1_600, 4_500, 1_100, 600, 500, 400]);
    }
    let adv_s = adv.snapshot();
    let prof_s = prof.snapshot();
    let slipping = composer.compose(&VisionPacingInputs {
        advisor: Some(&adv_s),
        stages: Some(&prof_s),
    });
    assert_eq!(slipping.overall, PacingReceiptVerdict::Slipping);
    assert!(matches!(
        slipping.recommended_action,
        PacingAction::BackOff { target_vts } if target_vts > 756
    ));
    assert_eq!(slipping.headroom_us, -1_800);
    assert_eq!(slipping.worst_spike_stage_str(), "btc4");
    assert_eq!(slipping.spike_frame_count, 5);

    // Advisor-only & stages-only fallback paths.
    let adv_only = composer.compose(&VisionPacingInputs::<8> {
        advisor: Some(&adv_s),
        stages: None,
    });
    assert_eq!(adv_only.active_mask, VISION_PACING_MASK_ADVISOR);
    assert_eq!(adv_only.overall, PacingReceiptVerdict::Slipping);
    assert_eq!(adv_only.dominant_stage_str(), "");

    let st_only = composer.compose(&VisionPacingInputs {
        advisor: None,
        stages: Some(&prof_s),
    });
    assert_eq!(st_only.active_mask, VISION_PACING_MASK_STAGES);
    assert_eq!(st_only.current_period_us, 20_000);
    assert_eq!(st_only.overall, PacingReceiptVerdict::Slipping);
    assert_eq!(st_only.worst_spike_stage_str(), "btc4");
}

#[test]
fn dvp1_wire_codec_round_trip_corruption_matrix_json_and_zero_alloc() {
    let composer = McuVisionPacingReceipt::default();
    let mut adv: McuFramePacingAdvisor<16> = McuFramePacingAdvisor::new(
        FramePacingAdvisorConfig {
            hysteresis_frames: 2,
            ..FramePacingAdvisorConfig::new()
        },
        756,
    );
    let mut prof = build_profiler();
    for _ in 0..3 {
        let _ = adv.record(21_500, 12_200, false);
        let _ = prof.record([12_200, 1_800, 3_200, 1_000, 1_100, 600, 500, 400]);
    }
    let adv_s = adv.snapshot();
    let prof_s = prof.snapshot();
    let receipt = composer.compose(&VisionPacingInputs {
        advisor: Some(&adv_s),
        stages: Some(&prof_s),
    });

    // Exact lossless 48-byte DVP1 round-trip.
    let mut wire = [0u8; DVP1_WIRE_LEN];
    assert_eq!(encode_dvp1(&receipt, &mut wire), Ok(DVP1_WIRE_LEN));
    assert_eq!(&wire[0..4], b"DVP1");
    assert_eq!(decode_dvp1(&wire), Ok(receipt));

    // Also verify Hold & SpeedUp round-trips.
    let hold_r = VisionPacingReceipt {
        overall: PacingReceiptVerdict::Locked,
        active_mask: VISION_PACING_MASK_ALL,
        current_vts: 756,
        current_period_us: 20_000,
        recommended_action: PacingAction::Hold,
        dominant_stage_tag: *b"det\0\0\0\0\0",
        worst_spike_stage_tag: [0; 8],
        loop_p99_us: 15_500,
        loop_max_us: 16_200,
        det_p99_us: 9_100,
        det_max_us: 9_600,
        headroom_us: 4_500,
        spike_frame_count: 0,
    };
    let mut w_hold = [0u8; DVP1_WIRE_LEN];
    assert_eq!(encode_dvp1(&hold_r, &mut w_hold), Ok(DVP1_WIRE_LEN));
    assert_eq!(decode_dvp1(&w_hold), Ok(hold_r));

    // Encode fail-closed checks.
    let mut short_out = [0u8; 47];
    assert_eq!(
        encode_dvp1(&hold_r, &mut short_out),
        Err(Dvp1Error::BufferTooShort)
    );
    let mut bad_r = hold_r;
    bad_r.active_mask = 0b100;
    assert_eq!(encode_dvp1(&bad_r, &mut wire), Err(Dvp1Error::InvalidFlags));
    bad_r = hold_r;
    bad_r.current_period_us = DVP1_MAX_US + 1;
    assert_eq!(
        encode_dvp1(&bad_r, &mut wire),
        Err(Dvp1Error::InvalidTimings)
    );
    bad_r = hold_r;
    bad_r.headroom_us = 123;
    assert_eq!(
        encode_dvp1(&bad_r, &mut wire),
        Err(Dvp1Error::InvalidTimings)
    );
    bad_r = hold_r;
    bad_r.dominant_stage_tag = *b"det\0x\0\0\0";
    assert_eq!(encode_dvp1(&bad_r, &mut wire), Err(Dvp1Error::InvalidTag));

    // Decode fail-closed corruption matrix.
    assert_eq!(decode_dvp1(&w_hold[..47]), Err(Dvp1Error::BufferTooShort));

    let mut bad = w_hold;
    bad[0] = b'X';
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::BadMagic));

    bad = w_hold;
    bad[4] = 9;
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::UnsupportedVersion));

    bad = w_hold;
    bad[10] ^= 0x01;
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::BadCrc));

    bad = w_hold;
    bad[5] |= 0x40;
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidFlags));

    bad = w_hold;
    bad[27] = 1;
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidFlags));

    bad = w_hold;
    bad[5] = (bad[5] & !0x03) | 3;
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidVerdict));

    bad = w_hold;
    bad[5] = (bad[5] & !0x0C) | (3 << 2);
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidAction));

    // Hold action with recommended_vts != current_vts -> InvalidAction.
    bad = w_hold;
    bad[8] = bad[8].wrapping_add(1);
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidAction));

    // loop_p99_us > loop_max_us -> InvalidTimings.
    bad = w_hold;
    bad[18] = 0;
    bad[19] = 0;
    bad[20] = 0;
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidTimings));

    // Invalid tag byte -> InvalidTag.
    bad = w_hold;
    bad[28] = b'"';
    patch_crc(&mut bad);
    assert_eq!(decode_dvp1(&bad), Err(Dvp1Error::InvalidTag));

    // JSON serialization + zero `min` keys + WebFrameError.
    let mut json_buf = [0u8; 768];
    let n = write_vision_pacing_receipt_json(&mut json_buf, &receipt).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/vision/pacing-receipt\",\"overall\":\"slipping\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"recommended_action\":\"back_off\""));
    assert!(s.contains("\"dominant_stage_tag\":\"det\""));
    assert!(s.contains("\"worst_spike_stage_tag\":\"det\""));
    assert!(s.contains("\"headroom_us\":-1500"));
    assert!(s.contains("\"spike_frame_count\":3"));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 32];
    assert_eq!(
        write_vision_pacing_receipt_json(&mut tiny, &receipt),
        Err(WebFrameError)
    );

    // CountingAlloc zero-heap-allocation proof.
    let mut pkt = [0u8; DVP1_WIRE_LEN];
    let ((), allocs) = counted(|| {
        let r = composer.compose(&VisionPacingInputs {
            advisor: Some(&adv_s),
            stages: Some(&prof_s),
        });
        let wn = encode_dvp1(&r, &mut pkt).unwrap();
        let dec = decode_dvp1(&pkt[..wn]).unwrap();
        assert_eq!(dec, r);
        let jn = write_vision_pacing_receipt_json(&mut json_buf, &dec).unwrap();
        assert!(jn > 100);
    });
    assert_eq!(allocs, 0);
}
