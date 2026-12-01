//! Integration tests for `#![no_std]` zero-alloc [`McuVisionPipelineEndToEndReceipt`] + lossless
//! 48-byte `"DVE1"` Castagnoli CRC-32C binary wire codec:
//! - Live borrowed 3-stage composition (`McuMipiCsiPhyMonitor` + `McuVisionPacingReceipt` +
//!   `McuDisplaySubsystemReceipt`) across `Locked / Tight / Faulted` and partial subsets,
//! - Lossless 48-byte `"DVE1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidMask`,
//!   `InvalidVerdict`, `InvalidCounts`, `InvalidScore`, `InvalidTag`),
//! - Zero-`core::fmt` `/v1/vision/end-to-end` JSON (`write_vision_end_to_end_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DVE1_WIRE_LEN, DisplayCommitSample, DisplayPipelineConfig, DisplaySubsystemInputs,
    DsiDisplayPhyConfig, Dve1Error, EndToEndVisionVerdict, FramePacingAdvisorConfig,
    McuDisplayPipelineMonitor, McuDisplaySubsystemReceipt, McuDsiDisplayPhyMonitor,
    McuFramePacingAdvisor, McuMipiCsiPhyMonitor, McuSpiLcdDmaMonitor, McuStageBudgetProfiler,
    McuVisionPacingReceipt, McuVisionPipelineEndToEndReceipt, MipiCsiPhyConfig,
    PacingReceiptVerdict, SpiLcdDmaConfig, StageBudgetProfilerConfig, VISION_E2E_MASK_ALL,
    VISION_E2E_MASK_CSI_PHY, VISION_E2E_MASK_DISPLAY, VISION_E2E_MASK_PACING,
    VISION_E2E_TAG_CSI_PHY, VISION_E2E_TAG_DISPLAY, VISION_E2E_TAG_NONE, VISION_E2E_TAG_PACING,
    VisionEndToEndConfig, VisionPacingInputs, VisionPacingReceipt, VisionPipelineEndToEndInputs,
    VisionPipelineEndToEndReceipt, crc32c, decode_dve1, encode_dve1,
    write_vision_end_to_end_receipt_json,
};

fn patch_crc(wire: &mut [u8; DVE1_WIRE_LEN]) {
    let crc = crc32c(&wire[..44]).to_le_bytes();
    wire[44] = crc[0];
    wire[45] = crc[1];
    wire[46] = crc[2];
    wire[47] = crc[3];
}

fn build_clean_pacing() -> VisionPacingReceipt {
    let adv_cfg = FramePacingAdvisorConfig {
        hysteresis_frames: 4,
        ..FramePacingAdvisorConfig::new()
    };
    let mut adv: McuFramePacingAdvisor<8> = McuFramePacingAdvisor::new(adv_cfg, 780);
    let mut prof: McuStageBudgetProfiler<4, 8> =
        McuStageBudgetProfiler::new(StageBudgetProfilerConfig {
            frame_budget_us: 20_000,
            critical_overrun_permille: 1_250,
            critical_spike_count: 4,
        });
    let _ = prof.register_stage(b"det", 10_000);
    let _ = prof.register_stage(b"img", 4_000);
    let _ = prof.register_stage(b"enc", 3_000);
    let _ = prof.register_stage(b"out", 3_000);
    for _ in 0..4 {
        let _ = adv.record(15_000, 8_000, false);
        let _ = prof.record([8_000, 2_500, 2_000, 1_500]);
    }
    let a = adv.snapshot();
    let p = prof.snapshot();
    McuVisionPacingReceipt::default().compose(&VisionPacingInputs {
        advisor: Some(&a),
        stages: Some(&p),
    })
}

fn build_display_receipt(underrun: bool) -> daedalus_cpu::chip::DisplaySubsystemReceipt {
    let pcfg = DisplayPipelineConfig {
        window_samples: 4,
        ..DisplayPipelineConfig::default()
    };
    let mut pipe: McuDisplayPipelineMonitor = McuDisplayPipelineMonitor::new(pcfg);
    for i in 0..4u32 {
        let _ = pipe.record_commit(DisplayCommitSample::smooth(
            2_000,
            6_000,
            100_000,
            100 + i * 16,
        ));
    }
    let mut dsi: McuDsiDisplayPhyMonitor<8> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    if underrun {
        let _ = dsi.record(18_500, 2, 1, 80_000);
    } else {
        for _ in 0..4 {
            let _ = dsi.record(6_500, 0, 0, 80_000);
        }
    }
    let mut spi: McuSpiLcdDmaMonitor<8> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    for _ in 0..4 {
        let _ = spi.record(11_500, 500, 110_080, 80);
    }
    let ps = pipe.snapshot();
    let ds = dsi.snapshot();
    let ss = spi.snapshot();
    McuDisplaySubsystemReceipt::default().compose(&DisplaySubsystemInputs {
        pipeline: Some(&ps),
        dsi_phy: Some(&ds),
        spi_dma: Some(&ss),
    })
}

#[test]
fn compose_three_vision_stages_across_locked_tight_faulted_and_subsets() {
    let composer = McuVisionPipelineEndToEndReceipt::default();

    // Empty inputs -> Locked / "none" / score 1000.
    let empty = composer.compose(&VisionPipelineEndToEndInputs::default());
    assert_eq!(empty.overall, EndToEndVisionVerdict::Locked);
    assert_eq!(empty.active_stage_mask, 0);
    assert_eq!(empty.end_to_end_score_permille, 1_000);
    assert_eq!(empty.worst_stage_str(), "none");
    assert_eq!(empty.measured_fps_x10, 0);

    // All 3 live stages healthy.
    let mut csi: McuMipiCsiPhyMonitor<8> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    for _ in 0..4 {
        let _ = csi.record(20_000, 0, 0, 0, 400);
    }
    let csi_ok = csi.snapshot();
    let pacing_ok = build_clean_pacing();
    let disp_ok = build_display_receipt(false);

    let locked = composer.compose(&VisionPipelineEndToEndInputs {
        csi_phy: Some(&csi_ok),
        pacing: Some(&pacing_ok),
        display: Some(&disp_ok),
    });
    assert_eq!(locked.overall, EndToEndVisionVerdict::Locked);
    assert_eq!(locked.active_stage_mask, VISION_E2E_MASK_ALL);
    assert_eq!(locked.locked_count, 3);
    assert_eq!(locked.tight_count, 0);
    assert_eq!(locked.faulted_count, 0);
    assert_eq!(locked.end_to_end_score_permille, 1_000);
    assert_eq!(locked.worst_stage_tag, VISION_E2E_TAG_NONE);
    assert_eq!(locked.measured_fps_x10, 500);
    assert_eq!(locked.loop_max_us, 15_000);
    assert_eq!(locked.det_max_us, 8_000);
    assert_eq!(locked.total_link_errors, 0);
    assert_eq!(locked.total_display_faults, 0);

    // Tight via CSI ECC corrections -> Tight / "csi_phy" / 800.
    let mut csi_ecc: McuMipiCsiPhyMonitor<8> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    let _ = csi_ecc.record(20_000, 6, 0, 0, 400);
    let csi_tight = csi_ecc.snapshot();
    let tight = composer.compose(&VisionPipelineEndToEndInputs {
        csi_phy: Some(&csi_tight),
        pacing: Some(&pacing_ok),
        display: Some(&disp_ok),
    });
    assert_eq!(tight.overall, EndToEndVisionVerdict::Tight);
    assert_eq!(tight.locked_count, 2);
    assert_eq!(tight.tight_count, 1);
    assert_eq!(tight.faulted_count, 0);
    assert_eq!(tight.end_to_end_score_permille, 800);
    assert_eq!(tight.worst_stage_tag, VISION_E2E_TAG_CSI_PHY);
    assert_eq!(tight.total_link_errors, 6);

    // Faulted via display underrun + CSI tight -> Faulted / "display" / 350.
    let disp_bad = build_display_receipt(true);
    let faulted = composer.compose(&VisionPipelineEndToEndInputs {
        csi_phy: Some(&csi_tight),
        pacing: Some(&pacing_ok),
        display: Some(&disp_bad),
    });
    assert_eq!(faulted.overall, EndToEndVisionVerdict::Faulted);
    assert_eq!(faulted.locked_count, 1);
    assert_eq!(faulted.tight_count, 1);
    assert_eq!(faulted.faulted_count, 1);
    assert_eq!(faulted.end_to_end_score_permille, 350);
    assert_eq!(faulted.worst_stage_tag, VISION_E2E_TAG_DISPLAY);
    assert_eq!(faulted.total_display_faults, 3);

    // Faulted pacing dominates when its weight exceeds display faulted weight, or check pacing alone.
    let pacing_slip = VisionPacingReceipt {
        overall: PacingReceiptVerdict::Slipping,
        loop_max_us: 35_000,
        det_max_us: 22_000,
        current_period_us: 20_635,
        spike_frame_count: 8,
        ..pacing_ok
    };
    let pacing_only = composer.compose(&VisionPipelineEndToEndInputs {
        csi_phy: None,
        pacing: Some(&pacing_slip),
        display: None,
    });
    assert_eq!(pacing_only.overall, EndToEndVisionVerdict::Faulted);
    assert_eq!(pacing_only.active_stage_mask, VISION_E2E_MASK_PACING);
    assert_eq!(pacing_only.faulted_count, 1);
    assert_eq!(pacing_only.end_to_end_score_permille, 550);
    assert_eq!(pacing_only.worst_stage_tag, VISION_E2E_TAG_PACING);
    assert_eq!(pacing_only.measured_fps_x10, 485);
    assert_eq!(pacing_only.loop_max_us, 35_000);
    assert_eq!(pacing_only.det_max_us, 22_000);

    // Partial subset: CSI + display with custom penalties.
    let custom = McuVisionPipelineEndToEndReceipt::new(VisionEndToEndConfig {
        tight_penalty_permille: 150,
        faulted_penalty_permille: 400,
    });
    assert_eq!(custom.config().tight_penalty_permille, 150);
    let subset = custom.compose(&VisionPipelineEndToEndInputs {
        csi_phy: Some(&csi_tight),
        pacing: None,
        display: Some(&disp_bad),
    });
    assert_eq!(
        subset.active_stage_mask,
        VISION_E2E_MASK_CSI_PHY | VISION_E2E_MASK_DISPLAY
    );
    assert_eq!(subset.tight_count, 1);
    assert_eq!(subset.faulted_count, 1);
    assert_eq!(subset.end_to_end_score_permille, 450);
    assert_eq!(subset.worst_stage_str(), "display");
}

#[test]
fn dve1_lossless_roundtrip_corruption_matrix_json_and_zero_alloc() {
    let cases = [
        VisionPipelineEndToEndReceipt {
            overall: EndToEndVisionVerdict::Locked,
            active_stage_mask: VISION_E2E_MASK_ALL,
            locked_count: 3,
            tight_count: 0,
            faulted_count: 0,
            end_to_end_score_permille: 1_000,
            worst_stage_tag: VISION_E2E_TAG_NONE,
            measured_fps_x10: 500,
            loop_max_us: 15_100,
            det_max_us: 8_200,
            total_link_errors: 0,
            total_display_faults: 0,
        },
        VisionPipelineEndToEndReceipt {
            overall: EndToEndVisionVerdict::Tight,
            active_stage_mask: VISION_E2E_MASK_ALL,
            locked_count: 2,
            tight_count: 1,
            faulted_count: 0,
            end_to_end_score_permille: 800,
            worst_stage_tag: VISION_E2E_TAG_CSI_PHY,
            measured_fps_x10: 498,
            loop_max_us: 17_400,
            det_max_us: 9_600,
            total_link_errors: 7,
            total_display_faults: 0,
        },
        VisionPipelineEndToEndReceipt {
            overall: EndToEndVisionVerdict::Faulted,
            active_stage_mask: VISION_E2E_MASK_PACING | VISION_E2E_MASK_DISPLAY,
            locked_count: 0,
            tight_count: 1,
            faulted_count: 1,
            end_to_end_score_permille: 350,
            worst_stage_tag: VISION_E2E_TAG_PACING,
            measured_fps_x10: 423,
            loop_max_us: 41_250,
            det_max_us: 24_800,
            total_link_errors: 0,
            total_display_faults: 2,
        },
        VisionPipelineEndToEndReceipt {
            overall: EndToEndVisionVerdict::Faulted,
            active_stage_mask: VISION_E2E_MASK_DISPLAY,
            locked_count: 0,
            tight_count: 0,
            faulted_count: 1,
            end_to_end_score_permille: 550,
            worst_stage_tag: VISION_E2E_TAG_DISPLAY,
            measured_fps_x10: 0,
            loop_max_us: 0,
            det_max_us: 0,
            total_link_errors: 0,
            total_display_faults: 19,
        },
    ];

    let mut wire = [0u8; DVE1_WIRE_LEN];
    for r in cases {
        assert_eq!(encode_dve1(&r, &mut wire), Ok(DVE1_WIRE_LEN));
        assert_eq!(decode_dve1(&wire), Ok(r));
    }

    // Short buffers.
    let valid = cases[2];
    let mut short = [0u8; DVE1_WIRE_LEN - 1];
    assert_eq!(
        encode_dve1(&valid, &mut short),
        Err(Dve1Error::BufferTooShort)
    );
    assert_eq!(decode_dve1(&short), Err(Dve1Error::BufferTooShort));

    // Encode-side fail-closed checks.
    assert_eq!(
        encode_dve1(
            &VisionPipelineEndToEndReceipt {
                active_stage_mask: 0x08,
                ..valid
            },
            &mut wire
        ),
        Err(Dve1Error::InvalidMask)
    );
    assert_eq!(
        encode_dve1(
            &VisionPipelineEndToEndReceipt {
                locked_count: 2,
                ..valid
            },
            &mut wire
        ),
        Err(Dve1Error::InvalidCounts)
    );
    assert_eq!(
        encode_dve1(
            &VisionPipelineEndToEndReceipt {
                end_to_end_score_permille: 1_001,
                ..valid
            },
            &mut wire
        ),
        Err(Dve1Error::InvalidScore)
    );
    assert_eq!(
        encode_dve1(
            &VisionPipelineEndToEndReceipt {
                worst_stage_tag: *b"bogus\0\0\0",
                ..valid
            },
            &mut wire
        ),
        Err(Dve1Error::InvalidTag)
    );

    // Decode-side corruption matrix.
    assert_eq!(encode_dve1(&valid, &mut wire), Ok(DVE1_WIRE_LEN));

    let mut bad = wire;
    bad[0] = b'X';
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::BadMagic));

    bad = wire;
    bad[4] = 2;
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::UnsupportedVersion));

    bad = wire;
    bad[20] ^= 0x01;
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::BadCrc));

    // Reserved flag bits / count bits / reserved tail bytes.
    for &(idx, bit) in &[
        (5usize, 0x20u8),
        (6, 0x40),
        (7, 0x01),
        (36, 0x01),
        (43, 0x80),
    ] {
        bad = wire;
        bad[idx] |= bit;
        patch_crc(&mut bad);
        assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidMask));
    }

    // Invalid verdict discriminant (3).
    bad = wire;
    bad[5] = (bad[5] & !0x03) | 0x03;
    patch_crc(&mut bad);
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidVerdict));

    // Inconsistent counts.
    bad = wire;
    bad[6] = 0x03;
    patch_crc(&mut bad);
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidCounts));

    // Score > 1000.
    bad = wire;
    let s = 1_001u16.to_le_bytes();
    bad[8] = s[0];
    bad[9] = s[1];
    patch_crc(&mut bad);
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidScore));

    // Invalid tag (unrecognized & dirty NUL pad).
    bad = wire;
    bad[28] = b'x';
    patch_crc(&mut bad);
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidTag));

    bad = wire;
    bad[35] = b'!';
    patch_crc(&mut bad);
    assert_eq!(decode_dve1(&bad), Err(Dve1Error::InvalidTag));

    // JSON serialization + strictly zero `min` keys + BufferTooSmall.
    let mut jbuf = [0u8; 512];
    let n = write_vision_end_to_end_receipt_json(&mut jbuf, &valid).unwrap();
    let json = core::str::from_utf8(&jbuf[..n]).unwrap();
    assert!(json.starts_with("{\"endpoint\":\"/v1/vision/end-to-end\",\"overall\":\"faulted\","));
    assert!(json.contains("\"active_stage_mask\":6"));
    assert!(json.contains("\"locked_count\":0,\"tight_count\":1,\"faulted_count\":1"));
    assert!(json.contains("\"end_to_end_score_permille\":350"));
    assert!(json.contains("\"worst_stage_tag\":\"pacing\""));
    assert!(json.contains("\"measured_fps_x10\":423"));
    assert!(json.contains("\"loop_max_us\":41250"));
    assert!(json.contains("\"det_max_us\":24800"));
    assert!(json.contains("\"total_link_errors\":0"));
    assert!(json.contains("\"total_display_faults\":2}"));
    assert!(!json.contains("min"));
    assert_eq!(
        write_vision_end_to_end_receipt_json(&mut jbuf[..32], &valid),
        Err(WebFrameError)
    );

    // Zero-heap proof under CountingAlloc.
    let mut csi: McuMipiCsiPhyMonitor<8> = McuMipiCsiPhyMonitor::new(MipiCsiPhyConfig::new());
    let _ = csi.record(20_000, 0, 0, 0, 400);
    let csi_s = csi.snapshot();
    let pac = build_clean_pacing();
    let disp = build_display_receipt(false);
    let composer = McuVisionPipelineEndToEndReceipt::default();

    let ((), allocs) = counted(|| {
        let r = composer.compose(&VisionPipelineEndToEndInputs {
            csi_phy: Some(&csi_s),
            pacing: Some(&pac),
            display: Some(&disp),
        });
        let mut w = [0u8; DVE1_WIRE_LEN];
        let _ = encode_dve1(&r, &mut w).unwrap();
        let d = decode_dve1(&w).unwrap();
        assert_eq!(d, r);
        let mut out = [0u8; 512];
        let _ = write_vision_end_to_end_receipt_json(&mut out, &d).unwrap();
    });
    assert_eq!(allocs, 0);
}
