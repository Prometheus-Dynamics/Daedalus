//! Integration tests for `#![no_std]` zero-alloc borrowed 4-stage composer
//! [`McuMediaPipelineReceipt`]:
//! - Partial subsets (`active_stage_mask` bitmask `0x00`, `0x05`, `0x0F`),
//! - All-4 nominal (`overall == Nominal`, `active_stage_mask == 0x0F`, `media_score_permille == 1000`,
//!   `worst_stage_str() == "none"`),
//! - Degraded and Critical escalations across `vision_budget`, `camera_integrity`, `relay_link`,
//!   and `display_pipeline`, aggregating `worst_total_max_us`, `total_crc_errors`, and
//!   `total_underruns`,
//! - Zero-`core::fmt` `/v1/media/receipt` JSON contract (`write_media_pipeline_receipt_json`,
//!   `WebFrameError` on undersized buffer, strictly zero `min` keys), and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CameraFrameIntegrityConfig, CameraFrameIntegritySample, DisplayCommitSample,
    DisplayPipelineConfig, McuCameraFrameIntegrityMonitor, McuDisplayPipelineMonitor,
    McuMediaPipelineReceipt, McuRelayLinkMonitor, McuVisionPipelineBudget, MediaPipelineConfig,
    MediaPipelineInputs, MediaStage, MediaVerdict, RelayLinkConfig, RelaySinkTxSample,
    VisionPipelineBudgetConfig, VisionStageTimings, write_media_pipeline_receipt_json,
};

#[test]
fn media_pipeline_receipt_composes_all_four_monitors_and_partial_subsets() {
    let composer = McuMediaPipelineReceipt::default();

    // 1. Empty inputs -> Nominal, mask 0x00, score 1000, worst_stage "none".
    let empty = composer.compose(&MediaPipelineInputs::<4>::default());
    assert_eq!(empty.overall, MediaVerdict::Nominal);
    assert_eq!(empty.active_stage_mask, 0x00);
    assert_eq!(empty.nominal_count, 0);
    assert_eq!(empty.media_score_permille, 1_000);
    assert_eq!(empty.worst_stage_str(), "none");
    assert_eq!(empty.worst_total_max_us, 0);
    assert_eq!(empty.total_crc_errors, 0);
    assert_eq!(empty.total_underruns, 0);

    // Build all 4 live monitors cleanly in nominal state.
    let mut vcfg = VisionPipelineBudgetConfig::new(20_000);
    vcfg.window_samples = 4;
    let mut vision: McuVisionPipelineBudget = McuVisionPipelineBudget::new(vcfg);

    let mut ccfg = CameraFrameIntegrityConfig::new(20_000);
    ccfg.window_samples = 4;
    let mut cam: McuCameraFrameIntegrityMonitor = McuCameraFrameIntegrityMonitor::new(ccfg);

    let mut rcfg = RelayLinkConfig::new();
    rcfg.window_samples = 4;
    let mut relay: McuRelayLinkMonitor<4, 16> = McuRelayLinkMonitor::new(rcfg);
    relay.register_sink(0, b"link0").unwrap();

    let mut dcfg = DisplayPipelineConfig::new(16_667, 400_000);
    dcfg.window_samples = 4;
    let mut disp: McuDisplayPipelineMonitor = McuDisplayPipelineMonitor::new(dcfg);

    for i in 0u32..4 {
        let _ = vision.record_frame(VisionStageTimings {
            detect_us: 4_500,
            pose_us: 1_500,
            overlay_us: 600,
            encode_us: 2_000,
            comms_us: 400,
        });
        let _ = cam.record_clean(20_100);
        let _ = relay
            .record_tx(RelaySinkTxSample {
                sink_idx: 0,
                bytes_sent: 1_500,
                tx_latency_us: 1_100,
                acked: true,
                crc_err: false,
                dropped: false,
                now_ms: 1_000 + i * 20,
            })
            .unwrap();
        let _ = disp.record_smooth(900, 4_500, 100_000, 1_000 + i * 16);
    }

    let vs = vision.snapshot();
    let cs = cam.snapshot();
    let rs = relay.snapshot();
    let ds = disp.snapshot();

    // 2. Partial subset (vision + relay -> mask 0x05).
    let partial = composer.compose(&MediaPipelineInputs {
        vision_budget: Some(&vs),
        camera_integrity: None,
        relay_link: Some(&rs),
        display_pipeline: None,
    });
    assert_eq!(partial.active_stage_mask, 0x05);
    assert_eq!(partial.nominal_count, 2);
    assert_eq!(partial.overall, MediaVerdict::Nominal);
    assert_eq!(partial.worst_total_max_us, 9_000);

    // 3. All 4 nominal -> mask 0x0F, score 1000, nominal_count 4.
    let all_nom = composer.compose(&MediaPipelineInputs {
        vision_budget: Some(&vs),
        camera_integrity: Some(&cs),
        relay_link: Some(&rs),
        display_pipeline: Some(&ds),
    });
    assert_eq!(all_nom.active_stage_mask, 0x0F);
    assert_eq!(all_nom.overall, MediaVerdict::Nominal);
    assert_eq!(all_nom.nominal_count, 4);
    assert_eq!(all_nom.degraded_count, 0);
    assert_eq!(all_nom.critical_count, 0);
    assert_eq!(all_nom.media_score_permille, 1_000);
    assert_eq!(all_nom.worst_stage_str(), "none");
    assert_eq!(all_nom.worst_total_max_us, 9_000);

    // 4. Push display into Underrun (Critical) + camera into Degraded (DMA underrun + CRC err) +
    // relay into Lossy (CRC err).
    for i in 0u32..4 {
        let _ = cam.record_frame(CameraFrameIntegritySample {
            period_us: 20_400,
            sof_skip: false,
            frame_drop: false,
            crc_err: false,
            dma_underrun: i == 0,
            stale_frame: false,
        });
        let _ = relay
            .record_tx(RelaySinkTxSample {
                sink_idx: 0,
                bytes_sent: 1_500,
                tx_latency_us: 12_500,
                acked: true,
                crc_err: i == 0, // 250 permille -> Stalled (Critical)
                dropped: false,
                now_ms: 1_200 + i * 20,
            })
            .unwrap();
        let _ = disp.record_commit(DisplayCommitSample {
            vsync_wait_us: 2_000,
            redraw_us: 14_200,
            dirty_pixels: 200_000,
            committed: true,
            underrun: i == 1, // 1 underrun -> Underrun (Critical)
            vsync_timeout: false,
            skipped: false,
            now_ms: 1_200 + i * 16,
        });
    }
    let cs2 = cam.snapshot();
    let rs2 = relay.snapshot();
    let ds2 = disp.snapshot();
    let faulted = composer.compose(&MediaPipelineInputs {
        vision_budget: Some(&vs),
        camera_integrity: Some(&cs2),
        relay_link: Some(&rs2),
        display_pipeline: Some(&ds2),
    });
    assert_eq!(faulted.overall, MediaVerdict::Critical);
    assert_eq!(faulted.active_stage_mask, 0x0F);
    assert_eq!(faulted.nominal_count, 1);
    assert_eq!(faulted.degraded_count, 1);
    assert_eq!(faulted.critical_count, 2);
    // 1000 - 150 - 2*400 = 50
    assert_eq!(faulted.media_score_permille, 50);
    assert_eq!(faulted.worst_stage_str(), "relay");
    assert_eq!(
        faulted.stage(MediaStage::CameraIntegrity).verdict,
        MediaVerdict::Degraded
    );
    assert_eq!(
        faulted.stage(MediaStage::RelayLink).verdict,
        MediaVerdict::Critical
    );
    assert_eq!(
        faulted.stage(MediaStage::DisplayPipeline).verdict,
        MediaVerdict::Critical
    );
    assert_eq!(faulted.worst_total_max_us, 14_200);
    assert_eq!(faulted.total_crc_errors, 1);
    assert_eq!(faulted.total_underruns, 2); // 1 camera DMA underrun + 1 display underrun
}

#[test]
fn media_pipeline_receipt_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut vcfg = VisionPipelineBudgetConfig::new(20_000);
        vcfg.window_samples = 2;
        let mut vision: McuVisionPipelineBudget = McuVisionPipelineBudget::new(vcfg);
        for _ in 0..2 {
            let _ = vision.record_frame(VisionStageTimings {
                detect_us: 11_000,
                pose_us: 3_000,
                overlay_us: 1_000,
                encode_us: 2_500,
                comms_us: 500,
            });
        }
        let vs = vision.snapshot();
        let composer = McuMediaPipelineReceipt::new(MediaPipelineConfig::new());
        let inputs = MediaPipelineInputs::<4> {
            vision_budget: Some(&vs),
            camera_integrity: None,
            relay_link: None,
            display_pipeline: None,
        };
        let receipt = composer.compose(&inputs);
        assert_eq!(receipt.overall, MediaVerdict::Degraded);
        assert_eq!(receipt.worst_stage_str(), "vision");

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_media_pipeline_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        composer.write_json(&inputs, &mut buf).unwrap()
    });

    assert_eq!(allocs, 0, "steady-state compose + JSON must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"degraded\""));
    assert!(json.contains("\"worst_stage\":\"vision\""));
    assert!(json.contains("\"active_stage_mask\":1"));
    assert!(json.contains("\"degraded_count\":1"));
    assert!(json.contains("\"media_score_permille\":850"));
    assert!(json.contains("\"worst_total_max_us\":18000"));
    assert!(json.contains("\"total_crc_errors\":0"));
    assert!(json.contains("\"total_underruns\":0"));
    assert!(json.contains("\"stages\":{\"vision\":{\"present\":true"));
    assert!(json.contains(",\"camera\":{\"present\":false"));
    assert!(json.contains(",\"relay\":{\"present\":false"));
    assert!(json.contains(",\"display\":{\"present\":false"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
