//! Integration tests for `#![no_std]` zero-alloc [`McuSensorCalibSession`]: `8x6` grid mask
//! (48-bit `u64`), scale & tilt diversity bitmasks, dwell stability, cooldown spacing, novelty
//! filtering, all rejection reasons, `ReadyToSolve`, and zero-`core::fmt` / zero-`div64` JSON
//! export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CALIB_SCALE_ALL, CALIB_TILT_ALL, CalibCaptureDecision, CalibObservation, CalibRejectReason,
    CalibSessionConfig, McuSensorCalibSession, write_calib_session_json,
};

fn obs(cx: u16, cy: u16, span: u16, pitch: i16, yaw: i16, now_ms: u32) -> CalibObservation {
    CalibObservation {
        tag_count: 6,
        center_x_permille: cx,
        center_y_permille: cy,
        board_span_permille: span,
        pitch_cdeg: pitch,
        yaw_cdeg: yaw,
        jitter_mpx: 120,
        sharpness_x100: 900,
        exposure_ok: true,
        now_ms,
    }
}

#[test]
fn calib_session_dwell_cooldown_novelty_8x6_grid_diversity_ready_and_zero_alloc() {
    let cfg = CalibSessionConfig {
        required_shots: 6,
        required_cells: 6,
        required_dwell_frames: 3,
        cooldown_ms: 500,
        ..CalibSessionConfig::new()
    };
    let mut sess = McuSensorCalibSession::new(cfg);
    let mut json_buf = [0u8; 1024];

    let (json_len, allocs) = counted(|| {
        // No tags visible -> Waiting.
        assert_eq!(
            sess.record_observation(CalibObservation::default()),
            CalibCaptureDecision::Waiting
        );

        // Shot 1 (cell 0, far, pitch_pos): requires 3 steady dwell frames.
        let s1 = obs(50, 50, 220, 1_500, 0, 1_000);
        assert_eq!(
            sess.record_observation(s1),
            CalibCaptureDecision::HoldSteady { dwell_progress: 1 }
        );
        assert_eq!(
            sess.record_observation(s1),
            CalibCaptureDecision::HoldSteady { dwell_progress: 2 }
        );
        assert!(matches!(
            sess.record_observation(s1),
            CalibCaptureDecision::CaptureAccepted {
                shot_index: 1,
                cell: 0,
                ..
            }
        ));

        // Cooldown active (< 500 ms) -> Rejected(CooldownActive).
        assert_eq!(
            sess.record_observation(obs(500, 500, 400, 0, 0, 1_200)),
            CalibCaptureDecision::Rejected(CalibRejectReason::CooldownActive)
        );

        // Same cell/scale/tilt after cooldown -> Rejected(RedundantView).
        assert_eq!(
            sess.record_observation(obs(55, 55, 225, 1_500, 0, 1_800)),
            CalibCaptureDecision::Rejected(CalibRejectReason::RedundantView)
        );

        // 5 more diverse shots spanning distinct cells (up to cell 47!), all scales & all tilts.
        let shots = [
            obs(200, 100, 400, -1_500, 0, 2_500), // mid, pitch_neg
            obs(500, 250, 620, 0, 1_500, 3_500),  // near, yaw_pos
            obs(750, 400, 420, 0, -1_500, 4_500), // mid, yaw_neg
            obs(300, 750, 240, 1_400, 1_400, 5_500),
            obs(950, 950, 640, -1_400, -1_400, 6_500), // bottom-right cell 47 (bit 47 in u64!)
        ];
        let mut last = CalibCaptureDecision::Waiting;
        for s in shots {
            for _ in 0..3 {
                last = sess.record_observation(s);
            }
        }
        assert_eq!(
            last,
            CalibCaptureDecision::CaptureAccepted {
                shot_index: 6,
                cell: 47,
                progress_permille: 1_000,
            }
        );
        assert!(sess.is_ready_to_solve());

        // Subsequent observations report ReadyToSolve immediately.
        assert_eq!(
            sess.record_observation(obs(500, 500, 400, 0, 0, 7_500)),
            CalibCaptureDecision::ReadyToSolve
        );

        write_calib_session_json(&sess, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state calibration session guidance and JSON export must not allocate"
    );

    let snap = sess.snapshot();
    assert!(snap.ready_to_solve);
    assert_eq!(snap.shots_accepted, 6);
    assert_eq!(snap.shots_rejected, 2);
    assert_eq!(snap.cells_covered, 6);
    assert_eq!(snap.scale_mask, CALIB_SCALE_ALL);
    assert_eq!(snap.tilt_mask, CALIB_TILT_ALL);
    assert_eq!(snap.progress_permille, 1_000);
    assert_ne!(snap.grid_mask & (1u64 << 0), 0);
    assert_ne!(snap.grid_mask & (1u64 << 47), 0);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"ready_to_solve\":true,\"last_decision\":\"ready_to_solve\","));
    assert!(json.contains("\"shots_accepted\":6,\"required_shots\":6,\"shots_rejected\":2,"));
    assert!(json.contains("\"cells_covered\":6,\"required_cells\":6,"));
    assert!(json.contains(
        "\"scale_mask\":7,\"required_scale_mask\":7,\"tilt_mask\":15,\"required_tilt_mask\":15,"
    ));
    assert!(json.contains("\"progress_permille\":1000,\"last_cell\":47}"));
    // Verify 48-bit u64 decimal grid_mask serialized accurately with zero div64.
    let expected_mask = format!("\"grid_mask\":{},", snap.grid_mask);
    assert!(json.contains(&expected_mask));
    assert!(
        !json.contains("min"),
        "calibration session JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn calib_session_quality_rejections_tiny_buf_and_reset() {
    let mut sess = McuSensorCalibSession::new(CalibSessionConfig::new());

    // Build 1 dwell frame, then verify each quality rejection resets dwell to 0.
    let good = obs(500, 500, 400, 0, 0, 1_000);
    assert_eq!(
        sess.record_observation(good),
        CalibCaptureDecision::HoldSteady { dwell_progress: 1 }
    );

    let mut bad_tags = good;
    bad_tags.tag_count = 2;
    assert_eq!(
        sess.record_observation(bad_tags),
        CalibCaptureDecision::Rejected(CalibRejectReason::TooFewTags)
    );
    assert_eq!(sess.snapshot().dwell_progress, 0);

    let mut bad_exp = good;
    bad_exp.exposure_ok = false;
    assert_eq!(
        sess.record_observation(bad_exp),
        CalibCaptureDecision::Rejected(CalibRejectReason::BadExposure)
    );

    let mut blurry = good;
    blurry.sharpness_x100 = 150;
    assert_eq!(
        sess.record_observation(blurry),
        CalibCaptureDecision::Rejected(CalibRejectReason::Blurry)
    );

    let mut jittery = good;
    jittery.jitter_mpx = 800;
    assert_eq!(
        sess.record_observation(jittery),
        CalibCaptureDecision::Rejected(CalibRejectReason::TooMuchJitter)
    );
    assert_eq!(sess.shots_rejected(), 4);

    // Tiny JSON buffer returns Err(WebFrameError).
    let mut tiny = [0u8; 32];
    assert_eq!(sess.write_calib_session_json(&mut tiny), Err(WebFrameError));

    // Reset clears everything while preserving config.
    let cfg = sess.config();
    sess.reset();
    assert_eq!(sess.shots_accepted(), 0);
    assert_eq!(sess.shots_rejected(), 0);
    assert_eq!(sess.grid_mask(), 0);
    assert!(!sess.is_ready_to_solve());
    assert_eq!(sess.config(), cfg);
}
