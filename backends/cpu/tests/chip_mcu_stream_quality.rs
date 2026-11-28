//! Integration tests for `#![no_std]` zero-alloc [`McuStreamQualityGovernor`]: coupling
//! [`McuMaxLatencyGuard`]'s [`SlaAction`] + TX queue utilization + frame headroom into five
//! hysteresis-guarded [`StreamTier`] levels (`Full | Balanced | Light | Minimal | Paused`),
//! concrete [`StreamKnobs`] progression, anti-oscillation upgrade margins, non-latching recovery
//! from `Paused`, rolling `RollingLogLinearHist` stats (`AVG/P50/P90/P99/MAX` + `lifetime_max`),
//! `write_stream_quality_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DEFAULT_STREAM_TIER_KNOBS, LatencyGuardConfig, McuMaxLatencyGuard, McuStreamQualityGovernor,
    SlaAction, StreamQualityConfig, StreamQualitySample, StreamTier, write_stream_quality_json,
};

#[test]
fn latency_sla_tx_queue_and_headroom_hysteresis_tiers_and_recovery() {
    let mut cfg = StreamQualityConfig::new();
    cfg.downgrade_streak = 2;
    cfg.upgrade_clean_frames = 3;
    cfg.window_samples = 8;
    let mut gov: McuStreamQualityGovernor = McuStreamQualityGovernor::new(cfg);

    // Live McuMaxLatencyGuard feeding SlaAction directly into the stream governor.
    let mut lg_cfg = LatencyGuardConfig::new(16_667);
    lg_cfg.chronic_breach_streak = 2;
    let mut lat_guard: McuMaxLatencyGuard<2> = McuMaxLatencyGuard::new(lg_cfg);
    let _ = lat_guard.register_stage("det", 10_000);

    // 1. Healthy Full tier.
    let lg_ok = lat_guard.record_frame(11_000, &[6_000]);
    let d0 = gov.evaluate_frame(StreamQualitySample {
        sla_action: lg_ok.action,
        tx_queue_util_permille: 120,
        headroom_us: 5_667,
    });
    assert!(!d0.changed);
    assert_eq!(d0.tier, StreamTier::Full);
    assert_eq!(d0.knobs, DEFAULT_STREAM_TIER_KNOBS[0]);

    // 2. TX queue hits 500 permille (>= 450 -> Balanced): 1st frame holds, 2nd steps down!
    let d1 = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::None,
        tx_queue_util_permille: 500,
        headroom_us: 5_000,
    });
    assert!(!d1.changed);
    assert_eq!(d1.tier, StreamTier::Full);
    assert_eq!(d1.pressure_streak, 1);

    let d2 = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::None,
        tx_queue_util_permille: 520,
        headroom_us: 5_000,
    });
    assert!(d2.changed);
    assert_eq!(d2.tier, StreamTier::Balanced);
    assert_eq!(d2.knobs.preview_cadence_frames, 2);
    assert_eq!(d2.knobs.jpeg_quality, 72);

    // 3. Anti-oscillation deadband: TX queue = 400 permille (< 450 downgrade threshold,
    // but > 450 - 100 = 350 upgrade threshold) -> stays cleanly at Balanced, zero chatter!
    for _ in 0..5 {
        let hold = gov.evaluate_frame(StreamQualitySample {
            sla_action: SlaAction::None,
            tx_queue_util_permille: 400,
            headroom_us: 5_000,
        });
        assert!(!hold.changed);
        assert_eq!(hold.tier, StreamTier::Balanced);
        assert_eq!(hold.clean_streak, 0);
    }

    // 4. Tight headroom (2_000 us < 2_500 -> Light) over 2 frames -> Light (1/2x decimation).
    let _ = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::None,
        tx_queue_util_permille: 200,
        headroom_us: 2_000,
    });
    let light = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::None,
        tx_queue_util_permille: 200,
        headroom_us: 2_000,
    });
    assert!(light.changed);
    assert_eq!(light.tier, StreamTier::Light);
    assert_eq!(light.knobs.preview_cadence_frames, 4);
    assert_eq!(light.knobs.jpeg_decim_shift, 1);

    // 5. Emergency immediate downgrade on SlaAction::ShedAuxiliary -> Minimal on first frame!
    let minimal = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::ShedAuxiliary,
        tx_queue_util_permille: 200,
        headroom_us: 1_800,
    });
    assert!(minimal.changed);
    assert_eq!(minimal.tier, StreamTier::Minimal);
    assert_eq!(minimal.knobs.preview_cadence_frames, 8);
    assert_eq!(minimal.knobs.jpeg_decim_shift, 2);

    // 6. Emergency zero headroom -> Paused immediately!
    let paused = gov.evaluate_frame(StreamQualitySample {
        sla_action: SlaAction::StepDownMode,
        tx_queue_util_permille: 960,
        headroom_us: 0,
    });
    assert!(paused.changed);
    assert_eq!(paused.tier, StreamTier::Paused);
    assert_eq!(paused.knobs.preview_cadence_frames, 0);
    assert_eq!(paused.knobs.jpeg_quality, 0);
    assert_eq!(paused.knobs.relay_cadence_frames, 0);
    assert_eq!(paused.knobs.live_ws_cadence_frames, 0);

    // 7. Non-latching step-by-step recovery: Paused -> Minimal -> Light -> Balanced -> Full
    // (3 clean frames per tier = 12 frames total).
    let expected_tiers = [
        StreamTier::Minimal,
        StreamTier::Light,
        StreamTier::Balanced,
        StreamTier::Full,
    ];
    for expected in expected_tiers {
        for step in 0..3 {
            let d = gov.evaluate_frame(StreamQualitySample {
                sla_action: SlaAction::None,
                tx_queue_util_permille: 100,
                headroom_us: 6_000,
            });
            if step < 2 {
                assert!(!d.changed);
            } else {
                assert!(d.changed);
                assert_eq!(d.tier, expected);
            }
        }
    }

    let snap = gov.snapshot();
    assert_eq!(snap.tier, StreamTier::Full);
    assert_eq!(snap.downgrades, 4);
    assert_eq!(snap.upgrades, 4);
    assert_eq!(snap.tier_transitions, 8);
    assert_eq!(snap.paused_frames, 3); // Paused frame + 2 clean frames before stepping up to Minimal
    assert!(snap.windows_completed >= 2);
    assert_eq!(snap.tx_queue_util_permille.lifetime_max, 960);
    assert_eq!(snap.headroom_us.lifetime_max, 6_000);
}

#[test]
fn stream_quality_json_contract_force_tier_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut cfg = StreamQualityConfig::new();
        cfg.downgrade_streak = 1;
        cfg.window_samples = 4;
        let mut gov: McuStreamQualityGovernor = McuStreamQualityGovernor::new(cfg);

        for (q, h) in [(100u16, 6_000u32), (300, 5_000), (500, 3_500), (700, 2_000)] {
            let _ = gov.evaluate_frame(StreamQualitySample {
                sla_action: SlaAction::None,
                tx_queue_util_permille: q,
                headroom_us: h,
            });
        }

        let snap = gov.snapshot();
        assert_eq!(snap.tier, StreamTier::Light);
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.tx_queue_util_permille.samples, 4);
        assert_eq!(snap.headroom_us.samples, 4);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_stream_quality_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = gov.write_json(&mut buf).unwrap();

        let forced = gov.force_tier(StreamTier::Paused);
        assert!(forced.changed);
        assert_eq!(gov.tier(), StreamTier::Paused);
        gov.reset();
        assert_eq!(gov.tier(), StreamTier::Full);
        assert_eq!(gov.snapshot().frames_evaluated, 0);
        n
    });

    assert_eq!(
        allocs, 0,
        "McuStreamQualityGovernor must allocate zero heap"
    );

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"tier\":\"light\""));
    assert!(
        json.contains("\"preview_cadence_frames\":4,\"jpeg_quality\":60,\"jpeg_decim_shift\":1")
    );
    assert!(json.contains("\"relay_cadence_frames\":4,\"live_ws_cadence_frames\":4"));
    assert!(json.contains("\"tier_transitions\":2,\"downgrades\":2,\"upgrades\":0"));
    assert!(json.contains("\"tx_queue_util_permille\":{\"samples\":4"));
    assert!(json.contains("\"headroom_us\":{\"samples\":4"));
    assert!(
        !json.contains("\"min\":") && !json.contains("\"min_") && !json.contains("_min\":"),
        "JSON must strictly omit any min keys: {json}"
    );
}
