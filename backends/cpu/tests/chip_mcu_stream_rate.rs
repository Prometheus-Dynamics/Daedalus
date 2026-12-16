//! Integration tests for `#![no_std]` zero-alloc [`McuStreamRateController`]: AIMD fast
//! multiplicative backoff on TX drops / queue surge / zero frame slack, bounded non-stalling
//! cadence ceilings, `Mild` hold deadband, hysteresis-gated slow additive recovery, and
//! zero-`core::fmt` JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CongestionState, DEFAULT_CEILING_JPEG_QUALITY, DEFAULT_CEILING_PREVIEW_PERIOD_MS,
    DEFAULT_CEILING_TELEMETRY_PERIOD_MS, DEFAULT_FLOOR_JPEG_QUALITY,
    DEFAULT_FLOOR_PREVIEW_PERIOD_MS, DEFAULT_FLOOR_TELEMETRY_PERIOD_MS, McuStreamRateController,
    StreamRateConfig, write_stream_rate_json,
};

#[test]
fn stream_rate_aimd_fast_backoff_mild_hold_slow_recovery_and_is_zero_alloc() {
    let mut ctrl = McuStreamRateController::<16>::new(StreamRateConfig::new());
    let mut json_buf = [0u8; 1536];

    let ((p_shed1, p_floor, p_mild, p_rec, json_len), allocs) = counted(|| {
        // Initial state: max quality, fastest preview/telemetry cadence.
        assert_eq!(ctrl.plan().jpeg_quality, DEFAULT_CEILING_JPEG_QUALITY);
        assert_eq!(
            ctrl.plan().preview_period_ms,
            DEFAULT_FLOOR_PREVIEW_PERIOD_MS
        );
        assert_eq!(
            ctrl.plan().telemetry_period_ms,
            DEFAULT_FLOOR_TELEMETRY_PERIOD_MS
        );

        // 2 Clear baseline frames stay at ceiling quality / fastest cadence.
        for _ in 0..2 {
            let p = ctrl.record_sample(150, 24_000, 4_000, 0, 8_000);
            assert_eq!(p.congestion_state, CongestionState::Clear);
            assert_eq!(p.jpeg_quality, 85);
        }

        // Queue surge + TX drops -> Shedding with fast multiplicative backoff.
        let p_shed1 = ctrl.record_sample(920, 28_000, 12_000, 2, 6_000);
        assert_eq!(p_shed1.congestion_state, CongestionState::Shedding);
        assert_eq!(p_shed1.jpeg_quality, 73);
        assert_eq!(p_shed1.preview_period_ms, 100);
        assert_eq!(p_shed1.telemetry_period_ms, 49);

        // 6 more Shedding ticks (zero frame slack) clamp cleanly to bounded non-stalling floor.
        let mut p_floor = p_shed1;
        for _ in 0..6 {
            p_floor = ctrl.record_sample(950, 22_000, 15_000, 0, 0);
        }
        assert_eq!(p_floor.congestion_state, CongestionState::Shedding);
        assert_eq!(p_floor.jpeg_quality, DEFAULT_FLOOR_JPEG_QUALITY);
        assert_eq!(p_floor.preview_period_ms, DEFAULT_CEILING_PREVIEW_PERIOD_MS);
        assert_eq!(
            p_floor.telemetry_period_ms,
            DEFAULT_CEILING_TELEMETRY_PERIOD_MS
        );

        // Mild congestion holds quality & cadence steady without upward ramp.
        let p_mild = ctrl.record_sample(450, 14_000, 25_000, 0, 5_000);
        assert_eq!(p_mild.congestion_state, CongestionState::Mild);
        assert_eq!(p_mild.jpeg_quality, DEFAULT_FLOOR_JPEG_QUALITY);
        assert_eq!(p_mild.preview_period_ms, DEFAULT_CEILING_PREVIEW_PERIOD_MS);
        assert_eq!(ctrl.clean_streak(), 0);

        // 5 Clear samples build streak without recovering yet; 6th applies 1 slow additive step.
        for _ in 0..5 {
            let hold = ctrl.record_sample(120, 12_000, 3_000, 0, 10_000);
            assert_eq!(hold.congestion_state, CongestionState::Clear);
            assert_eq!(hold.jpeg_quality, 30);
        }
        assert_eq!(ctrl.recovery_steps(), 0);
        let p_rec = ctrl.record_sample(120, 12_000, 3_000, 0, 10_000);
        assert_eq!(p_rec.congestion_state, CongestionState::Clear);
        assert_eq!(p_rec.jpeg_quality, 32);
        assert_eq!(p_rec.preview_period_ms, 485);
        assert_eq!(p_rec.telemetry_period_ms, 240);

        let len = write_stream_rate_json(&ctrl, &mut json_buf).expect("json fits");
        (p_shed1, p_floor, p_mild, p_rec, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state stream rate control and JSON export must not allocate"
    );

    assert_eq!(p_shed1.jpeg_quality, 73);
    assert_eq!(p_floor.preview_period_ms, 500);
    assert_eq!(p_mild.congestion_state, CongestionState::Mild);
    assert_eq!(p_rec.jpeg_quality, 32);

    let snap = ctrl.snapshot();
    assert_eq!(snap.samples, 16);
    assert_eq!(snap.total_tx_drops, 2);
    assert_eq!(snap.backoff_events, 7);
    assert_eq!(snap.recovery_steps, 1);
    assert_eq!(snap.encoded_bytes.samples, 16);
    assert_eq!(snap.encoded_bytes.max_us, 28_000);
    assert_eq!(snap.tx_queue_permille.max_us, 950);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"congestion_state\":\"clear\",\"jpeg_quality\":32,\"preview_period_ms\":485,\"telemetry_period_ms\":240,"
    ));
    assert!(json.contains("\"total_tx_drops\":2,\"backoff_events\":7,\"recovery_steps\":1"));
    assert!(json.contains("\"encoded_bytes\":{\"samples\":16,"));
    assert!(json.contains("\"tx_queue_permille\":{\"samples\":16,"));
    assert!(
        !json.contains("min"),
        "stream rate JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn stream_rate_backpressure_rtt_low_slack_zero_bytes_tiny_buf_and_reset() {
    let mut ctrl = McuStreamRateController::<8>::new(StreamRateConfig::new());

    // Low frame slack (< 2_000 us) triggers Backpressure even with an empty TX queue.
    let bp_slack = ctrl.record_sample(100, 0, 2_000, 0, 1_000);
    assert_eq!(bp_slack.congestion_state, CongestionState::Backpressure);
    assert_eq!(bp_slack.jpeg_quality, 79);
    // encoded_bytes == 0 does not dilute the encoded frame-size window.
    assert_eq!(ctrl.snapshot().encoded_bytes.samples, 0);
    assert_eq!(ctrl.snapshot().tx_queue_permille.samples, 1);

    // 2x high_rtt_us (85 ms >= 80 ms) also triggers Backpressure.
    let bp_rtt = ctrl.record_sample(100, 18_000, 85_000, 0, 9_000);
    assert_eq!(bp_rtt.congestion_state, CongestionState::Backpressure);
    assert_eq!(bp_rtt.jpeg_quality, 73);
    assert_eq!(ctrl.snapshot().encoded_bytes.samples, 1);

    // Tiny JSON buffer returns Err(WebFrameError).
    let mut tiny = [0u8; 32];
    assert_eq!(ctrl.write_stream_rate_json(&mut tiny), Err(WebFrameError));

    // Reset restores ceiling quality, fastest cadence, and zeroed counters.
    let cfg = ctrl.config();
    ctrl.reset();
    assert_eq!(ctrl.samples(), 0);
    assert_eq!(ctrl.backoff_events(), 0);
    assert_eq!(ctrl.plan().jpeg_quality, DEFAULT_CEILING_JPEG_QUALITY);
    assert_eq!(
        ctrl.plan().preview_period_ms,
        DEFAULT_FLOOR_PREVIEW_PERIOD_MS
    );
    assert_eq!(ctrl.config(), cfg);
}
