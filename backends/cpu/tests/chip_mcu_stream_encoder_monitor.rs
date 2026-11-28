//! Integration tests for `#![no_std]` zero-alloc [`McuStreamEncoderMonitor`]:
//! - Concurrent outbound media streams (`mjpeg`, `btc4`, `delta`), tag sanitization, bounds checks,
//! - Per-stream `frames_encoded`, `frames_skipped`, `bytes_out`, `avg_frame_bytes`, `quality_pct`,
//!   `bitrate_kbps`, `compression_ratio_x10`, `skip_rate_permille`, and aggregate
//!   `total_bitrate_kbps`,
//! - Lockstep double-buffered [`LogLinearHist`] `encode_us` (`AVG/P50/P90/P99/MAX` +
//!   `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`EncoderVerdict`] (`Nominal -> Backpressure -> Saturated -> Nominal`),
//! - Zero-`core::fmt` `/v1/encoder/health` JSON contract (`write_stream_encoder_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    EncoderVerdict, McuStreamEncoderMonitor, StreamEncodeSample, StreamEncoderConfig,
    StreamEncoderError, bitrate_kbps_u32, compression_ratio_x10_u32,
    write_stream_encoder_health_json,
};

#[test]
fn stream_encoder_monitor_concurrent_streams_verdicts_and_recovery() {
    let mut cfg = StreamEncoderConfig::new();
    cfg.window_samples = 8;
    cfg.bp_skip_permille = 100; // >= 10%
    cfg.sat_skip_permille = 300; // >= 30%
    cfg.bp_encode_p99_us = 6_000;
    cfg.sat_encode_p99_us = 15_000;

    let mut mon: McuStreamEncoderMonitor<4, 16> = McuStreamEncoderMonitor::new(cfg);
    mon.register_stream(0, b"MJPEG-0").unwrap();
    mon.register_stream(1, b"BTC4.1").unwrap();
    mon.register_stream(2, b"delta").unwrap();
    assert_eq!(
        mon.register_stream(4, b"bad"),
        Err(StreamEncoderError::InvalidStreamIndex)
    );
    assert_eq!(mon.verdict(), EncoderVerdict::Nominal);

    // Pure-32-bit math helper sanity checks.
    assert_eq!(bitrate_kbps_u32(125_000, 1_000), 1_000);
    assert_eq!(compression_ratio_x10_u32(100_000, 10_000), 100); // 10.0x
    assert_eq!(compression_ratio_x10_u32(100_000, 0), 0);

    // 1. Nominal window across 3 concurrent streams: 8 frames over 70 ms.
    // Stream 0: 4 frames (raw 60_000 B -> 6_000 B = 10.0x), Stream 1: 2 frames (40_000 -> 5_000 = 8.0x),
    // Stream 2: 2 frames (20_000 -> 1_000 = 20.0x). Total bytes_out = 24_000 + 10_000 + 2_000 = 36_000 B.
    let plan: [(usize, u32, u32, u32, u8); 8] = [
        (0, 60_000, 6_000, 2_200, 80),
        (1, 40_000, 5_000, 1_800, 90),
        (0, 60_000, 6_000, 2_400, 80),
        (2, 20_000, 1_000, 900, 75),
        (0, 60_000, 6_000, 2_300, 80),
        (1, 40_000, 5_000, 1_900, 90),
        (0, 60_000, 6_000, 2_500, 80),
        (2, 20_000, 1_000, 1_000, 75),
    ];
    for (i, &(idx, raw, out, enc_us, q)) in plan.iter().enumerate() {
        let v = mon
            .record_encode(StreamEncodeSample {
                stream_idx: idx,
                raw_bytes: raw,
                bytes_out: out,
                encode_us: enc_us,
                quality_pct: q,
                skipped: false,
                now_ms: 1_000 + (i as u32) * 10,
            })
            .unwrap();
        assert_eq!(v, EncoderVerdict::Nominal);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, EncoderVerdict::Nominal);
    assert_eq!(s1.enabled_streams, 3);
    assert_eq!(s1.total_frames_encoded, 8);
    assert_eq!(s1.total_frames_skipped, 0);
    assert_eq!(s1.total_bytes_out, 36_000);
    // 36_000 * 8 / 70 = 4_114 kbps
    assert_eq!(s1.total_bitrate_kbps, 4_114);
    assert_eq!(s1.streams[0].tag_str(), "mjpeg-0");
    assert_eq!(s1.streams[0].avg_frame_bytes, 6_000);
    assert_eq!(s1.streams[0].compression_ratio_x10, 100);
    assert_eq!(s1.streams[0].quality_pct, 80);
    assert_eq!(s1.streams[1].tag_str(), "btc4_1");
    assert_eq!(s1.streams[1].compression_ratio_x10, 80);
    assert_eq!(s1.streams[2].compression_ratio_x10, 200);
    assert_eq!(s1.encode_us.max, 2_500);
    assert_eq!(s1.encode_us.lifetime_max, 2_500);

    // 2. Backpressure window: 1/8 skipped (125 permille >= 100) + 7_500 us encode -> Backpressure!
    for i in 0u32..8 {
        let _ = mon
            .record_encode(StreamEncodeSample {
                stream_idx: 0,
                raw_bytes: 60_000,
                bytes_out: 8_000,
                encode_us: 7_500,
                quality_pct: 65,
                skipped: i == 3,
                now_ms: 1_080 + i * 10,
            })
            .unwrap();
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, EncoderVerdict::Backpressure);
    assert_eq!(s2.total_frames_skipped, 1);
    assert_eq!(s2.skip_rate_permille, 125);
    assert_eq!(s2.encode_us.lifetime_max, 7_500);

    // 3. Saturated window: 3/8 skipped (375 permille >= 300) + 18_000 us encode -> Saturated!
    for i in 0u32..8 {
        let _ = mon
            .record_encode(StreamEncodeSample {
                stream_idx: 0,
                raw_bytes: 60_000,
                bytes_out: 10_000,
                encode_us: 18_000,
                quality_pct: 40,
                skipped: i >= 5,
                now_ms: 1_160 + i * 10,
            })
            .unwrap();
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, EncoderVerdict::Saturated);
    assert_eq!(s3.skip_rate_permille, 375);
    assert_eq!(s3.encode_us.lifetime_max, 18_000);

    // 4. Non-latching recovery back to Nominal on a clean fast window!
    for i in 0u32..8 {
        let _ = mon
            .record_encode(StreamEncodeSample {
                stream_idx: 0,
                raw_bytes: 60_000,
                bytes_out: 4_000,
                encode_us: 2_000,
                quality_pct: 70,
                skipped: false,
                now_ms: 1_240 + i * 10,
            })
            .unwrap();
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, EncoderVerdict::Nominal);
    assert_eq!(s4.total_frames_skipped, 0);
    assert_eq!(s4.encode_us.max, 2_000);
    assert_eq!(s4.encode_us.lifetime_max, 18_000);
}

#[test]
fn stream_encoder_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_560];

    let (len, allocs) = counted(|| {
        let mut cfg = StreamEncoderConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuStreamEncoderMonitor<4, 16> = McuStreamEncoderMonitor::new(cfg);
        mon.register_stream(0, b"mjpeg").unwrap();
        mon.register_stream(1, b"btc4").unwrap();

        for i in 0u32..4 {
            let _ = mon
                .record_encode(StreamEncodeSample {
                    stream_idx: (i & 1) as usize,
                    raw_bytes: 50_000,
                    bytes_out: 5_000,
                    encode_us: 1_500 + i * 200,
                    quality_pct: 85,
                    skipped: false,
                    now_ms: 200 + i * 20,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, EncoderVerdict::Nominal);
        assert_eq!(snap.encode_us.samples, 4);
        assert_eq!(snap.encode_us.max, 2_100);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_stream_encoder_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, EncoderVerdict::Nominal);
        assert_eq!(cleared.total_frames_encoded, 0);
        assert_eq!(cleared.enabled_streams, 2);
        assert_eq!(cleared.encode_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"nominal\""));
    assert!(json.contains("\"enabled_streams\":2"));
    assert!(json.contains("\"total_frames_encoded\":4"));
    assert!(json.contains("\"total_frames_skipped\":0"));
    assert!(json.contains("\"total_bitrate_kbps\":"));
    assert!(json.contains("\"encode_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":2100"));
    assert!(json.contains("\"tag\":\"mjpeg\""));
    assert!(json.contains("\"tag\":\"btc4\""));
    assert!(json.contains("\"compression_ratio_x10\":100"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
