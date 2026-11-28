//! Integration tests for `#![no_std]` zero-alloc [`McuVisionSessionLedger`]: pure-32-bit
//! `popcount_u64`, all 4 non-latching [`VisionTrackingHealth`] states (`Searching | Locked |
//! Intermittent | Blind`), dropout streak tracking, `lock_permille` & `full_search_permille`,
//! 64-bit unique-ID bitmask accumulation, rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max`
//! (strictly omitting `min`) for `det_us` & `det_count`, `write_vision_session_json`, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuVisionSessionLedger, VisionSessionConfig, VisionSessionSample, VisionTrackingHealth,
    popcount_u64, write_vision_session_json,
};

#[test]
fn popcount_health_states_streaks_and_recovery() {
    assert_eq!(popcount_u64(0), 0);
    assert_eq!(popcount_u64(1), 1);
    assert_eq!(popcount_u64(1u64 << 63), 1);
    assert_eq!(popcount_u64(0x5555_5555_5555_5555), 32);
    assert_eq!(popcount_u64(u64::MAX), 64);

    let mut cfg = VisionSessionConfig::new();
    cfg.window_samples = 8;
    cfg.intermittent_dropout_streak = 3;
    cfg.blind_dropout_streak = 6;
    let mut ledger: McuVisionSessionLedger = McuVisionSessionLedger::new(cfg);

    // 1. Fresh ledger -> Searching.
    assert_eq!(ledger.health(), VisionTrackingHealth::Searching);

    // 2. Window 1: 8 ROI-tracked locked frames seeing IDs 0, 1, 63 -> Locked, 3 unique IDs.
    let mask_a = (1u64 << 0) | (1u64 << 1) | (1u64 << 63);
    for i in 0..8u32 {
        let out = ledger.record_frame(3, 3, false, 9_000 + i * 250, mask_a);
        assert_eq!(out.health, VisionTrackingHealth::Locked);
        assert_eq!(out.current_dropout_streak, 0);
        assert_eq!(out.unique_ids_seen, 3);
        assert_eq!(out.window_closed, i == 7);
    }
    assert_eq!(ledger.window_counts().lock_permille(), 1_000);
    assert_eq!(ledger.window_counts().full_search_permille(), 0);
    assert_eq!(ledger.health(), VisionTrackingHealth::Locked);

    // 3. Window 2: 8 detected frames, but 4 run full_search (500 permille > 250) -> Searching.
    for i in 0..8u32 {
        let _ = ledger.record_frame(2, 2, i % 2 == 0, 16_000, 1u64 << 5);
    }
    assert_eq!(ledger.window_counts().full_search_permille(), 500);
    assert_eq!(ledger.health(), VisionTrackingHealth::Searching);
    assert_eq!(ledger.window_counts().unique_ids_seen(), 1);
    assert_eq!(ledger.lifetime_counts().unique_ids_seen(), 4); // IDs 0, 1, 5, 63

    // 4. Window 3: 5 detected + 3 consecutive dropouts -> Intermittent (lock = 625, streak = 3).
    for i in 0..8u32 {
        let detected = i < 5;
        let _ = ledger.record_frame(
            u8::from(detected),
            u8::from(detected),
            !detected,
            12_000,
            if detected { 1u64 << 2 } else { 0 },
        );
    }
    assert_eq!(ledger.window_counts().lock_permille(), 625);
    assert_eq!(ledger.window_counts().max_dropout_streak, 3);
    assert_eq!(ledger.health(), VisionTrackingHealth::Intermittent);

    // 5. Window 4: 8 zero-detection frames -> Blind (streak = 8, lock = 0).
    for _ in 0..8 {
        let _ = ledger.record_frame(0, 0, true, 18_000, 0);
    }
    assert_eq!(ledger.window_counts().max_dropout_streak, 8);
    assert_eq!(ledger.lifetime_counts().max_dropout_streak, 11); // 3 from win3 + 8 from win4
    assert_eq!(ledger.health(), VisionTrackingHealth::Blind);

    // 6. Window 5: Clean locked ROI window recovers automatically back to Locked while lifetime
    //    preserves max_dropout_streak, unique IDs, and lifetime_max det_us.
    for _ in 0..8 {
        let _ = ledger.record_sample(VisionSessionSample {
            det_count: 2,
            pose_locked_count: 2,
            full_search: false,
            det_us: 8_500,
            observed_id_mask_lo64: 1u64 << 10,
        });
    }
    assert_eq!(ledger.health(), VisionTrackingHealth::Locked);
    assert_eq!(ledger.window_counts().max_dropout_streak, 0);
    assert_eq!(ledger.lifetime_counts().max_dropout_streak, 11);
    assert_eq!(ledger.lifetime_counts().unique_ids_seen(), 6); // 0, 1, 2, 5, 10, 63
    assert_eq!(ledger.det_us_stats().max, 8_500);
    assert_eq!(ledger.det_us_stats().lifetime_max, 18_000);

    // Early flush_window promotes active window cleanly.
    let _ = ledger.record_frame(0, 0, true, 19_000, 0);
    assert!(ledger.flush_window());
    assert!(!ledger.flush_window());
    assert_eq!(ledger.health(), VisionTrackingHealth::Blind);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = VisionSessionConfig::new();
        cfg.window_samples = 4;
        let mut ledger: McuVisionSessionLedger = McuVisionSessionLedger::new(cfg);

        let e_n = ledger.write_json(&mut empty_buf).unwrap();

        let _ = ledger.record_frame(2, 2, false, 8_000, 0x0000_0000_0000_0003);
        let _ = ledger.record_frame(4, 3, false, 10_000, 0x8000_0000_0000_0005);
        let _ = ledger.record_frame(3, 3, true, 18_000, 0x0000_0000_0000_0008);
        let _ = ledger.record_frame(1, 1, false, 9_000, 0x0000_0000_0000_0001);

        let du = ledger.det_us_stats();
        assert_eq!(du.samples, 4);
        assert_eq!(du.max, 18_000);
        assert!(du.p50 <= du.p90 && du.p90 <= du.p99 && du.p99 <= du.max);

        let dc = ledger.det_count_stats();
        assert_eq!(dc.samples, 4);
        assert_eq!(dc.max, 4);
        assert!(dc.p50 <= dc.p90 && dc.p90 <= dc.p99 && dc.p99 <= dc.max);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_vision_session_json(&ledger, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_vision_session_json(&ledger, &mut full_buf).unwrap();

        ledger.reset();
        assert_eq!(ledger.health(), VisionTrackingHealth::Searching);
        assert_eq!(ledger.lifetime_counts().frames, 0);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuVisionSessionLedger must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"searching\""));
    assert!(empty_json.contains("\"observed_id_mask_hex\":\"0x0000000000000000\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"health\":\"locked\""));
    assert!(full_json.contains(
        "\"lock_permille\":1000,\"pose_lock_permille\":1000,\"full_search_permille\":250"
    ));
    assert!(full_json.contains("\"unique_ids_seen\":5,\"lifetime_unique_ids_seen\":5"));
    assert!(full_json.contains("\"observed_id_mask_hex\":\"0x800000000000000f\""));
    assert!(full_json.contains("\"det_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"det_count\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":18000,\"lifetime_max\":18000"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
