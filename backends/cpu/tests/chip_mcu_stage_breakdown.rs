//! Integration tests for `#![no_std]` zero-alloc [`McuStageTimingBreakdown`]: sub-stage spike-cause
//! attribution, dominant-stage share, `spike_ratio_x100`, window rolloff vs lifetime peak, and
//! zero-`core::fmt` serial line & JSON serialization (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DEFAULT_DETECTOR_STAGE_NAMES, McuStageTimingBreakdown, StrBuf, write_breakdown_json,
    write_breakdown_line,
};

#[test]
fn stage_breakdown_attributes_peak_spike_dominant_stage_and_is_zero_alloc() {
    let mut bd = McuStageTimingBreakdown::detector_default();
    let steady = [1_000, 2_000, 1_500, 3_500, 3_000, 2_500, 2_500, 2_000];
    let spike = [1_000, 2_000, 3_000, 24_000, 4_000, 3_000, 3_000, 2_000];

    let mut line = StrBuf::<256>::new();
    let mut json_buf = [0u8; 2048];

    let (json_len, allocs) = counted(|| {
        for i in 0..15u32 {
            let new_peak = bd.record_frame(steady, 18_000);
            assert_eq!(new_peak, i == 0);
        }
        assert!(bd.record_frame(spike, 42_500));
        for _ in 0..5u32 {
            assert!(!bd.record_frame(steady, 18_000));
        }

        assert!(write_breakdown_line(&bd, &mut line));
        write_breakdown_json(&bd, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state stage breakdown profiling and export must not allocate"
    );

    assert_eq!(bd.frames(), 21);
    assert_eq!(bd.stage_name(3), DEFAULT_DETECTOR_STAGE_NAMES[3]);
    assert_eq!(bd.stage_name(8), "");

    let peak = bd.peak_breakdown();
    assert_eq!(peak.peak_frame_seq, 16);
    assert_eq!(peak.peak_total_us, 42_500);
    assert_eq!(peak.peak_stages, spike);
    assert_eq!(peak.dominant_stage_idx, 3);
    assert_eq!(bd.dominant_stage_name(), "discovery");
    assert_eq!(peak.dominant_stage_us, 24_000);
    // 24_000 * 1000 / 42_500 = 564
    assert_eq!(peak.dominant_share_permille, 564);
    // 42_500 - 42_000 = 500
    assert_eq!(peak.unaccounted_us, 500);
    // 42_500 * 100 / 18_000 = 236
    assert_eq!(peak.spike_ratio_x100, 236);
    assert_eq!(peak.peak_spike_ratio_x100, 236);
    assert_eq!(bd.spike_ratio_x100(), 236);
    assert_eq!(bd.peak_spike_ratio_x100(), 236);

    let f = bd.frame_stats();
    assert_eq!(f.samples, 21);
    assert_eq!(f.p50_us, 18_000);
    assert_eq!(f.p90_us, 18_000);
    assert_eq!(f.p99_us, 42_500);
    assert_eq!(f.max_us, 42_500);
    assert_eq!(f.avg_us, 19_166);

    let disc = bd.stage_stats(3).expect("stage 3 exists");
    assert_eq!(disc.p50_us, 3_500);
    assert_eq!(disc.max_us, 24_000);
    assert!(bd.stage_stats(8).is_none());

    let line_str = line.as_str();
    assert_eq!(
        line_str,
        "SPIKE: seq=16 max=42500us avg=19166us p50=18000us p90=18000us p99=42500us ratio=2.36x \
         dom=discovery(24000us,564pm) \
         stages=[relock:1000,windows:2000,recovery:3000,discovery:24000,decode:4000,refine:3000,pnp:3000,overlay:2000]"
    );
    assert!(
        !line_str.contains("min"),
        "serial line must omit min: {line_str}"
    );

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"frames\":21,\"frame\":{"));
    assert!(json.ends_with("]}"));
    assert!(json.contains("\"spike_ratio_x100\":236"));
    assert!(json.contains("\"peak_spike_ratio_x100\":236"));
    assert!(json.contains("\"seq\":16,\"total_us\":42500,\"unaccounted_us\":500"));
    assert!(json.contains("\"dominant_stage_idx\":3,\"dominant_stage\":\"discovery\""));
    assert!(json.contains("\"dominant_stage_us\":24000,\"dominant_share_permille\":564"));
    assert!(json.contains("\"stages_us\":[1000,2000,3000,24000,4000,3000,3000,2000]"));
    assert!(
        json.contains(
            "\"idx\":3,\"name\":\"discovery\",\"peak_us\":24000,\"spike_ratio_x100\":685"
        )
    );
    assert!(
        !json.contains("\"min\"") && !json.contains("min_us"),
        "JSON must strictly omit min keys: {json}"
    );
}

#[test]
fn stage_breakdown_window_rolloff_custom_stages_overflow_and_reset() {
    let mut bd = McuStageTimingBreakdown::<4, 4>::new();
    assert_eq!(bd.frames(), 0);
    assert_eq!(bd.peak_frame_seq(), 0);
    assert_eq!(bd.spike_ratio_x100(), 0);
    assert_eq!(bd.peak_spike_ratio_x100(), 0);
    assert_eq!(bd.stage_name(0), "s0");
    assert_eq!(bd.stage_name(3), "s3");

    // Frame 1: spike with dominant stage s2 (30_000 / 50_000 = 600 permille).
    assert!(bd.record_frame([5_000, 10_000, 30_000, 5_000], 50_000));
    assert_eq!(bd.dominant_stage_idx(), 2);
    assert_eq!(bd.dominant_stage_name(), "s2");
    assert_eq!(bd.dominant_share_permille(), 600);
    assert_eq!(bd.unaccounted_us(), 0);

    // 4 steady frames push the frame-1 spike completely out of the 4-frame sliding window.
    for _ in 0..4 {
        assert!(!bd.record_frame([2_500, 2_500, 2_500, 2_500], 10_000));
    }
    assert_eq!(bd.frame_stats().max_us, 10_000);
    assert_eq!(bd.frame_stats().p50_us, 10_000);
    assert_eq!(bd.spike_ratio_x100(), 100);
    assert_eq!(bd.peak_total_us(), 50_000);
    assert_eq!(bd.peak_spike_ratio_x100(), 500);

    // Tiny buffers fail gracefully without panicking.
    let mut tiny_line = StrBuf::<16>::new();
    assert!(!bd.write_breakdown_line(&mut tiny_line));
    assert!(tiny_line.is_truncated());
    let mut tiny_json = [0u8; 32];
    assert_eq!(bd.write_breakdown_json(&mut tiny_json), Err(WebFrameError));

    // Large microsecond values exercise pure-u32 shift scaling without overflow or div64.
    assert!(bd.record_frame([1_000_000, 2_000_000, 50_000_000, 1_000_000], 60_000_000));
    assert_eq!(bd.dominant_stage_idx(), 2);
    assert!((830..=835).contains(&bd.dominant_share_permille()));
    assert!(bd.spike_ratio_x100() > 500_000);

    // Reset clears stats and peak while keeping stage labels.
    bd.reset();
    assert_eq!(bd.frames(), 0);
    assert_eq!(bd.peak_frame_seq(), 0);
    assert_eq!(bd.peak_total_us(), 0);
    assert_eq!(bd.dominant_share_permille(), 0);
    assert_eq!(bd.spike_ratio_x100(), 0);
    assert_eq!(bd.stage_name(2), "s2");
}
