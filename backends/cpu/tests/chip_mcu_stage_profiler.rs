//! Integration tests for `#![no_std]` zero-alloc [`McuPipelineStageProfiler`]: named stage
//! registration & ASCII sanitization, rolling `AVG / P50 / P90 / P99 / MAX` (strictly omitting
//! `min`) via `RollingLogLinearHist`, active/published/lifetime [`WorstFrameRecord`] spike
//! attribution, `spike_threshold_us` counting, zero-`core::fmt` `write_stage_profiler_json`, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuPipelineStageProfiler, STAGE_IDX_NONE, StageProfilerError, sanitize_stage_tag,
    write_stage_profiler_json,
};

#[test]
fn spike_attribution_exposes_hidden_stage_and_rolls_over_cleanly() {
    let mut prof: McuPipelineStageProfiler<8> = McuPipelineStageProfiler::new(8, 50_000);
    let stages = ["wait", "ppa", "det", "ovl", "jpeg", "eth", "com", "vs"];
    assert_eq!(prof.register_stages(&stages), Ok(8));
    assert_eq!(prof.stage_count(), 8);
    assert_eq!(prof.stage_name_bytes(0), b"wait");
    assert_eq!(prof.stage_name_bytes(2), b"det");
    assert_eq!(prof.stage_name_bytes(7), b"vs");

    // Window 1 (8 frames): 7 steady ~18 ms frames + 1 live 150 ms spike where `det` stays <= 20 ms
    // while `wait` stalls for 124 ms (plus 2 ms unaccounted overhead).
    for f in 1..=8u32 {
        let out = if f == 5 {
            prof.record_frame(
                f,
                150_000,
                &[124_000, 1_100, 20_000, 600, 1_200, 700, 250, 150],
            )
        } else {
            prof.record_frame(f, 18_000, &[1_500, 900, 12_000, 600, 1_800, 700, 300, 200])
        };

        assert_eq!(out.is_spike, f == 5);
        assert_eq!(out.new_window_worst, f == 1 || f == 5);
        assert_eq!(out.new_lifetime_worst, f == 1 || f == 5);
        assert_eq!(out.window_closed, f == 8);
    }

    assert_eq!(prof.total_frames(), 8);
    assert_eq!(prof.windows_completed(), 1);
    assert_eq!(prof.spike_count(), 1);
    assert_eq!(prof.published_spike_count(), 1);
    assert_eq!(prof.active_spike_count(), 0);
    assert_eq!(prof.lifetime_spike_count(), 1);

    // Overall total vs `det` vs `wait` stats prove the spike immediately.
    let total = prof.total_stats();
    assert_eq!(total.samples, 8);
    assert_eq!(total.max_us, 150_000);
    assert_eq!(total.lifetime_max_us, 150_000);
    assert!(total.p50_us <= total.p90_us);
    assert!(total.p90_us <= total.p99_us);
    assert!(total.p99_us <= total.max_us);
    assert!(total.p50_us < 22_000, "p50 should reflect steady ~18 ms");

    let det = prof.stage_stats(2).unwrap();
    assert_eq!(det.max_us, 20_000);
    let wait = prof.stage_stats(0).unwrap();
    assert_eq!(wait.max_us, 124_000);

    // Published worst_frame pins frame 5 and blames stage 0 (`wait`).
    let worst = prof.worst_frame();
    assert!(worst.valid);
    assert_eq!(worst.frame_idx, 5);
    assert_eq!(worst.total_us, 150_000);
    assert_eq!(worst.dominant_stage_idx, 0);
    assert_eq!(worst.dominant_stage_us, 124_000);
    assert_eq!(worst.dominant_share_permille, 826);
    assert_eq!(worst.unaccounted_us, 2_000);
    assert_eq!(
        worst.stage_us,
        [124_000, 1_100, 20_000, 600, 1_200, 700, 250, 150]
    );
    assert!(!prof.active_worst_frame().valid);

    // Window 2 (frames 9..=16): steady 17..21 ms, no spikes.
    for f in 9..=16u32 {
        let det_us = 11_000 + (f - 9) * 500;
        let tot_us = 5_000 + det_us;
        let out = prof.record_frame(f, tot_us, &[1_200, 800, det_us, 500, 1_500, 600, 250, 150]);
        assert!(!out.is_spike);
        if f < 16 {
            // Until window 2 closes, published worst_frame still holds window 1's 150 ms spike
            // while active_worst_frame tracks window 2.
            assert_eq!(prof.worst_frame().frame_idx, 5);
            assert_eq!(prof.active_worst_frame().frame_idx, f);
        }
    }

    // Window 2 closed: rolling worst_frame & spike_count roll off cleanly while lifetime preserves
    // the 150 ms spike.
    assert_eq!(prof.windows_completed(), 2);
    assert_eq!(prof.spike_count(), 0);
    assert_eq!(prof.lifetime_spike_count(), 1);
    assert_eq!(prof.worst_frame().frame_idx, 16);
    assert_eq!(prof.worst_frame().total_us, 19_500);
    assert_eq!(prof.worst_frame().dominant_stage_idx, 2); // `det`
    assert_eq!(prof.total_stats().max_us, 19_500);
    assert_eq!(prof.total_stats().lifetime_max_us, 150_000);

    let lt = prof.lifetime_worst_frame();
    assert!(lt.valid);
    assert_eq!(lt.frame_idx, 5);
    assert_eq!(lt.total_us, 150_000);
    assert_eq!(lt.dominant_stage_idx, 0);
}

#[test]
fn edge_cases_sanitization_thresholds_and_flush() {
    let mut prof: McuPipelineStageProfiler<3> = McuPipelineStageProfiler::new(4, 10_000);

    // Atomic register_stages rejects overflow without partial mutation.
    assert_eq!(
        prof.register_stages(&["a", "b", "c", "d"]),
        Err(StageProfilerError::StagesFull)
    );
    assert_eq!(prof.stage_count(), 0);

    // Recording with 0 stages sets dominant_stage_idx = STAGE_IDX_NONE and unaccounted_us = total.
    let _ = prof.record_frame(1, 10_000, &[100, 200]); // exact threshold == is NOT a spike
    assert_eq!(prof.spike_count(), 0);
    assert_eq!(prof.worst_frame().dominant_stage_idx, STAGE_IDX_NONE);
    assert_eq!(prof.worst_frame().unaccounted_us, 10_000);

    let out = prof.record_frame(2, 10_001, &[]); // > threshold IS a spike
    assert!(out.is_spike);
    assert_eq!(prof.spike_count(), 1);

    // flush_window promotes early.
    assert!(prof.flush_window());
    assert!(!prof.flush_window());
    assert_eq!(prof.windows_completed(), 1);
    assert_eq!(prof.published_worst_frame().frame_idx, 2);

    // Disable spike counting with threshold = 0.
    prof.set_spike_threshold_us(0);
    let out = prof.record_frame(3, 999_999, &[]);
    assert!(!out.is_spike);

    // Tag sanitization: truncates to 8 bytes, replaces quotes/backslashes/control/non-ASCII.
    assert_eq!(sanitize_stage_tag("long_stage_name"), *b"long_sta");
    assert_eq!(sanitize_stage_tag("a\"b\\c\n\x7f"), *b"a_b_c__\0");

    prof.clear_stages();
    assert_eq!(prof.stage_count(), 0);
    assert_eq!(prof.total_frames(), 0);
    assert_eq!(prof.register_stage("s\"1\\"), Ok(0));
    assert_eq!(prof.register_stage("s2"), Ok(1));
    assert_eq!(prof.register_stage("s3"), Ok(2));
    assert_eq!(
        prof.register_stage("s4"),
        Err(StageProfilerError::StagesFull)
    );
    assert_eq!(prof.stage_name_bytes(0), b"s_1_");

    // Short slice pads missing stage 2 with 0; extra trailing values are ignored.
    let _ = prof.record_frame(10, 5_000, &[1_000]);
    assert_eq!(prof.worst_frame().stage_us, [1_000, 0, 0]);
    assert_eq!(prof.worst_frame().unaccounted_us, 4_000);

    let _ = prof.record_frame(11, 9_000, &[1_000, 6_000, 500, 99_999]);
    assert_eq!(prof.worst_frame().stage_us, [1_000, 6_000, 500]);
    assert_eq!(prof.worst_frame().dominant_stage_idx, 1);
    assert_eq!(prof.worst_frame().unaccounted_us, 1_500);

    // reset() clears stats while preserving registered stage names.
    prof.reset();
    assert_eq!(prof.stage_count(), 3);
    assert_eq!(prof.stage_name_bytes(0), b"s_1_");
    assert_eq!(prof.total_frames(), 0);
    assert!(!prof.worst_frame().valid);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 4096];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut prof: McuPipelineStageProfiler<8> =
            McuPipelineStageProfiler::with_base_shift(4, 40_000, 1);

        let e_n = prof.write_json(&mut empty_buf).unwrap();

        prof.register_stages(&["wait", "ppa", "det", "ovl", "jpeg", "eth", "com", "vs"])
            .unwrap();

        let _ = prof.record_frame(
            100,
            16_000,
            &[1_000, 800, 10_000, 500, 2_000, 800, 500, 400],
        );
        let _ = prof.record_frame(
            101,
            150_000,
            &[120_000, 1_000, 19_500, 500, 2_500, 3_000, 500, 500],
        );
        let _ = prof.record_frame(
            102,
            17_000,
            &[1_200, 900, 11_000, 500, 1_800, 800, 400, 400],
        );
        let _ = prof.record_frame(
            103,
            18_000,
            &[1_300, 900, 11_500, 600, 2_000, 900, 400, 400],
        );

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_stage_profiler_json(&prof, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_stage_profiler_json(&prof, &mut full_buf).unwrap();

        prof.reset();
        assert_eq!(prof.total_frames(), 0);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuPipelineStageProfiler must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"dominant_stage_idx\":null"));
    assert!(empty_json.contains("\"dominant_stage\":\"\""));
    assert!(empty_json.contains("\"stages\":[]"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"frames\":4,\"window_samples\":4,\"windows_completed\":1"));
    assert!(
        full_json
            .contains("\"spike_threshold_us\":40000,\"spike_count\":1,\"lifetime_spike_count\":1")
    );
    assert!(full_json.contains("\"max_us\":150000,\"lifetime_max_us\":150000"));
    assert!(full_json.contains(
        "\"worst_frame\":{\"valid\":true,\"frame_idx\":101,\"total_us\":150000,\"dominant_stage_idx\":0,\"dominant_stage\":\"wait\",\"dominant_stage_us\":120000,\"dominant_share_permille\":800,\"unaccounted_us\":2500"
    ));
    assert!(full_json.contains("{\"idx\":0,\"name\":\"wait\",\"us\":120000}"));
    assert!(full_json.contains("{\"idx\":2,\"name\":\"det\",\"us\":19500}"));
    assert!(full_json.contains("{\"idx\":7,\"name\":\"vs\","));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
