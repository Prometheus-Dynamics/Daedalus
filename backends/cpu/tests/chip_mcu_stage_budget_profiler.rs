//! Integration tests for `#![no_std]` zero-alloc [`McuStageBudgetProfiler`]:
//! - 8-stage vision pipeline registration (`det / img / jpeg / btc4 / render / layout / mcu_host /
//!   csi`), tag sanitization, and registration error handling,
//! - Sliding-window monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` per stage,
//!   `share_permille`, `dominant_avg_stage_idx`, `dominant_p99_stage_idx`, `spike_frame_count`,
//!   `worst_spike_stage_idx`, and non-latching `Nominal -> OverBudget -> Critical -> Nominal`,
//! - Zero-`core::fmt` `/v1/vision/stages` JSON (`write_stage_budget_profiler_json`, `WebFrameError`,
//!   strictly zero `min` keys), `reset_samples()`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuStageBudgetProfiler, STAGE_BUDGET_NO_STAGE, StageBudgetError, StageBudgetProfilerConfig,
    StageBudgetVerdict, sanitize_stage_budget_tag, stage_util_permille_u32,
    write_stage_budget_profiler_json,
};

fn build_vision_profiler<const W: usize>() -> McuStageBudgetProfiler<8, W> {
    let cfg = StageBudgetProfilerConfig {
        frame_budget_us: 20_000,
        critical_overrun_permille: 1_250,
        critical_spike_count: 4,
    };
    let mut prof: McuStageBudgetProfiler<8, W> = McuStageBudgetProfiler::new(cfg);
    assert_eq!(prof.register_stage(b"det", 10_000), Ok(0));
    assert_eq!(prof.register_stage(b"img", 2_500), Ok(1));
    assert_eq!(prof.register_stage(b"jpeg", 2_500), Ok(2));
    assert_eq!(prof.register_stage(b"btc4", 1_500), Ok(3));
    assert_eq!(prof.register_stage(b"render", 1_500), Ok(4));
    assert_eq!(prof.register_stage(b"layout", 800), Ok(5));
    assert_eq!(prof.register_stage(b"mcu_host", 700), Ok(6));
    assert_eq!(prof.register_stage(b"csi", 500), Ok(7));
    prof
}

#[test]
fn eight_stage_vision_profiling_culprit_ranking_and_recovery() {
    let mut prof = build_vision_profiler::<16>();
    assert_eq!(prof.stage_count(), 8);
    assert_eq!(
        prof.register_stage(b"extra", 100),
        Err(StageBudgetError::TableFull)
    );
    assert_eq!(
        prof.set_stage(8, b"oob", 100),
        Err(StageBudgetError::InvalidIndex)
    );
    assert_eq!(prof.set_stage(0, b"", 100), Err(StageBudgetError::EmptyTag));
    assert_eq!(sanitize_stage_budget_tag(b"a\"b\nc"), *b"a_b_c\0\0\0");

    // 16 nominal 50 Hz frames (~15_000 us total < 20_000 us budget).
    for i in 0..16u32 {
        let out = prof.record([
            8_000 + i * 20, // det (dominant avg & p99)
            1_800,          // img
            1_600,          // jpeg
            1_000,          // btc4
            1_100,          // render
            600,            // layout
            500,            // mcu_host
            400,            // csi
        ]);
        assert!(!out.is_spike);
        assert_eq!(out.culprit_stage_idx, STAGE_BUDGET_NO_STAGE);
    }

    let nom = prof.snapshot();
    assert_eq!(nom.verdict, StageBudgetVerdict::Nominal);
    assert_eq!(nom.stage_count, 8);
    assert_eq!(nom.window_frames, 16);
    assert_eq!(nom.spike_frame_count, 0);
    assert_eq!(nom.dominant_avg_stage_idx, 0);
    assert_eq!(nom.dominant_p99_stage_idx, 0);
    assert_eq!(nom.worst_spike_stage_idx, STAGE_BUDGET_NO_STAGE);
    assert_eq!(nom.stages[0].tag_str(), "det");
    assert_eq!(nom.stages[6].tag_str(), "mcu_host");
    assert!(nom.stages[0].share_permille > 500);
    let share_sum: u32 = nom.stages.iter().map(|s| s.share_permille as u32).sum();
    assert!((990..=1_010).contains(&share_sum), "share_sum={share_sum}");

    // Every stage satisfies exact monotonic AVG/P50/P90/P99/MAX <= lifetime_max.
    for st in &nom.stages {
        assert!(st.stats.p50 <= st.stats.p90);
        assert!(st.stats.p90 <= st.stats.p99);
        assert!(st.stats.p99 <= st.stats.max);
        assert!(st.stats.avg <= st.stats.max);
        assert!(st.stats.max <= st.stats.lifetime_max);
    }

    // Inject 1 mild jpeg spike (2_900 us > 2_500 us jpeg budget; 116% < 125% critical).
    let sp1 = prof.record([8_000, 1_800, 2_900, 1_000, 1_100, 600, 500, 400]);
    assert!(sp1.is_spike);
    assert_eq!(sp1.culprit_stage_idx, 2);
    let ob = prof.snapshot();
    assert_eq!(ob.verdict, StageBudgetVerdict::OverBudget);
    assert_eq!(ob.spike_frame_count, 1);
    assert_eq!(ob.worst_spike_stage_idx, 2);
    assert_eq!(ob.stages[2].window_overruns, 1);
    assert_eq!(ob.stages[2].window_culprit_spikes, 1);
    assert_eq!(ob.dominant_avg_stage_idx, 0);

    // Inject 3 heavy btc4 spikes (4_500 us > 1_500 us budget -> total 4 spikes -> Critical,
    // and btc4 takes worst_spike_stage_idx = 3 with 3 culprit hits > jpeg's 1).
    for _ in 0..3 {
        let sp = prof.record([8_000, 1_800, 1_600, 4_500, 1_100, 600, 500, 400]);
        assert!(sp.is_spike);
        assert_eq!(sp.culprit_stage_idx, 3);
    }
    let crit = prof.snapshot();
    assert_eq!(crit.verdict, StageBudgetVerdict::Critical);
    assert_eq!(crit.spike_frame_count, 4);
    assert_eq!(crit.lifetime_spike_frames, 4);
    assert_eq!(crit.worst_spike_stage_idx, 3);
    assert_eq!(crit.stages[3].window_culprit_spikes, 3);
    assert_eq!(crit.stages[3].stats.lifetime_max, 4_500);

    // Slide all 4 spikes out with 16 clean frames -> non-latching recovery to Nominal,
    // while lifetime_spike_frames & lifetime_max retain full history!
    for _ in 0..16 {
        let out = prof.record([8_000, 1_800, 1_600, 1_000, 1_100, 600, 500, 400]);
        assert!(!out.is_spike);
    }
    let rec = prof.snapshot();
    assert_eq!(rec.verdict, StageBudgetVerdict::Nominal);
    assert_eq!(rec.spike_frame_count, 0);
    assert_eq!(rec.worst_spike_stage_idx, STAGE_BUDGET_NO_STAGE);
    assert_eq!(rec.lifetime_spike_frames, 4);
    assert_eq!(rec.stages[3].stats.max, 1_000);
    assert_eq!(rec.stages[3].stats.lifetime_max, 4_500);
}

#[test]
fn stages_json_edge_cases_and_counting_alloc_zero() {
    assert_eq!(stage_util_permille_u32(0, 20_000), 0);
    assert_eq!(stage_util_permille_u32(20_000, 0), 0);
    assert_eq!(stage_util_permille_u32(25_000, 20_000), 1_250);
    assert_eq!(stage_util_permille_u32(u32::MAX, 1), 10_000);
    assert_eq!(stage_util_permille_u32(1_000_000_000, 500_000_000), 2_000);

    let mut prof = build_vision_profiler::<16>();
    // Empty snapshot serializes null indices and valid JSON.
    let empty_snap = prof.snapshot();
    let mut json_buf = [0u8; 4096];
    let n_empty = write_stage_budget_profiler_json(&mut json_buf, &empty_snap).unwrap();
    let s_empty = core::str::from_utf8(&json_buf[..n_empty]).unwrap();
    assert!(s_empty.starts_with("{\"endpoint\":\"/v1/vision/stages\",\"verdict\":\"nominal\""));
    assert!(s_empty.contains("\"dominant_avg_stage_idx\":null"));
    assert!(s_empty.contains("\"worst_spike_stage_idx\":null"));
    assert!(s_empty.ends_with("]}"));

    // Record nominal + spike via record_slice and verify JSON + zero `min` keys.
    let _ = prof.record_slice(&[8_000, 1_800, 1_600, 1_000, 1_100, 600, 500, 400]);
    let sp = prof.record_slice(&[8_200, 1_900, 3_600, 1_000, 1_100, 600, 500, 400]);
    assert!(sp.is_spike);
    assert_eq!(sp.culprit_stage_idx, 2);

    let snap = prof.snapshot();
    let n = write_stage_budget_profiler_json(&mut json_buf, &snap).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.contains("\"endpoint\":\"/v1/vision/stages\""));
    assert!(s.contains("\"verdict\":\"critical\""));
    assert!(s.contains("\"dominant_avg_stage_idx\":0"));
    assert!(s.contains("\"worst_spike_stage_idx\":2"));
    assert!(s.contains("\"tag\":\"det\""));
    assert!(s.contains("\"tag\":\"jpeg\""));
    assert!(s.contains("\"tag\":\"btc4\""));
    assert!(s.contains("\"tag\":\"mcu_host\""));
    assert!(s.contains("\"tag\":\"csi\""));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    // Short buffer returns WebFrameError cleanly.
    let mut tiny = [0u8; 64];
    assert_eq!(
        write_stage_budget_profiler_json(&mut tiny, &snap),
        Err(WebFrameError)
    );

    // reset_samples preserves stage registrations & clears sample state.
    prof.reset_samples();
    assert_eq!(prof.stage_count(), 8);
    assert_eq!(prof.snapshot().window_frames, 0);
    assert_eq!(prof.snapshot().lifetime_frames, 0);

    // Degenerate W = 0 never panics.
    let mut zero_w = build_vision_profiler::<0>();
    let out0 = zero_w.record([8_000, 1_800, 1_600, 1_000, 1_100, 600, 500, 400]);
    assert_eq!(out0.frame_total_us, 15_000);
    assert_eq!(zero_w.snapshot().window_frames, 0);

    // CountingAlloc zero-heap-allocation proof across steady-state record + snapshot + JSON.
    let mut hot = build_vision_profiler::<32>();
    let mut out = [0u8; 4096];
    let ((), allocs) = counted(|| {
        for i in 0..40u32 {
            let _ = hot.record([
                8_000 + (i & 7) * 25,
                1_800,
                1_600,
                1_000,
                1_100,
                600,
                500,
                400,
            ]);
        }
        let s = hot.snapshot();
        let len = write_stage_budget_profiler_json(&mut out, &s).unwrap();
        assert!(len > 200);
    });
    assert_eq!(allocs, 0);
}
