//! Zero-alloc tests for `PipelineProfiler<STAGES>` and `StageBreakdownEntry`.

use core::cell::Cell;
use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    PipelineBudget, PipelineProfiler, StageBreakdownEntry, StageClock, StrBuf,
};

static STATIC_PROF: PipelineProfiler<4> = PipelineProfiler::new(33_333);

struct MockClock(Cell<u32>);

impl StageClock for MockClock {
    fn now_us(&self) -> u32 {
        self.0.get()
    }
}

#[test]
fn pipeline_profiler_computes_breakdown_stacked_bars_and_hud_with_zero_alloc() {
    assert_eq!(size_of::<StageBreakdownEntry>(), 16);
    assert_eq!(size_of::<PipelineProfiler<4>>(), 68);
    assert_eq!(STATIC_PROF.stage_count(), 4);
    assert_eq!(STATIC_PROF.target_us(), 33_333);
    assert_eq!(STATIC_PROF.bottleneck(), None);

    const LABELS: [&str; 4] = ["CSI", "ISP", "DET", "HUD"];
    const COLORS: [u16; 4] = [0x07E0, 0x001F, 0xF800, 0xFFE0];

    let mut prof = PipelineProfiler::<4>::new(50_000);
    let mut hud = StrBuf::<96>::new();
    let mut hud_max = StrBuf::<128>::new();
    let mut hud_fb = StrBuf::<96>::new();
    let mut hud_short = StrBuf::<12>::new();

    let ((breakdown, segs, pm_segs, widths, ok_hud, ok_max, ok_fb, ok_short), allocated) =
        counted(|| {
            // 10 frames: CSI=500, ISP=26_100, DET=21_400, HUD=11_200 (total=59_200 us).
            // Shares: 500/59200=8‰ (1%), 26100/59200=441‰ (44%), 21400/59200=361‰ (36%), 11200/59200=189‰ (19%).
            for _ in 0..9 {
                prof.record_frame(&[500, 26_100, 21_400, 11_200]);
            }
            // Final frame matches averages while pushing ISP max slightly higher to verify max tracking.
            let _ = prof.record_stage(0, 500);
            let _ = prof.record_stage(1, 26_100);
            let _ = prof.record_stage(2, 21_400);
            let _ = prof.record_stage(3, 11_200);
            assert!(!prof.record_stage(4, 999));

            let breakdown = prof.breakdown();
            let segs = prof.stacked_bar_segments(&COLORS);
            let pm_segs = prof.stacked_bar_permille_segments(&COLORS);
            let widths = prof.stacked_bar_widths(240);
            let ok_hud = prof.format_hud(&LABELS, &mut hud);
            let ok_max = prof.format_hud_with_max(&LABELS, &mut hud_max);
            let ok_fb = prof.format_hud(&["CSI", ""], &mut hud_fb);
            let ok_short = prof.format_hud(&LABELS, &mut hud_short);
            (
                breakdown, segs, pm_segs, widths, ok_hud, ok_max, ok_fb, ok_short,
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(prof.total_avg_us(), 59_200);
    assert_eq!(prof.bottleneck(), Some((1, 26_100)));

    assert_eq!(breakdown[0].avg_us, 500);
    assert_eq!(breakdown[0].share_permille, 8);
    assert_eq!(breakdown[0].share_pct(), 1);
    assert_eq!(breakdown[0].budget_share_permille, 10); // 500 / 50_000 = 1.0%
    assert_eq!(breakdown[1].share_permille, 441);
    assert_eq!(breakdown[1].share_pct(), 44);
    assert_eq!(breakdown[1].budget_share_permille, 522); // 26_100 / 50_000 = 52.2%
    assert_eq!(breakdown[2].share_permille, 361);
    assert_eq!(breakdown[2].share_pct(), 36);
    assert_eq!(breakdown[3].share_permille, 189);
    assert_eq!(breakdown[3].share_pct(), 19);

    assert_eq!(prof.stacked_bar_weights(), [500, 26_100, 21_400, 11_200]);
    assert_eq!(
        segs,
        [
            (500, 0x07E0),
            (26_100, 0x001F),
            (21_400, 0xF800),
            (11_200, 0xFFE0),
        ]
    );
    assert_eq!(
        pm_segs,
        [(8, 0x07E0), (441, 0x001F), (361, 0xF800), (189, 0xFFE0)]
    );

    // Stacked bar pixel widths sum exactly to 240 px and keep tiny non-zero stage >= 1 px.
    let total_px: u16 = widths.iter().sum();
    assert_eq!(total_px, 240);
    assert!(widths[0] >= 1);
    assert!(widths[1] > widths[2] && widths[2] > widths[3] && widths[3] > widths[0]);

    assert!(ok_hud);
    assert_eq!(
        hud.as_str(),
        "CSI:0.5(1%) ISP:26.1(44%) DET:21.4(36%) HUD:11.2(19%)"
    );
    assert!(ok_max);
    assert_eq!(
        hud_max.as_str(),
        "CSI:0.5/0.5(1%) ISP:26.1/26.1(44%) DET:21.4/21.4(36%) HUD:11.2/11.2(19%)"
    );
    assert!(ok_fb);
    assert_eq!(
        hud_fb.as_str(),
        "CSI:0.5(1%) S1:26.1(44%) S2:21.4(36%) S3:11.2(19%)"
    );
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Bridge from PipelineBudget + wraparound time_stage + u32 sum-halving resilience.
    let mut budget = PipelineBudget::<2>::new(33_333);
    budget.record_stage(0, 10_000);
    budget.record_stage(1, 20_000);
    let _ = budget.finish_frame();
    let bridged = PipelineProfiler::from_pipeline_budget(&budget);
    assert_eq!(bridged.target_us(), 33_333);
    assert_eq!(bridged.avg_us(0), 10_000);
    assert_eq!(bridged.avg_us(1), 20_000);
    assert_eq!(bridged.budget_shares_permille(), [300, 600]);

    let clk = MockClock(Cell::new(u32::MAX - 100));
    let mut timed = PipelineProfiler::<2>::new(0);
    let out = timed.time_stage(0, &clk, || {
        clk.0.set(clk.0.get().wrapping_add(250));
        42u32
    });
    assert_eq!(out, 42);
    assert_eq!(timed.avg_us(0), 250);
    assert_eq!(timed.max_us(0), 250);

    // Multi-hour u32 sum-halving resilience past u32::MAX.
    for _ in 0..200_000u32 {
        let _ = timed.record_stage(1, 33_333);
    }
    assert_eq!(timed.avg_us(1), 33_333);
    assert_eq!(timed.max_us(1), 33_333);

    timed.reset();
    assert_eq!(timed.total_avg_us(), 0);
    assert_eq!(timed.stacked_bar_widths(240), [0, 0]);
}
