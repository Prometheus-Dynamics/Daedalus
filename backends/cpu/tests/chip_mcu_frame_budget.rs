//! End-to-end tests for zero-alloc `#![no_std]` `McuFrameBudgetGuard` real-time deadline
//! admission gating, optional-work shedding, headroom tracking, and zero-`core::fmt` JSON export.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    DEADLINE_30FPS_US, DEADLINE_60FPS_US, DEFAULT_COMMIT_RESERVE_US, McuBankRunner,
    McuFrameBudgetConfig, McuFrameBudgetGuard, McuPipelineBank, McuStageBus, McuStageKind,
    SHED_BIT_CUBES, SHED_BIT_HUD, SHED_BIT_PREVIEW, SHED_BIT_STAGE, StageClock, StrBuf,
    write_frame_budget_json_no_std,
};

struct FakeClock(Cell<u32>);

impl FakeClock {
    fn new(start: u32) -> Self {
        Self(Cell::new(start))
    }

    fn advance(&self, delta: u32) {
        self.0.set(self.0.get().wrapping_add(delta));
    }
}

impl StageClock for FakeClock {
    fn now_us(&self) -> u32 {
        self.0.get()
    }
}

#[test]
fn frame_budget_guard_prevents_vsync_overrun_by_shedding_optional_work_zero_alloc() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(1).expect("start apriltag-36h11");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let mut guard = McuFrameBudgetGuard::for_30fps();
    let clock = FakeClock::new(10_000);
    let mut bus = McuStageBus::EMPTY;

    let mut json_buf = [0u8; 1024];
    let mut json_len = 0usize;
    let mut hud = StrBuf::<128>::new();

    let ((), allocs) = counted(|| {
        for frame in 0..12u32 {
            let burst = frame % 3 == 2; // 4 heavy burst frames, 8 normal frames.
            let detect_us = if burst { 20_000 } else { 8_000 };

            guard.begin_frame_clock(&clock);
            bus.begin_frame(frame + 1, clock.now_us());

            let res = runner.run_frame(
                &bank,
                &clock,
                &mut bus,
                |_slot, _idx, kind, _cfg, b| -> Result<(), u8> {
                    match kind {
                        McuStageKind::Capture => {
                            clock.advance(4_000);
                            b.flags |= McuStageBus::FLAG_FRAME_READY;
                        }
                        McuStageKind::Isp => {
                            clock.advance(3_000);
                            b.flags |= McuStageBus::FLAG_ISP_DONE;
                        }
                        McuStageKind::Detect => {
                            clock.advance(detect_us);
                            b.detected_tags = 12;
                            b.flags |= McuStageBus::FLAG_DETECTIONS_READY;
                        }
                        McuStageKind::PoseFilter => {
                            let elapsed = guard.elapsed_since_start(&clock);
                            let admitted = guard.admit_ar_cubes(elapsed, 12, 400);
                            clock.advance(u32::from(admitted) * 400);
                            b.pose_count = admitted;
                            b.flags |= McuStageBus::FLAG_POSE_VALID;
                        }
                        McuStageKind::PreviewEncode => {
                            let elapsed = guard.elapsed_since_start(&clock);
                            if guard.allow_preview_encode(elapsed, 3_500) {
                                clock.advance(3_500);
                                b.preview_bytes = 18_432;
                                b.flags |= McuStageBus::FLAG_PREVIEW_READY;
                            }
                        }
                        McuStageKind::Publish => {
                            let elapsed = guard.elapsed_since_start(&clock);
                            if guard.allow_hud_card_redraw(elapsed, 2_000) {
                                clock.advance(2_000);
                            }
                            // Mandatory display commit / VSYNC tail (fits inside 2_500 us reserve).
                            clock.advance(2_200);
                            b.flags |= McuStageBus::FLAG_PUBLISHED;
                        }
                        _ => {}
                    }
                    Ok(())
                },
            );
            assert!(res.is_ok());

            let out = guard.finish_frame_clock(&clock);
            assert!(
                out.met_deadline,
                "frame {} exceeded 33.3 ms deadline: {} us",
                frame + 1,
                out.total_us
            );
            assert!(out.total_us <= DEADLINE_30FPS_US);
            assert!(out.headroom_us >= 0);

            if burst {
                // Burst: 27_000 us elapsed -> 3_833 us usable -> 9/12 cubes (3_600 us),
                // preview + HUD shed -> commit 2_200 us -> total 32_800 us <= 33_333 us!
                assert_eq!(out.cubes_admitted, 9);
                assert_eq!(out.cubes_shed, 3);
                assert_eq!(
                    out.shed_mask,
                    SHED_BIT_CUBES | SHED_BIT_PREVIEW | SHED_BIT_HUD
                );
                assert_eq!(out.total_us, 32_800);
                assert_eq!(out.headroom_us, 533);
            } else {
                // Normal: 15_000 + 4_800 + 3_500 + 2_000 + 2_200 = 27_500 us.
                assert_eq!(out.cubes_admitted, 12);
                assert_eq!(out.cubes_shed, 0);
                assert_eq!(out.shed_mask, 0);
                assert_eq!(out.total_us, 27_500);
            }
        }

        assert_eq!(guard.frames_completed(), 12);
        assert_eq!(guard.deadline_hits(), 12);
        assert_eq!(guard.deadline_misses(), 0);
        assert_eq!(guard.deadline_hit_rate_permille(), 1000);
        assert_eq!(guard.max_frame_us(), 32_800);
        assert_eq!(guard.worst_headroom_us(), Some(533));
        assert_eq!(guard.shed_preview_count(), 4);
        assert_eq!(guard.shed_hud_count(), 4);
        assert_eq!(guard.shed_cube_count(), 12);
        assert_eq!(guard.shed_cube_frames(), 4);

        assert!(guard.format_hud(&mut hud));
        json_len = guard
            .write_budget_json_no_std(&mut json_buf)
            .expect("serialize budget json");
    });

    assert_eq!(
        allocs, 0,
        "McuFrameBudgetGuard hot path must allocate zero bytes"
    );

    let hud_str = hud.as_str();
    assert_eq!(
        hud_str,
        "BUDGET 33333us MAX:32800us HEAD:533us HIT:12/12 SHED:p=4,h=4,c=12"
    );

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"frame_deadline_us\":33333"));
    assert!(json.contains("\"commit_reserve_us\":2500"));
    assert!(json.contains("\"usable_budget_us\":30833"));
    assert!(json.contains("\"deadline_hits\":12"));
    assert!(json.contains("\"deadline_misses\":0"));
    assert!(json.contains("\"hit_rate_permille\":1000"));
    assert!(json.contains("\"max_frame_us\":32800"));
    assert!(json.contains("\"worst_headroom_us\":533"));
    assert!(json.contains("\"shed_preview_count\":4"));
    assert!(json.contains("\"shed_hud_count\":4"));
    assert!(json.contains("\"shed_cube_count\":12"));
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");
    assert!(!json.contains("\"min\":"), "must strictly omit min");
}

#[test]
fn frame_budget_guard_60fps_edges_overruns_and_clock_wraparound() {
    let cfg = McuFrameBudgetConfig::from_target_fps(60, DEFAULT_COMMIT_RESERVE_US)
        .with_safety_margin(500);
    assert_eq!(cfg.frame_deadline_us, 16_666);
    assert_eq!(cfg.usable_budget_us(), 13_666);

    assert_eq!(
        McuFrameBudgetConfig::from_target_fps(0, 2_500).frame_deadline_us,
        DEADLINE_30FPS_US
    );

    let mut guard = McuFrameBudgetGuard::for_60fps();
    assert_eq!(guard.config().frame_deadline_us, DEADLINE_60FPS_US);
    assert_eq!(guard.worst_headroom_us(), None);
    assert_eq!(guard.remaining_us(10_000), 4_167);
    assert_eq!(guard.raw_remaining_to_deadline_us(10_000), 6_667);

    // 32-bit wraparound across u32::MAX.
    let clock = FakeClock::new(u32::MAX - 1_000);
    guard.begin_frame_clock(&clock);
    clock.advance(14_000);
    assert_eq!(guard.elapsed_since_start(&clock), 14_000);
    assert!(guard.allow_stage(14_000, 167));
    assert!(!guard.allow_stage(14_000, 168));
    assert_eq!(guard.shed_stage_count(), 1);

    // AR cube edge cases: desired=0, us_per_cube=0, and already past usable budget.
    assert_eq!(guard.admit_ar_cubes(14_000, 0, 500), 0);
    assert_eq!(guard.admit_ar_cubes(14_000, 5, 0), 5);
    assert_eq!(guard.admit_ar_cubes(15_000, 5, 0), 0);
    assert_eq!(guard.shed_cube_count(), 5);

    // Mandatory stage overrun produces negative headroom and increments deadline_misses.
    clock.advance(4_000); // total 18_000 us > 16_667 us -> -1_333 us overrun.
    let out = guard.finish_frame_clock(&clock);
    assert!(!out.met_deadline);
    assert_eq!(out.total_us, 18_000);
    assert_eq!(out.headroom_us, -1_333);
    assert_eq!(out.shed_mask, SHED_BIT_STAGE | SHED_BIT_CUBES);
    assert_eq!(guard.deadline_misses(), 1);
    assert_eq!(guard.deadline_hits(), 0);
    assert_eq!(guard.deadline_hit_rate_permille(), 0);
    assert_eq!(guard.worst_headroom_us(), Some(-1_333));

    let mut json_buf = [0u8; 1024];
    let n = write_frame_budget_json_no_std(&guard, &mut json_buf).expect("json");
    let json = core::str::from_utf8(&json_buf[..n]).expect("utf8");
    assert!(json.contains("\"worst_headroom_us\":-1333"));
    assert!(json.contains("\"last_headroom_us\":-1333"));
    assert!(json.contains("\"deadline_misses\":1"));
    assert!(json.contains("\"shed_stage_count\":1"));

    // Reset clears counters and returns worst_headroom_us to null in JSON.
    guard.reset_counters();
    assert_eq!(guard.frames_completed(), 0);
    assert_eq!(guard.worst_headroom_us(), None);
    let n2 = write_frame_budget_json_no_std(&guard, &mut json_buf).expect("json after reset");
    let json2 = core::str::from_utf8(&json_buf[..n2]).expect("utf8");
    assert!(json2.contains("\"worst_headroom_us\":null"));

    // Undersized buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert!(write_frame_budget_json_no_std(&guard, &mut tiny).is_err());
}
