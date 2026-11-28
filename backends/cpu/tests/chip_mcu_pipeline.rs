//! End-to-end tests for zero-alloc `#![no_std]` compiled MCU pipeline runtime, atomic
//! frame-boundary hot-reconfiguration (`HotReconfigTable` / `PATCH /v1/pipelines/{id}`), and
//! fixed-window per-stage microsecond profiling (`AVG / P50 / P90 / P99 / MAX`, omitting `min`).

use core::cell::Cell;

use daedalus_cpu::chip::{
    DEFAULT_MCU_PIPELINE_STAGES, FrameExecOutcome, HotReconfigTable, McuPipelineConfig,
    McuPipelinePlan, McuPipelineRunner, McuStageDesc, McuStageKind, PipelineConfigError,
    PipelineConfigPatch, PipelinePlanFull, StageClock, StageExecError, StageId, StageWindow,
    StrBuf, WindowStageProfiler, parse_patch_pipeline_path,
};

struct StepClock {
    now_us: Cell<u32>,
}

impl StepClock {
    const fn new(start_us: u32) -> Self {
        Self {
            now_us: Cell::new(start_us),
        }
    }

    fn advance(&self, delta_us: u32) {
        self.now_us.set(self.now_us.get().wrapping_add(delta_us));
    }
}

impl StageClock for StepClock {
    fn now_us(&self) -> u32 {
        self.now_us.get()
    }
}

#[test]
fn mcu_pipeline_plan_hot_reconfig_and_frame_boundary_execution_are_zero_alloc() {
    // 1. Default 6-stage vision pipeline descriptor.
    let plan = McuPipelinePlan::default_vision(7, 16_667);
    assert_eq!(plan.id, 7);
    assert_eq!(plan.target_us, 16_667);
    assert_eq!(plan.len(), DEFAULT_MCU_PIPELINE_STAGES);
    let kinds: Vec<McuStageKind> = plan.stages().iter().map(|s| s.kind).collect();
    assert_eq!(
        kinds,
        vec![
            McuStageKind::Capture,
            McuStageKind::Isp,
            McuStageKind::Detect,
            McuStageKind::PoseFilter,
            McuStageKind::PreviewEncode,
            McuStageKind::Publish,
        ]
    );
    assert_eq!(plan.find_stage(McuStageKind::Detect), Some(2));

    // Custom fixed-capacity plan overflow check.
    let mut small_plan = McuPipelinePlan::<2>::new(1, 10_000);
    assert_eq!(
        small_plan.push_stage(McuStageDesc::enabled(McuStageKind::Capture, 1_000)),
        Ok(0)
    );
    assert_eq!(
        small_plan.push_stage(McuStageDesc::enabled(McuStageKind::Publish, 500)),
        Ok(1)
    );
    assert_eq!(
        small_plan.push_stage(McuStageDesc::enabled(McuStageKind::Detect, 2_000)),
        Err(PipelinePlanFull)
    );

    // Path parser for PATCH /v1/pipelines/{id}.
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/0"), Some(0));
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/7"), Some(7));
    assert_eq!(
        parse_patch_pipeline_path(b"/v1/pipelines/65535"),
        Some(65535)
    );
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/65536"), None);
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/"), None);
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/7/extra"), None);
    assert_eq!(parse_patch_pipeline_path(b"/v1/pipelines/-1"), None);

    // 2. Typed HotReconfigTable & JSON PATCH validation (invalid patches keep generation intact).
    let table = HotReconfigTable::new(McuPipelineConfig::DEFAULT);
    assert_eq!(table.generation(), 0);
    assert_eq!(table.load(), (0, McuPipelineConfig::DEFAULT));

    assert_eq!(
        table.apply_patch_json(br#"{"dictionary":99}"#),
        Err(PipelineConfigError::InvalidDictionary)
    );
    assert_eq!(
        table.apply_patch_json(br#"{"tag_size_mm":0}"#),
        Err(PipelineConfigError::InvalidTagSizeMm)
    );
    assert_eq!(
        table.apply_patch_json(br#"{"min_perimeter_permille":1001}"#),
        Err(PipelineConfigError::InvalidMinPerimeter)
    );
    assert_eq!(
        table.apply_patch_json(br#"{"ar_cubes_max":33}"#),
        Err(PipelineConfigError::InvalidArCubesMax)
    );
    assert_eq!(
        table.apply_patch_json(br#"{"preview_quality":0}"#),
        Err(PipelineConfigError::InvalidPreviewQuality)
    );
    assert_eq!(
        table.apply_patch_json(br#"{"unknown":1}"#),
        Err(PipelineConfigError::UnknownField)
    );
    assert_eq!(
        table.apply_patch_json(br#"not-json"#),
        Err(PipelineConfigError::MalformedPatch)
    );
    assert_eq!(table.generation(), 0);

    // 3. Frame-boundary atomic hot-reconfig + zero-allocation steady-state execution.
    let mut runner = McuPipelineRunner::<6, 16>::new(plan, McuPipelineConfig::DEFAULT);
    let clock = StepClock::new(u32::MAX - 500); // wraparound-safe clock!
    let stage_durations = [1_200u32, 2_400, 6_500, 900, 1_800, 400];

    let ((), allocs) = daedalus_abi::counting::counted(|| {
        // Frame 1: mid-frame PATCH arrives during Detect; all 6 stages still see generation 0!
        let mut seen_dict_f1 = [0u8; 6];
        let out1 = runner
            .run_frame(&table, &clock, |idx, kind, cfg| {
                seen_dict_f1[idx] = cfg.dictionary;
                if kind == McuStageKind::Detect {
                    let (new_gen, next_cfg) = table
                        .apply_patch_json(
                            br#"{"dictionary":3,"tag_size_mm":200,"min_perimeter_permille":65,"ar_cubes_max":8,"preview_quality":85}"#,
                        )
                        .expect("valid mid-frame patch");
                    assert_eq!(new_gen, 1);
                    assert_eq!(next_cfg.dictionary, 3);
                }
                clock.advance(stage_durations[idx]);
                Ok::<(), u8>(())
            })
            .expect("frame 1");
        assert_eq!(seen_dict_f1, [0, 0, 0, 0, 0, 0]);
        match out1 {
            FrameExecOutcome::Executed {
                generation,
                reconfigured,
                total_us,
                stages_run,
                timeline,
            } => {
                assert_eq!(generation, 0);
                assert!(!reconfigured);
                assert_eq!(total_us, 13_200);
                assert_eq!(stages_run, 6);
                assert_eq!(timeline.len(), 6);
                assert_eq!(timeline.stage_ids[0], StageId::Csi);
                assert_eq!(timeline.stage_ids[2], StageId::Detect);
                assert_eq!(timeline.stage_us[2], 6_500);
            }
            other => panic!("expected Executed, got {other:?}"),
        }

        // Frame 2: picks up generation 1 cleanly at the frame boundary!
        let mut seen_cfg_f2 = None;
        let out2 = runner
            .run_frame(&table, &clock, |idx, _kind, cfg| {
                seen_cfg_f2 = Some(*cfg);
                clock.advance(stage_durations[idx] + 200);
                Ok::<(), u8>(())
            })
            .expect("frame 2");
        assert_eq!(
            seen_cfg_f2.unwrap(),
            McuPipelineConfig {
                enabled: true,
                dictionary: 3,
                tag_size_mm: 200,
                min_perimeter_permille: 65,
                ar_cubes_max: 8,
                preview_quality: 85,
            }
        );
        assert!(matches!(
            out2,
            FrameExecOutcome::Executed {
                generation: 1,
                reconfigured: true,
                total_us: 14_400,
                stages_run: 6,
                ..
            }
        ));

        // Disable via PATCH -> Frame 3 is skipped with zero stages executed.
        let (gen2, _) = table
            .apply_patch(&PipelineConfigPatch::EMPTY.with_enabled(false))
            .expect("disable patch");
        assert_eq!(gen2, 2);
        let mut ran_any = false;
        let out3 = runner
            .run_frame(&table, &clock, |_, _, _| {
                ran_any = true;
                Ok::<(), u8>(())
            })
            .expect("frame 3 skipped");
        assert!(!ran_any);
        assert_eq!(
            out3,
            FrameExecOutcome::Skipped {
                generation: 2,
                reconfigured: true,
            }
        );

        // Re-enable and verify stage error reporting.
        let _ = table
            .apply_patch(&PipelineConfigPatch::EMPTY.with_enabled(true))
            .expect("re-enable");
        let err = runner
            .run_frame(&table, &clock, |idx, kind, _| {
                clock.advance(500);
                if kind == McuStageKind::PoseFilter {
                    Err(42u8)
                } else {
                    let _ = idx;
                    Ok(())
                }
            })
            .expect_err("pose stage error");
        assert_eq!(
            err,
            StageExecError {
                stage_index: 3,
                kind: McuStageKind::PoseFilter,
                elapsed_us: 500,
                error: 42,
            }
        );

        // Zero-fmt HUD & status JSON serialization strictly omitting min.
        let mut hud = StrBuf::<96>::new();
        assert!(runner.format_hud(&mut hud));
        assert!(hud.as_str().starts_with("P#7 G3 ON AVG:"));

        let mut json_buf = [0u8; 1536];
        let jn = runner
            .write_status_json_no_std(&mut json_buf)
            .expect("status json");
        let js = core::str::from_utf8(&json_buf[..jn]).expect("utf8");
        assert!(js.contains("\"id\":7,\"target_us\":16667,\"generation\":3,\"reconfig_count\":3"));
        assert!(js.contains("\"dictionary\":3,\"tag_size_mm\":200,\"min_perimeter_permille\":65,\"ar_cubes_max\":8,\"preview_quality\":85"));
        assert!(js.contains("\"name\":\"Capture\""));
        assert!(js.contains("\"name\":\"Publish\""));
        assert!(!js.contains("\"min\""));
        assert!(!js.contains("min_us"));
    });
    assert_eq!(
        allocs, 0,
        "steady-state MCU pipeline execution allocated on heap"
    );
}

#[test]
fn fixed_window_stage_profiler_computes_exact_quantiles_monotonic_max_and_omits_min() {
    let mut prof = WindowStageProfiler::<2, 10>::new();
    // Feed 10 distinct values [1000, 2000, ..., 10000] into stage 0.
    for i in 1..=10u32 {
        assert!(prof.record_stage(0, i * 1_000));
    }
    let st = prof.stage_stats(0).unwrap();
    assert_eq!(st.samples, 10);
    assert_eq!(st.window_count, 10);
    assert_eq!(st.avg_us, 5_500);
    assert_eq!(st.p50_us, 5_000);
    assert_eq!(st.p90_us, 9_000);
    assert_eq!(st.p99_us, 10_000);
    assert_eq!(st.max_us, 10_000);
    assert_eq!(st.lifetime_max_us, 10_000);
    assert!(
        st.p50_us <= st.p90_us
            && st.p90_us <= st.p99_us
            && st.p99_us <= st.max_us
            && st.max_us <= st.lifetime_max_us
    );

    // Feed 10 quieter samples [2000; 10] -> sliding window max drops to 2000 while lifetime_max stays 10000.
    for _ in 0..10 {
        assert!(prof.record_stage(0, 2_000));
    }
    let st2 = prof.stage_stats(0).unwrap();
    assert_eq!(st2.samples, 20);
    assert_eq!(st2.avg_us, 2_000);
    assert_eq!(st2.p50_us, 2_000);
    assert_eq!(st2.p90_us, 2_000);
    assert_eq!(st2.p99_us, 2_000);
    assert_eq!(st2.max_us, 2_000);
    assert_eq!(st2.lifetime_max_us, 10_000);

    // Overflow-safe mean with huge u32 durations (> u32::MAX / 2) using zero u64 division!
    let mut big = StageWindow::<4>::new();
    big.record(3_000_000_000);
    big.record(3_000_000_004);
    big.record(3_000_000_008);
    big.record(3_000_000_012);
    let bs = big.summary();
    assert_eq!(bs.avg_us, 3_000_000_006);
    assert_eq!(bs.max_us, 3_000_000_012);
    assert!(bs.p50_us <= bs.p90_us && bs.p90_us <= bs.p99_us && bs.p99_us <= bs.max_us);
}

#[cfg(feature = "std")]
#[test]
fn hot_reconfig_table_seqlock_is_tear_free_under_concurrent_patches() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    let table = Arc::new(HotReconfigTable::new(McuPipelineConfig::DEFAULT));
    let done = Arc::new(AtomicBool::new(false));

    let t_reader = Arc::clone(&table);
    let d_reader = Arc::clone(&done);
    let reader = thread::spawn(move || {
        let mut last_gen = 0u32;
        let mut reads = 0u64;
        while !d_reader.load(Ordering::Acquire) || t_reader.generation() > last_gen {
            let (generation, cfg) = t_reader.load();
            assert!(generation >= last_gen, "generation moved backwards");
            last_gen = generation;
            // Invariant enforced by writer: tag_size_mm == 100 + dictionary * 10,
            // preview_quality == 50 + dictionary * 3, min_perimeter_permille == 40 + dictionary * 5.
            if generation > 0 {
                let d = u16::from(cfg.dictionary);
                assert_eq!(cfg.tag_size_mm, 100 + d * 10);
                assert_eq!(cfg.preview_quality, 50 + cfg.dictionary * 3);
                assert_eq!(cfg.min_perimeter_permille, 40 + d * 5);
                assert_eq!(cfg.validate(), Ok(()));
            }
            reads += 1;
            if reads > 5_000_000 && d_reader.load(Ordering::Acquire) {
                break;
            }
        }
        last_gen
    });

    const ITERATIONS: u32 = 20_000;
    for i in 1..=ITERATIONS {
        let d = (i % 16) as u8;
        let cfg = McuPipelineConfig {
            enabled: (i & 1) == 0,
            dictionary: d,
            tag_size_mm: 100 + u16::from(d) * 10,
            min_perimeter_permille: 40 + u16::from(d) * 5,
            ar_cubes_max: d,
            preview_quality: 50 + d * 3,
        };
        let next_gen = table.publish(cfg).expect("publish valid config");
        assert_eq!(next_gen, i);
    }
    done.store(true, Ordering::Release);
    let final_gen = reader.join().expect("reader thread");
    assert_eq!(final_gen, ITERATIONS);
}
