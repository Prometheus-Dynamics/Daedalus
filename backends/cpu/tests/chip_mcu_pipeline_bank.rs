//! End-to-end tests for zero-alloc `#![no_std]` `McuPipelineBank<N>`, `McuStageBus`,
//! `McuBankRunner`, `/v1/pipelines` & `/v1/pipelines/templates` zero-`core::fmt` JSON writers,
//! and CRC-32C binary `McuStageSnapshot` (`0x1B`, `184` B LE).

use core::cell::Cell;

use daedalus_cpu::chip::wire::{TAG_MCU_STAGE_SNAPSHOT, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{
    BankFrameOutcome, DEFAULT_MCU_PIPELINE_BANK_LEN, McuBankRunner, McuPipelineBank,
    McuPipelineRoute, McuStageBus, McuStageKind, McuStageSnapshot, PIPELINE_SLOT_NONE,
    PipelineBankError, PipelineConfigError, StageClock, StrBuf, parse_pipeline_route,
    write_pipeline_templates_json_no_std,
};

struct StepClock(Cell<u32>);

impl StepClock {
    const fn new(start: u32) -> Self {
        Self(Cell::new(start))
    }

    fn advance(&self, delta_us: u32) {
        self.0.set(self.0.get().wrapping_add(delta_us));
    }
}

impl StageClock for StepClock {
    fn now_us(&self) -> u32 {
        self.0.get()
    }
}

#[test]
fn pipeline_bank_switching_stage_bus_json_and_crc32c_snapshot_are_zero_alloc() {
    // 1. REST control route parser.
    assert_eq!(
        parse_pipeline_route(b"GET", b"/v1/pipelines"),
        Some(McuPipelineRoute::List)
    );
    assert_eq!(
        parse_pipeline_route(b"GET", b"/v1/pipelines/templates"),
        Some(McuPipelineRoute::Templates)
    );
    assert_eq!(
        parse_pipeline_route(b"PATCH", b"/v1/pipelines/2"),
        Some(McuPipelineRoute::Patch(2))
    );
    assert_eq!(
        parse_pipeline_route(b"POST", b"/v1/pipelines/3/start"),
        Some(McuPipelineRoute::Start(3))
    );
    assert_eq!(
        parse_pipeline_route(b"POST", b"/v1/pipelines/3/stop"),
        Some(McuPipelineRoute::Stop(3))
    );
    assert_eq!(parse_pipeline_route(b"GET", b"/v1/pipelines/3/start"), None);
    assert_eq!(parse_pipeline_route(b"POST", b"/v1/pipelines/3"), None);
    assert_eq!(
        parse_pipeline_route(b"POST", b"/v1/pipelines/../0/start"),
        None
    );

    // 2. Default 4-profile compiled bank.
    let bank = McuPipelineBank::default_profiles();
    assert_eq!(bank.len(), DEFAULT_MCU_PIPELINE_BANK_LEN);
    assert_eq!(bank.active_slot(), Some(0));
    assert_eq!(bank.slots()[0].slug, "apriltag-16h5");
    assert_eq!(bank.slots()[1].slug, "apriltag-36h11");
    assert_eq!(bank.slots()[2].slug, "dense-64tag");
    assert_eq!(bank.slots()[3].slug, "preview-only");

    // Error checks for unknown IDs and invalid patches.
    assert_eq!(bank.start_by_id(99), Err(PipelineBankError::NotFound));
    assert_eq!(bank.stop_by_id(99), Err(PipelineBankError::NotFound));
    assert_eq!(
        bank.patch_json_by_id(99, br#"{"preview_quality":80}"#),
        Err(PipelineBankError::NotFound)
    );
    assert_eq!(
        bank.patch_json_by_id(1, br#"{"preview_quality":250}"#),
        Err(PipelineBankError::Config(
            PipelineConfigError::InvalidPreviewQuality
        ))
    );

    // 3. Steady-state execution, mid-frame switching, JSON export, and CRC-32C binary snapshot
    //    all allocate ZERO bytes on the heap!
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let clock = StepClock::new(100);
    let mut bus = McuStageBus::EMPTY;

    let ((), allocs) = daedalus_abi::counting::counted(|| {
        // Frame 1 runs slot 0 (apriltag-16h5, 6 stages). Mid-frame, control plane starts slot 3
        // (preview-only) — slot 0 must finish all 6 stages cleanly before slot 3 activates!
        bus.begin_frame(1, clock.now_us());
        let mut f1_slots = [0usize; 6];
        let mut f1_count = 0usize;
        let out1 = runner
            .run_frame(
                &bank,
                &clock,
                &mut bus,
                |slot_idx, stage_idx, kind, cfg, b| {
                    f1_slots[f1_count] = slot_idx;
                    f1_count += 1;
                    match kind {
                        McuStageKind::Capture => {
                            b.width = 640;
                            b.height = 480;
                            b.flags |= McuStageBus::FLAG_FRAME_READY;
                            clock.advance(1_000);
                        }
                        McuStageKind::Isp => {
                            b.mean_luma = 122;
                            b.flags |= McuStageBus::FLAG_ISP_DONE;
                            clock.advance(2_000);
                        }
                        McuStageKind::Detect => {
                            assert_eq!(cfg.dictionary, 0);
                            b.detected_tags = 3;
                            b.flags |= McuStageBus::FLAG_DETECTIONS_READY;
                            // Mid-frame control plane requests switch to preview-only (id=3) & patches it!
                            let (sg, sidx) = bank.start_by_id(3).expect("start preview-only");
                            assert_eq!(sg, 1);
                            assert_eq!(sidx, 3);
                            let (cg, pcfg) = bank
                                .patch_json_by_id(3, br#"{"preview_quality":92}"#)
                                .expect("patch preview-only");
                            assert_eq!(cg, 1);
                            assert_eq!(pcfg.preview_quality, 92);
                            clock.advance(6_000);
                        }
                        McuStageKind::PoseFilter => {
                            b.pose_count = 3;
                            b.primary_tag_id = 12;
                            b.primary_range_mm = 1_450;
                            b.flags |= McuStageBus::FLAG_POSE_VALID;
                            clock.advance(1_100);
                        }
                        McuStageKind::PreviewEncode => {
                            b.preview_bytes = 18_400;
                            b.flags |= McuStageBus::FLAG_PREVIEW_READY;
                            clock.advance(1_500);
                        }
                        McuStageKind::Publish => {
                            b.flags |= McuStageBus::FLAG_PUBLISHED;
                            clock.advance(400);
                        }
                        _ => {
                            let _ = stage_idx;
                        }
                    }
                    Ok::<(), u8>(())
                },
            )
            .expect("frame 1");
        assert_eq!(f1_count, 6);
        assert_eq!(f1_slots, [0, 0, 0, 0, 0, 0]);
        assert_eq!(bus.detected_tags, 3);
        assert_eq!(bus.primary_range_mm, 1_450);
        assert!(matches!(
            out1,
            BankFrameOutcome::Executed {
                slot_index: 0,
                pipeline_id: 0,
                switch_generation: 0,
                switched: false,
                total_us: 12_000,
                stages_run: 6,
                ..
            }
        ));

        // Frame 2 cleanly switches at frame boundary to slot 3 (preview-only: only 4 stages run,
        // Detect & PoseFilter bypassed, preview_quality=92)!
        bus.begin_frame(2, clock.now_us());
        let mut f2_kinds = [McuStageKind::Capture; 4];
        let mut f2_n = 0usize;
        let out2 = runner
            .run_frame(&bank, &clock, &mut bus, |slot_idx, _, kind, cfg, b| {
                assert_eq!(slot_idx, 3);
                assert_eq!(cfg.preview_quality, 92);
                f2_kinds[f2_n] = kind;
                f2_n += 1;
                b.flags |= McuStageBus::FLAG_PUBLISHED;
                clock.advance(1_200);
                Ok::<(), u8>(())
            })
            .expect("frame 2");
        assert_eq!(f2_n, 4);
        assert_eq!(
            f2_kinds,
            [
                McuStageKind::Capture,
                McuStageKind::Isp,
                McuStageKind::PreviewEncode,
                McuStageKind::Publish,
            ]
        );
        assert!(matches!(
            out2,
            BankFrameOutcome::Executed {
                slot_index: 3,
                pipeline_id: 3,
                switch_generation: 1,
                config_generation: 1,
                switched: true,
                reconfigured: true,
                total_us: 4_800,
                stages_run: 4,
                ..
            }
        ));

        // Zero-fmt GET /v1/pipelines & GET /v1/pipelines/templates JSON (strictly omitting min).
        let mut pipelines_buf = [0u8; 8192];
        let pn = runner
            .write_pipelines_json_no_std(&bank, &mut pipelines_buf)
            .expect("write /v1/pipelines json");
        let pjson = core::str::from_utf8(&pipelines_buf[..pn]).expect("utf8");
        assert!(pjson.contains("\"active_id\":3,\"switch_generation\":1,\"switch_count\":1"));
        assert!(pjson.contains("\"slug\":\"apriltag-16h5\""));
        assert!(pjson.contains("\"slug\":\"apriltag-36h11\""));
        assert!(pjson.contains("\"slug\":\"dense-64tag\""));
        assert!(pjson.contains("\"slug\":\"preview-only\""));
        assert!(pjson.contains("\"preview_quality\":92"));
        assert!(!pjson.contains("\"min\""));
        assert!(!pjson.contains("min_us"));

        let mut tpl_buf = [0u8; 4096];
        let tn = write_pipeline_templates_json_no_std(&bank, &mut tpl_buf)
            .expect("write /v1/pipelines/templates json");
        let tjson = core::str::from_utf8(&tpl_buf[..tn]).expect("utf8");
        assert!(tjson.starts_with("{\"templates\":["));
        assert!(tjson.contains("\"template\":\"fiducial-16h5\""));
        assert!(tjson.contains("\"template\":\"fiducial-36h11\""));
        assert!(tjson.contains("\"template\":\"fiducial-dense\""));
        assert!(tjson.contains("\"template\":\"preview-only\""));
        assert!(!tjson.contains("\"min\""));

        // Compact fixed-size CRC-32C binary McuStageSnapshot (0x1B, 184 B LE).
        let snap = McuStageSnapshot::from_bank_runner(&runner, &bank, 42);
        assert_eq!(snap.active_slot, 3);
        assert_eq!(snap.pipeline_id, 3);
        assert_eq!(snap.stage_count, 6);
        assert_eq!(snap.config_generation, 1);
        assert_eq!(snap.frame_seq, 42);
        assert_eq!(snap.frame_avg_us, 4_800);
        assert_eq!(snap.frame_max_us, 4_800);
        assert!(snap.is_running());
        assert!(!snap.is_overrun());
        assert!(snap.stages[0].is_enabled());
        assert!(!snap.stages[2].is_enabled()); // Detect disabled on preview-only
        assert_eq!(snap.stages[0].avg_us, 1_200);

        let mut wire = [0u8; McuStageSnapshot::WIRE_LEN];
        let wn = snap.encode(&mut wire).expect("encode snapshot");
        assert_eq!(wn, 184);
        assert_eq!(wire[0], TAG_MCU_STAGE_SNAPSHOT);
        assert_eq!(wire[1], WIRE_VERSION);
        assert_eq!(McuStageSnapshot::decode(&wire), Ok(snap));

        // Zero-fmt HUD formatting.
        let mut hud = StrBuf::<96>::new();
        assert!(snap.format_hud(&mut hud));
        assert_eq!(hud.as_str(), "SNAP#3 G1 #42 AVG:4.8 P99:4.8 MAX:4.8ms");

        // Stop active pipeline -> Frame 3 becomes Idle without executing any stage.
        let stop_gen = bank.stop_by_id(3).expect("stop preview-only");
        assert_eq!(stop_gen, 2);
        let out3 = runner
            .run_frame(&bank, &clock, &mut bus, |_, _, _, _, _| -> Result<(), u8> {
                panic!("stopped pipeline must not execute stages")
            })
            .expect("frame 3 idle");
        assert_eq!(
            out3,
            BankFrameOutcome::Idle {
                switch_generation: 2,
                active_slot: None,
                switched: true,
            }
        );
        let idle_snap = McuStageSnapshot::from_bank_runner(&runner, &bank, 43);
        assert_eq!(idle_snap.active_slot, PIPELINE_SLOT_NONE);
        let mut idle_hud = StrBuf::<32>::new();
        assert!(idle_snap.format_hud(&mut idle_hud));
        assert_eq!(idle_hud.as_str(), "SNAP:IDLE");
    });
    assert_eq!(
        allocs, 0,
        "steady-state pipeline bank switching/serialization allocated on heap"
    );
}

#[test]
fn mcu_stage_snapshot_crc32c_rejects_any_single_bit_corruption() {
    let bank = McuPipelineBank::default_profiles();
    let mut runner = McuBankRunner::<4, 6, 8>::new(&bank);
    let clock = StepClock::new(0);
    let mut bus = McuStageBus::EMPTY;
    let _ = runner
        .run_frame(&bank, &clock, &mut bus, |_, _, _, _, _| {
            clock.advance(4_000); // 6 * 4ms = 24ms > 16.667ms target -> overrun!
            Ok::<(), u8>(())
        })
        .unwrap();

    let snap = McuStageSnapshot::from_bank_runner(&runner, &bank, 9);
    assert!(snap.is_overrun());
    let mut wire = [0u8; McuStageSnapshot::WIRE_LEN];
    let n = snap.encode(&mut wire).unwrap();
    assert_eq!(n, 184);
    assert_eq!(McuStageSnapshot::decode(&wire), Ok(snap));

    // Flipping any byte across header, payload, or CRC-32C trailer must fail decode.
    for idx in 0..wire.len() {
        let mut bad = wire;
        bad[idx] ^= 0x01;
        assert_eq!(
            McuStageSnapshot::decode(&bad),
            Err(WireError),
            "corruption at byte {idx} was not rejected"
        );
    }
    assert_eq!(McuStageSnapshot::decode(&wire[..183]), Err(WireError));
    let mut small = [0u8; 183];
    assert_eq!(snap.encode(&mut small), Err(WireError));
}

#[cfg(feature = "std")]
#[test]
fn pipeline_bank_concurrent_switching_and_patching_stay_monotonic_and_tear_free() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    let bank = Arc::new(McuPipelineBank::default_profiles());
    let done = Arc::new(AtomicBool::new(false));

    let b_reader = Arc::clone(&bank);
    let d_reader = Arc::clone(&done);
    let reader = thread::spawn(move || {
        let mut runner = McuBankRunner::<4, 6, 8>::new(&b_reader);
        let clock = StepClock::new(0);
        let mut bus = McuStageBus::EMPTY;
        let mut last_switch_gen = 0u32;
        let mut executed = 0u32;
        while !d_reader.load(Ordering::Acquire) {
            bus.begin_frame(executed, clock.now_us());
            let out = runner
                .run_frame(&b_reader, &clock, &mut bus, |slot_idx, _, _, cfg, _| {
                    assert!(slot_idx < 4);
                    assert_eq!(cfg.validate(), Ok(()));
                    clock.advance(250);
                    Ok::<(), u8>(())
                })
                .expect("run_frame");
            let sg = match out {
                BankFrameOutcome::Idle {
                    switch_generation, ..
                } => switch_generation,
                BankFrameOutcome::Executed {
                    switch_generation, ..
                } => {
                    executed += 1;
                    switch_generation
                }
            };
            assert!(sg >= last_switch_gen, "switch generation moved backwards");
            last_switch_gen = sg;
        }
        (last_switch_gen, executed)
    });

    const STEPS: u32 = 5_000;
    for i in 0..STEPS {
        let id = (i % 4) as u16;
        let _ = bank.start_by_id(id).expect("start");
        let q = 40 + (i % 60) as u8;
        let _ = bank
            .patch_by_id(
                id,
                &daedalus_cpu::chip::PipelineConfigPatch::EMPTY.with_preview_quality(q),
            )
            .expect("patch");
        if i % 17 == 0 {
            let _ = bank.stop_by_id(id).expect("stop");
        }
    }
    done.store(true, Ordering::Release);
    let (final_sg, _) = reader.join().expect("reader thread");
    assert!(final_sg <= bank.switch_generation());
}
