//! End-to-end tests for zero-alloc `#![no_std]` `McuDiagRing` flight-recorder ring buffer,
//! freeze-on-critical-fault retention, post-trigger window, and zero-`core::fmt` JSON export.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    DiagFreezePolicy, FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN,
    McuBankRunner, McuCameraFault, McuDiagRing, McuFaultEvent, McuFaultWatchdog,
    McuFaultWatchdogConfig, McuPipelineBank, McuStageBus, McuStageKind, McuStageSnapshot,
    McuWatchdogState, StageClock, write_diag_ring_json_no_std,
};

struct StepClock {
    now: Cell<u32>,
    capture_us: Cell<u32>,
}

impl StepClock {
    fn new(capture_us: u32) -> Self {
        Self {
            now: Cell::new(1_000),
            capture_us: Cell::new(capture_us),
        }
    }

    fn advance(&self, delta: u32) {
        self.now.set(self.now.get().wrapping_add(delta));
    }
}

impl StageClock for StepClock {
    fn now_us(&self) -> u32 {
        self.now.get()
    }
}

#[allow(clippy::too_many_arguments)]
fn step_watched(
    wd: &mut McuFaultWatchdog,
    runner: &mut McuBankRunner<4, 6, 16>,
    bank: &McuPipelineBank<4, 6>,
    clock: &StepClock,
    bus: &mut McuStageBus,
    ring: &mut McuDiagRing<4, 4>,
    seq: u32,
    capture_us: u32,
    healthy: bool,
) -> bool {
    clock.capture_us.set(capture_us);
    bus.begin_frame(seq, clock.now_us());
    let (res, out) = wd.run_watched_frame(
        runner,
        bank,
        clock,
        bus,
        |_slot, _idx, kind, _cfg, b| -> Result<(), u8> {
            match kind {
                McuStageKind::Capture => {
                    clock.advance(clock.capture_us.get());
                    b.width = 640;
                    b.height = 480;
                    b.flags |= McuStageBus::FLAG_FRAME_READY;
                    if healthy {
                        b.set_luma_stats(120, 14, 226, 680);
                    } else {
                        b.set_luma_stats(149, 149, 149, 0);
                    }
                }
                McuStageKind::Isp => {
                    clock.advance(450);
                    b.flags |= McuStageBus::FLAG_ISP_DONE;
                }
                _ => {
                    clock.advance(120);
                    b.flags |= McuStageBus::FLAG_PUBLISHED;
                }
            }
            Ok(())
        },
    );
    assert!(res.is_ok());
    ring.record_bank_frame(runner, bank, seq, &out)
}

#[test]
fn diag_ring_freeze_on_critical_fault_preserves_pre_fault_timings_and_is_zero_alloc() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(1).expect("start apriltag-36h11");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let mut wd = McuFaultWatchdog::new(
        McuFaultWatchdogConfig {
            consecutive_fault_limit: 3,
            recovery_healthy_frames: 5,
            ..McuFaultWatchdogConfig::DEFAULT
        }
        .with_safe_fallback(3),
    );
    let mut ring = McuDiagRing::<4, 4>::new();
    let clock = StepClock::new(3_000);
    let mut bus = McuStageBus::EMPTY;

    let mut frozen_json = [0u8; 8192];
    let mut frozen_json_len = 0usize;
    let mut empty_json = [0u8; 1024];
    let mut empty_json_len = 0usize;

    let ((), allocs) = counted(|| {
        // 1) Six healthy frames: ring capacity is 4, so chronological snapshots keep frame_seq 3..=6.
        for seq in 1..=6u32 {
            assert!(step_watched(
                &mut wd,
                &mut runner,
                &bank,
                &clock,
                &mut bus,
                &mut ring,
                seq,
                3_000,
                true
            ));
        }
        assert!(!ring.is_frozen());
        assert_eq!(ring.fault_len(), 0);
        assert_eq!(ring.snapshot_len(), 4);
        assert_eq!(ring.total_snapshots(), 6);
        assert_eq!(ring.snapshot_at(0).unwrap().seq, 3);
        assert_eq!(ring.snapshot_at(0).unwrap().snapshot.frame_seq, 3);
        assert_eq!(ring.latest_snapshot().unwrap().seq, 6);
        assert_eq!(ring.latest_snapshot().unwrap().snapshot.frame_seq, 6);

        // 2) Three stalled 250 ms blank-green frames: frame 9 trips watchdog into fallback and
        // freezes the diagnostic ring right after recording frame 9's snapshot & triggering fault.
        for seq in 7..=9u32 {
            assert!(step_watched(
                &mut wd,
                &mut runner,
                &bank,
                &clock,
                &mut bus,
                &mut ring,
                seq,
                250_000,
                false
            ));
        }
        assert_eq!(wd.state(), McuWatchdogState::FallbackActive);
        assert!(ring.is_frozen());
        assert_eq!(ring.freeze_trigger_seq(), Some(3));
        assert_eq!(ring.freeze_reason_fault(), McuCameraFault::CsiTimeout);
        assert_eq!(
            ring.freeze_reason_mask(),
            FAULT_BIT_CSI_TIMEOUT | FAULT_BIT_BLANK_FRAME
        );
        assert_eq!(ring.fault_len(), 3);
        assert_eq!(ring.snapshot_len(), 4);
        // Pre-fault frame 6 + fault-moment frames 7, 8, 9 are all preserved chronologically!
        assert_eq!(ring.snapshot_at(0).unwrap().snapshot.frame_seq, 6);
        assert_eq!(ring.snapshot_at(1).unwrap().snapshot.frame_seq, 7);
        assert_eq!(ring.snapshot_at(2).unwrap().snapshot.frame_seq, 8);
        assert_eq!(ring.snapshot_at(3).unwrap().snapshot.frame_seq, 9);

        // 3) Five healthy recovery frames restore apriltag-36h11, while the frozen ring MUST NOT
        // overwrite pre-fault or fault-moment history.
        for seq in 10..=14u32 {
            assert!(!step_watched(
                &mut wd,
                &mut runner,
                &bank,
                &clock,
                &mut bus,
                &mut ring,
                seq,
                3_000,
                true
            ));
        }
        assert_eq!(wd.state(), McuWatchdogState::Healthy);
        assert_eq!(bank.active_slot(), Some(1));
        assert!(ring.is_frozen());
        assert_eq!(ring.dropped_while_frozen_snapshots(), 5);
        assert_eq!(ring.dropped_while_frozen_faults(), 1);
        assert_eq!(ring.snapshot_at(0).unwrap().snapshot.frame_seq, 6);
        assert_eq!(ring.latest_snapshot().unwrap().snapshot.frame_seq, 9);
        assert_eq!(ring.latest_fault().unwrap().event.frame_seq, 9);

        // 4) Serialize frozen flight recorder to JSON with zero allocations.
        frozen_json_len = ring
            .write_diag_ring_json_no_std(&mut frozen_json)
            .expect("serialize frozen ring");

        // 5) Unfreeze preserves stored entries and resumes recording.
        ring.unfreeze();
        assert!(!ring.is_frozen());
        assert_eq!(ring.freeze_trigger_seq(), None);
        assert_eq!(ring.snapshot_len(), 4);
        assert_eq!(ring.fault_len(), 3);
        assert!(step_watched(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            &mut ring,
            15,
            3_000,
            true
        ));
        assert_eq!(ring.latest_snapshot().unwrap().snapshot.frame_seq, 15);
        assert_eq!(ring.latest_snapshot().unwrap().seq, 10);

        // 6) Clear wipes entries and counters cleanly.
        ring.clear();
        assert!(!ring.is_frozen());
        assert_eq!(ring.fault_len(), 0);
        assert_eq!(ring.snapshot_len(), 0);
        assert_eq!(ring.total_faults(), 0);
        assert_eq!(ring.total_snapshots(), 0);
        assert_eq!(ring.dropped_while_frozen_faults(), 0);
        assert_eq!(ring.dropped_while_frozen_snapshots(), 0);
        empty_json_len = write_diag_ring_json_no_std(&ring, &mut empty_json).expect("empty json");
    });

    assert_eq!(allocs, 0, "McuDiagRing hot path must allocate zero bytes");

    let json = core::str::from_utf8(&frozen_json[..frozen_json_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"frozen\":true"));
    assert!(json.contains("\"freeze_trigger_seq\":3"));
    assert!(json.contains("\"freeze_fault\":\"csi_timeout\""));
    assert!(json.contains("\"freeze_fault_mask\":5"));
    assert!(json.contains("\"fault_count\":3"));
    assert!(json.contains("\"dropped_faults_while_frozen\":1"));
    assert!(json.contains("\"snapshot_count\":4"));
    assert!(json.contains("\"dropped_snapshots_while_frozen\":5"));
    assert!(json.contains("\"frame_seq\":6"));
    assert!(json.contains("\"frame_seq\":9"));
    assert!(!json.contains("\"frame_seq\":10"));
    assert!(json.contains("\"avg_us\":"));
    assert!(json.contains("\"p50_us\":"));
    assert!(json.contains("\"p90_us\":"));
    assert!(json.contains("\"p99_us\":"));
    assert!(json.contains("\"max_us\":"));
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");
    assert!(!json.contains("\"min\":"), "must strictly omit min");

    let empty = core::str::from_utf8(&empty_json[..empty_json_len]).expect("valid utf8");
    assert!(empty.contains("\"frozen\":false"));
    assert!(empty.contains("\"freeze_trigger_seq\":null"));
    assert!(empty.contains("\"freeze_fault\":null"));
    assert!(empty.contains("\"faults\":[]"));
    assert!(empty.contains("\"snapshots\":[]"));
}

#[test]
fn diag_ring_immediate_freeze_mask_and_post_trigger_window() {
    let policy = DiagFreezePolicy::DEFAULT
        .with_immediate_mask(FAULT_BIT_DMA_UNDERRUN)
        .with_post_trigger_snapshots(2);
    let mut ring = McuDiagRing::<4, 4>::with_policy(policy);

    let mut snap = McuStageSnapshot::EMPTY;
    snap.frame_seq = 1;
    assert!(ring.push_snapshot(snap));

    // A single degraded DMA underrun arms the 2-snapshot post-trigger window.
    let dma_fault = McuFaultEvent {
        primary_fault: McuCameraFault::DmaUnderrun,
        fault_mask: FAULT_BIT_DMA_UNDERRUN,
        watchdog_state: McuWatchdogState::Degraded,
        active_slot: 0,
        pipeline_id: 0,
        frame_seq: 1,
        dma_underrun_count: 1,
        ..McuFaultEvent::default()
    };
    assert!(ring.push_fault(dma_fault));
    assert!(ring.is_freeze_triggered());
    assert!(!ring.is_frozen());
    assert_eq!(ring.freeze_trigger_seq(), Some(1));
    assert_eq!(ring.freeze_reason_fault(), McuCameraFault::DmaUnderrun);

    // Post-trigger snapshot #1: still recording.
    snap.frame_seq = 2;
    assert!(ring.push_snapshot(snap));
    assert!(!ring.is_frozen());

    // Post-trigger snapshot #2: completes window and locks ring.
    snap.frame_seq = 3;
    assert!(ring.push_snapshot(snap));
    assert!(ring.is_frozen());

    // Further snapshots/faults are dropped without overwriting.
    snap.frame_seq = 4;
    assert!(!ring.push_snapshot(snap));
    assert!(!ring.push_fault(dma_fault));
    assert_eq!(ring.snapshot_len(), 3);
    assert_eq!(ring.latest_snapshot().unwrap().snapshot.frame_seq, 3);
    assert_eq!(ring.dropped_while_frozen_snapshots(), 1);
    assert_eq!(ring.dropped_while_frozen_faults(), 1);

    // Undersized JSON buffer fails cleanly with WebFrameError.
    let mut tiny = [0u8; 32];
    assert!(ring.write_diag_ring_json_no_std(&mut tiny).is_err());

    // Manual freeze & unfreeze works independently of fault triggers.
    ring.clear();
    assert!(!ring.is_frozen());
    ring.freeze();
    assert!(ring.is_frozen());
    assert!(!ring.push_snapshot(snap));
    ring.unfreeze();
    assert!(ring.push_snapshot(snap));
}
