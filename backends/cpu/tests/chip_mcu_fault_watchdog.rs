//! End-to-end tests for zero-alloc `#![no_std]` `McuFaultWatchdog`, opt-in safe-profile fallback
//! with hysteresis recovery, `0x1C` CRC-32C `McuFaultEvent`, `FAULT:` serial lines, and JSON.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_MCU_FAULT_EVENT, WireError};
use daedalus_cpu::chip::{
    BankFrameOutcome, FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN,
    FAULT_BIT_ISP_ERROR, FAULT_BIT_SENSOR_ERROR, MAX_WATCHDOG_BACKOFF_US, McuBankRunner,
    McuCameraFault, McuFaultEvent, McuFaultWatchdog, McuFaultWatchdogConfig, McuPipelineBank,
    McuStageBus, McuStageKind, McuWatchdogAction, McuWatchdogState, StageClock, StrBuf,
};

struct ScriptedClock {
    now: Cell<u32>,
    next_capture_us: Cell<u32>,
}

impl ScriptedClock {
    fn new(capture_us: u32) -> Self {
        Self {
            now: Cell::new(1_000),
            next_capture_us: Cell::new(capture_us),
        }
    }

    fn advance(&self, delta: u32) {
        self.now.set(self.now.get().wrapping_add(delta));
    }
}

impl StageClock for ScriptedClock {
    fn now_us(&self) -> u32 {
        self.now.get()
    }
}

#[allow(clippy::too_many_arguments)]
fn run_scripted_frame(
    wd: &mut McuFaultWatchdog,
    runner: &mut McuBankRunner<4, 6, 16>,
    bank: &McuPipelineBank<4, 6>,
    clock: &ScriptedClock,
    bus: &mut McuStageBus,
    seq: u32,
    capture_us: u32,
    min_luma: u8,
    max_luma: u8,
    luma_var: u16,
    isp_err: u32,
    dma_underrun: u16,
    sensor_err: u16,
    fail_capture: bool,
) -> (
    Result<BankFrameOutcome, daedalus_cpu::chip::StageExecError<u8>>,
    daedalus_cpu::chip::McuWatchdogOutcome,
) {
    clock.next_capture_us.set(capture_us);
    bus.begin_frame(seq, clock.now_us());
    wd.run_watched_frame(
        runner,
        bank,
        clock,
        bus,
        |_slot, _idx, kind, _cfg, b| -> Result<(), u8> {
            match kind {
                McuStageKind::Capture => {
                    clock.advance(clock.next_capture_us.get());
                    b.width = 640;
                    b.height = 480;
                    b.dma_underrun_count = dma_underrun;
                    b.sensor_error_code = sensor_err;
                    if fail_capture {
                        return Err(42);
                    }
                    b.flags |= McuStageBus::FLAG_FRAME_READY;
                    b.set_luma_stats(
                        ((u16::from(min_luma) + u16::from(max_luma)) / 2) as u8,
                        min_luma,
                        max_luma,
                        luma_var,
                    );
                }
                McuStageKind::Isp => {
                    clock.advance(400);
                    b.isp_error_mask = isp_err;
                    b.flags |= McuStageBus::FLAG_ISP_DONE;
                }
                _ => {
                    clock.advance(150);
                    b.flags |= McuStageBus::FLAG_PUBLISHED;
                }
            }
            Ok(())
        },
    )
}

#[test]
fn watchdog_catches_all_five_camera_faults_and_runs_zero_alloc() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(2).expect("start apriltag-36h11");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let mut wd = McuFaultWatchdog::new(McuFaultWatchdogConfig {
        consecutive_fault_limit: 10,
        ..McuFaultWatchdogConfig::DEFAULT
    });
    let clock = ScriptedClock::new(2_500);
    let mut bus = McuStageBus::EMPTY;

    let mut json_buf = [0u8; 1024];
    let mut json_len = 0usize;
    let mut line_buf = StrBuf::<256>::new();
    let mut wire_buf = [0u8; McuFaultEvent::WIRE_LEN];
    let mut decoded_ev = McuFaultEvent::default();

    let ((), allocs) = counted(|| {
        // 1) Healthy frame: no fault, no event emitted.
        let (res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            1,
            3_000,
            12,
            224,
            640,
            0,
            0,
            0,
            false,
        );
        assert!(res.is_ok());
        assert_eq!(out.fault_mask, 0);
        assert_eq!(out.primary_fault, McuCameraFault::None);
        assert_eq!(out.state, McuWatchdogState::Healthy);
        assert_eq!(out.action, McuWatchdogAction::None);
        assert!(out.event.is_none());

        // 2) Stalled 250 ms capture producing a flat green frame (luma 149..149, var=0).
        let (res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            2,
            250_000,
            149,
            149,
            0,
            0,
            0,
            0,
            false,
        );
        assert!(res.is_ok());
        assert_eq!(
            out.fault_mask,
            FAULT_BIT_CSI_TIMEOUT | FAULT_BIT_BLANK_FRAME
        );
        assert_eq!(out.primary_fault, McuCameraFault::CsiTimeout);
        assert_eq!(out.state, McuWatchdogState::Degraded);
        let ev = out.event.expect("fault event emitted");
        assert_eq!(ev.capture_elapsed_us, 250_000);
        assert_eq!(ev.min_luma, 149);
        assert_eq!(ev.max_luma, 149);
        assert_eq!(ev.luma_variance, 0);

        let n = ev.encode(&mut wire_buf).expect("encode 0x1C");
        assert_eq!(n, McuFaultEvent::WIRE_LEN);
        assert_eq!(wire_buf[0], TAG_MCU_FAULT_EVENT);
        decoded_ev = McuFaultEvent::decode(&wire_buf).expect("decode 0x1C");
        assert_eq!(decoded_ev, ev);
        assert!(ev.format_fault_line(&mut line_buf));

        // 3) ISP error alone.
        let (_res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            3,
            4_000,
            20,
            210,
            500,
            0x00A5_0001,
            0,
            0,
            false,
        );
        assert_eq!(out.fault_mask, FAULT_BIT_ISP_ERROR);
        assert_eq!(out.primary_fault, McuCameraFault::IspError);

        // 4) Blank black frame alone (min==max==0, var==0).
        let (_res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            4,
            4_000,
            0,
            0,
            0,
            0,
            0,
            0,
            false,
        );
        assert_eq!(out.fault_mask, FAULT_BIT_BLANK_FRAME);
        assert_eq!(out.primary_fault, McuCameraFault::BlankFrame);

        // 5) DMA underrun alone.
        let (_res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            5,
            4_000,
            15,
            220,
            480,
            0,
            2,
            0,
            false,
        );
        assert_eq!(out.fault_mask, FAULT_BIT_DMA_UNDERRUN);
        assert_eq!(out.primary_fault, McuCameraFault::DmaUnderrun);

        // 6) Sensor error via hard capture stage failure.
        let (res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            6,
            4_000,
            15,
            220,
            480,
            0,
            0,
            7,
            true,
        );
        assert!(res.is_err());
        assert_eq!(out.fault_mask, FAULT_BIT_SENSOR_ERROR);
        assert_eq!(out.primary_fault, McuCameraFault::SensorError);
        let ev = out.event.expect("sensor error event");
        assert_ne!(ev.flags & McuFaultEvent::FLAG_STAGE_EXEC_ERR, 0);

        json_len = wd
            .write_health_json_no_std(&mut json_buf)
            .expect("write health json");
    });

    assert_eq!(allocs, 0, "watchdog hot path must allocate zero bytes");
    assert_eq!(decoded_ev.primary_fault, McuCameraFault::CsiTimeout);

    let line = line_buf.as_str();
    assert!(line.starts_with("FAULT: kind=csi_timeout mask=0x05 state=degraded "));
    assert!(line.contains("pipe=2 seq=2 cap_us=250000"));
    assert!(line.contains("luma=149..149 var=0"));

    let json_str = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8 json");
    assert!(json_str.starts_with('{') && json_str.ends_with('}'));
    assert!(json_str.contains("\"healthy\":false"));
    assert!(json_str.contains("\"state\":\"degraded\""));
    assert!(json_str.contains("\"fault\":\"sensor_error\""));
    assert!(json_str.contains("\"faults\":[\"sensor_error\"]"));
    assert!(json_str.contains("\"total_faults\":5"));
    assert!(json_str.contains(
        "\"counts\":{\"csi_timeout\":1,\"isp_error\":1,\"blank_frame\":2,\"dma_underrun\":1,\"sensor_error\":1}"
    ));
}

#[test]
fn watchdog_default_never_switches_and_opt_in_fallback_recovers_with_hysteresis() {
    let bank = McuPipelineBank::default_profiles();
    bank.start_by_id(0).expect("start apriltag-16h5 (id=0)");
    let mut runner = McuBankRunner::<4, 6, 16>::new(&bank);
    let clock = ScriptedClock::new(3_000);
    let mut bus = McuStageBus::EMPTY;

    // Part A: default config (no safe_fallback_pipeline_id) trips loudly, caps backoff at 8 s,
    // and NEVER switches or turns off the active pipeline.
    let mut default_wd = McuFaultWatchdog::new(McuFaultWatchdogConfig::DEFAULT);
    for seq in 1..=20u32 {
        let (_res, out) = run_scripted_frame(
            &mut default_wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            seq,
            250_000,
            149,
            149,
            0,
            0,
            0,
            0,
            false,
        );
        if seq < 3 {
            assert_eq!(out.state, McuWatchdogState::Degraded);
        } else if seq == 3 {
            assert_eq!(out.state, McuWatchdogState::Tripped);
            assert!(matches!(out.action, McuWatchdogAction::Tripped { .. }));
        } else {
            assert_eq!(out.state, McuWatchdogState::Tripped);
        }
        assert!(default_wd.backoff_us() <= MAX_WATCHDOG_BACKOFF_US);
    }
    assert_eq!(default_wd.backoff_us(), MAX_WATCHDOG_BACKOFF_US);
    assert_eq!(
        bank.active_slot(),
        Some(0),
        "default watchdog must not switch"
    );

    // Part B: opt-in safe fallback to slot 3 (`preview-only`, pipeline_id = 3), starting from
    // pipeline_id = 0 (`apriltag-16h5`) to prove id=0 is saved and restored cleanly.
    let mut wd = McuFaultWatchdog::new(
        McuFaultWatchdogConfig {
            consecutive_fault_limit: 3,
            recovery_healthy_frames: 5,
            ..McuFaultWatchdogConfig::DEFAULT
        }
        .with_safe_fallback(3),
    );

    // 3 consecutive stalled blank frames trigger fallback to preview-only (id 3).
    for seq in 21..=23u32 {
        let (_res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            seq,
            250_000,
            149,
            149,
            0,
            0,
            0,
            0,
            false,
        );
        if seq < 23 {
            assert_eq!(out.state, McuWatchdogState::Degraded);
            assert_eq!(bank.active_slot(), Some(0));
        } else {
            assert_eq!(out.state, McuWatchdogState::FallbackActive);
            assert_eq!(
                out.action,
                McuWatchdogAction::SwitchedToSafeFallback {
                    from_pipeline_id: 0,
                    to_pipeline_id: 3,
                    primary: McuCameraFault::CsiTimeout,
                    mask: FAULT_BIT_CSI_TIMEOUT | FAULT_BIT_BLANK_FRAME,
                }
            );
            let ev = out.event.expect("fallback trigger event");
            assert_ne!(ev.flags & McuFaultEvent::FLAG_FALLBACK_TRIGGERED, 0);
            assert_ne!(ev.flags & McuFaultEvent::FLAG_FALLBACK_ACTIVE, 0);
            assert_eq!(ev.fallback_pipeline_id, 3);
        }
    }
    assert_eq!(bank.active_slot(), Some(3), "bank switched to preview-only");
    assert_eq!(wd.saved_pipeline_id(), Some(0));
    assert_eq!(wd.fallback_triggers(), 1);

    // Hysteresis anti-flap: 4 healthy frames stay in fallback; 1 fault resets healthy streak.
    for seq in 24..=27u32 {
        let (res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            seq,
            4_000,
            16,
            230,
            720,
            0,
            0,
            0,
            false,
        );
        let Ok(BankFrameOutcome::Executed { pipeline_id, .. }) = res else {
            panic!("expected executed frame on safe fallback");
        };
        assert_eq!(pipeline_id, 3);
        assert_eq!(out.state, McuWatchdogState::FallbackActive);
        assert_eq!(out.action, McuWatchdogAction::None);
    }
    assert_eq!(wd.consecutive_healthy(), 4);

    // Single blank frame breaks the recovery streak.
    let (_res, out) = run_scripted_frame(
        &mut wd,
        &mut runner,
        &bank,
        &clock,
        &mut bus,
        28,
        4_000,
        149,
        149,
        0,
        0,
        0,
        0,
        false,
    );
    assert_eq!(out.state, McuWatchdogState::FallbackActive);
    assert_eq!(wd.consecutive_healthy(), 0);

    // Idle frame (bank stopped) must NOT advance healthy recovery streak.
    bank.stop_all();
    let (res, out) = run_scripted_frame(
        &mut wd,
        &mut runner,
        &bank,
        &clock,
        &mut bus,
        29,
        4_000,
        16,
        230,
        720,
        0,
        0,
        0,
        false,
    );
    assert!(matches!(res, Ok(BankFrameOutcome::Idle { .. })));
    assert_eq!(out.action, McuWatchdogAction::None);
    assert_eq!(wd.consecutive_healthy(), 0);
    bank.start_by_id(3).expect("resume safe fallback");

    // 5 consecutive healthy frames cleanly recover back to primary pipeline (id 0).
    for seq in 30..=34u32 {
        let (_res, out) = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            seq,
            4_000,
            16,
            230,
            720,
            0,
            0,
            0,
            false,
        );
        if seq < 34 {
            assert_eq!(out.state, McuWatchdogState::FallbackActive);
        } else {
            assert_eq!(out.state, McuWatchdogState::Healthy);
            assert_eq!(
                out.action,
                McuWatchdogAction::RecoveredToPrimary {
                    from_pipeline_id: 3,
                    to_pipeline_id: 0,
                }
            );
            let ev = out.event.expect("recovery event");
            assert_ne!(ev.flags & McuFaultEvent::FLAG_RECOVERED, 0);
        }
    }
    assert_eq!(
        bank.active_slot(),
        Some(0),
        "primary apriltag-16h5 restored"
    );
    assert_eq!(wd.backoff_us(), 0);
    assert_eq!(wd.recoveries(), 1);
    assert_eq!(wd.saved_pipeline_id(), None);

    // Verify JSON reports healthy + null fault after recovery.
    let mut json_buf = [0u8; 1024];
    let n = wd.write_health_json_no_std(&mut json_buf).expect("json");
    let json_str = core::str::from_utf8(&json_buf[..n]).expect("valid utf8 json");
    assert!(json_str.starts_with('{') && json_str.ends_with('}'));
    assert!(json_str.contains("\"healthy\":true"));
    assert!(json_str.contains("\"state\":\"healthy\""));
    assert!(json_str.contains("\"fault\":null"));
    assert!(json_str.contains("\"faults\":[]"));
    assert!(json_str.contains("\"active_pipeline_id\":0"));
    assert!(json_str.contains("\"saved_pipeline_id\":null"));
    assert!(json_str.contains("\"recoveries\":1"));

    // Manual operator override during fallback: force_recover restores immediately.
    for seq in 35..=37u32 {
        let _ = run_scripted_frame(
            &mut wd,
            &mut runner,
            &bank,
            &clock,
            &mut bus,
            seq,
            250_000,
            0,
            0,
            0,
            0,
            0,
            0,
            false,
        );
    }
    assert_eq!(wd.state(), McuWatchdogState::FallbackActive);
    assert_eq!(
        wd.force_recover(&bank),
        McuWatchdogAction::RecoveredToPrimary {
            from_pipeline_id: 3,
            to_pipeline_id: 0,
        }
    );
    assert_eq!(wd.state(), McuWatchdogState::Healthy);
    assert_eq!(bank.active_slot(), Some(0));
}

#[test]
fn fault_event_crc32c_rejects_any_single_bit_corruption() {
    let ev = McuFaultEvent {
        primary_fault: McuCameraFault::CsiTimeout,
        fault_mask: FAULT_BIT_CSI_TIMEOUT | FAULT_BIT_BLANK_FRAME,
        watchdog_state: McuWatchdogState::FallbackActive,
        active_slot: 1,
        pipeline_id: 2,
        frame_seq: 99,
        capture_elapsed_us: 251_234,
        isp_error_mask: 0x0000_0040,
        min_luma: 149,
        max_luma: 149,
        luma_variance: 0,
        dma_underrun_count: 1,
        sensor_error_code: 3,
        consecutive_faults: 3,
        consecutive_healthy: 0,
        total_faults: 12,
        backoff_us: 1_000_000,
        fallback_pipeline_id: 4,
        flags: McuFaultEvent::FLAG_FALLBACK_ACTIVE | McuFaultEvent::FLAG_FALLBACK_TRIGGERED,
    };

    let mut wire = [0u8; McuFaultEvent::WIRE_LEN];
    assert_eq!(ev.encode(&mut wire).unwrap(), McuFaultEvent::WIRE_LEN);
    assert_eq!(McuFaultEvent::decode(&wire).unwrap(), ev);

    // Flip every single bit across all 48 bytes (384 mutations): every single one must fail CRC.
    for byte_idx in 0..McuFaultEvent::WIRE_LEN {
        for bit in 0..8u8 {
            let mut corrupted = wire;
            corrupted[byte_idx] ^= 1 << bit;
            assert_eq!(
                McuFaultEvent::decode(&corrupted),
                Err(WireError),
                "CRC-32C missed flip at byte {byte_idx} bit {bit}"
            );
        }
    }

    // Truncated / oversized frames fail cleanly.
    assert_eq!(McuFaultEvent::decode(&wire[..47]), Err(WireError));
    let mut big = [0u8; 49];
    big[..48].copy_from_slice(&wire);
    assert_eq!(McuFaultEvent::decode(&big), Err(WireError));
    assert_eq!(ev.encode(&mut wire[..47]), Err(WireError));
}
