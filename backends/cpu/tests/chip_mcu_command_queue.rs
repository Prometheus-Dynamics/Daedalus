//! Integration tests for `#![no_std]` zero-alloc [`McuCommandQueue`]: typed control commands,
//! setpoint coalescing (`CoalesceAlways` / `CoalesceWhenFull` / `DropWhenFull`), bounded overflow
//! (`dropped_full` / `coalesced`), FIFO `pop_next`, rolling `AVG / P50 / P90 / P99 / MAX`
//! dispatch-latency stats (strictly omitting `min`), `recent_ack(seq)` ring lookup, zero-`core::fmt`
//! JSON export, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CmdAckStatus, CmdEnqueueOutcome, CmdEnqueuePolicy, ControlCmdKind, McuCommandQueue,
    write_command_queue_json,
};

#[test]
fn command_queue_coalesce_fifo_acks_latency_json_and_zero_alloc() {
    let mut q = McuCommandQueue::<4, 8>::new();
    let mut json_buf = [0u8; 1024];
    let mut empty_buf = [0u8; 512];

    let ((empty_len, full_len), allocs) = counted(|| {
        assert!(q.is_empty());
        assert_eq!(q.pop_next(), None);
        assert_eq!(q.recent_ack(1), None);
        let e_n = write_command_queue_json(&q, &mut empty_buf).unwrap();

        // CoalesceAlways: rapid duplicate exposure writes coalesce in place.
        assert_eq!(
            q.push(
                ControlCmdKind::SetExposure {
                    exposure_us: 4_000,
                    gain_q8: 256
                },
                1_000
            ),
            CmdEnqueueOutcome::Enqueued { seq: 1 }
        );
        assert_eq!(
            q.push(
                ControlCmdKind::SetExposure {
                    exposure_us: 8_000,
                    gain_q8: 384
                },
                1_050
            ),
            CmdEnqueueOutcome::Coalesced {
                seq: 2,
                replaced_seq: 1
            }
        );
        assert_eq!(q.len(), 1);

        // Fill remaining 3 slots with distinct commands (including non-coalesceable actions).
        assert_eq!(
            q.push(
                ControlCmdKind::SetAwbMode {
                    mode: 1,
                    gains_q8: [300, 256, 280]
                },
                1_100
            ),
            CmdEnqueueOutcome::Enqueued { seq: 3 }
        );
        assert_eq!(
            q.push(ControlCmdKind::StartCalibSession, 1_200),
            CmdEnqueueOutcome::Enqueued { seq: 4 }
        );
        assert_eq!(
            q.push(ControlCmdKind::ConfirmOtaSlot, 1_300),
            CmdEnqueueOutcome::Enqueued { seq: 5 }
        );
        assert!(q.is_full());

        // While full, another SetAwbMode STILL coalesces instead of dropping!
        assert_eq!(
            q.push(
                ControlCmdKind::SetAwbMode {
                    mode: 2,
                    gains_q8: [320, 256, 260]
                },
                1_350
            ),
            CmdEnqueueOutcome::Coalesced {
                seq: 6,
                replaced_seq: 3
            }
        );

        // While full, a discrete non-coalesceable command drops cleanly -> DroppedFull.
        assert_eq!(
            q.push(ControlCmdKind::ClearFaults, 1_400),
            CmdEnqueueOutcome::DroppedFull
        );

        // FIFO drain verifies latest coalesced payloads & exact ordering.
        let c1 = q.pop_next().unwrap();
        assert_eq!(c1.seq, 2);
        assert_eq!(
            c1.kind,
            ControlCmdKind::SetExposure {
                exposure_us: 8_000,
                gain_q8: 384
            }
        );
        let a1 = q.record_ack_for(&c1, CmdAckStatus::Applied, 1_250, 0);
        assert_eq!(a1.latency_us, 200);

        let c2 = q.pop_next().unwrap();
        assert_eq!(c2.seq, 6);
        assert_eq!(
            c2.kind,
            ControlCmdKind::SetAwbMode {
                mode: 2,
                gains_q8: [320, 256, 260]
            }
        );
        q.record_ack_for(&c2, CmdAckStatus::Clamped, 1_850, 12);

        let c3 = q.pop_next().unwrap();
        assert_eq!(c3.seq, 4);
        assert_eq!(c3.kind, ControlCmdKind::StartCalibSession);
        q.record_ack_for(&c3, CmdAckStatus::Busy, 2_200, 3);

        let c4 = q.pop_next().unwrap();
        assert_eq!(c4.seq, 5);
        assert_eq!(c4.kind, ControlCmdKind::ConfirmOtaSlot);
        q.record_ack_for(&c4, CmdAckStatus::Rejected, 3_300, 7);

        // Exercise remaining ControlCmdKind & CmdAckStatus variants.
        for &(kind, status, lat) in &[
            (
                ControlCmdKind::SetPipelineMode { mode_id: 2 },
                CmdAckStatus::Applied,
                100u32,
            ),
            (
                ControlCmdKind::ResetCalibSession,
                CmdAckStatus::Applied,
                300,
            ),
            (
                ControlCmdKind::TriggerOtaRollback,
                CmdAckStatus::Unsupported,
                400,
            ),
            (
                ControlCmdKind::Custom {
                    code: 42,
                    arg0: 1,
                    arg1: 2,
                },
                CmdAckStatus::Applied,
                500,
            ),
        ] {
            let CmdEnqueueOutcome::Enqueued { seq } = q.push(kind, 5_000) else {
                panic!("expected enqueue");
            };
            let popped = q.pop_next().unwrap();
            assert_eq!(popped.seq, seq);
            q.record_ack(seq, status, lat, 0);
        }

        // Verify recent_ack lookup for active 8-slot ack ring.
        assert_eq!(q.recent_ack(2).unwrap().status, CmdAckStatus::Applied);
        assert_eq!(q.recent_ack(6).unwrap().detail_code, 12);
        assert_eq!(q.recent_ack(5).unwrap().status, CmdAckStatus::Rejected);
        assert_eq!(q.recent_ack(999), None);

        // Verify rolling AVG / P50 / P90 / P99 / MAX over [200, 500, 1000, 2000, 100, 300, 400, 500].
        // Sum = 5000, avg = 625; sorted = [100, 200, 300, 400, 500, 500, 1000, 2000].
        let lat = q.latency_stats();
        assert_eq!(lat.samples, 8);
        assert_eq!(lat.avg_us, 625);
        assert_eq!(lat.p50_us, 400);
        assert_eq!(lat.p90_us, 2_000);
        assert_eq!(lat.max_us, 2_000);

        let snap = q.snapshot();
        assert_eq!(snap.coalesced, 2);
        assert_eq!(snap.dropped_full, 1);
        assert_eq!(snap.acked_total, 8);
        assert_eq!(snap.peak_depth, 4);
        assert_eq!(snap.status_counts, [4, 1, 1, 1, 1]);

        // JSON serialization + undersized buffer error.
        let mut tiny = [0u8; 32];
        assert_eq!(write_command_queue_json(&q, &mut tiny), Err(WebFrameError));
        let f_n = write_command_queue_json(&q, &mut json_buf).unwrap();
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuCommandQueue must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.contains("\"last_ack\":null"));

    let full_json = core::str::from_utf8(&json_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"coalesced\":2,\"dropped_full\":1,\"acked\":8"));
    assert!(full_json.contains("\"status_counts\":{\"applied\":4,\"clamped\":1,\"rejected\":1,\"busy\":1,\"unsupported\":1}"));
    assert!(full_json.contains("\"avg\":625,\"p50\":400,\"p90\":2000,\"p99\":2000,\"max\":2000"));
    assert!(
        !full_json.contains("\"min\"") && !full_json.contains("min_"),
        "JSON must strictly omit any min keys: {full_json}"
    );
}

#[test]
fn command_queue_coalesce_when_full_drop_when_full_and_ack_eviction() {
    // CoalesceWhenFull queues duplicate setpoints while space remains, then coalesces once full.
    let mut q = McuCommandQueue::<2, 2>::with_policy(CmdEnqueuePolicy::CoalesceWhenFull);
    assert_eq!(
        q.push(ControlCmdKind::SetPipelineMode { mode_id: 1 }, 10),
        CmdEnqueueOutcome::Enqueued { seq: 1 }
    );
    assert_eq!(
        q.push(ControlCmdKind::SetPipelineMode { mode_id: 2 }, 20),
        CmdEnqueueOutcome::Enqueued { seq: 2 }
    );
    assert_eq!(
        q.push(ControlCmdKind::SetPipelineMode { mode_id: 3 }, 30),
        CmdEnqueueOutcome::Coalesced {
            seq: 3,
            replaced_seq: 2
        }
    );
    assert_eq!(q.pop_next().unwrap().seq, 1);
    assert_eq!(q.pop_next().unwrap().seq, 3);

    // DropWhenFull never coalesces.
    let mut strict = McuCommandQueue::<1, 2>::with_policy(CmdEnqueuePolicy::DropWhenFull);
    assert_eq!(
        strict.push(ControlCmdKind::SetPipelineMode { mode_id: 1 }, 10),
        CmdEnqueueOutcome::Enqueued { seq: 1 }
    );
    assert_eq!(
        strict.push(ControlCmdKind::SetPipelineMode { mode_id: 2 }, 20),
        CmdEnqueueOutcome::DroppedFull
    );
    assert_eq!(strict.snapshot().dropped_full, 1);
    assert_eq!(strict.snapshot().coalesced, 0);

    // Recent-ack ring evicts oldest ack beyond W=2.
    strict.record_ack(1, CmdAckStatus::Applied, 50, 0);
    strict.record_ack(2, CmdAckStatus::Applied, 60, 0);
    strict.record_ack(3, CmdAckStatus::Applied, 70, 0);
    assert_eq!(strict.recent_ack(1), None);
    assert_eq!(strict.recent_ack(2).unwrap().latency_us, 60);
    assert_eq!(strict.recent_ack(3).unwrap().latency_us, 70);

    strict.reset();
    assert!(strict.is_empty());
    assert_eq!(strict.last_ack(), None);
    assert_eq!(strict.policy(), CmdEnqueuePolicy::DropWhenFull);
}
