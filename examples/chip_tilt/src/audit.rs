//! Bare-metal full-stack observability & concurrency audit harness exercising:
//! `ChipTelemetry<4, 8>` + `ParamTable<4>` + `EpochDispatch` + `TripleSlot` + `StrBuf<96>` +
//! `HealthMonitor<4>` + `DeadlinePacer` with zero heap, zero floats, zero 64-bit division, and
//! zero `core::fmt`.

use core::hint::black_box;

use daedalus_cpu::chip::{
    ChipTelemetry, DeadlinePacer, DeviceContext, EpochDispatch, FaultEvent, HealthMonitor,
    ParamSpec, ParamTable, PollEpoch, Scalar, ScalarKind, StrBuf, TripleSlot, Tunable,
};

/// Integer-only parameter table specs so the audit verifies that integer parameter updates and
/// wire framing link zero soft-float helpers.
pub const AUDIT_PARAM_SPECS: [ParamSpec; 4] = [
    ParamSpec {
        kind: ScalarKind::U8,
        min: Scalar::U8(0),
        max: Scalar::U8(4),
    },
    ParamSpec::full(ScalarKind::U8),
    ParamSpec::full(ScalarKind::U16),
    ParamSpec::full(ScalarKind::Bool),
];

/// Fixed-storage bare-metal observability + concurrency rig (`const fn new()` for `static`).
pub struct AuditRig {
    pub telemetry: ChipTelemetry<4, 8>,
    pub params: ParamTable<4>,
    pub dispatch: EpochDispatch,
    pub mailbox: TripleSlot,
    pub health: HealthMonitor<4>,
    pub pacer: DeadlinePacer,
    back: u8,
    front: u8,
    worker_epoch: u32,
    now_us: u32,
}

impl Default for AuditRig {
    fn default() -> Self {
        Self::new()
    }
}

impl AuditRig {
    pub const fn new() -> Self {
        Self {
            telemetry: ChipTelemetry::with_cadence(33_333, 30, 300),
            params: ParamTable::new(
                &AUDIT_PARAM_SPECS,
                [
                    Scalar::U8(1),
                    Scalar::U8(128),
                    Scalar::U16(1_000),
                    Scalar::Bool(true),
                ],
            ),
            dispatch: EpochDispatch::new(),
            mailbox: TripleSlot::new(),
            health: HealthMonitor::new(100_000),
            pacer: DeadlinePacer::new(33_333),
            back: 0,
            front: 2,
            worker_epoch: 0,
            now_us: 0,
        }
    }

    /// Runs one deterministic bare-metal frame step exercising every primitive and writing both a
    /// HUD line and prioritized wire frames into caller stack buffers.
    #[inline(never)]
    pub fn step(&mut self, tick: u32, tx: &mut [u8; 160], hud: &mut StrBuf<96>) -> usize {
        if tick == 1 {
            self.pacer.arm_at(self.now_us);
        }
        self.now_us = self.now_us.wrapping_add(33_333);

        // 1. Deadline pacer & subsystem health heartbeats.
        let due = self.pacer.poll_due(self.now_us);
        let until = self.pacer.time_until_due_us(self.now_us);
        black_box((due, until));
        let _ = self.health.heartbeat((tick & 3) as usize, self.now_us);
        black_box((
            self.health.ok_mask(self.now_us),
            self.health.stale_mask(self.now_us),
        ));

        // 2. Triple-slot latest-frame handoff (wait-free CAS on CAS targets, exclusive on no-CAS).
        #[cfg(target_has_atomic = "32")]
        {
            let _ = black_box(self.mailbox.publish_with(&mut self.back));
            let _ = black_box(self.mailbox.acquire_latest_with(&mut self.front));
        }
        #[cfg(not(target_has_atomic = "32"))]
        {
            let _ = black_box(self.mailbox.publish_mut(&mut self.back));
            let _ = black_box(self.mailbox.acquire_latest_mut(&mut self.front));
        }

        // 3. EpochDispatch fork-join barrier.
        let _ = self.dispatch.dispatch(1);
        if self.dispatch.poll_epoch(0, &mut self.worker_epoch) == PollEpoch::Run {
            #[cfg(target_has_atomic = "32")]
            self.dispatch.mark_done();
            #[cfg(not(target_has_atomic = "32"))]
            self.dispatch.mark_done_mut();
        }
        self.dispatch.wait_done();

        // 4. ChipTelemetry stage timing, frame accounting, and occasional fault recording.
        let active_us = 18_000 + ((tick & 0x3f) << 6);
        let _ = self.telemetry.record_stage(0, 3_200);
        let _ = self.telemetry.record_stage(1, 5_100);
        let _ = self.telemetry.record_stage(2, 6_400);
        let _ = self
            .telemetry
            .record_stage(3, active_us.saturating_sub(14_700));
        let status = self.telemetry.record_frame(active_us, 33_333);
        black_box(status);
        if (tick & 0x1f) == 0 {
            let _ = self.telemetry.record_fault(
                self.now_us,
                1,
                FaultEvent::SEVERITY_WARN,
                0x0010,
                tick,
            );
        }

        // 5. Live ParamTable dirty update + framed LE patch apply.
        let _ = self.params.set(1, (tick & 0xff) as u8);
        let patch = black_box([0x04_u8, 0x01, 0x01, 0x00, 0x00, 0x00, 0x02, 0x02]);
        let _ = black_box(self.params.apply_param_frame(&patch));

        // 6. Zero-fmt HUD formatting into StrBuf<96> + prioritized wire drain into `tx`.
        let ctx = DeviceContext {
            heap_used_bytes: 0,
            heap_free_bytes: 0,
            uptime_s: tick / 30,
            temp_c_x10: 410,
            cpu_mhz: 160,
            active_cores: 1,
        };
        hud.clear();
        let _ = black_box(self.telemetry.format_hud_line(&ctx, hud));
        black_box(hud.as_str());

        let mut total_written = 0usize;
        while let Some(len) = self
            .telemetry
            .poll_next_wire_frame(&ctx, Some(&mut self.params), tx)
        {
            black_box(&tx[..len]);
            total_written = total_written.saturating_add(len);
        }
        total_written
    }
}
