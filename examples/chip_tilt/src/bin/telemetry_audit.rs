//! Bare-metal size and symbol-cleanliness measurement binary exercising the full observability
//! and concurrency stack (`ChipTelemetry<4, 8>`, `ParamTable<4>`, `EpochDispatch`, `TripleSlot`,
//! `StrBuf<96>`, `HealthMonitor<4>`, `DeadlinePacer`).

#![cfg_attr(all(target_os = "none", target_arch = "arm"), no_std, no_main)]
#![forbid(unsafe_code)]

#[cfg(all(target_os = "none", target_arch = "arm"))]
mod firmware {
    use core::hint::black_box;

    use daedalus_chip_tilt::audit::AuditRig;
    use daedalus_cpu::chip::StrBuf;
    use panic_halt as _;

    #[cortex_m_rt::entry]
    fn main() -> ! {
        static mut RIG: AuditRig = AuditRig::new();
        let rig: &'static mut AuditRig = RIG;
        let mut tx = [0u8; 160];
        let mut hud = StrBuf::<96>::new();
        let mut tick: u32 = 0;
        loop {
            tick = black_box(tick.wrapping_add(1));
            let written = rig.step(tick, &mut tx, &mut hud);
            black_box(written);
        }
    }
}

#[cfg(not(all(target_os = "none", target_arch = "arm")))]
fn main() {}
