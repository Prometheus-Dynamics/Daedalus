//! Bare-metal size-measurement binary combining `PipelineBudget<4>` + binary report encoding and
//! `ParamTable<4>` + framed LE patch/snapshot encoding (zero heap, zero floats in budget path).

#![cfg_attr(all(target_os = "none", target_arch = "arm"), no_std, no_main)]
#![forbid(unsafe_code)]

#[cfg(all(target_os = "none", target_arch = "arm"))]
mod firmware {
    use core::hint::black_box;

    use daedalus_chip_tilt::PARAMS;
    use daedalus_cpu::chip::{ParamTable, PipelineBudget, Scalar, Tunable};
    use panic_halt as _;

    #[cortex_m_rt::entry]
    fn main() -> ! {
        static mut BUDGET: PipelineBudget<4> = PipelineBudget::new(33_333);
        static mut PARAMS_TABLE: ParamTable<4> = ParamTable::new(
            &PARAMS,
            [
                Scalar::F32(0.25),
                Scalar::U8(128),
                Scalar::U8(64),
                Scalar::U8(0),
            ],
        );
        let budget: &'static mut PipelineBudget<4> = BUDGET;
        let params: &'static mut ParamTable<4> = PARAMS_TABLE;
        let mut budget_buf = [0u8; PipelineBudget::<4>::WIRE_LEN];
        let mut param_buf = [0u8; ParamTable::<4>::WIRE_FRAME_MAX_LEN];
        let mut tick: u32 = 0;
        loop {
            tick = black_box(tick.wrapping_add(1));
            budget.record_stage(0, 3_000 + (tick & 0xff));
            budget.record_stage(1, 4_500);
            budget.record_stage(2, 11_000 + ((tick & 0x3f) << 7));
            budget.record_stage(3, 2_800);
            let status = budget.finish_frame();
            black_box(status);

            let patch = black_box([0x04_u8, 0x01, 0x01, 0x00, 0x03, 0x00, 0x05, 0x02]);
            let _ = black_box(params.apply_param_frame(&patch));

            if let Ok(len) = budget.encode(&mut budget_buf) {
                black_box(&budget_buf[..len]);
            }
            if let Ok(len) = params.encode_snapshot_frame(&mut param_buf) {
                black_box(&param_buf[..len]);
            }
        }
    }
}

#[cfg(not(all(target_os = "none", target_arch = "arm")))]
fn main() {}
