//! Bare-metal size-measurement binary for the tilt-to-threshold/mode graph.

#![cfg_attr(all(target_os = "none", target_arch = "arm"), no_std, no_main)]
#![forbid(unsafe_code)]

#[cfg(all(target_os = "none", target_arch = "arm"))]
mod firmware {
    use core::hint::black_box;

    use daedalus_chip_tilt::Graph;
    use daedalus_cpu::chip::Tunable;
    use panic_halt as _;

    #[cortex_m_rt::entry]
    fn main() -> ! {
        static mut GRAPH: Graph = Graph::new();
        let graph: &'static mut Graph = GRAPH;
        let mut raw: i16 = 0;
        loop {
            raw = black_box(raw.wrapping_add(257));
            let _ = graph.push_accel_x(raw);
            if graph.tick().is_err() {
                cortex_m::asm::bkpt();
            }
            if let Some(threshold) = graph.pop_threshold() {
                black_box(threshold);
            }
            if let Some(mode) = graph.pop_mode() {
                black_box(mode);
            }
            // Batched host update payload (e.g. from serial or TCP bytes topic).
            let msg = black_box([0x01_u8, 0x02, 160, 0x03, 0x02, 2]);
            let _ = black_box(graph.apply_updates(&msg));
        }
    }
}

#[cfg(not(all(target_os = "none", target_arch = "arm")))]
fn main() {}
