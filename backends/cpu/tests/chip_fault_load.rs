//! Zero-alloc tests for `CpuLoadMeter` (pure 32-bit integer utilization) and `FaultLog<N>`.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{CpuLoadMeter, StrBuf, ratio_to_permille};

static STATIC_CPU_LOAD: CpuLoadMeter = CpuLoadMeter::new();

#[test]
fn ratio_to_permille_is_pure_u32_rounded_and_overflow_safe() {
    assert_eq!(ratio_to_permille(0, 0), 0);
    assert_eq!(ratio_to_permille(500, 0), 0);
    assert_eq!(ratio_to_permille(0, 33_333), 0);
    assert_eq!(ratio_to_permille(1, 3), 333);
    assert_eq!(ratio_to_permille(2, 3), 667);
    assert_eq!(ratio_to_permille(21_400, 33_333), 642);
    assert_eq!(ratio_to_permille(33_333, 33_333), 1000);
    assert_eq!(ratio_to_permille(50_000, 33_333), 1000);

    // Boundary right at and above 2^22 us (~4.19 s) and up to u32::MAX (no overflow, no u64 div).
    assert_eq!(ratio_to_permille(2_097_151, 4_194_303), 500);
    assert_eq!(ratio_to_permille(4_194_302, 4_194_303), 1000);
    assert_eq!(ratio_to_permille(2_097_152, 4_194_304), 500);
    assert_eq!(ratio_to_permille(4_194_303, 4_194_304), 1000);
    assert_eq!(ratio_to_permille(u32::MAX / 2, u32::MAX), 500);
    assert_eq!(ratio_to_permille(u32::MAX - 1, u32::MAX), 1000);
    assert_eq!(ratio_to_permille(u32::MAX, u32::MAX), 1000);
}

#[test]
fn cpu_load_meter_is_12_bytes_zero_alloc_converges_and_formats_hud() {
    assert_eq!(core::mem::size_of::<CpuLoadMeter>(), 12);
    assert_eq!(STATIC_CPU_LOAD.busy_permille(), 0);
    assert_eq!(STATIC_CPU_LOAD.headroom_permille(), 1000);

    let mut meter = CpuLoadMeter::new();
    let mut hud = StrBuf::<32>::new();

    let ((first, after_zero, peak_seen, final_load, final_headroom, hud_ok), allocated) =
        counted(|| {
            // 21_400 us active out of 33_333 us (30 FPS) -> 642 permille = 64.2%.
            let first = meter.record(21_400, 33_333);
            // Zero period is ignored without corrupting EMA or sample count.
            let after_zero = meter.record(999, 0);
            assert_eq!(meter.samples(), 1);
            assert_eq!(meter.busy_pct_x10(), 642);
            let hud_ok = meter.format_hud(&mut hud);

            // Spike to 100% (overrun) updates peak_permille to 1000.
            let _ = meter.record(40_000, 33_333);
            let peak_seen = meter.peak_permille();

            // Sustained 25.0% load converges smoothly all the way to 250 without stalling.
            for _ in 0..80 {
                let _ = meter.record(2_500, 10_000);
            }
            (
                first,
                after_zero,
                peak_seen,
                meter.busy_permille(),
                meter.headroom_permille(),
                hud_ok,
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(first, 642);
    assert_eq!(after_zero, 642);
    assert_eq!(peak_seen, 1000);
    assert_eq!(final_load, 250);
    assert_eq!(final_headroom, 750);
    assert!(hud_ok);
    assert_eq!(hud.as_str(), "CPU:64.2%");

    meter.clear_peak();
    assert_eq!(meter.peak_permille(), 250);
    meter.reset();
    assert_eq!(meter.samples(), 0);
    assert_eq!(meter.busy_permille(), 0);
    assert_eq!(meter.peak_permille(), 0);
    assert_eq!(meter.last_permille(), 0);
}
