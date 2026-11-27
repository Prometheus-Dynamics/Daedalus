//! Zero-alloc tests for `RollingLatencyHist<B>` and `BenchSummary` / `run_bench`.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{DeviceStats, FpsMeter, RollingLatencyHist};

static STATIC_ROLLING: RollingLatencyHist<14> = RollingLatencyHist::with_base_shift(60, 4);

#[test]
fn rolling_latency_hist_rotates_windows_drops_boot_glitches_and_allocates_nothing() {
    assert_eq!(STATIC_ROLLING.window_samples(), 60);
    assert!(!STATIC_ROLLING.has_published());
    assert_eq!(STATIC_ROLLING.avg_us(), 0);
    assert_eq!(STATIC_ROLLING.max_us(), 0);
    assert_eq!(STATIC_ROLLING.lifetime_max_us(), 0);

    // Zero window clamps to 1.
    assert_eq!(RollingLatencyHist::<14>::new(0).window_samples(), 1);

    let mut rolling = RollingLatencyHist::<14>::with_base_shift(10, 4);
    let mut fps = FpsMeter::new();

    let (
        (
            before_swap_avg,
            before_swap_max,
            w1_avg,
            w1_max,
            mid_w2_avg,
            mid_w2_max,
            w2_avg,
            w2_max,
            w2_p50,
            w2_p90,
            w2_p99,
            lifetime_max,
        ),
        allocated,
    ) = counted(|| {
        // Window 1 (10 samples): 1 giant 95 ms boot glitch + 9 normal 16 ms frames.
        assert!(!rolling.record(95_000));
        fps.tick_period(16_667);
        // Before window 1 closes, current() falls back to active so HUD is immediately live!
        let before_swap_avg = rolling.avg_us();
        let before_swap_max = rolling.max_us();
        assert!(!rolling.has_published());

        for i in 1..10u32 {
            let swapped = rolling.record(16_000);
            fps.tick_period(16_667);
            assert_eq!(swapped, i == 9);
        }
        assert!(rolling.has_published());
        assert_eq!(rolling.windows_completed(), 1);
        assert_eq!(rolling.active_count(), 0);
        // Window 1 mean: (95_000 + 9 * 16_000) / 10 = 23_900 us; max = 95_000 us.
        let w1_avg = rolling.avg_us();
        let w1_max = rolling.max_us();

        // Start Window 2 with clean 8 ms frames: mid-window, published stats remain rock-steady
        // (non-flickering) at Window 1's values until all 10 frames complete!
        for _ in 0..5 {
            assert!(!rolling.record(8_000));
        }
        let mid_w2_avg = rolling.avg_us();
        let mid_w2_max = rolling.max_us();

        // Finish Window 2: 4 more @ 8_000 us + 1 @ 12_000 us -> swap clears the 95 ms boot glitch!
        for _ in 0..4 {
            assert!(!rolling.record(8_000));
        }
        assert!(rolling.record(12_000));
        assert_eq!(rolling.windows_completed(), 2);

        // Interop with DeviceStats::from_meters works directly via rolling.current().
        let ds = DeviceStats::from_meters(&fps, rolling.current());
        assert_eq!(ds.avg_us, rolling.avg_us());
        assert_eq!(ds.max_us, rolling.max_us());

        (
            before_swap_avg,
            before_swap_max,
            w1_avg,
            w1_max,
            mid_w2_avg,
            mid_w2_max,
            rolling.avg_us(),
            rolling.max_us(),
            rolling.p50_us(),
            rolling.p90_us(),
            rolling.p99_us(),
            rolling.lifetime_max_us(),
        )
    });

    assert_eq!(allocated, 0);
    assert_eq!(before_swap_avg, 95_000);
    assert_eq!(before_swap_max, 95_000);
    assert_eq!(w1_avg, 23_900);
    assert_eq!(w1_max, 95_000);
    // Rock-steady mid-window (no flicker while Window 2 is filling).
    assert_eq!(mid_w2_avg, 23_900);
    assert_eq!(mid_w2_max, 95_000);
    // Once Window 2 publishes, recent max_us drops cleanly from 95_000 -> 12_000!
    // Mean of 9 * 8_000 + 12_000 = 84_000 / 10 = 8_400 us.
    assert_eq!(w2_avg, 8_400);
    assert_eq!(w2_max, 12_000);
    assert_eq!(w2_p50, 8_192);
    assert_eq!(w2_p90, 8_192);
    assert_eq!(w2_p99, 16_384);
    // Lifetime peak still preserves the 95 ms boot glitch separately!
    assert_eq!(lifetime_max, 95_000);

    // flush() promotes a partial window early; empty flush returns false.
    assert!(!rolling.flush());
    rolling.record(4_000);
    assert!(rolling.flush());
    assert_eq!(rolling.avg_us(), 4_000);
    assert_eq!(rolling.max_us(), 4_000);

    rolling.reset();
    assert!(!rolling.has_published());
    assert_eq!(rolling.avg_us(), 0);
    assert_eq!(rolling.lifetime_max_us(), 0);
}
