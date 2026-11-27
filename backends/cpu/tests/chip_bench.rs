//! Zero-alloc tests for `RollingLatencyHist<B>` and `BenchSummary` / `run_bench`.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    BenchSummary, DeviceStats, FpsMeter, PerfTier, RollingLatencyHist, StageClock, StrBuf,
    run_bench, run_bench_with_shift,
};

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

struct MockBenchClock {
    now_us: Cell<u32>,
}

impl MockBenchClock {
    const fn new(start_us: u32) -> Self {
        Self {
            now_us: Cell::new(start_us),
        }
    }

    fn advance(&self, dt_us: u32) {
        self.now_us.set(self.now_us.get().wrapping_add(dt_us));
    }
}

impl StageClock for MockBenchClock {
    fn now_us(&self) -> u32 {
        self.now_us.get()
    }
}

#[test]
fn run_bench_measures_warmup_wraparound_percentiles_tiers_and_formats_report_with_zero_alloc() {
    assert_eq!(core::mem::size_of::<BenchSummary>(), 28);
    assert_eq!(BenchSummary::EMPTY.iters, 0);

    const LADDER: [PerfTier; 3] = [
        PerfTier::new(640, 480, 120), // <= 8_333 us
        PerfTier::new(640, 480, 60),  // <= 16_666 us
        PerfTier::new(640, 480, 30),  // <= 33_333 us
    ];

    // Start clock right near u32::MAX so measured iterations wrap across 0.
    let clock = MockBenchClock::new(u32::MAX - 50_000);
    let mut call_idx = 0u32;
    let mut report = StrBuf::<96>::new();
    let mut unlabeled = StrBuf::<96>::new();

    let ((summary, fine, report_ok, unlabeled_ok, calls), allocated) = counted(|| {
        // 5 warmup calls (slow 50 ms init spikes — must NOT pollute measured stats)
        // + 20 timed calls: 18 @ 8_000 us + 1 @ 16_000 us + 1 @ 20_000 us
        // Sum = 144_000 + 16_000 + 20_000 = 180_000 -> avg = 9_000 us (~111.1 FPS).
        let summary = run_bench(&clock, 5, 20, || {
            call_idx += 1;
            let dt = if call_idx <= 5 {
                50_000 // warmup spike, excluded
            } else if call_idx == 24 {
                16_000
            } else if call_idx == 25 {
                20_000
            } else {
                8_000
            };
            clock.advance(dt);
        });
        let report_ok = summary.format_report("sobel", &mut report);
        let unlabeled_ok = summary.format_report("", &mut unlabeled);

        // Explicit fine shift (base_shift = 0 -> 1 us buckets) for fast sub-10 us kernel.
        let fine_clock = MockBenchClock::new(0);
        let fine = run_bench_with_shift(&fine_clock, 0, 2, 10, || {
            fine_clock.advance(5);
        });
        (summary, fine, report_ok, unlabeled_ok, call_idx)
    });

    assert_eq!(allocated, 0);
    assert_eq!(calls, 25);
    assert_eq!(summary.iters, 20);
    assert_eq!(summary.avg_us, 9_000);
    assert_eq!(summary.p50_us, 8_192);
    assert_eq!(summary.p90_us, 8_192);
    assert_eq!(summary.p99_us, 32_768);
    assert_eq!(summary.max_us, 20_000);
    assert_eq!(summary.fps_x10, 1111);

    // Tier ladder: avg (9_000 us) meets 60 FPS; p90 (8_192 us) meets 120 FPS; p99 (32_768 us) meets 30 FPS!
    assert_eq!(
        summary.highest_met(&LADDER, 640, 480),
        Some(PerfTier::new(640, 480, 60))
    );
    assert_eq!(
        summary.highest_met_p90(&LADDER, 640, 480),
        Some(PerfTier::new(640, 480, 120))
    );
    assert_eq!(
        summary.highest_met_p99(&LADDER, 640, 480),
        Some(PerfTier::new(640, 480, 30))
    );

    assert!(report_ok);
    assert_eq!(
        report.as_str(),
        "sobel: 111.1 FPS AVG:9.0 P50:8.2 P90:8.2 P99:32.8 MAX:20.0ms (n=20)"
    );
    assert!(unlabeled_ok);
    assert_eq!(
        unlabeled.as_str(),
        "111.1 FPS AVG:9.0 P50:8.2 P90:8.2 P99:32.8 MAX:20.0ms (n=20)"
    );

    assert_eq!(fine.iters, 10);
    assert_eq!(fine.avg_us, 5);
    assert_eq!(fine.p50_us, 8);
    assert_eq!(fine.max_us, 5);

    // Zero measured iterations returns BenchSummary::EMPTY cleanly.
    let zero = run_bench(&clock, 2, 0, || {});
    assert_eq!(zero, BenchSummary::EMPTY);
}
