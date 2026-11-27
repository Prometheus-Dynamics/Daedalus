//! Zero-alloc tests for `RollingLatencyHist<B>` and `BenchSummary` / `run_bench`.

use core::cell::Cell;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    BenchSummary, DeviceStats, FpsMeter, GovernorConfig, GovernorState, PerfTier,
    RollingLatencyHist, StageClock, StrBuf, ThermalGovernor, run_bench, run_bench_with_shift,
};

static STATIC_ROLLING: RollingLatencyHist<14> = RollingLatencyHist::with_base_shift(60, 4);
static STATIC_GOV: ThermalGovernor = ThermalGovernor::new(GovernorConfig::DEFAULT);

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

#[test]
fn thermal_governor_enforces_hysteresis_sustained_misses_and_zero_alloc() {
    assert_eq!(STATIC_GOV.state(), GovernorState::Normal);
    assert_eq!(STATIC_GOV.cadence_divisor(), 1);

    let cfg = GovernorConfig {
        warm_temp_c_x10: 650,
        throttle_temp_c_x10: 750,
        critical_temp_c_x10: 850,
        temp_hysteresis_c_x10: 50,
        warm_misses: 2,
        throttle_misses: 4,
        critical_misses: 6,
        recover_frames: 3,
        divisors: [0, 1, 2, 4], // 0 must clamp safely to 1
    };
    let mut gov = ThermalGovernor::new(cfg);
    let mut hud = StrBuf::<32>::new();

    let ((d_norm, d_warm, d_thrt, d_crit, d_step1, d_step2, d_step3, hud_ok), allocated) =
        counted(|| {
            // Normal below warm threshold (divisor 0 clamps to 1).
            let d_norm = gov.update(550, false);

            // Escalate via temperature: 65.0 C -> Warm, 75.0 C -> Throttle, 86.0 C -> Critical.
            let d_warm = gov.update(650, false);
            let d_thrt = gov.update(750, false);
            let hud_ok = gov.format_hud(&mut hud);
            let d_crit = gov.update(860, false);

            // Hysteresis prevents premature step-down: 80.1 C is still above 85.0 - 5.0 = 80.0 C!
            for _ in 0..5 {
                let d = gov.update(801, false);
                assert_eq!(d.state, GovernorState::Critical);
                assert!(!d.transitioned);
            }

            // Cooling to 80.0 C (850 - 50) requires 3 consecutive on-time frames to step down to Throttle.
            assert!(!gov.update(800, false).transitioned);
            assert!(!gov.update(800, false).transitioned);
            let d_step1 = gov.update(800, false); // Critical -> Throttle

            // Cool to 60.0 C (below both Throttle 70.0 C and Warm 60.0 C hysteresis):
            // steps down one level per 3 clean frames (no sudden jump).
            let _ = gov.update(600, false);
            let _ = gov.update(600, false);
            let d_step2 = gov.update(600, false); // Throttle -> Warm
            let _ = gov.update(600, false);
            let _ = gov.update(600, false);
            let d_step3 = gov.update(600, false); // Warm -> Normal

            (
                d_norm, d_warm, d_thrt, d_crit, d_step1, d_step2, d_step3, hud_ok,
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(
        (d_norm.state, d_norm.cadence_divisor),
        (GovernorState::Normal, 1)
    );
    assert_eq!(
        (d_warm.state, d_warm.cadence_divisor),
        (GovernorState::Warm, 1)
    );
    assert_eq!(
        (d_thrt.state, d_thrt.cadence_divisor),
        (GovernorState::Throttle, 2)
    );
    assert_eq!(d_thrt.recommended_period_us(16_667), 33_334);
    assert_eq!(
        (d_crit.state, d_crit.cadence_divisor),
        (GovernorState::Critical, 4)
    );
    assert_eq!(d_crit.recommended_period_us(16_667), 66_668);
    assert_eq!(
        (d_step1.state, d_step1.transitioned),
        (GovernorState::Throttle, true)
    );
    assert_eq!(
        (d_step2.state, d_step2.transitioned),
        (GovernorState::Warm, true)
    );
    assert_eq!(
        (d_step3.state, d_step3.transitioned),
        (GovernorState::Normal, true)
    );
    assert!(hud_ok);
    assert_eq!(hud.as_str(), "GOV:THRT /2");

    // Sensorless board (TEMP_NA): sustained deadline misses still escalate cleanly and recover.
    gov.reset();
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, true).state,
        GovernorState::Normal
    );
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, true).state,
        GovernorState::Warm
    );
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, true).state,
        GovernorState::Warm
    );
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, true).state,
        GovernorState::Throttle
    );
    // Single on-time frame resets miss streak without immediately dropping Throttle.
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, false).state,
        GovernorState::Throttle
    );
    assert_eq!(gov.miss_streak(), 0);
    // 2 more on-time frames (3 total) step Throttle -> Warm.
    let _ = gov.update(DeviceStats::TEMP_NA, false);
    assert_eq!(
        gov.update(DeviceStats::TEMP_NA, false).state,
        GovernorState::Warm
    );
}
