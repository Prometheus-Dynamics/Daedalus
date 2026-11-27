use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    BenchSummary, ChipTelemetry, DEFAULT_HDR_OCTAVES, DeviceContext, DeviceStats, FpsMeter,
    LogLinearHist, RollingLogLinearHist, SUB_BUCKETS_PER_OCTAVE, StrBuf,
};

static STATIC_HIST: LogLinearHist<16> = LogLinearHist::new();
static STATIC_ROLLING: RollingLogLinearHist<16> = RollingLogLinearHist::new(60);
static STATIC_TEL_HDR: ChipTelemetry<3, 4> = ChipTelemetry::with_cadence(33_333, 30, 0)
    .with_window(60)
    .with_hdr_latency();

fn exact_percentile(sorted: &[u32], pct: u8) -> u32 {
    assert!(!sorted.is_empty());
    let p = usize::from(pct.clamp(1, 100));
    let idx = (sorted.len() * p).div_ceil(100).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

#[test]
fn log_linear_hist_bucket_bounds_and_6_25_pct_error_across_all_octaves() {
    assert_eq!(SUB_BUCKETS_PER_OCTAVE, 8);
    assert_eq!(size_of::<LogLinearHist<16>>(), 280);
    assert_eq!(size_of::<RollingLogLinearHist<16>>(), 576);
    assert_eq!(STATIC_HIST.count(), 0);
    assert_eq!(STATIC_ROLLING.window_samples(), 60);

    let hist = LogLinearHist::<16>::new();
    // Exact 1 us bins for 0..=15.
    for v in 0..=15u32 {
        let (oct, sub) = hist.bucket_of(v);
        assert_eq!(hist.bucket_lower_us(oct, sub), v);
        assert_eq!(hist.bucket_midpoint_us(oct, sub), v);
        assert_eq!(hist.bucket_upper_us(oct, sub), v);
    }

    // Every bucket in 0..16 x 0..8 forms a contiguous partition of 0..=262_143 with <= 6.25% midpoint error.
    let mut prev_hi: Option<u32> = None;
    for oct in 0..16usize {
        for sub in 0..SUB_BUCKETS_PER_OCTAVE {
            let lo = hist.bucket_lower_us(oct, sub);
            let mid = hist.bucket_midpoint_us(oct, sub);
            let hi = hist.bucket_upper_us(oct, sub);
            assert!(lo <= mid && mid <= hi);
            if let Some(p) = prev_hi {
                assert_eq!(lo, p + 1);
            } else {
                assert_eq!(lo, 0);
            }
            assert_eq!(hist.bucket_of(lo), (oct, sub));
            assert_eq!(hist.bucket_of(mid), (oct, sub));
            assert_eq!(hist.bucket_of(hi), (oct, sub));
            // Relative midpoint error vs any sample in [lo, hi] is <= 1/16 (6.25%):
            // |mid - x| * 16 <= x for all x in [lo, hi] (with x >= 1).
            if lo > 0 {
                assert!(mid.abs_diff(lo) * 16 <= lo);
                assert!(mid.abs_diff(hi) * 16 <= hi);
            }
            prev_hi = Some(hi);
        }
    }
    assert_eq!(prev_hi, Some(262_143));

    // Overflow values above 262_143 map into top bucket (15, 7) without wrapping.
    assert_eq!(hist.bucket_of(262_144), (15, 7));
    assert_eq!(hist.bucket_of(u32::MAX), (15, 7));

    // Shifted base_shift = 2 (4 us unit) covers 0..=1_048_575 us cleanly.
    let shifted = LogLinearHist::<16>::with_base_shift(2);
    assert_eq!(shifted.base_shift(), 2);
    assert_eq!(shifted.bucket_lower_us(0, 0), 0);
    assert_eq!(shifted.bucket_upper_us(0, 0), 3);
    assert_eq!(shifted.bucket_upper_us(15, 7), 1_048_575);

    // Clamped max base_shift (24) and huge u32::MAX values never panic or overflow.
    let mut clamped_shift = LogLinearHist::<16>::with_base_shift(255);
    assert_eq!(clamped_shift.base_shift(), 24);
    clamped_shift.record(u32::MAX);
    assert_eq!(clamped_shift.max_us(), u32::MAX);
    assert_eq!(clamped_shift.p99_us(), u32::MAX);

    // Zero-octave edge case is a clean no-op.
    let mut zero = LogLinearHist::<0>::new();
    zero.record(1_000);
    assert_eq!(zero.count(), 0);
    assert_eq!(zero.p50_us(), 0);
}

#[test]
fn log_linear_hist_matches_exact_quantiles_within_6_25_pct_and_clamps_to_observed_range() {
    // Distribution modeled after a live ~57.5 ms avg / 91.8 ms max pipeline window.
    let mut samples = Vec::with_capacity(200);
    for i in 0..200u32 {
        let v = if i < 120 {
            48_000 + (i * 120) // 48_000 .. 62_280 us
        } else if i < 180 {
            62_400 + ((i - 120) * 200) // 62_400 .. 74_200 us
        } else if i < 198 {
            75_000 + ((i - 180) * 700) // 75_000 .. 86_900 us
        } else {
            91_788
        };
        samples.push(v);
    }
    let mut sorted = samples.clone();
    sorted.sort_unstable();

    let mut hist = LogLinearHist::<16>::new();
    let ((avg, p50, p90, p95, p99, max), allocated) = counted(|| {
        for &s in &samples {
            hist.record(s);
        }
        (
            hist.avg_us(),
            hist.p50_us(),
            hist.p90_us(),
            hist.p95_us(),
            hist.p99_us(),
            hist.max_us(),
        )
    });
    assert_eq!(allocated, 0);

    let exact_avg =
        (samples.iter().map(|&v| u64::from(v)).sum::<u64>() / samples.len() as u64) as u32;
    assert_eq!(avg, exact_avg);
    assert_eq!(max, 91_788);
    assert!(p50 <= p90 && p90 <= p95 && p95 <= p99 && p99 <= max);

    for &(pct, est) in &[(50u8, p50), (90, p90), (95, p95), (99, p99)] {
        let exact = exact_percentile(&sorted, pct);
        assert!(
            est.abs_diff(exact) * 16 <= exact,
            "p{pct}: est={est} exact={exact} exceeds 6.25% error"
        );
    }

    // Multi-decade sweep (10 us .. 200_000 us) checks accuracy across 14+ octaves simultaneously.
    let mut wide_samples = Vec::with_capacity(500);
    let mut x = 10u32;
    for i in 0..500u32 {
        wide_samples.push(x);
        // Multiplicative + additive progression spanning 10 us .. ~200 ms.
        x = (x + (x >> 6).max(1) + (i % 7)).min(200_000);
    }
    let mut wide_sorted = wide_samples.clone();
    wide_sorted.sort_unstable();

    let mut wide = LogLinearHist::<16>::new();
    for &s in &wide_samples {
        wide.record(s);
    }
    let mut prev = 0u32;
    for pct in [10u8, 25, 50, 75, 90, 95, 99, 100] {
        let est = wide.percentile_us(pct);
        let exact = exact_percentile(&wide_sorted, pct);
        assert!(est >= prev);
        assert!(est <= wide.max_us());
        assert!(
            est.abs_diff(exact) * 16 <= exact,
            "wide p{pct}: est={est} exact={exact} exceeds 6.25% error"
        );
        prev = est;
    }

    // Single-value distribution clamps strictly to that exact value (never > max_us or < min_us).
    let mut single = LogLinearHist::<16>::new();
    for _ in 0..32 {
        single.record(57_484);
    }
    assert_eq!(single.avg_us(), 57_484);
    assert_eq!(single.p50_us(), 57_484);
    assert_eq!(single.p90_us(), 57_484);
    assert_eq!(single.p99_us(), 57_484);
    assert_eq!(single.max_us(), 57_484);

    // Overflow beyond 262_143 us reports exact max_us when p100/p99 lands in top bin.
    single.record(420_000);
    assert_eq!(single.max_us(), 420_000);
    assert_eq!(single.percentile_us(100), 420_000);
}

#[test]
fn log_linear_hist_survives_u16_bucket_and_u32_sum_overflow_without_alloc() {
    let mut long_run = LogLinearHist::<16>::new();
    let ((avg, p50, p90, p99, max), allocated) = counted(|| {
        for i in 0..70_000u32 {
            if i % 50 == 0 {
                long_run.record(15_000);
            } else {
                long_run.record(3_900);
            }
        }
        (
            long_run.avg_us(),
            long_run.p50_us(),
            long_run.p90_us(),
            long_run.p99_us(),
            long_run.max_us(),
        )
    });
    assert_eq!(allocated, 0);
    assert_eq!(avg, 4_122);
    assert!(p50.abs_diff(3_900) * 16 <= 3_900);
    assert!(p90.abs_diff(3_900) * 16 <= 3_900);
    assert!(p99.abs_diff(15_000) * 16 <= 15_000);
    assert!(p50 <= p90 && p90 <= p99 && p99 <= max);
    assert_eq!(max, 15_000);

    // 200_000 * 33_333 us > u32::MAX: sum halving keeps mean exact.
    let mut multi_hour = LogLinearHist::<16>::new();
    for _ in 0..200_000u32 {
        multi_hour.record(33_333);
    }
    assert_eq!(multi_hour.avg_us(), 33_333);
    assert_eq!(multi_hour.p50_us(), 33_333);
    assert_eq!(multi_hour.p99_us(), 33_333);
    assert_eq!(multi_hour.max_us(), 33_333);
}

#[test]
fn rolling_log_linear_hist_rotates_windows_integrates_stats_and_bench_with_zero_alloc() {
    let mut rolling = RollingLogLinearHist::<16>::new(10);
    rolling.set_window_samples(0);
    assert_eq!(rolling.window_samples(), 1);
    rolling.set_window_samples(10);

    let mut fps = FpsMeter::new();
    let mut hud = StrBuf::<96>::new();
    let mut report = StrBuf::<96>::new();
    let mut wire = [0u8; DeviceStats::WIRE_LEN];

    let ((w1_max, mid_w2_max, w2_stats, w2_bench, lifetime_max, hud_ok, rep_ok), allocated) =
        counted(|| {
            // Window 1: boot spike at 95_000 us followed by 9 frames at 16_000 us.
            assert!(!rolling.record(95_000));
            assert_eq!(rolling.max_us(), 95_000);
            for _ in 0..8 {
                assert!(!rolling.record(16_000));
            }
            assert!(rolling.record(16_000));
            let w1_max = rolling.max_us();

            // Halfway into Window 2: published stats stay rock-steady at Window 1.
            for _ in 0..5 {
                assert!(!rolling.record(8_000));
                fps.tick_period(8_333);
            }
            let mid_w2_max = rolling.max_us();

            // Finish Window 2: 4 more @ 8_000 us + 1 @ 12_000 us -> avg = 8_400 us, max = 12_000 us.
            for _ in 0..4 {
                assert!(!rolling.record(8_000));
                fps.tick_period(8_333);
            }
            assert!(rolling.record(12_000));
            fps.tick_period(8_333);

            let w2_stats = rolling.to_device_stats(&fps);
            let w2_bench = BenchSummary::from_log_linear(rolling.current());
            assert_eq!(w2_bench, rolling.to_bench_summary());
            let _ = w2_stats.encode(&mut wire).unwrap();
            let hud_ok = w2_stats.format_hud(&mut hud);
            let rep_ok = w2_bench.format_report("hdr", &mut report);
            (
                w1_max,
                mid_w2_max,
                w2_stats,
                w2_bench,
                rolling.lifetime_max_us(),
                hud_ok,
                rep_ok,
            )
        });

    assert_eq!(allocated, 0);
    assert_eq!(w1_max, 95_000);
    assert_eq!(mid_w2_max, 95_000);
    assert_eq!(lifetime_max, 95_000);
    assert_eq!(w2_stats.avg_us, 8_400);
    assert_eq!(w2_stats.max_us, 12_000);
    assert!(w2_stats.p50_us <= w2_stats.p90_us);
    assert!(w2_stats.p90_us <= w2_stats.p99_us);
    assert!(w2_stats.p99_us <= w2_stats.max_us);
    // 8_000 us falls in octave 10, sub 7 ([7_680, 8_191], midpoint 7_936 -> clamped to min 8_000!).
    assert_eq!(w2_stats.p50_us, 8_000);
    assert_eq!(w2_stats.p90_us, 8_000);
    // 12_000 us falls in octave 11, sub 3 ([11_264, 12_287], midpoint 11_776).
    assert_eq!(w2_stats.p99_us, 11_776);
    assert_eq!(w2_bench.iters, 10);
    assert_eq!(w2_bench.avg_us, 8_400);
    assert_eq!(w2_bench.p99_us, 11_776);
    assert_eq!(w2_bench.max_us, 12_000);

    // Wire round-trip and HUD / bench format verify AVG / P50 / P90 / P99 / MAX (no MIN exposed).
    let decoded = DeviceStats::decode(&wire).unwrap();
    assert_eq!(decoded, w2_stats);
    assert!(hud_ok);
    assert!(rep_ok);
    assert!(!hud.as_str().contains("MIN"));
    assert!(!report.as_str().contains("MIN"));
    assert!(
        hud.as_str()
            .contains("AVG:8.4 P50:8.0 P90:8.0 P99:11.8 MAX:12.0ms")
    );
    assert_eq!(
        report.as_str(),
        "hdr: 119.0 FPS AVG:8.4 P50:8.0 P90:8.0 P99:11.8 MAX:12.0ms (n=10)"
    );

    // flush() promotes a partial window; empty flush returns false; reset clears everything.
    assert!(!rolling.flush());
    rolling.record(4_500);
    assert!(rolling.flush());
    assert_eq!(rolling.avg_us(), 4_500);
    assert_eq!(rolling.p99_us(), 4_500);
    assert_eq!(rolling.max_us(), 4_500);

    rolling.reset();
    assert!(!rolling.has_published());
    assert_eq!(rolling.avg_us(), 0);
    assert_eq!(rolling.lifetime_max_us(), 0);
}

#[test]
fn log_linear_hist_merge_matches_combined_samples_handles_overflow_and_shift_mismatch() {
    // Dual-core / multi-board split: merging core0 + core1 must match recording all samples in one.
    let mut core0 = LogLinearHist::<16>::new();
    let mut core1 = LogLinearHist::<16>::new();
    let mut combined = LogLinearHist::<16>::new();

    for i in 0..100u32 {
        let a = 12_000 + (i * 150); // 12_000 .. 26_850 us
        let b = 48_000 + (i * 440); // 48_000 .. 91_560 us
        core0.record(a);
        core1.record(b);
        combined.record(a);
        combined.record(b);
    }

    let (merged, allocated) = counted(|| {
        let mut dst = core0;
        dst.merge(&core1);
        // Merging an empty histogram is a clean no-op.
        let empty = LogLinearHist::<16>::new();
        dst.merge(&empty);
        // Merging into an empty histogram copies identically.
        let mut into_empty = LogLinearHist::<16>::new();
        into_empty.merge(&dst);
        assert_eq!(into_empty, dst);
        dst
    });
    assert_eq!(allocated, 0);
    assert_eq!(merged, combined);
    assert_eq!(merged.count(), 200);
    assert_eq!(merged.avg_us(), combined.avg_us());
    assert_eq!(merged.p50_us(), combined.p50_us());
    assert_eq!(merged.p90_us(), combined.p90_us());
    assert_eq!(merged.p99_us(), combined.p99_us());
    assert_eq!(merged.max_us(), combined.max_us());

    // Overflow-resilient merge: two histograms each with 50_000 samples in one bin exceed u16::MAX
    // on merge, triggering simultaneous equal-weight halving while keeping exact mean & quantiles.
    let mut h_a = LogLinearHist::<16>::new();
    let mut h_b = LogLinearHist::<16>::new();
    for _ in 0..50_000u32 {
        h_a.record(20_000);
        h_b.record(20_000);
    }
    for _ in 0..2_000u32 {
        h_b.record(80_000);
    }
    h_a.merge(&h_b);
    // Exact mean = (100_000*20_000 + 2_000*80_000) / 102_000 = 21_176 us; 1.96% tail -> p99 ~ 80_000.
    assert!(h_a.avg_us().abs_diff(21_176) <= 2);
    assert!(h_a.p50_us().abs_diff(20_000) * 16 <= 20_000);
    assert!(h_a.p99_us().abs_diff(80_000) * 16 <= 80_000);
    assert_eq!(h_a.max_us(), 80_000);
    assert!(
        h_a.p50_us() <= h_a.p90_us()
            && h_a.p90_us() <= h_a.p99_us()
            && h_a.p99_us() <= h_a.max_us()
    );

    // Cross-base_shift merge: base_shift = 0 re-bins cleanly into base_shift = 2.
    let mut fine = LogLinearHist::<16>::with_base_shift(0);
    let mut coarse = LogLinearHist::<16>::with_base_shift(2);
    for _ in 0..80 {
        fine.record(54_000);
    }
    for _ in 0..20 {
        fine.record(88_000);
    }
    for _ in 0..50 {
        coarse.record(54_000);
    }
    coarse.merge(&fine);
    assert_eq!(coarse.base_shift(), 2);
    assert_eq!(coarse.count(), 150);
    assert_eq!(coarse.max_us(), 88_000);
    assert!(coarse.p50_us().abs_diff(54_000) * 16 <= 54_000);
    assert!(coarse.p90_us().abs_diff(88_000) * 16 <= 88_000);
    assert!(
        coarse.p50_us() <= coarse.p90_us()
            && coarse.p90_us() <= coarse.p99_us()
            && coarse.p99_us() <= coarse.max_us()
    );
}

#[test]
fn chip_telemetry_opt_in_hdr_latency_delivers_high_precision_wire_and_hud_with_zero_alloc() {
    assert_eq!(DEFAULT_HDR_OCTAVES, 16);
    assert!(STATIC_TEL_HDR.has_hdr_latency());
    assert_eq!(
        STATIC_TEL_HDR
            .rolling_hdr_latency()
            .unwrap()
            .window_samples(),
        60
    );

    // Order-independent builder: with_hdr_latency().with_window(20) == with_window(20).with_hdr_latency().
    let tel_a = ChipTelemetry::<2, 2>::with_cadence(33_333, 20, 0)
        .with_hdr_latency()
        .with_window(20);
    let mut tel_hdr = ChipTelemetry::<2, 2>::with_cadence(33_333, 20, 0)
        .with_window(20)
        .with_hdr_latency();
    let mut tel_coarse = ChipTelemetry::<2, 2>::with_cadence(33_333, 20, 0).with_window(20);
    assert_eq!(tel_a, tel_hdr);
    assert!(!tel_coarse.has_hdr_latency());
    assert!(tel_coarse.hdr_latency().is_none());

    let ctx = DeviceContext {
        heap_used_bytes: 64 * 1024,
        heap_free_bytes: 192 * 1024,
        uptime_s: 120,
        temp_c_x10: 420,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let mut hud_hdr = StrBuf::<128>::new();
    let mut wire = [0u8; 128];

    // Feed 20 frames across 54..91.8 ms (same shape where coarse log2 jumps to 65.5 / 91.8 ms).
    let ((stats_hdr, stats_coarse, wire_decoded, hud_ok), allocated) = counted(|| {
        for i in 0..20u32 {
            let active = if i < 16 {
                54_000
            } else if i < 19 {
                70_000
            } else {
                91_788
            };
            tel_hdr.record_frame(active, 60_000);
            tel_coarse.record_frame(active, 60_000);
        }
        let stats_hdr = tel_hdr.device_stats(&ctx);
        let stats_coarse = tel_coarse.device_stats(&ctx);
        let hud_ok = tel_hdr.format_hud_line(&ctx, &mut hud_hdr);
        let n = tel_hdr.poll_next_device_frame(&ctx, &mut wire).unwrap();
        let wire_decoded = DeviceStats::decode(&wire[..n]).unwrap();
        (stats_hdr, stats_coarse, wire_decoded, hud_ok)
    });
    assert_eq!(allocated, 0);
    assert!(hud_ok);
    assert_eq!(wire_decoded, stats_hdr);

    // Coarse LatencyHist rounds 54_000 -> 65_536 (+21.4%) and 70_000 -> 91_788 (+31.1%).
    assert_eq!(stats_coarse.p50_us, 65_536);
    assert_eq!(stats_coarse.p90_us, 91_788);
    // HDR LogLinearHist stays within 6.25% of true 54_000 / 70_000 / 91_788 us!
    assert!(stats_hdr.p50_us.abs_diff(54_000) * 16 <= 54_000);
    assert!(stats_hdr.p90_us.abs_diff(70_000) * 16 <= 70_000);
    assert_eq!(stats_hdr.max_us, 91_788);
    assert!(stats_hdr.p50_us <= stats_hdr.p90_us);
    assert!(stats_hdr.p90_us <= stats_hdr.p99_us);
    assert!(stats_hdr.p99_us <= stats_hdr.max_us);
    assert!(hud_hdr.as_str().contains("P50:55.3 P90:69.6"));
    assert!(!hud_hdr.as_str().contains("MIN"));

    // Runtime toggle + reset work cleanly.
    tel_hdr.reset();
    assert_eq!(tel_hdr.hdr_latency().unwrap().count(), 0);
    tel_hdr.disable_hdr_latency();
    assert!(!tel_hdr.has_hdr_latency());
    tel_hdr.enable_hdr_latency(2);
    assert_eq!(tel_hdr.hdr_latency().unwrap().base_shift(), 2);
}
