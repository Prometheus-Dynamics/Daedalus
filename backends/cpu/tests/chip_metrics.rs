//! Zero-alloc stage metrics, frame-budget overrun detection, and deterministic little-endian wire
//! encoding for bare-metal pipelines.

#![cfg(feature = "chip")]

use core::cell::Cell;
use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    TAG_DEVICE_STATS, TAG_PIPELINE_BUDGET, TAG_STAGE_METRICS, WIRE_VERSION, WireError,
};
use daedalus_cpu::chip::{
    BudgetStatus, DeadlinePacer, DeviceStats, FpsMeter, HealthMonitor, LatencyHist, PerfTier,
    PipelineBudget, PipelineRunner, StageClock, StageMetrics, StageStat, StrBuf, TelemetryConfig,
    TelemetryDue, TelemetryScheduler, decode_pipeline_budget, decode_stage_metrics,
    period_us_to_fps_x10,
};

#[test]
fn structs_stay_compact_and_const_constructible() {
    const METRICS: StageMetrics<4> = StageMetrics::new();
    const BUDGET: PipelineBudget<4> = PipelineBudget::new(33_333);

    assert_eq!(METRICS.len(), 4);
    assert!(!METRICS.is_empty());
    assert_eq!(BUDGET.target_us(), 33_333);
    assert_eq!(BUDGET.frames(), 0);
    assert_eq!(BUDGET.overruns(), 0);

    assert_eq!(size_of::<StageStat>(), 20);
    assert!(size_of::<StageMetrics<4>>() <= 84);
    assert!(size_of::<PipelineBudget<4>>() <= 120);
    assert_eq!(StageMetrics::<4>::WIRE_LEN, 84);
    assert_eq!(PipelineBudget::<4>::WIRE_LEN, 116);
}

#[test]
fn integer_ema_tracks_min_max_bottleneck_and_converges_without_stalling() {
    let mut metrics = StageMetrics::<3>::with_ema_shift(3);
    assert_eq!(metrics.bottleneck(), None);

    // First sample primes min, max, and EMA.
    assert!(metrics.record(0, 1_000));
    assert!(metrics.record(1, 4_000));
    assert!(metrics.record(2, 2_000));
    assert!(!metrics.record(3, 500));

    assert_eq!(
        metrics.stage(1),
        Some(&StageStat {
            last_us: 4_000,
            min_us: 4_000,
            max_us: 4_000,
            ema_us: 4_000,
            count: 1,
        })
    );
    assert_eq!(metrics.bottleneck(), Some((1, 4_000)));
    assert_eq!(metrics.total_last_us(), 7_000);
    assert_eq!(metrics.total_ema_us(), 7_000);

    // Repeated 1_001 us samples converge all the way to 1_001 despite shift=3.
    for _ in 0..8 {
        metrics.record(0, 1_001);
    }
    let s0 = metrics.stage(0).unwrap();
    assert_eq!(s0.min_us, 1_000);
    assert_eq!(s0.max_us, 1_001);
    assert_eq!(s0.ema_us, 1_001);
    assert_eq!(s0.count, 9);

    // Step down converges cleanly as well.
    for _ in 0..64 {
        metrics.record(1, 2_000);
    }
    let s1 = metrics.stage(1).unwrap();
    assert_eq!(s1.min_us, 2_000);
    assert_eq!(s1.max_us, 4_000);
    assert_eq!(s1.ema_us, 2_000);

    metrics.reset();
    assert_eq!(metrics.bottleneck(), None);
    assert_eq!(metrics.stage(0), Some(&StageStat::EMPTY));
}

#[test]
fn pipeline_budget_detects_overruns_and_tracks_headroom() {
    // 4-stage pipeline: capture / demosaic / detect / blit against 30 FPS (33_333 us).
    let mut budget = PipelineBudget::<4>::new(33_333);

    // Frame 1: in budget (20_000 us total -> 13_333 us headroom).
    assert!(budget.record_stage(0, 4_000));
    assert!(budget.record_stage(1, 5_000));
    assert!(budget.record_stage(2, 8_000));
    assert!(budget.record_stage(3, 3_000));
    assert!(!budget.record_stage(4, 100));
    let s1 = budget.finish_frame();
    assert_eq!(
        s1,
        BudgetStatus {
            frame_us: 20_000,
            target_us: 33_333,
            overrun_us: 0,
        }
    );
    assert!(!s1.is_overrun());
    assert_eq!(s1.headroom_us(), 13_333);
    assert_eq!(budget.overruns(), 0);
    assert_eq!(budget.headroom_us(), 13_333);

    // Frame 2: overrun by 4_667 us via record_frame.
    let s2 = budget.record_frame(&[5_000, 6_000, 22_000, 5_000]);
    assert!(s2.is_overrun());
    assert_eq!(s2.frame_us, 38_000);
    assert_eq!(s2.overrun_us, 4_667);
    assert_eq!(s2.headroom_us(), 0);
    assert_eq!(budget.overruns(), 1);
    assert_eq!(budget.max_overrun_us(), 4_667);

    // Frame 3: externally timed wall-clock frame with larger overrun (41_333 us -> +8_000 us).
    let s3 = budget.finish_frame_with(41_333);
    assert_eq!(s3.overrun_us, 8_000);
    assert_eq!(budget.frames(), 3);
    assert_eq!(budget.overruns(), 2);
    assert_eq!(budget.max_overrun_us(), 8_000);
    assert_eq!(budget.metrics().bottleneck().map(|(i, _)| i), Some(2));

    // Retuning target frame period to 60 FPS (16_667 us) updates target immediately.
    budget.set_target_us(16_667);
    assert_eq!(budget.target_us(), 16_667);
    budget.reset();
    assert_eq!(budget.frames(), 0);
    assert_eq!(budget.overruns(), 0);
    assert_eq!(budget.max_overrun_us(), 0);
    assert_eq!(budget.target_us(), 16_667);
}

#[test]
fn metrics_and_budget_binary_wire_round_trip_with_zero_device_alloc() {
    let mut budget = PipelineBudget::<4>::new(33_333);
    let mut metrics_buf = [0u8; StageMetrics::<4>::WIRE_LEN];
    let mut budget_buf = [0u8; PipelineBudget::<4>::WIRE_LEN];

    let ((m_len, b_len, decoded_m, decoded_b), allocated) = counted(|| {
        budget.record_frame(&[3_200, 4_100, 11_500, 2_800]);
        budget.record_frame(&[3_500, 4_400, 24_000, 3_100]);
        let m_len = budget.metrics().encode(&mut metrics_buf).unwrap();
        let b_len = budget.encode(&mut budget_buf).unwrap();
        let decoded_m = StageMetrics::<4>::decode(&metrics_buf[..m_len]).unwrap();
        let decoded_b = PipelineBudget::<4>::decode(&budget_buf[..b_len]).unwrap();
        (m_len, b_len, decoded_m, decoded_b)
    });

    assert_eq!(allocated, 0);
    assert_eq!(m_len, StageMetrics::<4>::WIRE_LEN);
    assert_eq!(b_len, PipelineBudget::<4>::WIRE_LEN);
    assert_eq!(&metrics_buf[..4], &[TAG_STAGE_METRICS, WIRE_VERSION, 3, 4]);
    assert_eq!(&budget_buf[..4], &[TAG_PIPELINE_BUDGET, WIRE_VERSION, 3, 4]);
    assert_eq!(decoded_m, *budget.metrics());
    assert_eq!(decoded_b, budget);

    // Matching host-side dynamic decoders work without compile-time N.
    let host_m = decode_stage_metrics(&metrics_buf[..m_len]).unwrap();
    assert_eq!(host_m.ema_shift, 3);
    assert_eq!(host_m.stages.as_slice(), budget.metrics().stages());

    let host_b = decode_pipeline_budget(&budget_buf[..b_len]).unwrap();
    assert_eq!(host_b.target_us, 33_333);
    assert_eq!(host_b.overruns, 1);
    assert_eq!(host_b.max_overrun_us, 35_000 - 33_333);
    assert_eq!(host_b.frame, *budget.frame());
    assert_eq!(host_b.stages.as_slice(), budget.metrics().stages());

    // Error handling: bad tag, bad version, wrong stage count, truncation, trailing bytes, tiny buf.
    let mut bad_tag = budget_buf;
    bad_tag[0] = TAG_STAGE_METRICS;
    assert_eq!(PipelineBudget::<4>::decode(&bad_tag), Err(WireError));
    assert_eq!(decode_pipeline_budget(&bad_tag), Err(WireError));

    let mut bad_ver = metrics_buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(StageMetrics::<4>::decode(&bad_ver), Err(WireError));
    assert_eq!(decode_stage_metrics(&bad_ver), Err(WireError));

    assert_eq!(StageMetrics::<3>::decode(&metrics_buf), Err(WireError));
    assert_eq!(
        PipelineBudget::<4>::decode(&budget_buf[..b_len - 1]),
        Err(WireError)
    );
    let mut trailing = budget_buf.to_vec();
    trailing.push(0);
    assert_eq!(decode_pipeline_budget(&trailing), Err(WireError));

    let mut small = [0u8; 16];
    assert_eq!(budget.encode(&mut small), Err(WireError));
    assert_eq!(budget.metrics().encode(&mut small), Err(WireError));
}

#[test]
fn pipeline_runner_and_frame_timer_handle_u32_wraparound_with_zero_alloc() {
    struct MockClock(Cell<u32>);
    impl MockClock {
        fn advance(&self, us: u32) {
            self.0.set(self.0.get().wrapping_add(us));
        }
    }
    impl StageClock for MockClock {
        fn now_us(&self) -> u32 {
            self.0.get()
        }
    }

    // Start 500 us before u32::MAX so both stage 0 and the whole frame cross wraparound.
    let clock = MockClock(Cell::new(u32::MAX - 500));
    let mut runner = PipelineRunner::<4>::new(33_333);

    let ((s1, s2), allocated) = counted(|| {
        // Frame 1: crosses u32::MAX -> 0 inside stage 0, with 200 us inter-stage gap.
        let mut frame = runner.begin_frame(&clock);
        let a = frame.stage(|| {
            clock.advance(4_000);
            10u32
        });
        clock.advance(200); // inter-stage overhead captured by finish()
        let b = frame.stage(|| {
            clock.advance(6_000);
            a + 5
        });
        let c = frame.stage(|| {
            clock.advance(12_000);
            b * 2
        });
        frame.stage(|| {
            clock.advance(3_000);
            assert_eq!(c, 30);
        });
        let s1 = frame.finish();

        // Frame 2: stage 2 spikes so finish_sum detects overrun cleanly.
        let mut frame2 = runner.begin_frame(&clock);
        frame2.stage_at(0, || clock.advance(4_000));
        frame2.stage_at(1, || clock.advance(5_000));
        frame2.stage_at(2, || clock.advance(26_000));
        frame2.stage_at(3, || clock.advance(3_000));
        clock.advance(5_000); // ignored by finish_sum()
        let s2 = frame2.finish_sum();

        (s1, s2)
    });

    assert_eq!(allocated, 0);
    // Wall-clock total = 4_000 + 200 + 6_000 + 12_000 + 3_000 = 25_200 us (within 33_333 us).
    assert_eq!(s1.frame_us, 25_200);
    assert!(!s1.is_overrun());
    assert_eq!(s1.headroom_us(), 8_133);

    // Sum-only total = 4_000 + 5_000 + 26_000 + 3_000 = 38_000 us (+4_667 us overrun).
    assert_eq!(s2.frame_us, 38_000);
    assert_eq!(s2.overrun_us, 4_667);
    assert_eq!(runner.budget().frames(), 2);
    assert_eq!(runner.budget().overruns(), 1);
    assert_eq!(runner.budget().metrics().stage(0).unwrap().min_us, 4_000);
    assert_eq!(runner.budget().metrics().stage(2).unwrap().max_us, 26_000);
    assert_eq!(
        runner.budget().metrics().bottleneck().map(|(i, _)| i),
        Some(2)
    );
}

#[test]
fn telemetry_scheduler_throttles_budget_and_dirty_tracks_params_with_zero_alloc() {
    assert!(size_of::<TelemetryScheduler>() <= 24);

    // Budget every 4 frames or immediately on overrun; params on start, on dirty, or every 6 frames.
    const INITIAL: TelemetryScheduler = TelemetryScheduler::with_cadence(4, 6);
    let mut sched = INITIAL;
    assert!(sched.is_params_dirty());

    let ok_frame = BudgetStatus {
        frame_us: 20_000,
        target_us: 33_333,
        overrun_us: 0,
    };
    let slow_frame = BudgetStatus {
        frame_us: 40_000,
        target_us: 33_333,
        overrun_us: 6_667,
    };

    let ((), allocated) = counted(|| {
        // Frame 1: initial param snapshot due, budget not yet due.
        let d1 = sched.on_frame(ok_frame);
        assert_eq!(
            d1,
            TelemetryDue {
                budget: false,
                params: true,
            }
        );
        assert!(d1.any());
        assert!(!sched.is_params_dirty());

        // Frame 2: neither due.
        let d2 = sched.on_frame(ok_frame);
        assert_eq!(d2, TelemetryDue::NONE);
        assert!(!d2.any());

        // Frame 3: overrun immediately triggers budget and resets budget cadence counter.
        let d3 = sched.on_frame(slow_frame);
        assert_eq!(
            d3,
            TelemetryDue {
                budget: true,
                params: false,
            }
        );

        // Frame 4: param change marks dirty -> emitted immediately on frame 4.
        sched.mark_params_dirty();
        let d4 = sched.on_frame(ok_frame);
        assert_eq!(
            d4,
            TelemetryDue {
                budget: false,
                params: true,
            }
        );

        // If TX was full on frame 4, retry re-queues params for frame 5.
        sched.retry(d4);
        assert_eq!(
            sched.on_frame(ok_frame),
            TelemetryDue {
                budget: false,
                params: true,
            }
        );

        // Frames 6, 7: budget hits periodic cadence on frame 7 (4 frames after frame 3).
        assert_eq!(sched.on_frame(ok_frame), TelemetryDue::NONE);
        assert_eq!(
            sched.on_frame(ok_frame),
            TelemetryDue {
                budget: true,
                params: false,
            }
        );

        // Frames 8..=11: heartbeat triggers params on frame 11 (6 frames after frame 5).
        for _ in 0..3 {
            let d = sched.on_frame(ok_frame);
            assert!(!d.params);
        }
        let d11 = sched.on_frame(ok_frame);
        assert!(d11.budget && d11.params);

        // Dirty-only config (heartbeat = 0, no overrun trigger, no start snapshot).
        sched.set_config(TelemetryConfig {
            budget_every_frames: 0,
            emit_budget_on_overrun: false,
            param_heartbeat_frames: 0,
            emit_params_on_start: false,
        });
        sched.reset();
        for _ in 0..10 {
            assert_eq!(sched.on_frame(slow_frame), TelemetryDue::NONE);
        }
        sched.mark_budget_dirty();
        assert_eq!(
            sched.on_frame(ok_frame),
            TelemetryDue {
                budget: true,
                params: false,
            }
        );
    });
    assert_eq!(allocated, 0);
}

#[test]
fn fps_meter_tracks_tenths_of_fps_across_stretch_ladder_and_u32_wraparound() {
    assert_eq!(size_of::<FpsMeter>(), 20);
    assert_eq!(period_us_to_fps_x10(0), 0);
    assert_eq!(period_us_to_fps_x10(33_333), 300); // 30.0 FPS
    assert_eq!(period_us_to_fps_x10(16_667), 600); // 60.0 FPS
    assert_eq!(period_us_to_fps_x10(8_333), 1200); // 120.0 FPS
    assert_eq!(period_us_to_fps_x10(4_167), 2400); // 240.0 FPS

    const INIT: FpsMeter = FpsMeter::new();
    let mut meter = INIT;
    assert_eq!(meter.fps_x10(), 0);

    let ((), allocated) = counted(|| {
        // Prime 2_000 us before u32::MAX so the first interval crosses wraparound cleanly.
        let mut now = u32::MAX - 2_000;
        assert_eq!(meter.tick_at(now), None);

        // Steady 120 FPS (8_333 us).
        now = now.wrapping_add(8_333);
        assert_eq!(meter.tick_at(now), Some(1200));
        assert_eq!(meter.instant_fps_x10(), 1200);
        assert_eq!(meter.frames(), 1);

        // Step to 60 FPS (16_667 us) until EMA converges cleanly.
        for _ in 0..64 {
            now = now.wrapping_add(16_667);
            meter.tick_at(now);
        }
        assert_eq!(meter.ema_period_us(), 16_667);
        assert_eq!(meter.fps_x10(), 600);

        meter.reset();
        assert_eq!(meter.frames(), 0);
        assert_eq!(meter.fps_x10(), 0);
    });
    assert_eq!(allocated, 0);
}

#[test]
fn latency_hist_tracks_log2_avg_p50_p90_p99_max_in_compact_ram_with_zero_alloc() {
    assert_eq!(size_of::<LatencyHist<14>>(), 52);
    assert_eq!(size_of::<LatencyHist<16>>(), 56);

    // base_shift=4 (16 us unit): 14 buckets cover 16 us .. 131_072 us in exactly 52 B RAM.
    const EMPTY: LatencyHist<14> = LatencyHist::with_base_shift(4);
    let mut hist = EMPTY;
    assert_eq!(hist.bucket_upper_us(0), 16);
    assert_eq!(hist.bucket_upper_us(8), 4_096); // ~240 FPS
    assert_eq!(hist.bucket_upper_us(9), 8_192); // ~120 FPS
    assert_eq!(hist.bucket_upper_us(10), 16_384); // ~60 FPS
    assert_eq!(hist.bucket_upper_us(11), 32_768); // ~30 FPS
    assert_eq!(hist.avg_us(), 0);
    assert_eq!(hist.p50_us(), 0);
    assert_eq!(hist.p90_us(), 0);

    let ((), allocated) = counted(|| {
        // 100-frame skewed distribution:
        //   80 frames @ 4_000 us (bucket 8, <= 4_096 us)
        //   15 frames @ 8_000 us (bucket 9, <= 8_192 us)
        //    4 frames @ 16_000 us (bucket 10, <= 16_384 us)
        //    1 frame  @ 40_000 us (bucket 12, <= 65_536 us)
        // Sum = 320_000 + 120_000 + 64_000 + 40_000 = 544_000 -> avg = 5_440 us.
        for _ in 0..80 {
            hist.record(4_000);
        }
        for _ in 0..15 {
            hist.record(8_000);
        }
        for _ in 0..4 {
            hist.record(16_000);
        }
        hist.record(40_000);

        assert_eq!(hist.count(), 100);
        assert_eq!(hist.avg_us(), 5_440);
        assert_eq!(hist.max_us(), 40_000);
        assert_eq!(hist.p50_us(), 4_096);
        assert_eq!(hist.p90_us(), 8_192);
        assert_eq!(hist.p95_us(), 8_192);
        assert_eq!(hist.p99_us(), 16_384);
        assert_eq!(hist.percentile_us(100), 40_000);

        // Overflow sample (> top bucket 131_072 us) returns exact max_us at p100.
        hist.record(250_000);
        assert_eq!(hist.percentile_us(100), 250_000);

        hist.reset();
        assert_eq!(hist.count(), 0);
        assert_eq!(hist.avg_us(), 0);
        assert_eq!(hist.max_us(), 0);
    });
    assert_eq!(allocated, 0);

    // High-FPS u16 halving & u32 sum halving resilience: > 70_000 samples never overflow.
    let mut long_run = LatencyHist::<16>::with_base_shift(4);
    for i in 0..70_000u32 {
        if i % 50 == 0 {
            long_run.record(15_000); // 2% tail -> bucket 10 (<= 16_384, clamped to max 15_000)
        } else {
            long_run.record(3_900); // 98% fast -> bucket 8 (<= 4_096)
        }
    }
    assert_eq!(long_run.avg_us(), 4_122);
    assert_eq!(long_run.p50_us(), 4_096);
    assert_eq!(long_run.p90_us(), 4_096);
    assert_eq!(long_run.p99_us(), 15_000);
    assert_eq!(long_run.max_us(), 15_000);

    // Regression: bucket ceiling (131_072 us) must never exceed observed max_us (91_788 us),
    // and p50 <= p90 <= p99 <= max_us must always hold.
    let mut clamped = LatencyHist::<16>::with_base_shift(4);
    for _ in 0..80 {
        clamped.record(54_000);
    }
    for _ in 0..15 {
        clamped.record(70_000);
    }
    for _ in 0..5 {
        clamped.record(91_788);
    }
    assert_eq!(clamped.max_us(), 91_788);
    assert_eq!(clamped.p50_us(), 65_536);
    assert_eq!(clamped.p90_us(), 91_788);
    assert_eq!(clamped.p99_us(), 91_788);
    assert!(clamped.p50_us() <= clamped.p90_us());
    assert!(clamped.p90_us() <= clamped.p99_us());
    assert!(clamped.p99_us() <= clamped.max_us());

    // 32-bit sum halving resilience past u32::MAX (200_000 * 33_333 > 6.6e9 > u32::MAX).
    let mut multi_hour = LatencyHist::<14>::with_base_shift(4);
    for _ in 0..200_000u32 {
        multi_hour.record(33_333);
    }
    assert_eq!(multi_hour.avg_us(), 33_333);
    assert_eq!(multi_hour.p50_us(), 33_333);
    assert_eq!(multi_hour.p99_us(), 33_333);
    assert_eq!(multi_hour.max_us(), 33_333);
}

#[test]
fn device_stats_round_trips_52_bytes_with_zero_alloc_and_temp_na() {
    assert_eq!(size_of::<DeviceStats>(), 52);
    assert_eq!(DeviceStats::WIRE_LEN, 52);
    assert_eq!(DeviceStats::EMPTY.temp_c_x10(), None);

    let mut fps = FpsMeter::new();
    let mut hist = LatencyHist::<14>::with_base_shift(4);
    for _ in 0..10 {
        fps.tick_period(16_667);
        hist.record(15_500);
    }

    let mut stats = DeviceStats::from_meters(&fps, &hist);
    assert_eq!(stats.avg_us, 15_500);
    assert_eq!(stats.max_us, 15_500);
    stats.heap_used_bytes = 264 * 1024;
    stats.heap_free_bytes = 512 * 1024;
    stats.temp_c_x10 = -45; // -4.5 C tests signed i16 LE round-trip
    stats.uptime_s = 3_600;
    stats.cpu_mhz = 360;
    stats.active_cores = 2;
    stats.drop_count = 3;
    assert_eq!(stats.temp_c_x10(), Some(-45));

    let mut buf = [0u8; DeviceStats::WIRE_LEN];
    let ((len, decoded), allocated) = counted(|| {
        let len = stats.encode(&mut buf).unwrap();
        let decoded = DeviceStats::decode(&buf[..len]).unwrap();
        (len, decoded)
    });
    assert_eq!(allocated, 0);
    assert_eq!(len, 52);
    assert_eq!(&buf[..4], &[TAG_DEVICE_STATS, WIRE_VERSION, 2, 0]);
    assert_eq!(decoded, stats);

    // Malformed / bad tag / bad version / reserved non-zero / truncated / tiny buffer rejected.
    let mut bad = buf;
    bad[0] = TAG_PIPELINE_BUDGET;
    assert_eq!(DeviceStats::decode(&bad), Err(WireError));
    let mut bad_ver = buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(DeviceStats::decode(&bad_ver), Err(WireError));
    let mut bad_res = buf;
    bad_res[3] = 1;
    assert_eq!(DeviceStats::decode(&bad_res), Err(WireError));
    assert_eq!(DeviceStats::decode(&buf[..51]), Err(WireError));
    let mut tiny = [0u8; 16];
    assert_eq!(stats.encode(&mut tiny), Err(WireError));
}

#[test]
fn str_buf_formats_device_hud_edge_cases_and_truncates_utf8_with_zero_alloc() {
    let ((), allocated) = counted(|| {
        // Exact live HUD formatting without core::fmt or floats.
        let mut hud = StrBuf::<64>::new();
        assert!(hud.is_empty());
        assert_eq!(hud.capacity(), 64);
        assert!(hud.push_tenths(230));
        assert!(hud.push_str(" FPS "));
        assert!(hud.push_ms_tenths(43_400));
        assert!(hud.push_str("ms P95:"));
        assert!(hud.push_ms(46_000));
        assert!(hud.push_str("ms HEAP:"));
        assert!(hud.push_kib(264 * 1024));
        assert!(!hud.is_truncated());
        assert_eq!(hud.as_str(), "23.0 FPS 43.4ms P95:46ms HEAP:264K");
        assert_eq!(hud.as_bytes(), b"23.0 FPS 43.4ms P95:46ms HEAP:264K");

        // Edge integers, signed tenths, hex, rounding, and clear().
        hud.clear();
        assert!(hud.is_empty());
        assert!(hud.push_i32(i32::MIN));
        assert!(hud.push_byte(b' '));
        assert!(hud.push_u32(u32::MAX));
        assert!(hud.push_byte(b' '));
        assert!(hud.push_signed_tenths(-45));
        assert!(hud.push_str("C 0x"));
        assert!(hud.push_hex_u16(0x04af));
        assert_eq!(hud.as_str(), "-2147483648 4294967295 -4.5C 0x04AF");
        assert!(!hud.push_byte(0x80)); // non-ASCII byte refused

        // UTF-8 safe truncation at capacity boundary.
        let mut small = StrBuf::<5>::new();
        assert!(!small.push_str("ab\u{00e9}cd")); // "ab" (2) + 'é' (2) = 4, 'c' (1) = 5, 'd' overflows
        assert!(small.is_truncated());
        assert_eq!(small.as_str(), "ab\u{00e9}c");

        let mut tiny_utf8 = StrBuf::<3>::new();
        assert!(!tiny_utf8.push_str("ab\u{00e9}")); // 'é' doesn't fit in 1 byte -> cuts cleanly to "ab"
        assert!(tiny_utf8.is_truncated());
        assert_eq!(tiny_utf8.as_str(), "ab");
    });
    assert_eq!(allocated, 0);
}

#[test]
fn perf_tier_device_stats_hud_and_health_monitor_work_with_zero_alloc() {
    const LADDER: [PerfTier; 7] = [
        PerfTier::new(640, 480, 120),
        PerfTier::new(640, 480, 240),
        PerfTier::new(1280, 720, 30),
        PerfTier::new(1280, 720, 60),
        PerfTier::new(1280, 720, 120),
        PerfTier::new(1920, 1080, 30),
        PerfTier::new(1920, 1080, 60),
    ];

    assert_eq!(LADDER[0].budget_us(), 8_333);
    assert_eq!(LADDER[1].budget_us(), 4_166);
    assert_eq!(LADDER[2].budget_us(), 33_333);
    assert_eq!(LADDER[3].budget_us(), 16_666);
    assert_eq!(PerfTier::new(640, 480, 0).budget_us(), 0);
    assert!(!LADDER[0].met_by(0));

    assert_eq!(size_of::<HealthMonitor<2>>(), 16);
    assert_eq!(size_of::<HealthMonitor<5>>(), 28);

    const INIT_HEALTH: HealthMonitor<5> = HealthMonitor::new(100);
    let mut health = INIT_HEALTH;
    let stats = DeviceStats {
        fps_x10: 600,
        avg_us: 16_200,
        p50_us: 16_400,
        p90_us: 16_400,
        p99_us: 32_800,
        max_us: 35_000,
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 384 * 1024,
        uptime_s: 120,
        frame_count: 7200,
        drop_count: 2,
        temp_c_x10: 415,
        cpu_mhz: 240,
        active_cores: 2,
    };

    let ((), allocated) = counted(|| {
        // PerfTier ladder lookups across 480p, 720p, and 1080p.
        assert_eq!(
            PerfTier::highest_met(&LADDER, 640, 480, 4_000),
            Some(PerfTier::new(640, 480, 240))
        );
        assert_eq!(
            PerfTier::highest_met(&LADDER, 640, 480, 7_500),
            Some(PerfTier::new(640, 480, 120))
        );
        assert_eq!(
            PerfTier::highest_met(&LADDER, 1280, 720, 12_000),
            Some(PerfTier::new(1280, 720, 60))
        );
        assert_eq!(PerfTier::highest_met(&LADDER, 1920, 1080, 40_000), None);

        // DeviceStats::format_hud with temperature and drops, and without either.
        let mut hud = StrBuf::<96>::new();
        assert!(stats.format_hud(&mut hud));
        assert_eq!(
            hud.as_str(),
            "60.0 FPS AVG:16.2 P50:16.4 P90:16.4 P99:32.8 MAX:35.0ms HEAP:128K 41.5C D:2"
        );
        hud.clear();
        let minimal = DeviceStats {
            fps_x10: 300,
            avg_us: 33_100,
            p50_us: 33_300,
            p90_us: 33_300,
            p99_us: 33_300,
            max_us: 34_000,
            heap_used_bytes: 64 * 1024,
            ..DeviceStats::EMPTY
        };
        assert!(minimal.format_hud(&mut hud));
        assert_eq!(
            hud.as_str(),
            "30.0 FPS AVG:33.1 P50:33.3 P90:33.3 P99:33.3 MAX:34.0ms HEAP:64K"
        );

        // HealthMonitor across u32 wraparound (5 subsystems: camera, imu, display, link, worker).
        let t0 = u32::MAX - 50;
        assert_eq!(health.stale_mask(t0), 0b1_1111);
        assert!(!health.all_ok(t0));
        for id in 0..5 {
            assert!(health.heartbeat(id, t0));
        }
        assert!(!health.heartbeat(5, t0));

        // 80 ticks later (crossed u32::MAX -> 29): all 5 still within 100-tick deadline.
        let t1 = t0.wrapping_add(80);
        assert!(health.all_ok(t1));
        assert_eq!(health.ok_mask(t1), 0b1_1111);
        assert_eq!(health.elapsed(0, t1), Some(80));

        // Refresh 0, 2, 4 at t1; advance 40 more ticks (t0 + 120): subsystems 1 and 3 go stale.
        health.heartbeat(0, t1);
        health.heartbeat(2, t1);
        health.heartbeat(4, t1);
        let t2 = t1.wrapping_add(40);
        assert_eq!(health.stale_mask(t2), (1 << 1) | (1 << 3));
        assert!(health.is_ok(0, t2));
        assert!(!health.is_ok(1, t2));

        // Per-subsystem custom deadlines (e.g. tight 30-tick camera vs relaxed 200-tick link).
        let stale_custom = health.stale_mask_per(t2, &[30, 200, 50, 200, 50]);
        assert_eq!(stale_custom, 1 << 0);

        health.reset();
        assert_eq!(health.seen_mask(), 0);
        assert_eq!(health.stale_mask(t2), 0b1_1111);
    });
    assert_eq!(allocated, 0);
}

#[test]
fn deadline_pacer_is_12_bytes_drift_free_stall_clamped_and_wraparound_safe() {
    assert_eq!(size_of::<DeadlinePacer>(), 12);

    const INIT: DeadlinePacer = DeadlinePacer::with_max_catchup(10_000, 2);
    let mut pacer = INIT;
    assert_eq!(pacer.period_us(), 10_000);
    assert_eq!(pacer.max_catchup(), 2);
    assert!(!pacer.is_armed());

    let ((), allocated) = counted(|| {
        // Explicit arm(1_000) schedules first deadline at 11_000.
        pacer.arm(1_000);
        assert!(pacer.is_armed());
        assert_eq!(pacer.next_deadline_us(), 11_000);
        assert_eq!(pacer.time_until_due_us(10_999), 1);
        assert_eq!(pacer.poll_due(10_999), 0);

        // Late poll at 11_300 (+300 us jitter) fires 1 tick and stays phase-locked at 21_000 (zero drift!).
        assert_eq!(pacer.poll_due(11_300), 1);
        assert_eq!(pacer.next_deadline_us(), 21_000);
        assert_eq!(pacer.time_until_due_us(11_300), 9_700);

        // 2 periods elapsed cleanly (at 31_050): returns 2 ticks, advances to 41_000.
        assert_eq!(pacer.poll_due(31_050), 2);
        assert_eq!(pacer.next_deadline_us(), 41_000);

        // Long stall (at 105_000 -> 7 periods late > max_catchup=2): clamps to 2 and re-phases to 115_000.
        assert_eq!(pacer.poll_due(105_000), 2);
        assert_eq!(pacer.next_deadline_us(), 115_000);
        assert_eq!(pacer.poll_due(114_999), 0);

        // u32::MAX wraparound test.
        let t0 = u32::MAX - 5_000;
        pacer.arm(t0);
        let expected_first = t0.wrapping_add(10_000); // 4_999
        assert_eq!(pacer.next_deadline_us(), expected_first);
        assert_eq!(pacer.poll_due(u32::MAX - 100), 0);
        assert_eq!(pacer.time_until_due_us(u32::MAX - 100), 5_100);
        assert_eq!(pacer.poll_due(expected_first.wrapping_add(50)), 1);
        assert_eq!(
            pacer.next_deadline_us(),
            expected_first.wrapping_add(10_000)
        );

        // Reset disarms; next poll_due fires immediately (1) and arms at now + period.
        pacer.reset();
        assert!(!pacer.is_armed());
        assert_eq!(pacer.poll_due(500), 1);
        assert_eq!(pacer.next_deadline_us(), 10_500);
    });
    assert_eq!(allocated, 0);
}
