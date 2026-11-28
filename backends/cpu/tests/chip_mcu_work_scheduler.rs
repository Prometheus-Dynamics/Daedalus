//! Integration tests for `#![no_std]` zero-alloc [`McuFrameWorkScheduler`]: anti-collision
//! staggering of heavy periodic jobs, starvation-free `max_defer_frames` deadline overrides,
//! pure-integer EWMA cost adaptation (`report_job_cost`), phase offsets & `u32::MAX` wrap-safe
//! frame indices, rolling `AVG / P50 / P90 / P99 / MAX` headroom/deferral stats,
//! `write_work_scheduler_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuFrameWorkScheduler, WorkJobConfig, WorkSchedulerConfig, WorkSchedulerError,
    WorkSchedulerHealth, update_ewma_u32, write_work_scheduler_json,
};

#[test]
fn anti_collision_never_stacks_two_heavy_jobs_on_same_frame() {
    let mut cfg = WorkSchedulerConfig::new();
    cfg.heavy_job_threshold_us = 1_500;
    cfg.window_samples = 20;
    let mut sched: McuFrameWorkScheduler<8> = McuFrameWorkScheduler::new(cfg);

    // 5 periodic auxiliary jobs: 2 light (ae, touch) + 3 heavy (hud, jpeg, codec).
    let ae = sched
        .register_job(WorkJobConfig::new("ae", 2, 4, 220, 400))
        .unwrap();
    let touch = sched
        .register_job(WorkJobConfig::new("touch", 3, 6, 180, 300))
        .unwrap();
    let hud = sched
        .register_job(WorkJobConfig::new("hud", 3, 5, 160, 2_200))
        .unwrap();
    let jpeg = sched
        .register_job(WorkJobConfig::new("jpeg", 3, 5, 140, 2_800))
        .unwrap();
    let codec = sched
        .register_job(WorkJobConfig::new("codec", 4, 6, 120, 2_500))
        .unwrap();

    let heavy_mask = (1u8 << hud) | (1u8 << jpeg) | (1u8 << codec);

    // Run 60 frames with generous 6_000 us budget and up to 3 jobs/frame:
    // even though 2 heavy jobs would fit in 6_000 us, anti-collision MUST NEVER stack two heavy jobs!
    for f in 0..60u32 {
        let mask = sched.plan_frame(f, 6_000, 3);
        let heavy_granted = (mask & heavy_mask).count_ones();
        assert!(
            heavy_granted <= 1,
            "frame {f} stacked {heavy_granted} heavy jobs (mask={mask:#010b})"
        );
        assert!(mask.count_ones() <= 3);
    }

    let snap = sched.snapshot();
    assert_eq!(snap.frames_planned, 60);
    assert_eq!(snap.windows_completed, 3);
    assert!(snap.heavy_collisions_avoided > 0);
    for (id, floor) in [(ae, 20), (touch, 18), (hud, 18), (jpeg, 18), (codec, 10)] {
        let j = sched.job_snapshot(id).unwrap();
        assert!(
            j.grants >= floor,
            "job {id} starved: grants={} < {floor}",
            j.grants
        );
    }
}

#[test]
fn starvation_free_deadline_override_fires_when_budget_is_tight() {
    let mut cfg = WorkSchedulerConfig::new();
    cfg.heavy_job_threshold_us = 2_000;
    let mut sched: McuFrameWorkScheduler<4> = McuFrameWorkScheduler::new(cfg);

    let hi = sched
        .register_job(WorkJobConfig::new("hi", 1, 2, 200, 900))
        .unwrap();
    let lo = sched
        .register_job(WorkJobConfig::new("lo", 2, 3, 50, 1_200))
        .unwrap();

    // Budget is only 1_000 us per frame: `hi` (900 us) always fits, `lo` (1_200 us) cannot fit
    // normally and is deferred on frames 0, 1, 2 (ages 0, 1, 2). On frame 3 (age == 3 == max_defer),
    // starvation-free deadline override MUST grant `lo`!
    for f in 0..3u32 {
        let m = sched.plan_frame(f, 1_000, 2);
        assert_eq!(m, 1u8 << hi, "frame {f} should grant only hi");
    }

    let m3 = sched.plan_frame(3, 1_000, 2);
    assert_ne!(m3 & (1u8 << lo), 0, "frame 3 must deadline-override lo");
    assert_eq!(sched.health(), WorkSchedulerHealth::Overloaded);

    let lo_snap = sched.job_snapshot(lo).unwrap();
    assert_eq!(lo_snap.grants, 1);
    assert_eq!(lo_snap.deferrals, 3);
    assert_eq!(lo_snap.deadline_overrides, 1);
    assert_eq!(lo_snap.max_defer_age, 3);
}

#[test]
fn ewma_cost_adaptation_promotes_and_demotes_heavy_classification() {
    assert_eq!(update_ewma_u32(1_000, 1_002, 2), 1_001);
    assert_eq!(update_ewma_u32(1_001, 1_002, 2), 1_002);
    assert_eq!(update_ewma_u32(1_002, 1_000, 2), 1_001);

    let mut cfg = WorkSchedulerConfig::new();
    cfg.heavy_job_threshold_us = 1_500;
    cfg.ewma_alpha_shift = 1; // alpha = 1/2 for rapid test convergence
    let mut sched: McuFrameWorkScheduler<4> = McuFrameWorkScheduler::new(cfg);

    let a = sched
        .register_job(WorkJobConfig::new("job_a", 1, 4, 200, 800))
        .unwrap();
    let b = sched
        .register_job(WorkJobConfig::new("job_b", 1, 4, 150, 2_000))
        .unwrap();

    // Initially `a` is light (800 < 1_500) and `b` is heavy (2_000 >= 1_500): both run together.
    let m0 = sched.plan_frame(0, 5_000, 2);
    assert_eq!(m0, (1u8 << a) | (1u8 << b));

    // Report actual cost of `a` spiking to 2_400 us until EWMA crosses 1_500 us.
    for _ in 0..3 {
        let _ = sched.report_job_cost(a, 2_400).unwrap();
    }
    let a_snap = sched.job_snapshot(a).unwrap();
    assert!(a_snap.ewma_cost_us >= 1_500);
    assert_eq!(a_snap.max_actual_us, 2_400);

    // Now BOTH `a` and `b` are heavy -> frame 1 grants only higher-priority `a`, avoiding collision!
    let m1 = sched.plan_frame(1, 10_000, 2);
    assert_eq!(m1, 1u8 << a);
    assert_eq!(sched.snapshot().heavy_collisions_avoided, 1);

    // Next frame: `a` and `b` are both due, `b` was deferred so check recovery if `a` cools down.
    for _ in 0..4 {
        let _ = sched.report_job_cost(a, 500).unwrap();
    }
    assert!(sched.job_snapshot(a).unwrap().ewma_cost_us < 1_500);
    let m2 = sched.plan_frame(2, 10_000, 2);
    assert_eq!(m2, (1u8 << a) | (1u8 << b));
}

#[test]
fn registration_validation_phase_offset_and_frame_wraparound() {
    let mut sched: McuFrameWorkScheduler<2> =
        McuFrameWorkScheduler::new(WorkSchedulerConfig::new());

    assert_eq!(
        sched.register_job(WorkJobConfig::new("zero", 0, 2, 100, 500)),
        Err(WorkSchedulerError::InvalidJob)
    );
    let j0 = sched
        .register_job(WorkJobConfig::new("p0", 2, 4, 150, 400).with_phase_offset(0))
        .unwrap();
    let j1 = sched
        .register_job(WorkJobConfig::new("p1", 2, 4, 150, 400).with_phase_offset(1))
        .unwrap();
    assert_eq!(
        sched.register_job(WorkJobConfig::new("extra", 2, 4, 100, 400)),
        Err(WorkSchedulerError::Full)
    );
    assert_eq!(
        sched.report_job_cost(9, 100),
        Err(WorkSchedulerError::InvalidIndex)
    );

    // Exercise wrap-around right across u32::MAX -> 0 with staggered phases 0 and 1.
    let f0 = u32::MAX - 1;
    assert_eq!(sched.plan_frame(f0, 4_000, 2), 1u8 << j0);
    assert_eq!(sched.plan_frame(f0.wrapping_add(1), 4_000, 2), 1u8 << j1);
    assert_eq!(sched.plan_frame(f0.wrapping_add(2), 4_000, 2), 1u8 << j0);
    assert_eq!(sched.plan_frame(f0.wrapping_add(3), 4_000, 2), 1u8 << j1);
    assert_eq!(sched.health(), WorkSchedulerHealth::Balanced);
}

#[test]
fn work_scheduler_json_contract_rolling_stats_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = WorkSchedulerConfig::new();
        cfg.window_samples = 4;
        let mut sched: McuFrameWorkScheduler<4> = McuFrameWorkScheduler::new(cfg);
        let j0 = sched
            .register_job(WorkJobConfig::new("ae", 1, 2, 200, 500))
            .unwrap();
        let j1 = sched
            .register_job(WorkJobConfig::new("jpeg", 1, 2, 150, 2_000))
            .unwrap();
        let j2 = sched
            .register_job(WorkJobConfig::new("codec", 1, 2, 100, 2_200))
            .unwrap();

        for f in 0..4u32 {
            let mask = sched.plan_frame(f, 4_500, 3);
            if (mask & (1u8 << j0)) != 0 {
                let _ = sched.report_job_cost(j0, 480);
            }
            if (mask & (1u8 << j1)) != 0 {
                let _ = sched.report_job_cost(j1, 1_950);
            }
            if (mask & (1u8 << j2)) != 0 {
                let _ = sched.report_job_cost(j2, 2_100);
            }
        }

        let snap = sched.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.headroom_us.samples, 4);
        assert!(snap.headroom_us.max >= snap.headroom_us.p50);
        assert!(snap.heavy_collisions_avoided > 0);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_work_scheduler_json(&sched, &mut tiny),
            Err(WebFrameError)
        );
        let n = sched.write_json(&mut buf).unwrap();
        sched.reset();
        assert_eq!(sched.snapshot().frames_planned, 0);
        assert_eq!(sched.job_count(), 3);
        n
    });

    assert_eq!(allocs, 0, "McuFrameWorkScheduler must allocate zero heap");

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"job_count\":3,\"frames_planned\":4,\"windows_completed\":1"));
    assert!(json.contains("\"heavy_collisions_avoided\":"));
    assert!(json.contains("\"headroom_us\":{\"samples\":4"));
    assert!(json.contains("\"defer_age_frames\":{"));
    assert!(json.contains("\"jobs\":[{\"id\":0,\"tag\":\"ae\""));
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}
