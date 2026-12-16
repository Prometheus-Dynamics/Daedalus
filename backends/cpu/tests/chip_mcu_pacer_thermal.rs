//! End-to-end tests for zero-alloc `#![no_std]` `McuFramePacer` (VSYNC cadence + wait-vs-compute
//! separation), `McuThermalGuard` (debounced hysteresis throttling), and zero-`core::fmt` JSON.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    McuFramePacer, McuFramePacerConfig, McuThermalConfig, McuThermalGuard, McuThermalState,
    write_pacer_thermal_json,
};

#[test]
fn frame_pacer_separates_wait_from_compute_detects_missed_vsyncs_and_is_zero_alloc() {
    let mut pacer = McuFramePacer::<16>::for_30fps();
    let mut thermal = McuThermalGuard::new(McuThermalConfig::DEFAULT);
    let mut json_buf = [0u8; 2048];
    let mut json_len = 0usize;

    let ((), allocs) = counted(|| {
        // Use timestamps above u32::MAX to verify 64-bit VSYNC timestamps need no div64.
        let mut ts: u64 = (u32::MAX as u64) + 100_000;

        // Frame 1: initial reference VSYNC.
        let s1 = pacer.record_frame(ts, 18_000, 15_333);
        assert_eq!(s1.vsync_delta_us, 0);
        assert_eq!(s1.missed_vsyncs, 0);
        assert!(!s1.compute_overrun);

        // Frames 2..=5: on-cadence 30 FPS with varying compute vs wait.
        for (compute, wait) in [
            (20_000, 13_333),
            (25_000, 8_333),
            (10_000, 23_333), // early finish: large wait, small compute!
            (22_000, 11_333),
        ] {
            ts += 33_333;
            let s = pacer.record_frame(ts, compute, wait);
            assert_eq!(s.vsync_delta_us, 33_333);
            assert_eq!(s.missed_vsyncs, 0);
            assert!(!s.compute_overrun);
        }
        assert_eq!(pacer.missed_vsyncs(), 0);
        assert_eq!(pacer.overrun_frames(), 0);
        assert_eq!(pacer.active_stats().max_us, 25_000);
        assert_eq!(pacer.wait_stats().max_us, 23_333);
        assert_eq!(pacer.effective_floor_fps_milli(), 40_000); // 1e9 / 25_000 = 40.000 FPS

        // Frame 6: single missed VSYNC (66_666 us delta) caused by 36 ms compute overrun.
        ts += 66_666;
        let s6 = pacer.record_frame(ts, 36_000, 30_666);
        assert_eq!(s6.vsync_delta_us, 66_666);
        assert_eq!(s6.missed_vsyncs, 1);
        assert!(s6.compute_overrun);
        assert_eq!(pacer.missed_vsyncs(), 1);
        assert_eq!(pacer.consecutive_misses(), 1);
        assert_eq!(pacer.overrun_frames(), 1);
        assert_eq!(pacer.effective_floor_fps_milli(), 27_777); // 1e9 / 36_000

        // Frame 7: double missed VSYNC (100_000 us delta = 3 periods -> 2 missed VSYNCs).
        ts += 100_000;
        let s7 = pacer.record_frame(ts, 24_000, 76_000);
        assert_eq!(s7.missed_vsyncs, 2);
        assert!(!s7.compute_overrun);
        assert_eq!(pacer.missed_vsyncs(), 3);
        assert_eq!(pacer.missed_vsync_frames(), 2);
        assert_eq!(pacer.consecutive_misses(), 2);
        assert_eq!(pacer.max_consecutive_misses(), 2);

        // Frame 8: back on cadence within 1.5 ms jitter margin -> consecutive_misses resets to 0.
        ts += 34_200;
        let s8 = pacer.record_frame(ts, 19_000, 15_200);
        assert_eq!(s8.missed_vsyncs, 0);
        assert_eq!(pacer.consecutive_misses(), 0);
        assert_eq!(pacer.max_consecutive_misses(), 2);

        // Warm thermal readings (69.0 C x 3 -> WarmThrottle).
        for _ in 0..3 {
            let _ = thermal.record_temp_dc(690);
        }
        assert_eq!(thermal.state(), McuThermalState::WarmThrottle);

        json_len = write_pacer_thermal_json(&pacer, &thermal, &mut json_buf)
            .expect("serialize pacer+thermal json");
    });

    assert_eq!(allocs, 0, "pacer+thermal hot path must allocate zero bytes");

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"target_period_us\":33333,\"jitter_us\":1500"));
    assert!(json.contains("\"frames\":8,\"missed_vsyncs\":3,\"missed_vsync_frames\":2"));
    assert!(
        json.contains("\"consecutive_misses\":0,\"max_consecutive_misses\":2,\"overrun_frames\":1")
    );
    assert!(json.contains("\"effective_floor_fps_milli\":27777"));
    assert!(json.contains("\"active_compute\":{\"samples\":8,"));
    assert!(json.contains("\"wait\":{\"samples\":8,"));
    assert!(json.contains("\"state\":\"warm_throttle\",\"temp_dc\":690,\"peak_temp_dc\":690"));
    assert!(json.contains("\"policy\":{\"preview_stride\":2,\"allow_overlays\":false,\"detect_stride\":1,\"halt_capture\":false}"));
    assert!(!json.contains("\"min\""), "must strictly omit min");
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");
}

#[test]
fn thermal_guard_hysteresis_debounce_prevents_chatter_and_recovers_cleanly() {
    let mut guard = McuThermalGuard::new(McuThermalConfig::DEFAULT);
    assert_eq!(guard.state(), McuThermalState::Nominal);
    assert_eq!(guard.peak_temp_dc(), None);

    // Noisy ADC chatter around 65.0 C (never 3 consecutive >= 650): must NEVER chatter!
    for temp in [640, 660, 665, 645, 670, 655, 648, 660, 649] {
        let tr = guard.record_temp_dc(temp);
        assert!(!tr.changed);
        assert_eq!(tr.state, McuThermalState::Nominal);
    }
    assert_eq!(guard.transitions(), 0);
    assert_eq!(guard.peak_temp_dc(), Some(670));

    // Sustained 69.0 C -> enters WarmThrottle on 3rd sample.
    assert!(!guard.record_temp_dc(690).changed);
    assert!(!guard.record_temp_dc(690).changed);
    let tr = guard.record_temp_dc(690);
    assert!(tr.changed);
    assert_eq!(tr.prev_state, McuThermalState::Nominal);
    assert_eq!(tr.state, McuThermalState::WarmThrottle);
    assert_eq!(tr.policy.preview_stride, 2);
    assert!(!tr.policy.allow_overlays);
    assert_eq!(tr.policy.detect_stride, 1);
    assert!(!tr.policy.halt_capture);

    // Hysteresis deadband (60.1..64.9 C): stays in WarmThrottle without dropping back.
    for temp in [645, 630, 615, 605, 620, 640] {
        let tr = guard.record_temp_dc(temp);
        assert!(!tr.changed);
        assert_eq!(tr.state, McuThermalState::WarmThrottle);
    }

    // Climb to 76.0 C x 3 -> HotThrottle (drop preview, halve detect stride).
    for i in 0..3 {
        let tr = guard.record_temp_dc(760);
        if i < 2 {
            assert_eq!(tr.state, McuThermalState::WarmThrottle);
        } else {
            assert!(tr.changed);
            assert_eq!(tr.state, McuThermalState::HotThrottle);
            assert_eq!(tr.policy.preview_stride, 0);
            assert_eq!(tr.policy.detect_stride, 2);
            assert!(!tr.policy.halt_capture);
        }
    }

    // Climb to 87.0 C x 3 -> CriticalShutdown (halt capture).
    for i in 0..3 {
        let tr = guard.record_temp_dc(870);
        if i < 2 {
            assert_eq!(tr.state, McuThermalState::HotThrottle);
        } else {
            assert!(tr.changed);
            assert_eq!(tr.state, McuThermalState::CriticalShutdown);
            assert!(tr.policy.halt_capture);
            assert_eq!(tr.policy.detect_stride, 0);
        }
    }
    assert_eq!(guard.critical_trips(), 1);
    assert_eq!(guard.peak_temp_dc(), Some(870));

    // Cooling still above crit_exit (78.0 C) stays in CriticalShutdown.
    for _ in 0..5 {
        assert_eq!(
            guard.record_temp_dc(790).state,
            McuThermalState::CriticalShutdown
        );
    }

    // Cool <= 78.0 C x 3 -> HotThrottle; <= 70.0 C x 3 -> WarmThrottle; <= 60.0 C x 3 -> Nominal.
    for _ in 0..3 {
        let _ = guard.record_temp_dc(770);
    }
    assert_eq!(guard.state(), McuThermalState::HotThrottle);
    for _ in 0..3 {
        let _ = guard.record_temp_dc(690);
    }
    assert_eq!(guard.state(), McuThermalState::WarmThrottle);
    for _ in 0..3 {
        let _ = guard.record_temp_dc(580);
    }
    assert_eq!(guard.state(), McuThermalState::Nominal);
    assert!(guard.policy().allow_overlays);
    assert_eq!(guard.policy().preview_stride, 1);

    // Rapid thermal runaway ramp (660 -> 770 -> 860) preserves upward momentum and trips in 3!
    let _ = guard.record_temp_dc(660);
    let _ = guard.record_temp_dc(770);
    let runaway = guard.record_temp_dc(860);
    assert!(runaway.changed);
    assert_eq!(runaway.state, McuThermalState::CriticalShutdown);

    // Reset + null peak_temp_dc JSON + small buffer error.
    let mut pacer = McuFramePacer::<8>::new(McuFramePacerConfig::PRESET_60FPS);
    pacer.reset();
    guard.reset();
    assert_eq!(guard.peak_temp_dc(), None);
    let mut buf = [0u8; 1024];
    let n = write_pacer_thermal_json(&pacer, &guard, &mut buf).expect("empty json");
    let json = core::str::from_utf8(&buf[..n]).expect("utf8");
    assert!(json.contains("\"peak_temp_dc\":null"));
    assert!(json.contains("\"effective_floor_fps_milli\":0"));

    let mut tiny = [0u8; 32];
    assert!(write_pacer_thermal_json(&pacer, &guard, &mut tiny).is_err());
}
