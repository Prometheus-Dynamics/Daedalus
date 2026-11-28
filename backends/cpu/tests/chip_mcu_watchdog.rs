//! Integration tests for `#![no_std]` zero-alloc [`McuWatchdogSupervisor`]: multi-task
//! registration, rolling `AVG / P50 / P90 / P99 / MAX` heartbeat gaps (strictly omitting `min`),
//! wrap-safe `u32` deadlines, `FeedHardwareWdt` / `WarnNonCritical` / `StarveHardwareWdt`
//! transitions, `16`-byte CRC-32C [`WatchdogCrashBreadcrumb`], zero-`core::fmt` JSON export,
//! and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuWatchdogSupervisor, WATCHDOG_BREADCRUMB_LEN, WATCHDOG_NO_TASK, WatchdogAction,
    WatchdogBreadcrumbError, WatchdogCrashBreadcrumb, WatchdogError, WatchdogTaskConfig,
    write_watchdog_json,
};

#[test]
fn watchdog_supervisor_lifecycle_gaps_starvation_recovery_json_and_zero_alloc() {
    let mut sup = McuWatchdogSupervisor::<4, 16>::new();
    let mut json_buf = [0u8; 2048];

    let (json_len, allocs) = counted(|| {
        // Validation errors.
        assert_eq!(
            sup.register_task(WatchdogTaskConfig::new(1, "bad", 0, true), 1_000),
            Err(WatchdogError::InvalidTimeout)
        );
        assert_eq!(sup.heartbeat(99, 1_000), Err(WatchdogError::UnknownTask));

        // Register 2 critical tasks + 1 non-critical task + 1 extra to test RegistryFull.
        let s_cap = sup
            .register_task(WatchdogTaskConfig::new(10, "capture", 100, true), 1_000)
            .unwrap();
        let s_det = sup
            .register_task(WatchdogTaskConfig::new(20, "detect", 150, true), 1_000)
            .unwrap();
        let s_web = sup
            .register_task(WatchdogTaskConfig::new(30, "web\"log\\", 80, false), 1_000)
            .unwrap();
        let s_aux = sup
            .register_task(WatchdogTaskConfig::new(40, "aux", 200, false), 1_000)
            .unwrap();
        assert_eq!((s_cap, s_det, s_web, s_aux), (0, 1, 2, 3));

        assert_eq!(
            sup.register_task(WatchdogTaskConfig::new(10, "dup", 100, true), 1_000),
            Err(WatchdogError::DuplicateTaskId)
        );
        assert_eq!(
            sup.register_task(WatchdogTaskConfig::new(50, "full", 100, true), 1_000),
            Err(WatchdogError::RegistryFull)
        );

        // Initial check-in at t=1_000 (gap=0), then 10 periodic heartbeats with known gaps.
        assert_eq!(sup.heartbeat_slot(s_cap, 1_000), Ok(0));
        assert_eq!(sup.heartbeat_slot(s_det, 1_000), Ok(0));
        assert_eq!(sup.heartbeat_slot(s_web, 1_000), Ok(0));
        assert_eq!(sup.heartbeat_slot(s_aux, 1_000), Ok(0));

        let gaps = [10u32, 20, 30, 40, 50, 10, 20, 30, 40, 90];
        let mut t = 1_000u32;
        for &g in &gaps {
            t = t.wrapping_add(g);
            assert_eq!(sup.heartbeat(10, t), Ok(g));
            assert_eq!(sup.heartbeat(20, t), Ok(g));
            assert_eq!(sup.heartbeat(30, t), Ok(g));
            assert_eq!(sup.heartbeat(40, t), Ok(g));
            let d = sup.evaluate(t);
            assert_eq!(d.action, WatchdogAction::FeedHardwareWdt);
            assert!(d.feed_hardware_wdt);
            assert!(d.action.should_feed_hardware_wdt());
        }

        // Verify rolling AVG / P50 / P90 / P99 / MAX for capture task (gaps sum = 340, avg = 34).
        let stats = sup.task_gap_stats(10).unwrap();
        assert_eq!(stats.samples, 10);
        assert_eq!(stats.window_count, 10);
        assert_eq!(stats.last_ms, 90);
        assert_eq!(stats.avg_ms, 34);
        assert_eq!(stats.p50_ms, 30);
        assert_eq!(stats.p90_ms, 50);
        assert_eq!(stats.p99_ms, 90);
        assert_eq!(stats.max_ms, 90);
        assert_eq!(stats.lifetime_max_ms, 90);

        // Non-critical web task lags past 80ms while both critical tasks stay healthy -> WarnNonCritical.
        let t_warn = t + 95;
        assert_eq!(sup.heartbeat(10, t_warn), Ok(95));
        assert_eq!(sup.heartbeat(20, t_warn), Ok(95));
        assert_eq!(sup.heartbeat(40, t_warn), Ok(95));
        let d_warn = sup.evaluate(t_warn);
        assert_eq!(
            d_warn.action,
            WatchdogAction::WarnNonCritical {
                overdue_mask: 1u32 << s_web
            }
        );
        assert!(d_warn.feed_hardware_wdt);
        assert_eq!(d_warn.first_hung_task, WATCHDOG_NO_TASK);
        assert_eq!(d_warn.overdue_ms, 15);
        assert!(!sup.crash_breadcrumb().is_valid());

        // Critical tasks hang: capture (timeout 100) hangs 80ms past deadline, detect (timeout 150)
        // hangs 30ms past deadline -> StarveHardwareWdt with first_hung_task = 10 (capture).
        let t_hang = t_warn + 180;
        let d_starve = sup.evaluate(t_hang);
        let expected_mask = (1u32 << s_cap) | (1u32 << s_det);
        assert_eq!(
            d_starve.action,
            WatchdogAction::StarveHardwareWdt {
                hung_mask: expected_mask,
                first_hung_task: 10,
                overdue_ms: 80,
            }
        );
        assert!(!d_starve.feed_hardware_wdt);
        assert!(!d_starve.action.should_feed_hardware_wdt());

        // Crash breadcrumb stamped automatically and valid.
        let bc = sup.crash_breadcrumb();
        assert!(bc.is_valid());
        assert_eq!(bc.first_hung_task, 10);
        assert_eq!(bc.hung_mask, expected_mask);
        assert_eq!(bc.overdue_ms, 80);

        // JSON export under starvation (must succeed, zero alloc, undersized returns Err).
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_watchdog_json(&sup, t_hang, &mut tiny),
            Err(WebFrameError)
        );
        let n = write_watchdog_json(&sup, t_hang, &mut json_buf).unwrap();

        // Recovery (no permanent auto-latch): tasks resume heartbeating -> FeedHardwareWdt resumes!
        let t_rec = t_hang + 10;
        sup.heartbeat(10, t_rec).unwrap();
        sup.heartbeat(20, t_rec).unwrap();
        sup.heartbeat(30, t_rec).unwrap();
        sup.heartbeat(40, t_rec).unwrap();
        let d_rec = sup.evaluate(t_rec);
        assert_eq!(d_rec.action, WatchdogAction::FeedHardwareWdt);
        assert!(d_rec.feed_hardware_wdt);

        // Manual disable exempts a task; re-enable re-anchors deadline without false hang.
        sup.set_task_enabled(10, false, t_rec).unwrap();
        let t_paused = t_rec + 500;
        sup.heartbeat(20, t_paused).unwrap();
        sup.heartbeat(30, t_paused).unwrap();
        sup.heartbeat(40, t_paused).unwrap();
        assert_eq!(
            sup.evaluate(t_paused).action,
            WatchdogAction::FeedHardwareWdt
        );
        sup.set_task_enabled(10, true, t_paused).unwrap();
        assert_eq!(
            sup.evaluate(t_paused + 50).action,
            WatchdogAction::FeedHardwareWdt
        );

        n
    });

    assert_eq!(allocs, 0, "McuWatchdogSupervisor must allocate zero heap");

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"action\":\"starve_hardware_wdt\""));
    assert!(json.contains("\"feed_wdt\":false"));
    assert!(json.contains("\"first_hung_task\":10"));
    assert!(json.contains("\"overdue_ms\":80"));
    assert!(json.contains("\"name\":\"capture\""));
    // Quotes and backslashes in name_tag sanitized to '_'.
    assert!(json.contains("\"name\":\"web_log_\""));
    assert!(json.contains("\"avg\":34,\"p50\":30,\"p90\":50,\"p99\":90,\"max\":90"));
    assert!(json.contains("\"breadcrumb\":{\"valid\":true"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_"),
        "JSON must strictly omit any min keys: {json}"
    );
}

#[test]
fn watchdog_wraparound_u32_and_16b_crash_breadcrumb_wire_format() {
    assert_eq!(
        core::mem::size_of::<WatchdogCrashBreadcrumb>(),
        WATCHDOG_BREADCRUMB_LEN
    );
    assert_eq!(WATCHDOG_BREADCRUMB_LEN, 16);

    // Register near u32::MAX and cross 0 wraparound cleanly.
    let mut sup = McuWatchdogSupervisor::<2, 8>::new();
    let t0 = u32::MAX - 40;
    sup.register_task(WatchdogTaskConfig::new(7, "imu", 100, true), t0)
        .unwrap();
    sup.heartbeat(7, t0).unwrap();

    // 90 ms later (wrapped to 49) -> still within 100 ms timeout.
    let t1 = t0.wrapping_add(90);
    assert_eq!(sup.evaluate(t1).action, WatchdogAction::FeedHardwareWdt);
    // Heartbeat across wraparound measures exact 90 ms gap.
    assert_eq!(sup.heartbeat(7, t1), Ok(90));

    // Slight out-of-order cross-core clock skew (-3 ms) must not false-trigger starvation.
    assert_eq!(
        sup.evaluate(t1.wrapping_sub(3)).action,
        WatchdogAction::FeedHardwareWdt
    );

    // 145 ms after t1 -> 45 ms overdue -> StarveHardwareWdt across wrap boundary.
    let t2 = t1.wrapping_add(145);
    let d = sup.evaluate(t2);
    assert_eq!(
        d.action,
        WatchdogAction::StarveHardwareWdt {
            hung_mask: 1,
            first_hung_task: 7,
            overdue_ms: 45,
        }
    );

    // 16-byte LE breadcrumb encode/decode round-trip and tamper detection.
    let bc = sup.crash_breadcrumb();
    assert!(bc.is_valid());
    let mut wire = [0u8; 16];
    assert_eq!(bc.encode(&mut wire), Ok(16));
    assert_eq!(
        bc.encode(&mut [0u8; 15]),
        Err(WatchdogBreadcrumbError::BufferTooSmall)
    );
    assert_eq!(WatchdogCrashBreadcrumb::decode(&wire), Ok(bc));
    assert_eq!(
        WatchdogCrashBreadcrumb::decode(&wire[..15]),
        Err(WatchdogBreadcrumbError::InvalidLength)
    );

    // Corrupt magic.
    let mut bad_magic = wire;
    bad_magic[0] ^= 0x01;
    assert_eq!(
        WatchdogCrashBreadcrumb::decode(&bad_magic),
        Err(WatchdogBreadcrumbError::BadMagic)
    );

    // Corrupt version.
    let mut bad_ver = wire;
    bad_ver[2] = 2;
    assert_eq!(
        WatchdogCrashBreadcrumb::decode(&bad_ver),
        Err(WatchdogBreadcrumbError::UnsupportedVersion)
    );

    // Flip 1 bit in payload -> CRC-32C catches it.
    let mut bad_crc = wire;
    bad_crc[8] ^= 0x80;
    assert_eq!(
        WatchdogCrashBreadcrumb::decode(&bad_crc),
        Err(WatchdogBreadcrumbError::BadCrc)
    );

    // Reset keeps task registered but clears counters & breadcrumb; clear_all removes all tasks.
    sup.reset(t2);
    assert_eq!(sup.registered_count(), 1);
    assert!(!sup.crash_breadcrumb().is_valid());
    assert_eq!(
        sup.evaluate(t2 + 50).action,
        WatchdogAction::FeedHardwareWdt
    );

    sup.clear_all();
    assert_eq!(sup.registered_count(), 0);
}
