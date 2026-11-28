//! Integration tests for `#![no_std]` zero-alloc [`McuTouchUiLatencyMonitor`]:
//! - `Responsive -> Sluggish -> Faulted -> Responsive` non-latching verdict transitions across
//!   touch-to-HUD response latency, I2C error rate, and dropped events,
//! - View switching (`active_view_id`, `view_switches`), pure-32-bit `i2c_err_rate_permille`,
//!   rolling `response_us` `AVG/P50/P90/P99/MAX` + `lifetime_max`, `reset()`,
//! - Zero-`core::fmt` `/v1/touch/health` JSON contract (`write_touch_ui_latency_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuTouchUiLatencyMonitor, TouchUiConfig, TouchUiSample, TouchUiVerdict,
    write_touch_ui_latency_json,
};

#[test]
fn touch_ui_latency_view_switches_faults_and_non_latching_recovery() {
    let mut cfg = TouchUiConfig::new();
    cfg.window_samples = 4;
    cfg.sluggish_dropped_events = 2;
    cfg.faulted_dropped_events = 4;

    let mut mon: McuTouchUiLatencyMonitor = McuTouchUiLatencyMonitor::new(cfg);
    assert_eq!(mon.verdict(), TouchUiVerdict::Responsive);

    // 1. Fast responsive window switching views 0 -> 1 -> 2 -> 2 (2 switches) -> Responsive.
    for (i, &view) in [0u8, 1, 2, 2].iter().enumerate() {
        assert_eq!(
            mon.record_event(TouchUiSample {
                response_us: 6_000 + (i as u32) * 1_000,
                view_id: view,
                i2c_ok: true,
                dropped: false,
            }),
            TouchUiVerdict::Responsive
        );
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, TouchUiVerdict::Responsive);
    assert_eq!(s1.active_view_id, 2);
    assert_eq!(s1.view_switches, 2);
    assert_eq!(s1.touches_processed, 4);
    assert_eq!(s1.i2c_err_rate_permille, 0);
    assert_eq!(s1.windows_completed, 1);

    // 2. Sluggish window (45 ms response >= 33 ms) -> Sluggish.
    for _ in 0..4 {
        let _ = mon.record_event(TouchUiSample {
            response_us: 45_000,
            view_id: 2,
            i2c_ok: true,
            dropped: false,
        });
    }
    assert_eq!(mon.verdict(), TouchUiVerdict::Sluggish);

    // 3. I2C error burst (2/4 = 500‰ >= 250‰) -> Faulted!
    for i in 0..4u8 {
        let _ = mon.record_event(TouchUiSample {
            response_us: 8_000,
            view_id: 3,
            i2c_ok: i >= 2,
            dropped: false,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, TouchUiVerdict::Faulted);
    assert_eq!(s2.i2c_err_count, 2);
    assert_eq!(s2.i2c_err_rate_permille, 500);
    assert_eq!(s2.touches_processed, 2);
    assert_eq!(s2.active_view_id, 3);
    assert_eq!(s2.view_switches, 3);
    assert_eq!(s2.response_us.lifetime_max, 45_000);

    // 4. Clean fast window rolls over -> recovers non-latchingly back to Responsive!
    for _ in 0..4 {
        let _ = mon.record_event(TouchUiSample {
            response_us: 5_500,
            view_id: 3,
            i2c_ok: true,
            dropped: false,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, TouchUiVerdict::Responsive);
    assert_eq!(s3.i2c_err_count, 0);
    assert_eq!(s3.i2c_err_rate_permille, 0);
    assert_eq!(s3.lifetime_i2c_errors, 2);
}

#[test]
fn touch_ui_latency_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = TouchUiConfig::new();
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuTouchUiLatencyMonitor = McuTouchUiLatencyMonitor::new(cfg);
        for (i, &view) in [0u8, 1, 1, 2].iter().enumerate() {
            let _ = mon.record_event(TouchUiSample {
                response_us: 7_000 + (i as u32) * 500,
                view_id: view,
                i2c_ok: true,
                dropped: false,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, TouchUiVerdict::Responsive);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_touch_ui_latency_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().lifetime_touches_processed, 0);
        assert_eq!(mon.snapshot().view_switches, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"responsive\""));
    assert!(json.contains("\"active_view_id\":2"));
    assert!(json.contains("\"view_switches\":2"));
    assert!(json.contains("\"touches_processed\":4"));
    assert!(json.contains("\"i2c_err_count\":0"));
    assert!(json.contains("\"dropped_events\":0"));
    assert!(json.contains("\"i2c_err_rate_permille\":0"));
    assert!(json.contains("\"response_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":8500"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
