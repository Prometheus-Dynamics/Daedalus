//! Integration tests for `#![no_std]` zero-alloc [`McuWatchdogResetMonitor`]:
//! - Boot reset-cause accounting (`PowerOn / Software` vs unexpected `Watchdog / Brownout / Panic
//!   / Unknown`), soak-time non-latching recovery, live `poll()` near-miss & timeout detection,
//!   rolling `feed_interval_ms` `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//! - `Nominal -> NearMiss -> Faulted -> Nominal` non-latching recovery on clean window rollover,
//!   `reset()`,
//! - Zero-`core::fmt` `/v1/watchdog/health` JSON contract (`write_watchdog_reset_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuWatchdogResetMonitor, WatchdogResetConfig, WatchdogVerdict, WdtResetCause,
    write_watchdog_reset_health_json,
};

#[test]
fn watchdog_reset_discipline_near_miss_unexpected_boot_and_recovery() {
    let mut cfg = WatchdogResetConfig::new(5_000);
    cfg.window_samples = 4;
    cfg.near_miss_permille = 750; // 3_750 ms
    cfg.fault_near_misses = 2;
    cfg.unexpected_reset_soak_s = 10;
    assert_eq!(cfg.near_miss_threshold_ms(), 3_750);

    let mut mon: McuWatchdogResetMonitor = McuWatchdogResetMonitor::new(cfg);

    // 1. Clean PowerOn boot -> Nominal.
    assert_eq!(
        mon.record_boot(WdtResetCause::PowerOn, 4, 1),
        WatchdogVerdict::Nominal
    );
    let s0 = mon.snapshot();
    assert_eq!(s0.boot_count, 5);
    assert_eq!(s0.unexpected_reset_count, 1);

    // 2. Nominal feeds every 1_000 ms -> Nominal.
    for i in 1..=4u32 {
        assert_eq!(mon.record_feed(i * 1_000), WatchdogVerdict::Nominal);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, WatchdogVerdict::Nominal);
    assert_eq!(s1.wdt_feeds, 4);
    assert_eq!(s1.wdt_near_miss_count, 0);
    assert_eq!(s1.uptime_s, 4);
    assert_eq!(s1.windows_completed, 1);

    // 3. Live poll at +4_000 ms gap (>= 3_750 ms) -> NearMiss; +5_000 ms -> Faulted!
    assert_eq!(mon.poll(8_000), WatchdogVerdict::NearMiss);
    assert_eq!(mon.snapshot().current_gap_ms, 4_000);
    assert_eq!(mon.poll(9_000), WatchdogVerdict::Faulted);

    // 4. Unexpected Watchdog reset -> Faulted during 10 s soak, then recovers after soak!
    assert_eq!(
        mon.record_boot(
            WdtResetCause::Watchdog,
            s1.boot_count,
            s1.unexpected_reset_count
        ),
        WatchdogVerdict::Faulted
    );
    assert_eq!(mon.snapshot().boot_count, 6);
    assert_eq!(mon.snapshot().unexpected_reset_count, 2);

    // Feed cleanly every 1_000 ms for 12 s (past 10 s soak + clean published window) -> Nominal!
    for sec in 1..=12u32 {
        let _ = mon.record_feed(sec * 1_000);
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, WatchdogVerdict::Nominal);
    assert_eq!(s2.uptime_s, 12);
    assert_eq!(s2.wdt_near_miss_count, 0);

    // 5. Window with 1 near-miss (4_000 ms) -> NearMiss; 2nd near-miss -> Faulted!
    let _ = mon.record_feed(16_000); // 4_000 ms near-miss
    let _ = mon.record_feed(17_000);
    let _ = mon.record_feed(18_000);
    assert_eq!(mon.record_feed(19_000), WatchdogVerdict::NearMiss);
    assert_eq!(mon.snapshot().wdt_near_miss_count, 1);

    let _ = mon.record_feed(23_000); // near-miss #1
    let _ = mon.record_feed(27_000); // near-miss #2
    let _ = mon.record_feed(28_000);
    assert_eq!(mon.record_feed(29_000), WatchdogVerdict::Faulted);
    assert_eq!(mon.snapshot().wdt_near_miss_count, 2);
    assert_eq!(mon.snapshot().feed_interval_ms.lifetime_max, 4_000);

    // 6. Clean window rolls over -> recovers non-latchingly back to Nominal!
    for i in 1..=4u32 {
        let _ = mon.record_feed(29_000 + i * 1_000);
    }
    assert_eq!(mon.verdict(), WatchdogVerdict::Nominal);
    assert_eq!(mon.snapshot().wdt_near_miss_count, 0);
    assert_eq!(mon.snapshot().lifetime_near_misses, 3);
}

#[test]
fn watchdog_reset_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = WatchdogResetConfig::new(5_000);
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuWatchdogResetMonitor = McuWatchdogResetMonitor::new(cfg);
        let _ = mon.record_boot(WdtResetCause::Software, 9, 2);
        for i in 1..=4u32 {
            let _ = mon.record_feed(i * 1_000);
        }
        let _ = mon.poll(4_250);
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, WatchdogVerdict::Nominal);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_watchdog_reset_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().boot_count, 0);
        assert_eq!(mon.snapshot().lifetime_feeds, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"nominal\""));
    assert!(json.contains("\"last_reset_cause\":\"software\""));
    assert!(json.contains("\"boot_count\":10"));
    assert!(json.contains("\"unexpected_reset_count\":2"));
    assert!(json.contains("\"wdt_timeout_ms\":5000"));
    assert!(json.contains("\"wdt_feeds\":4"));
    assert!(json.contains("\"wdt_near_miss_count\":0"));
    assert!(json.contains("\"uptime_s\":4"));
    assert!(json.contains("\"current_gap_ms\":250"));
    assert!(json.contains("\"feed_interval_ms\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":1000"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
