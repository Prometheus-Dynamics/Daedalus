//! Integration tests for `#![no_std]` zero-alloc [`McuNetworkTimeSyncMonitor`]:
//! - `Unlocked -> Holdover -> Locked -> Holdover -> Unlocked -> Locked` non-latching state
//!   machine across `Sntp`/`PtpV2`, signed offsets/drifts, holdover timeout, rejection bursts,
//!   and rolling `abs_offset_us` `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//! - Zero-`core::fmt` `/v1/time/sync` JSON contract (`write_network_time_sync_json`, signed
//!   negative formatting, `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`,
//!   and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuNetworkTimeSyncMonitor, NetworkTimeSyncConfig, TimeSyncSample, TimeSyncSource,
    TimeSyncVerdict, write_network_time_sync_json,
};

#[test]
fn network_time_sync_lock_holdover_unlock_and_non_latching_recovery() {
    let mut cfg = NetworkTimeSyncConfig::new();
    cfg.window_samples = 4;
    cfg.lock_streak_target = 3;
    cfg.holdover_enter_ms = 3_000;
    cfg.holdover_expire_ms = 30_000;
    cfg.reject_streak_unlock = 4;

    let mut mon: McuNetworkTimeSyncMonitor = McuNetworkTimeSyncMonitor::new(cfg);
    assert_eq!(mon.verdict(), TimeSyncVerdict::Unlocked);
    assert_eq!(mon.snapshot().source, TimeSyncSource::None);

    // 1. First two tight SNTP samples acquire lock streak (Holdover until streak == 3).
    assert_eq!(
        mon.record_sample(TimeSyncSample {
            now_ms: 1_000,
            source: TimeSyncSource::Sntp,
            offset_us: -80,
            mean_path_delay_us: 420,
            drift_ppm_x10: -125,
            accepted: true,
        }),
        TimeSyncVerdict::Holdover
    );
    assert_eq!(
        mon.record_sample(TimeSyncSample {
            now_ms: 2_000,
            source: TimeSyncSource::Sntp,
            offset_us: 60,
            mean_path_delay_us: 400,
            drift_ppm_x10: -110,
            accepted: true,
        }),
        TimeSyncVerdict::Holdover
    );

    // 2. Third tight sample (upgrading to PtpV2) locks!
    assert_eq!(
        mon.record_sample(TimeSyncSample {
            now_ms: 3_000,
            source: TimeSyncSource::PtpV2,
            offset_us: -18,
            mean_path_delay_us: 45,
            drift_ppm_x10: -42,
            accepted: true,
        }),
        TimeSyncVerdict::Locked
    );
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, TimeSyncVerdict::Locked);
    assert_eq!(s1.source, TimeSyncSource::PtpV2);
    assert_eq!(s1.last_offset_us, -18);
    assert_eq!(s1.mean_path_delay_us, 45);
    assert_eq!(s1.drift_ppm_x10, -42);
    assert_eq!(s1.locked_streak, 3);
    assert_eq!(s1.max_locked_streak, 3);

    // 3. Holdover entry at +3_000 ms, expiry to Unlocked at +30_000 ms.
    assert_eq!(mon.poll(6_000), TimeSyncVerdict::Holdover);
    assert_eq!(mon.snapshot().holdover_ms, 3_000);
    assert_eq!(mon.poll(33_000), TimeSyncVerdict::Unlocked);
    assert_eq!(mon.snapshot().holdover_ms, 30_000);
    assert_eq!(mon.snapshot().lifetime_max_holdover_ms, 30_000);

    // 4. Resume clean PtpV2 discipline -> recovers non-latchingly back to Locked!
    for i in 0..4u32 {
        let _ = mon.record_sample(TimeSyncSample {
            now_ms: 34_000 + i * 500,
            source: TimeSyncSource::PtpV2,
            offset_us: if (i & 1) == 0 { -12 } else { 14 },
            mean_path_delay_us: 40,
            drift_ppm_x10: -20,
            accepted: true,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, TimeSyncVerdict::Locked);
    assert_eq!(s2.locked_streak, 7);
    assert_eq!(s2.max_locked_streak, 7);
    assert_eq!(s2.holdover_ms, 0);

    // 5. Large offset spike (-3_500 us) -> Unlocked; lifetime_max records 3_500.
    assert_eq!(
        mon.record_sample(TimeSyncSample {
            now_ms: 36_000,
            source: TimeSyncSource::PtpV2,
            offset_us: -3_500,
            mean_path_delay_us: 90,
            drift_ppm_x10: -20,
            accepted: true,
        }),
        TimeSyncVerdict::Unlocked
    );
    assert_eq!(mon.snapshot().abs_offset_us.lifetime_max, 3_500);

    // 6. Burst of 4 rejected samples -> stays Unlocked.
    for i in 0..4u32 {
        assert_eq!(
            mon.record_sample(TimeSyncSample {
                now_ms: 37_000 + i * 500,
                source: TimeSyncSource::PtpV2,
                offset_us: 0,
                mean_path_delay_us: 0,
                drift_ppm_x10: 0,
                accepted: false,
            }),
            TimeSyncVerdict::Unlocked
        );
    }

    // 7. Roll clean window (2 full windows of 4 tight samples to flush any spiked published hist).
    for i in 0..8u32 {
        let _ = mon.record_sample(TimeSyncSample {
            now_ms: 40_000 + i * 500,
            source: TimeSyncSource::PtpV2,
            offset_us: if (i & 1) == 0 { -10 } else { 8 },
            mean_path_delay_us: 38,
            drift_ppm_x10: 15,
            accepted: true,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, TimeSyncVerdict::Locked);
    assert_eq!(s3.samples_ok, 4);
    assert_eq!(s3.samples_rejected, 0);
    assert_eq!(s3.reject_rate_permille, 0);
    assert_eq!(s3.locked_streak, 8);
    assert_eq!(s3.max_locked_streak, 8);
}

#[test]
fn network_time_sync_json_contract_signed_fields_zero_min_and_zero_heap() {
    let mut cfg = NetworkTimeSyncConfig::new();
    cfg.window_samples = 4;
    cfg.lock_streak_target = 3;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuNetworkTimeSyncMonitor = McuNetworkTimeSyncMonitor::new(cfg);
        for i in 0..4u32 {
            let _ = mon.record_sample(TimeSyncSample {
                now_ms: 1_000 + i * 500,
                source: TimeSyncSource::PtpV2,
                offset_us: -42,
                mean_path_delay_us: 55,
                drift_ppm_x10: -135,
                accepted: true,
            });
        }
        let _ = mon.poll(2_750);
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, TimeSyncVerdict::Locked);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_network_time_sync_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.verdict(), TimeSyncVerdict::Unlocked);
        assert_eq!(mon.snapshot().lifetime_ok, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"locked\""));
    assert!(json.contains("\"source\":\"ptp_v2\""));
    assert!(json.contains("\"holdover_ms\":250"));
    assert!(json.contains("\"last_offset_us\":-42"));
    assert!(json.contains("\"mean_path_delay_us\":55"));
    assert!(json.contains("\"drift_ppm_x10\":-135"));
    assert!(json.contains("\"samples_ok\":4"));
    assert!(json.contains("\"samples_rejected\":0"));
    assert!(json.contains("\"locked_streak\":4"));
    assert!(json.contains("\"max_locked_streak\":4"));
    assert!(json.contains("\"abs_offset_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":42"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
