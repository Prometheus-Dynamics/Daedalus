//! Integration tests for `#![no_std]` zero-alloc [`McuMultiCamSyncMonitor`]: bundled
//! `record_bundle` & asynchronous per-camera `record_capture` timestamp synchronization, exact
//! inter-camera `skew_us` without 64-bit division, missed-sync & stale-capture accounting,
//! non-latching `MultiCamSyncHealth` (`Locked | Drifting | Skewed | Desynced`) transitions &
//! recovery, rolling `RollingLogLinearHist` stats (`AVG/P50/P90/P99/MAX` + `lifetime_max`),
//! `write_multicam_sync_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    MULTICAM_TS_MISSING, McuMultiCamSyncMonitor, MultiCamSyncConfig, MultiCamSyncError,
    MultiCamSyncHealth, write_multicam_sync_json,
};

#[test]
fn bundle_sync_skew_stale_incomplete_and_non_latching_recovery() {
    let mut cfg = MultiCamSyncConfig::new(1_500);
    cfg.window_samples = 4;
    cfg.stale_capture_us = 25_000;
    let mut mon: McuMultiCamSyncMonitor<3> = McuMultiCamSyncMonitor::new(cfg);

    let c0 = mon.register_camera("left").unwrap();
    let c1 = mon.register_camera("right").unwrap();
    let c2 = mon.register_camera("rear").unwrap();
    assert_eq!(mon.register_camera("extra"), Err(MultiCamSyncError::Full));

    // 1. 4 tight hardware-synced bundles (skew <= 400 us) -> Locked, sync_permille = 1000.
    let base = 10_000_000_000u64; // > u32::MAX to prove u64 timestamps work cleanly!
    for i in 0..4u64 {
        let t = base + i * 16_667;
        let out = mon.record_bundle(&[t, t + 200, t + 400]);
        assert!(out.synced);
        assert!(!out.incomplete);
        assert_eq!(out.skew_us, 400);
        assert_eq!(out.health, MultiCamSyncHealth::Locked);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.sync_permille, 1_000);
    assert_eq!(s1.window.synced_bundles, 4);
    assert_eq!(s1.skew_us.max, 400);

    // 2. Introduce a 10 ms skew + missing camera + stale capture (30 ms lag) -> Desynced!
    let t2 = base + 100_000;
    let o_skew = mon.record_bundle(&[t2, t2 + 10_000, t2 + 500]);
    assert!(!o_skew.synced);
    assert_eq!(o_skew.skew_us, 10_000);

    let o_miss = mon.record_bundle(&[t2 + 16_667, MULTICAM_TS_MISSING, t2 + 16_900]);
    assert!(o_miss.incomplete);
    assert!(!o_miss.synced);
    assert_eq!(o_miss.present_cams, 2);

    let o_stale = mon.record_bundle(&[t2 + 33_334, t2 + 33_500, t2 + 65_000]);
    assert!(!o_stale.synced);
    assert_eq!(o_stale.stale_cams, 2);

    let _ = mon.record_bundle(&[t2 + 50_000, t2 + 62_000, t2 + 50_200]);

    let s2 = mon.snapshot();
    assert_eq!(s2.health, MultiCamSyncHealth::Desynced);
    assert_eq!(s2.window.incomplete_bundles, 1);
    assert_eq!(s2.window.skewed_bundles, 3);
    assert_eq!(mon.camera_snapshot(c1).unwrap().missed_syncs, 1);
    assert!(mon.camera_snapshot(c0).unwrap().stale_captures >= 1);
    assert!(mon.camera_snapshot(c2).unwrap().max_lag_us >= 9_500);

    // 3. 4 clean bundles roll a fresh window -> non-latching recovery back to Locked!
    for i in 0..4u64 {
        let t = base + 500_000 + i * 16_667;
        let _ = mon.record_bundle(&[t, t + 100, t + 250]);
    }
    assert_eq!(mon.health(), MultiCamSyncHealth::Locked);
    assert_eq!(mon.snapshot().sync_permille, 1_000);
}

#[test]
fn async_record_capture_handles_normal_pairs_and_dropped_frame_laps() {
    let mut cfg = MultiCamSyncConfig::new(1_000);
    cfg.window_samples = 4;
    let mut mon: McuMultiCamSyncMonitor<2> = McuMultiCamSyncMonitor::new(cfg);
    let left = mon.register_camera("cam_l").unwrap();
    let right = mon.register_camera("cam_r").unwrap();

    assert_eq!(
        mon.record_capture(5, 1_000),
        Err(MultiCamSyncError::InvalidIndex)
    );

    // Pair 1 arrives asynchronously within 300 us -> auto-flushes synced bundle!
    assert_eq!(mon.record_capture(left, 1_000_000), Ok(None));
    let out = mon.record_capture(right, 1_000_300).unwrap().unwrap();
    assert!(out.synced);
    assert_eq!(out.skew_us, 300);

    // Right camera drops frame 2: left delivers 1_016_667 and then laps with 1_033_334!
    assert_eq!(mon.record_capture(left, 1_016_667), Ok(None));
    let lap = mon.record_capture(left, 1_033_334).unwrap().unwrap();
    assert!(lap.incomplete);
    assert_eq!(lap.present_cams, 1);
    assert_eq!(mon.camera_snapshot(right).unwrap().missed_syncs, 1);

    // Right catches up for frame 3 (1_033_500) -> completes synced bundle!
    let pair3 = mon.record_capture(right, 1_033_500).unwrap().unwrap();
    assert!(pair3.synced);
    assert_eq!(pair3.skew_us, 166);
    assert_eq!(mon.flush_pending(), None);
}

#[test]
fn multicam_sync_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_536];

    let (len, allocs) = counted(|| {
        let mut cfg = MultiCamSyncConfig::new(1_500);
        cfg.window_samples = 4;
        let mut mon: McuMultiCamSyncMonitor<2> = McuMultiCamSyncMonitor::new(cfg);
        let _ = mon.register_camera("left").unwrap();
        let _ = mon.register_camera("right").unwrap();

        let _ = mon.record_bundle(&[1_000_000, 1_000_200]);
        let _ = mon.record_bundle(&[1_016_667, 1_016_900]);
        let _ = mon.record_bundle(&[1_033_334, 1_033_600]);
        let _ = mon.record_bundle(&[1_050_000, 1_052_500]); // 2_500 us skew -> Drifting

        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.window.synced_bundles, 3);
        assert_eq!(snap.window.skewed_bundles, 1);
        assert_eq!(snap.sync_permille, 750);
        assert_eq!(snap.health, MultiCamSyncHealth::Skewed);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_multicam_sync_json(&mon, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.cam_count(), 2);
        assert_eq!(mon.snapshot().lifetime.bundles, 0);
        n
    });

    assert_eq!(allocs, 0, "McuMultiCamSyncMonitor must allocate zero heap");

    let json = core::str::from_utf8(&buf[..len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"health\":\"skewed\",\"cam_count\":2"));
    assert!(
        json.contains("\"sync_tolerance_us\":1500,\"window_samples\":4,\"windows_completed\":1")
    );
    assert!(json.contains("\"sync_permille\":750"));
    assert!(json.contains("\"skew_us\":{\"samples\":4"));
    assert!(json.contains("\"cameras\":[{\"id\":0,\"tag\":\"left\""));
    assert!(
        !json.contains("\"min\":") && !json.contains("\"min_") && !json.contains("_min\":"),
        "JSON must strictly omit any min keys: {json}"
    );
}
