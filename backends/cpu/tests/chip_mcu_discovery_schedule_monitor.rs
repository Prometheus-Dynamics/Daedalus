//! Integration tests for `#![no_std]` zero-alloc [`McuDiscoveryScheduleMonitor`]:
//! - Multi-tier vision discovery-slice tracking (`coarse`, `split`, `fine`, `roi`), tag
//!   sanitization, bounds checks, per-tier `frames`, `novel_hits`, `clutter_rejects`, `barriers`,
//!   and lockstep [`LogLinearHist`] `slice_us` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly
//!   omitting `min`),
//! - Pure-32-bit `barriers_per_frame_x100`, `tier_skew_x100` (worst-tier `p99` vs fastest-tier
//!   `p50`), and `worst_tier_idx`,
//! - Non-latching [`DiscoveryScheduleVerdict`] (`Balanced -> Skewed -> Overloaded -> Balanced`),
//! - Zero-`core::fmt` `/v1/vision/discovery` JSON contract (`write_discovery_schedule_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DISCOVERY_NO_TIER, DiscoveryScheduleConfig, DiscoveryScheduleError, DiscoveryScheduleVerdict,
    DiscoverySliceSample, McuDiscoveryScheduleMonitor, ratio_x100_u32,
    write_discovery_schedule_json,
};

#[test]
fn discovery_schedule_monitor_tiers_skew_barriers_and_recovery() {
    assert_eq!(ratio_x100_u32(3_500, 1_000), 350);
    assert_eq!(ratio_x100_u32(0, 1_000), 0);
    assert_eq!(ratio_x100_u32(1_000, 0), 0);

    let mut cfg = DiscoveryScheduleConfig::new();
    cfg.window_samples = 8;
    cfg.skewed_ratio_x100 = 250; // >= 2.50x
    cfg.overloaded_ratio_x100 = 500; // >= 5.00x
    cfg.skewed_slice_p99_us = 4_000;
    cfg.overloaded_slice_p99_us = 10_000;
    cfg.skewed_barriers_x100 = 250;
    cfg.overloaded_barriers_x100 = 400;

    let mut mon: McuDiscoveryScheduleMonitor<4, 16> = McuDiscoveryScheduleMonitor::new(cfg);
    mon.register_tier(0, b"Coarse-0").unwrap();
    mon.register_tier(1, b"Split.1").unwrap();
    mon.register_tier(2, b"fine_strip").unwrap();
    mon.register_tier(3, b"roi").unwrap();
    assert_eq!(
        mon.register_tier(4, b"bad"),
        Err(DiscoveryScheduleError::InvalidTierIndex)
    );
    assert_eq!(mon.verdict(), DiscoveryScheduleVerdict::Balanced);
    assert_eq!(mon.snapshot().worst_tier_idx, DISCOVERY_NO_TIER);

    // 1. Balanced window across all 4 tiers (slice_us 1_000..1_800 -> ratio <= 1.80x, 1 barrier/frame).
    let balanced_us = [1_000u32, 1_200, 1_500, 1_800];
    for i in 0..8usize {
        let tid = i % 4;
        let v = mon
            .record_slice(DiscoverySliceSample {
                tier_idx: tid,
                slice_us: balanced_us[tid],
                novel_hits: if tid == 0 { 2 } else { 1 },
                clutter_rejects: 3,
                barriers: 1,
            })
            .unwrap();
        assert_eq!(v, DiscoveryScheduleVerdict::Balanced);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, DiscoveryScheduleVerdict::Balanced);
    assert_eq!(s1.enabled_tiers, 4);
    assert_eq!(s1.total_frames, 8);
    assert_eq!(s1.total_novel_hits, 10);
    assert_eq!(s1.total_clutter_rejects, 24);
    assert_eq!(s1.barriers_per_frame_x100, 100);
    assert_eq!(s1.worst_tier_idx, 3);
    assert!(s1.tier_skew_x100 < 250);
    assert_eq!(s1.tiers[0].tag_str(), "coarse-0");
    assert_eq!(s1.tiers[1].tag_str(), "split_1");

    // 2. Skewed window: tier 2 blows up to 3_600 us while tier 0 stays at 1_000 us -> ~3.60x >= 2.50x!
    for i in 0..8usize {
        let tid = i % 4;
        let us = if tid == 2 { 3_600 } else { 1_000 };
        let _ = mon
            .record_slice(DiscoverySliceSample {
                tier_idx: tid,
                slice_us: us,
                novel_hits: 1,
                clutter_rejects: 5,
                barriers: 2,
            })
            .unwrap();
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, DiscoveryScheduleVerdict::Skewed);
    assert_eq!(s2.worst_tier_idx, 2);
    assert!(s2.tier_skew_x100 >= 250 && s2.tier_skew_x100 < 500);
    assert_eq!(s2.barriers_per_frame_x100, 200);

    // 3. Overloaded window: tier 1 spikes to 11_500 us (> 10_000 us & > 5.00x) + 5 barriers/frame!
    for i in 0..8usize {
        let tid = i % 4;
        let us = if tid == 1 { 11_500 } else { 1_100 };
        let _ = mon
            .record_slice(DiscoverySliceSample {
                tier_idx: tid,
                slice_us: us,
                novel_hits: 0,
                clutter_rejects: 12,
                barriers: 5,
            })
            .unwrap();
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, DiscoveryScheduleVerdict::Overloaded);
    assert_eq!(s3.worst_tier_idx, 1);
    assert!(s3.worst_p99_us >= 10_000);
    assert_eq!(s3.barriers_per_frame_x100, 500);
    assert_eq!(s3.tiers[1].slice_us.lifetime_max, 11_500);

    // 4. Non-latching recovery back to Balanced on a tight, even window!
    for i in 0..8usize {
        let tid = i % 4;
        let _ = mon
            .record_slice(DiscoverySliceSample {
                tier_idx: tid,
                slice_us: 1_200,
                novel_hits: 2,
                clutter_rejects: 1,
                barriers: 1,
            })
            .unwrap();
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, DiscoveryScheduleVerdict::Balanced);
    assert_eq!(s4.barriers_per_frame_x100, 100);
    assert_eq!(s4.tiers[1].slice_us.lifetime_max, 11_500);
}

#[test]
fn discovery_schedule_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_560];

    let (len, allocs) = counted(|| {
        let mut cfg = DiscoveryScheduleConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuDiscoveryScheduleMonitor<4, 16> = McuDiscoveryScheduleMonitor::new(cfg);
        mon.register_tier(0, b"coarse").unwrap();
        mon.register_tier(1, b"fine").unwrap();

        for i in 0..4usize {
            let _ = mon
                .record_slice(DiscoverySliceSample {
                    tier_idx: i & 1,
                    slice_us: if (i & 1) == 0 { 1_000 } else { 1_600 },
                    novel_hits: 2,
                    clutter_rejects: 4,
                    barriers: 1,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, DiscoveryScheduleVerdict::Balanced);
        assert_eq!(snap.worst_tier_idx, 1);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_discovery_schedule_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, DiscoveryScheduleVerdict::Balanced);
        assert_eq!(cleared.total_frames, 0);
        assert_eq!(cleared.enabled_tiers, 2);
        assert_eq!(cleared.worst_tier_idx, DISCOVERY_NO_TIER);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"balanced\""));
    assert!(json.contains("\"enabled_tiers\":2"));
    assert!(json.contains("\"total_frames\":4"));
    assert!(json.contains("\"total_novel_hits\":8"));
    assert!(json.contains("\"total_clutter_rejects\":16"));
    assert!(json.contains("\"barriers_per_frame_x100\":100"));
    assert!(json.contains("\"tier_skew_x100\":"));
    assert!(json.contains("\"worst_tier_idx\":1"));
    assert!(json.contains("\"tag\":\"coarse\""));
    assert!(json.contains("\"tag\":\"fine\""));
    assert!(json.contains("\"slice_us\":{\"samples\":2"));
    assert!(json.contains("\"lifetime_max\":1600"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
