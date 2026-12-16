//! Integration tests for `#![no_std]` zero-alloc [`McuMemoryBusGuard`]: pure-32-bit bus
//! throughput (`KiB/s`), utilization permille, `Nominal / HighWater / BusSaturated / OomImminent`
//! classification, peak-frame dominant-channel attribution, L2/PSRAM high-water marks, and
//! zero-`core::fmt` JSON export (strictly omitting `min` metric keys).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    MEMORY_BUS_CHANNEL_NAMES, McuMemoryBusConfig, McuMemoryBusGuard, MemoryBusChannel,
    MemoryPressure, write_memory_bus_json,
};

#[test]
fn memory_bus_guard_classifies_pressure_peak_channel_high_water_and_is_zero_alloc() {
    let cfg = McuMemoryBusConfig {
        bus_cap_kb_per_s: 1_000_000,
        l2_total_kb: 768,
        psram_total_kb: 32_768,
        warn_bus_permille: 700,
        sat_bus_permille: 900,
        oom_free_l2_kb: 64,
        oom_free_psram_kb: 2_048,
    };
    let mut guard = McuMemoryBusGuard::<16>::new(cfg);
    let mut json_buf = [0u8; 1536];

    let (json_len, allocs) = counted(|| {
        // 8 Nominal frames at 20 ms (50 FPS): 7_200 KiB -> 360_000 KiB/s (360 pm).
        for _ in 0..8 {
            assert_eq!(
                guard.record_frame(20_000, [1_800, 1_800, 1_800, 1_600, 200], 300, 10_000),
                MemoryPressure::Nominal
            );
        }

        // Frame 9: HighWater via bus utilization (15_600 KiB / 20 ms = 780_000 KiB/s -> 780 pm).
        assert_eq!(
            guard.record_frame(20_000, [3_000, 3_000, 3_000, 6_000, 600], 360, 12_000),
            MemoryPressure::HighWater
        );

        // Frame 10: BusSaturated (19_200 KiB / 20 ms = 960_000 KiB/s -> 960 pm), vision dominates.
        assert_eq!(
            guard.record_frame(20_000, [3_000, 3_000, 3_000, 9_600, 600], 420, 16_000),
            MemoryPressure::BusSaturated
        );

        // Frame 11: OomImminent via PSRAM floor (free = 1_968 <= 2_048) even with nominal bus.
        assert_eq!(
            guard.record_frame(20_000, [1_000, 1_000, 1_000, 1_000, 100], 400, 30_800),
            MemoryPressure::OomImminent
        );

        // Frame 12: OomImminent via L2 floor (free = 58 <= 64) + simultaneous BusSaturated.
        assert_eq!(
            guard.record_frame(20_000, [3_000, 3_000, 3_000, 9_000, 200], 710, 20_000),
            MemoryPressure::OomImminent
        );

        write_memory_bus_json(&guard, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state memory bus guard recording and JSON export must not allocate"
    );

    assert_eq!(guard.frames(), 12);
    assert_eq!(guard.pressure(), MemoryPressure::OomImminent);
    assert_eq!(guard.high_water_events(), 1);
    assert_eq!(guard.bus_sat_events(), 2);
    assert_eq!(guard.oom_events(), 2);
    assert_eq!(guard.peak_l2_used_kb(), 710);
    assert_eq!(guard.peak_psram_used_kb(), 30_800);

    let pf = guard.peak_frame();
    assert_eq!(pf.seq, 10);
    assert_eq!(pf.throughput_kb_per_s, 960_000);
    assert_eq!(pf.util_permille, 960);
    assert_eq!(pf.dominant_channel_idx, MemoryBusChannel::Vision as u8);
    assert_eq!(pf.dominant_channel_name(), "vision");
    assert_eq!(pf.dominant_channel_kb, 9_600);
    assert_eq!(pf.dominant_share_permille, 500);
    assert_eq!(pf.channel_kb, [3_000, 3_000, 3_000, 9_600, 600]);

    let tp = guard.throughput_stats();
    assert_eq!(tp.samples, 12);
    assert_eq!(tp.p50_us, 360_000);
    assert_eq!(tp.max_us, 960_000);

    let ut = guard.util_stats();
    assert_eq!(ut.samples, 12);
    assert_eq!(ut.p50_us, 360);
    assert_eq!(ut.max_us, 960);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"pressure\":\"oom_imminent\",\"frames\":12,\"high_water_events\":1,\"bus_sat_events\":2,\"oom_events\":2,"
    ));
    assert!(json.contains("\"peak_used_kb\":710,"));
    assert!(json.contains("\"peak_used_kb\":30800,"));
    assert!(json.contains("\"dominant_channel_idx\":3,\"dominant_channel\":\"vision\",\"dominant_channel_kb\":9600,\"dominant_share_permille\":500"));
    assert!(json.contains("\"channels_kb\":[3000,3000,3000,9600,600]"));
    assert!(json.contains("\"throughput_kb_per_s\":{\"samples\":12,"));
    assert!(json.contains("\"util_permille\":{\"samples\":12,"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_us") && !json.contains("\"min_"),
        "memory bus JSON must strictly omit min metric keys: {json}"
    );
}

#[test]
fn memory_bus_guard_edge_cases_headroom_warn_zero_period_tiny_buf_and_reset() {
    for (idx, &name) in MEMORY_BUS_CHANNEL_NAMES.iter().enumerate() {
        let ch = MemoryBusChannel::from_index(idx).expect("valid channel");
        assert_eq!(ch.index(), idx);
        assert_eq!(ch.as_str(), name);
    }
    assert!(MemoryBusChannel::from_index(5).is_none());

    let cfg = McuMemoryBusConfig::default();
    let mut guard = McuMemoryBusGuard::<8>::new(cfg);

    // Zero frame period avoids division by zero and stays Nominal.
    assert_eq!(
        guard.record_frame(0, [1_000, 0, 0, 0, 0], 200, 4_000),
        MemoryPressure::Nominal
    );
    assert_eq!(guard.last_throughput_kb_per_s(), 0);
    assert_eq!(guard.last_util_permille(), 0);

    // L2 free headroom <= 2 * oom_free_l2_kb (100 <= 128) raises HighWater even with idle bus.
    assert_eq!(
        guard.record_frame(33_333, [500, 0, 0, 0, 0], 668, 4_000),
        MemoryPressure::HighWater
    );
    assert_eq!(guard.high_water_events(), 1);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(guard.write_memory_bus_json(&mut tiny), Err(WebFrameError));

    // Reset clears everything while preserving config.
    guard.reset();
    assert_eq!(guard.frames(), 0);
    assert_eq!(guard.pressure(), MemoryPressure::Nominal);
    assert_eq!(guard.peak_l2_used_kb(), 0);
    assert_eq!(guard.peak_psram_used_kb(), 0);
    assert_eq!(guard.high_water_events(), 0);
    assert_eq!(guard.bus_sat_events(), 0);
    assert_eq!(guard.oom_events(), 0);
    assert_eq!(guard.config(), cfg);
}
