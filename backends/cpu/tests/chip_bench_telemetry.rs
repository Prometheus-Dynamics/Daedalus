//! Host tests for `FleetBenchTable::from_fleet_telemetry`, Stretch-Ladder PASS/FAIL badges, and
//! fleet-bench-compatible JSON export bridging live `DeviceStats`, `VisionMetrics`,
//! `CameraMetrics`, and `SystemMetrics` (strictly `AVG / P50 / P90 / P99 / MAX`, omitting `min`).

use daedalus_cpu::chip::{CameraMetrics, DeviceStats, SystemMetrics, VisionMetrics};
use daedalus_cpu::param_host::{ChipWireFrame, FleetBenchTable, FleetTelemetry};

#[test]
fn fleet_bench_from_fleet_telemetry_bridges_live_frames_badges_and_bench_json_without_min() {
    let mut fleet = FleetTelemetry::new();

    // Board 1: full telemetry (DeviceStats + VisionMetrics + CameraMetrics + SystemMetrics)
    // 1280x720 with avg_us = 14_200 us -> PASS 720p@60 (passes 720p@30 and 720p@60, fails 720p@120).
    fleet.ingest(
        "board-fast",
        1_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 684,
            avg_us: 14_200,
            p50_us: 13_900,
            p90_us: 15_100,
            p99_us: 16_000,
            max_us: 16_400,
            ..DeviceStats::EMPTY
        }),
    );
    fleet.ingest(
        "board-fast",
        1_001,
        ChipWireFrame::VisionMetrics(VisionMetrics {
            width: 1280,
            height: 720,
            full_us: 14_200,
            trk_us: 2_100,
            detected_count: 3,
            relock_hits: 9,
            fallback_count: 1,
            pose_count: 3,
            subpx_err_x100: 14,
            mode_flags: VisionMetrics::MODE_TRK | VisionMetrics::MODE_POSE_F32,
        }),
    );
    fleet.ingest(
        "board-fast",
        1_002,
        ChipWireFrame::CameraMetrics(CameraMetrics {
            width: 1280,
            height: 720,
            sensor_fps_x10: 600,
            mean_luma: 124,
            flags: CameraMetrics::FLAG_AE_LOCKED,
            exposure_us: 6_500,
            gain_q8: 256,
            disp_boost_q8: 256,
            wb_gains_q8: [256, 256, 256],
            csi_drops: 1,
            display_underruns: 0,
        }),
    );
    fleet.ingest(
        "board-fast",
        1_003,
        ChipWireFrame::SystemMetrics(SystemMetrics {
            core_count: 2,
            core_permille: [710, 440, 0, 0],
            sram_used_kb: 180,
            sram_total_kb: 768,
            psram_used_kb: 4_096,
            psram_total_kb: 32_768,
            chip_temp_c_x10: 452,
            sensor_temp_c_x10: 398,
        }),
    );

    // Board 2: 1920x1080 slow vision-only board (no DeviceStats, falls back to VisionMetrics::active_us)
    // active_us = 48_000 us -> FAIL 1080p@30 (budget 33_333 us).
    fleet.ingest(
        "board-slow",
        1_010,
        ChipWireFrame::VisionMetrics(VisionMetrics {
            width: 1920,
            height: 1080,
            full_us: 48_000,
            trk_us: 0,
            detected_count: 1,
            relock_hits: 0,
            fallback_count: 4,
            pose_count: 1,
            subpx_err_x100: 25,
            mode_flags: VisionMetrics::MODE_FULL,
        }),
    );

    // Board 3: non-ladder custom resolution 320x240 from CameraMetrics only -> N/A badge.
    fleet.ingest(
        "board-tiny",
        1_020,
        ChipWireFrame::CameraMetrics(CameraMetrics {
            width: 320,
            height: 240,
            sensor_fps_x10: 150,
            mean_luma: 95,
            flags: 0,
            exposure_us: 12_000,
            gain_q8: 384,
            disp_boost_q8: 256,
            wb_gains_q8: [256, 256, 256],
            csi_drops: 0,
            display_underruns: 0,
        }),
    );

    let bench = FleetBenchTable::from_fleet_telemetry(&fleet);
    assert_eq!(bench.len(), 3);

    let r_fast = bench.get("board-fast", 1280, 720, "VIS").unwrap();
    assert_eq!(r_fast.avg_us, 14_200);
    assert_eq!(r_fast.p99_us, 16_000);
    assert_eq!(r_fast.tier_met.unwrap().target_fps, 60);
    assert!(r_fast.vision_metrics.is_some());
    assert!(r_fast.camera_metrics.is_some());

    let r_slow = bench.get("board-slow", 1920, 1080, "VIS").unwrap();
    assert_eq!(r_slow.avg_us, 48_000);
    assert!(r_slow.tier_met.is_none());

    let r_tiny = bench.get("board-tiny", 320, 240, "CAM").unwrap();
    assert_eq!(r_tiny.fps_x10, 150);

    // Stretch-Ladder PASS/FAIL badges
    let badges = bench.stretch_ladder_badges();
    assert_eq!(badges.len(), 3);
    assert_eq!(badges[0].device_id, "board-fast");
    assert!(badges[0].passed);
    assert_eq!(badges[0].status, "PASS");
    assert_eq!(badges[0].badge, "PASS 720p@60");
    assert_eq!(badges[0].rungs.len(), 3); // 720p@30, 720p@60, 720p@120
    assert_eq!(badges[0].rungs[0].badge, "720p@30 PASS");
    assert_eq!(badges[0].rungs[1].badge, "720p@60 PASS");
    assert_eq!(badges[0].rungs[2].badge, "720p@120 FAIL");

    assert_eq!(badges[1].device_id, "board-slow");
    assert!(!badges[1].passed);
    assert_eq!(badges[1].status, "FAIL");
    assert_eq!(badges[1].badge, "FAIL 1080p@30");

    assert_eq!(badges[2].device_id, "board-tiny");
    assert!(!badges[2].passed);
    assert_eq!(badges[2].status, "N/A");
    assert_eq!(badges[2].badge, "N/A 320x240");

    // Fleet-bench-compatible JSON report strictly omits `min` and includes all sections.
    let json = bench.to_fleet_bench_json();
    assert_eq!(json, bench.to_fleet_bench_json());
    assert!(json.contains("\"schema_version\":1"));
    assert!(json.contains("\"summary\":{\"total_boards\":3,\"passed\":1,\"failed\":1,\"na\":1}"));
    assert!(json.contains(
        "\"latency_us\":{\"avg\":14200,\"p50\":13900,\"p90\":15100,\"p99\":16000,\"max\":16400}"
    ));
    assert!(json.contains(
        "\"latency_ms\":{\"avg\":14.2,\"p50\":13.9,\"p90\":15.1,\"p99\":16.0,\"max\":16.4}"
    ));
    assert!(json.contains("\"badge\":\"PASS 720p@60\""));
    assert!(json.contains("\"badge\":\"FAIL 1080p@30\""));
    assert!(json.contains("\"badge\":\"720p@120 FAIL\""));
    assert!(json.contains("\"vision\":{\"width\":1280,\"height\":720,\"full_us\":14200,\"trk_us\":2100,\"detected_count\":3,\"relock_hits\":9,\"fallback_count\":1,\"pose_count\":3,\"subpx_err_x100\":14,\"mode_flags\":18,\"mode\":\"TRK\"}"));
    assert!(json.contains(
        "\"camera\":{\"width\":1280,\"height\":720,\"sensor_fps_x10\":600,\"exposure_us\":6500"
    ));
    assert!(json.contains("\"sram_headroom_kb\":588"));
    assert!(!json.contains("min_us"));
    assert!(!json.contains("\"min\":"));

    // Markdown badge table strictly omits `min` and prints PASS/FAIL badges.
    let md = bench.format_badges_markdown();
    assert!(md.contains("**Stretch-Ladder Summary:** 3 rows (PASS: 1, FAIL: 1, N/A: 1)"));
    assert!(md.contains("| board-fast | 1280x720 VIS | PASS 720p@60 |"));
    assert!(md.contains("| board-slow | 1920x1080 VIS | FAIL 1080p@30 |"));
    assert!(md.contains("| board-tiny | 320x240 CAM | N/A 320x240 |"));
    assert!(!md.contains("Min"));
}
