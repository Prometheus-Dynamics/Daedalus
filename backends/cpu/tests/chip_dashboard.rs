//! Host tests for zero-dependency ANSI / Unicode terminal fleet dashboard rendering on
//! `FleetTelemetry::render_terminal_dashboard(now_ms, stale_after_ms, use_color)`.

use daedalus_cpu::chip::{DeviceStats, PowerMetrics, StreamInfo, SystemMetrics};
use daedalus_cpu::param_host::{ChipWireFrame, FleetTelemetry};

fn strip_ansi(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut chars = src.chars();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            for esc in chars.by_ref() {
                if esc == 'm' {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[test]
fn fleet_terminal_dashboard_renders_bars_sparklines_color_and_plain_without_min() {
    let mut fleet = FleetTelemetry::new();

    // board-a: OK, 1280x720 RAW8, dual-core, SRAM + PSRAM, PowerMetrics, chip+sensor temp.
    fleet.ingest(
        "board-a",
        4_580,
        ChipWireFrame::StreamInfo(StreamInfo {
            width: 1280,
            height: 720,
            fourcc: *b"RAW8",
            detected_count: 3,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 0,
        }),
    );
    fleet.ingest(
        "board-a",
        4_580,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 600,
            avg_us: 15_400,
            p50_us: 15_200,
            p90_us: 16_100,
            p99_us: 17_800,
            max_us: 18_200,
            drop_count: 1,
            temp_c_x10: 415,
            ..DeviceStats::EMPTY
        }),
    );
    fleet.ingest(
        "board-a",
        4_580,
        ChipWireFrame::SystemMetrics(SystemMetrics {
            core_count: 2,
            core_permille: [784, 421, 0, 0],
            sram_used_kb: 128,
            sram_total_kb: 768,
            psram_used_kb: 2_048,
            psram_total_kb: 32_768,
            chip_temp_c_x10: 425,
            sensor_temp_c_x10: 382,
        }),
    );
    fleet.ingest(
        "board-a",
        4_580,
        ChipWireFrame::PowerMetrics(PowerMetrics {
            bus_mv: 5_020,
            current_ma: 420,
            power_mw: 2_108,
            energy_uwh: 12_400,
            peak_power_mw: 2_600,
            flags: 0,
        }),
    );

    // board-b: STALE, single-core hot chip, no PSRAM, no PowerMetrics.
    fleet.ingest(
        "board-b",
        1_000,
        ChipWireFrame::DeviceStats(DeviceStats {
            fps_x10: 250,
            avg_us: 39_500,
            p50_us: 38_000,
            p90_us: 41_000,
            p99_us: 45_000,
            max_us: 48_000,
            drop_count: 4,
            temp_c_x10: 785,
            ..DeviceStats::EMPTY
        }),
    );
    fleet.ingest(
        "board-b",
        1_000,
        ChipWireFrame::SystemMetrics(SystemMetrics {
            core_count: 1,
            core_permille: [920, 0, 0, 0],
            sram_used_kb: 220,
            sram_total_kb: 264,
            psram_used_kb: 0,
            psram_total_kb: 0,
            chip_temp_c_x10: 785,
            sensor_temp_c_x10: SystemMetrics::TEMP_NA,
        }),
    );

    let plain = fleet.render_terminal_dashboard(5_000, 2_000, false);
    let color = fleet.render_terminal_dashboard(5_000, 2_000, true);

    // Plain mode has zero ANSI escape sequences; color mode has ANSI codes and strips back identically!
    assert!(!plain.contains('\x1b'));
    assert!(color.contains("\x1b[32m[OK   ]\x1b[0m"));
    assert!(color.contains("\x1b[31m[STALE]\x1b[0m"));
    assert_eq!(strip_ansi(&color), plain);

    // Summary header, sorted panels, stream & tier, latency (no MIN!), bars, sparklines, power.
    assert!(plain.starts_with("FLEET DASHBOARD | boards:2 (ok:1 stale:1) | t=5000ms\n"));
    assert!(plain.find("board-a").unwrap() < plain.find("board-b").unwrap());
    assert!(plain.contains("[OK   ] board-a  age:420ms  1280x720 RAW8 (3T) tier:60FPS"));
    assert!(plain.contains("60.0 FPS  AVG:15.4 P50:15.2 P90:16.1 P99:17.8 MAX:18.2ms"));
    assert!(!plain.contains("MIN:"));
    assert!(plain.contains("C0 [██████░░] 78.4%  C1 [███░░░░░] 42.1%"));
    assert!(plain.contains("TEMP chip:42.5C sensor:38.2C"));
    assert!(plain.contains("SRAM [█░░░░░░░] 128/768K(16.7%)"));
    assert!(plain.contains("PSRAM [█░░░░░░░] 2048/32768K(6.3%)"));
    assert!(plain.contains("PWR 2108mW(12.4mWh)"));
    assert!(plain.contains("D:1 F:0"));
    assert!(plain.contains("[STALE] board-b  age:4000ms"));
    assert!(plain.contains("TEMP chip:78.5C"));
    assert!(plain.chars().any(|c| "▁▂▃▄▅▆▇█".contains(c)));

    // Empty fleet renders a clean header without panic or ANSI leaks in plain mode.
    let empty = FleetTelemetry::new().render_terminal_dashboard(0, 1_000, false);
    assert_eq!(
        empty,
        "FLEET DASHBOARD | boards:0 (ok:0 stale:0) | t=0ms\n(no devices reported)\n"
    );
}
