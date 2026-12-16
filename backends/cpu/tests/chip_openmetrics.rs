//! Host tests for zero-dependency OpenMetrics 1.0 & Prometheus 0.0.4 text exposition on
//! `FleetTelemetry` (`format_openmetrics()` and `format_prometheus()`).

use daedalus_cpu::chip::{DeviceStats, PowerMetrics, SystemMetrics};
use daedalus_cpu::param_host::{ChipWireFrame, FleetTelemetry};

#[test]
fn fleet_openmetrics_and_prometheus_emit_sorted_escaped_metrics_without_min() {
    let weird_id = "board\"a\\1\nline";
    let ds_a = DeviceStats {
        fps_x10: 600,
        avg_us: 15_400,
        p50_us: 15_200,
        p90_us: 16_100,
        p99_us: 17_800,
        max_us: 18_200,
        drop_count: 3,
        temp_c_x10: 415,
        ..DeviceStats::EMPTY
    };
    let sys_a = SystemMetrics {
        core_count: 2,
        core_permille: [784, 421, 0, 0],
        sram_used_kb: 128,
        sram_total_kb: 768,
        psram_used_kb: 2_048,
        psram_total_kb: 32_768,
        chip_temp_c_x10: 425,
        sensor_temp_c_x10: 382,
    };
    let pwr_a = PowerMetrics {
        bus_mv: 5_020,
        current_ma: 420,
        power_mw: 2_108,
        energy_uwh: 12_400,
        peak_power_mw: 2_600,
        flags: 0,
    };

    let ds_b = DeviceStats {
        fps_x10: 1205,
        avg_us: 8_200,
        p50_us: 8_000,
        p90_us: 8_400,
        p99_us: 9_100,
        max_us: 9_500,
        drop_count: 0,
        temp_c_x10: -45, // negative temperature formatting (-4.5 C)
        ..DeviceStats::EMPTY
    };
    let sys_b = SystemMetrics {
        core_count: 1,
        core_permille: [315, 0, 0, 0],
        sram_used_kb: 64,
        sram_total_kb: 264,
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: SystemMetrics::TEMP_NA, // falls back to DeviceStats -4.5 C
        sensor_temp_c_x10: SystemMetrics::TEMP_NA,
    };

    // Ingestion order independence: (a then b) == (b then a).
    let mut fleet_ab = FleetTelemetry::new();
    fleet_ab.ingest(weird_id, 1_000, ChipWireFrame::DeviceStats(ds_a));
    fleet_ab.ingest(weird_id, 1_001, ChipWireFrame::SystemMetrics(sys_a));
    fleet_ab.ingest(weird_id, 1_002, ChipWireFrame::PowerMetrics(pwr_a));
    fleet_ab.ingest("z-board", 1_000, ChipWireFrame::DeviceStats(ds_b));
    fleet_ab.ingest("z-board", 1_001, ChipWireFrame::SystemMetrics(sys_b));

    let mut fleet_ba = FleetTelemetry::new();
    fleet_ba.ingest("z-board", 1_001, ChipWireFrame::SystemMetrics(sys_b));
    fleet_ba.ingest("z-board", 1_000, ChipWireFrame::DeviceStats(ds_b));
    fleet_ba.ingest(weird_id, 1_002, ChipWireFrame::PowerMetrics(pwr_a));
    fleet_ba.ingest(weird_id, 1_001, ChipWireFrame::SystemMetrics(sys_a));
    fleet_ba.ingest(weird_id, 1_000, ChipWireFrame::DeviceStats(ds_a));

    let om = fleet_ab.format_openmetrics();
    let prom = fleet_ab.format_prometheus();
    assert_eq!(om, fleet_ba.format_openmetrics());
    assert_eq!(prom, fleet_ba.format_prometheus());

    // OpenMetrics terminates with # EOF\n and uses family name `mcu_drops` for counter header;
    // Prometheus omits # EOF and uses `mcu_drops_total` on header.
    assert!(om.ends_with("# EOF\n"));
    assert!(!prom.ends_with("# EOF\n"));
    assert!(om.contains("# TYPE mcu_drops counter\n"));
    assert!(prom.contains("# TYPE mcu_drops_total counter\n"));

    let esc = "board\\\"a\\\\1\\nline";
    // Verify all 8 families, exact escaped label values, and sorted device order.
    assert!(om.contains(&format!("mcu_fps{{device=\"{esc}\"}} 60.0\n")));
    assert!(om.contains("mcu_fps{device=\"z-board\"} 120.5\n"));
    assert!(om.find(esc).unwrap() < om.find("z-board").unwrap());

    for &(stat, val) in &[
        ("avg", 15_400u32),
        ("p50", 15_200),
        ("p90", 16_100),
        ("p99", 17_800),
        ("max", 18_200),
    ] {
        assert!(om.contains(&format!(
            "mcu_latency_us{{device=\"{esc}\",stat=\"{stat}\"}} {val}\n"
        )));
    }
    // Strictly omit `min`!
    assert!(!om.contains("stat=\"min\""));
    assert!(!prom.contains("stat=\"min\""));

    assert!(om.contains(&format!(
        "mcu_cpu_core_pct{{device=\"{esc}\",core=\"0\"}} 78.4\n"
    )));
    assert!(om.contains(&format!(
        "mcu_cpu_core_pct{{device=\"{esc}\",core=\"1\"}} 42.1\n"
    )));
    assert!(om.contains("mcu_cpu_core_pct{device=\"z-board\",core=\"0\"} 31.5\n"));

    assert!(om.contains(&format!(
        "mcu_temp_celsius{{device=\"{esc}\",sensor=\"chip\"}} 42.5\n"
    )));
    assert!(om.contains(&format!(
        "mcu_temp_celsius{{device=\"{esc}\",sensor=\"sensor\"}} 38.2\n"
    )));
    assert!(om.contains("mcu_temp_celsius{device=\"z-board\",sensor=\"chip\"} -4.5\n"));
    assert!(!om.contains("mcu_temp_celsius{device=\"z-board\",sensor=\"sensor\"}"));

    assert!(om.contains(&format!(
        "mcu_sram_used_bytes{{device=\"{esc}\"}} {}\n",
        128 * 1024
    )));
    assert!(om.contains(&format!(
        "mcu_sram_used_bytes{{device=\"z-board\"}} {}\n",
        64 * 1024
    )));
    assert!(om.contains(&format!(
        "mcu_psram_used_bytes{{device=\"{esc}\"}} {}\n",
        2_048 * 1024
    )));
    assert!(!om.contains("mcu_psram_used_bytes{device=\"z-board\"}"));

    assert!(om.contains(&format!("mcu_power_mw{{device=\"{esc}\"}} 2108\n")));
    assert!(!om.contains("mcu_power_mw{device=\"z-board\"}"));

    assert!(om.contains(&format!("mcu_drops_total{{device=\"{esc}\"}} 3\n")));
    assert!(om.contains("mcu_drops_total{device=\"z-board\"} 0\n"));

    // Empty fleet emits only `# EOF\n` in OpenMetrics and empty string in Prometheus.
    let empty = FleetTelemetry::new();
    assert_eq!(empty.format_openmetrics(), "# EOF\n");
    assert_eq!(empty.format_prometheus(), "");
}
