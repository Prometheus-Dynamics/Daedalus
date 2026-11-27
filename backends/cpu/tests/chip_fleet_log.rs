//! Host tests for `FleetLog` query & summary utilities (`filter_by_device`, `slice_time_range`,
//! `summarize`, `summarize_reader`, `FleetLogSummary` ASCII / Markdown / RFC 8259 JSON).

use std::io::Cursor;

use daedalus_cpu::chip::wire::{
    TAG_DEVICE_STATS, TAG_FAULT_LOG, TAG_POWER_METRICS, TAG_STREAM_INFO, TAG_SYSTEM_METRICS,
};
use daedalus_cpu::chip::{
    DeviceStats, FaultEvent, FaultLog, PowerMetrics, StreamInfo, SystemMetrics,
};
use daedalus_cpu::param_host::{
    FleetLogError, FleetLogWriter, filter_by_device, read_fleet_log, slice_time_range, summarize,
    summarize_reader,
};

fn rec_stats(log: &mut FleetLogWriter<Vec<u8>>, ts: u64, dev: &str, temp: i16, drops: u32) {
    let ds = DeviceStats {
        fps_x10: 600,
        avg_us: 16_000,
        p50_us: 15_800,
        p90_us: 16_200,
        p99_us: 17_000,
        max_us: 17_500,
        temp_c_x10: temp,
        drop_count: drops,
        ..DeviceStats::EMPTY
    };
    let mut buf = [0u8; DeviceStats::WIRE_LEN];
    let n = ds.encode(&mut buf).unwrap();
    log.record(ts, dev, &buf[..n]).unwrap();
}

fn rec_sys(log: &mut FleetLogWriter<Vec<u8>>, ts: u64, dev: &str, chip_t: i16, sensor_t: i16) {
    let sys = SystemMetrics {
        core_count: 2,
        core_permille: [650, 400, 0, 0],
        sram_used_kb: 128,
        sram_total_kb: 768,
        psram_used_kb: 2048,
        psram_total_kb: 32768,
        chip_temp_c_x10: chip_t,
        sensor_temp_c_x10: sensor_t,
    };
    let mut buf = [0u8; SystemMetrics::WIRE_LEN];
    let n = sys.encode(&mut buf).unwrap();
    log.record(ts, dev, &buf[..n]).unwrap();
}

fn rec_power(
    log: &mut FleetLogWriter<Vec<u8>>,
    ts: u64,
    dev: &str,
    mw: u32,
    peak_mw: u32,
    uwh: u32,
) {
    let pwr = PowerMetrics {
        bus_mv: 5_000,
        current_ma: (mw / 5) as i32,
        power_mw: mw,
        energy_uwh: uwh,
        peak_power_mw: peak_mw,
        flags: 0,
    };
    let mut buf = [0u8; PowerMetrics::WIRE_LEN];
    let n = pwr.encode(&mut buf).unwrap();
    log.record(ts, dev, &buf[..n]).unwrap();
}

#[test]
fn fleet_log_filter_slice_and_summarize_ascii_markdown_json() {
    let mut writer = FleetLogWriter::new(Vec::new());

    // board-alpha: 1000..4500 ms with drop_count 2 -> 5 -> reboot -> 2 (= 7 total drops),
    // fault_total 3 -> reboot -> 1 (= 4 total faults), peak chip temp 54.5C, peak power 3450 mW.
    rec_stats(&mut writer, 1_000, "board-alpha", 420, 2);
    rec_sys(&mut writer, 1_500, "board-alpha", 485, 390);
    rec_power(&mut writer, 2_000, "board-alpha", 2_200, 2_500, 12_000);
    rec_stats(&mut writer, 2_500, "board-alpha", 545, 5);
    {
        let mut fl = FaultLog::<4>::new();
        fl.record(100, 1, FaultEvent::SEVERITY_WARN, 1, 0);
        fl.record(200, 1, FaultEvent::SEVERITY_WARN, 2, 0);
        fl.record(300, 1, FaultEvent::SEVERITY_ERROR, 3, 0);
        let mut buf = [0u8; 128];
        let n = fl.drain_into(&mut buf).unwrap();
        writer.record(3_000, "board-alpha", &buf[..n]).unwrap();
    }
    // Simulated reboot on board-alpha: drop_count resets to 2, fault_total resets to 1.
    rec_stats(&mut writer, 4_000, "board-alpha", 390, 2);
    rec_power(&mut writer, 4_200, "board-alpha", 3_100, 3_450, 18_500);
    {
        let mut fl = FaultLog::<4>::new();
        fl.record(50, 2, FaultEvent::SEVERITY_ERROR, 9, 0);
        let mut buf = [0u8; 128];
        let n = fl.drain_into(&mut buf).unwrap();
        writer.record(4_500, "board-alpha", &buf[..n]).unwrap();
    }

    // board-beta: 1200..3200 ms with StreamInfo + DeviceStats (no power, 1 drop).
    {
        let st = StreamInfo {
            width: 640,
            height: 480,
            fourcc: *b"RAW8",
            detected_count: 2,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 120,
        };
        let mut buf = [0u8; StreamInfo::WIRE_LEN];
        let n = st.encode(&mut buf).unwrap();
        writer.record(1_200, "board-beta", &buf[..n]).unwrap();
    }
    rec_stats(&mut writer, 3_200, "board-beta", 375, 1);

    let ndjson = writer.into_inner();
    let entries = read_fleet_log(Cursor::new(&ndjson)).unwrap();
    assert_eq!(entries.len(), 10);

    // filter_by_device preserves exact chronological subset.
    let alpha_entries = filter_by_device(&entries, "board-alpha");
    assert_eq!(alpha_entries.len(), 8);
    assert!(alpha_entries.iter().all(|e| e.device_id == "board-alpha"));
    assert_eq!(filter_by_device(&entries, "board-beta").len(), 2);
    assert!(filter_by_device(&entries, "missing").is_empty());

    // slice_time_range is inclusive [start_ms, end_ms].
    let mid_entries = slice_time_range(&entries, 1_500, 3_200);
    assert_eq!(mid_entries.len(), 5);
    assert_eq!(mid_entries.first().unwrap().now_ms, 1_500);
    assert_eq!(mid_entries.last().unwrap().now_ms, 3_200);

    // summarize_reader matches summarize(&entries) identically.
    let summary = summarize_reader(Cursor::new(&ndjson)).unwrap();
    assert_eq!(summary, summarize(&entries).unwrap());
    assert_eq!(summary.frame_count, 10);
    assert_eq!(summary.first_ms, Some(1_000));
    assert_eq!(summary.last_ms, Some(4_500));
    assert_eq!(summary.duration_ms, 3_500);
    assert_eq!(summary.total_drops, 8); // 7 on alpha + 1 on beta
    assert_eq!(summary.total_faults, 4);
    assert_eq!(summary.peak_chip_temp_c_x10, Some(545));
    assert_eq!(summary.peak_power_mw, Some(3_450));

    let alpha = &summary.devices["board-alpha"];
    assert_eq!(alpha.frame_count, 8);
    assert_eq!(alpha.first_ms, 1_000);
    assert_eq!(alpha.last_ms, 4_500);
    assert_eq!(alpha.duration_ms, 3_500);
    assert_eq!(alpha.tags_seen.get(&TAG_DEVICE_STATS), Some(&3));
    assert_eq!(alpha.tags_seen.get(&TAG_SYSTEM_METRICS), Some(&1));
    assert_eq!(alpha.tags_seen.get(&TAG_POWER_METRICS), Some(&2));
    assert_eq!(alpha.tags_seen.get(&TAG_FAULT_LOG), Some(&2));
    assert_eq!(alpha.peak_chip_temp_c_x10, Some(545));
    assert_eq!(alpha.peak_sensor_temp_c_x10, Some(390));
    assert_eq!(alpha.peak_power_mw, Some(3_450));
    assert_eq!(alpha.max_energy_uwh, Some(18_500));
    assert_eq!(alpha.total_drops, 7);
    assert_eq!(alpha.total_faults, 4);

    let beta = &summary.devices["board-beta"];
    assert_eq!(beta.frame_count, 2);
    assert_eq!(beta.duration_ms, 2_000);
    assert_eq!(beta.tags_seen.get(&TAG_STREAM_INFO), Some(&1));
    assert_eq!(beta.tags_seen.get(&TAG_DEVICE_STATS), Some(&1));
    assert_eq!(beta.peak_power_mw, None);
    assert_eq!(beta.total_drops, 1);

    // Filtered + sliced sub-summary works directly.
    let sub = summarize(&slice_time_range(&alpha_entries, 1_000, 2_500)).unwrap();
    assert_eq!(sub.frame_count, 4);
    assert_eq!(sub.duration_ms, 1_500);
    assert_eq!(sub.total_drops, 5);
    assert_eq!(sub.peak_power_mw, Some(2_500));

    // ASCII table output.
    let ascii = summary.format_table();
    assert!(ascii.contains("DEVICE"));
    assert!(ascii.contains("PEAK_T_C"));
    assert!(ascii.contains("PEAK_mW"));
    assert!(ascii.contains("board-alpha"));
    assert!(ascii.contains("54.5"));
    assert!(ascii.contains("3450"));
    assert!(ascii.contains("0x05,0x06,0x07,0x09"));

    // Markdown table output.
    let md = summary.format_markdown();
    assert!(md.starts_with(
        "| DEVICE | FRAMES | DUR_ms | TAGS | PEAK_T_C | PEAK_mW | DROPS | FAULTS |\n"
    ));
    assert!(md.contains("| board-alpha | 8 | 3500 | 0x05,0x06,0x07,0x09 | 54.5 | 3450 | 7 | 4 |"));
    assert!(md.contains("| board-beta | 2 | 2000 | 0x05,0x08 | 37.5 | - | 1 | 0 |"));

    // RFC 8259 JSON output.
    let json = summary.to_json();
    assert!(json.starts_with("{\"frame_count\":10,\"first_ms\":1000,\"last_ms\":4500,\"duration_ms\":3500,\"total_drops\":8,\"total_faults\":4,\"peak_chip_temp_c_x10\":545,\"peak_power_mw\":3450,\"devices\":["));
    assert!(json.contains("\"tags_seen\":{\"0x05\":3,\"0x06\":2,\"0x07\":1,\"0x09\":2}"));
    assert!(json.contains("\"max_energy_uwh\":18500"));
    assert!(json.contains("\"peak_power_mw\":null"));

    // Empty slice produces clean zeroed summary and valid JSON.
    let empty = summarize(&[]).unwrap();
    assert_eq!(empty.frame_count, 0);
    assert_eq!(empty.first_ms, None);
    assert_eq!(
        empty.to_json(),
        "{\"frame_count\":0,\"first_ms\":null,\"last_ms\":null,\"duration_ms\":0,\"total_drops\":0,\"total_faults\":0,\"peak_chip_temp_c_x10\":null,\"peak_power_mw\":null,\"devices\":[]}"
    );

    // Malformed payload surfaces line-numbered Wire error.
    let bad = vec![daedalus_cpu::param_host::FleetLogEntry {
        now_ms: 100,
        device_id: "bad-dev".to_string(),
        payload: vec![0xff, 0x00],
    }];
    assert!(matches!(
        summarize(&bad),
        Err(FleetLogError::Wire { line: 1, .. })
    ));
}
