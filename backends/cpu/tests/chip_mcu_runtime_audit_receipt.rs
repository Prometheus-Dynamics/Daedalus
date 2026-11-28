//! Integration tests for `#![no_std]` zero-alloc borrowed 4-monitor composer
//! [`McuRuntimeAuditReceipt`]:
//! - Partial subsets (`active_monitor_mask` bitmask `0x00`, `0x0A`, `0x0F`),
//! - All-4 clean (`overall == Clean`, `active_monitor_mask == 0x0F`, `runtime_score_permille ==
//!   1000`, `worst_monitor_str() == "none"`),
//! - Degraded & Faulted escalations across `stream_encoder`, `sensor_clock`, `discovery_schedule`,
//!   and `tunnel_throughput`, aggregating `worst_p99_us`, `total_crc_errors`, and
//!   `total_frame_gaps`,
//! - Zero-`core::fmt` `/v1/runtime/audit` JSON contract (`write_runtime_audit_receipt_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DiscoveryScheduleConfig, DiscoverySliceSample, McuDiscoveryScheduleMonitor,
    McuRuntimeAuditReceipt, McuSensorClockMonitor, McuStreamEncoderMonitor,
    McuTunnelThroughputMonitor, RuntimeAuditConfig, RuntimeAuditInputs, RuntimeAuditMonitor,
    RuntimeAuditVerdict, SensorClockConfig, StreamEncodeSample, StreamEncoderConfig,
    TunnelFrameSample, TunnelThroughputConfig, write_runtime_audit_receipt_json,
};

#[test]
fn runtime_audit_receipt_composes_all_four_monitors_and_partial_subsets() {
    let composer = McuRuntimeAuditReceipt::default();

    // 1. Empty inputs -> Clean, mask 0x00, score 1000, worst_monitor "none".
    let empty = composer.compose(&RuntimeAuditInputs::<4, 4>::default());
    assert_eq!(empty.overall, RuntimeAuditVerdict::Clean);
    assert_eq!(empty.active_monitor_mask, 0x00);
    assert_eq!(empty.clean_count, 0);
    assert_eq!(empty.runtime_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");
    assert_eq!(empty.worst_p99_us, 0);
    assert_eq!(empty.total_crc_errors, 0);
    assert_eq!(empty.total_frame_gaps, 0);

    // Build all 4 live monitors cleanly in nominal state.
    let mut ecfg = StreamEncoderConfig::new();
    ecfg.window_samples = 4;
    let mut enc: McuStreamEncoderMonitor<4, 16> = McuStreamEncoderMonitor::new(ecfg);
    enc.register_stream(0, b"mjpeg").unwrap();

    let mut ccfg = SensorClockConfig::new(20_000);
    ccfg.window_samples = 4;
    let mut clk: McuSensorClockMonitor = McuSensorClockMonitor::new(ccfg);

    let mut dcfg = DiscoveryScheduleConfig::new();
    dcfg.window_samples = 4;
    let mut disc: McuDiscoveryScheduleMonitor<4, 16> = McuDiscoveryScheduleMonitor::new(dcfg);
    disc.register_tier(0, b"coarse").unwrap();
    disc.register_tier(1, b"fine").unwrap();

    let mut tcfg = TunnelThroughputConfig::new();
    tcfg.window_samples = 4;
    let mut tun: McuTunnelThroughputMonitor = McuTunnelThroughputMonitor::new(tcfg);

    for i in 0u32..4 {
        let _ = enc
            .record_encode(StreamEncodeSample {
                stream_idx: 0,
                raw_bytes: 50_000,
                bytes_out: 5_000,
                encode_us: 2_000,
                quality_pct: 80,
                skipped: false,
                now_ms: 1_000 + i * 20,
            })
            .unwrap();
        let _ = clk.record_period_us(20_010);
        let _ = disc
            .record_slice(DiscoverySliceSample {
                tier_idx: (i & 1) as usize,
                slice_us: 1_200,
                novel_hits: 2,
                clutter_rejects: 2,
                barriers: 1,
            })
            .unwrap();
        let _ = tun.record_frame(TunnelFrameSample {
            tx: (i & 1) == 0,
            bytes: 1_500,
            service_us: 600,
            crc_err: false,
            resync: false,
            active_streams: 2,
            evicted_streams: 0,
            now_ms: 1_000 + i * 20,
        });
    }

    let es = enc.snapshot();
    let cs = clk.snapshot();
    let ds = disc.snapshot();
    let ts = tun.snapshot();

    // 2. Partial subset (sensor_clock + tunnel_throughput -> mask 0x0A).
    let partial = composer.compose(&RuntimeAuditInputs::<4, 4> {
        stream_encoder: None,
        sensor_clock: Some(&cs),
        discovery_schedule: None,
        tunnel_throughput: Some(&ts),
    });
    assert_eq!(partial.active_monitor_mask, 0x0A);
    assert_eq!(partial.clean_count, 2);
    assert_eq!(partial.overall, RuntimeAuditVerdict::Clean);

    // 3. All 4 clean -> mask 0x0F, score 1000, clean_count 4.
    let all_clean = composer.compose(&RuntimeAuditInputs {
        stream_encoder: Some(&es),
        sensor_clock: Some(&cs),
        discovery_schedule: Some(&ds),
        tunnel_throughput: Some(&ts),
    });
    assert_eq!(all_clean.active_monitor_mask, 0x0F);
    assert_eq!(all_clean.overall, RuntimeAuditVerdict::Clean);
    assert_eq!(all_clean.clean_count, 4);
    assert_eq!(all_clean.degraded_count, 0);
    assert_eq!(all_clean.faulted_count, 0);
    assert_eq!(all_clean.runtime_score_permille, 1_000);
    assert_eq!(all_clean.worst_monitor_str(), "none");
    assert!(all_clean.worst_p99_us >= 1_900);

    // 4. Escalate: encoder -> Backpressure (Degraded), clock -> Unstable (Faulted, 2 gaps),
    // tunnel -> Lossy (Faulted, 2 CRC errors).
    for i in 0u32..4 {
        let _ = enc
            .record_encode(StreamEncodeSample {
                stream_idx: 0,
                raw_bytes: 50_000,
                bytes_out: 6_000,
                encode_us: 9_000, // >= 8_000 -> Backpressure (Degraded)
                quality_pct: 60,
                skipped: false,
                now_ms: 1_200 + i * 20,
            })
            .unwrap();
        let _ = clk.record_period_us(if i < 2 { 40_000 } else { 20_000 }); // 2 gaps -> Unstable (Faulted)
        let _ = tun.record_frame(TunnelFrameSample {
            tx: false,
            bytes: 1_000,
            service_us: 1_000,
            crc_err: i < 2, // 500 permille -> Lossy (Faulted)
            resync: false,
            active_streams: 3,
            evicted_streams: 0,
            now_ms: 1_200 + i * 20,
        });
    }
    let es2 = enc.snapshot();
    let cs2 = clk.snapshot();
    let ts2 = tun.snapshot();
    let faulted = composer.compose(&RuntimeAuditInputs {
        stream_encoder: Some(&es2),
        sensor_clock: Some(&cs2),
        discovery_schedule: Some(&ds),
        tunnel_throughput: Some(&ts2),
    });
    assert_eq!(faulted.overall, RuntimeAuditVerdict::Faulted);
    assert_eq!(faulted.active_monitor_mask, 0x0F);
    assert_eq!(faulted.clean_count, 1);
    assert_eq!(faulted.degraded_count, 1);
    assert_eq!(faulted.faulted_count, 2);
    // 1000 - 150 - 2*400 = 50
    assert_eq!(faulted.runtime_score_permille, 50);
    assert_eq!(faulted.worst_monitor_str(), "clock");
    assert_eq!(
        faulted.monitor(RuntimeAuditMonitor::StreamEncoder).verdict,
        RuntimeAuditVerdict::Degraded
    );
    assert_eq!(
        faulted.monitor(RuntimeAuditMonitor::SensorClock).verdict,
        RuntimeAuditVerdict::Faulted
    );
    assert_eq!(
        faulted
            .monitor(RuntimeAuditMonitor::TunnelThroughput)
            .verdict,
        RuntimeAuditVerdict::Faulted
    );
    assert!(faulted.worst_p99_us >= 19_000);
    assert_eq!(faulted.total_crc_errors, 2);
    assert_eq!(faulted.total_frame_gaps, 2);
}

#[test]
fn runtime_audit_receipt_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut dcfg = DiscoveryScheduleConfig::new();
        dcfg.window_samples = 2;
        let mut disc: McuDiscoveryScheduleMonitor<4, 16> = McuDiscoveryScheduleMonitor::new(dcfg);
        disc.register_tier(0, b"coarse").unwrap();
        disc.register_tier(1, b"fine").unwrap();
        let _ = disc
            .record_slice(DiscoverySliceSample {
                tier_idx: 0,
                slice_us: 1_000,
                novel_hits: 1,
                clutter_rejects: 1,
                barriers: 1,
            })
            .unwrap();
        let _ = disc
            .record_slice(DiscoverySliceSample {
                tier_idx: 1,
                slice_us: 3_500, // 3.5x skew -> Skewed (Degraded)
                novel_hits: 1,
                clutter_rejects: 1,
                barriers: 1,
            })
            .unwrap();
        let ds = disc.snapshot();
        let composer = McuRuntimeAuditReceipt::new(RuntimeAuditConfig::new());
        let inputs = RuntimeAuditInputs::<4, 4> {
            stream_encoder: None,
            sensor_clock: None,
            discovery_schedule: Some(&ds),
            tunnel_throughput: None,
        };
        let receipt = composer.compose(&inputs);
        assert_eq!(receipt.overall, RuntimeAuditVerdict::Degraded);
        assert_eq!(receipt.worst_monitor_str(), "discover");

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_runtime_audit_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        composer.write_json(&inputs, &mut buf).unwrap()
    });

    assert_eq!(allocs, 0, "steady-state compose + JSON must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"degraded\""));
    assert!(json.contains("\"worst_monitor\":\"discover\""));
    assert!(json.contains("\"active_monitor_mask\":4"));
    assert!(json.contains("\"degraded_count\":1"));
    assert!(json.contains("\"runtime_score_permille\":850"));
    assert!(json.contains("\"worst_p99_us\":"));
    assert!(json.contains("\"total_crc_errors\":0"));
    assert!(json.contains("\"total_frame_gaps\":0"));
    assert!(json.contains("\"monitors\":{\"encoder\":{\"present\":false"));
    assert!(json.contains(",\"clock\":{\"present\":false"));
    assert!(json.contains(",\"discover\":{\"present\":true"));
    assert!(json.contains(",\"tunnel\":{\"present\":false"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
