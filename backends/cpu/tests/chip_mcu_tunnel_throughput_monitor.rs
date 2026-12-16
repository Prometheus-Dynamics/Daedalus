//! Integration tests for `#![no_std]` zero-alloc [`McuTunnelThroughputMonitor`]:
//! - Framed HTTP/WebSocket/serial tunnel traffic accounting (`frames_tx`, `frames_rx`,
//!   `crc_err_count`, `resync_count`, `bytes_tx`, `bytes_rx`, `tx_kbps`, `rx_kbps`,
//!   `active_streams`, `peak_active_streams`, `evicted_streams`, `crc_err_rate_permille`),
//! - Lockstep double-buffered [`LogLinearHist`] `service_us` (`AVG/P50/P90/P99/MAX` +
//!   `lifetime_max`, strictly omitting `min`),
//! - Non-latching [`TunnelVerdict`] (`Clean -> Contended -> Lossy -> Clean`) transitions,
//! - Zero-`core::fmt` `/v1/tunnel/health` JSON contract (`write_tunnel_throughput_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuTunnelThroughputMonitor, TunnelFrameSample, TunnelThroughputConfig, TunnelVerdict,
    bytes_to_kbps_u32, write_tunnel_throughput_health_json,
};

#[test]
fn tunnel_throughput_monitor_verdicts_kbps_streams_and_recovery() {
    assert_eq!(bytes_to_kbps_u32(125_000, 1_000), 1_000);
    assert_eq!(bytes_to_kbps_u32(0, 1_000), 0);
    assert_eq!(bytes_to_kbps_u32(10_000, 0), 0);

    let mut cfg = TunnelThroughputConfig::new();
    cfg.window_samples = 8;
    cfg.contended_crc_permille = 100; // >= 10%
    cfg.lossy_crc_permille = 250; // >= 25%
    cfg.contended_resync_count = 1;
    cfg.lossy_resync_count = 2;
    cfg.contended_evictions = 1;
    cfg.contended_service_p99_us = 3_000;
    cfg.lossy_service_p99_us = 10_000;

    let mut mon: McuTunnelThroughputMonitor<16> = McuTunnelThroughputMonitor::new(cfg);
    assert_eq!(mon.verdict(), TunnelVerdict::Clean);

    // 1. Clean window: 4 TX (2_000 B each = 8_000 B) + 4 RX (1_000 B each = 4_000 B) over 70 ms.
    for i in 0u32..8 {
        let tx = (i & 1) == 0;
        let out = mon.record_frame(TunnelFrameSample {
            tx,
            bytes: if tx { 2_000 } else { 1_000 },
            service_us: 400 + i * 50,
            crc_err: false,
            resync: false,
            active_streams: 3,
            evicted_streams: 0,
            now_ms: 1_000 + i * 10,
        });
        assert_eq!(out.verdict, TunnelVerdict::Clean);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, TunnelVerdict::Clean);
    assert_eq!(s1.frames_tx, 4);
    assert_eq!(s1.frames_rx, 4);
    assert_eq!(s1.bytes_tx, 8_000);
    assert_eq!(s1.bytes_rx, 4_000);
    // 8_000 * 8 / 70 = 914 kbps; 4_000 * 8 / 70 = 457 kbps
    assert_eq!(s1.tx_kbps, 914);
    assert_eq!(s1.rx_kbps, 457);
    assert_eq!(s1.active_streams, 3);
    assert_eq!(s1.peak_active_streams, 3);
    assert_eq!(s1.crc_err_rate_permille, 0);
    assert_eq!(s1.service_us.max, 750);

    // 2. Contended window: stream spike to 9 + 1 eviction + 4_500 us service latency -> Contended!
    for i in 0u32..8 {
        let _ = mon.record_frame(TunnelFrameSample {
            tx: (i & 1) == 0,
            bytes: 1_500,
            service_us: 4_500,
            crc_err: false,
            resync: false,
            active_streams: 9,
            evicted_streams: if i == 2 { 1 } else { 0 },
            now_ms: 1_080 + i * 10,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, TunnelVerdict::Contended);
    assert_eq!(s2.evicted_streams, 1);
    assert_eq!(s2.active_streams, 9);
    assert_eq!(s2.peak_active_streams, 9);
    assert_eq!(s2.service_us.lifetime_max, 4_500);

    // 3. Lossy window: 2 CRC errors (250 permille >= 250) + 2 resyncs -> Lossy!
    for i in 0u32..8 {
        let _ = mon.record_frame(TunnelFrameSample {
            tx: false,
            bytes: 1_000,
            service_us: 1_200,
            crc_err: i < 2,
            resync: i < 2,
            active_streams: 4,
            evicted_streams: 0,
            now_ms: 1_160 + i * 10,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, TunnelVerdict::Lossy);
    assert_eq!(s3.crc_err_count, 2);
    assert_eq!(s3.resync_count, 2);
    assert_eq!(s3.crc_err_rate_permille, 250);
    assert_eq!(s3.peak_active_streams, 9);

    // 4. Non-latching recovery back to Clean on a quiet window!
    for i in 0u32..8 {
        let _ = mon.record_frame(TunnelFrameSample {
            tx: (i & 1) == 0,
            bytes: 1_000,
            service_us: 500,
            crc_err: false,
            resync: false,
            active_streams: 2,
            evicted_streams: 0,
            now_ms: 1_240 + i * 10,
        });
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, TunnelVerdict::Clean);
    assert_eq!(s4.crc_err_count, 0);
    assert_eq!(s4.resync_count, 0);
    assert_eq!(s4.evicted_streams, 0);
    assert_eq!(s4.active_streams, 2);
    assert_eq!(s4.peak_active_streams, 9);
    assert_eq!(s4.lifetime.crc_err_count, 2);
    assert_eq!(s4.lifetime.evicted_streams, 1);
}

#[test]
fn tunnel_throughput_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_048];

    let (len, allocs) = counted(|| {
        let mut cfg = TunnelThroughputConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuTunnelThroughputMonitor<16> = McuTunnelThroughputMonitor::new(cfg);

        for i in 0u32..4 {
            let _ = mon.record_frame(TunnelFrameSample {
                tx: (i & 1) == 0,
                bytes: 2_000,
                service_us: 600 + i * 100,
                crc_err: false,
                resync: false,
                active_streams: 4,
                evicted_streams: 0,
                now_ms: 500 + i * 25,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, TunnelVerdict::Clean);
        assert_eq!(snap.service_us.samples, 4);
        assert_eq!(snap.service_us.max, 900);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_tunnel_throughput_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, TunnelVerdict::Clean);
        assert_eq!(cleared.lifetime.total_frames(), 0);
        assert_eq!(cleared.peak_active_streams, 0);
        assert_eq!(cleared.service_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"clean\""));
    assert!(json.contains("\"frames_tx\":2"));
    assert!(json.contains("\"frames_rx\":2"));
    assert!(json.contains("\"crc_err_count\":0"));
    assert!(json.contains("\"resync_count\":0"));
    assert!(json.contains("\"tx_kbps\":"));
    assert!(json.contains("\"rx_kbps\":"));
    assert!(json.contains("\"active_streams\":4"));
    assert!(json.contains("\"peak_active_streams\":4"));
    assert!(json.contains("\"evicted_streams\":0"));
    assert!(json.contains("\"crc_err_rate_permille\":0"));
    assert!(json.contains("\"service_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":900"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
