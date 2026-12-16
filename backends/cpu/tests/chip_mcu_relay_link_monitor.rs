//! Integration tests for `#![no_std]` zero-alloc [`McuRelayLinkMonitor`]:
//! - Multi-sink tracking (`frames_sent`, `frames_acked`, `crc_err_count`, `drop_count`,
//!   `bytes_sent`, `last_seen_ms`, `stale`), tag sanitization, and bounds checking,
//! - Aggregate `total_frames`, `total_crc_errors`, pure-32-bit `crc_err_rate_permille`,
//!   `drop_rate_permille`, and `tx_throughput_kbps`,
//! - Rolling encode/tx latency `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//!   `min`),
//! - Non-latching [`RelayVerdict`] (`Healthy -> Lossy -> Stalled -> Healthy`) across CRC/drop
//!   bursts, latency spikes, partial sink stall, and full sink stall + recovery,
//! - Zero-`core::fmt` `/v1/relay/health` JSON contract (`write_relay_link_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuRelayLinkMonitor, RelayLinkConfig, RelayLinkError, RelaySinkTxSample, RelayVerdict,
    throughput_kbps_u32, write_relay_link_health_json,
};

#[test]
fn relay_link_monitor_multi_sink_verdicts_staleness_and_recovery() {
    let mut cfg = RelayLinkConfig::new();
    cfg.window_samples = 8;
    cfg.stale_timeout_ms = 500;
    cfg.lossy_crc_permille = 100; // >= 10%
    cfg.stalled_crc_permille = 300; // >= 30%
    cfg.lossy_drop_permille = 100;
    cfg.stalled_drop_permille = 300;
    cfg.lossy_latency_p99_us = 4_000;
    cfg.stalled_latency_p99_us = 15_000;

    let mut mon: McuRelayLinkMonitor<4, 16> = McuRelayLinkMonitor::new(cfg);
    mon.register_sink(0, b"USB-0").unwrap();
    mon.register_sink(1, b"UART.1").unwrap();
    assert_eq!(
        mon.register_sink(4, b"bad"),
        Err(RelayLinkError::InvalidSinkIndex)
    );
    assert_eq!(mon.verdict(), RelayVerdict::Healthy);

    // Pure-32-bit kbps helper check: 125_000 B in 1_000 ms = 1_000 kbps.
    assert_eq!(throughput_kbps_u32(125_000, 1_000), 1_000);
    assert_eq!(throughput_kbps_u32(0, 1_000), 0);
    assert_eq!(throughput_kbps_u32(10_000, 0), 0);

    // 1. Healthy window across 2 sinks: 8 frames over 70 ms (10 ms spacing, 1_250 B each = 10_000 B).
    for i in 0u32..8 {
        let sink_idx = (i & 1) as usize;
        let v = mon
            .record_tx(RelaySinkTxSample {
                sink_idx,
                bytes_sent: 1_250,
                tx_latency_us: 1_000 + i * 100,
                acked: true,
                crc_err: false,
                dropped: false,
                now_ms: 1_000 + i * 10,
            })
            .unwrap();
        assert_eq!(v, RelayVerdict::Healthy);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, RelayVerdict::Healthy);
    assert_eq!(s1.enabled_sinks, 2);
    assert_eq!(s1.stale_sinks, 0);
    assert_eq!(s1.total_frames, 8);
    assert_eq!(s1.total_acked, 8);
    assert_eq!(s1.total_crc_errors, 0);
    assert_eq!(s1.total_bytes_sent, 10_000);
    // 10_000 B * 8 / 70 ms = 1_142 kbps
    assert_eq!(s1.tx_throughput_kbps, 1_142);
    assert_eq!(s1.sinks[0].tag_str(), "usb-0");
    assert_eq!(s1.sinks[1].tag_str(), "uart_1");
    assert_eq!(s1.sinks[0].frames_sent, 4);
    assert_eq!(s1.sinks[1].frames_sent, 4);
    assert_eq!(s1.latency_us.max, 1_700);
    assert_eq!(s1.latency_us.lifetime_max, 1_700);

    // 2. Partial sink stall: sink 0 keeps sending past t = 1_600 ms while sink 1 last seen at 1_070 ms -> Lossy!
    let mut t = 1_580u32;
    for _ in 0..8 {
        let _ = mon
            .record_tx(RelaySinkTxSample {
                sink_idx: 0,
                bytes_sent: 1_000,
                tx_latency_us: 1_200,
                acked: true,
                crc_err: false,
                dropped: false,
                now_ms: t,
            })
            .unwrap();
        t += 10;
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, RelayVerdict::Lossy);
    assert_eq!(s2.stale_sinks, 1);
    assert!(!s2.sinks[0].stale);
    assert!(s2.sinks[1].stale);

    // 3. Full sink stall via poll(now_ms) after stale_timeout_ms passes for BOTH sinks -> Stalled!
    let v_stalled = mon.poll(2_500);
    assert_eq!(v_stalled, RelayVerdict::Stalled);
    let s3 = mon.snapshot();
    assert_eq!(s3.stale_sinks, 2);
    assert!(s3.sinks[0].stale && s3.sinks[1].stale);

    // 4. Heavy CRC error burst (4/8 frames = 500 permille >= 300) even with fresh timestamps -> Stalled!
    for i in 0u32..8 {
        let _ = mon
            .record_tx(RelaySinkTxSample {
                sink_idx: (i & 1) as usize,
                bytes_sent: 1_000,
                tx_latency_us: 2_000,
                acked: i < 4,
                crc_err: i >= 4,
                dropped: i >= 6,
                now_ms: 2_600 + i * 10,
            })
            .unwrap();
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.stale_sinks, 0);
    assert_eq!(s4.verdict, RelayVerdict::Stalled);
    assert_eq!(s4.total_crc_errors, 4);
    assert_eq!(s4.crc_err_rate_permille, 500);
    assert_eq!(s4.drop_rate_permille, 250);

    // 5. Non-latching recovery back to Healthy on a clean window across both sinks!
    for i in 0u32..8 {
        let _ = mon
            .record_tx(RelaySinkTxSample {
                sink_idx: (i & 1) as usize,
                bytes_sent: 2_000,
                tx_latency_us: 900,
                acked: true,
                crc_err: false,
                dropped: false,
                now_ms: 2_700 + i * 10,
            })
            .unwrap();
    }
    let s5 = mon.snapshot();
    assert_eq!(s5.verdict, RelayVerdict::Healthy);
    assert_eq!(s5.stale_sinks, 0);
    assert_eq!(s5.total_crc_errors, 0);
    assert_eq!(s5.latency_us.lifetime_max, 2_000);
}

#[test]
fn relay_link_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 2_560];

    let (len, allocs) = counted(|| {
        let mut cfg = RelayLinkConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuRelayLinkMonitor<4, 16> = McuRelayLinkMonitor::new(cfg);
        mon.register_sink(0, b"link_a").unwrap();
        mon.register_sink(1, b"link_b").unwrap();

        for i in 0u32..4 {
            let _ = mon
                .record_tx(RelaySinkTxSample {
                    sink_idx: (i & 1) as usize,
                    bytes_sent: 2_500,
                    tx_latency_us: 1_000 + i * 250,
                    acked: true,
                    crc_err: false,
                    dropped: false,
                    now_ms: 500 + i * 25,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, RelayVerdict::Healthy);
        assert_eq!(snap.latency_us.samples, 4);
        assert_eq!(snap.latency_us.max, 1_750);

        let mut tiny = [0u8; 48];
        assert_eq!(
            write_relay_link_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, RelayVerdict::Healthy);
        assert_eq!(cleared.total_frames, 0);
        assert_eq!(cleared.lifetime.frames_sent, 0);
        assert_eq!(cleared.enabled_sinks, 2);
        assert_eq!(cleared.latency_us.lifetime_max, 0);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"healthy\""));
    assert!(json.contains("\"enabled_sinks\":2"));
    assert!(json.contains("\"stale_sinks\":0"));
    assert!(json.contains("\"total_frames\":4"));
    assert!(json.contains("\"total_crc_errors\":0"));
    assert!(json.contains("\"crc_err_rate_permille\":0"));
    assert!(json.contains("\"tx_throughput_kbps\":"));
    assert!(json.contains("\"latency_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":1750"));
    assert!(json.contains("\"tag\":\"link_a\""));
    assert!(json.contains("\"tag\":\"link_b\""));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
