//! Integration tests for `#![no_std]` zero-alloc [`McuSerialTunnelMonitor`]: all 5 non-latching
//! [`SerialTunnelHealth`] states (`Idle | Nominal | Backpressured | Noisy | Stalled`), wrap-safe
//! `u32` RX silence timeout across `u32::MAX`, pure-32-bit `error_permille` &
//! `backpressure_permille`, multi-GB `u64` byte JSON formatting without `div64`, rolling
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `rtt_us` &
//! `tx_queue_util_permille`, `write_serial_tunnel_json`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuSerialTunnelMonitor, SerialTunnelConfig, SerialTunnelHealth, SerialTunnelKind,
    SerialTunnelSample, write_serial_tunnel_json,
};

fn clean_tick(queue_bytes: u32, rtt_us: Option<u32>) -> SerialTunnelSample {
    SerialTunnelSample {
        rx_frames: 20,
        tx_frames: 20,
        rx_bytes: 2_000,
        tx_bytes: 2_000,
        crc_errors: 0,
        sync_errors: 0,
        framing_errors: 0,
        tx_queue_depth_bytes: queue_bytes,
        backpressure_drops: 0,
        rtt_us,
        stalled_tick: false,
    }
}

#[test]
fn health_states_wrap_safe_stall_and_non_latching_recovery() {
    let mut cfg = SerialTunnelConfig::new(SerialTunnelKind::Uart);
    cfg.window_samples = 4;
    cfg.tx_queue_capacity_bytes = 4_000;
    cfg.stall_timeout_ms = 2_000;
    let mut mon: McuSerialTunnelMonitor = McuSerialTunnelMonitor::new(cfg);

    // 1. Fresh monitor -> Idle.
    assert_eq!(mon.health(), SerialTunnelHealth::Idle);

    // 2. Window 1: Nominal traffic (25% queue, 800 us RTT, 0 errors/drops).
    for i in 0..4u32 {
        let out = mon.record_tick(1_000 + i * 10, clean_tick(1_000, Some(800)));
        assert_eq!(out.tx_queue_util_permille, 250);
        assert_eq!(out.error_permille, 0);
        assert_eq!(out.backpressure_permille, 0);
        assert_eq!(out.health, SerialTunnelHealth::Nominal);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Nominal);

    // 3. Window 2: Backpressured via TX queue >= 800 permille (3_400 / 4_000 = 850) + drops.
    for _ in 0..4 {
        let mut s = clean_tick(3_400, Some(1_200));
        s.backpressure_drops = 2; // 2 / 22 = 90 permille >= 10
        let _ = mon.record_tick(1_200, s);
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Backpressured);
    assert_eq!(mon.window_counts().backpressure_permille(), 90);

    // 4. Window 3: Noisy via CRC/sync/framing errors (2 errors per 18 RX = 100 permille >= 20).
    for _ in 0..4 {
        let mut s = clean_tick(800, Some(1_000));
        s.rx_frames = 18;
        s.crc_errors = 1;
        s.sync_errors = 1;
        let _ = mon.record_tick(1_400, s);
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Noisy);
    assert_eq!(mon.window_counts().error_permille(), 100);

    // 5. Window 4: Stalled via high RTT (> 100 ms).
    for i in 0..4u32 {
        let rtt = if i == 2 { 140_000 } else { 1_000 };
        let _ = mon.record_tick(1_600 + i * 10, clean_tick(500, Some(rtt)));
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Stalled);
    assert_eq!(mon.rtt_stats().max, 140_000);

    // 6. Clean window recovers automatically back to Nominal while lifetime preserves peaks.
    let t_before_wrap = u32::MAX - 500;
    for i in 0..4u32 {
        let _ = mon.record_tick(t_before_wrap + i * 10, clean_tick(400, Some(600)));
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Nominal);
    assert_eq!(mon.rtt_stats().max, 600);
    assert_eq!(mon.rtt_stats().lifetime_max, 140_000);

    // 7. Wrap-safe RX silence timeout across u32::MAX (last RX near u32::MAX - 470; TX only at 2_000
    //    -> elapsed ~2_471 ms >= 2_000 ms -> Stalled!).
    let tx_only = SerialTunnelSample {
        tx_frames: 5,
        tx_bytes: 500,
        ..SerialTunnelSample::default()
    };
    let _ = mon.record_tick(2_000, tx_only);
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert!(mon.since_last_rx_ms(2_000) >= 2_000);
    assert_eq!(mon.health_at(2_000), SerialTunnelHealth::Stalled);

    // 8. Quiescent window returns cleanly to Idle.
    for i in 0..4u32 {
        let _ = mon.record_tick(3_000 + i * 10, SerialTunnelSample::default());
    }
    assert_eq!(mon.health(), SerialTunnelHealth::Idle);
}

#[test]
fn large_u64_bytes_zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = SerialTunnelConfig::new(SerialTunnelKind::UsbCdc);
        cfg.window_samples = 4;
        cfg.tx_queue_capacity_bytes = 8_000;
        let mut mon: McuSerialTunnelMonitor = McuSerialTunnelMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        let depths = [1_000u32, 2_000, 4_000, 7_200]; // 125, 250, 500, 900 permille
        for (i, &d) in depths.iter().enumerate() {
            let mut s = clean_tick(d, Some(500 + (i as u32) * 300));
            s.rx_bytes = 2_000_000_000;
            s.tx_bytes = 1_500_000_000;
            let _ = mon.record_tick(500 + (i as u32) * 20, s);
        }
        mon.record_rtt(1_800);

        let rtt = mon.rtt_stats();
        assert_eq!(rtt.samples, 4);
        assert_eq!(rtt.max, 1_400);
        assert!(rtt.p50 <= rtt.p90 && rtt.p90 <= rtt.p99 && rtt.p99 <= rtt.max);

        let q = mon.tx_queue_util_stats();
        assert_eq!(q.samples, 4);
        assert_eq!(q.max, 900);
        assert!(q.p50 <= q.p90 && q.p90 <= q.p99 && q.p99 <= q.max);

        let snap = mon.snapshot(560);
        assert_eq!(snap.lifetime.rx_bytes, 8_000_000_000);
        assert_eq!(snap.lifetime.tx_bytes, 6_000_000_000);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_serial_tunnel_json(&mon, 560, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_serial_tunnel_json(&mon, 560, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.health(), SerialTunnelHealth::Idle);
        assert_eq!(mon.lifetime_counts().ticks, 0);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuSerialTunnelMonitor must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"kind\":\"usb_cdc\",\"health\":\"idle\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"kind\":\"usb_cdc\",\"health\":\"backpressured\""));
    assert!(full_json.contains("\"rx_bytes\":8000000000,\"tx_bytes\":6000000000"));
    assert!(full_json.contains("\"rtt_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"tx_queue_util\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":900,\"lifetime_max\":900"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
