//! Integration tests for `#![no_std]` zero-alloc [`McuNetworkHealthMonitor`]: all 6
//! [`NetLinkHealth`] classifications (`Down | AcquiringIp | Nominal | Degraded | Flapping |
//! Faulted`), wrap-safe `u32` link uptime across wraparound, multi-GB `u64` traffic formatting
//! without `div64`, rolling `AVG / P50 / P90 / P99 / MAX` for `poll_us` & `rtt_us` (strictly
//! omitting `min`), TCP socket peak tracking, `write_net_health_json`, and `CountingAlloc`
//! zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    LinkTransportKind, McuNetworkHealthMonitor, NetAddrMode, NetHealthConfig, NetLinkHealth,
    NetPollSample, write_net_health_json,
};

fn clean_sample(poll_us: u32, rtt_us: Option<u32>, sockets: u16) -> NetPollSample {
    NetPollSample {
        link_up: true,
        poll_us,
        rtt_us,
        rx_frames: 50,
        tx_frames: 50,
        rx_bytes: 60_000,
        tx_bytes: 40_000,
        rx_errors: 0,
        tx_errors: 0,
        rx_drops: 0,
        tx_drops: 0,
        active_tcp_sockets: sockets,
    }
}

#[test]
fn lifecycle_all_health_states_and_clean_recovery() {
    let cfg = NetHealthConfig {
        transport: LinkTransportKind::Ethernet,
        window_samples: 4,
        flap_threshold: 3,
        fault_flap_threshold: 6,
        degraded_drop_permille: 20,
        fault_drop_permille: 250,
        degraded_poll_max_us: 10_000,
        fault_poll_max_us: 100_000,
        degraded_rtt_max_us: 50_000,
        tcp_socket_capacity: 8,
        ..NetHealthConfig::new(LinkTransportKind::Ethernet)
    };
    let mut mon: McuNetworkHealthMonitor = McuNetworkHealthMonitor::new(cfg);

    // 1. Fresh monitor: Down.
    assert_eq!(mon.health(), NetLinkHealth::Down);

    // 2. Carrier comes up without IPv4 -> AcquiringIp (initial bring-up is NOT a flap).
    let (changed, flapped) = mon.set_link_up(1_000, true);
    assert!(changed);
    assert!(!flapped);
    assert_eq!(mon.window_flap_count(), 0);
    assert_eq!(mon.health(), NetLinkHealth::AcquiringIp);

    // 0.0.0.0 still counts as unconfigured even with Static mode.
    mon.set_ipv4(NetAddrMode::Static, [0, 0, 0, 0]);
    assert!(!mon.has_ipv4());
    assert_eq!(mon.health(), NetLinkHealth::AcquiringIp);

    // 3. Assign DHCP IPv4 and record 4 clean polls -> Nominal.
    mon.set_ipv4(NetAddrMode::Dhcp, [192, 168, 10, 42]);
    assert!(mon.has_ipv4());
    for i in 0..4u32 {
        let out = mon.record_poll(1_100 + i * 10, clean_sample(1_200 + i * 100, Some(800), 3));
        assert_eq!(out.health, NetLinkHealth::Nominal);
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.snapshot(1_200).windows_completed, 1);

    // 4. Degraded via drop permille (5 drops out of 100 total = 50 permille >= 20).
    for i in 0..4u32 {
        let mut s = clean_sample(1_500, Some(900), 4);
        if i == 0 {
            s.rx_frames = 95;
            s.tx_frames = 0;
            s.rx_drops = 5;
        }
        let _ = mon.record_poll(1_300 + i * 10, s);
    }
    assert_eq!(mon.health(), NetLinkHealth::Nominal); // 5 / 400 = 12 permille < 20

    // Now push 10% drop window -> Degraded.
    for i in 0..4u32 {
        let mut s = clean_sample(1_500, Some(900), 5);
        s.rx_frames = 45;
        s.tx_frames = 45;
        s.rx_drops = 10;
        let _ = mon.record_poll(1_400 + i * 10, s);
    }
    assert_eq!(mon.window_drop_permille(), 100);
    assert_eq!(mon.health(), NetLinkHealth::Degraded);

    // 5. Faulted via extreme poll_max_us (> 100 ms).
    for i in 0..4u32 {
        let poll_us = if i == 2 { 150_000 } else { 1_200 };
        let _ = mon.record_poll(1_500 + i * 10, clean_sample(poll_us, Some(800), 2));
    }
    assert_eq!(mon.poll_stats().max_us, 150_000);
    assert_eq!(mon.health(), NetLinkHealth::Faulted);

    // 6. Clean window recovers automatically back to Nominal (never permanently latched).
    for i in 0..4u32 {
        let _ = mon.record_poll(1_600 + i * 10, clean_sample(1_100, Some(700), 2));
    }
    assert_eq!(mon.health(), NetLinkHealth::Nominal);
    assert_eq!(mon.poll_stats().lifetime_max_us, 150_000);

    // 7. Flapping (3 flaps in one window) -> Flapping; then 6 flaps -> Faulted.
    let _ = mon.record_poll(
        1_700,
        NetPollSample {
            link_up: false,
            ..clean_sample(500, None, 0)
        },
    );
    let _ = mon.record_poll(1_710, clean_sample(500, None, 1));
    let _ = mon.record_poll(
        1_720,
        NetPollSample {
            link_up: false,
            ..clean_sample(500, None, 0)
        },
    );
    let out = mon.record_poll(1_730, clean_sample(500, None, 1));
    assert!(out.window_closed);
    assert_eq!(mon.window_flap_count(), 4);
    assert_eq!(mon.health(), NetLinkHealth::Flapping);

    // Explicit driver fault overrides everything and clears cleanly.
    mon.set_driver_fault(true);
    assert_eq!(mon.health(), NetLinkHealth::Faulted);
    mon.set_driver_fault(false);
    assert_eq!(mon.health(), NetLinkHealth::Flapping);

    // One clean window with zero flaps returns to Nominal.
    for i in 0..4u32 {
        let _ = mon.record_poll(1_800 + i * 10, clean_sample(900, Some(600), 2));
    }
    assert_eq!(mon.window_flap_count(), 0);
    assert_eq!(mon.health(), NetLinkHealth::Nominal);
}

#[test]
fn wrap_safe_uptime_and_large_u64_traffic_json() {
    let mut cfg = NetHealthConfig::new(LinkTransportKind::UsbNcm);
    cfg.window_samples = 4;
    let mut mon: McuNetworkHealthMonitor = McuNetworkHealthMonitor::new(cfg);

    // Bring up near u32::MAX to verify wrapping_sub uptime math.
    let t_start = u32::MAX - 500;
    let _ = mon.set_link_up(t_start, true);
    mon.set_ipv4(NetAddrMode::LinkLocal, [169, 254, 1, 2]);

    let t_after_wrap = 1_500u32; // elapsed = 501 + 1_500 = 2_001 ms
    assert_eq!(mon.link_uptime_ms(t_after_wrap), 2_001);
    assert_eq!(mon.total_uptime_ms(t_after_wrap), 2_001);

    // Drop link at t_after_wrap -> commits 2_001 ms to last_uptime_ms & total_uptime_ms.
    let (changed, flapped) = mon.set_link_up(t_after_wrap, false);
    assert!(changed && flapped);
    assert_eq!(mon.link_uptime_ms(2_000), 0);
    assert_eq!(mon.snapshot(2_000).last_uptime_ms, 2_001);
    assert_eq!(mon.total_uptime_ms(2_000), 2_001);

    // Bring back up at 2_500 and pump > 5 GB of RX/TX bytes (> u32::MAX) across polls.
    let mut s = clean_sample(1_200, Some(450), 6);
    s.rx_bytes = 2_000_000_000;
    s.tx_bytes = 1_500_000_000;
    for i in 0..3u32 {
        let _ = mon.record_poll(2_500 + i * 100, s);
    }
    assert!(mon.flush_window());
    assert!(!mon.flush_window());

    let snap = mon.snapshot(3_500);
    assert_eq!(snap.link_uptime_ms, 1_000);
    assert_eq!(snap.total_uptime_ms, 3_001);
    assert_eq!(snap.traffic.rx_bytes, 6_000_000_000);
    assert_eq!(snap.traffic.tx_bytes, 4_500_000_000);
    assert_eq!(snap.window_peak_tcp_sockets, 6);
    assert_eq!(snap.lifetime_peak_tcp_sockets, 6);

    let mut buf = [0u8; 2048];
    let n = write_net_health_json(&mon, 3_500, &mut buf).unwrap();
    let json = core::str::from_utf8(&buf[..n]).unwrap();
    assert!(json.contains("\"transport\":\"usb_ncm\""));
    assert!(json.contains("\"addr_mode\":\"link_local\",\"ipv4\":\"169.254.1.2\""));
    assert!(json.contains("\"rx_bytes\":6000000000,\"tx_bytes\":4500000000"));
    assert!(
        json.contains("\"link_uptime_ms\":1000,\"last_uptime_ms\":2001,\"total_uptime_ms\":3001")
    );
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 2048];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = NetHealthConfig::new(LinkTransportKind::Ethernet);
        cfg.window_samples = 4;
        let mut mon: McuNetworkHealthMonitor = McuNetworkHealthMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();

        mon.set_ipv4(NetAddrMode::Static, [10, 12, 34, 56]);
        let _ = mon.record_poll(100, clean_sample(1_000, Some(600), 2));
        let _ = mon.record_poll(110, clean_sample(2_000, Some(1_200), 5));
        let _ = mon.record_poll(120, clean_sample(3_000, Some(900), 4));
        let _ = mon.record_poll(130, clean_sample(4_000, Some(1_800), 3));
        mon.record_rtt(2_100);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_net_health_json(&mon, 130, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_net_health_json(&mon, 130, &mut full_buf).unwrap();

        mon.clear_ipv4();
        assert_eq!(mon.health(), NetLinkHealth::AcquiringIp);
        mon.reset();
        assert_eq!(mon.health(), NetLinkHealth::Down);
        assert_eq!(mon.snapshot(0).polls, 0);
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuNetworkHealthMonitor must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"down\",\"link_up\":false"));
    assert!(empty_json.contains("\"addr_mode\":\"unconfigured\",\"ipv4\":\"0.0.0.0\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(
        full_json.contains("\"transport\":\"ethernet\",\"health\":\"nominal\",\"link_up\":true")
    );
    assert!(full_json.contains("\"addr_mode\":\"static\",\"ipv4\":\"10.12.34.56\""));
    assert!(full_json.contains(
        "\"active_sockets\":3,\"window_peak_sockets\":5,\"lifetime_peak_sockets\":5,\"capacity\":8"
    ));
    assert!(full_json.contains("\"poll_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"rtt_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"max_us\":4000,\"lifetime_max_us\":4000"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
