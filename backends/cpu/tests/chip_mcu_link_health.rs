//! Integration tests for `#![no_std]` zero-alloc [`McuLinkHealthTracker`]: priority-ordered
//! multi-transport selection, immediate failover on carrier loss, hysteresis anti-flap protection
//! on upgrades (`promote_streak_required`), degraded fallback, all-down `None`, and zero-`core::fmt`
//! JSON export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{LinkState, LinkTransportKind, McuLinkHealthTracker, write_links_json};

#[test]
fn link_health_priority_hysteresis_failover_anti_flap_and_is_zero_alloc() {
    let mut tracker = McuLinkHealthTracker::standard_transports();
    let mut json_buf = [0u8; 2560];

    let (json_len, allocs) = counted(|| {
        // Both Ethernet (0, prio 100) and USB-NCM (1, prio 80) start Up -> Ethernet selected.
        assert_eq!(
            tracker.record_link_sample(0, true, 800, 20, 0, 0),
            Some(LinkState::Up)
        );
        assert_eq!(
            tracker.record_link_sample(1, true, 1_500, 20, 0, 0),
            Some(LinkState::Up)
        );
        assert_eq!(tracker.select_primary_link(), Some(0));
        assert_eq!(tracker.route_switches(), 0);

        // Ethernet loses carrier -> immediate failover to USB-NCM (1).
        assert_eq!(
            tracker.record_link_sample(0, false, 0, 0, 0, 5),
            Some(LinkState::Down)
        );
        assert_eq!(tracker.select_primary_link(), Some(1));
        assert_eq!(tracker.route_switches(), 1);

        // Ethernet flaps Up for 3 ticks (< promote_streak_required=5) -> NO thrash!
        for _ in 0..3 {
            assert_eq!(
                tracker.record_link_sample(0, true, 900, 10, 0, 0),
                Some(LinkState::Up)
            );
            assert_eq!(tracker.select_primary_link(), Some(1));
        }
        assert_eq!(tracker.route_switches(), 1);

        // Ethernet flaps Down again, resetting its up_streak to 0.
        assert_eq!(
            tracker.record_link_sample(0, false, 0, 0, 0, 2),
            Some(LinkState::Down)
        );
        assert_eq!(tracker.select_primary_link(), Some(1));

        // Ethernet comes back Up: ticks 1..=4 still stay on USB-NCM; tick 5 promotes Ethernet!
        for i in 0..5 {
            assert_eq!(
                tracker.record_link_sample(0, true, 850 + i * 20, 25, 0, 0),
                Some(LinkState::Up)
            );
            let expected = if i < 4 { Some(1) } else { Some(0) };
            assert_eq!(tracker.select_primary_link(), expected);
        }
        assert_eq!(tracker.route_switches(), 2);

        write_links_json(&tracker, &mut json_buf).expect("json fits")
    });

    assert_eq!(
        allocs, 0,
        "steady-state link health tracking, failover, and JSON export must not allocate"
    );

    let eth = tracker.link_snapshot(0).expect("eth slot");
    assert_eq!(eth.kind, LinkTransportKind::Ethernet);
    assert_eq!(eth.state, LinkState::Up);
    assert_eq!(eth.link_flaps, 4);
    assert_eq!(eth.tx_drops, 7);
    assert_eq!(eth.up_streak, 5);
    assert_eq!(eth.rtt.samples, 9);
    assert!(eth.rtt.p50_us >= 800 && eth.rtt.max_us >= 930);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with(
        "{\"active_primary\":0,\"has_primary\":true,\"route_switches\":2,\"links\":["
    ));
    assert!(json.contains("\"kind\":\"ethernet\",\"state\":\"up\",\"priority\":100"));
    assert!(json.contains("\"kind\":\"usb_ncm\",\"state\":\"up\",\"priority\":80"));
    assert!(json.contains("\"kind\":\"wifi\",\"state\":\"down\",\"priority\":60"));
    assert!(json.contains("\"kind\":\"usb_uart\",\"state\":\"down\",\"priority\":40"));
    assert!(json.contains("\"link_flaps\":4"));
    assert!(
        !json.contains("min"),
        "links JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn link_health_degraded_fallback_all_down_disable_and_reset() {
    let mut tracker = McuLinkHealthTracker::standard_transports();

    // Out-of-range link index returns None / false cleanly.
    assert_eq!(tracker.record_link_sample(4, true, 1_000, 10, 0, 0), None);
    assert!(tracker.link_snapshot(4).is_none());
    assert!(!tracker.set_link_enabled(4, false));

    // Only Wi-Fi (2) has carrier, degraded by 10% CRC loss (100 pm >= 50 pm).
    assert_eq!(
        tracker.record_link_sample(2, true, 5_000, 90, 10, 0),
        Some(LinkState::Degraded)
    );
    let wifi = tracker.link_snapshot(2).expect("wifi");
    assert_eq!(wifi.loss_permille, 100);
    assert_eq!(wifi.last_loss_permille, 100);
    assert_eq!(tracker.select_primary_link(), Some(2));

    // High RTT (> 50_000 us) also keeps Wi-Fi Degraded even with 0 loss.
    assert_eq!(
        tracker.record_link_sample(2, true, 80_000, 100, 0, 0),
        Some(LinkState::Degraded)
    );
    assert_eq!(tracker.select_primary_link(), Some(2));

    // USB-UART (3) comes Up cleanly -> immediately upgrades from Degraded Wi-Fi to Up USB-UART.
    assert_eq!(
        tracker.record_link_sample(3, true, 2_000, 50, 0, 0),
        Some(LinkState::Up)
    );
    assert_eq!(tracker.select_primary_link(), Some(3));

    // Administratively disabling USB-UART forces it Down and falls back to Degraded Wi-Fi.
    assert!(tracker.set_link_enabled(3, false));
    assert_eq!(
        tracker.link_snapshot(3).expect("uart").state,
        LinkState::Down
    );
    assert_eq!(tracker.select_primary_link(), Some(2));

    // Disabling Wi-Fi leaves all links Down -> select_primary_link returns None.
    assert!(tracker.set_link_enabled(2, false));
    assert_eq!(tracker.select_primary_link(), None);

    let mut buf = [0u8; 2560];
    let len = tracker.write_links_json(&mut buf).expect("json fits");
    let json = core::str::from_utf8(&buf[..len]).expect("utf-8");
    assert!(json.starts_with("{\"active_primary\":null,\"has_primary\":false,"));
    assert!(!json.contains("min"));

    // Tiny buffer returns Err(WebFrameError).
    let mut tiny = [0u8; 32];
    assert_eq!(tracker.write_links_json(&mut tiny), Err(WebFrameError));

    // Reset clears stats and active route cleanly.
    tracker.reset();
    assert_eq!(tracker.active_primary(), None);
    assert_eq!(tracker.route_switches(), 0);
    assert_eq!(tracker.link_snapshot(2).expect("wifi").crc_errors, 0);
}
