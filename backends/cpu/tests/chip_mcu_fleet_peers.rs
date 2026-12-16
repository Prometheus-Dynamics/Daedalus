//! Integration tests for `#![no_std]` zero-alloc [`McuFleetPeerTable`]: peer upsert/update/full,
//! wrap-safe `u32` `prune_stale`, deterministic `active_coordinator`, `degraded_peer_mask`,
//! fleet-wide `AVG / P50 / P90 / P99 / MAX` `rtt_us` & signed `temp_c_x10` (strictly omitting
//! `min`), dotted IPv4 + sanitized ASCII tags in `write_fleet_peers_json`, and `CountingAlloc`
//! zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    FleetPeerRole, LinkTransportKind, McuFleetPeerTable, PeerUpdate, PeerUpsertOutcome,
    write_fleet_peers_json,
};

fn make_peer(
    peer_id: u32,
    name: &str,
    ipv4: [u8; 4],
    role: FleetPeerRole,
    temp_c_x10: i16,
    rtt_us: u32,
) -> PeerUpdate {
    PeerUpdate {
        peer_id,
        name_tag: PeerUpdate::name_tag_from_str(name),
        ipv4,
        transport: LinkTransportKind::Ethernet,
        role,
        alert_bitmask: 0,
        highest_severity: 0,
        temp_c_x10,
        fps_x10: 300,
        rtt_us,
    }
}

#[test]
fn fleet_peers_upsert_coordinator_wrap_prune_stats_json_and_zero_alloc() {
    let mut table = McuFleetPeerTable::<4>::new();
    let mut json_buf = [0u8; 2048];
    let mut empty_buf = [0u8; 512];

    let ((empty_len, full_len), allocs) = counted(|| {
        assert!(table.is_empty());
        assert_eq!(table.active_coordinator(), None);
        let e_n = write_fleet_peers_json(&table, &mut empty_buf).unwrap();

        let t0 = u32::MAX - 200;
        // Insert 4 peers near u32::MAX to test wrap-safe staleness pruning.
        assert_eq!(
            table.upsert_peer(
                t0,
                make_peer(
                    20,
                    "node_b",
                    [192, 168, 1, 20],
                    FleetPeerRole::Coordinator,
                    420,
                    500
                ),
            ),
            PeerUpsertOutcome::Inserted { slot: 0 }
        );
        assert_eq!(
            table.upsert_peer(
                t0,
                PeerUpdate {
                    transport: LinkTransportKind::UsbNcm,
                    ..make_peer(
                        10,
                        "node_a",
                        [10, 0, 0, 10],
                        FleetPeerRole::Coordinator,
                        -50,
                        200
                    )
                },
            ),
            PeerUpsertOutcome::Inserted { slot: 1 }
        );
        assert_eq!(
            table.upsert_peer(
                t0,
                PeerUpdate {
                    transport: LinkTransportKind::Wifi,
                    alert_bitmask: 0x08,
                    highest_severity: 2,
                    ..make_peer(
                        30,
                        "cam\"3\\",
                        [192, 168, 1, 30],
                        FleetPeerRole::Follower,
                        740,
                        1_500
                    )
                },
            ),
            PeerUpsertOutcome::Inserted { slot: 2 }
        );
        assert_eq!(
            table.upsert_peer(
                t0,
                PeerUpdate {
                    transport: LinkTransportKind::UsbUart,
                    ..make_peer(
                        40,
                        "stale_4",
                        [172, 16, 0, 40],
                        FleetPeerRole::Candidate,
                        500,
                        900
                    )
                },
            ),
            PeerUpsertOutcome::Inserted { slot: 3 }
        );

        // 5th distinct peer rejected with TableFull.
        assert_eq!(
            table.upsert_peer(
                t0,
                make_peer(
                    50,
                    "extra",
                    [10, 0, 0, 50],
                    FleetPeerRole::Follower,
                    400,
                    300
                ),
            ),
            PeerUpsertOutcome::TableFull
        );
        assert_eq!(table.dropped_full(), 1);

        // Tie-break between coordinators 20 and 10 deterministically picks lowest peer_id (10).
        assert_eq!(table.active_coordinator().unwrap().peer_id, 10);
        assert_eq!(table.degraded_peer_mask(), 1u32 << 2);

        // Advance past u32::MAX wraparound; refresh peers 10, 20, 30, leaving peer 40 stale!
        let t1 = t0.wrapping_add(1_500);
        assert_eq!(
            table.upsert_peer(
                t1,
                PeerUpdate {
                    transport: LinkTransportKind::UsbNcm,
                    ..make_peer(
                        10,
                        "node_a",
                        [10, 0, 0, 10],
                        FleetPeerRole::Coordinator,
                        -50,
                        300
                    )
                },
            ),
            PeerUpsertOutcome::Updated { slot: 1 }
        );
        assert_eq!(table.get_peer(10).unwrap().updates, 2);
        let _ = table.upsert_peer(
            t1,
            make_peer(
                20,
                "node_b",
                [192, 168, 1, 20],
                FleetPeerRole::Follower,
                450,
                600,
            ),
        );
        let _ = table.upsert_peer(
            t1,
            PeerUpdate {
                transport: LinkTransportKind::Wifi,
                alert_bitmask: 0x08,
                highest_severity: 2,
                ..make_peer(
                    30,
                    "cam\"3\\",
                    [192, 168, 1, 30],
                    FleetPeerRole::Follower,
                    740,
                    1_500,
                )
            },
        );

        // Prune with 1000ms timeout across u32 wrap boundary -> evicts ONLY stale peer 40 (age 1500ms).
        assert_eq!(table.prune_stale(t1, 1_000), 1);
        assert_eq!(table.online_count(), 3);
        assert_eq!(table.stale_evicted(), 1);
        assert_eq!(table.get_peer(40), None);

        // Fleet snapshot stats across online peers:
        // rtt_us = [600, 300, 1500] -> avg = 800, p50 = 600, max = 1500
        // temp_c_x10 = [450, -50, 740] -> sum = 1140, avg = 380, p50 = 450, max = 740
        let snap = table.snapshot();
        assert_eq!(snap.online_peers, 3);
        assert_eq!(snap.degraded_peers, 1);
        assert_eq!(snap.degraded_mask, 1u32 << 2);
        assert_eq!(snap.coordinator_id, Some(10));
        assert_eq!(snap.rtt_us.samples, 3);
        assert_eq!(snap.rtt_us.avg_us, 800);
        assert_eq!(snap.rtt_us.p50_us, 600);
        assert_eq!(snap.rtt_us.max_us, 1_500);
        assert_eq!(snap.temp_c_x10.avg_c_x10, 380);
        assert_eq!(snap.temp_c_x10.p50_c_x10, 450);
        assert_eq!(snap.temp_c_x10.max_c_x10, 740);

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_fleet_peers_json(&table, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_fleet_peers_json(&table, &mut json_buf).unwrap();

        assert!(table.remove_peer(20));
        assert!(!table.remove_peer(999));
        assert_eq!(table.online_count(), 2);

        table.reset();
        assert!(table.is_empty());
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuFleetPeerTable must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.contains("\"coordinator_id\":null"));
    assert!(empty_json.contains("\"peers\":[]"));

    let full_json = core::str::from_utf8(&json_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"online_peers\":3,\"degraded_peers\":1"));
    assert!(full_json.contains("\"coordinator_id\":10"));
    assert!(full_json.contains("\"ipv4\":\"192.168.1.30\""));
    assert!(full_json.contains("\"ipv4\":\"10.0.0.10\""));
    assert!(full_json.contains("\"name\":\"cam_3_\""));
    assert!(full_json.contains("\"temp_c_x10\":-50"));
    assert!(
        !full_json.contains("\"min\"") && !full_json.contains("min_"),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
