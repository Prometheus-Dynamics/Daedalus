//! Integration tests for `#![no_std]` zero-alloc [`McuNetworkStackMonitor`]:
//! - `Ready -> Degraded -> Faulted -> Ready` non-latching verdict transitions across link loss,
//!   ACD conflicts, malformed frames, ACL denials, missing required subsystems, and rolling
//!   `poll_us` `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//! - Pure-SWAR `active_subsystems` popcount, peak neighbor/group watermarks, `reset()`,
//! - Zero-`core::fmt` `/v1/net/stack` JSON contract (`write_network_stack_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuNetworkStackMonitor, NetStackPollSample, NetStackVerdict, NetworkStackConfig,
    write_network_stack_health_json,
};

#[test]
fn network_stack_verdict_transitions_and_non_latching_recovery() {
    let mut cfg = NetworkStackConfig::new();
    cfg.window_samples = 4;
    cfg.required_subsystem_mask = 0x000F;
    cfg.degraded_poll_p99_us = 1_500;
    cfg.faulted_poll_p99_us = 5_000;
    cfg.degraded_malformed_frames = 4;
    cfg.faulted_malformed_frames = 16;
    cfg.degraded_acl_denied = 8;
    cfg.faulted_acl_denied = 32;
    cfg.faulted_acd_conflicts = 1;

    let mut mon: McuNetworkStackMonitor = McuNetworkStackMonitor::new(cfg);
    assert_eq!(mon.verdict(), NetStackVerdict::Ready);

    // 1. Clean window -> Ready, popcount(0x00FF) == 8, neighbors tracked.
    for _ in 0..4 {
        assert_eq!(
            mon.record_poll(NetStackPollSample {
                link_up: true,
                active_subsystem_mask: 0x00FF,
                poll_us: 180,
                acl_denied_delta: 0,
                malformed_frame_delta: 0,
                acd_conflict_delta: 0,
                arp_neighbors: 6,
                lldp_neighbors: 2,
                igmp_groups: 3,
            }),
            NetStackVerdict::Ready
        );
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, NetStackVerdict::Ready);
    assert!(s1.link_up);
    assert_eq!(s1.active_subsystem_mask, 0x00FF);
    assert_eq!(s1.active_subsystems, 8);
    assert_eq!(s1.arp_neighbors, 6);
    assert_eq!(s1.lldp_neighbors, 2);
    assert_eq!(s1.igmp_groups, 3);
    assert_eq!(s1.windows_completed, 1);

    // 2. Missing required subsystem bit -> Degraded immediately.
    assert_eq!(
        mon.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x0007,
            poll_us: 200,
            ..NetStackPollSample::default()
        }),
        NetStackVerdict::Degraded
    );

    // 3. Link drops -> Faulted + link_down_transitions == 1.
    assert_eq!(
        mon.record_poll(NetStackPollSample {
            link_up: false,
            active_subsystem_mask: 0x00FF,
            poll_us: 150,
            ..NetStackPollSample::default()
        }),
        NetStackVerdict::Faulted
    );
    assert_eq!(mon.snapshot().link_down_transitions, 1);

    // 4. Link restored, finish window with 1 ACD conflict + 6 malformed + 10 ACL denied -> Faulted!
    let _ = mon.record_poll(NetStackPollSample {
        link_up: true,
        active_subsystem_mask: 0x00FF,
        poll_us: 2_200,
        acl_denied_delta: 10,
        malformed_frame_delta: 6,
        acd_conflict_delta: 1,
        arp_neighbors: 12,
        lldp_neighbors: 4,
        igmp_groups: 5,
    });
    assert_eq!(
        mon.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x00FF,
            poll_us: 220,
            ..NetStackPollSample::default()
        }),
        NetStackVerdict::Faulted
    );
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, NetStackVerdict::Faulted);
    assert_eq!(s2.acd_conflict_count, 1);
    assert_eq!(s2.malformed_frame_count, 6);
    assert_eq!(s2.acl_denied_count, 10);
    assert_eq!(s2.max_arp_neighbors, 12);
    assert_eq!(s2.max_lldp_neighbors, 4);
    assert_eq!(s2.max_igmp_groups, 5);
    assert_eq!(s2.poll_us.lifetime_max, 2_200);

    // 5. Window with 5 malformed frames (degraded) -> Degraded.
    for i in 0..4 {
        let _ = mon.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x00FF,
            poll_us: 240,
            malformed_frame_delta: if i == 0 { 5 } else { 0 },
            ..NetStackPollSample::default()
        });
    }
    assert_eq!(mon.verdict(), NetStackVerdict::Degraded);

    // 6. Clean window rolls over -> recovers non-latchingly back to Ready!
    for _ in 0..4 {
        let _ = mon.record_poll(NetStackPollSample {
            link_up: true,
            active_subsystem_mask: 0x00FF,
            poll_us: 190,
            arp_neighbors: 8,
            lldp_neighbors: 2,
            igmp_groups: 3,
            ..NetStackPollSample::default()
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, NetStackVerdict::Ready);
    assert_eq!(s3.acd_conflict_count, 0);
    assert_eq!(s3.malformed_frame_count, 0);
    assert_eq!(s3.acl_denied_count, 0);
    assert_eq!(s3.lifetime_acd_conflicts, 1);
    assert_eq!(s3.lifetime_malformed_frames, 11);
    assert_eq!(s3.lifetime_acl_denied, 10);
}

#[test]
fn network_stack_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = NetworkStackConfig::new();
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuNetworkStackMonitor = McuNetworkStackMonitor::new(cfg);
        for i in 0..4u32 {
            let _ = mon.record_poll(NetStackPollSample {
                link_up: true,
                active_subsystem_mask: 0x03FF,
                poll_us: 150 + i * 25,
                acl_denied_delta: if i == 0 { 2 } else { 0 },
                malformed_frame_delta: if i == 1 { 1 } else { 0 },
                acd_conflict_delta: 0,
                arp_neighbors: 7,
                lldp_neighbors: 3,
                igmp_groups: 4,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, NetStackVerdict::Ready);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_network_stack_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().windows_completed, 0);
        assert_eq!(mon.snapshot().lifetime_acl_denied, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"ready\""));
    assert!(json.contains("\"link_up\":true"));
    assert!(json.contains("\"active_subsystem_mask\":1023"));
    assert!(json.contains("\"active_subsystems\":10"));
    assert!(json.contains("\"acl_denied_count\":2"));
    assert!(json.contains("\"malformed_frame_count\":1"));
    assert!(json.contains("\"acd_conflict_count\":0"));
    assert!(json.contains("\"arp_neighbors\":7"));
    assert!(json.contains("\"lldp_neighbors\":3"));
    assert!(json.contains("\"igmp_groups\":4"));
    assert!(json.contains("\"poll_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":225"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
