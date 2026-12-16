//! Zero-alloc tests for `StallDetector<CHANNELS>` and `StallReport`.

use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{FaultEvent, FaultLog, StallDetector, StallReport, StrBuf};

static STATIC_WD: StallDetector<4> = StallDetector::new([50_000, 100_000, 200_000, 0]);

#[test]
fn stall_detector_tracks_wraparound_bitmasks_faults_and_formats_hud_with_zero_alloc() {
    assert_eq!(size_of::<StallReport>(), 12);
    assert_eq!(STATIC_WD.channel_count(), 4);
    assert_eq!(STATIC_WD.timeout_us(0), 50_000);
    assert_eq!(STATIC_WD.timeout_us(3), 0);
    assert!(!STATIC_WD.any_stalled());

    const LABELS: [&str; 4] = ["CSI", "DSI", "CORE1", "LINK"];
    let mut wd = StallDetector::<4>::new([50_000, 100_000, 200_000, 75_000]);
    let mut faults = FaultLog::<8>::new();
    let mut hud_ok = StrBuf::<32>::new();
    let mut hud_stalled = StrBuf::<48>::new();
    let mut hud_fallback = StrBuf::<48>::new();
    let mut hud_short = StrBuf::<8>::new();

    // Start right near u32::MAX to test wraparound-safe elapsed timing.
    let t0 = u32::MAX - 20_000;

    let ((r1, r2, r3, r4, ok1, ok2, ok3, ok_short), allocated) = counted(|| {
        wd.kick_all(t0);
        let ok1 = wd.format_hud(&LABELS, &mut hud_ok);

        // At t0 + 40_000 (wraps past 0!): all channels still within timeouts.
        let t1 = t0.wrapping_add(40_000);
        assert!(wd.kick(1, t1)); // DSI beats
        assert!(wd.kick(2, t1)); // CORE1 beats
        let r1 = wd.check_with_faults(t1, &mut faults, 9, 0x100);

        // At t0 + 80_000: CSI (elapsed 80k > 50k) and LINK (elapsed 80k > 75k) newly stall!
        let t2 = t0.wrapping_add(80_000);
        let r2 = wd.check_with_faults(t2, &mut faults, 9, 0x100);
        let ok2 = wd.format_hud(&LABELS, &mut hud_stalled);
        let ok3 = wd.format_hud(&["CSI", "DSI"], &mut hud_fallback);
        let ok_short = wd.format_hud(&LABELS, &mut hud_short);

        // Repeated check at t0 + 90_000: still stalled, NO new faults emitted (edge-triggered!).
        let t3 = t0.wrapping_add(90_000);
        let r3 = wd.check_with_faults(t3, &mut faults, 9, 0x100);

        // CSI recovers at t3, LINK recovers too -> check at t0 + 100_000 is all clear.
        assert!(wd.kick(0, t3));
        assert!(wd.kick(3, t3));
        assert!(!wd.kick(4, t3)); // OOB returns false
        let t4 = t0.wrapping_add(100_000);
        let r4 = wd.check_with_faults(t4, &mut faults, 9, 0x100);

        (r1, r2, r3, r4, ok1, ok2, ok3, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(r1, StallReport::OK);
    assert!(ok1);
    assert_eq!(hud_ok.as_str(), "WD:OK");

    // Channels 0 (CSI) and 3 (LINK) stalled at t2 -> bitmask 0b1001 = 9.
    assert_eq!(r2.stalled_mask, 0b1001);
    assert_eq!(r2.newly_stalled_mask, 0b1001);
    assert_eq!(r2.longest_stall_us, 80_000);
    assert!(r2.any_stalled() && r2.any_new_stall());
    assert!(ok2);
    assert_eq!(hud_stalled.as_str(), "WD:STALL[CSI,LINK]");
    assert!(ok3);
    assert_eq!(hud_fallback.as_str(), "WD:STALL[CSI,C3]");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // At t3, still stalled (longest 90k), but newly_stalled_mask == 0 so fault count stays 2!
    assert_eq!(r3.stalled_mask, 0b1001);
    assert_eq!(r3.newly_stalled_mask, 0);
    assert_eq!(r3.longest_stall_us, 90_000);
    assert_eq!(faults.total_recorded(), 2);
    let evs: Vec<FaultEvent> = faults.iter().collect();
    assert_eq!(evs[0].subsystem, 9);
    assert_eq!(evs[0].severity, FaultEvent::SEVERITY_ERROR);
    assert_eq!(evs[0].code, 0x100); // CSI = 0
    assert_eq!(evs[0].detail, 80_000);
    assert_eq!(evs[1].code, 0x103); // LINK = 3
    assert_eq!(evs[1].detail, 80_000);

    // Recovered cleanly at t4.
    assert_eq!(r4, StallReport::OK);
    assert!(!wd.any_stalled());
    assert_eq!(wd.stalled_count(), 0);
    assert_eq!(wd.stalled_mask(), 0);
    assert_eq!(wd.stall_transitions(0), 1);
    assert_eq!(wd.stall_transitions(3), 1);
    assert_eq!(wd.max_gap_us(0), 90_000);
    assert_eq!(wd.peak_stall_us(), 90_000);

    // Disabling a stalled channel via set_timeout(ch, 0) clears its stall cleanly.
    let t5 = t0.wrapping_add(200_000);
    let r5 = wd.check(t5);
    assert!(r5.any_stalled());
    assert!(wd.set_timeout(0, 0));
    assert!(!wd.is_stalled(0));
    assert!(!wd.set_timeout(9, 100));

    // Reset clears runtime state while preserving timeouts.
    wd.reset();
    assert_eq!(wd.peak_stall_us(), 0);
    assert_eq!(wd.stall_transitions(0), 0);
    assert_eq!(wd.timeout_us(1), 100_000);
}
