//! Integration tests for `#![no_std]` zero-alloc, zero-`div64` [`McuFleetClockDiscipline`]:
//! 4-timestamp sync exchanges, RTT outlier rejection (hard + adaptive), crystal PPM drift
//! learning, holdover drift prediction, `local_to_fleet_us` / `fleet_to_local_us` round-trip,
//! coarse step vs. damped slew, negative & Unix-scale 64-bit offsets, and zero-`core::fmt` JSON
//! export (strictly omitting `min`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ClockLockState, FleetClockConfig, McuFleetClockDiscipline, write_clock_json,
};

#[test]
fn fleet_clock_four_way_ppm_drift_holdover_rtt_outlier_and_zero_alloc() {
    let mut clk = McuFleetClockDiscipline::<16>::new(FleetClockConfig::new());
    let mut json_buf = [0u8; 1536];

    let base_offset: i64 = 1_700_000_000_000_000;
    // Simulated true fleet time at local_us: offset grows +40 us per local second (+40 ppm).
    let true_fleet_at =
        |local_us: i64| -> i64 { local_us + base_offset + (local_us * 40) / 1_000_000 };

    let ((pred_holdover, rt_local, holdover_t, json_len), allocs) = counted(|| {
        assert_eq!(clk.state(), ClockLockState::Unlocked);
        assert_eq!(clk.local_to_fleet_us(1_000_000), None);
        assert_eq!(clk.fleet_to_local_us(base_offset), None);

        // 8 clean 4-way exchanges spaced 1.0 s apart (200 us each way + 50 us peer proc -> 400 us RTT).
        for i in 1..=8i64 {
            let t1 = i * 1_000_000;
            let t2 = true_fleet_at(t1 + 200);
            let t3 = t2 + 50;
            let t4 = t1 + 450;
            clk.record_four_way(t1, t2, t3, t4);
        }
        assert_eq!(clk.state(), ClockLockState::Locked);
        assert_eq!(clk.step_count(), 1);
        assert_eq!(clk.slew_count(), 7);
        assert_eq!(clk.accepted_samples(), 8);

        let locked_offset = clk.offset_us();
        let locked_drift = clk.drift_ppm_q8();

        // Hard RTT spike (> 50_000 us) is rejected without corrupting offset/drift.
        assert_eq!(
            clk.record_sync_sample(9_000_000, true_fleet_at(9_000_000) + 10_000, 80_000),
            ClockLockState::Locked
        );
        // Adaptive RTT spike (10_000 us >> median 400 us + 2_000 us) is rejected too.
        assert_eq!(
            clk.record_sync_sample(9_500_000, true_fleet_at(9_500_000) + 4_000, 10_000),
            ClockLockState::Locked
        );
        assert_eq!(clk.rejected_rtt_spikes(), 2);
        assert_eq!(clk.offset_us(), locked_offset);
        assert_eq!(clk.drift_ppm_q8(), locked_drift);

        // 10 s silence triggers Holdover; crystal PPM model tracks drift accurately.
        let holdover_t = 18_000_450i64;
        assert_eq!(clk.update_holdover(holdover_t), ClockLockState::Holdover);
        let pred_holdover = clk.local_to_fleet_us(holdover_t).expect("holdover valid");
        let rt_local = clk.fleet_to_local_us(pred_holdover).expect("inverse valid");

        let len = write_clock_json(&clk, &mut json_buf).expect("json fits");
        (pred_holdover, rt_local, holdover_t, len)
    });

    assert_eq!(
        allocs, 0,
        "steady-state fleet clock discipline and JSON export must not allocate"
    );

    // Learned crystal drift should be close to +40 ppm (+10_240 Q8.8).
    let expected_ppm_q8 = 40 * 256;
    assert!(
        clk.drift_ppm_q8().abs_diff(expected_ppm_q8) <= 3 * 256,
        "expected ~{expected_ppm_q8} (+40 ppm Q8.8), got {}",
        clk.drift_ppm_q8()
    );

    // 10 s holdover prediction stays within 25 us of true drifting fleet clock (vs 400 us raw drift).
    let true_holdover = true_fleet_at(holdover_t);
    assert!(
        pred_holdover.abs_diff(true_holdover) <= 25,
        "holdover error too large: pred={pred_holdover}, true={true_holdover}"
    );
    assert!(
        rt_local.abs_diff(holdover_t) <= 1,
        "fleet_to_local_us inverse drifted: rt={rt_local}, orig={holdover_t}"
    );

    let snap = clk.snapshot();
    assert_eq!(snap.state, ClockLockState::Holdover);
    assert_eq!(snap.holdover_entries, 1);
    assert_eq!(snap.rtt_us.samples, 8);
    assert_eq!(snap.rtt_us.p50_us, 400);
    assert_eq!(snap.residual_us.samples, 7);

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf-8 json");
    assert!(json.starts_with("{\"state\":\"holdover\",\"offset_us\":1700000000000"));
    assert!(json.contains("\"rejected_rtt_spikes\":2"));
    assert!(json.contains("\"holdover_entries\":1"));
    assert!(json.contains("\"residual_us\":{\"samples\":7,"));
    assert!(json.contains("\"rtt_us\":{\"samples\":8,"));
    assert!(
        !json.contains("min"),
        "fleet clock JSON must strictly omit min anywhere: {json}"
    );
}

#[test]
fn fleet_clock_coarse_step_negative_offset_holdover_expire_bad_four_way_and_reset() {
    let mut clk = McuFleetClockDiscipline::<8>::new(FleetClockConfig::new());

    // Malformed 4-way timestamps (t4 < t1 or peer_proc > local_span) rejected safely.
    assert_eq!(
        clk.record_four_way(5_000, 10_000, 10_050, 4_000),
        ClockLockState::Unlocked
    );
    assert_eq!(
        clk.record_four_way(5_000, 10_000, 12_000, 5_500),
        ClockLockState::Unlocked
    );
    assert_eq!(clk.rejected_rtt_spikes(), 2);

    // Negative large 64-bit offset (-50,000 s) converges and serializes cleanly with minus sign.
    let neg_off: i64 = -50_000_000_000;
    for i in 1..=5i64 {
        let t = i * 500_000;
        clk.record_sync_sample(t, t + neg_off, 300);
    }
    assert_eq!(clk.state(), ClockLockState::Locked);
    assert_eq!(clk.local_to_fleet_us(3_000_000), Some(3_000_000 + neg_off));
    assert_eq!(clk.fleet_to_local_us(3_000_000 + neg_off), Some(3_000_000));

    let mut json_buf = [0u8; 1536];
    let len = clk.write_clock_json(&mut json_buf).expect("json fits");
    let json = core::str::from_utf8(&json_buf[..len]).expect("utf-8");
    assert!(json.contains("\"offset_us\":-50000000000,"));
    assert!(!json.contains("min"));

    // Coarse discontinuity (+20_000 us > 5_000 us step threshold) triggers hard step -> Acquiring.
    let jumped_off = neg_off + 20_000;
    assert_eq!(
        clk.record_sync_sample(3_000_000, 3_000_000 + jumped_off, 300),
        ClockLockState::Acquiring
    );
    assert_eq!(clk.step_count(), 2);
    assert_eq!(clk.offset_us(), jumped_off);

    // Re-lock, enter Holdover, then expire past holdover_expire_us (60 s) -> Unlocked.
    for i in 1..=4i64 {
        let t = 3_000_000 + i * 500_000;
        clk.record_sync_sample(t, t + jumped_off, 300);
    }
    assert_eq!(clk.state(), ClockLockState::Locked);
    assert_eq!(clk.update_holdover(12_000_000), ClockLockState::Holdover);
    assert_eq!(clk.update_holdover(80_000_000), ClockLockState::Unlocked);
    assert_eq!(clk.local_to_fleet_us(80_000_000), None);

    // Tiny JSON buffer fails cleanly.
    let mut tiny = [0u8; 32];
    assert_eq!(clk.write_clock_json(&mut tiny), Err(WebFrameError));

    // Reset clears counters & state while preserving config.
    let cfg = clk.config();
    clk.reset();
    assert_eq!(clk.state(), ClockLockState::Unlocked);
    assert_eq!(clk.accepted_samples(), 0);
    assert_eq!(clk.rejected_rtt_spikes(), 0);
    assert_eq!(clk.config(), cfg);
}
