//! Zero-alloc tests for `JitterTracker`.

use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{JitterTracker, StrBuf};

static STATIC_JITTER: JitterTracker = JitterTracker::with_tolerance(16_667, 500);

#[test]
fn jitter_tracker_measures_ema_peak_streaks_wraparound_and_formats_hud_with_zero_alloc() {
    assert_eq!(size_of::<JitterTracker>(), 48);
    assert_eq!(STATIC_JITTER.target_period_us(), 16_667);
    assert_eq!(STATIC_JITTER.tolerance_us(), 500);
    assert_eq!(STATIC_JITTER.samples(), 0);
    assert_eq!(STATIC_JITTER.miss_rate_permille(), 0);

    // Unsmoothed (ema_shift = 0) test checks exact HUD string "JIT:0.4ms PK:1.8ms MISS:0".
    let mut hud_exact = StrBuf::<48>::new();
    let mut hud_short = StrBuf::<10>::new();
    let mut tracker = JitterTracker::with_config(16_667, 2_000, 0);

    let ((ok_hud, ok_short), allocated) = counted(|| {
        // Periods: 16_600 -> 18_400 (jitter 1_800 us) -> 18_000 (jitter 400 us).
        // All <= 16_667 + 2_000 = 18_667 -> 0 deadline misses!
        assert_eq!(tracker.record_period(16_600), 0);
        assert_eq!(tracker.record_period(18_400), 1_800);
        assert_eq!(tracker.record_period(18_000), 400);
        let ok_hud = tracker.format_hud(&mut hud_exact);
        let ok_short = tracker.format_hud(&mut hud_short);
        (ok_hud, ok_short)
    });

    assert_eq!(allocated, 0);
    assert!(ok_hud);
    assert_eq!(hud_exact.as_str(), "JIT:0.4ms PK:1.8ms MISS:0");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());
    assert_eq!(tracker.jitter_us(), 400);
    assert_eq!(tracker.peak_jitter_us(), 1_800);
    assert_eq!(tracker.deadline_misses(), 0);

    // Smoothed EMA + deadline miss streak tracking + u32::MAX wraparound via record_at_us.
    let mut ema = JitterTracker::with_tolerance(16_667, 333); // limit = 17_000 us
    let mut ts = u32::MAX - 20_000;
    let ((j_first, j_second, j_spike), allocated2) = counted(|| {
        assert_eq!(ema.record_at_us(ts), None); // prime clock
        ts = ts.wrapping_add(16_600);
        let j_first = ema.record_at_us(ts).unwrap(); // first dt -> jitter 0, on-time
        ts = ts.wrapping_add(17_200); // wraps across u32::MAX! dt = 17_200 -> miss #1, jitter 600
        let j_second = ema.record_at_us(ts).unwrap();
        ts = ts.wrapping_add(19_000); // miss #2 (streak=2), jitter 1_800
        let j_spike = ema.record_at_us(ts).unwrap();
        ts = ts.wrapping_add(18_000); // miss #3 (streak=3), jitter 1_000
        let _ = ema.record_at_us(ts);
        ts = ts.wrapping_add(16_500); // on-time (resets streak to 0), jitter 1_500
        let _ = ema.record_at_us(ts);
        ts = ts.wrapping_add(17_500); // miss #4 (streak=1, max stays 3), jitter 1_000
        let _ = ema.record_at_us(ts);
        (j_first, j_second, j_spike)
    });

    assert_eq!(allocated2, 0);
    assert_eq!(j_first, 0);
    assert_eq!(j_second, 600);
    assert_eq!(j_spike, 1_800);
    assert_eq!(ema.samples(), 6);
    assert_eq!(ema.peak_jitter_us(), 1_800);
    assert_eq!(ema.deadline_misses(), 4);
    assert_eq!(ema.deadline_miss_streak(), 1);
    assert_eq!(ema.max_miss_streak(), 3);
    assert_eq!(ema.miss_rate_permille(), 667); // 4/6 = 66.7%
    assert!(ema.jitter_us() > 600 && ema.jitter_us() < 1_800);

    // Target update and reset preserve config while zeroing state.
    ema.set_target(33_333, 500);
    ema.reset();
    assert_eq!(ema.target_period_us(), 33_333);
    assert_eq!(ema.tolerance_us(), 500);
    assert_eq!(ema.samples(), 0);
    assert_eq!(ema.peak_jitter_us(), 0);
    assert_eq!(ema.deadline_misses(), 0);
    assert_eq!(ema.max_miss_streak(), 0);
    assert_eq!(ema.record_at_us(1_000), None);
}
