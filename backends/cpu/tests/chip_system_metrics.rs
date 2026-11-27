//! Zero-alloc tests for `CoreLoadTracker<CORES>` and `SystemMetrics` (`tag = 0x07`).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{CoreLoadTracker, StrBuf};

static STATIC_DUAL_CORES: CoreLoadTracker<2> = CoreLoadTracker::new();

#[test]
fn core_load_tracker_tracks_symmetric_and_heterogeneous_cores_with_zero_alloc() {
    assert_eq!(core::mem::size_of::<CoreLoadTracker<2>>(), 24);
    assert_eq!(core::mem::size_of::<CoreLoadTracker<4>>(), 48);
    assert_eq!(STATIC_DUAL_CORES.core_count(), 2);
    assert_eq!(STATIC_DUAL_CORES.aggregate_permille(), 0);
    assert_eq!(STATIC_DUAL_CORES.core_permille(2), None);

    let mut dual = CoreLoadTracker::<2>::new();
    let mut quad = CoreLoadTracker::<4>::new();
    let mut hud2 = StrBuf::<48>::new();
    let mut hud4 = StrBuf::<64>::new();

    let ((c0, c1, agg2, max2, oob, ok2, ok4, agg4), allocated) = counted(|| {
        // Core 0 @ 78.4% (7_840 / 10_000), Core 1 @ 42.1% (4_210 / 10_000).
        let c0 = dual.record_core(0, 7_840, 10_000).unwrap();
        let c1 = dual.record_core(1, 4_210, 10_000).unwrap();
        let oob = dual.record_core(2, 1_000, 10_000);
        let ok2 = dual.format_cores_hud(&mut hud2);
        let agg2 = dual.aggregate_permille();
        let max2 = dual.max_core_permille();

        // Spike Core 1 to 95.0% then verify peak tracks it.
        let _ = dual.record_core(1, 9_500, 10_000);

        // Quad-core heterogeneous load (e.g. 2 HP cores + 2 LP cores).
        let _ = quad.record_core(0, 8_000, 10_000);
        let _ = quad.record_core(1, 6_000, 10_000);
        let _ = quad.record_core(2, 2_000, 10_000);
        let _ = quad.record_core(3, 1_000, 10_000);
        let ok4 = quad.format_cores_hud(&mut hud4);
        let agg4 = quad.aggregate_permille();

        (c0, c1, agg2, max2, oob, ok2, ok4, agg4)
    });

    assert_eq!(allocated, 0);
    assert_eq!(c0, 784);
    assert_eq!(c1, 421);
    assert_eq!(oob, None);
    // Rounded mean of (784 + 421) / 2 = 1205 / 2 -> 603 (60.3%).
    assert_eq!(agg2, 603);
    assert_eq!(max2, 784);
    assert_eq!(dual.peak_core_permille(1), Some(950));
    assert!(ok2);
    assert_eq!(hud2.as_str(), "C0:78.4% C1:42.1%");

    // Quad mean: (800 + 600 + 200 + 100) / 4 = 425 (42.5%).
    assert_eq!(agg4, 425);
    assert!(ok4);
    assert_eq!(hud4.as_str(), "C0:80.0% C1:60.0% C2:20.0% C3:10.0%");

    dual.clear_peaks();
    assert_eq!(dual.peak_core_permille(1), dual.core_permille(1));
    dual.reset();
    assert_eq!(dual.aggregate_permille(), 0);
    assert_eq!(CoreLoadTracker::<0>::new().aggregate_permille(), 0);
}
