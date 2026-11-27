//! Zero-alloc tests for `ThroughputMeter`, `rate_per_sec_from_us`, and `format_rate_bps`.

use core::mem::size_of;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{StrBuf, ThroughputMeter, format_rate_bps, rate_per_sec_from_us};

static STATIC_THROUGHPUT: ThroughputMeter = ThroughputMeter::new();

#[test]
fn throughput_meter_computes_exact_rates_wraparound_and_auto_scaled_hud_zero_alloc() {
    assert_eq!(size_of::<ThroughputMeter>(), 64);
    assert_eq!(STATIC_THROUGHPUT.window_us(), 1_000_000);
    assert_eq!(STATIC_THROUGHPUT.bps(), 0);
    assert_eq!(STATIC_THROUGHPUT.total_bytes(), 0);

    // Pure-u32 exactness across tiny, mid, video-bus, and huge rates.
    assert_eq!(rate_per_sec_from_us(0, 1_000), 0);
    assert_eq!(rate_per_sec_from_us(1_000, 0), 0);
    assert_eq!(rate_per_sec_from_us(1_250, 1_000_000), 1_250);
    assert_eq!(rate_per_sec_from_us(420_000, 1_000_000), 420_000);
    assert_eq!(rate_per_sec_from_us(1_400_000, 1_000_000), 1_400_000);
    // 640x480 RAW8 frame @ 60 FPS (16_667 us) -> 18_431_631 B/s (exact to 1 B/s!).
    assert_eq!(rate_per_sec_from_us(307_200, 16_667), 18_431_631);
    // High-bandwidth > u32::MAX / 1000 remainder scaling.
    assert_eq!(rate_per_sec_from_us(50_000_000, 500_000), 100_000_000);

    let mut meter = ThroughputMeter::with_config(1_000_000, 0); // unsmoothed window for exact HUD check
    let mut hud_mb = StrBuf::<32>::new();
    let mut hud_kb = StrBuf::<32>::new();
    let mut hud_b = StrBuf::<32>::new();
    let mut hud_short = StrBuf::<6>::new();

    // Start near u32::MAX so the 1-second window wraps cleanly across 0.
    let t0 = u32::MAX - 250_000;

    let ((ok_mb, ok_kb, ok_b, ok_short), allocated) = counted(|| {
        meter.prime(t0);
        // Window 1 (wraps across u32::MAX): 1_400_000 B & 1_250 packets over 1.0 s -> "1.4MB/s 1250p/s".
        assert!(!meter.record_at_us(t0.wrapping_add(500_000), 700_000, 625));
        assert!(meter.record_at_us(t0.wrapping_add(1_000_000), 700_000, 625));
        let ok_mb = meter.format_hud(&mut hud_mb);
        let ok_short = meter.format_hud(&mut hud_short);

        // Window 2: 420_000 B & 60 packets over 1.0 s -> "420KB/s 60p/s".
        assert!(meter.record_at_us(t0.wrapping_add(2_000_000), 420_000, 60));
        let ok_kb = meter.format_hud(&mut hud_kb);

        // Span-based sub-KB update with 0 packets -> "512B/s".
        let mut tiny = ThroughputMeter::with_config(1_000_000, 0);
        tiny.record_span_us(1_000_000, 512, 0);
        let ok_b = tiny.format_hud(&mut hud_b);

        (ok_mb, ok_kb, ok_b, ok_short)
    });

    assert_eq!(allocated, 0);
    assert!(ok_mb);
    assert_eq!(hud_mb.as_str(), "1.4MB/s 1250p/s");
    assert!(ok_kb);
    assert_eq!(hud_kb.as_str(), "420KB/s 60p/s");
    assert!(ok_b);
    assert_eq!(hud_b.as_str(), "512B/s");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    assert_eq!(meter.bps(), 420_000);
    assert_eq!(meter.peak_bps(), 1_400_000);
    assert_eq!(meter.pps(), 60);
    assert_eq!(meter.peak_pps(), 1_250);
    assert_eq!(meter.total_bytes(), 1_820_000);
    assert_eq!(meter.total_packets(), 1_310);
    assert_eq!(meter.windows_completed(), 2);

    // Rounding boundary near 999_900 B/s promotes cleanly to "1.0MB/s" instead of "1000KB/s".
    let mut edge = StrBuf::<16>::new();
    assert!(format_rate_bps(999_800, &mut edge));
    assert_eq!(edge.as_str(), "1.0MB/s");

    // EMA smoothing + flush_at_us + reset.
    let mut ema = ThroughputMeter::with_window_us(1_000_000);
    ema.record_span_us(1_000_000, 1_000_000, 100);
    ema.record_span_us(1_000_000, 2_000_000, 200);
    assert_eq!(ema.bps(), 1_250_000); // 1M + (2M - 1M) / 4 = 1.25M
    assert_eq!(ema.peak_bps(), 2_000_000);
    assert_eq!(ema.pps(), 125);

    ema.reset();
    assert_eq!(ema.bps(), 0);
    assert_eq!(ema.peak_bps(), 0);
    assert_eq!(ema.total_bytes(), 0);
    assert!(!ema.flush_at_us(100));
    assert!(!ema.record_at_us(1_000, 50_000, 5));
    assert!(ema.flush_at_us(501_000)); // 50_000 B over 0.5 s = 100_000 B/s
    assert_eq!(ema.bps(), 100_000);
    assert_eq!(ema.pps(), 10);
}
