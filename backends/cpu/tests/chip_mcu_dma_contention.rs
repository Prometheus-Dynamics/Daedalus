//! Integration tests for `#![no_std]` zero-alloc [`McuDmaBusContentionMonitor`]: pure-32-bit
//! `bytes_to_kib_per_s`, all 4 non-latching [`DmaBusHealth`] states (`Clear | Contended |
//! Saturated | Underrun`), dominant contending channel attribution, rolling `AVG / P50 / P90 /
//! P99 / MAX` + `lifetime_max` (strictly omitting `min`) for `stall_us` & `bus_util_permille`,
//! `write_dma_contention_json`, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DmaBusHealth, DmaChannelSample, DmaContentionConfig, DmaContentionError,
    McuDmaBusContentionMonitor, bytes_to_kib_per_s, write_dma_contention_json,
};

fn ch(bytes: u32, stall_us: u32, underruns: u32, timeouts: u32) -> DmaChannelSample {
    DmaChannelSample {
        bytes,
        stall_us,
        underruns,
        timeouts,
    }
}

#[test]
fn throughput_health_states_dominant_channel_and_recovery() {
    assert_eq!(bytes_to_kib_per_s(0, 16_667), 0);
    assert_eq!(bytes_to_kib_per_s(10_240, 0), 0);
    assert_eq!(bytes_to_kib_per_s(10_240, 10_000), 1_000);
    assert_eq!(bytes_to_kib_per_s(1_048_576, 16_667), 61_438);
    assert_eq!(bytes_to_kib_per_s(1_048_576, 33_333), 30_720);

    let mut cfg = DmaContentionConfig::new(200_000); // 200_000 KiB/s budget
    cfg.window_samples = 4;
    let mut mon: McuDmaBusContentionMonitor<4> = McuDmaBusContentionMonitor::new(cfg);

    // Atomic overflow check.
    assert_eq!(
        mon.register_channels(&["a", "b", "c", "d", "e"]),
        Err(DmaContentionError::ChannelsFull)
    );
    assert_eq!(mon.channel_count(), 0);
    assert_eq!(mon.register_channels(&["csi", "ppa", "dsi", "emac"]), Ok(4));

    // Window 1: Clear (low bandwidth ~60 MiB/s = 30% util, 200 us total stall).
    for i in 0..4u32 {
        let out = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 100, 0, 0),
                ch(256 * 1024, 50, 0, 0),
                ch(256 * 1024, 50, 0, 0),
                ch(0, 0, 0, 0),
            ],
        );
        assert_eq!(out.health, DmaBusHealth::Clear);
        assert_eq!(out.aggregate_stall_us, 200);
        assert_eq!(out.dominant_channel_idx, Some(0)); // csi had 100 us peak
        assert_eq!(out.window_closed, i == 3);
    }
    assert_eq!(mon.health(), DmaBusHealth::Clear);

    // Window 2: Contended via stall_us > 2_000 (`dsi` stalling 3_500 us).
    for _ in 0..4 {
        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 200, 0, 0),
                ch(256 * 1024, 300, 0, 0),
                ch(256 * 1024, 3_500, 0, 0),
                ch(64 * 1024, 100, 0, 0),
            ],
        );
    }
    assert_eq!(mon.health(), DmaBusHealth::Contended);
    assert_eq!(mon.dominant_channel(), Some(2)); // dsi

    // Window 3: Saturated via bus utilization >= 90% (3.2 MiB in 16.667 ms ~= 196_604 KiB/s -> 983 pm).
    for _ in 0..4 {
        let _ = mon.record_frame(
            16_667,
            &[
                ch(1_536 * 1024, 400, 0, 0),
                ch(1_024 * 1024, 1_200, 0, 0),
                ch(512 * 1024, 400, 0, 0),
                ch(204 * 1024, 100, 0, 0),
            ],
        );
    }
    assert_eq!(mon.health(), DmaBusHealth::Saturated);
    assert!(mon.snapshot().peak_util_permille >= 900);

    // Window 4: Underrun on `emac` (channel 3).
    for i in 0..4u32 {
        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 100, 0, 0),
                ch(256 * 1024, 100, 0, 0),
                ch(256 * 1024, 100, 0, 0),
                ch(64 * 1024, 600, u32::from(i == 1), 0),
            ],
        );
    }
    assert_eq!(mon.health(), DmaBusHealth::Underrun);
    assert_eq!(mon.snapshot().underruns, 1);
    assert_eq!(mon.dominant_channel(), Some(3)); // emac

    // Window 5: Clean Clear window recovers automatically while lifetime peaks/underruns persist.
    for _ in 0..4 {
        let _ = mon.record_frame(
            16_667,
            &[
                ch(256 * 1024, 0, 0, 0),
                ch(128 * 1024, 0, 0, 0),
                ch(128 * 1024, 0, 0, 0),
                ch(0, 0, 0, 0),
            ],
        );
    }
    assert_eq!(mon.health(), DmaBusHealth::Clear);
    assert_eq!(mon.dominant_channel(), None);
    let snap = mon.snapshot();
    assert_eq!(snap.underruns, 0);
    assert_eq!(snap.lifetime_underruns, 1);
    assert_eq!(snap.stall_us.max, 0);
    assert_eq!(snap.stall_us.lifetime_max, 4_100);
    assert_eq!(
        mon.channel_snapshot(2).unwrap().lifetime_peak_stall_us,
        3_500
    );

    // Early flush_window promotes timeout -> Underrun cleanly.
    let _ = mon.record_frame(16_667, &[ch(256 * 1024, 200, 0, 1)]);
    assert!(mon.flush_window());
    assert!(!mon.flush_window());
    assert_eq!(mon.health(), DmaBusHealth::Underrun);
}

#[test]
fn zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 1024];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut cfg = DmaContentionConfig::new(200_000);
        cfg.window_samples = 4;
        let mut mon: McuDmaBusContentionMonitor<4> = McuDmaBusContentionMonitor::new(cfg);

        let e_n = mon.write_json(&mut empty_buf).unwrap();
        mon.register_channels(&["csi\"0", "ppa", "dsi", "emac"])
            .unwrap();

        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 200, 0, 0),
                ch(256 * 1024, 100, 0, 0),
                ch(256 * 1024, 3_000, 0, 0),
                ch(64 * 1024, 50, 0, 0),
            ],
        );
        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 250, 0, 0),
                ch(256 * 1024, 150, 0, 0),
                ch(256 * 1024, 1_500, 0, 0),
                ch(64 * 1024, 50, 0, 0),
            ],
        );
        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 150, 0, 0),
                ch(256 * 1024, 100, 0, 0),
                ch(256 * 1024, 1_000, 0, 0),
                ch(64 * 1024, 50, 0, 0),
            ],
        );
        let _ = mon.record_frame(
            16_667,
            &[
                ch(512 * 1024, 100, 0, 0),
                ch(256 * 1024, 100, 0, 0),
                ch(256 * 1024, 800, 0, 0),
                ch(64 * 1024, 50, 0, 0),
            ],
        );

        let snap = mon.snapshot();
        assert_eq!(snap.stall_us.samples, 4);
        assert_eq!(snap.stall_us.max, 3_350);
        assert!(
            snap.stall_us.p50 <= snap.stall_us.p90
                && snap.stall_us.p90 <= snap.stall_us.p99
                && snap.stall_us.p99 <= snap.stall_us.max
        );

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_dma_contention_json(&mon, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_dma_contention_json(&mon, &mut full_buf).unwrap();

        mon.reset();
        assert_eq!(mon.channel_count(), 4);
        assert_eq!(mon.health(), DmaBusHealth::Clear);
        (e_n, f_n)
    });

    assert_eq!(
        allocs, 0,
        "McuDmaBusContentionMonitor must allocate zero heap"
    );

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"health\":\"clear\""));
    assert!(empty_json.contains("\"dominant_channel_idx\":null,\"dominant_channel\":\"\""));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"health\":\"contended\""));
    assert!(full_json.contains("\"dominant_channel_idx\":2,\"dominant_channel\":\"dsi\""));
    assert!(full_json.contains("\"name\":\"csi_0\""));
    assert!(full_json.contains("\"stall_us\":{\"samples\":4,"));
    assert!(full_json.contains("\"bus_util_permille\":{\"samples\":4,"));
    assert!(full_json.contains("\"max\":3350,\"lifetime_max\":3350"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
