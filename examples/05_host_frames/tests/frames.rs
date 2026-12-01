//! End-to-end tests for host `LoadedHost` ingestion of typed strided `U8` and `U16` buffers.

use std::sync::Arc;

use daedalus_example_host_frames::{
    BufferStats, ByteLayout, SampleBuf, load, push_batch, set_threshold,
};

#[test]
fn feeds_strided_u8_and_u16_batches_and_patches_threshold_live() {
    let mut host = load();

    // 1. Padded U8 batch (cols=4, rows=2, stride=6 -> 2 padding bytes per row ignored).
    let padded = SampleBuf {
        cols: 4,
        rows: 2,
        stride: 6,
        layout: ByteLayout::U8,
        seq: 10,
        bytes: vec![
            10, 100, 150, 240, 0xff, 0xff, // row 0 + 2 pad bytes
            20, 80, 180, 220, 0xff, 0xff, // row 1 + 2 pad bytes
        ],
    };
    let s1 = push_batch(&mut host, Arc::new(padded)).expect("stats output");
    assert_eq!(
        s1,
        BufferStats {
            seq: 10,
            batch_count: 1,
            elements: 8,
            above_threshold: 4, // 150, 240, 180, 220 >= 128
            mean_value: 125,    // 1000 / 8
            max_value: 240,
        }
    );

    // 2. Live threshold change (200) takes effect on the next batch without resetting batch_count.
    set_threshold(&mut host, 200);

    // 3. U16Be batch (2x2: high bytes 0, 149, 255, 255).
    let words = [0x0000u16, 0x9520, 0xff80, 0xffff];
    let be_bytes: Vec<u8> = words.iter().flat_map(|w| w.to_be_bytes()).collect();
    let s2 = push_batch(&mut host, Arc::new(SampleBuf::u16_be(2, 2, 11, be_bytes)))
        .expect("u16-be stats");
    assert_eq!(s2.seq, 11);
    assert_eq!(s2.batch_count, 2);
    assert_eq!(s2.elements, 4);
    assert_eq!(s2.above_threshold, 2);
    assert_eq!(s2.max_value, 255);

    // 4. Same words in U16Le give identical summary with incremented batch_count.
    let le_bytes: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
    let s3 = push_batch(&mut host, Arc::new(SampleBuf::u16_le(2, 2, 12, le_bytes)))
        .expect("u16-le stats");
    assert_eq!(
        s3,
        BufferStats {
            seq: 12,
            batch_count: 3,
            ..s2
        }
    );
}

#[test]
fn handles_large_strided_u8_and_u16_batches() {
    let mut host = load();

    // 160x160 U8 batch (25,600 bytes): half 32, half 224.
    let mut u8_bytes = vec![32u8; 160 * 80];
    u8_bytes.extend(std::iter::repeat_n(224u8, 160 * 80));
    let stats_u8 = push_batch(&mut host, Arc::new(SampleBuf::u8(160, 160, 1, u8_bytes)))
        .expect("160x160 u8 stats");
    assert_eq!(stats_u8.elements, 25_600);
    assert_eq!(stats_u8.above_threshold, 12_800);
    assert_eq!(stats_u8.mean_value, 128);
    assert_eq!(stats_u8.max_value, 224);

    // 256x256 U16Be batch (131,072 bytes): all 0xffff.
    let mut u16_bytes = Vec::with_capacity(256 * 256 * 2);
    for _ in 0..(256 * 256) {
        u16_bytes.extend_from_slice(&0xffffu16.to_be_bytes());
    }
    let stats_u16 = push_batch(
        &mut host,
        Arc::new(SampleBuf::u16_be(256, 256, 2, u16_bytes)),
    )
    .expect("256x256 u16-be stats");
    assert_eq!(stats_u16.batch_count, 2);
    assert_eq!(stats_u16.elements, 65_536);
    assert_eq!(stats_u16.above_threshold, 65_536);
    assert_eq!(stats_u16.mean_value, 255);
}
