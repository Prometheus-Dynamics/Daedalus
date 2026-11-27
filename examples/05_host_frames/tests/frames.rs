//! End-to-end tests for PC-side `LoadedHost` ingestion of typed `R8` and `RGB565` frame buffers.

use std::sync::Arc;

use daedalus_example_host_frames::{
    FrameBuf, FrameStats, PixelFormat, load, push_frame, set_threshold,
};

fn pack_rgb565(r: u8, g: u8, b: u8) -> u16 {
    ((u16::from(r) & 0xf8) << 8) | ((u16::from(g) & 0xfc) << 3) | (u16::from(b) >> 3)
}

#[test]
fn feeds_r8_and_rgb565_frames_and_patches_threshold_live() {
    let mut host = load();

    // 1. Padded R8 frame (width=4, height=2, stride=6 -> 2 padding bytes per row ignored).
    let r8 = FrameBuf {
        width: 4,
        height: 2,
        stride: 6,
        format: PixelFormat::R8,
        seq: 10,
        bytes: vec![
            10, 100, 150, 240, 0xff, 0xff, // row 0 + 2 pad bytes
            20, 80, 180, 220, 0xff, 0xff, // row 1 + 2 pad bytes
        ],
    };
    let s1 = push_frame(&mut host, Arc::new(r8)).expect("stats output");
    assert_eq!(
        s1,
        FrameStats {
            seq: 10,
            frame_count: 1,
            pixels: 8,
            above_threshold: 4, // 150, 240, 180, 220 >= 128
            mean_luma: 125,     // 1000 / 8
            min_luma: 10,
            max_luma: 240,
        }
    );

    // 2. Live threshold change (200) takes effect on the next frame without resetting frame_count.
    set_threshold(&mut host, 200);

    // 3. RGB565-BE frame (2x2: black, pure green, pure white, pure white).
    let pixels_565 = [
        pack_rgb565(0, 0, 0),
        pack_rgb565(0, 255, 0),
        pack_rgb565(255, 255, 255),
        pack_rgb565(255, 255, 255),
    ];
    let be_bytes: Vec<u8> = pixels_565.iter().flat_map(|p| p.to_be_bytes()).collect();
    let s2 = push_frame(&mut host, Arc::new(FrameBuf::rgb565_be(2, 2, 11, be_bytes)))
        .expect("rgb565-be stats");
    assert_eq!(s2.seq, 11);
    assert_eq!(s2.frame_count, 2);
    assert_eq!(s2.pixels, 4);
    assert_eq!(s2.above_threshold, 2); // two white pixels >= 200 (green luma ~149 < 200)
    assert_eq!(s2.min_luma, 0);
    assert_eq!(s2.max_luma, 255);

    // 4. Same pixels in RGB565-LE give identical luma stats with incremented frame_count.
    let le_bytes: Vec<u8> = pixels_565.iter().flat_map(|p| p.to_le_bytes()).collect();
    let s3 = push_frame(&mut host, Arc::new(FrameBuf::rgb565_le(2, 2, 12, le_bytes)))
        .expect("rgb565-le stats");
    assert_eq!(
        s3,
        FrameStats {
            seq: 12,
            frame_count: 3,
            ..s2
        }
    );
}

#[test]
fn handles_panel_sized_r8_and_rgb565_frames() {
    let mut host = load();

    // 160x160 R8 frame (25,600 bytes): half dark (32), half bright (224).
    let mut r8_bytes = vec![32u8; 160 * 80];
    r8_bytes.extend(std::iter::repeat_n(224u8, 160 * 80));
    let stats_r8 = push_frame(&mut host, Arc::new(FrameBuf::r8(160, 160, 1, r8_bytes)))
        .expect("160x160 R8 stats");
    assert_eq!(stats_r8.pixels, 25_600);
    assert_eq!(stats_r8.above_threshold, 12_800);
    assert_eq!(stats_r8.mean_luma, 128);
    assert_eq!((stats_r8.min_luma, stats_r8.max_luma), (32, 224));

    // 172x320 RGB565-BE frame (110,080 bytes): all white.
    let white_be = pack_rgb565(255, 255, 255).to_be_bytes();
    let mut rgb_bytes = Vec::with_capacity(172 * 320 * 2);
    for _ in 0..(172 * 320) {
        rgb_bytes.extend_from_slice(&white_be);
    }
    let stats_rgb = push_frame(
        &mut host,
        Arc::new(FrameBuf::rgb565_be(172, 320, 2, rgb_bytes)),
    )
    .expect("172x320 RGB565-BE stats");
    assert_eq!(stats_rgb.frame_count, 2);
    assert_eq!(stats_rgb.pixels, 55_040);
    assert_eq!(stats_rgb.above_threshold, 55_040);
    assert_eq!(stats_rgb.mean_luma, 255);
}
