//! Integration tests for `#![no_std]` zero-alloc [`McuCameraTransportBudgetMonitor`] + lossless
//! 56-byte `"DCT1"` Castagnoli CRC-32C binary wire codec:
//! - All 5 transports (`DirectDvp8`, `DirectMipiCsi`, `UsbFullSpeed`, `UsbHighSpeed`,
//!   `EthernetLan`), all 4 pixel encodings (`Raw8`, `Yuv422`, `Btc4`, `Mjpeg`), all 4 limiters
//!   (`TargetMet`, `TransportBound`, `MemoryBusBound`, `ComputeBound`), pure-integer ceilings and
//!   signed `headroom_pct`, plus exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max`
//!   (strictly zero `min`),
//! - Lossless 56-byte `"DCT1"` encode/decode round-trip + complete fail-closed corruption matrix,
//! - Zero-`core::fmt` `/v1/bench/camera-transport` JSON (`write_camera_transport_budget_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CameraPixelEncoding, CameraTransportBudgetConfig, CameraTransportBudgetSummary,
    CameraTransportKind, CameraTransportLimiter, CameraTransportSample, DCT1_WIRE_LEN, Dct1Error,
    McuCameraTransportBudgetMonitor, bandwidth_kbps_to_fps_x10, compute_headroom_pct, crc32c,
    decode_dct1, encode_dct1, memory_bus_bytes_per_frame, write_camera_transport_budget_json,
};

fn patch_crc(wire: &mut [u8; DCT1_WIRE_LEN]) {
    let crc = crc32c(&wire[..52]).to_le_bytes();
    wire[52] = crc[0];
    wire[53] = crc[1];
    wire[54] = crc[2];
    wire[55] = crc[3];
}

#[test]
fn camera_transport_ceilings_encodings_and_all_four_limiters() {
    // Nominal frame byte calculations across all 4 encodings at 640x480 (307,200 px).
    assert_eq!(
        CameraPixelEncoding::Raw8.nominal_frame_bytes(640, 480),
        307_200
    );
    assert_eq!(
        CameraPixelEncoding::Yuv422.nominal_frame_bytes(640, 480),
        614_400
    );
    assert_eq!(
        CameraPixelEncoding::Btc4.nominal_frame_bytes(640, 480),
        153_600
    );
    assert_eq!(
        CameraPixelEncoding::Mjpeg.nominal_frame_bytes(640, 480),
        38_400
    );
    assert_eq!(memory_bus_bytes_per_frame(153_600, 640, 480), 460_800);

    // Pure-integer ceiling & headroom helpers (including 2 Gbps high bandwidth -> zero div64).
    assert_eq!(bandwidth_kbps_to_fps_x10(8_000, 25_000), 400);
    assert_eq!(bandwidth_kbps_to_fps_x10(2_000_000, 307_200), 8_138);
    assert_eq!(bandwidth_kbps_to_fps_x10(0, 307_200), 0);
    assert_eq!(compute_headroom_pct(600, 500), 20);
    assert_eq!(compute_headroom_pct(400, 500), -20);
    assert_eq!(compute_headroom_pct(0, 500), -100);
    assert_eq!(compute_headroom_pct(60_000, 500), 999);

    // 1. TargetMet: DirectMipiCsi 800 Mbps, 640x480 Raw8, 520 Mbps net RAM, ~14 ms detector.
    let mut mon: McuCameraTransportBudgetMonitor<16> = McuCameraTransportBudgetMonitor::default();
    for i in 0..8u32 {
        let lim = mon.record(13_600 + i * 100, 0);
        assert_eq!(lim, CameraTransportLimiter::TargetMet);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.transport, CameraTransportKind::DirectMipiCsi);
    assert_eq!(s1.encoding, CameraPixelEncoding::Raw8);
    assert_eq!(s1.limiting_factor, CameraTransportLimiter::TargetMet);
    assert_eq!(s1.transport_fps_x10, 3_255);
    assert_eq!(s1.memory_fps_x10, 1_058);
    assert_eq!(s1.compute_fps_x10, 717);
    assert_eq!(s1.effective_fps_x10, 717);
    assert_eq!(s1.headroom_pct, 43);
    assert_eq!(s1.detector_us.samples, 8);
    assert!(s1.detector_us.p50 <= s1.detector_us.p90);
    assert!(s1.detector_us.p90 <= s1.detector_us.p99);
    assert!(s1.detector_us.p99 <= s1.detector_us.max);
    assert_eq!(s1.detector_us.max, 14_300);
    assert_eq!(s1.detector_us.lifetime_max, 14_300);

    // 2. TransportBound: UsbFullSpeed 8 Mbps on 640x480 Raw8 (target 30.0 FPS).
    let mut usb_fs: McuCameraTransportBudgetMonitor<8> =
        McuCameraTransportBudgetMonitor::new(CameraTransportBudgetConfig {
            transport: CameraTransportKind::UsbFullSpeed,
            encoding: CameraPixelEncoding::Raw8,
            width: 640,
            height: 480,
            target_fps_x10: 300,
            transport_bandwidth_kbps: 8_000,
            memory_bus_bandwidth_kbps: 640_000,
            display_scanout_kbps: 80_000,
        });
    assert_eq!(
        usb_fs.record_sample(CameraTransportSample {
            detector_latency_us: 10_000,
            observed_frame_bytes: 0,
        }),
        CameraTransportLimiter::TransportBound
    );
    let s2 = usb_fs.snapshot();
    assert_eq!(s2.limiting_factor, CameraTransportLimiter::TransportBound);
    assert_eq!(s2.transport_fps_x10, 33);
    assert_eq!(s2.effective_fps_x10, 33);
    assert_eq!(s2.headroom_pct, -89);

    // 3. MemoryBusBound: DirectDvp8 160 Mbps, Yuv422, heavy display scanout chokes net RAM to 60 Mbps.
    let mut mem_choked: McuCameraTransportBudgetMonitor<8> =
        McuCameraTransportBudgetMonitor::new(CameraTransportBudgetConfig {
            transport: CameraTransportKind::DirectDvp8,
            encoding: CameraPixelEncoding::Yuv422,
            width: 640,
            height: 480,
            target_fps_x10: 300,
            transport_bandwidth_kbps: 160_000,
            memory_bus_bandwidth_kbps: 200_000,
            display_scanout_kbps: 140_000,
        });
    assert_eq!(
        mem_choked.record(12_000, 0),
        CameraTransportLimiter::MemoryBusBound
    );
    let s3 = mem_choked.snapshot();
    assert_eq!(s3.limiting_factor, CameraTransportLimiter::MemoryBusBound);
    assert_eq!(s3.net_memory_bandwidth_kbps, 60_000);
    assert_eq!(s3.memory_fps_x10, 81);
    assert_eq!(s3.effective_fps_x10, 81);
    assert_eq!(s3.headroom_pct, -73);

    // 4. ComputeBound: UsbHighSpeed 320 Mbps, Btc4, 40 ms detector vs 50.0 FPS target.
    let mut cpu_bound: McuCameraTransportBudgetMonitor<8> =
        McuCameraTransportBudgetMonitor::new(CameraTransportBudgetConfig {
            transport: CameraTransportKind::UsbHighSpeed,
            encoding: CameraPixelEncoding::Btc4,
            width: 640,
            height: 480,
            target_fps_x10: 500,
            transport_bandwidth_kbps: 320_000,
            memory_bus_bandwidth_kbps: 640_000,
            display_scanout_kbps: 100_000,
        });
    assert_eq!(
        cpu_bound.record(40_000, 0),
        CameraTransportLimiter::ComputeBound
    );
    let s4 = cpu_bound.snapshot();
    assert_eq!(s4.limiting_factor, CameraTransportLimiter::ComputeBound);
    assert_eq!(s4.compute_fps_x10, 250);
    assert_eq!(s4.effective_fps_x10, 250);
    assert_eq!(s4.headroom_pct, -50);

    // Variable MJPEG over EthernetLan with observed_frame_bytes tracking avg & peak.
    let mut eth: McuCameraTransportBudgetMonitor<8> =
        McuCameraTransportBudgetMonitor::new(CameraTransportBudgetConfig {
            transport: CameraTransportKind::EthernetLan,
            encoding: CameraPixelEncoding::Mjpeg,
            width: 640,
            height: 480,
            target_fps_x10: 500,
            transport_bandwidth_kbps: 80_000,
            memory_bus_bandwidth_kbps: 640_000,
            display_scanout_kbps: 80_000,
        });
    let _ = eth.record(10_000, 20_000);
    let _ = eth.record(10_000, 30_000);
    let s5 = eth.snapshot();
    assert_eq!(s5.effective_frame_bytes, 25_000);
    assert_eq!(s5.peak_frame_bytes, 30_000);
    assert_eq!(s5.transport_fps_x10, 4_000);
    assert_eq!(s5.limiting_factor, CameraTransportLimiter::TargetMet);

    // Config normalization & reset preserve config and clear windows.
    eth.set_config(CameraTransportBudgetConfig {
        width: 0,
        height: 0,
        ..*eth.config()
    });
    assert_eq!(eth.config().width, 1);
    assert_eq!(eth.config().height, 1);
    eth.reset();
    assert_eq!(eth.snapshot().detector_us.samples, 0);
}

#[test]
fn dct1_lossless_roundtrip_corruption_matrix_json_and_zero_alloc() {
    let cases = [
        CameraTransportBudgetSummary {
            transport: CameraTransportKind::DirectDvp8,
            encoding: CameraPixelEncoding::Raw8,
            limiting_factor: CameraTransportLimiter::TargetMet,
            width: 320,
            height: 240,
            target_fps_x10: 500,
            transport_fps_x10: 2_604,
            memory_fps_x10: 3_500,
            compute_fps_x10: 850,
            effective_fps_x10: 850,
            headroom_pct: 70,
            transport_bandwidth_kbps: 160_000,
            net_memory_bandwidth_kbps: 430_000,
            effective_frame_bytes: 76_800,
            detector_avg_us: 11_760,
            detector_p99_us: 12_400,
            detector_max_us: 12_900,
        },
        CameraTransportBudgetSummary {
            transport: CameraTransportKind::DirectMipiCsi,
            encoding: CameraPixelEncoding::Yuv422,
            limiting_factor: CameraTransportLimiter::MemoryBusBound,
            width: 640,
            height: 480,
            target_fps_x10: 300,
            transport_fps_x10: 1_628,
            memory_fps_x10: 120,
            compute_fps_x10: 600,
            effective_fps_x10: 120,
            headroom_pct: -60,
            transport_bandwidth_kbps: 800_000,
            net_memory_bandwidth_kbps: 88_000,
            effective_frame_bytes: 614_400,
            detector_avg_us: 16_500,
            detector_p99_us: 18_100,
            detector_max_us: 19_000,
        },
        CameraTransportBudgetSummary {
            transport: CameraTransportKind::UsbFullSpeed,
            encoding: CameraPixelEncoding::Btc4,
            limiting_factor: CameraTransportLimiter::TransportBound,
            width: 640,
            height: 480,
            target_fps_x10: 300,
            transport_fps_x10: 65,
            memory_fps_x10: 1_500,
            compute_fps_x10: 700,
            effective_fps_x10: 65,
            headroom_pct: -78,
            transport_bandwidth_kbps: 8_000,
            net_memory_bandwidth_kbps: 550_000,
            effective_frame_bytes: 153_600,
            detector_avg_us: 14_200,
            detector_p99_us: 15_000,
            detector_max_us: 15_400,
        },
        CameraTransportBudgetSummary {
            transport: CameraTransportKind::UsbHighSpeed,
            encoding: CameraPixelEncoding::Mjpeg,
            limiting_factor: CameraTransportLimiter::ComputeBound,
            width: 1280,
            height: 720,
            target_fps_x10: 600,
            transport_fps_x10: 5_000,
            memory_fps_x10: 1_200,
            compute_fps_x10: 310,
            effective_fps_x10: 310,
            headroom_pct: -48,
            transport_bandwidth_kbps: 320_000,
            net_memory_bandwidth_kbps: 960_000,
            effective_frame_bytes: 80_000,
            detector_avg_us: 32_200,
            detector_p99_us: 35_000,
            detector_max_us: 36_800,
        },
        CameraTransportBudgetSummary {
            transport: CameraTransportKind::EthernetLan,
            encoding: CameraPixelEncoding::Mjpeg,
            limiting_factor: CameraTransportLimiter::TargetMet,
            width: 640,
            height: 480,
            target_fps_x10: 500,
            transport_fps_x10: 4_000,
            memory_fps_x10: 2_100,
            compute_fps_x10: 0,
            effective_fps_x10: 2_100,
            headroom_pct: 320,
            transport_bandwidth_kbps: 80_000,
            net_memory_bandwidth_kbps: 560_000,
            effective_frame_bytes: 25_000,
            detector_avg_us: 0,
            detector_p99_us: 0,
            detector_max_us: 0,
        },
    ];

    let mut wire = [0u8; DCT1_WIRE_LEN];
    for s in cases {
        assert_eq!(encode_dct1(&s, &mut wire), Ok(DCT1_WIRE_LEN));
        assert_eq!(decode_dct1(&wire), Ok(s));
    }

    let valid = cases[2];
    let mut short = [0u8; DCT1_WIRE_LEN - 1];
    assert_eq!(
        encode_dct1(&valid, &mut short),
        Err(Dct1Error::BufferTooShort)
    );
    assert_eq!(decode_dct1(&short), Err(Dct1Error::BufferTooShort));

    // Encode fail-closed validation.
    assert_eq!(
        encode_dct1(
            &CameraTransportBudgetSummary { width: 0, ..valid },
            &mut wire
        ),
        Err(Dct1Error::InvalidGeometry)
    );
    assert_eq!(
        encode_dct1(
            &CameraTransportBudgetSummary {
                headroom_pct: -101,
                ..valid
            },
            &mut wire
        ),
        Err(Dct1Error::InvalidHeadroom)
    );
    assert_eq!(
        encode_dct1(
            &CameraTransportBudgetSummary {
                detector_p99_us: valid.detector_max_us + 1,
                ..valid
            },
            &mut wire
        ),
        Err(Dct1Error::InvalidTimings)
    );
    assert_eq!(
        encode_dct1(
            &CameraTransportBudgetSummary {
                effective_fps_x10: valid.transport_fps_x10 + 1,
                ..valid
            },
            &mut wire
        ),
        Err(Dct1Error::InvalidCeilings)
    );

    // Decode corruption matrix.
    assert_eq!(encode_dct1(&valid, &mut wire), Ok(DCT1_WIRE_LEN));

    let mut bad = wire;
    bad[0] = b'Z';
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::BadMagic));

    bad = wire;
    bad[4] = 2;
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::UnsupportedVersion));

    bad = wire;
    bad[24] ^= 0x01;
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::BadCrc));

    for &(idx, bit) in &[
        (5usize, 0x80u8),
        (6, 0x01),
        (7, 0x01),
        (48, 0x01),
        (51, 0x80),
    ] {
        bad = wire;
        bad[idx] |= bit;
        patch_crc(&mut bad);
        assert_eq!(decode_dct1(&bad), Err(Dct1Error::InvalidReserved));
    }

    bad = wire;
    bad[5] = (bad[5] & !0x07) | 5;
    patch_crc(&mut bad);
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::InvalidTransport));

    bad = wire;
    let over_hr = (1_000i16 as u16).to_le_bytes();
    bad[22] = over_hr[0];
    bad[23] = over_hr[1];
    patch_crc(&mut bad);
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::InvalidHeadroom));

    bad = wire;
    bad[8] = 0;
    bad[9] = 0;
    patch_crc(&mut bad);
    assert_eq!(decode_dct1(&bad), Err(Dct1Error::InvalidGeometry));

    // Live JSON + negative headroom_pct + strictly zero `min` keys + CountingAlloc zero-heap proof.
    let mut mon: McuCameraTransportBudgetMonitor<16> =
        McuCameraTransportBudgetMonitor::new(CameraTransportBudgetConfig {
            transport: CameraTransportKind::UsbFullSpeed,
            encoding: CameraPixelEncoding::Btc4,
            width: 640,
            height: 480,
            target_fps_x10: 300,
            transport_bandwidth_kbps: 8_000,
            memory_bus_bandwidth_kbps: 640_000,
            display_scanout_kbps: 90_000,
        });

    let ((), allocs) = counted(|| {
        let _ = mon.record_sample(CameraTransportSample {
            detector_latency_us: 14_200,
            observed_frame_bytes: 0,
        });
        let _ = mon.record_sample(CameraTransportSample {
            detector_latency_us: 15_400,
            observed_frame_bytes: 0,
        });
        let snap = mon.snapshot();
        let sum = snap.summary();
        let mut w = [0u8; DCT1_WIRE_LEN];
        assert_eq!(encode_dct1(&sum, &mut w), Ok(DCT1_WIRE_LEN));
        assert_eq!(decode_dct1(&w), Ok(sum));

        let mut jbuf = [0u8; 768];
        let n = write_camera_transport_budget_json(&mut jbuf, &snap).unwrap();
        let json = core::str::from_utf8(&jbuf[..n]).unwrap();
        assert!(json.starts_with(
            "{\"endpoint\":\"/v1/bench/camera-transport\",\"transport\":\"usb_full_speed\",\"encoding\":\"btc4\",\"limiting_factor\":\"transport_bound\",\"headroom_pct\":-78,"
        ));
        assert!(json.contains("\"width\":640,\"height\":480"));
        assert!(json.contains("\"transport_fps_x10\":65"));
        assert!(json.contains("\"effective_fps_x10\":65"));
        assert!(json.contains("\"detector_us\":{\"samples\":2"));
        assert!(!json.contains("min"));
        assert_eq!(
            write_camera_transport_budget_json(&mut jbuf[..32], &snap),
            Err(WebFrameError)
        );
    });
    assert_eq!(allocs, 0);
}
