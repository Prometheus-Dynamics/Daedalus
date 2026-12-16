//! Integration tests for `#![no_std]` zero-alloc [`McuResolutionScalingMonitor`] + lossless
//! 56-byte `"DRS1"` Castagnoli CRC-32C binary wire codec:
//! - Multi-tier tracking vs full-search latency distributions (`AVG / P50 / P90 / P99 / MAX` +
//!   `lifetime_max`, strictly zero `min`), out-of-order tier registration, `us_per_kpix` and
//!   `scaling_ratio_x100` pure-integer scaling math, and all 5 [`ResolutionBottleneck`] classes,
//! - Lossless 56-byte `"DRS1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidReserved`,
//!   `InvalidBottleneck`, `InvalidPermille`, `InvalidGeometry`),
//! - Zero-`core::fmt` `/v1/bench/resolution-scaling` JSON (`write_resolution_scaling_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DRS1_WIRE_LEN, Drs1Error, McuResolutionScalingMonitor, ResolutionBottleneck,
    ResolutionScalingConfig, ResolutionScalingError, ResolutionScalingSummary,
    ResolutionTierSample, compute_scaling_ratio_x100, compute_us_per_kpix, crc32c, decode_drs1,
    encode_drs1, write_resolution_scaling_json,
};

fn patch_crc(wire: &mut [u8; DRS1_WIRE_LEN]) {
    let crc = crc32c(&wire[..52]).to_le_bytes();
    wire[52] = crc[0];
    wire[53] = crc[1];
    wire[54] = crc[2];
    wire[55] = crc[3];
}

#[test]
fn multi_tier_resolution_scaling_stats_and_all_five_bottlenecks() {
    // Empty monitor -> Balanced, 0 tiers, ratio 0.
    let mut mon: McuResolutionScalingMonitor<4, 16> = McuResolutionScalingMonitor::default();
    let empty = mon.snapshot();
    assert_eq!(empty.tier_count, 0);
    assert_eq!(empty.active_tiers().len(), 0);
    assert_eq!(empty.summary.bottleneck, ResolutionBottleneck::Balanced);
    assert_eq!(empty.summary.scaling_ratio_x100, 0);

    // Zero geometry rejected.
    assert_eq!(
        mon.record(ResolutionTierSample {
            width: 0,
            height: 240,
            ..ResolutionTierSample::default()
        }),
        Err(ResolutionScalingError::InvalidGeometry)
    );
    assert_eq!(
        mon.record(ResolutionTierSample {
            width: 320,
            height: 0,
            ..ResolutionTierSample::default()
        }),
        Err(ResolutionScalingError::InvalidGeometry)
    );

    // Out-of-order tier registration: 640x480 first, then 160x120, then 320x240.
    // All scaling linearly at ~100 us/kpix -> Balanced.
    for i in 0..8u32 {
        // 640x480 = 307,200 px -> ~30,720 us tracking (~100 us/kpix), ~61,440 us full search.
        assert_eq!(
            mon.record(ResolutionTierSample {
                width: 640,
                height: 480,
                is_full_search: false,
                latency_us: 30_400 + i * 100,
                frame_period_us: 33_333,
                internal_ram_bytes: 180 * 1024,
                external_ram_bytes: 0,
                cpu_util_permille: 650,
                xip_stall_permille: 60,
                bus_util_permille: 300,
            }),
            Ok(0)
        );
    }
    assert_eq!(
        mon.record(ResolutionTierSample {
            width: 640,
            height: 480,
            is_full_search: true,
            latency_us: 62_000,
            frame_period_us: 62_000,
            internal_ram_bytes: 196 * 1024,
            external_ram_bytes: 0,
            cpu_util_permille: 700,
            xip_stall_permille: 80,
            bus_util_permille: 310,
        }),
        Ok(0)
    );

    // 160x120 = 19,200 px -> ~1,920 us tracking (~100 us/kpix).
    for _ in 0..4 {
        assert_eq!(
            mon.record(ResolutionTierSample {
                width: 160,
                height: 120,
                is_full_search: false,
                latency_us: 1_920,
                frame_period_us: 10_000,
                internal_ram_bytes: 48 * 1024,
                external_ram_bytes: 0,
                cpu_util_permille: 220,
                xip_stall_permille: 20,
                bus_util_permille: 120,
            }),
            Ok(1)
        );
    }

    // 320x240 = 76,800 px -> ~7,680 us tracking (~100 us/kpix).
    assert_eq!(
        mon.record(ResolutionTierSample {
            width: 320,
            height: 240,
            is_full_search: false,
            latency_us: 7_680,
            frame_period_us: 16_667,
            internal_ram_bytes: 96 * 1024,
            external_ram_bytes: 0,
            cpu_util_permille: 420,
            xip_stall_permille: 40,
            bus_util_permille: 200,
        }),
        Ok(2)
    );

    let snap = mon.snapshot();
    assert_eq!(snap.tier_count, 3);
    assert_eq!(snap.summary.tier_count, 3);
    assert_eq!(snap.summary.bottleneck, ResolutionBottleneck::Balanced);
    assert_eq!(snap.summary.lowest_width, 160);
    assert_eq!(snap.summary.lowest_height, 120);
    assert_eq!(snap.summary.highest_width, 640);
    assert_eq!(snap.summary.highest_height, 480);
    assert_eq!(snap.summary.lowest_fps_x10, 1_000);
    assert_eq!(snap.summary.lowest_us_per_kpix, 100);
    assert_eq!(snap.summary.highest_us_per_kpix, 100);
    assert_eq!(snap.summary.scaling_ratio_x100, 100);
    assert_eq!(snap.summary.highest_full_search_p99_us, 62_000);

    // Check exact monotonic percentiles on 640x480 tracking_us (30_400 ..= 31_100).
    let hi = &snap.tiers[0];
    assert_eq!(hi.tracking_us.samples, 8);
    assert!(hi.tracking_us.p50 <= hi.tracking_us.p90);
    assert!(hi.tracking_us.p90 <= hi.tracking_us.p99);
    assert!(hi.tracking_us.p99 <= hi.tracking_us.max);
    assert_eq!(hi.tracking_us.max, 31_100);
    assert_eq!(hi.tracking_us.lifetime_max, 31_100);
    assert_eq!(hi.peak_internal_ram_bytes, 196 * 1024);

    // Capacity overflow check on MAX_TIERS = 2.
    let mut small: McuResolutionScalingMonitor<2, 8> = McuResolutionScalingMonitor::default();
    assert_eq!(
        small.record(ResolutionTierSample {
            width: 160,
            height: 120,
            latency_us: 1_920,
            ..ResolutionTierSample::default()
        }),
        Ok(0)
    );
    // Single tier -> scaling_ratio_x100 == 100.
    assert_eq!(small.snapshot().summary.scaling_ratio_x100, 100);
    assert_eq!(
        small.record(ResolutionTierSample {
            width: 320,
            height: 240,
            latency_us: 7_680,
            ..ResolutionTierSample::default()
        }),
        Ok(1)
    );
    assert_eq!(
        small.record(ResolutionTierSample {
            width: 640,
            height: 480,
            latency_us: 30_720,
            ..ResolutionTierSample::default()
        }),
        Err(ResolutionScalingError::TooManyTiers)
    );

    // 2. XipFlashBound
    let mut m_xip: McuResolutionScalingMonitor<2, 8> = McuResolutionScalingMonitor::default();
    let _ = m_xip.record(ResolutionTierSample {
        width: 160,
        height: 120,
        latency_us: 1_920,
        cpu_util_permille: 400,
        xip_stall_permille: 50,
        bus_util_permille: 150,
        ..ResolutionTierSample::default()
    });
    let _ = m_xip.record(ResolutionTierSample {
        width: 640,
        height: 480,
        latency_us: 45_000,
        cpu_util_permille: 750,
        xip_stall_permille: 320,
        bus_util_permille: 200,
        ..ResolutionTierSample::default()
    });
    assert_eq!(
        m_xip.snapshot().summary.bottleneck,
        ResolutionBottleneck::XipFlashBound
    );

    // 3. DisplayBusBound
    let mut m_bus: McuResolutionScalingMonitor<2, 8> = McuResolutionScalingMonitor::default();
    let _ = m_bus.record(ResolutionTierSample {
        width: 160,
        height: 120,
        latency_us: 1_920,
        bus_util_permille: 200,
        ..ResolutionTierSample::default()
    });
    let _ = m_bus.record(ResolutionTierSample {
        width: 640,
        height: 480,
        latency_us: 32_000,
        cpu_util_permille: 600,
        xip_stall_permille: 40,
        bus_util_permille: 880,
        ..ResolutionTierSample::default()
    });
    assert_eq!(
        m_bus.snapshot().summary.bottleneck,
        ResolutionBottleneck::DisplayBusBound
    );

    // 4. PsramBandwidthBound (super-linear scaling with external RAM active)
    let mut m_psram: McuResolutionScalingMonitor<2, 8> = McuResolutionScalingMonitor::default();
    let _ = m_psram.record(ResolutionTierSample {
        width: 160,
        height: 120,
        latency_us: 1_920,
        internal_ram_bytes: 40 * 1024,
        external_ram_bytes: 0,
        cpu_util_permille: 300,
        ..ResolutionTierSample::default()
    });
    let _ = m_psram.record(ResolutionTierSample {
        width: 640,
        height: 480,
        latency_us: 49_152, // 160 us/kpix -> scaling_ratio_x100 = 160 >= 135
        internal_ram_bytes: 128 * 1024,
        external_ram_bytes: 200 * 1024,
        cpu_util_permille: 700,
        xip_stall_permille: 50,
        bus_util_permille: 300,
        ..ResolutionTierSample::default()
    });
    let ps_snap = m_psram.snapshot();
    assert_eq!(
        ps_snap.summary.bottleneck,
        ResolutionBottleneck::PsramBandwidthBound
    );
    assert_eq!(ps_snap.summary.scaling_ratio_x100, 160);

    // 5. CpuComputeBound
    let mut m_cpu: McuResolutionScalingMonitor<2, 8> =
        McuResolutionScalingMonitor::new(ResolutionScalingConfig::new());
    let _ = m_cpu.record(ResolutionTierSample {
        width: 160,
        height: 120,
        latency_us: 1_920,
        cpu_util_permille: 400,
        ..ResolutionTierSample::default()
    });
    let _ = m_cpu.record(ResolutionTierSample {
        width: 640,
        height: 480,
        latency_us: 30_720,
        internal_ram_bytes: 160 * 1024,
        external_ram_bytes: 0,
        cpu_util_permille: 920,
        xip_stall_permille: 40,
        bus_util_permille: 250,
        ..ResolutionTierSample::default()
    });
    assert_eq!(
        m_cpu.snapshot().summary.bottleneck,
        ResolutionBottleneck::CpuComputeBound
    );

    // Reset clears tiers while keeping config.
    let custom_cfg = ResolutionScalingConfig {
        cpu_bound_permille: 900,
        ..ResolutionScalingConfig::new()
    };
    m_cpu.set_config(custom_cfg);
    m_cpu.reset();
    assert_eq!(m_cpu.tier_count(), 0);
    assert_eq!(m_cpu.config().cpu_bound_permille, 900);

    // Pure-integer helper edge cases (no overflow, no div64).
    assert_eq!(compute_us_per_kpix(0, 19_200), 0);
    assert_eq!(compute_us_per_kpix(10_000, 0), 0);
    assert_eq!(compute_us_per_kpix(10_000_000, 1_000_000), 10_000);
    assert_eq!(compute_scaling_ratio_x100(0, 0), 100);
    assert_eq!(compute_scaling_ratio_x100(0, 50), u16::MAX);
    assert_eq!(compute_scaling_ratio_x100(100, 175), 175);
}

#[test]
fn drs1_lossless_roundtrip_corruption_matrix_json_and_zero_alloc() {
    let cases = [
        ResolutionScalingSummary::default(),
        ResolutionScalingSummary {
            bottleneck: ResolutionBottleneck::Balanced,
            tier_count: 3,
            scaling_ratio_x100: 102,
            lowest_width: 160,
            lowest_height: 120,
            highest_width: 640,
            highest_height: 480,
            lowest_fps_x10: 1_000,
            highest_fps_x10: 300,
            lowest_us_per_kpix: 98,
            highest_us_per_kpix: 100,
            highest_tracking_p99_us: 31_200,
            highest_full_search_p99_us: 64_500,
            highest_external_ram_bytes: 0,
            highest_cpu_util_permille: 640,
            highest_xip_stall_permille: 45,
            highest_bus_util_permille: 220,
        },
        ResolutionScalingSummary {
            bottleneck: ResolutionBottleneck::XipFlashBound,
            tier_count: 2,
            scaling_ratio_x100: 148,
            lowest_width: 160,
            lowest_height: 120,
            highest_width: 640,
            highest_height: 480,
            lowest_fps_x10: 950,
            highest_fps_x10: 185,
            lowest_us_per_kpix: 110,
            highest_us_per_kpix: 163,
            highest_tracking_p99_us: 51_400,
            highest_full_search_p99_us: 102_000,
            highest_external_ram_bytes: 0,
            highest_cpu_util_permille: 720,
            highest_xip_stall_permille: 340,
            highest_bus_util_permille: 180,
        },
        ResolutionScalingSummary {
            bottleneck: ResolutionBottleneck::PsramBandwidthBound,
            tier_count: 4,
            scaling_ratio_x100: 185,
            lowest_width: 160,
            lowest_height: 120,
            highest_width: 1280,
            highest_height: 960,
            lowest_fps_x10: 1_200,
            highest_fps_x10: 145,
            lowest_us_per_kpix: 80,
            highest_us_per_kpix: 148,
            highest_tracking_p99_us: 68_900,
            highest_full_search_p99_us: 138_200,
            highest_external_ram_bytes: 2 * 1024 * 1024,
            highest_cpu_util_permille: 690,
            highest_xip_stall_permille: 55,
            highest_bus_util_permille: 310,
        },
        ResolutionScalingSummary {
            bottleneck: ResolutionBottleneck::CpuComputeBound,
            tier_count: 2,
            scaling_ratio_x100: 105,
            lowest_width: 160,
            lowest_height: 120,
            highest_width: 320,
            highest_height: 240,
            lowest_fps_x10: 800,
            highest_fps_x10: 210,
            lowest_us_per_kpix: 200,
            highest_us_per_kpix: 210,
            highest_tracking_p99_us: 16_800,
            highest_full_search_p99_us: 34_000,
            highest_external_ram_bytes: 0,
            highest_cpu_util_permille: 940,
            highest_xip_stall_permille: 60,
            highest_bus_util_permille: 190,
        },
        ResolutionScalingSummary {
            bottleneck: ResolutionBottleneck::DisplayBusBound,
            tier_count: 2,
            scaling_ratio_x100: 112,
            lowest_width: 160,
            lowest_height: 120,
            highest_width: 480,
            highest_height: 320,
            lowest_fps_x10: 900,
            highest_fps_x10: 240,
            lowest_us_per_kpix: 95,
            highest_us_per_kpix: 106,
            highest_tracking_p99_us: 17_200,
            highest_full_search_p99_us: 36_400,
            highest_external_ram_bytes: 0,
            highest_cpu_util_permille: 520,
            highest_xip_stall_permille: 30,
            highest_bus_util_permille: 910,
        },
    ];

    let mut wire = [0u8; DRS1_WIRE_LEN];
    for s in cases {
        assert_eq!(encode_drs1(&s, &mut wire), Ok(DRS1_WIRE_LEN));
        assert_eq!(decode_drs1(&wire), Ok(s));
    }

    let valid = cases[3];
    let mut short = [0u8; DRS1_WIRE_LEN - 1];
    assert_eq!(
        encode_drs1(&valid, &mut short),
        Err(Drs1Error::BufferTooShort)
    );
    assert_eq!(decode_drs1(&short), Err(Drs1Error::BufferTooShort));

    // Encode fail-closed checks.
    assert_eq!(
        encode_drs1(
            &ResolutionScalingSummary {
                highest_cpu_util_permille: 1_001,
                ..valid
            },
            &mut wire
        ),
        Err(Drs1Error::InvalidPermille)
    );
    assert_eq!(
        encode_drs1(
            &ResolutionScalingSummary {
                lowest_width: 1920,
                lowest_height: 1080,
                ..valid
            },
            &mut wire
        ),
        Err(Drs1Error::InvalidGeometry)
    );
    assert_eq!(
        encode_drs1(
            &ResolutionScalingSummary {
                tier_count: 0,
                ..valid
            },
            &mut wire
        ),
        Err(Drs1Error::InvalidGeometry)
    );

    // Decode corruption matrix.
    assert_eq!(encode_drs1(&valid, &mut wire), Ok(DRS1_WIRE_LEN));

    let mut bad = wire;
    bad[0] = b'X';
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::BadMagic));

    bad = wire;
    bad[4] = 9;
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::UnsupportedVersion));

    bad = wire;
    bad[32] ^= 0x01;
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::BadCrc));

    for idx in [7usize, 48, 51] {
        bad = wire;
        bad[idx] = 0x01;
        patch_crc(&mut bad);
        assert_eq!(decode_drs1(&bad), Err(Drs1Error::InvalidReserved));
    }

    bad = wire;
    bad[5] = 5;
    patch_crc(&mut bad);
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::InvalidBottleneck));

    bad = wire;
    let over = 1_001u16.to_le_bytes();
    bad[24] = over[0];
    bad[25] = over[1];
    patch_crc(&mut bad);
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::InvalidPermille));

    bad = wire;
    bad[10] = 0;
    bad[11] = 0;
    patch_crc(&mut bad);
    assert_eq!(decode_drs1(&bad), Err(Drs1Error::InvalidGeometry));

    // Live JSON + strictly zero `min` keys + CountingAlloc zero-heap proof.
    let mut mon: McuResolutionScalingMonitor<4, 16> = McuResolutionScalingMonitor::default();
    let ((), allocs) = counted(|| {
        let _ = mon
            .record(ResolutionTierSample {
                width: 160,
                height: 120,
                is_full_search: false,
                latency_us: 1_920,
                frame_period_us: 10_000,
                internal_ram_bytes: 48 * 1024,
                external_ram_bytes: 0,
                cpu_util_permille: 250,
                xip_stall_permille: 20,
                bus_util_permille: 120,
            })
            .unwrap();
        let _ = mon
            .record(ResolutionTierSample {
                width: 640,
                height: 480,
                is_full_search: false,
                latency_us: 49_152,
                frame_period_us: 50_000,
                internal_ram_bytes: 160 * 1024,
                external_ram_bytes: 300 * 1024,
                cpu_util_permille: 680,
                xip_stall_permille: 40,
                bus_util_permille: 260,
            })
            .unwrap();
        let _ = mon
            .record(ResolutionTierSample {
                width: 640,
                height: 480,
                is_full_search: true,
                latency_us: 95_000,
                frame_period_us: 95_000,
                internal_ram_bytes: 176 * 1024,
                external_ram_bytes: 320 * 1024,
                cpu_util_permille: 720,
                xip_stall_permille: 50,
                bus_util_permille: 280,
            })
            .unwrap();

        let snap = mon.snapshot();
        let mut w = [0u8; DRS1_WIRE_LEN];
        assert_eq!(encode_drs1(&snap.summary, &mut w), Ok(DRS1_WIRE_LEN));
        assert_eq!(decode_drs1(&w), Ok(snap.summary));

        let mut jbuf = [0u8; 2048];
        let n = write_resolution_scaling_json(&mut jbuf, &snap).unwrap();
        let json = core::str::from_utf8(&jbuf[..n]).unwrap();
        assert!(json.starts_with(
            "{\"endpoint\":\"/v1/bench/resolution-scaling\",\"bottleneck\":\"psram_bandwidth_bound\","
        ));
        assert!(json.contains("\"tier_count\":2"));
        assert!(json.contains("\"scaling_ratio_x100\":160"));
        assert!(json.contains("\"lowest_width\":160,\"lowest_height\":120"));
        assert!(json.contains("\"highest_width\":640,\"highest_height\":480"));
        assert!(json.contains("\"tracking_us\":{\"samples\":1"));
        assert!(json.contains("\"full_search_us\":{\"samples\":1"));
        assert!(!json.contains("min"));
        assert_eq!(
            write_resolution_scaling_json(&mut jbuf[..32], &snap),
            Err(WebFrameError)
        );
    });
    assert_eq!(allocs, 0);
}
