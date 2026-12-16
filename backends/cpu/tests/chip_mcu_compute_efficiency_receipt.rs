//! Integration tests for `#![no_std]` zero-alloc [`McuComputeEfficiencyReceipt`] + lossless
//! 48-byte `"DCE1"` Castagnoli CRC-32C binary wire codec:
//! - Live borrowed 2-monitor composition (`McuFlashXipBenchMonitor` + `McuDualCoreBarrierMonitor`)
//!   exercising every verdict (`Optimal / Bottlenecked / Saturated`) and all 6 canonical
//!   `primary_bottleneck_tag` values (`none / xip_bus / xip_bw / core_imb / barrier / core_sat`),
//! - Lossless 48-byte `"DCE1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidFlags`,
//!   `InvalidVerdict`, `InvalidBusMode`, `InvalidScore`, `InvalidTimings`, `InvalidTag`),
//! - Zero-`core::fmt` `/v1/runtime/compute-efficiency` JSON (`write_compute_efficiency_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BOTTLENECK_TAG_BARRIER, BOTTLENECK_TAG_CORE_IMB, BOTTLENECK_TAG_CORE_SAT, BOTTLENECK_TAG_NONE,
    BOTTLENECK_TAG_XIP_BUS, BOTTLENECK_TAG_XIP_BW, COMPUTE_EFF_MASK_ALL,
    COMPUTE_EFF_MASK_DUAL_CORE, COMPUTE_EFF_MASK_FLASH_XIP, ComputeEfficiencyInputs,
    ComputeEfficiencyReceipt, ComputeEfficiencyVerdict, DCE1_WIRE_LEN, Dce1Error,
    DualCoreBarrierConfig, FlashBusMode, FlashXipBenchConfig, McuComputeEfficiencyReceipt,
    McuDualCoreBarrierMonitor, McuFlashXipBenchMonitor, crc32c, decode_dce1, encode_dce1,
    write_compute_efficiency_receipt_json,
};

fn patch_crc(wire: &mut [u8; DCE1_WIRE_LEN]) {
    let crc = crc32c(&wire[..44]).to_le_bytes();
    wire[44] = crc[0];
    wire[45] = crc[1];
    wire[46] = crc[2];
    wire[47] = crc[3];
}

#[test]
fn compose_flash_xip_and_dual_core_across_all_verdicts_and_bottlenecks() {
    let composer = McuComputeEfficiencyReceipt::default();

    // Neither monitor supplied -> default Optimal / "none" / score 1000.
    let empty = composer.compose(&ComputeEfficiencyInputs::default());
    assert_eq!(empty.overall, ComputeEfficiencyVerdict::Optimal);
    assert_eq!(empty.active_mask, 0);
    assert_eq!(empty.compute_efficiency_score_permille, 1_000);
    assert_eq!(empty.primary_bottleneck_str(), "none");

    // 1) Healthy Quad @ 80 MHz + balanced dual-core -> Optimal / "none" / 1000.
    let mut xip: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let mut dc: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = xip.record(FlashBusMode::Quad, 80, 28_000, 40_000, 45, 120);
    let _ = dc.record(11_000, 10_600, 20_000, 350, 4);
    let xip_s = xip.snapshot();
    let dc_s = dc.snapshot();
    let opt = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: Some(&xip_s),
        dual_core: Some(&dc_s),
    });
    assert_eq!(opt.overall, ComputeEfficiencyVerdict::Optimal);
    assert_eq!(opt.active_mask, COMPUTE_EFF_MASK_ALL);
    assert_eq!(opt.compute_efficiency_score_permille, 1_000);
    assert_eq!(opt.actual_bus_mode, FlashBusMode::Quad);
    assert_eq!(opt.actual_flash_mhz, 80);
    assert_eq!(opt.xip_stall_p99_us, 120);
    assert_eq!(opt.xip_stall_max_us, 120);
    assert_eq!(opt.core0_util_p99_permille, 550);
    assert_eq!(opt.core1_util_p99_permille, 530);
    assert_eq!(opt.imbalance_max_permille, 20);
    assert_eq!(opt.barrier_wait_p99_us, 350);
    assert_eq!(opt.primary_bottleneck_tag, BOTTLENECK_TAG_NONE);

    // 2) Dual @ 40 MHz header misconfig -> Bottlenecked / "xip_bus" / 450 (1000 - 250 - 300).
    let mut xip_bus: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let _ = xip_bus.record(FlashBusMode::Dual, 40, 7_500, 36_000, 220, 920);
    let xip_bus_s = xip_bus.snapshot();
    let bus_r = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: Some(&xip_bus_s),
        dual_core: Some(&dc_s),
    });
    assert_eq!(bus_r.overall, ComputeEfficiencyVerdict::Bottlenecked);
    assert_eq!(bus_r.compute_efficiency_score_permille, 450);
    assert_eq!(bus_r.actual_bus_mode, FlashBusMode::Dual);
    assert_eq!(bus_r.actual_flash_mhz, 40);
    assert_eq!(bus_r.primary_bottleneck_tag, BOTTLENECK_TAG_XIP_BUS);
    assert_eq!(bus_r.primary_bottleneck_str(), "xip_bus");

    // 3) Quad @ 80 MHz with ext-RAM bandwidth starvation -> Bottlenecked / "xip_bw" / 700.
    let mut xip_bw: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let _ = xip_bw.record(FlashBusMode::Quad, 80, 28_000, 12_000, 45, 180);
    let xip_bw_s = xip_bw.snapshot();
    let bw_r = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: Some(&xip_bw_s),
        dual_core: None,
    });
    assert_eq!(bw_r.active_mask, COMPUTE_EFF_MASK_FLASH_XIP);
    assert_eq!(bw_r.overall, ComputeEfficiencyVerdict::Bottlenecked);
    assert_eq!(bw_r.compute_efficiency_score_permille, 700);
    assert_eq!(bw_r.primary_bottleneck_tag, BOTTLENECK_TAG_XIP_BW);

    // 4) Dual-core imbalance only -> Bottlenecked / "core_imb" / 800.
    let mut dc_imb: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = dc_imb.record(15_000, 8_000, 20_000, 300, 4);
    let dc_imb_s = dc_imb.snapshot();
    let imb_r = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: Some(&xip_s),
        dual_core: Some(&dc_imb_s),
    });
    assert_eq!(imb_r.overall, ComputeEfficiencyVerdict::Bottlenecked);
    assert_eq!(imb_r.compute_efficiency_score_permille, 800);
    assert_eq!(imb_r.primary_bottleneck_tag, BOTTLENECK_TAG_CORE_IMB);

    // 5) Inter-core barrier stall -> Bottlenecked / "barrier" / 800.
    let mut dc_bar: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = dc_bar.record(11_000, 11_000, 20_000, 2_400, 4);
    let dc_bar_s = dc_bar.snapshot();
    let bar_r = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: None,
        dual_core: Some(&dc_bar_s),
    });
    assert_eq!(bar_r.active_mask, COMPUTE_EFF_MASK_DUAL_CORE);
    assert_eq!(bar_r.overall, ComputeEfficiencyVerdict::Bottlenecked);
    assert_eq!(bar_r.primary_bottleneck_tag, BOTTLENECK_TAG_BARRIER);

    // 6) Core saturated + Dual @ 40 MHz -> Saturated / "core_sat" / 50 (1000 - 250 - 300 - 400).
    let mut dc_sat: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = dc_sat.record(19_000, 11_000, 20_000, 400, 4);
    let dc_sat_s = dc_sat.snapshot();
    let sat_r = composer.compose(&ComputeEfficiencyInputs {
        flash_xip: Some(&xip_bus_s),
        dual_core: Some(&dc_sat_s),
    });
    assert_eq!(sat_r.overall, ComputeEfficiencyVerdict::Saturated);
    assert_eq!(sat_r.compute_efficiency_score_permille, 50);
    assert_eq!(sat_r.primary_bottleneck_tag, BOTTLENECK_TAG_CORE_SAT);
}

#[test]
fn dce1_wire_codec_round_trip_corruption_matrix_json_and_zero_alloc() {
    let sample = ComputeEfficiencyReceipt {
        overall: ComputeEfficiencyVerdict::Bottlenecked,
        active_mask: COMPUTE_EFF_MASK_ALL,
        compute_efficiency_score_permille: 450,
        actual_bus_mode: FlashBusMode::Dual,
        actual_flash_mhz: 40,
        xip_stall_p99_us: 890,
        xip_stall_max_us: 1_120,
        core0_util_p99_permille: 740,
        core1_util_p99_permille: 520,
        imbalance_max_permille: 220,
        barrier_wait_p99_us: 640,
        primary_bottleneck_tag: BOTTLENECK_TAG_XIP_BUS,
    };

    // Lossless 48-byte DCE1 round-trip across all 4 bus modes & all 6 canonical tags.
    let mut wire = [0u8; DCE1_WIRE_LEN];
    for (mode, tag) in [
        (FlashBusMode::Spi, BOTTLENECK_TAG_NONE),
        (FlashBusMode::Dual, BOTTLENECK_TAG_XIP_BUS),
        (FlashBusMode::Quad, BOTTLENECK_TAG_XIP_BW),
        (FlashBusMode::Octal, BOTTLENECK_TAG_CORE_IMB),
        (FlashBusMode::Quad, BOTTLENECK_TAG_CORE_SAT),
        (FlashBusMode::Quad, BOTTLENECK_TAG_BARRIER),
    ] {
        let mut r = sample;
        r.actual_bus_mode = mode;
        r.primary_bottleneck_tag = tag;
        assert_eq!(encode_dce1(&r, &mut wire), Ok(DCE1_WIRE_LEN));
        assert_eq!(&wire[0..4], b"DCE1");
        assert_eq!(decode_dce1(&wire), Ok(r));
    }

    assert_eq!(encode_dce1(&sample, &mut wire), Ok(DCE1_WIRE_LEN));

    // Encode fail-closed checks.
    let mut short_out = [0u8; 47];
    assert_eq!(
        encode_dce1(&sample, &mut short_out),
        Err(Dce1Error::BufferTooShort)
    );
    let mut bad_r = sample;
    bad_r.active_mask = 0b100;
    assert_eq!(encode_dce1(&bad_r, &mut wire), Err(Dce1Error::InvalidFlags));
    bad_r = sample;
    bad_r.compute_efficiency_score_permille = 1_001;
    assert_eq!(encode_dce1(&bad_r, &mut wire), Err(Dce1Error::InvalidScore));
    bad_r = sample;
    bad_r.xip_stall_p99_us = bad_r.xip_stall_max_us + 1;
    assert_eq!(
        encode_dce1(&bad_r, &mut wire),
        Err(Dce1Error::InvalidTimings)
    );
    bad_r = sample;
    bad_r.primary_bottleneck_tag = *b"bogus\0\0\0";
    assert_eq!(encode_dce1(&bad_r, &mut wire), Err(Dce1Error::InvalidTag));

    // Decode fail-closed corruption matrix.
    let mut base = [0u8; DCE1_WIRE_LEN];
    encode_dce1(&sample, &mut base).unwrap();

    assert_eq!(decode_dce1(&base[..47]), Err(Dce1Error::BufferTooShort));

    let mut bad = base;
    bad[0] = b'Z';
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::BadMagic));

    bad = base;
    bad[4] = 2;
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::UnsupportedVersion));

    bad = base;
    bad[10] ^= 0xFF;
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::BadCrc));

    bad = base;
    bad[36] = 1;
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidFlags));

    bad = base;
    bad[5] = (bad[5] & !0x03) | 3;
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidVerdict));

    bad = base;
    bad[5] = (bad[5] & 0x0F) | (3 << 4);
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidBusMode));

    bad = base;
    bad[6] = 0xE9;
    bad[7] = 0x03; // 1001
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidScore));

    bad = base;
    bad[20] = 0;
    bad[21] = 0;
    bad[22] = 0;
    bad[23] = 0; // max = 0 < p99
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidTimings));

    bad = base;
    bad[28] = b'z';
    patch_crc(&mut bad);
    assert_eq!(decode_dce1(&bad), Err(Dce1Error::InvalidTag));

    // JSON serialization + zero `min` keys + WebFrameError.
    let mut json_buf = [0u8; 768];
    let n = write_compute_efficiency_receipt_json(&mut json_buf, &sample).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with(
        "{\"endpoint\":\"/v1/runtime/compute-efficiency\",\"overall\":\"bottlenecked\""
    ));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"compute_efficiency_score_permille\":450"));
    assert!(s.contains("\"actual_bus_mode\":\"dual\""));
    assert!(s.contains("\"actual_flash_mhz\":40"));
    assert!(s.contains("\"xip_stall_p99_us\":890"));
    assert!(s.contains("\"xip_stall_max_us\":1120"));
    assert!(s.contains("\"primary_bottleneck_tag\":\"xip_bus\""));
    assert!(
        !s.contains("\"min\""),
        "JSON must never contain min key: {s}"
    );
    assert!(
        !s.contains("_min\""),
        "JSON must never contain _min key: {s}"
    );

    let mut tiny = [0u8; 32];
    assert_eq!(
        write_compute_efficiency_receipt_json(&mut tiny, &sample),
        Err(WebFrameError)
    );

    // CountingAlloc zero-heap-allocation proof.
    let mut xip: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let mut dc: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = xip.record(FlashBusMode::Quad, 80, 28_000, 40_000, 45, 120);
    let _ = dc.record(11_000, 10_600, 20_000, 350, 4);
    let xip_s = xip.snapshot();
    let dc_s = dc.snapshot();
    let composer = McuComputeEfficiencyReceipt::default();
    let mut pkt = [0u8; DCE1_WIRE_LEN];
    let ((), allocs) = counted(|| {
        let r = composer.compose(&ComputeEfficiencyInputs {
            flash_xip: Some(&xip_s),
            dual_core: Some(&dc_s),
        });
        let wn = encode_dce1(&r, &mut pkt).unwrap();
        let dec = decode_dce1(&pkt[..wn]).unwrap();
        assert_eq!(dec, r);
        let jn = write_compute_efficiency_receipt_json(&mut json_buf, &dec).unwrap();
        assert!(jn > 100);
    });
    assert_eq!(allocs, 0);
}
