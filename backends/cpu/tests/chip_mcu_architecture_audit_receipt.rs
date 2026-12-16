//! Integration tests for `#![no_std]` zero-alloc [`McuArchitectureAuditReceipt`] + lossless
//! 48-byte `"DAA1"` Castagnoli CRC-32C binary wire codec:
//! - Live borrowed 3-monitor composition (`McuFlashXipBenchMonitor` + `McuMemoryTierBudgetMonitor`
//!   + `McuDualCoreBarrierMonitor`) across `Optimal / Bottlenecked / Faulted` and partial subsets,
//! - Lossless 48-byte `"DAA1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidMask`,
//!   `InvalidVerdict`, `InvalidCounts`, `InvalidScore`, `InvalidTag`),
//! - Zero-`core::fmt` `/v1/platform/arch-audit` JSON (`write_architecture_audit_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ARCH_MASK_ALL, ARCH_MASK_DUAL_CORE, ARCH_MASK_MEM_TIER, ARCH_MASK_XIP, ARCH_TAG_DUAL_CORE,
    ARCH_TAG_MEM_TIER, ARCH_TAG_NONE, ARCH_TAG_XIP, ArchitectureAuditInputs,
    ArchitectureAuditReceipt, ArchitectureAuditVerdict, DAA1_WIRE_LEN, Daa1Error,
    DualCoreBarrierConfig, FlashBusMode, FlashXipBenchConfig, McuArchitectureAuditReceipt,
    McuDualCoreBarrierMonitor, McuFlashXipBenchMonitor, McuMemoryTierBudgetMonitor,
    MemoryTierBudgetConfig, crc32c, decode_daa1, encode_daa1,
    write_architecture_audit_receipt_json,
};

fn patch_crc(wire: &mut [u8; DAA1_WIRE_LEN]) {
    let crc = crc32c(&wire[..44]).to_le_bytes();
    wire[44] = crc[0];
    wire[45] = crc[1];
    wire[46] = crc[2];
    wire[47] = crc[3];
}

#[test]
fn compose_three_arch_monitors_across_optimal_bottlenecked_faulted_and_subsets() {
    let composer = McuArchitectureAuditReceipt::default();

    // Empty inputs -> Optimal / "none" / score 1000.
    let empty = composer.compose(&ArchitectureAuditInputs::default());
    assert_eq!(empty.overall, ArchitectureAuditVerdict::Optimal);
    assert_eq!(empty.active_monitor_mask, 0);
    assert_eq!(empty.arch_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");

    // 3 healthy monitors.
    let mut xip: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let mut mem: McuMemoryTierBudgetMonitor<8> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    let mut dc: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = xip.record(FlashBusMode::Quad, 80, 28_000, 40_000, 45, 110);
    let _ = mem.record(512 * 1024, 20 * 1024, 12 * 1024 * 1024, 0, 0);
    let _ = dc.record(11_000, 10_600, 20_000, 350, 4);

    let xs = xip.snapshot();
    let ms = mem.snapshot();
    let ds = dc.snapshot();
    let opt = composer.compose(&ArchitectureAuditInputs {
        xip: Some(&xs),
        memory_tiers: Some(&ms),
        dual_core: Some(&ds),
    });
    assert_eq!(opt.overall, ArchitectureAuditVerdict::Optimal);
    assert_eq!(opt.active_monitor_mask, ARCH_MASK_ALL);
    assert_eq!(opt.optimal_count, 3);
    assert_eq!(opt.bottlenecked_count, 0);
    assert_eq!(opt.faulted_count, 0);
    assert_eq!(opt.arch_score_permille, 1_000);
    assert_eq!(opt.worst_monitor_tag, ARCH_TAG_NONE);
    assert_eq!(opt.actual_bus_mode, FlashBusMode::Quad);
    assert_eq!(opt.actual_flash_mhz, 80);
    assert_eq!(opt.hot_iram_text_bytes, 20 * 1024);
    assert_eq!(opt.total_ext_spills, 0);
    assert_eq!(opt.max_abs_heap_delta_bytes, 0);
    assert_eq!(opt.imbalance_max_permille, 20);
    assert_eq!(opt.xip_stall_p99_us, 110);

    // Bottlenecked via mem_tier spill -> Bottlenecked / "mem_tier" / 800.
    let mut mem_spill: McuMemoryTierBudgetMonitor<8> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    let _ = mem_spill.record(520 * 1024, 12 * 1024, 12 * 1024 * 1024, 0, 3);
    let ms_sp = mem_spill.snapshot();
    let bot = composer.compose(&ArchitectureAuditInputs {
        xip: Some(&xs),
        memory_tiers: Some(&ms_sp),
        dual_core: Some(&ds),
    });
    assert_eq!(bot.overall, ArchitectureAuditVerdict::Bottlenecked);
    assert_eq!(bot.optimal_count, 2);
    assert_eq!(bot.bottlenecked_count, 1);
    assert_eq!(bot.faulted_count, 0);
    assert_eq!(bot.arch_score_permille, 800);
    assert_eq!(bot.worst_monitor_tag, ARCH_TAG_MEM_TIER);
    assert_eq!(bot.total_ext_spills, 3);

    // Faulted via Dual @ 40 MHz XIP bandwidth bottleneck + mem_tier spill -> Faulted / "xip" / 350.
    let mut xip_bad: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let _ = xip_bad.record(FlashBusMode::Dual, 40, 7_500, 36_000, 220, 920);
    let xs_bad = xip_bad.snapshot();
    let flt = composer.compose(&ArchitectureAuditInputs {
        xip: Some(&xs_bad),
        memory_tiers: Some(&ms_sp),
        dual_core: Some(&ds),
    });
    assert_eq!(flt.overall, ArchitectureAuditVerdict::Faulted);
    assert_eq!(flt.optimal_count, 1);
    assert_eq!(flt.bottlenecked_count, 1);
    assert_eq!(flt.faulted_count, 1);
    assert_eq!(flt.arch_score_permille, 350);
    assert_eq!(flt.worst_monitor_tag, ARCH_TAG_XIP);
    assert_eq!(flt.actual_bus_mode, FlashBusMode::Dual);
    assert_eq!(flt.actual_flash_mhz, 40);
    assert_eq!(flt.xip_stall_p99_us, 920);

    // Partial subsets set exact bitmasks.
    let x_only = composer.compose(&ArchitectureAuditInputs {
        xip: Some(&xs_bad),
        memory_tiers: None,
        dual_core: None,
    });
    assert_eq!(x_only.active_monitor_mask, ARCH_MASK_XIP);
    assert_eq!(x_only.faulted_count, 1);

    let m_only = composer.compose(&ArchitectureAuditInputs {
        xip: None,
        memory_tiers: Some(&ms_sp),
        dual_core: None,
    });
    assert_eq!(m_only.active_monitor_mask, ARCH_MASK_MEM_TIER);
    assert_eq!(m_only.bottlenecked_count, 1);

    let mut dc_sat: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = dc_sat.record(19_000, 10_000, 20_000, 1_800, 6);
    let ds_sat = dc_sat.snapshot();
    let d_only = composer.compose(&ArchitectureAuditInputs {
        xip: None,
        memory_tiers: None,
        dual_core: Some(&ds_sat),
    });
    assert_eq!(d_only.active_monitor_mask, ARCH_MASK_DUAL_CORE);
    assert_eq!(d_only.faulted_count, 1);
    assert_eq!(d_only.worst_monitor_tag, ARCH_TAG_DUAL_CORE);
}

#[test]
fn daa1_wire_codec_round_trip_corruption_matrix_json_and_zero_alloc() {
    let base_r = ArchitectureAuditReceipt {
        overall: ArchitectureAuditVerdict::Faulted,
        active_monitor_mask: ARCH_MASK_ALL,
        optimal_count: 1,
        bottlenecked_count: 1,
        faulted_count: 1,
        arch_score_permille: 350,
        worst_monitor_tag: ARCH_TAG_XIP,
        actual_bus_mode: FlashBusMode::Dual,
        actual_flash_mhz: 40,
        hot_iram_text_bytes: 12 * 1024,
        total_ext_spills: 3,
        max_abs_heap_delta_bytes: 512,
        imbalance_max_permille: 220,
        xip_stall_p99_us: 920,
    };

    // Lossless 48-byte DAA1 round-trip across all 4 bus modes & all 4 tags.
    let mut wire = [0u8; DAA1_WIRE_LEN];
    for (overall, o, b, f, mode, tag) in [
        (
            ArchitectureAuditVerdict::Optimal,
            3,
            0,
            0,
            FlashBusMode::Spi,
            ARCH_TAG_NONE,
        ),
        (
            ArchitectureAuditVerdict::Bottlenecked,
            2,
            1,
            0,
            FlashBusMode::Dual,
            ARCH_TAG_MEM_TIER,
        ),
        (
            ArchitectureAuditVerdict::Faulted,
            1,
            1,
            1,
            FlashBusMode::Quad,
            ARCH_TAG_XIP,
        ),
        (
            ArchitectureAuditVerdict::Faulted,
            0,
            0,
            3,
            FlashBusMode::Octal,
            ARCH_TAG_DUAL_CORE,
        ),
    ] {
        let mut r = base_r;
        r.overall = overall;
        r.optimal_count = o;
        r.bottlenecked_count = b;
        r.faulted_count = f;
        r.actual_bus_mode = mode;
        r.worst_monitor_tag = tag;
        assert_eq!(encode_daa1(&r, &mut wire), Ok(DAA1_WIRE_LEN));
        assert_eq!(&wire[0..4], b"DAA1");
        assert_eq!(decode_daa1(&wire), Ok(r));
    }

    // Encode fail-closed checks.
    let mut short_out = [0u8; 47];
    assert_eq!(
        encode_daa1(&base_r, &mut short_out),
        Err(Daa1Error::BufferTooShort)
    );
    let mut bad_r = base_r;
    bad_r.active_monitor_mask = 0x08;
    assert_eq!(encode_daa1(&bad_r, &mut wire), Err(Daa1Error::InvalidMask));
    bad_r = base_r;
    bad_r.optimal_count = 2;
    assert_eq!(
        encode_daa1(&bad_r, &mut wire),
        Err(Daa1Error::InvalidCounts)
    );
    bad_r = base_r;
    bad_r.arch_score_permille = 1_001;
    assert_eq!(encode_daa1(&bad_r, &mut wire), Err(Daa1Error::InvalidScore));
    bad_r = base_r;
    bad_r.worst_monitor_tag = *b"bogus\0\0\0";
    assert_eq!(encode_daa1(&bad_r, &mut wire), Err(Daa1Error::InvalidTag));

    // Decode fail-closed corruption matrix.
    let mut base = [0u8; DAA1_WIRE_LEN];
    encode_daa1(&base_r, &mut base).unwrap();

    assert_eq!(decode_daa1(&base[..47]), Err(Daa1Error::BufferTooShort));

    let mut bad = base;
    bad[0] = b'X';
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::BadMagic));

    bad = base;
    bad[4] = 9;
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::UnsupportedVersion));

    bad = base;
    bad[14] ^= 0x01;
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::BadCrc));

    bad = base;
    bad[5] |= 0x80;
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidMask));

    bad = base;
    bad[6] |= 0x40;
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidMask));

    bad = base;
    bad[7] = 1;
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidMask));

    bad = base;
    bad[38] = 1;
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidMask));

    bad = base;
    bad[5] = (bad[5] & !0x03) | 3;
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidVerdict));

    bad = base;
    bad[6] = 3; // optimal=3 vs overall=Faulted
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidCounts));

    bad = base;
    bad[8] = 0xE9;
    bad[9] = 0x03; // 1001
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidScore));

    bad = base;
    bad[30] = b'z';
    patch_crc(&mut bad);
    assert_eq!(decode_daa1(&bad), Err(Daa1Error::InvalidTag));

    // JSON serialization + zero `min` keys + WebFrameError.
    let mut json_buf = [0u8; 768];
    let n = write_architecture_audit_receipt_json(&mut json_buf, &base_r).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/platform/arch-audit\",\"overall\":\"faulted\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"active_monitor_mask\":7"));
    assert!(s.contains("\"arch_score_permille\":350"));
    assert!(s.contains("\"worst_monitor_tag\":\"xip\""));
    assert!(s.contains("\"actual_bus_mode\":\"dual\""));
    assert!(s.contains("\"actual_flash_mhz\":40"));
    assert!(s.contains("\"hot_iram_text_bytes\":12288"));
    assert!(s.contains("\"total_ext_spills\":3"));
    assert!(s.contains("\"max_abs_heap_delta_bytes\":512"));
    assert!(s.contains("\"imbalance_max_permille\":220"));
    assert!(s.contains("\"xip_stall_p99_us\":920"));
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
        write_architecture_audit_receipt_json(&mut tiny, &base_r),
        Err(WebFrameError)
    );

    // CountingAlloc zero-heap-allocation proof across live 3-monitor compose + DAA1 + JSON.
    let mut xip: McuFlashXipBenchMonitor<8> =
        McuFlashXipBenchMonitor::new(FlashXipBenchConfig::new());
    let mut mem: McuMemoryTierBudgetMonitor<8> =
        McuMemoryTierBudgetMonitor::new(MemoryTierBudgetConfig::new());
    let mut dc: McuDualCoreBarrierMonitor<8> =
        McuDualCoreBarrierMonitor::new(DualCoreBarrierConfig::new());
    let _ = xip.record(FlashBusMode::Quad, 80, 28_000, 40_000, 45, 110);
    let _ = mem.record(512 * 1024, 20 * 1024, 12 * 1024 * 1024, 0, 0);
    let _ = dc.record(11_000, 10_600, 20_000, 350, 4);
    let xs = xip.snapshot();
    let ms = mem.snapshot();
    let ds = dc.snapshot();
    let composer = McuArchitectureAuditReceipt::default();
    let mut pkt = [0u8; DAA1_WIRE_LEN];
    let ((), allocs) = counted(|| {
        let r = composer.compose(&ArchitectureAuditInputs {
            xip: Some(&xs),
            memory_tiers: Some(&ms),
            dual_core: Some(&ds),
        });
        let wn = encode_daa1(&r, &mut pkt).unwrap();
        let dec = decode_daa1(&pkt[..wn]).unwrap();
        assert_eq!(dec, r);
        let jn = write_architecture_audit_receipt_json(&mut json_buf, &dec).unwrap();
        assert!(jn > 100);
    });
    assert_eq!(allocs, 0);
}
