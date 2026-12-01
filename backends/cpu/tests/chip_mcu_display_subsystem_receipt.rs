//! Integration tests for `#![no_std]` zero-alloc [`McuDisplaySubsystemReceipt`] + lossless
//! 48-byte `"DDP1"` Castagnoli CRC-32C binary wire codec:
//! - Live borrowed 3-monitor composition (`McuDisplayPipelineMonitor` + `McuDsiDisplayPhyMonitor`
//!   + `McuSpiLcdDmaMonitor`) across `Clean / Degraded / Faulted`, partial subsets, and tie-breaks,
//! - Lossless 48-byte `"DDP1"` encode/decode round-trip + complete fail-closed corruption matrix
//!   (`BufferTooShort`, `BadMagic`, `UnsupportedVersion`, `BadCrc`, `InvalidMask`,
//!   `InvalidVerdict`, `InvalidCounts`, `InvalidScore`, `InvalidTag`),
//! - Zero-`core::fmt` `/v1/display/health-receipt` JSON (`write_display_subsystem_receipt_json`,
//!   `WebFrameError`, strictly zero `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    DDP1_WIRE_LEN, DISPLAY_MASK_ALL, DISPLAY_MASK_DSI_PHY, DISPLAY_MASK_PIPELINE,
    DISPLAY_MASK_SPI_DMA, DISPLAY_TAG_DSI_PHY, DISPLAY_TAG_NONE, DISPLAY_TAG_PIPELINE,
    DISPLAY_TAG_SPI_DMA, Ddp1Error, DisplayCommitSample, DisplayPipelineConfig,
    DisplaySubsystemInputs, DisplaySubsystemReceipt, DisplaySubsystemVerdict, DsiDisplayPhyConfig,
    McuDisplayPipelineMonitor, McuDisplaySubsystemReceipt, McuDsiDisplayPhyMonitor,
    McuSpiLcdDmaMonitor, SpiLcdDmaConfig, crc32c, decode_ddp1, encode_ddp1,
    write_display_subsystem_receipt_json,
};

fn patch_crc(wire: &mut [u8; DDP1_WIRE_LEN]) {
    let crc = crc32c(&wire[..44]).to_le_bytes();
    wire[44] = crc[0];
    wire[45] = crc[1];
    wire[46] = crc[2];
    wire[47] = crc[3];
}

#[test]
fn compose_three_display_monitors_across_clean_degraded_faulted_and_subsets() {
    let composer = McuDisplaySubsystemReceipt::default();

    // Empty inputs -> Clean / "none" / score 1000.
    let empty = composer.compose(&DisplaySubsystemInputs::default());
    assert_eq!(empty.overall, DisplaySubsystemVerdict::Clean);
    assert_eq!(empty.active_monitor_mask, 0);
    assert_eq!(empty.display_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");

    // Build 3 live clean monitors.
    let pcfg = DisplayPipelineConfig {
        window_samples: 4,
        ..DisplayPipelineConfig::default()
    };
    let mut pipe: McuDisplayPipelineMonitor = McuDisplayPipelineMonitor::new(pcfg);
    for i in 0..4u32 {
        let _ = pipe.record_commit(DisplayCommitSample::smooth(
            2_000,
            6_000,
            100_000,
            100 + i * 16,
        ));
    }
    let mut dsi: McuDsiDisplayPhyMonitor<8> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    for _ in 0..4 {
        let _ = dsi.record(6_500, 0, 0, 80_000);
    }
    let mut spi: McuSpiLcdDmaMonitor<8> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    for _ in 0..4 {
        let _ = spi.record(11_500, 500, 110_080, 80);
    }

    let ps = pipe.snapshot();
    let ds = dsi.snapshot();
    let ss = spi.snapshot();
    let clean = composer.compose(&DisplaySubsystemInputs {
        pipeline: Some(&ps),
        dsi_phy: Some(&ds),
        spi_dma: Some(&ss),
    });
    assert_eq!(clean.overall, DisplaySubsystemVerdict::Clean);
    assert_eq!(clean.active_monitor_mask, DISPLAY_MASK_ALL);
    assert_eq!(clean.clean_count, 3);
    assert_eq!(clean.degraded_count, 0);
    assert_eq!(clean.faulted_count, 0);
    assert_eq!(clean.display_score_permille, 1_000);
    assert_eq!(clean.worst_monitor_tag, DISPLAY_TAG_NONE);
    assert_eq!(clean.total_underruns, 0);
    assert_eq!(clean.total_tear_events, 0);
    assert_eq!(clean.worst_commit_or_wait_p99_us, 11_500);
    assert_eq!(clean.spi_overlap_permille, 957);

    // Degrade spi_dma (CPU stalled) -> Degraded / "spi_dma" / 800.
    let mut spi_deg: McuSpiLcdDmaMonitor<8> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    let _ = spi_deg.record(12_000, 3_200, 110_080, 80);
    let s_deg = spi_deg.snapshot();
    let deg = composer.compose(&DisplaySubsystemInputs {
        pipeline: Some(&ps),
        dsi_phy: Some(&ds),
        spi_dma: Some(&s_deg),
    });
    assert_eq!(deg.overall, DisplaySubsystemVerdict::Degraded);
    assert_eq!(deg.clean_count, 2);
    assert_eq!(deg.degraded_count, 1);
    assert_eq!(deg.faulted_count, 0);
    assert_eq!(deg.display_score_permille, 800);
    assert_eq!(deg.worst_monitor_tag, DISPLAY_TAG_SPI_DMA);

    // Fault dsi_phy (underrun + tear) -> Faulted / "dsi_phy" / 350 (1000 - 450 - 200).
    let mut dsi_flt: McuDsiDisplayPhyMonitor<8> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    let _ = dsi_flt.record(13_400, 2, 3, 80_000);
    let d_flt = dsi_flt.snapshot();
    let flt = composer.compose(&DisplaySubsystemInputs {
        pipeline: Some(&ps),
        dsi_phy: Some(&d_flt),
        spi_dma: Some(&s_deg),
    });
    assert_eq!(flt.overall, DisplaySubsystemVerdict::Faulted);
    assert_eq!(flt.clean_count, 1);
    assert_eq!(flt.degraded_count, 1);
    assert_eq!(flt.faulted_count, 1);
    assert_eq!(flt.display_score_permille, 350);
    assert_eq!(flt.worst_monitor_tag, DISPLAY_TAG_DSI_PHY);
    assert_eq!(flt.total_underruns, 2);
    assert_eq!(flt.total_tear_events, 3);
    assert_eq!(flt.worst_commit_or_wait_p99_us, 13_400);

    // Partial subsets set exact bitmasks.
    let p_only = composer.compose(&DisplaySubsystemInputs {
        pipeline: Some(&ps),
        dsi_phy: None,
        spi_dma: None,
    });
    assert_eq!(p_only.active_monitor_mask, DISPLAY_MASK_PIPELINE);
    assert_eq!(p_only.clean_count, 1);

    let d_only = composer.compose(&DisplaySubsystemInputs {
        pipeline: None,
        dsi_phy: Some(&d_flt),
        spi_dma: None,
    });
    assert_eq!(d_only.active_monitor_mask, DISPLAY_MASK_DSI_PHY);
    assert_eq!(d_only.faulted_count, 1);

    let s_only = composer.compose(&DisplaySubsystemInputs {
        pipeline: None,
        dsi_phy: None,
        spi_dma: Some(&s_deg),
    });
    assert_eq!(s_only.active_monitor_mask, DISPLAY_MASK_SPI_DMA);
    assert_eq!(s_only.degraded_count, 1);
}

#[test]
fn ddp1_wire_codec_round_trip_corruption_matrix_json_and_zero_alloc() {
    let base_r = DisplaySubsystemReceipt {
        overall: DisplaySubsystemVerdict::Faulted,
        active_monitor_mask: DISPLAY_MASK_ALL,
        clean_count: 1,
        degraded_count: 1,
        faulted_count: 1,
        display_score_permille: 350,
        worst_monitor_tag: DISPLAY_TAG_DSI_PHY,
        total_underruns: 2,
        total_tear_events: 3,
        worst_commit_or_wait_p99_us: 13_400,
        spi_overlap_permille: 733,
    };

    // Lossless 48-byte DDP1 round-trip across all 4 tags & verdicts.
    let mut wire = [0u8; DDP1_WIRE_LEN];
    for (overall, c, d, f, tag) in [
        (DisplaySubsystemVerdict::Clean, 3, 0, 0, DISPLAY_TAG_NONE),
        (
            DisplaySubsystemVerdict::Degraded,
            2,
            1,
            0,
            DISPLAY_TAG_SPI_DMA,
        ),
        (
            DisplaySubsystemVerdict::Faulted,
            1,
            1,
            1,
            DISPLAY_TAG_DSI_PHY,
        ),
        (
            DisplaySubsystemVerdict::Faulted,
            0,
            0,
            3,
            DISPLAY_TAG_PIPELINE,
        ),
    ] {
        let mut r = base_r;
        r.overall = overall;
        r.clean_count = c;
        r.degraded_count = d;
        r.faulted_count = f;
        r.worst_monitor_tag = tag;
        assert_eq!(encode_ddp1(&r, &mut wire), Ok(DDP1_WIRE_LEN));
        assert_eq!(&wire[0..4], b"DDP1");
        assert_eq!(decode_ddp1(&wire), Ok(r));
    }

    // Encode fail-closed checks.
    let mut short_out = [0u8; 47];
    assert_eq!(
        encode_ddp1(&base_r, &mut short_out),
        Err(Ddp1Error::BufferTooShort)
    );
    let mut bad_r = base_r;
    bad_r.active_monitor_mask = 0x08;
    assert_eq!(encode_ddp1(&bad_r, &mut wire), Err(Ddp1Error::InvalidMask));
    bad_r = base_r;
    bad_r.clean_count = 2; // sum 4 != popcount(0x07) = 3
    assert_eq!(
        encode_ddp1(&bad_r, &mut wire),
        Err(Ddp1Error::InvalidCounts)
    );
    bad_r = base_r;
    bad_r.display_score_permille = 1_001;
    assert_eq!(encode_ddp1(&bad_r, &mut wire), Err(Ddp1Error::InvalidScore));
    bad_r = base_r;
    bad_r.worst_monitor_tag = *b"bogus\0\0\0";
    assert_eq!(encode_ddp1(&bad_r, &mut wire), Err(Ddp1Error::InvalidTag));

    // Decode fail-closed corruption matrix.
    let mut base = [0u8; DDP1_WIRE_LEN];
    encode_ddp1(&base_r, &mut base).unwrap();

    assert_eq!(decode_ddp1(&base[..47]), Err(Ddp1Error::BufferTooShort));

    let mut bad = base;
    bad[0] = b'X';
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::BadMagic));

    bad = base;
    bad[4] = 9;
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::UnsupportedVersion));

    bad = base;
    bad[12] ^= 0x01;
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::BadCrc));

    bad = base;
    bad[5] = 3;
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidVerdict));

    bad = base;
    bad[6] = 0x08;
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidMask));

    bad = base;
    bad[7] |= 0x40;
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidMask));

    bad = base;
    bad[32] = 1;
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidMask));

    bad = base;
    bad[7] = 3; // clean=3, degraded=0, faulted=0 vs overall=Faulted
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidCounts));

    bad = base;
    bad[8] = 0xE9;
    bad[9] = 0x03; // 1001
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidScore));

    bad = base;
    bad[24] = b'z';
    patch_crc(&mut bad);
    assert_eq!(decode_ddp1(&bad), Err(Ddp1Error::InvalidTag));

    // JSON serialization + zero `min` keys + WebFrameError.
    let mut json_buf = [0u8; 768];
    let n = write_display_subsystem_receipt_json(&mut json_buf, &base_r).unwrap();
    let s = core::str::from_utf8(&json_buf[..n]).unwrap();
    assert!(s.starts_with("{\"endpoint\":\"/v1/display/health-receipt\",\"overall\":\"faulted\""));
    assert!(s.ends_with('}'));
    assert!(s.contains("\"active_monitor_mask\":7"));
    assert!(s.contains("\"display_score_permille\":350"));
    assert!(s.contains("\"worst_monitor_tag\":\"dsi_phy\""));
    assert!(s.contains("\"total_underruns\":2"));
    assert!(s.contains("\"total_tear_events\":3"));
    assert!(s.contains("\"worst_commit_or_wait_p99_us\":13400"));
    assert!(s.contains("\"spi_overlap_permille\":733"));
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
        write_display_subsystem_receipt_json(&mut tiny, &base_r),
        Err(WebFrameError)
    );

    // CountingAlloc zero-heap-allocation proof across live 3-monitor compose + DDP1 + JSON.
    let pcfg = DisplayPipelineConfig {
        window_samples: 2,
        ..DisplayPipelineConfig::default()
    };
    let mut pipe: McuDisplayPipelineMonitor = McuDisplayPipelineMonitor::new(pcfg);
    let _ = pipe.record_commit(DisplayCommitSample::smooth(2_000, 6_000, 100_000, 100));
    let mut dsi: McuDsiDisplayPhyMonitor<8> =
        McuDsiDisplayPhyMonitor::new(DsiDisplayPhyConfig::new());
    let _ = dsi.record(6_500, 0, 0, 80_000);
    let mut spi: McuSpiLcdDmaMonitor<8> = McuSpiLcdDmaMonitor::new(SpiLcdDmaConfig::new());
    let _ = spi.record(11_500, 500, 110_080, 80);
    let ps = pipe.snapshot();
    let ds = dsi.snapshot();
    let ss = spi.snapshot();
    let composer = McuDisplaySubsystemReceipt::default();
    let mut pkt = [0u8; DDP1_WIRE_LEN];
    let ((), allocs) = counted(|| {
        let r = composer.compose(&DisplaySubsystemInputs {
            pipeline: Some(&ps),
            dsi_phy: Some(&ds),
            spi_dma: Some(&ss),
        });
        let wn = encode_ddp1(&r, &mut pkt).unwrap();
        let dec = decode_ddp1(&pkt[..wn]).unwrap();
        assert_eq!(dec, r);
        let jn = write_display_subsystem_receipt_json(&mut json_buf, &dec).unwrap();
        assert!(jn > 100);
    });
    assert_eq!(allocs, 0);
}
