//! Integration tests for `#![no_std]` zero-alloc [`McuFieldDiagnosticArchive`]: `32`-byte
//! `#[repr(C)]` [`FlightFrameRecord`], circular pre+post trigger freeze on latency spikes and
//! severe alerts, `DFDA` v1 wire encode/decode with CRC-32C authentication, rolling
//! `AVG / P50 / P90 / P99 / MAX` `detect_us` / `total_us` / signed `temp_c_x10` (strictly omitting
//! `min`), zero-`core::fmt` JSON export, and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    AlertCode, ArchiveRecordOutcome, ArchiveState, ArchiveTriggerConfig, ArchiveTriggerReason,
    DEFAULT_ARCHIVE_CAP, DFDA_HEADER_LEN, DfdaError, FLIGHT_RECORD_LEN, FlightFrameRecord,
    McuFieldDiagnosticArchive, decode_dfda_v1, write_dfda_summary_json,
};

fn frame(
    seq: u32,
    detect_us: u32,
    total_us: u32,
    temp_c_x10: i16,
    alerts: u32,
) -> FlightFrameRecord {
    FlightFrameRecord {
        seq,
        uptime_ms: seq * 33,
        detect_us,
        total_us,
        fps_x10: 300,
        temp_c_x10,
        active_mode: 1,
        tag_count: 2,
        camera_fault_mask: 0,
        alert_bitmask: alerts,
        free_sram_kb: 240,
        flags: 0,
    }
}

#[test]
fn diag_archive_pre_post_freeze_dfda_roundtrip_stats_json_and_zero_alloc() {
    assert_eq!(core::mem::size_of::<FlightFrameRecord>(), FLIGHT_RECORD_LEN);
    assert_eq!(FLIGHT_RECORD_LEN, 32);
    const {
        assert!(
            DFDA_HEADER_LEN + DEFAULT_ARCHIVE_CAP * FLIGHT_RECORD_LEN < 4_096,
            "default 64-frame DFDA v1 archive must stay < 4 KiB"
        );
    }

    let cfg = ArchiveTriggerConfig {
        spike_detect_us: 25_000,
        spike_total_us: 33_333,
        post_trigger_frames: 2,
        ..ArchiveTriggerConfig::new()
    };
    let mut archive = McuFieldDiagnosticArchive::<8>::new(cfg);
    let mut wire = [0u8; DFDA_HEADER_LEN + 8 * FLIGHT_RECORD_LEN];
    let mut json_buf = [0u8; 1024];

    let ((wire_len, json_len), allocs) = counted(|| {
        // Push 10 nominal frames into 8-slot circular buffer (wraps around, retaining seq 3..=10).
        for seq in 1..=10u32 {
            assert_eq!(
                archive.record_frame(frame(seq, 10_000, 15_000, 450, 0)),
                ArchiveRecordOutcome::Recorded
            );
        }
        assert_eq!(archive.len(), 8);
        assert_eq!(archive.state(), ArchiveState::Recording);

        // Frame 11 spikes detect_us = 28_000 (> 25_000) -> arms PostTriggerCapture (2 post frames).
        assert_eq!(
            archive.record_frame(frame(11, 28_000, 32_000, 620, 0)),
            ArchiveRecordOutcome::Triggered(ArchiveTriggerReason::DetectSpike)
        );
        assert_eq!(archive.state(), ArchiveState::PostTriggerCapture);
        assert_eq!(archive.triggered_seq(), 11);

        // Post-trigger frames 12 & 13 capture aftermath and freeze archive cleanly.
        assert_eq!(
            archive.record_frame(frame(12, 12_000, 17_000, 600, 0)),
            ArchiveRecordOutcome::PostTriggerRecorded { remaining: 1 }
        );
        assert_eq!(
            archive.record_frame(frame(13, 10_000, 15_000, 580, 0)),
            ArchiveRecordOutcome::FrozeNow
        );
        assert!(archive.is_frozen());

        // Subsequent frames are ignored while frozen so pre+post window stays intact!
        assert_eq!(
            archive.record_frame(frame(14, 9_000, 14_000, 500, 0)),
            ArchiveRecordOutcome::FrozenIgnored
        );
        assert_eq!(archive.dropped_while_frozen(), 1);

        // Undersized wire buffer returns None cleanly; exact buffer encodes 16 + 8*32 = 272 bytes.
        let mut tiny_wire = [0u8; 64];
        assert_eq!(archive.encode_dfda_v1(&mut tiny_wire), None);
        let w_n = archive.encode_dfda_v1(&mut wire).unwrap();
        assert_eq!(w_n, DFDA_HEADER_LEN + 8 * FLIGHT_RECORD_LEN);

        // Fail-closed wire decode restores exact chronological pre+post frames (seq 6..=13) & summary.
        let (summary, decoded) = decode_dfda_v1::<8>(&wire[..w_n]).unwrap();
        assert_eq!(summary.version, 1);
        assert_eq!(summary.record_count, 8);
        assert!(summary.triggered);
        assert!(summary.frozen);
        assert_eq!(summary.triggered_seq, 11);
        assert_eq!(summary.peak_detect_seq, 11);
        assert_eq!(summary.peak_total_seq, 11);

        let mut seqs = [0u32; 8];
        for (i, rec) in decoded.iter_chronological().enumerate() {
            seqs[i] = rec.seq;
        }
        assert_eq!(seqs, [6, 7, 8, 9, 10, 11, 12, 13]);

        // detect_us over [10k, 10k, 10k, 10k, 10k, 28k, 12k, 10k] -> sum 100k, avg 12_500, max 28_000.
        assert_eq!(summary.detect_us.samples, 8);
        assert_eq!(summary.detect_us.avg_us, 12_500);
        assert_eq!(summary.detect_us.p50_us, 10_000);
        assert_eq!(summary.detect_us.max_us, 28_000);
        assert_eq!(summary.temp_c_x10.max_c_x10, 620);

        let mut tiny_json = [0u8; 32];
        assert_eq!(
            write_dfda_summary_json(&summary, &mut tiny_json),
            Err(WebFrameError)
        );
        let j_n = write_dfda_summary_json(&summary, &mut json_buf).unwrap();

        (w_n, j_n)
    });

    assert_eq!(
        allocs, 0,
        "McuFieldDiagnosticArchive must allocate zero heap"
    );
    assert_eq!(wire_len, 272);

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"magic\":\"DFDA\",\"version\":1,\"record_count\":8"));
    assert!(json.contains("\"triggered\":true,\"frozen\":true,\"triggered_seq\":11"));
    assert!(json.contains("\"peak_detect_seq\":11,\"peak_total_seq\":11"));
    assert!(json.contains("\"avg\":12500,\"p50\":10000"));
    assert!(
        !json.contains("\"min\"") && !json.contains("min_"),
        "DFDA summary JSON must strictly omit any min keys: {json}"
    );
}

#[test]
fn diag_archive_alert_trigger_subzero_temp_and_fail_closed_decode_errors() {
    let cfg = ArchiveTriggerConfig {
        post_trigger_frames: 0, // immediate freeze on trigger
        ..ArchiveTriggerConfig::new()
    };
    let mut archive = McuFieldDiagnosticArchive::<4>::new(cfg);

    // Sub-zero pre-trigger frame + Critical thermal alert triggers immediate freeze.
    assert_eq!(
        archive.record_frame(frame(1, 9_000, 14_000, -120, 0)),
        ArchiveRecordOutcome::Recorded
    );
    assert_eq!(
        archive.record_frame(frame(
            2,
            9_500,
            14_500,
            -40,
            AlertCode::ThermalCritical.bit()
        )),
        ArchiveRecordOutcome::Triggered(ArchiveTriggerReason::SevereAlert)
    );
    assert!(archive.is_frozen());

    let mut wire = [0u8; DFDA_HEADER_LEN + 2 * FLIGHT_RECORD_LEN];
    let n = archive.encode_dfda_v1(&mut wire).unwrap();
    assert_eq!(n, wire.len());

    let (sum, _) = decode_dfda_v1::<4>(&wire).unwrap();
    assert_eq!(sum.temp_c_x10.avg_c_x10, -80);
    assert_eq!(sum.temp_c_x10.max_c_x10, -40);
    assert_eq!(sum.combined_alert_mask, AlertCode::ThermalCritical.bit());

    // Fail-closed error taxonomy.
    assert_eq!(
        decode_dfda_v1::<4>(&wire[..10]),
        Err(DfdaError::TruncatedHeader)
    );
    assert_eq!(decode_dfda_v1::<1>(&wire), Err(DfdaError::CapacityExceeded));
    assert_eq!(
        decode_dfda_v1::<4>(&wire[..wire.len() - 1]),
        Err(DfdaError::TruncatedPayload)
    );

    let mut trailing = [0u8; DFDA_HEADER_LEN + 2 * FLIGHT_RECORD_LEN + 1];
    trailing[..wire.len()].copy_from_slice(&wire);
    assert_eq!(
        decode_dfda_v1::<4>(&trailing),
        Err(DfdaError::TrailingBytes)
    );

    let mut bad_magic = wire;
    bad_magic[0] = b'X';
    assert_eq!(decode_dfda_v1::<4>(&bad_magic), Err(DfdaError::BadMagic));

    let mut bad_ver = wire;
    bad_ver[4] = 2;
    assert_eq!(
        decode_dfda_v1::<4>(&bad_ver),
        Err(DfdaError::UnsupportedVersion)
    );

    // Header bit flip & payload bit flip both caught by streaming CRC-32C.
    let mut bad_hdr_crc = wire;
    bad_hdr_crc[8] ^= 0x01;
    assert_eq!(decode_dfda_v1::<4>(&bad_hdr_crc), Err(DfdaError::BadCrc));

    let mut bad_pay_crc = wire;
    bad_pay_crc[DFDA_HEADER_LEN + 12] ^= 0x80;
    assert_eq!(decode_dfda_v1::<4>(&bad_pay_crc), Err(DfdaError::BadCrc));

    // Unfreeze & reset restore recording cleanly.
    archive.unfreeze();
    assert!(!archive.is_frozen());
    archive.reset();
    assert!(archive.is_empty());
}
