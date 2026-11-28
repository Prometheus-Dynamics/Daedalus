//! Integration tests for `#![no_std]` zero-alloc [`McuNvramRingLog`]: `32`-byte `#[repr(C)]`
//! CRC-32C [`NvramEventRecord`], circular wraparound, warm-reset recovery from retention RAM /
//! NVS flash images, torn & bit-flipped slot discarding (`corrupt_discarded`), `u32::MAX` sequence
//! wraparound, chronological `iter_recent`, zero-`core::fmt` JSON export (strictly omitting
//! `min`), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    McuNvramRingLog, NVRAM_RECORD_LEN, NvramEventKind, NvramEventRecord, NvramRecordError,
    write_nvram_ring_json, write_nvram_ring_recent_json,
};

#[test]
fn nvram_ring_wraparound_torn_recovery_chronological_iter_json_and_zero_alloc() {
    assert_eq!(core::mem::size_of::<NvramEventRecord>(), NVRAM_RECORD_LEN);
    assert_eq!(NVRAM_RECORD_LEN, 32);

    let mut ram = [0u8; 8 * NVRAM_RECORD_LEN];
    let mut json_buf = [0u8; 2048];
    let mut recent_buf = [0u8; 512];

    let ((json_len, recent_len), allocs) = counted(|| {
        let mut log = McuNvramRingLog::<8>::new();
        let kinds = [
            NvramEventKind::Boot,
            NvramEventKind::WdtStarve,
            NvramEventKind::CameraFault,
            NvramEventKind::ThermalCritical,
            NvramEventKind::OtaConfirm,
            NvramEventKind::OtaRollback,
            NvramEventKind::LinkFailover,
            NvramEventKind::CalibSaved,
            NvramEventKind::Custom,
            NvramEventKind::Boot,
        ];

        for (idx, &kind) in kinds.iter().enumerate() {
            let (slot, rec) = log.push(
                kind,
                (100 + idx) as u16,
                (idx & 0x3) as u16,
                (idx as u32 + 1) * 1_000,
                idx as u32 * 10,
                idx as u32 * 20,
            );
            assert!(rec.is_valid());
            McuNvramRingLog::<8>::write_slot_bytes(slot, &rec, &mut ram).unwrap();
        }

        // After 10 pushes into 8 slots:
        // slot 0 = seq 9, slot 1 = seq 10, slot 2 = seq 3, slot 3 = seq 4,
        // slot 4 = seq 5, slot 5 = seq 6, slot 6 = seq 7, slot 7 = seq 8.
        assert_eq!(log.len(), 8);
        assert_eq!(log.head_slot(), 2);
        assert_eq!(log.next_seq(), 11);

        // Simulate power cut mid-write on slot 2 (torn magic/partial bytes) + bit flip on slot 5.
        ram[2 * 32] = b'D';
        ram[2 * 32 + 1] = b'X';
        ram[5 * 32 + 16] ^= 0x40;

        // Warm-reset recovery from retention RAM.
        let mut recovered = McuNvramRingLog::<8>::recover_from_bytes(&ram);
        let snap = recovered.snapshot();
        assert_eq!(snap.capacity, 8);
        assert_eq!(snap.valid_count, 6);
        assert_eq!(snap.corrupt_discarded, 2);
        assert_eq!(snap.head_slot, 2);
        assert_eq!(snap.next_seq, 11);
        assert!(snap.has_records);
        assert_eq!(snap.oldest_seq, 4);
        assert_eq!(snap.newest_seq, 10);

        // Chronological order (oldest -> newest) skips torn slot 2 (seq 3) and corrupt slot 5 (seq 6).
        let mut seqs = [0u32; 8];
        let mut count = 0usize;
        for rec in recovered.iter_recent() {
            seqs[count] = rec.seq;
            count += 1;
        }
        assert_eq!(&seqs[..count], &[4, 5, 7, 8, 9, 10]);

        // Reverse chronological order.
        let mut rev = [0u32; 8];
        let mut rcount = 0usize;
        for rec in recovered.iter_newest_first() {
            rev[rcount] = rec.seq;
            rcount += 1;
        }
        assert_eq!(&rev[..rcount], &[10, 9, 8, 7, 5, 4]);
        assert_eq!(recovered.latest().unwrap().seq, 10);

        // Next push naturally overwrites the torn slot 2 with seq 11!
        let (next_slot, next_rec) = recovered.push(NvramEventKind::WdtStarve, 7, 1, 15_000, 1, 80);
        assert_eq!(next_slot, 2);
        assert_eq!(next_rec.seq, 11);
        McuNvramRingLog::<8>::write_slot_bytes(next_slot, &next_rec, &mut ram).unwrap();

        // JSON serialization (full + bounded recent + undersized buffer error).
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_nvram_ring_json(&recovered, &mut tiny),
            Err(WebFrameError)
        );
        let full_n = write_nvram_ring_json(&recovered, &mut json_buf).unwrap();
        let recent_n = write_nvram_ring_recent_json(&recovered, 2, &mut recent_buf).unwrap();
        (full_n, recent_n)
    });

    assert_eq!(allocs, 0, "McuNvramRingLog must allocate zero heap");

    let full_json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"capacity\":8,\"valid\":7,\"corrupt_discarded\":2"));
    assert!(full_json.contains("\"next_seq\":12,\"head_slot\":3"));
    assert!(full_json.contains("\"oldest_seq\":4,\"newest_seq\":11"));
    assert!(full_json.contains("\"kind\":\"thermal_critical\""));
    assert!(full_json.contains("\"kind\":\"wdt_starve\""));
    assert!(
        !full_json.contains("\"min\"") && !full_json.contains("min_"),
        "JSON must strictly omit any min keys: {full_json}"
    );

    let recent_json = core::str::from_utf8(&recent_buf[..recent_len]).unwrap();
    assert!(recent_json.contains("\"seq\":10"));
    assert!(recent_json.contains("\"seq\":11"));
    assert!(!recent_json.contains("\"seq\":4"));
}

#[test]
fn nvram_ring_erased_images_seq_wraparound_and_record_errors() {
    // Cold-boot all-0x00 RAM and all-0xFF NOR flash are clean (corrupt_discarded == 0).
    let zero_ram = [0x00u8; 4 * NVRAM_RECORD_LEN];
    let ff_flash = [0xFFu8; 4 * NVRAM_RECORD_LEN];
    for img in [&zero_ram[..], &ff_flash[..]] {
        let log = McuNvramRingLog::<4>::recover_from_bytes(img);
        assert!(log.is_empty());
        assert_eq!(log.corrupt_discarded(), 0);
        assert_eq!(log.next_seq(), 1);
        assert_eq!(log.head_slot(), 0);
    }

    // Wraparound across u32::MAX -> 0 -> 1 in a 4-slot ring.
    let mut img = [0xFFu8; 4 * NVRAM_RECORD_LEN];
    let wrap_recs = [
        NvramEventRecord::new(NvramEventKind::Boot, 1, 0, u32::MAX - 1, 10, 0, 0),
        NvramEventRecord::new(NvramEventKind::CameraFault, 2, 0, u32::MAX, 20, 0, 0),
        NvramEventRecord::new(NvramEventKind::LinkFailover, 3, 0, 0, 30, 0, 0),
        NvramEventRecord::new(NvramEventKind::CalibSaved, 4, 0, 1, 40, 0, 0),
    ];
    for (slot, rec) in wrap_recs.iter().enumerate() {
        McuNvramRingLog::<4>::write_slot_bytes(slot, rec, &mut img).unwrap();
    }
    let recovered = McuNvramRingLog::<4>::recover_from_bytes(&img);
    assert_eq!(recovered.len(), 4);
    assert_eq!(recovered.corrupt_discarded(), 0);
    assert_eq!(recovered.latest().unwrap().seq, 1);
    assert_eq!(recovered.next_seq(), 2);
    assert_eq!(recovered.head_slot(), 0);

    // Full image round-trip via write_image.
    let mut copy = [0u8; 4 * NVRAM_RECORD_LEN];
    assert_eq!(recovered.write_image(&mut copy), Ok(4 * NVRAM_RECORD_LEN));
    assert_eq!(copy, img);
    assert_eq!(
        recovered.write_image(&mut copy[..16]),
        Err(NvramRecordError::BufferTooSmall)
    );

    // Record decode error taxonomy.
    let valid_raw = wrap_recs[0].to_le_bytes();
    assert_eq!(
        NvramEventRecord::decode(&valid_raw[..31]),
        Err(NvramRecordError::InvalidLength)
    );
    assert_eq!(
        wrap_recs[0].encode(&mut [0u8; 31]),
        Err(NvramRecordError::BufferTooSmall)
    );
    assert_eq!(
        NvramEventRecord::decode(&[0u8; 32]),
        Err(NvramRecordError::ErasedSlot)
    );
    assert_eq!(
        NvramEventRecord::decode(&[0xFFu8; 32]),
        Err(NvramRecordError::ErasedSlot)
    );

    let mut bad_magic = valid_raw;
    bad_magic[0] = b'X';
    assert_eq!(
        NvramEventRecord::decode(&bad_magic),
        Err(NvramRecordError::BadMagic)
    );

    let mut bad_ver = valid_raw;
    bad_ver[2] = 9;
    assert_eq!(
        NvramEventRecord::decode(&bad_ver),
        Err(NvramRecordError::UnsupportedVersion)
    );

    let mut bad_kind = valid_raw;
    bad_kind[3] = 99;
    assert_eq!(
        NvramEventRecord::decode(&bad_kind),
        Err(NvramRecordError::InvalidKind)
    );

    let mut bad_crc = valid_raw;
    bad_crc[28] ^= 0x01;
    assert_eq!(
        NvramEventRecord::decode(&bad_crc),
        Err(NvramRecordError::BadCrc)
    );
}
