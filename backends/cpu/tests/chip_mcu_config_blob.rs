//! End-to-end tests for zero-alloc `#![no_std]` `McuConfigBlob` (`128` B LE, `"DMCF"`, CRC-32C)
//! and `McuConfigAbStore` wear-leveled power-fail-safe A/B persistence.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    ConfigBlobError, ConfigSlot, MCU_CONFIG_BLOB_LEN, MCU_CONFIG_BLOB_MAGIC,
    MCU_CONFIG_BLOB_PAYLOAD_LEN, McuCameraDefaults, McuConfigAbStore, McuConfigBlob,
    McuFrameBudgetConfig, McuFrameBudgetGuard, McuPinholeCalib, McuPipelineBank, McuPipelineConfig,
    crc32c,
};

fn sample_blob(active_slot: u8, fps: u16, exposure_us: u32, tag_size_mm: u16) -> McuConfigBlob {
    McuConfigBlob {
        flags: 0x0003,
        generation: 0,
        active_slot,
        pipeline: McuPipelineConfig {
            enabled: true,
            dictionary: 1,
            tag_size_mm,
            min_perimeter_permille: 45,
            ar_cubes_max: 8,
            preview_quality: 80,
        },
        calibration: McuPinholeCalib {
            width: 800,
            height: 600,
            fx_x10: 7_850,
            fy_x10: 7_840,
            cx_x10: 4_012,
            cy_x10: 2_985,
        },
        camera: McuCameraDefaults {
            ae_enable: false,
            exposure_us,
            gain_q8: 384,
            target_fps: fps,
        },
        budget: McuFrameBudgetConfig::from_target_fps(fps, 2_500).with_safety_margin(400),
    }
}

#[test]
fn config_blob_ab_store_wear_leveling_power_fail_recovery_and_zero_alloc() {
    let mut slot_a = [0xFFu8; MCU_CONFIG_BLOB_LEN];
    let mut slot_b = [0xFFu8; MCU_CONFIG_BLOB_LEN];
    let mut staging = [0u8; MCU_CONFIG_BLOB_LEN];
    let mut json_buf = [0u8; 1024];
    let mut json_len = 0usize;

    let bank = McuPipelineBank::default_profiles();
    let mut budget_guard = McuFrameBudgetGuard::for_30fps();

    let ((), allocs) = counted(|| {
        // 1) Virgin erased flash: no valid slot, first write targets A with generation 1.
        assert_eq!(
            McuConfigBlob::decode(&slot_a),
            Err(ConfigBlobError::ErasedSlot)
        );
        assert!(McuConfigAbStore::select_newest_valid(&slot_a, &slot_b).is_none());
        assert_eq!(
            McuConfigAbStore::next_write_slot(&slot_a, &slot_b),
            (ConfigSlot::A, 1)
        );

        // 2) Six alternating wear-leveled atomic writes (A -> B -> A -> B -> A -> B).
        let expected_slots = [
            ConfigSlot::A,
            ConfigSlot::B,
            ConfigSlot::A,
            ConfigSlot::B,
            ConfigSlot::A,
            ConfigSlot::B,
        ];
        for (step, &expected_slot) in expected_slots.iter().enumerate() {
            let gen_expected = (step as u32) + 1;
            let blob = sample_blob(
                (step % 4) as u8,
                if step % 2 == 0 { 30 } else { 60 },
                5_000 + (step as u32) * 500,
                150 + (step as u16) * 5,
            );
            let (target, generation, len) =
                McuConfigAbStore::prepare_next_write(&slot_a, &slot_b, blob, &mut staging)
                    .expect("prepare write");
            assert_eq!(target, expected_slot);
            assert_eq!(generation, gen_expected);
            assert_eq!(len, MCU_CONFIG_BLOB_LEN);
            assert_eq!(&staging[..4], &MCU_CONFIG_BLOB_MAGIC);
            match target {
                ConfigSlot::A => slot_a.copy_from_slice(&staging),
                ConfigSlot::B => slot_b.copy_from_slice(&staging),
            }

            let sel =
                McuConfigAbStore::select_newest_valid(&slot_a, &slot_b).expect("select newest");
            assert_eq!(sel.active_slot, expected_slot);
            assert_eq!(sel.blob.generation, gen_expected);
            assert!(!sel.fallback_used);
            assert_eq!(sel.blob.exposure_us_check(), 5_000 + (step as u32) * 500);
        }

        // Now B holds generation 6 (newest valid) and next write targets A (gen 7).
        let gen7_blob = sample_blob(2, 60, 12_000, 180);
        let (target, gen7, _) =
            McuConfigAbStore::prepare_next_write(&slot_a, &slot_b, gen7_blob, &mut staging)
                .expect("prepare gen 7");
        assert_eq!(target, ConfigSlot::A);
        assert_eq!(gen7, 7);

        // 3) Power cut right after erasing slot A (all 0xFF): B (gen 6) survives cleanly.
        slot_a.fill(0xFF);
        let sel_erased =
            McuConfigAbStore::select_newest_valid(&slot_a, &slot_b).expect("recover B on erase");
        assert_eq!(sel_erased.active_slot, ConfigSlot::B);
        assert_eq!(sel_erased.blob.generation, 6);
        assert!(!sel_erased.fallback_used);
        assert_eq!(
            sel_erased.other_slot_error,
            Some(ConfigBlobError::ErasedSlot)
        );

        // 4) Power cut at EVERY possible mid-program torn-write boundary (1..=127 bytes written
        // into erased slot A): slot A is rejected and B (gen 6) is transparently recovered!
        for written in 1..MCU_CONFIG_BLOB_LEN {
            let mut torn_a = [0xFFu8; MCU_CONFIG_BLOB_LEN];
            torn_a[..written].copy_from_slice(&staging[..written]);
            assert_eq!(McuConfigBlob::decode(&torn_a), Err(ConfigBlobError::BadCrc));

            let sel = McuConfigAbStore::select_newest_valid(&torn_a, &slot_b)
                .expect("transparently fall back to slot B");
            assert_eq!(sel.active_slot, ConfigSlot::B);
            assert_eq!(sel.blob.generation, 6);
            assert!(sel.fallback_used);
            assert_eq!(sel.other_slot_error, Some(ConfigBlobError::BadCrc));
            // Next write still targets damaged slot A so surviving slot B is never overwritten!
            assert_eq!(
                McuConfigAbStore::next_write_slot(&torn_a, &slot_b),
                (ConfigSlot::A, 7)
            );
        }

        // 5) Complete gen 7 write into slot A, apply to runtime bank & budget, export JSON.
        slot_a.copy_from_slice(&staging);
        let sel = McuConfigAbStore::select_newest_valid(&slot_a, &slot_b).expect("gen 7 active");
        assert_eq!(sel.active_slot, ConfigSlot::A);
        assert_eq!(sel.blob.generation, 7);
        assert!(!sel.fallback_used);
        sel.blob.apply_to_runtime(&bank, &mut budget_guard);
        assert_eq!(bank.active_slot(), Some(2));
        assert_eq!(bank.slot(2).unwrap().config.load().1.tag_size_mm, 180);
        assert_eq!(budget_guard.config().frame_deadline_us, 16_666);

        json_len = sel
            .blob
            .write_json_no_std(&mut json_buf)
            .expect("config blob json");

        // 6) Wrap-safe generation rollover: u32::MAX (A) -> 1 (B) selects B as newer.
        let mut wrap_a = sample_blob(0, 30, 8_000, 165);
        wrap_a.generation = u32::MAX;
        wrap_a.encode(&mut slot_a).unwrap();
        let (wrap_target, wrap_next_gen, _) = McuConfigAbStore::prepare_next_write(
            &slot_a,
            &[0xFF; 128],
            sample_blob(1, 60, 4_000, 165),
            &mut slot_b,
        )
        .unwrap();
        assert_eq!(wrap_target, ConfigSlot::B);
        assert_eq!(wrap_next_gen, 1);
        let sel_wrap =
            McuConfigAbStore::select_newest_valid(&slot_a, &slot_b).expect("wrap selection");
        assert_eq!(sel_wrap.active_slot, ConfigSlot::B);
        assert_eq!(sel_wrap.blob.generation, 1);
    });

    assert_eq!(allocs, 0, "McuConfigBlob/AbStore must allocate zero bytes");

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("utf8 json");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"version\":1"));
    assert!(json.contains("\"generation\":7"));
    assert!(json.contains("\"active_slot\":2"));
    assert!(json.contains("\"fx_x10\":7850"));
    assert!(json.contains("\"exposure_us\":12000"));
    assert!(json.contains("\"frame_deadline_us\":16666"));
}

trait ExposureHelper {
    fn exposure_us_check(&self) -> u32;
}
impl ExposureHelper for McuConfigBlob {
    fn exposure_us_check(&self) -> u32 {
        self.camera.exposure_us
    }
}

fn restamp_crc(buf: &mut [u8; MCU_CONFIG_BLOB_LEN]) {
    let crc = crc32c(&buf[..MCU_CONFIG_BLOB_PAYLOAD_LEN]).to_le_bytes();
    buf[MCU_CONFIG_BLOB_PAYLOAD_LEN..].copy_from_slice(&crc);
}

#[test]
fn config_blob_rejects_every_single_bit_flip_across_all_128_bytes_and_bad_headers() {
    let mut blob = sample_blob(1, 30, 9_500, 165);
    blob.generation = 42;
    let mut wire = [0u8; MCU_CONFIG_BLOB_LEN];
    assert_eq!(blob.encode(&mut wire).unwrap(), MCU_CONFIG_BLOB_LEN);
    assert_eq!(McuConfigBlob::decode(&wire).unwrap(), blob);

    // Every single bit flip across all 128 bytes (1,024 mutations) must fail CRC-32C.
    for byte_idx in 0..MCU_CONFIG_BLOB_LEN {
        for bit in 0..8u8 {
            let mut mutated = wire;
            mutated[byte_idx] ^= 1 << bit;
            assert_eq!(
                McuConfigBlob::decode(&mutated),
                Err(ConfigBlobError::BadCrc),
                "CRC-32C missed single-bit flip at byte {byte_idx} bit {bit}"
            );
        }
    }

    // Crafted valid-CRC frames with invalid magic, version, or field values fail explicitly.
    let mut bad_magic = wire;
    bad_magic[0] = b'X';
    restamp_crc(&mut bad_magic);
    assert_eq!(
        McuConfigBlob::decode(&bad_magic),
        Err(ConfigBlobError::BadMagic)
    );

    let mut bad_ver = wire;
    bad_ver[4..6].copy_from_slice(&2u16.to_le_bytes());
    restamp_crc(&mut bad_ver);
    assert_eq!(
        McuConfigBlob::decode(&bad_ver),
        Err(ConfigBlobError::UnsupportedVersion)
    );

    let mut bad_bool = wire;
    bad_bool[13] = 2; // pipeline.enabled not 0/1
    restamp_crc(&mut bad_bool);
    assert_eq!(
        McuConfigBlob::decode(&bad_bool),
        Err(ConfigBlobError::InvalidField)
    );

    let mut bad_fps = blob;
    bad_fps.camera.target_fps = 0;
    assert_eq!(
        bad_fps.encode(&mut wire),
        Err(ConfigBlobError::InvalidField)
    );

    let mut bad_calib = blob;
    bad_calib.calibration.fx_x10 = 0;
    assert_eq!(
        bad_calib.encode(&mut wire),
        Err(ConfigBlobError::InvalidField)
    );

    // Wrong lengths & undersized encode buffer fail cleanly.
    assert_eq!(
        McuConfigBlob::decode(&wire[..127]),
        Err(ConfigBlobError::InvalidLength)
    );
    assert_eq!(
        blob.encode(&mut wire[..127]),
        Err(ConfigBlobError::BufferTooSmall)
    );
}
