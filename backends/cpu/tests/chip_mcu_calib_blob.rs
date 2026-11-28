//! End-to-end tests for zero-alloc `#![no_std]` `McuCalibrationBlob` (`128` B LE, `"DMCA"`,
//! CRC-32C), fail-closed bit-level IEEE-754 validator, `McuCalibrationAbStore` brownout recovery,
//! and zero-`core::fmt`/zero-soft-float `/v1/cameras/{id}/calibration` JSON serialization.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    CalibrationBlobError, CalibrationSource, ConfigSlot, MCU_CALIB_BLOB_LEN, MCU_CALIB_BLOB_MAGIC,
    MCU_CALIB_BLOB_PAYLOAD_LEN, McuCalibrationAbStore, McuCalibrationBlob, McuCameraExtrinsics,
    crc32c, validate_calibration, write_calibration_json,
};

fn sample_calib(source: CalibrationSource, camera_id: u16, fx: f32) -> McuCalibrationBlob {
    McuCalibrationBlob {
        seq: 0,
        camera_id,
        source,
        flags: 0,
        width: 640,
        height: 480,
        fx,
        fy: fx + 0.5,
        cx: 320.25,
        cy: 239.75,
        k1: 0.0,
        k2: 0.0,
        p1: 0.0,
        p2: 0.0,
        k3: 0.0,
        reproj_err_milli_px: 385,
        extrinsics: McuCameraExtrinsics::IDENTITY,
    }
    .with_distortion(-0.125, 0.04, 0.000_125, -0.000_5, 0.0)
    .with_extrinsics(McuCameraExtrinsics {
        tx_mm: 120,
        ty_mm: -35,
        tz_mm: 450,
        // 90 deg yaw unit quaternion in Q15: (0, 0, sin(45)*32768, cos(45)*32768)
        qx: 0,
        qy: 0,
        qz: 23_170,
        qw: 23_170,
    })
}

fn restamp_crc(buf: &mut [u8; MCU_CALIB_BLOB_LEN]) {
    let crc = crc32c(&buf[..MCU_CALIB_BLOB_PAYLOAD_LEN]).to_le_bytes();
    buf[MCU_CALIB_BLOB_PAYLOAD_LEN..].copy_from_slice(&crc);
}

#[test]
fn calibration_ab_store_wear_leveling_brownout_recovery_json_and_zero_alloc() {
    let mut slot_a = [0xFFu8; MCU_CALIB_BLOB_LEN];
    let mut slot_b = [0xFFu8; MCU_CALIB_BLOB_LEN];
    let mut staging = [0u8; MCU_CALIB_BLOB_LEN];
    let mut json_buf = [0u8; 1024];
    let mut json_len = 0usize;
    let mut no_ext_json = [0u8; 1024];
    let mut no_ext_len = 0usize;

    let ((), allocs) = counted(|| {
        // 1) Virgin flash returns None and schedules seq=1 in slot A.
        assert_eq!(
            McuCalibrationBlob::decode(&slot_a),
            Err(CalibrationBlobError::ErasedSlot)
        );
        assert!(McuCalibrationAbStore::select_newest_valid(&slot_a, &slot_b).is_none());
        assert_eq!(
            McuCalibrationAbStore::next_write_slot(&slot_a, &slot_b),
            (ConfigSlot::A, 1)
        );

        // 2) Four alternating A/B writes covering all four CalibrationSource variants.
        let sources = [
            CalibrationSource::Factory,
            CalibrationSource::ManualPut,
            CalibrationSource::AutoSquare,
            CalibrationSource::FleetSync,
        ];
        let expected_slots = [ConfigSlot::A, ConfigSlot::B, ConfigSlot::A, ConfigSlot::B];
        for (i, (&src, &exp_slot)) in sources.iter().zip(expected_slots.iter()).enumerate() {
            let exp_seq = (i as u32) + 1;
            let blob = sample_calib(src, 1, 610.0 + (i as f32) * 3.5);
            let (target, seq, len) =
                McuCalibrationAbStore::prepare_next_write(&slot_a, &slot_b, blob, &mut staging)
                    .expect("prepare calibration write");
            assert_eq!(target, exp_slot);
            assert_eq!(seq, exp_seq);
            assert_eq!(len, MCU_CALIB_BLOB_LEN);
            assert_eq!(&staging[..4], &MCU_CALIB_BLOB_MAGIC);
            match target {
                ConfigSlot::A => slot_a.copy_from_slice(&staging),
                ConfigSlot::B => slot_b.copy_from_slice(&staging),
            }

            let sel = McuCalibrationAbStore::select_newest_valid(&slot_a, &slot_b)
                .expect("select newest calibration");
            assert_eq!(sel.active_slot, exp_slot);
            assert_eq!(sel.blob.seq, exp_seq);
            assert_eq!(sel.blob.source, src);
            assert!(!sel.fallback_used);
            let mut expected = blob;
            expected.seq = exp_seq;
            assert_eq!(sel.blob, expected);
        }

        // Now slot B holds seq=4 (`FleetSync`) and next write targets slot A (seq=5).
        let seq5_blob = sample_calib(CalibrationSource::AutoSquare, 1, 620.0);
        let (target, seq5, _) =
            McuCalibrationAbStore::prepare_next_write(&slot_a, &slot_b, seq5_blob, &mut staging)
                .expect("prepare seq 5");
        assert_eq!(target, ConfigSlot::A);
        assert_eq!(seq5, 5);

        // 3) Brownout mid-erase (slot A all 0xFF): intact slot B (seq=4) wins cleanly.
        slot_a.fill(0xFF);
        let sel_erased = McuCalibrationAbStore::select_newest_valid(&slot_a, &slot_b)
            .expect("recover B after erase");
        assert_eq!(sel_erased.active_slot, ConfigSlot::B);
        assert_eq!(sel_erased.blob.seq, 4);
        assert!(!sel_erased.fallback_used);
        assert_eq!(
            sel_erased.other_slot_error,
            Some(CalibrationBlobError::ErasedSlot)
        );

        // 4) Brownout mid-program at EVERY truncation boundary 1..=127 bytes in slot A:
        // intact slot B (seq=4) is transparently recovered every single time!
        for written in 1..MCU_CALIB_BLOB_LEN {
            let mut torn_a = [0xFFu8; MCU_CALIB_BLOB_LEN];
            torn_a[..written].copy_from_slice(&staging[..written]);
            assert_eq!(
                McuCalibrationBlob::decode(&torn_a),
                Err(CalibrationBlobError::BadCrc)
            );
            let sel = McuCalibrationAbStore::select_newest_valid(&torn_a, &slot_b)
                .expect("recover B on torn write");
            assert_eq!(sel.active_slot, ConfigSlot::B);
            assert_eq!(sel.blob.seq, 4);
            assert!(sel.fallback_used);
            assert_eq!(sel.other_slot_error, Some(CalibrationBlobError::BadCrc));
            assert_eq!(
                McuCalibrationAbStore::next_write_slot(&torn_a, &slot_b),
                (ConfigSlot::A, 5)
            );
        }

        // 5) Complete seq=5 write and serialize JSON with zero allocations.
        slot_a.copy_from_slice(&staging);
        let sel = McuCalibrationAbStore::select_newest_valid(&slot_a, &slot_b).expect("seq 5");
        assert_eq!(sel.active_slot, ConfigSlot::A);
        assert_eq!(sel.blob.seq, 5);
        json_len = sel
            .blob
            .write_calibration_json(&mut json_buf)
            .expect("write calib json");

        // Also serialize factory default (has_extrinsics == false -> `"extrinsics":null`).
        no_ext_len = write_calibration_json(&McuCalibrationBlob::DEFAULT_VGA, &mut no_ext_json)
            .expect("write default json");

        // 6) Wrap-safe seq rollover: u32::MAX (A) -> 1 (B) selects B as newer.
        let mut wrap_a = McuCalibrationBlob::DEFAULT_VGA;
        wrap_a.seq = u32::MAX;
        wrap_a.encode(&mut slot_a).unwrap();
        let (wt, ws, _) = McuCalibrationAbStore::prepare_next_write(
            &slot_a,
            &[0xFF; MCU_CALIB_BLOB_LEN],
            McuCalibrationBlob::DEFAULT_VGA,
            &mut slot_b,
        )
        .unwrap();
        assert_eq!(wt, ConfigSlot::B);
        assert_eq!(ws, 1);
        let sel_w = McuCalibrationAbStore::select_newest_valid(&slot_a, &slot_b).unwrap();
        assert_eq!(sel_w.active_slot, ConfigSlot::B);
        assert_eq!(sel_w.blob.seq, 1);
    });

    assert_eq!(allocs, 0, "calibration store/JSON must allocate zero bytes");

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"version\":1"));
    assert!(json.contains("\"seq\":5"));
    assert!(json.contains("\"camera_id\":1"));
    assert!(json.contains("\"source\":\"auto_square\""));
    assert!(json.contains("\"width\":640,\"height\":480"));
    assert!(json.contains("\"fx\":620.0,\"fy\":620.5,\"cx\":320.25,\"cy\":239.75"));
    assert!(json.contains("\"k1\":-0.125,\"k2\":0.04,\"p1\":0.000125,\"p2\":-0.0005,\"k3\":0.0"));
    assert!(json.contains("\"reproj_err_milli_px\":385"));
    assert!(json.contains("\"has_distortion\":true,\"has_extrinsics\":true"));
    assert!(json.contains("\"extrinsics\":{\"tx_mm\":120,\"ty_mm\":-35,\"tz_mm\":450,\"qx\":0,\"qy\":0,\"qz\":23170,\"qw\":23170}"));
    assert!(!json.contains("\"min\""), "must omit any min key");
    assert!(!json.contains("\"min_us\""), "must omit any min_us key");

    let def_json = core::str::from_utf8(&no_ext_json[..no_ext_len]).expect("valid utf8");
    assert!(def_json.contains("\"source\":\"factory\""));
    assert!(def_json.contains("\"has_extrinsics\":false,\"extrinsics\":null"));
}

#[test]
fn calibration_validator_is_fail_closed_and_crc32c_rejects_all_1024_bit_flips() {
    let base = sample_calib(CalibrationSource::ManualPut, 0, 620.0);
    assert_eq!(validate_calibration(&base), Ok(()));

    // Boundary principal points (0.0 and exact width/height) and equal-component Q15 unit quat pass.
    let mut edge = base;
    edge.cx = 0.0;
    edge.cy = 480.0;
    edge.extrinsics.qx = 16_384;
    edge.extrinsics.qy = 16_384;
    edge.extrinsics.qz = 16_384;
    edge.extrinsics.qw = 16_384;
    assert_eq!(validate_calibration(&edge), Ok(()));

    // Non-finite (NaN, +Inf, -Inf) rejected in intrinsics and distortion.
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut b = base;
        b.fx = bad;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::NonFiniteFloat)
        );
        let mut b = base;
        b.cx = bad;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::NonFiniteFloat)
        );
        let mut b = base;
        b.k1 = bad;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::NonFiniteFloat)
        );
        let mut b = base;
        b.k3 = bad;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::NonFiniteFloat)
        );
    }

    // fx / fy <= 0 or huge rejected.
    for bad_f in [0.0, -0.0, -500.0, 2_000_000.0] {
        let mut b = base;
        b.fx = bad_f;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::InvalidFocalLength)
        );
        let mut b = base;
        b.fy = bad_f;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::InvalidFocalLength)
        );
    }

    // Principal point outside [0, width/height] rejected.
    let mut b = base;
    b.cx = -0.1;
    assert_eq!(
        validate_calibration(&b),
        Err(CalibrationBlobError::PrincipalPointOutOfBounds)
    );
    b.cx = 640.5;
    assert_eq!(
        validate_calibration(&b),
        Err(CalibrationBlobError::PrincipalPointOutOfBounds)
    );
    let mut b = base;
    b.cy = 480.5;
    assert_eq!(
        validate_calibration(&b),
        Err(CalibrationBlobError::PrincipalPointOutOfBounds)
    );

    // Invalid dimensions, huge distortion, and non-unit quaternions rejected.
    let mut b = base;
    b.width = 0;
    assert_eq!(
        validate_calibration(&b),
        Err(CalibrationBlobError::InvalidDimensions)
    );
    let mut b = base;
    b.k2 = -150.0;
    assert_eq!(
        validate_calibration(&b),
        Err(CalibrationBlobError::InvalidDistortion)
    );
    for (qx, qy, qz, qw) in [(0, 0, 0, 0), (16_384, 0, 0, 0), (32_767, 32_767, 0, 0)] {
        let mut b = base;
        b.extrinsics.qx = qx;
        b.extrinsics.qy = qy;
        b.extrinsics.qz = qz;
        b.extrinsics.qw = qw;
        assert_eq!(
            validate_calibration(&b),
            Err(CalibrationBlobError::NonUnitQuaternion)
        );
    }

    // Encode valid blob and flip every single bit across all 128 bytes (1,024 mutations).
    let mut wire = [0u8; MCU_CALIB_BLOB_LEN];
    assert_eq!(base.encode(&mut wire).unwrap(), MCU_CALIB_BLOB_LEN);
    assert_eq!(McuCalibrationBlob::decode(&wire).unwrap(), base);
    for byte_idx in 0..MCU_CALIB_BLOB_LEN {
        for bit in 0..8u8 {
            let mut corrupted = wire;
            corrupted[byte_idx] ^= 1 << bit;
            assert_eq!(
                McuCalibrationBlob::decode(&corrupted),
                Err(CalibrationBlobError::BadCrc),
                "CRC-32C missed flip at byte {byte_idx} bit {bit}"
            );
        }
    }

    // Crafted valid-CRC frames with bad magic, version, source, or NaN fail closed.
    let mut bad_magic = wire;
    bad_magic[0] = b'Z';
    restamp_crc(&mut bad_magic);
    assert_eq!(
        McuCalibrationBlob::decode(&bad_magic),
        Err(CalibrationBlobError::BadMagic)
    );

    let mut bad_ver = wire;
    bad_ver[4..6].copy_from_slice(&9u16.to_le_bytes());
    restamp_crc(&mut bad_ver);
    assert_eq!(
        McuCalibrationBlob::decode(&bad_ver),
        Err(CalibrationBlobError::UnsupportedVersion)
    );

    let mut bad_src = wire;
    bad_src[6] = 99;
    restamp_crc(&mut bad_src);
    assert_eq!(
        McuCalibrationBlob::decode(&bad_src),
        Err(CalibrationBlobError::InvalidSource)
    );

    let mut bad_nan = wire;
    bad_nan[16..20].copy_from_slice(&f32::NAN.to_bits().to_le_bytes());
    restamp_crc(&mut bad_nan);
    assert_eq!(
        McuCalibrationBlob::decode(&bad_nan),
        Err(CalibrationBlobError::NonFiniteFloat)
    );

    assert_eq!(
        McuCalibrationBlob::decode(&wire[..127]),
        Err(CalibrationBlobError::InvalidLength)
    );
    assert_eq!(
        base.encode(&mut wire[..127]),
        Err(CalibrationBlobError::BufferTooSmall)
    );
}
