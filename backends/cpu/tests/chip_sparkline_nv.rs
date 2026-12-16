//! Zero-alloc tests for `SampleRing<T, N>` / `SparklineRing<N>` and CRC-32C `ParamTable` NV blobs.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{SampleRing, SparklineRing, crc32c, crc32c_update};

static STATIC_SPARK: SparklineRing<64> = SparklineRing::new();
static STATIC_U32_RING: SampleRing<u32, 16> = SampleRing::new();

#[test]
fn sparkline_and_sample_ring_are_zero_alloc_ordered_and_overflow_safe() {
    assert!(STATIC_SPARK.is_empty());
    assert_eq!(STATIC_SPARK.capacity(), 64);
    assert!(STATIC_U32_RING.is_empty());

    let mut spark = SparklineRing::<5>::new();
    let mut wide = SampleRing::<u32, 4>::new();
    let mut full_out = [0u16; 8];
    let mut narrow_out = [0u16; 3];

    let ((empty_mm, empty_mean, n_full, n_narrow, mm, mean16, mean32), allocated) = counted(|| {
        let empty_mm = spark.min_max();
        let empty_mean = spark.mean_u32();

        // Push 7 samples into a 5-slot ring -> oldest 2 (10, 20) overwritten.
        for v in [10u16, 20, 300, 600, 450, 900, 150] {
            spark.push(v);
        }
        assert!(spark.is_full());
        assert_eq!(spark.len(), 5);
        assert_eq!(spark.oldest(), Some(300));
        assert_eq!(spark.latest(), Some(150));

        let n_full = spark.copy_ordered_into(&mut full_out);
        let n_narrow = spark.copy_ordered_into(&mut narrow_out);
        let mm = spark.min_max();
        let mean16 = spark.mean_u32();

        // Overflow-safe u32 mean even at u32::MAX (zero u64 division).
        wide.push(u32::MAX);
        wide.push(u32::MAX);
        wide.push(u32::MAX - 2);
        wide.push(u32::MAX - 2);
        let mean32 = wide.mean_u32();

        (empty_mm, empty_mean, n_full, n_narrow, mm, mean16, mean32)
    });

    assert_eq!(allocated, 0);
    assert_eq!(empty_mm, None);
    assert_eq!(empty_mean, 0);
    assert_eq!(n_full, 5);
    assert_eq!(&full_out[..n_full], &[300, 600, 450, 900, 150]);
    // Narrow dst gets the 3 most recent samples in chronological order!
    assert_eq!(n_narrow, 3);
    assert_eq!(&narrow_out[..n_narrow], &[450, 900, 150]);
    assert_eq!(mm, Some((150, 900)));
    // (300 + 600 + 450 + 900 + 150) / 5 = 2400 / 5 = 480.
    assert_eq!(mean16, 480);
    // Exact mean of [MAX, MAX, MAX-2, MAX-2] == MAX - 1 without overflowing u32!
    assert_eq!(mean32, u32::MAX - 1);

    let ordered: Vec<u16> = spark.iter_ordered().collect();
    assert_eq!(ordered, vec![300, 600, 450, 900, 150]);
    let reversed: Vec<u16> = spark.iter_ordered().rev().collect();
    assert_eq!(reversed, vec![150, 900, 450, 600, 300]);

    spark.clear();
    assert!(spark.is_empty());
    assert_eq!(spark.min_max(), None);

    // Zero-capacity ring never panics.
    let mut zero = SampleRing::<u16, 0>::new();
    zero.push(42);
    assert!(zero.is_empty());
    assert_eq!(zero.copy_ordered_into(&mut full_out), 0);
    assert_eq!(zero.mean_u32(), 0);
}

#[test]
fn crc32c_matches_rfc3720_castagnoli_check_vector_and_incremental_update() {
    assert_eq!(crc32c(b""), 0x0000_0000);
    // Standard RFC 3720 Castagnoli CRC-32C check value for ASCII "123456789".
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    let split = !crc32c_update(crc32c_update(0xFFFF_FFFF, b"1234"), b"56789");
    assert_eq!(split, 0xE306_9283);
}

#[cfg(feature = "chip-params")]
#[test]
fn param_table_nv_blob_persists_restores_rejects_corruption_and_stale_schema_with_zero_alloc() {
    use daedalus_cpu::chip::{
        NV_BLOB_MAGIC, NV_BLOB_VERSION, NvBlobError, ParamSpec, ParamTable, Scalar, ScalarKind,
        param_schema_hash,
    };

    const SPECS_V1: [ParamSpec; 4] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(4),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U16),
        ParamSpec::full(ScalarKind::Bool),
    ];
    // Changed max range on slot 0 -> different schema hash!
    const SPECS_V2_RANGE: [ParamSpec; 4] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(5),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::U16),
        ParamSpec::full(ScalarKind::Bool),
    ];
    // Changed type on slot 2 -> different schema hash!
    const SPECS_V2_KIND: [ParamSpec; 4] = [
        SPECS_V1[0],
        SPECS_V1[1],
        ParamSpec::full(ScalarKind::I16),
        SPECS_V1[3],
    ];
    // Different count -> different schema hash!
    const SPECS_V2_COUNT: [ParamSpec; 3] = [SPECS_V1[0], SPECS_V1[1], SPECS_V1[2]];

    let h1 = param_schema_hash(&SPECS_V1);
    assert_ne!(h1, param_schema_hash(&SPECS_V2_RANGE));
    assert_ne!(h1, param_schema_hash(&SPECS_V2_KIND));
    assert_ne!(h1, param_schema_hash(&SPECS_V2_COUNT));

    let mut live = ParamTable::new(
        &SPECS_V1,
        [
            Scalar::U8(0),
            Scalar::U8(128),
            Scalar::U16(500),
            Scalar::Bool(false),
        ],
    );
    let mut rebooted = ParamTable::new(
        &SPECS_V1,
        [
            Scalar::U8(0),
            Scalar::U8(128),
            Scalar::U16(500),
            Scalar::Bool(false),
        ],
    );
    let mut rebooted_prefix = ParamTable::new(
        &SPECS_V1,
        [
            Scalar::U8(0),
            Scalar::U8(128),
            Scalar::U16(500),
            Scalar::Bool(false),
        ],
    );
    let mut upgraded_fw = ParamTable::new(
        &SPECS_V2_RANGE,
        [
            Scalar::U8(1),
            Scalar::U8(99),
            Scalar::U16(777),
            Scalar::Bool(false),
        ],
    );

    let mut blob = [0u8; ParamTable::<4>::NV_BLOB_MAX_LEN];
    let mut flash_page = [0xFFu8; 256];

    let ((blob_len, too_small, restored, prefix_res, mismatch_res), allocated) = counted(|| {
        // Tune live parameters before reboot.
        live.set(0, 3u8).unwrap();
        live.set(1, 210u8).unwrap();
        live.set(2, 4_200u16).unwrap();
        live.set(3, true).unwrap();

        let mut tiny = [0u8; 16];
        let too_small = live.encode_nv_blob(&mut tiny);
        let blob_len = live.encode_nv_blob(&mut blob).unwrap();

        // Simulate erased flash sector holding the blob at offset 0 followed by 0xFF padding.
        flash_page[..blob_len].copy_from_slice(&blob[..blob_len]);

        // Exact restore on matching firmware succeeds and leaves dirty_mask clean.
        let restored = rebooted.apply_nv_blob(&blob[..blob_len]).unwrap();
        assert!(!rebooted.has_dirty());

        // Prefix restore straight from 0xFF-padded 256 B flash sector succeeds.
        let prefix_res = rebooted_prefix.apply_nv_blob_prefix(&flash_page).unwrap();
        assert!(!rebooted_prefix.has_dirty());

        // Upgraded firmware with different schema rejects old blob cleanly without mutating defaults.
        let mismatch_res = upgraded_fw.apply_nv_blob(&blob[..blob_len]);
        (blob_len, too_small, restored, prefix_res, mismatch_res)
    });

    assert_eq!(allocated, 0);
    assert_eq!(too_small, Err(NvBlobError::BufferTooSmall));
    assert_eq!(restored, 4);
    assert_eq!(prefix_res, (4, blob_len));
    assert_eq!(
        mismatch_res,
        Err(NvBlobError::SchemaMismatch {
            expected: upgraded_fw.schema_hash(),
            found: live.schema_hash(),
        })
    );
    // Upgraded firmware kept its defaults untouched!
    assert_eq!(upgraded_fw.get::<u8>(0), Some(1));
    assert_eq!(upgraded_fw.get::<u8>(1), Some(99));

    // Restored tables match tuned values identically.
    assert_eq!(rebooted, live);
    assert_eq!(rebooted_prefix, live);
    assert_eq!(rebooted.get::<u8>(0), Some(3));
    assert_eq!(rebooted.get::<u8>(1), Some(210));
    assert_eq!(rebooted.get::<u16>(2), Some(4_200));
    assert_eq!(rebooted.get::<bool>(3), Some(true));

    // Verify framing header bytes: magic 'DLNV', version = 1, reserved = 0.
    assert_eq!(&blob[0..4], &NV_BLOB_MAGIC);
    assert_eq!(blob[4], NV_BLOB_VERSION);
    assert_eq!(blob[5], 0);

    // Every single-byte corruption anywhere in the blob is rejected without mutating target table.
    let mut victim = ParamTable::new(
        &SPECS_V1,
        [
            Scalar::U8(0),
            Scalar::U8(10),
            Scalar::U16(20),
            Scalar::Bool(false),
        ],
    );
    for idx in 0..blob_len {
        let mut corrupt = blob;
        corrupt[idx] ^= 0x01;
        let err = victim.apply_nv_blob(&corrupt[..blob_len]).unwrap_err();
        if idx < 8 {
            assert!(matches!(err, NvBlobError::Malformed | NvBlobError::BadCrc));
        } else {
            assert_eq!(err, NvBlobError::BadCrc, "byte {idx} should trigger BadCrc");
        }
        // Atomic: victim table never partially mutated!
        assert_eq!(victim.get::<u8>(1), Some(10));
        assert_eq!(victim.get::<u16>(2), Some(20));
    }

    // Erased all-0xFF flash sector is cleanly ignored as Malformed.
    let erased = [0xFFu8; 64];
    assert_eq!(
        victim.apply_nv_blob_prefix(&erased),
        Err(NvBlobError::Malformed)
    );
    // Exact apply rejects trailing garbage byte.
    let mut with_extra = blob[..blob_len].to_vec();
    with_extra.push(0xFF);
    assert_eq!(
        victim.apply_nv_blob(&with_extra),
        Err(NvBlobError::Malformed)
    );
}
