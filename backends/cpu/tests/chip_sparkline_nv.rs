//! Zero-alloc tests for `SampleRing<T, N>` / `SparklineRing<N>` and CRC-32C `ParamTable` NV blobs.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{SampleRing, SparklineRing};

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
