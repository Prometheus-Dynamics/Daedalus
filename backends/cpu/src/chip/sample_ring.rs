//! Zero-alloc fixed-capacity scrolling sample ring ([`SampleRing`] / [`SparklineRing`]) for
//! live bare-metal sparkline graphs (FPS, latency, CPU load) with pure 32-bit integer statistics.

/// Scalar sample types supported by [`SampleRing::new`] with a `const` zero value.
pub trait SampleValue: Copy {
    const ZERO: Self;
}

impl SampleValue for u8 {
    const ZERO: Self = 0;
}

impl SampleValue for u16 {
    const ZERO: Self = 0;
}

impl SampleValue for u32 {
    const ZERO: Self = 0;
}

impl SampleValue for i16 {
    const ZERO: Self = 0;
}

impl SampleValue for i32 {
    const ZERO: Self = 0;
}

/// Convenience alias for compact 16-bit scrolling sparkline buffers (`2 * N` bytes of sample
/// storage; e.g. `SparklineRing<64>` stores 64 samples in ~140 B RAM).
pub type SparklineRing<const N: usize> = SampleRing<u16, N>;

/// Zero-alloc fixed-capacity overwriting ring buffer of `T` samples (`const fn` constructible
/// for `static` storage).
///
/// Pushing when full overwrites the oldest sample so [`Self::iter_ordered`] and
/// [`Self::copy_ordered_into`] always yield the most recent samples in chronological order
/// (oldest to newest).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SampleRing<T, const N: usize> {
    buf: [T; N],
    head: usize,
    len: usize,
}

impl<T: SampleValue, const N: usize> Default for SampleRing<T, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: SampleValue, const N: usize> SampleRing<T, N> {
    /// Creates an empty ring buffer initialized with `T::ZERO`. `const fn` for `static` storage.
    pub const fn new() -> Self {
        Self::filled(T::ZERO)
    }
}

impl<T: Copy, const N: usize> SampleRing<T, N> {
    /// Creates an empty ring buffer whose unused backing slots hold `initial`.
    pub const fn filled(initial: T) -> Self {
        Self {
            buf: [initial; N],
            head: 0,
            len: 0,
        }
    }

    /// Maximum number of retained samples (`N`).
    #[inline]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Number of samples currently stored (`0..=N`).
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub const fn is_full(&self) -> bool {
        self.len == N
    }

    /// Appends `sample`, overwriting the oldest retained sample when the ring is full.
    #[inline]
    pub fn push(&mut self, sample: T) {
        if N == 0 {
            return;
        }
        if self.len == N {
            self.buf[self.head] = sample;
            self.head = (self.head + 1) % N;
        } else {
            let tail = (self.head + self.len) % N;
            self.buf[tail] = sample;
            self.len += 1;
        }
    }

    /// Returns the `index`-th sample in chronological order (`0` = oldest, `len - 1` = newest).
    #[inline]
    pub fn get(&self, index: usize) -> Option<T> {
        if index >= self.len || N == 0 {
            return None;
        }
        Some(self.buf[(self.head + index) % N])
    }

    /// Returns the oldest retained sample, if any.
    #[inline]
    pub fn oldest(&self) -> Option<T> {
        self.get(0)
    }

    /// Returns the most recently pushed sample, if any.
    #[inline]
    pub fn latest(&self) -> Option<T> {
        if self.len == 0 {
            None
        } else {
            self.get(self.len - 1)
        }
    }

    /// Removes all retained samples in `O(1)` time.
    #[inline]
    pub fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    /// Iterates over retained samples from oldest to newest without allocating.
    #[inline]
    pub fn iter_ordered(&self) -> SampleRingIter<'_, T, N> {
        SampleRingIter {
            ring: self,
            front: 0,
            back: self.len,
        }
    }

    /// Copies retained samples in chronological order (oldest to newest) into `dst` and returns
    /// the number of samples written.
    ///
    /// When `dst.len() < self.len()`, copies the most recent `dst.len()` samples so a narrower
    /// sparkline widget always renders the latest window.
    pub fn copy_ordered_into(&self, dst: &mut [T]) -> usize {
        let count = self.len.min(dst.len());
        if count == 0 || N == 0 {
            return 0;
        }
        let skip = self.len - count;
        let start = (self.head + skip) % N;
        let first = count.min(N - start);
        dst[..first].copy_from_slice(&self.buf[start..start + first]);
        let rem = count - first;
        if rem > 0 {
            dst[first..count].copy_from_slice(&self.buf[..rem]);
        }
        count
    }
}

impl<T: Copy + Ord, const N: usize> SampleRing<T, N> {
    /// Returns `Some((min, max))` across all retained samples, or `None` when empty.
    pub fn min_max(&self) -> Option<(T, T)> {
        let mut iter = self.iter_ordered();
        let first = iter.next()?;
        let mut lo = first;
        let mut hi = first;
        for v in iter {
            if v < lo {
                lo = v;
            }
            if v > hi {
                hi = v;
            }
        }
        Some((lo, hi))
    }
}

impl<const N: usize> SampleRing<u8, N> {
    /// Integer arithmetic mean of retained samples (`0` when empty; pure 32-bit math).
    pub fn mean_u32(&self) -> u32 {
        if self.len == 0 {
            return 0;
        }
        let mut sum = 0u32;
        for v in self.iter_ordered() {
            sum = sum.saturating_add(u32::from(v));
        }
        sum / (self.len as u32)
    }
}

impl<const N: usize> SampleRing<u16, N> {
    /// Integer arithmetic mean of retained samples (`0` when empty; pure 32-bit math, zero
    /// floats, zero 64-bit division).
    pub fn mean_u32(&self) -> u32 {
        if self.len == 0 {
            return 0;
        }
        let count = self.len as u32;
        if self.len <= 65_536 {
            let mut sum = 0u32;
            for v in self.iter_ordered() {
                sum += u32::from(v);
            }
            sum / count
        } else {
            mean_u32_overflow_safe(self.iter_ordered().map(u32::from), count)
        }
    }
}

impl<const N: usize> SampleRing<u32, N> {
    /// Overflow-safe integer arithmetic mean of retained `u32` samples (`0` when empty; pure
    /// 32-bit math, zero floats, zero 64-bit division even when all samples equal `u32::MAX`).
    pub fn mean_u32(&self) -> u32 {
        if self.len == 0 {
            return 0;
        }
        mean_u32_overflow_safe(self.iter_ordered(), self.len as u32)
    }
}

#[inline]
fn mean_u32_overflow_safe(iter: impl Iterator<Item = u32>, count: u32) -> u32 {
    let mut q = 0u32;
    let mut r = 0u32;
    for v in iter {
        q = q.wrapping_add(v / count);
        r = r.wrapping_add(v % count);
        if r >= count {
            q = q.wrapping_add(1);
            r -= count;
        }
    }
    q
}

/// Oldest-to-newest (and reversible) zero-alloc iterator over retained entries in a
/// [`SampleRing`].
#[derive(Clone, Debug)]
pub struct SampleRingIter<'a, T, const N: usize> {
    ring: &'a SampleRing<T, N>,
    front: usize,
    back: usize,
}

impl<T: Copy, const N: usize> Iterator for SampleRingIter<'_, T, N> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let item = self.ring.get(self.front)?;
        self.front += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.back.saturating_sub(self.front);
        (rem, Some(rem))
    }
}

impl<T: Copy, const N: usize> DoubleEndedIterator for SampleRingIter<'_, T, N> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        self.ring.get(self.back)
    }
}

impl<T: Copy, const N: usize> ExactSizeIterator for SampleRingIter<'_, T, N> {}
