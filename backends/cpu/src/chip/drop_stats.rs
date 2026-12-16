//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` per-reason drop/error tracker
//! ([`DropReasonStats`]) for bare-metal streaming pipelines (e.g. CSI, DMA, decode, queue, link
//! drop causes).
//!
//! Tracks exact per-reason counts, total drops, delivered count, integer drop rate in permille
//! (`rate_permille` via [`ratio_to_permille`]), current and peak consecutive drop bursts, and
//! formats compact zero-`core::fmt` HUD summaries into [`StrBuf`].

use super::stats::ratio_to_permille;
use super::str_buf::StrBuf;

/// Zero-alloc per-reason drop/error counter (`4 * N + 20` bytes RAM; `const fn` constructible for
/// `static` storage).
///
/// Pair [`Self::record_ok`] on cleanly delivered frames with [`Self::record_drop`] /
/// [`Self::add_drops`] on dropped frames to compute exact integer drop rates (`rate_permille`,
/// `reason_rate_permille`, `reason_share_permille`) and consecutive burst peaks (`peak_burst`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DropReasonStats<const N: usize> {
    counts: [u32; N],
    total_drops: u32,
    delivered: u32,
    current_burst: u32,
    peak_burst: u32,
    last_reason: u16,
    has_drop: bool,
}

impl<const N: usize> Default for DropReasonStats<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> DropReasonStats<N> {
    /// Creates an empty per-reason drop tracker.
    pub const fn new() -> Self {
        Self {
            counts: [0; N],
            total_drops: 0,
            delivered: 0,
            current_burst: 0,
            peak_burst: 0,
            last_reason: 0,
            has_drop: false,
        }
    }

    /// Number of configured drop reason slots (`N`).
    #[inline]
    pub const fn reason_count(&self) -> usize {
        N
    }

    /// Records one cleanly delivered frame/item, resetting the active consecutive drop burst.
    #[inline]
    pub fn record_ok(&mut self) {
        self.delivered = self.delivered.saturating_add(1);
        self.current_burst = 0;
    }

    /// Records `count` cleanly delivered frames/items, resetting the active burst when `count > 0`.
    #[inline]
    pub fn add_ok(&mut self, count: u32) {
        if count > 0 {
            self.delivered = self.delivered.saturating_add(count);
            self.current_burst = 0;
        }
    }

    /// Records a single drop attributed to `reason` (`0..N`). Always updates `total_drops`,
    /// `current_burst`, and `peak_burst`; returns `true` when `reason < N` (and `false` if out of
    /// range, still accounting for the drop in `total_drops` and burst counters).
    #[inline]
    pub fn record_drop(&mut self, reason: usize) -> bool {
        self.add_drops(reason, 1)
    }

    /// Records `count` consecutive drops attributed to `reason` (`0..N`). Returns `true` when
    /// `reason < N` (a `count == 0` call is a no-op returning `reason < N`).
    #[inline]
    pub fn add_drops(&mut self, reason: usize, count: u32) -> bool {
        let in_bounds = reason < N;
        if count == 0 {
            return in_bounds;
        }
        if in_bounds {
            self.counts[reason] = self.counts[reason].saturating_add(count);
            self.last_reason = if reason > usize::from(u16::MAX) {
                u16::MAX
            } else {
                reason as u16
            };
            self.has_drop = true;
        }
        self.total_drops = self.total_drops.saturating_add(count);
        self.current_burst = self.current_burst.saturating_add(count);
        if self.current_burst > self.peak_burst {
            self.peak_burst = self.current_burst;
        }
        in_bounds
    }

    /// Drop count recorded for `reason` (`0` when `reason >= N`).
    #[inline]
    pub const fn count(&self, reason: usize) -> u32 {
        if reason < N { self.counts[reason] } else { 0 }
    }

    /// Read-only slice of all `N` per-reason counters.
    #[inline]
    pub const fn counts(&self) -> &[u32; N] {
        &self.counts
    }

    /// Total drops recorded across all reasons (including out-of-range reason indices).
    #[inline]
    pub const fn total_drops(&self) -> u32 {
        self.total_drops
    }

    /// Total cleanly delivered frames/items recorded via [`Self::record_ok`] / [`Self::add_ok`].
    #[inline]
    pub const fn delivered(&self) -> u32 {
        self.delivered
    }

    /// Total observed frames/items (`delivered + total_drops`, saturating).
    #[inline]
    pub const fn total_events(&self) -> u32 {
        self.delivered.saturating_add(self.total_drops)
    }

    /// Length of the currently ongoing consecutive drop streak (`0` after [`Self::record_ok`]).
    #[inline]
    pub const fn current_burst(&self) -> u32 {
        self.current_burst
    }

    /// Longest consecutive drop streak observed since creation or [`Self::reset`].
    #[inline]
    pub const fn peak_burst(&self) -> u32 {
        self.peak_burst
    }

    /// Index of the most recently recorded in-range drop reason, or `None` if none recorded.
    #[inline]
    pub const fn last_reason(&self) -> Option<usize> {
        if self.has_drop {
            Some(self.last_reason as usize)
        } else {
            None
        }
    }

    /// Returns `(reason_idx, count)` for the highest-count drop reason (`count > 0`), breaking
    /// ties toward the lowest index, or `None` when no in-range drops have been recorded.
    pub const fn top_reason(&self) -> Option<(usize, u32)> {
        let mut best_idx = 0usize;
        let mut best_cnt = 0u32;
        let mut i = 0usize;
        while i < N {
            let c = self.counts[i];
            if c > best_cnt {
                best_cnt = c;
                best_idx = i;
            }
            i += 1;
        }
        if best_cnt == 0 {
            None
        } else {
            Some((best_idx, best_cnt))
        }
    }

    /// Rounded overall drop rate in permille (`0..=1000`, where `125` = `12.5%`), or `0` when no
    /// events have been recorded. Pure 32-bit unsigned integer math.
    #[inline]
    pub const fn rate_permille(&self) -> u16 {
        ratio_to_permille(self.total_drops, self.total_events())
    }

    /// Rounded drop rate in permille (`0..=1000`) attributable to `reason` out of all observed
    /// events (`delivered + total_drops`).
    #[inline]
    pub const fn reason_rate_permille(&self, reason: usize) -> u16 {
        ratio_to_permille(self.count(reason), self.total_events())
    }

    /// Rounded share in permille (`0..=1000`) of `reason` among all drops (`total_drops`), or `0`
    /// when `total_drops == 0`.
    #[inline]
    pub const fn reason_share_permille(&self, reason: usize) -> u16 {
        ratio_to_permille(self.count(reason), self.total_drops)
    }

    /// Formats a compact zero-`core::fmt`, zero-float drop summary into `out`, e.g.
    /// `"DROP:5(12.5%) B:3 CSI:3 DMA:2"`.
    ///
    /// Omits zero-count reasons and omits `B:<peak>` when `peak_burst == 0`. Uses `labels[i]`
    /// when provided (falling back to `"R<i>"` when `labels` is shorter than `N`). Returns `true`
    /// if the full summary fit without truncation.
    pub fn format_hud<const M: usize>(&self, labels: &[&str], out: &mut StrBuf<M>) -> bool {
        let mut ok = out.push_str("DROP:");
        ok &= out.push_u32(self.total_drops);
        ok &= out.push_byte(b'(');
        ok &= out.push_tenths(u32::from(self.rate_permille()));
        ok &= out.push_str("%)");
        if self.peak_burst > 0 {
            ok &= out.push_str(" B:");
            ok &= out.push_u32(self.peak_burst);
        }
        for (idx, &cnt) in self.counts.iter().enumerate() {
            if cnt == 0 {
                continue;
            }
            ok &= out.push_byte(b' ');
            match labels.get(idx) {
                Some(label) if !label.is_empty() => ok &= out.push_str(label),
                _ => {
                    ok &= out.push_byte(b'R');
                    ok &= out.push_u32(idx as u32);
                }
            }
            ok &= out.push_byte(b':');
            ok &= out.push_u32(cnt);
        }
        ok
    }

    /// Resets all reason counters, delivery count, and burst state back to zero.
    pub fn reset(&mut self) {
        self.counts = [0; N];
        self.total_drops = 0;
        self.delivered = 0;
        self.current_burst = 0;
        self.peak_burst = 0;
        self.last_reason = 0;
        self.has_drop = false;
    }
}
