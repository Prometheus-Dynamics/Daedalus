//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` pure-integer quad corner-jitter &
//! trapezoid-skew watchdog ([`McuQuadStabilityGuard`]).
//!
//! Guards fiducial quad trackers against silent corner runaway and trapezoid distortion directly
//! on bare-metal MCUs using pure integer geometry (exact 64-bit squared edge/diagonal lengths,
//! division-free integer square root, convexity check, opposite-side & diagonal asymmetry ratios,
//! and per-tag frame-to-frame corner jump tracking). Tracks rolling `AVG / P50 / P90 / P99 / MAX`
//! corner-jitter and opposite-side skew windows (strictly omitting `min`).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default per-tag history capacity (`32` concurrently tracked tag IDs).
pub const DEFAULT_QUAD_MAX_TAGS: usize = 32;
/// Default sliding-window depth (`32` observations).
pub const DEFAULT_QUAD_WINDOW: usize = 32;
/// Default frame-to-frame corner jump ceiling (`256` in Q4 = `16.0 px`).
pub const DEFAULT_MAX_JUMP_Q4: u32 = 256;
/// Default single-frame per-side length change ceiling (`200` permille = `20.0%`).
pub const DEFAULT_MAX_SIDE_DELTA_PERMILLE: u16 = 200;
/// Default opposite-side trapezoid skew ceiling (`250` permille = `25.0%`).
pub const DEFAULT_MAX_OPP_SKEW_PERMILLE: u16 = 250;
/// Default diagonal asymmetry ceiling (`350` permille = `35.0%`).
pub const DEFAULT_MAX_DIAG_SKEW_PERMILLE: u16 = 350;

/// Fail-loud verdict produced for each quad checked by [`McuQuadStabilityGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum QuadStabilityVerdict {
    /// Quad geometry is convex, within skew bounds, and consistent with the prior frame.
    Stable,
    /// Quad geometry is valid, but frame-to-frame corner jump or per-side length delta exceeded
    /// threshold (`max_jump_q4` or `max_side_delta_permille`).
    DriftDetected,
    /// Quad is degenerate, non-convex/self-intersecting, or exceeded trapezoid/diagonal skew
    /// thresholds (`max_opp_skew_permille` / `max_diag_skew_permille`). Prior anchor is kept.
    SkewRejected,
}

impl QuadStabilityVerdict {
    /// Stable lowercase identifier for telemetry / JSON export.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::DriftDetected => "drift_detected",
            Self::SkewRejected => "skew_rejected",
        }
    }
}

/// Pure-integer threshold configuration for [`McuQuadStabilityGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuQuadStabilityConfig {
    /// Maximum tolerated frame-to-frame corner jump in Q4 subpixels (`16` = `1.0 px`).
    pub max_jump_q4: u32,
    /// Maximum tolerated single-frame per-side length delta in permille (`|s - prev| * 1000 / prev`).
    pub max_side_delta_permille: u16,
    /// Maximum tolerated opposite-side asymmetry `|a - b| * 1000 / max(a, b)` in permille.
    pub max_opp_skew_permille: u16,
    /// Maximum tolerated diagonal asymmetry `|d0 - d1| * 1000 / max(d0, d1)` in permille.
    pub max_diag_skew_permille: u16,
}

impl Default for McuQuadStabilityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl McuQuadStabilityConfig {
    /// Creates a default stability configuration (`const fn`).
    pub const fn new() -> Self {
        Self {
            max_jump_q4: DEFAULT_MAX_JUMP_Q4,
            max_side_delta_permille: DEFAULT_MAX_SIDE_DELTA_PERMILLE,
            max_opp_skew_permille: DEFAULT_MAX_OPP_SKEW_PERMILLE,
            max_diag_skew_permille: DEFAULT_MAX_DIAG_SKEW_PERMILLE,
        }
    }
}

/// Detailed pure-integer geometry & motion report for a single evaluated quad.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuadStabilitySample {
    pub tag_id: u16,
    pub verdict: QuadStabilityVerdict,
    /// Squared lengths of all 4 edges (`c0->c1`, `c1->c2`, `c2->c3`, `c3->c0`) in Q4².
    pub side_sq: [u64; 4],
    /// Exact integer edge lengths (`floor(sqrt(side_sq[i]))`) in Q4 subpixels.
    pub side_len_q4: [u32; 4],
    /// Exact integer diagonal lengths (`c0->c2`, `c1->c3`) in Q4 subpixels.
    pub diag_len_q4: [u32; 2],
    /// Worst opposite-side asymmetry `max(|s0-s2|/max(s0,s2), |s1-s3|/max(s1,s3))` in permille.
    pub opp_skew_permille: u16,
    /// Diagonal asymmetry `|d0 - d1| * 1000 / max(d0, d1)` in permille.
    pub diag_skew_permille: u16,
    /// Diagonal length ratio `max(d0, d1) * 1000 / min(d0, d1)` (`1000` = `1.000x`).
    pub diag_ratio_permille: u16,
    /// Maximum corner Euclidean jump vs prior observation of `tag_id` in Q4 subpixels (`0` if new).
    pub corner_jump_q4: u32,
    /// Maximum per-side relative length change vs prior observation of `tag_id` in permille.
    pub side_delta_permille: u16,
    /// `true` iff all 4 vertex cross products share the same strict non-zero sign.
    pub is_convex: bool,
    /// `true` iff `tag_id` already had a prior anchor in the history table.
    pub had_prev: bool,
}

/// Aggregate snapshot of [`McuQuadStabilityGuard`] counters and rolling windows (omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuQuadStabilitySummary {
    pub total_quads: u32,
    pub stable_quads: u32,
    pub drift_events: u32,
    pub skew_rejects: u32,
    pub tracked_tags: u16,
    pub evictions: u32,
    pub last_tag_id: u16,
    pub last_verdict: QuadStabilityVerdict,
    pub peak_jump_q4: u32,
    pub peak_opp_skew_permille: u16,
    pub peak_side_delta_permille: u16,
    pub corner_jitter: StageWindowStats,
    pub opp_skew: StageWindowStats,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TagAnchor {
    occupied: bool,
    tag_id: u16,
    last_seq: u32,
    corners_q4: [(i32, i32); 4],
    side_len_q4: [u32; 4],
}

impl TagAnchor {
    const EMPTY: Self = Self {
        occupied: false,
        tag_id: 0,
        last_seq: 0,
        corners_q4: [(0, 0); 4],
        side_len_q4: [0; 4],
    };
}

/// Zero-alloc `#![no_std]` pure-integer quad corner-jitter & trapezoid-skew watchdog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuQuadStabilityGuard<
    const MAX_TAGS: usize = DEFAULT_QUAD_MAX_TAGS,
    const WINDOW: usize = DEFAULT_QUAD_WINDOW,
> {
    cfg: McuQuadStabilityConfig,
    slots: [TagAnchor; MAX_TAGS],
    jitter_window: StageWindow<WINDOW>,
    skew_window: StageWindow<WINDOW>,
    seq: u32,
    total_quads: u32,
    stable_quads: u32,
    drift_events: u32,
    skew_rejects: u32,
    evictions: u32,
    last_tag_id: u16,
    last_verdict: QuadStabilityVerdict,
    peak_jump_q4: u32,
    peak_opp_skew_permille: u16,
    peak_side_delta_permille: u16,
}

impl Default for McuQuadStabilityGuard<DEFAULT_QUAD_MAX_TAGS, DEFAULT_QUAD_WINDOW> {
    fn default() -> Self {
        Self::new(McuQuadStabilityConfig::new())
    }
}

impl<const MAX_TAGS: usize, const WINDOW: usize> McuQuadStabilityGuard<MAX_TAGS, WINDOW> {
    /// Creates an empty quad-stability watchdog (`const fn` for `static` or stack placement).
    pub const fn new(cfg: McuQuadStabilityConfig) -> Self {
        Self {
            cfg,
            slots: [TagAnchor::EMPTY; MAX_TAGS],
            jitter_window: StageWindow::new(),
            skew_window: StageWindow::new(),
            seq: 0,
            total_quads: 0,
            stable_quads: 0,
            drift_events: 0,
            skew_rejects: 0,
            evictions: 0,
            last_tag_id: 0,
            last_verdict: QuadStabilityVerdict::Stable,
            peak_jump_q4: 0,
            peak_opp_skew_permille: 0,
            peak_side_delta_permille: 0,
        }
    }

    /// Resets all tracked tag anchors, rolling windows, and counters while preserving config.
    pub fn reset(&mut self) {
        let mut i = 0;
        while i < MAX_TAGS {
            self.slots[i] = TagAnchor::EMPTY;
            i += 1;
        }
        self.jitter_window.reset();
        self.skew_window.reset();
        self.seq = 0;
        self.total_quads = 0;
        self.stable_quads = 0;
        self.drift_events = 0;
        self.skew_rejects = 0;
        self.evictions = 0;
        self.last_tag_id = 0;
        self.last_verdict = QuadStabilityVerdict::Stable;
        self.peak_jump_q4 = 0;
        self.peak_opp_skew_permille = 0;
        self.peak_side_delta_permille = 0;
    }

    /// Clears a single tag's prior anchor (e.g., after a known camera cut or track timeout).
    pub fn clear_tag(&mut self, tag_id: u16) -> bool {
        let mut i = 0;
        while i < MAX_TAGS {
            if self.slots[i].occupied && self.slots[i].tag_id == tag_id {
                self.slots[i] = TagAnchor::EMPTY;
                return true;
            }
            i += 1;
        }
        false
    }

    #[inline]
    pub const fn config(&self) -> McuQuadStabilityConfig {
        self.cfg
    }

    /// Evaluates one quad (`tag_id`, cyclic Q4 corners `corners_q4`) and returns its
    /// [`QuadStabilityVerdict`]. Zero allocation, zero float, zero `div64`.
    #[inline]
    pub fn record_quad(
        &mut self,
        tag_id: u16,
        corners_q4: [(i32, i32); 4],
    ) -> QuadStabilityVerdict {
        self.record_quad_detailed(tag_id, corners_q4).verdict
    }

    /// Evaluates one quad and returns both the [`QuadStabilityVerdict`] and full integer geometry
    /// & motion metrics.
    pub fn record_quad_detailed(
        &mut self,
        tag_id: u16,
        corners_q4: [(i32, i32); 4],
    ) -> QuadStabilitySample {
        self.seq = self.seq.saturating_add(1);
        self.total_quads = self.total_quads.saturating_add(1);
        self.last_tag_id = tag_id;

        let side_sq = [
            dist_sq_u64(corners_q4[0], corners_q4[1]),
            dist_sq_u64(corners_q4[1], corners_q4[2]),
            dist_sq_u64(corners_q4[2], corners_q4[3]),
            dist_sq_u64(corners_q4[3], corners_q4[0]),
        ];
        let side_len_q4 = [
            isqrt_u64(side_sq[0]),
            isqrt_u64(side_sq[1]),
            isqrt_u64(side_sq[2]),
            isqrt_u64(side_sq[3]),
        ];
        let diag_len_q4 = [
            isqrt_u64(dist_sq_u64(corners_q4[0], corners_q4[2])),
            isqrt_u64(dist_sq_u64(corners_q4[1], corners_q4[3])),
        ];

        let opp0 = pair_skew_permille(side_len_q4[0], side_len_q4[2]);
        let opp1 = pair_skew_permille(side_len_q4[1], side_len_q4[3]);
        let opp_skew_permille = if opp0 >= opp1 { opp0 } else { opp1 };

        let diag_skew_permille = pair_skew_permille(diag_len_q4[0], diag_len_q4[1]);
        let diag_hi = if diag_len_q4[0] >= diag_len_q4[1] {
            diag_len_q4[0]
        } else {
            diag_len_q4[1]
        };
        let diag_lo = if diag_len_q4[0] <= diag_len_q4[1] {
            diag_len_q4[0]
        } else {
            diag_len_q4[1]
        };
        let diag_ratio_permille = if diag_lo == 0 {
            u16::MAX
        } else {
            permille_u32_capped(diag_hi, diag_lo)
        };

        let is_convex = is_strictly_convex(corners_q4);
        let degenerate = side_len_q4[0] == 0
            || side_len_q4[1] == 0
            || side_len_q4[2] == 0
            || side_len_q4[3] == 0
            || diag_len_q4[0] == 0
            || diag_len_q4[1] == 0;

        let slot_idx = self.find_tag(tag_id);
        let (had_prev, corner_jump_q4, side_delta_permille) = match slot_idx {
            Some(idx) => {
                let prev = self.slots[idx];
                let mut max_jump = 0u32;
                let mut max_side_delta = 0u16;
                let mut k = 0;
                while k < 4 {
                    let jump = isqrt_u64(dist_sq_u64(corners_q4[k], prev.corners_q4[k]));
                    if jump > max_jump {
                        max_jump = jump;
                    }
                    let prev_side = prev.side_len_q4[k];
                    let delta = if prev_side == 0 {
                        0
                    } else {
                        permille_u32_capped(side_len_q4[k].abs_diff(prev_side), prev_side)
                    };
                    if delta > max_side_delta {
                        max_side_delta = delta;
                    }
                    k += 1;
                }
                (true, max_jump, max_side_delta)
            }
            None => (false, 0, 0),
        };

        self.skew_window.record(u32::from(opp_skew_permille));
        if opp_skew_permille > self.peak_opp_skew_permille {
            self.peak_opp_skew_permille = opp_skew_permille;
        }
        if had_prev {
            self.jitter_window.record(corner_jump_q4);
            if corner_jump_q4 > self.peak_jump_q4 {
                self.peak_jump_q4 = corner_jump_q4;
            }
            if side_delta_permille > self.peak_side_delta_permille {
                self.peak_side_delta_permille = side_delta_permille;
            }
        }

        let skew_bad = degenerate
            || !is_convex
            || opp_skew_permille > self.cfg.max_opp_skew_permille
            || diag_skew_permille > self.cfg.max_diag_skew_permille;
        let drift_bad = had_prev
            && (corner_jump_q4 > self.cfg.max_jump_q4
                || side_delta_permille > self.cfg.max_side_delta_permille);

        let verdict = if skew_bad {
            self.skew_rejects = self.skew_rejects.saturating_add(1);
            QuadStabilityVerdict::SkewRejected
        } else if drift_bad {
            self.drift_events = self.drift_events.saturating_add(1);
            self.upsert_anchor(slot_idx, tag_id, corners_q4, side_len_q4);
            QuadStabilityVerdict::DriftDetected
        } else {
            self.stable_quads = self.stable_quads.saturating_add(1);
            self.upsert_anchor(slot_idx, tag_id, corners_q4, side_len_q4);
            QuadStabilityVerdict::Stable
        };
        self.last_verdict = verdict;

        QuadStabilitySample {
            tag_id,
            verdict,
            side_sq,
            side_len_q4,
            diag_len_q4,
            opp_skew_permille,
            diag_skew_permille,
            diag_ratio_permille,
            corner_jump_q4,
            side_delta_permille,
            is_convex,
            had_prev,
        }
    }

    #[inline]
    pub const fn total_quads(&self) -> u32 {
        self.total_quads
    }

    #[inline]
    pub const fn stable_quads(&self) -> u32 {
        self.stable_quads
    }

    #[inline]
    pub const fn drift_events(&self) -> u32 {
        self.drift_events
    }

    #[inline]
    pub const fn skew_rejects(&self) -> u32 {
        self.skew_rejects
    }

    #[inline]
    pub const fn evictions(&self) -> u32 {
        self.evictions
    }

    #[inline]
    pub const fn peak_jump_q4(&self) -> u32 {
        self.peak_jump_q4
    }

    #[inline]
    pub const fn peak_opp_skew_permille(&self) -> u16 {
        self.peak_opp_skew_permille
    }

    #[inline]
    pub const fn peak_side_delta_permille(&self) -> u16 {
        self.peak_side_delta_permille
    }

    #[inline]
    pub const fn last_verdict(&self) -> QuadStabilityVerdict {
        self.last_verdict
    }

    /// Number of tag IDs currently anchored in the fixed history table.
    pub const fn tracked_tags(&self) -> u16 {
        let mut count = 0u16;
        let mut i = 0;
        while i < MAX_TAGS {
            if self.slots[i].occupied {
                count += 1;
            }
            i += 1;
        }
        count
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for frame-to-frame corner jump in Q4.
    #[inline]
    pub fn corner_jitter_stats(&self) -> StageWindowStats {
        self.jitter_window.summary()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for opposite-side skew in permille.
    #[inline]
    pub fn opp_skew_stats(&self) -> StageWindowStats {
        self.skew_window.summary()
    }

    /// Returns a full aggregate snapshot of counters and rolling windows (omitting `min`).
    pub fn summary(&self) -> McuQuadStabilitySummary {
        McuQuadStabilitySummary {
            total_quads: self.total_quads,
            stable_quads: self.stable_quads,
            drift_events: self.drift_events,
            skew_rejects: self.skew_rejects,
            tracked_tags: self.tracked_tags(),
            evictions: self.evictions,
            last_tag_id: self.last_tag_id,
            last_verdict: self.last_verdict,
            peak_jump_q4: self.peak_jump_q4,
            peak_opp_skew_permille: self.peak_opp_skew_permille,
            peak_side_delta_permille: self.peak_side_delta_permille,
            corner_jitter: self.jitter_window.summary(),
            opp_skew: self.skew_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_quad_stability_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_quad_stability_json(self, out)
    }

    fn find_tag(&self, tag_id: u16) -> Option<usize> {
        let mut i = 0;
        while i < MAX_TAGS {
            if self.slots[i].occupied && self.slots[i].tag_id == tag_id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn upsert_anchor(
        &mut self,
        existing_idx: Option<usize>,
        tag_id: u16,
        corners_q4: [(i32, i32); 4],
        side_len_q4: [u32; 4],
    ) {
        if MAX_TAGS == 0 {
            return;
        }
        let target_idx = match existing_idx {
            Some(idx) => idx,
            None => {
                let mut free_idx = None;
                let mut oldest_idx = 0usize;
                let mut oldest_seq = u32::MAX;
                let mut i = 0;
                while i < MAX_TAGS {
                    if !self.slots[i].occupied {
                        free_idx = Some(i);
                        break;
                    }
                    if self.slots[i].last_seq < oldest_seq {
                        oldest_seq = self.slots[i].last_seq;
                        oldest_idx = i;
                    }
                    i += 1;
                }
                match free_idx {
                    Some(idx) => idx,
                    None => {
                        self.evictions = self.evictions.saturating_add(1);
                        oldest_idx
                    }
                }
            }
        };

        self.slots[target_idx] = TagAnchor {
            occupied: true,
            tag_id,
            last_seq: self.seq,
            corners_q4,
            side_len_q4,
        };
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuQuadStabilityGuard`] (strictly omitting
/// any `min` keys).
pub fn write_quad_stability_json<const MAX_TAGS: usize, const WINDOW: usize>(
    guard: &McuQuadStabilityGuard<MAX_TAGS, WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = guard.summary();
    let cfg = guard.config();

    w.bytes(b"{\"total_quads\":")?;
    w.u32(s.total_quads)?;
    w.bytes(b",\"stable_quads\":")?;
    w.u32(s.stable_quads)?;
    w.bytes(b",\"drift_events\":")?;
    w.u32(s.drift_events)?;
    w.bytes(b",\"skew_rejects\":")?;
    w.u32(s.skew_rejects)?;
    w.bytes(b",\"tracked_tags\":")?;
    w.u32(u32::from(s.tracked_tags))?;
    w.bytes(b",\"evictions\":")?;
    w.u32(s.evictions)?;
    w.bytes(b",\"last_tag_id\":")?;
    w.u32(u32::from(s.last_tag_id))?;
    w.bytes(b",\"last_verdict\":\"")?;
    w.bytes(s.last_verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"peak_jump_q4\":")?;
    w.u32(s.peak_jump_q4)?;
    w.bytes(b",\"peak_opp_skew_permille\":")?;
    w.u32(u32::from(s.peak_opp_skew_permille))?;
    w.bytes(b",\"peak_side_delta_permille\":")?;
    w.u32(u32::from(s.peak_side_delta_permille))?;
    w.bytes(b",\"max_jump_q4\":")?;
    w.u32(cfg.max_jump_q4)?;
    w.bytes(b",\"max_side_delta_permille\":")?;
    w.u32(u32::from(cfg.max_side_delta_permille))?;
    w.bytes(b",\"max_opp_skew_permille\":")?;
    w.u32(u32::from(cfg.max_opp_skew_permille))?;
    w.bytes(b",\"max_diag_skew_permille\":")?;
    w.u32(u32::from(cfg.max_diag_skew_permille))?;
    w.bytes(b",\"corner_jitter_q4\":")?;
    write_window_stats_json(&mut w, &s.corner_jitter)?;
    w.bytes(b",\"opp_skew_permille\":")?;
    write_window_stats_json(&mut w, &s.opp_skew)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn dist_sq_u64(a: (i32, i32), b: (i32, i32)) -> u64 {
    let dx = (a.0 as i64 - b.0 as i64).unsigned_abs();
    let dy = (a.1 as i64 - b.1 as i64).unsigned_abs();
    dx.saturating_mul(dx).saturating_add(dy.saturating_mul(dy))
}

#[inline]
const fn isqrt_u64(n: u64) -> u32 {
    if n == 0 {
        return 0;
    }
    let shift = (63 - n.leading_zeros()) & !1;
    let mut bit: u64 = 1u64 << shift;
    let mut rem = n;
    let mut res: u64 = 0;
    while bit != 0 {
        let sum = res + bit;
        if rem >= sum {
            rem -= sum;
            res = (res >> 1) + bit;
        } else {
            res >>= 1;
        }
        bit >>= 2;
    }
    res as u32
}

#[inline]
const fn is_strictly_convex(c: [(i32, i32); 4]) -> bool {
    let mut all_pos = true;
    let mut all_neg = true;
    let mut i = 0;
    while i < 4 {
        let a = c[i];
        let b = c[(i + 1) & 3];
        let d = c[(i + 2) & 3];
        let ux = b.0 as i64 - a.0 as i64;
        let uy = b.1 as i64 - a.1 as i64;
        let vx = d.0 as i64 - b.0 as i64;
        let vy = d.1 as i64 - b.1 as i64;
        let cross = ux.saturating_mul(vy).saturating_sub(uy.saturating_mul(vx));
        if cross <= 0 {
            all_pos = false;
        }
        if cross >= 0 {
            all_neg = false;
        }
        i += 1;
    }
    all_pos || all_neg
}

#[inline]
const fn pair_skew_permille(a: u32, b: u32) -> u16 {
    let hi = if a >= b { a } else { b };
    if hi == 0 {
        return 1000;
    }
    permille_u32_capped(a.abs_diff(b), hi)
}

#[inline]
const fn permille_u32_capped(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    let val = if num <= (u32::MAX / 1000) {
        match (num * 1000).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((num >> 10) * 1000).checked_div(den >> 10) {
            Some(v) => v,
            None => u16::MAX as u32,
        }
    };
    if val > u16::MAX as u32 {
        u16::MAX
    } else {
        val as u16
    }
}
