//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! multi-tag coplanar board pose consensus monitor ([`McuCoplanarConsensusMonitor`]).
//!
//! Evaluates per-frame coplanar multi-tag consensus observations (`total_tags`, `inlier_tags`,
//! `mean_align_q10`, `worst_residual_mpx`, `consensus_locked`) over double-buffered rolling
//! windows:
//! - Tracks `locked_frames`, `unlocked_frames`, `no_board_frames`, `outlier_tags_rejected`,
//!   pure-32-bit `consensus_permille` and `inlier_permille`, and mean normal alignment
//!   (`mean_align_q10`, where `1024 = 1.0`).
//! - Maintains double-buffered [`RollingLogLinearHist`] `AVG / P50 / P90 / P99 / MAX` +
//!   `lifetime_max` (strictly omitting `min`) for `worst_residual_mpx` and `inlier_tags`.
//! - Classifies non-latching [`CoplanarConsensusHealth`] (`Locked | Partial | Fragmented |
//!   NoBoard`) and exports compact zero-`core::fmt` JSON via [`write_coplanar_consensus_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143` at `base_shift=0`).
pub const DEFAULT_COPLANAR_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_COPLANAR_WINDOW: u32 = 120;
/// Unit Q10 alignment factor (`1024 = 1.0`).
pub const COPLANAR_ALIGN_Q10_UNIT: u16 = 1_024;
/// Default minimum inlier count required to treat a frame as locked (`2`).
pub const DEFAULT_REQUIRED_INLIERS: u8 = 2;

/// Non-latching coplanar multi-tag board consensus health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CoplanarConsensusHealth {
    #[default]
    NoBoard = 0,
    Locked = 1,
    Partial = 2,
    Fragmented = 3,
}

impl CoplanarConsensusHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoBoard => "no_board",
            Self::Locked => "locked",
            Self::Partial => "partial",
            Self::Fragmented => "fragmented",
        }
    }
}

/// Configuration for [`McuCoplanarConsensusMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoplanarConsensusConfig {
    /// Required inlier tag count (`>=`) for a locked consensus frame (`2`).
    pub required_inliers: u8,
    /// Rolling `consensus_permille` floor (`>=`) for [`CoplanarConsensusHealth::Locked`] (`850`).
    pub locked_consensus_permille: u16,
    /// Rolling `consensus_permille` floor (`>=`) for [`CoplanarConsensusHealth::Partial`] (`450`).
    pub partial_consensus_permille: u16,
    /// Rolling `inlier_permille` floor (`>=`) for [`CoplanarConsensusHealth::Locked`] (`800`).
    pub locked_inlier_permille: u16,
    /// Rolling `inlier_permille` floor (`>=`) for [`CoplanarConsensusHealth::Partial`] (`500`).
    pub partial_inlier_permille: u16,
    /// Rolling `worst_residual_mpx` P99 ceiling (`<=`) for [`CoplanarConsensusHealth::Locked`]
    /// (`2_500 mpx`; `0` disables).
    pub locked_residual_p99_mpx: u32,
    /// Rolling `worst_residual_mpx` P99 ceiling (`<=`) for [`CoplanarConsensusHealth::Partial`]
    /// (`6_000 mpx`; `0` disables).
    pub fragmented_residual_p99_mpx: u32,
    /// Rolling window length in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0`).
    pub base_shift: u8,
}

impl Default for CoplanarConsensusConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CoplanarConsensusConfig {
    pub const fn new() -> Self {
        Self {
            required_inliers: DEFAULT_REQUIRED_INLIERS,
            locked_consensus_permille: 850,
            partial_consensus_permille: 450,
            locked_inlier_permille: 800,
            partial_inlier_permille: 500,
            locked_residual_p99_mpx: 2_500,
            fragmented_residual_p99_mpx: 6_000,
            window_samples: DEFAULT_COPLANAR_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame coplanar consensus observation (struct form of
/// [`McuCoplanarConsensusMonitor::record_frame`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoplanarConsensusSample {
    pub total_tags: u8,
    pub inlier_tags: u8,
    pub mean_align_q10: u16,
    pub worst_residual_mpx: u32,
    pub consensus_locked: bool,
}

/// Immediate per-frame evaluation returned by [`McuCoplanarConsensusMonitor::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoplanarConsensusOutcome {
    pub total_tags: u8,
    pub inlier_tags: u8,
    pub outliers_rejected: u8,
    pub mean_align_q10: u16,
    pub worst_residual_mpx: u32,
    pub consensus_locked: bool,
    pub health: CoplanarConsensusHealth,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoplanarDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CoplanarDistStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: 0,
        p50: 0,
        p90: 0,
        p99: 0,
        max: 0,
        lifetime_max: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg: cur.avg_us(),
            p50: cur.p50_us(),
            p90: cur.p90_us(),
            p99: cur.p99_us(),
            max: cur.max_us(),
            lifetime_max: hist.lifetime_max_us(),
        }
    }
}

/// Per-window or lifetime coplanar consensus counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoplanarConsensusCounts {
    pub frames: u32,
    pub locked_frames: u32,
    pub unlocked_frames: u32,
    pub no_board_frames: u32,
    pub total_tags_seen: u32,
    pub total_inlier_tags: u32,
    pub outlier_tags_rejected: u32,
    pub mean_align_q10: u16,
    align_q10_sum: u32,
    board_frames: u32,
}

impl CoplanarConsensusCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        locked_frames: 0,
        unlocked_frames: 0,
        no_board_frames: 0,
        total_tags_seen: 0,
        total_inlier_tags: 0,
        outlier_tags_rejected: 0,
        mean_align_q10: 0,
        align_q10_sum: 0,
        board_frames: 0,
    };

    /// Pure 32-bit `locked_frames * 1000 / frames` (`0` when `frames == 0`).
    #[inline]
    pub const fn consensus_permille(&self) -> u16 {
        permille_u32(self.locked_frames, self.frames)
    }

    /// Pure 32-bit `total_inlier_tags * 1000 / total_tags_seen` (`0` when `total_tags_seen == 0`).
    #[inline]
    pub const fn inlier_permille(&self) -> u16 {
        permille_u32(self.total_inlier_tags, self.total_tags_seen)
    }

    #[inline]
    fn record(&mut self, total: u8, inliers: u8, outliers: u8, align_q10: u16, locked: bool) {
        self.frames = self.frames.saturating_add(1);
        if total == 0 {
            self.no_board_frames = self.no_board_frames.saturating_add(1);
            self.unlocked_frames = self.unlocked_frames.saturating_add(1);
            return;
        }
        if locked {
            self.locked_frames = self.locked_frames.saturating_add(1);
        } else {
            self.unlocked_frames = self.unlocked_frames.saturating_add(1);
        }
        self.total_tags_seen = self.total_tags_seen.saturating_add(u32::from(total));
        self.total_inlier_tags = self.total_inlier_tags.saturating_add(u32::from(inliers));
        self.outlier_tags_rejected = self
            .outlier_tags_rejected
            .saturating_add(u32::from(outliers));
        self.board_frames = self.board_frames.saturating_add(1);
        self.align_q10_sum = self.align_q10_sum.saturating_add(u32::from(align_q10));
        self.mean_align_q10 = match self.align_q10_sum.checked_div(self.board_frames) {
            Some(v) if v > u32::from(COPLANAR_ALIGN_Q10_UNIT) => COPLANAR_ALIGN_Q10_UNIT,
            Some(v) => v as u16,
            None => 0,
        };
    }
}

/// Complete point-in-time snapshot of [`McuCoplanarConsensusMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoplanarConsensusSnapshot {
    pub health: CoplanarConsensusHealth,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub consensus_permille: u16,
    pub inlier_permille: u16,
    pub last: CoplanarConsensusOutcome,
    pub window: CoplanarConsensusCounts,
    pub lifetime: CoplanarConsensusCounts,
    pub worst_residual_mpx: CoplanarDistStats,
    pub inlier_tags: CoplanarDistStats,
}

impl CoplanarConsensusSnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_coplanar_consensus_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` multi-tag coplanar board pose consensus monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCoplanarConsensusMonitor<const OCTAVES: usize = DEFAULT_COPLANAR_OCTAVES> {
    cfg: CoplanarConsensusConfig,
    last: CoplanarConsensusOutcome,
    active_counts: CoplanarConsensusCounts,
    published_counts: CoplanarConsensusCounts,
    lifetime_counts: CoplanarConsensusCounts,
    residual_hist: RollingLogLinearHist<OCTAVES>,
    inlier_hist: RollingLogLinearHist<OCTAVES>,
}

impl Default for McuCoplanarConsensusMonitor<DEFAULT_COPLANAR_OCTAVES> {
    fn default() -> Self {
        Self::new(CoplanarConsensusConfig::default())
    }
}

impl<const OCTAVES: usize> McuCoplanarConsensusMonitor<OCTAVES> {
    /// Creates a new coplanar consensus monitor with sanitized `cfg`.
    pub const fn new(cfg: CoplanarConsensusConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            residual_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            inlier_hist: RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift),
            cfg,
            last: CoplanarConsensusOutcome {
                total_tags: 0,
                inlier_tags: 0,
                outliers_rejected: 0,
                mean_align_q10: 0,
                worst_residual_mpx: 0,
                consensus_locked: false,
                health: CoplanarConsensusHealth::NoBoard,
            },
            active_counts: CoplanarConsensusCounts::EMPTY,
            published_counts: CoplanarConsensusCounts::EMPTY,
            lifetime_counts: CoplanarConsensusCounts::EMPTY,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CoplanarConsensusConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: CoplanarConsensusConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Struct wrapper around [`Self::record_frame`].
    #[inline]
    pub fn record_sample(&mut self, sample: CoplanarConsensusSample) -> CoplanarConsensusOutcome {
        self.record_frame(
            sample.total_tags,
            sample.inlier_tags,
            sample.mean_align_q10,
            sample.worst_residual_mpx,
            sample.consensus_locked,
        )
    }

    /// Records one frame's coplanar board consensus metrics, updates rolling histograms and
    /// counters, and returns the evaluated [`CoplanarConsensusOutcome`].
    pub fn record_frame(
        &mut self,
        total_tags: u8,
        inlier_tags: u8,
        mean_align_q10: u16,
        worst_residual_mpx: u32,
        consensus_locked: bool,
    ) -> CoplanarConsensusOutcome {
        let inliers = if inlier_tags > total_tags {
            total_tags
        } else {
            inlier_tags
        };
        let outliers = total_tags.saturating_sub(inliers);
        let align_q10 = if mean_align_q10 > COPLANAR_ALIGN_Q10_UNIT {
            COPLANAR_ALIGN_Q10_UNIT
        } else {
            mean_align_q10
        };
        let effective_locked =
            total_tags > 0 && consensus_locked && inliers >= self.cfg.required_inliers;

        self.active_counts
            .record(total_tags, inliers, outliers, align_q10, effective_locked);
        self.lifetime_counts
            .record(total_tags, inliers, outliers, align_q10, effective_locked);

        let rolled = self.residual_hist.record(worst_residual_mpx);
        let _ = self.inlier_hist.record(u32::from(inliers));
        if rolled {
            self.published_counts = self.active_counts;
            self.active_counts = CoplanarConsensusCounts::EMPTY;
        }

        let health = self.health();
        let outcome = CoplanarConsensusOutcome {
            total_tags,
            inlier_tags: inliers,
            outliers_rejected: outliers,
            mean_align_q10: align_q10,
            worst_residual_mpx,
            consensus_locked: effective_locked,
            health,
        };
        self.last = outcome;
        outcome
    }

    /// Current non-latching [`CoplanarConsensusHealth`].
    #[inline]
    pub fn health(&self) -> CoplanarConsensusHealth {
        let win = self.window_counts();
        let resid = CoplanarDistStats::from_rolling(&self.residual_hist);
        classify_health(&self.cfg, &win, &resid)
    }

    /// Returns a point-in-time [`CoplanarConsensusSnapshot`].
    pub fn snapshot(&self) -> CoplanarConsensusSnapshot {
        let win = self.window_counts();
        let resid = CoplanarDistStats::from_rolling(&self.residual_hist);
        let inliers = CoplanarDistStats::from_rolling(&self.inlier_hist);
        CoplanarConsensusSnapshot {
            health: classify_health(&self.cfg, &win, &resid),
            window_samples: self.cfg.window_samples,
            windows_completed: self.residual_hist.windows_completed(),
            consensus_permille: win.consensus_permille(),
            inlier_permille: win.inlier_permille(),
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            worst_residual_mpx: resid,
            inlier_tags: inliers,
        }
    }

    /// Clears all counters and rolling histograms while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_coplanar_consensus_json(&snap, out)
    }

    #[inline]
    fn window_counts(&self) -> CoplanarConsensusCounts {
        if self.residual_hist.windows_completed() > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }
}

const fn sanitize_config(mut cfg: CoplanarConsensusConfig) -> CoplanarConsensusConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

#[inline]
const fn permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    if num >= den {
        return 1_000;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else {
        let d = den >> 10;
        match ((num >> 10) * 1_000).checked_div(d) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

const fn classify_health(
    cfg: &CoplanarConsensusConfig,
    win: &CoplanarConsensusCounts,
    resid: &CoplanarDistStats,
) -> CoplanarConsensusHealth {
    if win.frames == 0 || win.total_tags_seen == 0 || win.no_board_frames == win.frames {
        return CoplanarConsensusHealth::NoBoard;
    }
    let cons_pm = win.consensus_permille();
    let inl_pm = win.inlier_permille();
    let locked_resid_ok =
        cfg.locked_residual_p99_mpx == 0 || resid.p99 <= cfg.locked_residual_p99_mpx;
    if win.locked_frames > 0
        && cons_pm >= cfg.locked_consensus_permille
        && inl_pm >= cfg.locked_inlier_permille
        && locked_resid_ok
    {
        return CoplanarConsensusHealth::Locked;
    }
    let partial_resid_ok =
        cfg.fragmented_residual_p99_mpx == 0 || resid.p99 <= cfg.fragmented_residual_p99_mpx;
    if cons_pm >= cfg.partial_consensus_permille
        && inl_pm >= cfg.partial_inlier_permille
        && partial_resid_ok
    {
        CoplanarConsensusHealth::Partial
    } else {
        CoplanarConsensusHealth::Fragmented
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_counts(w: &mut ByteWriter<'_>, c: &CoplanarConsensusCounts) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 10] = [
        (b"{\"frames\":", c.frames),
        (b",\"locked_frames\":", c.locked_frames),
        (b",\"unlocked_frames\":", c.unlocked_frames),
        (b",\"no_board_frames\":", c.no_board_frames),
        (b",\"total_tags_seen\":", c.total_tags_seen),
        (b",\"total_inlier_tags\":", c.total_inlier_tags),
        (b",\"outlier_tags_rejected\":", c.outlier_tags_rejected),
        (b",\"mean_align_q10\":", u32::from(c.mean_align_q10)),
        (
            b",\"consensus_permille\":",
            u32::from(c.consensus_permille()),
        ),
        (b",\"inlier_permille\":", u32::from(c.inlier_permille())),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &CoplanarDistStats) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 7] = [
        (b"{\"samples\":", d.samples),
        (b",\"avg\":", d.avg),
        (b",\"p50\":", d.p50),
        (b",\"p90\":", d.p90),
        (b",\"p99\":", d.p99),
        (b",\"max\":", d.max),
        (b",\"lifetime_max\":", d.lifetime_max),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`CoplanarConsensusSnapshot`] (strictly omitting any `min` keys).
pub fn write_coplanar_consensus_json(
    snap: &CoplanarConsensusSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    let top: [(&[u8], u32); 4] = [
        (b"\",\"window_samples\":", snap.window_samples),
        (b",\"windows_completed\":", snap.windows_completed),
        (
            b",\"consensus_permille\":",
            u32::from(snap.consensus_permille),
        ),
        (b",\"inlier_permille\":", u32::from(snap.inlier_permille)),
    ];
    for (k, v) in top {
        kv_u32(w, k, v)?;
    }

    let l = snap.last;
    let last_fields: [(&[u8], u32); 5] = [
        (b",\"last\":{\"total_tags\":", u32::from(l.total_tags)),
        (b",\"inlier_tags\":", u32::from(l.inlier_tags)),
        (b",\"outliers_rejected\":", u32::from(l.outliers_rejected)),
        (b",\"mean_align_q10\":", u32::from(l.mean_align_q10)),
        (b",\"worst_residual_mpx\":", l.worst_residual_mpx),
    ];
    for (k, v) in last_fields {
        kv_u32(w, k, v)?;
    }
    w.bytes(b",\"consensus_locked\":")?;
    w.bool_lit(l.consensus_locked)?;
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"worst_residual_mpx\":")?;
    write_dist(w, &snap.worst_residual_mpx)?;
    w.bytes(b",\"inlier_tags\":")?;
    write_dist(w, &snap.inlier_tags)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
