//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! real-time vision pipeline frame budget tracker ([`McuVisionPipelineBudget`]).
//!
//! Measures each frame's five-stage vision breakdown (`detect_us`, `pose_us`, `overlay_us`,
//! `encode_us`, `comms_us`) against a configured `target_period_us` (e.g. `20_000..25_000 us`
//! for 40-50 Hz loops):
//! - Derives `total_us`, signed `headroom_signed_us`, clamped non-negative `headroom_us`,
//!   `overrun_us`, per-frame `dominant_stage` ([`VisionBudgetStage`]: `Detect | Pose | Overlay |
//!   Encode | Comms`), and pure-32-bit `utilization_permille`.
//! - Computes double-buffered [`RollingLogLinearHist`] `AVG / P50 / P90 / P99 / MAX` +
//!   `lifetime_max` (strictly omitting `min`) for `total_us`, `headroom_us`, and every stage.
//! - Tracks `overrun_frames`, `overrun_rate_permille`, window `dominant_stage`, and non-latching
//!   [`BudgetVerdict`] (`OnBudget | Tight | Overrun`), and exports compact `/v1/vision/budget`
//!   JSON via [`write_vision_pipeline_budget_json`] (strictly zero `min` keys).

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of vision pipeline budget stages (`5`).
pub const VISION_PIPELINE_STAGE_COUNT: usize = 5;
/// Default log-linear histogram octave count (`16`, covering `0..262_143 us` at `base_shift=0`).
pub const DEFAULT_VISION_BUDGET_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_VISION_BUDGET_WINDOW: u32 = 120;
/// Default target frame period (`20_000 us` = `50 Hz`).
pub const DEFAULT_VISION_TARGET_PERIOD_US: u32 = 20_000;
/// Default P99 utilization threshold (`>=`) entering [`BudgetVerdict::Tight`] (`850` = `85.0%`).
pub const DEFAULT_VISION_TIGHT_UTIL_PERMILLE: u16 = 850;
/// Default overrun rate (`>=`) entering [`BudgetVerdict::Overrun`] (`50` = `5.0%`).
pub const DEFAULT_VISION_OVERRUN_RATE_PERMILLE: u16 = 50;

/// Canonical five-stage vision pipeline breakdown identifier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum VisionBudgetStage {
    #[default]
    Detect = 0,
    Pose = 1,
    Overlay = 2,
    Encode = 3,
    Comms = 4,
}

impl VisionBudgetStage {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn from_index(idx: usize) -> Self {
        match idx {
            0 => Self::Detect,
            1 => Self::Pose,
            2 => Self::Overlay,
            3 => Self::Encode,
            _ => Self::Comms,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Detect => "detect",
            Self::Pose => "pose",
            Self::Overlay => "overlay",
            Self::Encode => "encode",
            Self::Comms => "comms",
        }
    }
}

/// Non-latching real-time vision frame budget compliance verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BudgetVerdict {
    #[default]
    OnBudget = 0,
    Tight = 1,
    Overrun = 2,
}

impl BudgetVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OnBudget => "on_budget",
            Self::Tight => "tight",
            Self::Overrun => "overrun",
        }
    }
}

/// Configuration for [`McuVisionPipelineBudget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionPipelineBudgetConfig {
    /// Hard frame period budget in microseconds (`0` clamps to `1`; e.g. `20_000` for 50 Hz).
    pub target_period_us: u32,
    /// P99 utilization permille (`>=`) entering [`BudgetVerdict::Tight`] (`850`).
    pub tight_util_permille: u16,
    /// Window overrun rate permille (`>=`) entering [`BudgetVerdict::Overrun`] (`50`).
    pub overrun_rate_permille_threshold: u16,
    /// Rolling window length in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0`).
    pub base_shift: u8,
}

impl Default for VisionPipelineBudgetConfig {
    fn default() -> Self {
        Self::new(DEFAULT_VISION_TARGET_PERIOD_US)
    }
}

impl VisionPipelineBudgetConfig {
    pub const fn new(target_period_us: u32) -> Self {
        Self {
            target_period_us,
            tight_util_permille: DEFAULT_VISION_TIGHT_UTIL_PERMILLE,
            overrun_rate_permille_threshold: DEFAULT_VISION_OVERRUN_RATE_PERMILLE,
            window_samples: DEFAULT_VISION_BUDGET_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame five-stage microsecond breakdown fed to [`McuVisionPipelineBudget::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionStageTimings {
    pub detect_us: u32,
    pub pose_us: u32,
    pub overlay_us: u32,
    pub encode_us: u32,
    pub comms_us: u32,
}

impl VisionStageTimings {
    /// Returns stages in canonical [`VisionBudgetStage`] order.
    #[inline]
    pub const fn as_array(self) -> [u32; VISION_PIPELINE_STAGE_COUNT] {
        [
            self.detect_us,
            self.pose_us,
            self.overlay_us,
            self.encode_us,
            self.comms_us,
        ]
    }

    /// Saturating total frame time in microseconds across all five stages.
    #[inline]
    pub const fn total_us(self) -> u32 {
        self.detect_us
            .saturating_add(self.pose_us)
            .saturating_add(self.overlay_us)
            .saturating_add(self.encode_us)
            .saturating_add(self.comms_us)
    }

    /// Stage with the largest microsecond duration (ties break in pipeline order).
    #[inline]
    pub const fn dominant_stage(self) -> VisionBudgetStage {
        let vals = self.as_array();
        let mut best_idx = 0usize;
        let mut best_val = vals[0];
        let mut i = 1usize;
        while i < VISION_PIPELINE_STAGE_COUNT {
            if vals[i] > best_val {
                best_val = vals[i];
                best_idx = i;
            }
            i += 1;
        }
        VisionBudgetStage::from_index(best_idx)
    }
}

/// Immediate per-frame evaluation returned by [`McuVisionPipelineBudget::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionPipelineFrameOutcome {
    pub stages: VisionStageTimings,
    pub total_us: u32,
    /// Signed remaining budget (`target_period_us - total_us`, negative on overrun).
    pub headroom_signed_us: i32,
    /// Non-negative clamped remaining budget (`target_period_us.saturating_sub(total_us)`).
    pub headroom_us: u32,
    /// Amount over `target_period_us` (`0` when on budget).
    pub overrun_us: u32,
    pub utilization_permille: u16,
    pub overrun: bool,
    pub dominant_stage: VisionBudgetStage,
    pub verdict: BudgetVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionBudgetDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl VisionBudgetDistStats {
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

/// Per-window or lifetime overrun & dominance counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionBudgetCounts {
    pub frames: u32,
    pub overrun_frames: u32,
    pub max_overrun_us: u32,
}

impl VisionBudgetCounts {
    pub const EMPTY: Self = Self {
        frames: 0,
        overrun_frames: 0,
        max_overrun_us: 0,
    };

    /// Pure 32-bit `overrun_frames * 1000 / frames` (`0` when `frames == 0`).
    #[inline]
    pub const fn overrun_rate_permille(&self) -> u16 {
        permille_u32(self.overrun_frames, self.frames)
    }

    #[inline]
    fn record(&mut self, overrun: bool, overrun_us: u32) {
        self.frames = self.frames.saturating_add(1);
        if overrun {
            self.overrun_frames = self.overrun_frames.saturating_add(1);
            if overrun_us > self.max_overrun_us {
                self.max_overrun_us = overrun_us;
            }
        }
    }
}

/// Complete point-in-time snapshot of [`McuVisionPipelineBudget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionPipelineBudgetSnapshot {
    pub verdict: BudgetVerdict,
    pub target_period_us: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub overrun_frames: u32,
    pub overrun_rate_permille: u16,
    pub dominant_stage: VisionBudgetStage,
    pub last: VisionPipelineFrameOutcome,
    pub window: VisionBudgetCounts,
    pub lifetime: VisionBudgetCounts,
    pub total_us: VisionBudgetDistStats,
    pub headroom_us: VisionBudgetDistStats,
    pub stages: [VisionBudgetDistStats; VISION_PIPELINE_STAGE_COUNT],
}

impl VisionPipelineBudgetSnapshot {
    /// Returns the rolling distribution stats for `stage`.
    #[inline]
    pub const fn stage(&self, stage: VisionBudgetStage) -> &VisionBudgetDistStats {
        &self.stages[stage.index()]
    }

    /// Serializes this snapshot into compact `/v1/vision/budget` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_vision_pipeline_budget_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` real-time vision pipeline budget & per-stage breakdown monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuVisionPipelineBudget<const OCTAVES: usize = DEFAULT_VISION_BUDGET_OCTAVES> {
    cfg: VisionPipelineBudgetConfig,
    last: VisionPipelineFrameOutcome,
    active_counts: VisionBudgetCounts,
    published_counts: VisionBudgetCounts,
    lifetime_counts: VisionBudgetCounts,
    total_hist: RollingLogLinearHist<OCTAVES>,
    headroom_hist: RollingLogLinearHist<OCTAVES>,
    stage_hists: [RollingLogLinearHist<OCTAVES>; VISION_PIPELINE_STAGE_COUNT],
}

impl Default for McuVisionPipelineBudget<DEFAULT_VISION_BUDGET_OCTAVES> {
    fn default() -> Self {
        Self::new(VisionPipelineBudgetConfig::default())
    }
}

impl<const OCTAVES: usize> McuVisionPipelineBudget<OCTAVES> {
    /// Creates a new vision pipeline budget monitor with sanitized `cfg`.
    pub const fn new(cfg: VisionPipelineBudgetConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift);
        Self {
            cfg,
            last: VisionPipelineFrameOutcome {
                stages: VisionStageTimings {
                    detect_us: 0,
                    pose_us: 0,
                    overlay_us: 0,
                    encode_us: 0,
                    comms_us: 0,
                },
                total_us: 0,
                headroom_signed_us: clamp_u32_to_i32(cfg.target_period_us),
                headroom_us: cfg.target_period_us,
                overrun_us: 0,
                utilization_permille: 0,
                overrun: false,
                dominant_stage: VisionBudgetStage::Detect,
                verdict: BudgetVerdict::OnBudget,
            },
            active_counts: VisionBudgetCounts::EMPTY,
            published_counts: VisionBudgetCounts::EMPTY,
            lifetime_counts: VisionBudgetCounts::EMPTY,
            total_hist: h,
            headroom_hist: h,
            stage_hists: [h; VISION_PIPELINE_STAGE_COUNT],
        }
    }

    #[inline]
    pub const fn config(&self) -> &VisionPipelineBudgetConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: VisionPipelineBudgetConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Records one frame's five-stage microsecond breakdown, updates rolling distributions and
    /// overrun counters, and returns the immediate [`VisionPipelineFrameOutcome`].
    pub fn record_frame(&mut self, stages: VisionStageTimings) -> VisionPipelineFrameOutcome {
        let total_us = stages.total_us();
        let target = self.cfg.target_period_us;
        let headroom_us = target.saturating_sub(total_us);
        let overrun_us = total_us.saturating_sub(target);
        let overrun = total_us > target;
        let headroom_signed_us = if total_us <= target {
            clamp_u32_to_i32(headroom_us)
        } else {
            let mag = clamp_u32_to_i32(overrun_us);
            -mag
        };
        let utilization_permille = util_permille_u32(total_us, target);
        let frame_dom = stages.dominant_stage();

        self.active_counts.record(overrun, overrun_us);
        self.lifetime_counts.record(overrun, overrun_us);

        let rolled = self.total_hist.record(total_us);
        let _ = self.headroom_hist.record(headroom_us);
        let arr = stages.as_array();
        for (hist, &val) in self.stage_hists.iter_mut().zip(arr.iter()) {
            let _ = hist.record(val);
        }
        if rolled {
            self.published_counts = self.active_counts;
            self.active_counts = VisionBudgetCounts::EMPTY;
        }

        let verdict = self.verdict();
        let outcome = VisionPipelineFrameOutcome {
            stages,
            total_us,
            headroom_signed_us,
            headroom_us,
            overrun_us,
            utilization_permille,
            overrun,
            dominant_stage: frame_dom,
            verdict,
        };
        self.last = outcome;
        outcome
    }

    /// Current non-latching [`BudgetVerdict`].
    #[inline]
    pub fn verdict(&self) -> BudgetVerdict {
        let win = self.window_counts();
        let total = VisionBudgetDistStats::from_rolling(&self.total_hist);
        classify_verdict(&self.cfg, &win, &total)
    }

    /// Returns a point-in-time [`VisionPipelineBudgetSnapshot`].
    pub fn snapshot(&self) -> VisionPipelineBudgetSnapshot {
        let win = self.window_counts();
        let total = VisionBudgetDistStats::from_rolling(&self.total_hist);
        let headroom = VisionBudgetDistStats::from_rolling(&self.headroom_hist);
        let stages = [
            VisionBudgetDistStats::from_rolling(&self.stage_hists[0]),
            VisionBudgetDistStats::from_rolling(&self.stage_hists[1]),
            VisionBudgetDistStats::from_rolling(&self.stage_hists[2]),
            VisionBudgetDistStats::from_rolling(&self.stage_hists[3]),
            VisionBudgetDistStats::from_rolling(&self.stage_hists[4]),
        ];
        let dominant_stage = window_dominant_stage(&stages);
        VisionPipelineBudgetSnapshot {
            verdict: classify_verdict(&self.cfg, &win, &total),
            target_period_us: self.cfg.target_period_us,
            window_samples: self.cfg.window_samples,
            windows_completed: self.total_hist.windows_completed(),
            overrun_frames: win.overrun_frames,
            overrun_rate_permille: win.overrun_rate_permille(),
            dominant_stage,
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            total_us: total,
            headroom_us: headroom,
            stages,
        }
    }

    /// Clears all rolling histograms and counters while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact `/v1/vision/budget` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_vision_pipeline_budget_json(&snap, out)
    }

    #[inline]
    fn window_counts(&self) -> VisionBudgetCounts {
        if self.total_hist.windows_completed() > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }
}

const fn sanitize_config(mut cfg: VisionPipelineBudgetConfig) -> VisionPipelineBudgetConfig {
    if cfg.target_period_us == 0 {
        cfg.target_period_us = 1;
    }
    if cfg.tight_util_permille > 1_000 {
        cfg.tight_util_permille = 1_000;
    }
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

#[inline]
const fn clamp_u32_to_i32(v: u32) -> i32 {
    if v > i32::MAX as u32 {
        i32::MAX
    } else {
        v as i32
    }
}

#[inline]
const fn permille_of_u32(val: u32, pm: u16) -> u32 {
    let p = pm as u32;
    (val / 1_000)
        .saturating_mul(p)
        .saturating_add(((val % 1_000) * p) / 1_000)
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

#[inline]
const fn util_permille_u32(total_us: u32, target_period_us: u32) -> u16 {
    if target_period_us == 0 {
        return 0;
    }
    let q = total_us / target_period_us;
    let r = total_us % target_period_us;
    let hi = q.saturating_mul(1_000);
    let frac = if r <= (u32::MAX / 1_000) {
        (r * 1_000) / target_period_us
    } else {
        let d = target_period_us >> 10;
        match ((r >> 10) * 1_000).checked_div(d) {
            Some(v) => v,
            None => 0,
        }
    };
    let out = hi.saturating_add(frac);
    if out > u16::MAX as u32 {
        u16::MAX
    } else {
        out as u16
    }
}

const fn window_dominant_stage(
    stages: &[VisionBudgetDistStats; VISION_PIPELINE_STAGE_COUNT],
) -> VisionBudgetStage {
    let mut best_idx = 0usize;
    let mut i = 1usize;
    while i < VISION_PIPELINE_STAGE_COUNT {
        let a = &stages[i];
        let b = &stages[best_idx];
        if a.avg > b.avg || (a.avg == b.avg && a.max > b.max) {
            best_idx = i;
        }
        i += 1;
    }
    VisionBudgetStage::from_index(best_idx)
}

const fn classify_verdict(
    cfg: &VisionPipelineBudgetConfig,
    win: &VisionBudgetCounts,
    total: &VisionBudgetDistStats,
) -> BudgetVerdict {
    if win.frames == 0 {
        return BudgetVerdict::OnBudget;
    }
    let rate = win.overrun_rate_permille();
    if total.p99 > cfg.target_period_us
        || (cfg.overrun_rate_permille_threshold > 0 && rate >= cfg.overrun_rate_permille_threshold)
    {
        return BudgetVerdict::Overrun;
    }
    let tight_us = permille_of_u32(cfg.target_period_us, cfg.tight_util_permille);
    if win.overrun_frames > 0 || total.max > cfg.target_period_us || total.p99 >= tight_us {
        BudgetVerdict::Tight
    } else {
        BudgetVerdict::OnBudget
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_counts(w: &mut ByteWriter<'_>, c: &VisionBudgetCounts) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 4] = [
        (b"{\"frames\":", c.frames),
        (b",\"overrun_frames\":", c.overrun_frames),
        (
            b",\"overrun_rate_permille\":",
            u32::from(c.overrun_rate_permille()),
        ),
        (b",\"max_overrun_us\":", c.max_overrun_us),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &VisionBudgetDistStats) -> Result<(), WebFrameError> {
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
/// [`VisionPipelineBudgetSnapshot`] suitable for `/v1/vision/budget` (strictly omitting any `min`
/// keys).
pub fn write_vision_pipeline_budget_json(
    snap: &VisionPipelineBudgetSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"dominant_stage\":\"")?;
    w.bytes(snap.dominant_stage.as_str().as_bytes())?;
    let top: [(&[u8], u32); 5] = [
        (b"\",\"target_period_us\":", snap.target_period_us),
        (b",\"window_samples\":", snap.window_samples),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"overrun_frames\":", snap.overrun_frames),
        (
            b",\"overrun_rate_permille\":",
            u32::from(snap.overrun_rate_permille),
        ),
    ];
    for (k, v) in top {
        kv_u32(w, k, v)?;
    }

    let l = snap.last;
    let last_u: [(&[u8], u32); 9] = [
        (b",\"last\":{\"detect_us\":", l.stages.detect_us),
        (b",\"pose_us\":", l.stages.pose_us),
        (b",\"overlay_us\":", l.stages.overlay_us),
        (b",\"encode_us\":", l.stages.encode_us),
        (b",\"comms_us\":", l.stages.comms_us),
        (b",\"total_us\":", l.total_us),
        (b",\"headroom_us\":", l.headroom_us),
        (b",\"overrun_us\":", l.overrun_us),
        (
            b",\"utilization_permille\":",
            u32::from(l.utilization_permille),
        ),
    ];
    for (k, v) in last_u {
        kv_u32(w, k, v)?;
    }
    kv_i32(w, b",\"headroom_signed_us\":", l.headroom_signed_us)?;
    w.bytes(b",\"overrun\":")?;
    w.bool_lit(l.overrun)?;
    w.bytes(b",\"dominant_stage\":\"")?;
    w.bytes(l.dominant_stage.as_str().as_bytes())?;
    w.bytes(b"\"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"total_us\":")?;
    write_dist(w, &snap.total_us)?;
    w.bytes(b",\"headroom_us\":")?;
    write_dist(w, &snap.headroom_us)?;
    w.bytes(b",\"stages\":{")?;
    let keys: [&[u8]; VISION_PIPELINE_STAGE_COUNT] = [
        b"\"detect\":",
        b",\"pose\":",
        b",\"overlay\":",
        b",\"encode\":",
        b",\"comms\":",
    ];
    for (k, d) in keys.iter().zip(snap.stages.iter()) {
        w.bytes(k)?;
        write_dist(w, d)?;
    }
    w.bytes(b"}}")?;
    Ok(writer.len())
}
