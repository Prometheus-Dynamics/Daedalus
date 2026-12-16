//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! on-chip 6-DOF pose quality & flip detector ([`McuPoseStabilityMonitor`]).
//!
//! Tracks per-tag unit normals `(nx_q10, ny_q10, nz_q10)` (`1024 = 1.0`), 3-D translations
//! `(tx_mm, ty_mm, tz_mm)`, corner jitter (`jitter_mpx`), and perspective skew (`skew_permille`)
//! over double-buffered rolling windows for up to `MAX_TAGS` concurrent tags:
//! - Detects instantaneous IPPE normal flips (`dot_q20 < flip_dot_threshold_q20`, default
//!   `cos(45 deg) = 741_455`) and 3-D Euclidean translation jumps (`> jump_threshold_mm`) in pure
//!   32-bit integer arithmetic.
//! - Maintains double-buffered [`RollingLogLinearHist`] distributions (`AVG / P50 / P90 / P99 /
//!   MAX` + `lifetime_max`, strictly omitting `min`) for `jitter_mpx` and `skew_permille`.
//! - Classifies non-latching [`PoseStabilityHealth`] (`Locked | Jittery | Flipping | Unstable`)
//!   and exports compact zero-`core::fmt` JSON via [`write_pose_stability_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default concurrent tracked tag table size (`16`).
pub const DEFAULT_POSE_MAX_TAGS: usize = 16;
/// Default rolling window length in pose observations (`120`).
pub const DEFAULT_POSE_STABILITY_WINDOW: u32 = 120;
/// Unit magnitude for Q10 fixed-point normal components (`1024 = 1.0`).
pub const POSE_Q10_UNIT: i16 = 1_024;
/// Unit magnitude for Q20 fixed-point dot products (`1_048_576 = 1.0`).
pub const POSE_Q20_UNIT: i32 = 1_048_576;
/// Default IPPE flip dot-product threshold (`cos(45 deg) * 2^20 = 741_455`).
pub const DEFAULT_FLIP_DOT_THRESHOLD_Q20: i32 = 741_455;
/// Default 3-D Euclidean translation jump threshold (`250 mm`).
pub const DEFAULT_JUMP_THRESHOLD_MM: u32 = 250;
/// Default max frame gap before a tag's previous pose is treated as fresh (`5`).
pub const DEFAULT_POSE_MAX_GAP_FRAMES: u16 = 5;

const POSE_HIST_OCTAVES: usize = 16;

/// Non-latching 6-DOF pose stability health classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PoseStabilityHealth {
    #[default]
    Locked = 0,
    Jittery = 1,
    Flipping = 2,
    Unstable = 3,
}

impl PoseStabilityHealth {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Jittery => "jittery",
            Self::Flipping => "flipping",
            Self::Unstable => "unstable",
        }
    }
}

/// Configuration for [`McuPoseStabilityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoseStabilityConfig {
    /// Minimum Q20 normal dot product (`<` triggers pose flip; default `cos(45 deg) = 741_455`).
    pub flip_dot_threshold_q20: i32,
    /// Euclidean translation jump threshold in mm (`>` triggers jump; `0` disables; default `250`).
    pub jump_threshold_mm: u32,
    /// Per-observation high-jitter counter threshold in milli-pixels (`1_500 mpx` = `1.5 px`).
    pub high_jitter_mpx: u32,
    /// Per-observation high-skew counter threshold in permille (`350` = `35%`).
    pub high_skew_permille: u16,
    /// Max frame gap between observations of the same tag to compare continuity (`0` = unlimited).
    pub max_gap_frames: u16,
    /// Window flips (`>=`) entering [`PoseStabilityHealth::Flipping`] (`1`).
    pub flipping_flips: u32,
    /// Window flips (`>=`) entering [`PoseStabilityHealth::Unstable`] (`4`).
    pub unstable_flips: u32,
    /// Window jumps (`>=`) entering [`PoseStabilityHealth::Jittery`] (`1`).
    pub jittery_jumps: u32,
    /// Window jumps (`>=`) entering [`PoseStabilityHealth::Unstable`] (`4`).
    pub unstable_jumps: u32,
    /// Window `jitter_mpx` P99 (`>=`) entering [`PoseStabilityHealth::Jittery`] (`1_500 mpx`).
    pub jittery_jitter_p99_mpx: u32,
    /// Window `jitter_mpx` P99 (`>=`) entering [`PoseStabilityHealth::Unstable`] (`3_500 mpx`).
    pub unstable_jitter_p99_mpx: u32,
    /// Window `skew_permille` P99 (`>=`) entering [`PoseStabilityHealth::Jittery`] (`350`).
    pub jittery_skew_p99_permille: u16,
    /// Window `skew_permille` P99 (`>=`) entering [`PoseStabilityHealth::Unstable`] (`600`).
    pub unstable_skew_p99_permille: u16,
    /// Rolling window length in observations (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0`).
    pub base_shift: u8,
}

impl Default for PoseStabilityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl PoseStabilityConfig {
    pub const fn new() -> Self {
        Self {
            flip_dot_threshold_q20: DEFAULT_FLIP_DOT_THRESHOLD_Q20,
            jump_threshold_mm: DEFAULT_JUMP_THRESHOLD_MM,
            high_jitter_mpx: 1_500,
            high_skew_permille: 350,
            max_gap_frames: DEFAULT_POSE_MAX_GAP_FRAMES,
            flipping_flips: 1,
            unstable_flips: 4,
            jittery_jumps: 1,
            unstable_jumps: 4,
            jittery_jitter_p99_mpx: 1_500,
            unstable_jitter_p99_mpx: 3_500,
            jittery_skew_p99_permille: 350,
            unstable_skew_p99_permille: 600,
            window_samples: DEFAULT_POSE_STABILITY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-tag 6-DOF pose observation fed to [`McuPoseStabilityMonitor::record_pose`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoseObservation {
    pub tag_id: u16,
    /// Tag surface unit normal X in Q10 (`1024 = 1.0`).
    pub nx_q10: i16,
    /// Tag surface unit normal Y in Q10 (`1024 = 1.0`).
    pub ny_q10: i16,
    /// Tag surface unit normal Z in Q10 (`1024 = 1.0`).
    pub nz_q10: i16,
    /// Camera-frame X translation in millimeters.
    pub tx_mm: i32,
    /// Camera-frame Y translation in millimeters.
    pub ty_mm: i32,
    /// Camera-frame Z translation in millimeters.
    pub tz_mm: i32,
    /// Corner jitter in milli-pixels.
    pub jitter_mpx: u32,
    /// Perspective skew metric in permille (`0..=1000`).
    pub skew_permille: u16,
}

/// Immediate per-observation outcome returned by [`McuPoseStabilityMonitor::record_pose`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoseStabilityOutcome {
    pub tag_id: u16,
    pub continuous: bool,
    pub dot_q20: i32,
    pub jump_mm: u32,
    pub pose_flip: bool,
    pub translation_jump: bool,
    pub high_jitter: bool,
    pub high_skew: bool,
    pub health: PoseStabilityHealth,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoseDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl PoseDistStats {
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
    fn from_rolling(hist: &RollingLogLinearHist<POSE_HIST_OCTAVES>) -> Self {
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

/// Per-window or lifetime pose stability event counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoseStabilityCounts {
    pub observations: u32,
    pub pose_flips: u32,
    pub translation_jumps: u32,
    pub high_jitter_frames: u32,
    pub high_skew_frames: u32,
    pub max_jump_mm: u32,
}

impl PoseStabilityCounts {
    pub const EMPTY: Self = Self {
        observations: 0,
        pose_flips: 0,
        translation_jumps: 0,
        high_jitter_frames: 0,
        high_skew_frames: 0,
        max_jump_mm: 0,
    };

    #[inline]
    fn record(&mut self, flip: bool, jump: bool, high_jitter: bool, high_skew: bool, jump_mm: u32) {
        self.observations = self.observations.saturating_add(1);
        if flip {
            self.pose_flips = self.pose_flips.saturating_add(1);
        }
        if jump {
            self.translation_jumps = self.translation_jumps.saturating_add(1);
        }
        if high_jitter {
            self.high_jitter_frames = self.high_jitter_frames.saturating_add(1);
        }
        if high_skew {
            self.high_skew_frames = self.high_skew_frames.saturating_add(1);
        }
        if jump_mm > self.max_jump_mm {
            self.max_jump_mm = jump_mm;
        }
    }
}

/// Per-tag tracked pose history entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoseTagTrack {
    pub occupied: bool,
    pub tag_id: u16,
    pub last_frame: u32,
    pub nx_q10: i16,
    pub ny_q10: i16,
    pub nz_q10: i16,
    pub tx_mm: i32,
    pub ty_mm: i32,
    pub tz_mm: i32,
    pub last_dot_q20: i32,
    pub last_jump_mm: u32,
    pub observations: u32,
    pub flips: u32,
    pub jumps: u32,
}

impl PoseTagTrack {
    pub const EMPTY: Self = Self {
        occupied: false,
        tag_id: 0,
        last_frame: 0,
        nx_q10: 0,
        ny_q10: 0,
        nz_q10: POSE_Q10_UNIT,
        tx_mm: 0,
        ty_mm: 0,
        tz_mm: 0,
        last_dot_q20: POSE_Q20_UNIT,
        last_jump_mm: 0,
        observations: 0,
        flips: 0,
        jumps: 0,
    };
}

/// Complete point-in-time snapshot of [`McuPoseStabilityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoseStabilitySnapshot {
    pub health: PoseStabilityHealth,
    pub tracked_tags: u8,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub last: PoseStabilityOutcome,
    pub window: PoseStabilityCounts,
    pub lifetime: PoseStabilityCounts,
    pub jitter_mpx: PoseDistStats,
    pub skew_permille: PoseDistStats,
}

impl PoseStabilitySnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_pose_stability_json(self, out)
    }
}

/// Pure 32-bit Q20 dot product of two Q10 unit normals `(nx, ny, nz) · (px, py, pz)`.
#[inline]
pub const fn normal_dot_q20(
    nx_q10: i16,
    ny_q10: i16,
    nz_q10: i16,
    px_q10: i16,
    py_q10: i16,
    pz_q10: i16,
) -> i32 {
    (nx_q10 as i32) * (px_q10 as i32)
        + (ny_q10 as i32) * (py_q10 as i32)
        + (nz_q10 as i32) * (pz_q10 as i32)
}

/// Pure 32-bit integer square root `floor(sqrt(n))` with zero floats and zero 64-bit math.
pub const fn isqrt_u32(n: u32) -> u32 {
    let mut rem = n;
    let mut res = 0u32;
    let mut bit = 1u32 << 30;
    while bit > rem {
        bit >>= 2;
    }
    while bit != 0 {
        if rem >= res + bit {
            rem -= res + bit;
            res = (res >> 1) + bit;
        } else {
            res >>= 1;
        }
        bit >>= 2;
    }
    res
}

/// Pure 32-bit Euclidean 3-D distance `floor(sqrt(dx^2 + dy^2 + dz^2))` with zero 64-bit math.
pub const fn dist3_mm(dx: u32, dy: u32, dz: u32) -> u32 {
    let max_axis = if dx >= dy && dx >= dz {
        dx
    } else if dy >= dz {
        dy
    } else {
        dz
    };
    if max_axis <= 37_000 {
        isqrt_u32(dx * dx + dy * dy + dz * dz)
    } else {
        let mut shift = 0u32;
        let mut m = max_axis;
        while m > 37_000 {
            m >>= 1;
            shift += 1;
        }
        let sx = dx >> shift;
        let sy = dy >> shift;
        let sz = dz >> shift;
        let r = isqrt_u32(sx * sx + sy * sy + sz * sz);
        if shift >= 32 || r > (u32::MAX >> shift) {
            u32::MAX
        } else {
            r << shift
        }
    }
}

/// Exact pure-32-bit check for `sqrt(dx^2 + dy^2 + dz^2) > threshold_mm` (zero floats / zero `u64`).
#[inline]
pub const fn jump_exceeds_mm(dx: u32, dy: u32, dz: u32, threshold_mm: u32) -> bool {
    if dx > threshold_mm || dy > threshold_mm || dz > threshold_mm {
        return true;
    }
    if threshold_mm <= 37_000 {
        dx * dx + dy * dy + dz * dz > threshold_mm * threshold_mm
    } else {
        let sx = dx >> 4;
        let sy = dy >> 4;
        let sz = dz >> 4;
        let st = threshold_mm >> 4;
        sx * sx + sy * sy + sz * sz > st * st
    }
}

/// Zero-alloc `#![no_std]` pure-32-bit on-chip 6-DOF pose stability & flip detector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuPoseStabilityMonitor<const MAX_TAGS: usize = DEFAULT_POSE_MAX_TAGS> {
    cfg: PoseStabilityConfig,
    tags: [PoseTagTrack; MAX_TAGS],
    last: PoseStabilityOutcome,
    active_counts: PoseStabilityCounts,
    published_counts: PoseStabilityCounts,
    lifetime_counts: PoseStabilityCounts,
    jitter_hist: RollingLogLinearHist<POSE_HIST_OCTAVES>,
    skew_hist: RollingLogLinearHist<POSE_HIST_OCTAVES>,
}

impl Default for McuPoseStabilityMonitor<DEFAULT_POSE_MAX_TAGS> {
    fn default() -> Self {
        Self::new(PoseStabilityConfig::default())
    }
}

impl<const MAX_TAGS: usize> McuPoseStabilityMonitor<MAX_TAGS> {
    /// Creates a new pose stability monitor with sanitized `cfg`.
    pub const fn new(cfg: PoseStabilityConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            jitter_hist: RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift),
            skew_hist: RollingLogLinearHist::with_base_shift(cfg.window_samples, cfg.base_shift),
            cfg,
            tags: [PoseTagTrack::EMPTY; MAX_TAGS],
            last: PoseStabilityOutcome {
                tag_id: 0,
                continuous: false,
                dot_q20: POSE_Q20_UNIT,
                jump_mm: 0,
                pose_flip: false,
                translation_jump: false,
                high_jitter: false,
                high_skew: false,
                health: PoseStabilityHealth::Locked,
            },
            active_counts: PoseStabilityCounts::EMPTY,
            published_counts: PoseStabilityCounts::EMPTY,
            lifetime_counts: PoseStabilityCounts::EMPTY,
        }
    }

    #[inline]
    pub const fn config(&self) -> &PoseStabilityConfig {
        &self.cfg
    }

    /// Updates thresholds live without clearing tag history or histograms.
    pub fn set_config(&mut self, cfg: PoseStabilityConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Looks up the tracked history for `tag_id` if currently in the LRU table.
    pub fn get_tag(&self, tag_id: u16) -> Option<&PoseTagTrack> {
        self.tags
            .iter()
            .find(|slot| slot.occupied && slot.tag_id == tag_id)
    }

    /// Records one 6-DOF pose observation on `frame_idx`, checks for IPPE normal flips and 3-D
    /// translation jumps against the tag's previous pose, updates rolling histograms, and returns
    /// the immediate [`PoseStabilityOutcome`].
    pub fn record_pose(&mut self, frame_idx: u32, sample: PoseObservation) -> PoseStabilityOutcome {
        let skew_pm = if sample.skew_permille > 1_000 {
            1_000
        } else {
            sample.skew_permille
        };

        let mut continuous = false;
        let mut dot_q20 = POSE_Q20_UNIT;
        let mut jump_mm = 0u32;
        let mut pose_flip = false;
        let mut translation_jump = false;

        if MAX_TAGS > 0 {
            let mut slot_idx = None;
            let mut free_idx = None;
            let mut oldest_idx = 0usize;
            let mut oldest_age = 0u32;

            for (i, slot) in self.tags.iter().enumerate() {
                if !slot.occupied {
                    if free_idx.is_none() {
                        free_idx = Some(i);
                    }
                    continue;
                }
                if slot.tag_id == sample.tag_id {
                    slot_idx = Some(i);
                    break;
                }
                let age = frame_idx.wrapping_sub(slot.last_frame);
                if age >= oldest_age {
                    oldest_age = age;
                    oldest_idx = i;
                }
            }

            if let Some(idx) = slot_idx {
                let slot = &mut self.tags[idx];
                let gap = frame_idx.wrapping_sub(slot.last_frame);
                continuous =
                    self.cfg.max_gap_frames == 0 || gap <= u32::from(self.cfg.max_gap_frames);
                if continuous {
                    dot_q20 = normal_dot_q20(
                        sample.nx_q10,
                        sample.ny_q10,
                        sample.nz_q10,
                        slot.nx_q10,
                        slot.ny_q10,
                        slot.nz_q10,
                    );
                    let dx = sample.tx_mm.abs_diff(slot.tx_mm);
                    let dy = sample.ty_mm.abs_diff(slot.ty_mm);
                    let dz = sample.tz_mm.abs_diff(slot.tz_mm);
                    jump_mm = dist3_mm(dx, dy, dz);
                    pose_flip = dot_q20 < self.cfg.flip_dot_threshold_q20;
                    translation_jump = self.cfg.jump_threshold_mm > 0
                        && jump_exceeds_mm(dx, dy, dz, self.cfg.jump_threshold_mm);
                }
                slot.last_frame = frame_idx;
                slot.nx_q10 = sample.nx_q10;
                slot.ny_q10 = sample.ny_q10;
                slot.nz_q10 = sample.nz_q10;
                slot.tx_mm = sample.tx_mm;
                slot.ty_mm = sample.ty_mm;
                slot.tz_mm = sample.tz_mm;
                slot.last_dot_q20 = dot_q20;
                slot.last_jump_mm = jump_mm;
                slot.observations = slot.observations.saturating_add(1);
                if pose_flip {
                    slot.flips = slot.flips.saturating_add(1);
                }
                if translation_jump {
                    slot.jumps = slot.jumps.saturating_add(1);
                }
            } else {
                let idx = free_idx.unwrap_or(oldest_idx);
                self.tags[idx] = PoseTagTrack {
                    occupied: true,
                    tag_id: sample.tag_id,
                    last_frame: frame_idx,
                    nx_q10: sample.nx_q10,
                    ny_q10: sample.ny_q10,
                    nz_q10: sample.nz_q10,
                    tx_mm: sample.tx_mm,
                    ty_mm: sample.ty_mm,
                    tz_mm: sample.tz_mm,
                    last_dot_q20: POSE_Q20_UNIT,
                    last_jump_mm: 0,
                    observations: 1,
                    flips: 0,
                    jumps: 0,
                };
            }
        }

        let high_jitter =
            self.cfg.high_jitter_mpx > 0 && sample.jitter_mpx > self.cfg.high_jitter_mpx;
        let high_skew = self.cfg.high_skew_permille > 0 && skew_pm > self.cfg.high_skew_permille;

        self.active_counts
            .record(pose_flip, translation_jump, high_jitter, high_skew, jump_mm);
        self.lifetime_counts
            .record(pose_flip, translation_jump, high_jitter, high_skew, jump_mm);

        let rolled = self.jitter_hist.record(sample.jitter_mpx);
        let _ = self.skew_hist.record(u32::from(skew_pm));
        if rolled {
            self.published_counts = self.active_counts;
            self.active_counts = PoseStabilityCounts::EMPTY;
        }

        let health = self.classify_health();
        let outcome = PoseStabilityOutcome {
            tag_id: sample.tag_id,
            continuous,
            dot_q20,
            jump_mm,
            pose_flip,
            translation_jump,
            high_jitter,
            high_skew,
            health,
        };
        self.last = outcome;
        outcome
    }

    #[inline]
    pub fn health(&self) -> PoseStabilityHealth {
        self.classify_health()
    }

    /// Returns a point-in-time [`PoseStabilitySnapshot`].
    pub fn snapshot(&self) -> PoseStabilitySnapshot {
        let mut tracked_tags = 0u8;
        for slot in &self.tags {
            if slot.occupied {
                tracked_tags = tracked_tags.saturating_add(1);
            }
        }
        let window = self.window_counts();
        let jitter = PoseDistStats::from_rolling(&self.jitter_hist);
        let skew = PoseDistStats::from_rolling(&self.skew_hist);
        PoseStabilitySnapshot {
            health: classify_from(&self.cfg, &window, &jitter, &skew),
            tracked_tags,
            window_samples: self.cfg.window_samples,
            windows_completed: self.jitter_hist.windows_completed(),
            last: self.last,
            window,
            lifetime: self.lifetime_counts,
            jitter_mpx: jitter,
            skew_permille: skew,
        }
    }

    /// Clears tag history, counters, and rolling histograms while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_pose_stability_json(&snap, out)
    }

    #[inline]
    fn window_counts(&self) -> PoseStabilityCounts {
        if self.jitter_hist.windows_completed() > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    #[inline]
    fn classify_health(&self) -> PoseStabilityHealth {
        let win = self.window_counts();
        let jitter = PoseDistStats::from_rolling(&self.jitter_hist);
        let skew = PoseDistStats::from_rolling(&self.skew_hist);
        classify_from(&self.cfg, &win, &jitter, &skew)
    }
}

const fn sanitize_config(mut cfg: PoseStabilityConfig) -> PoseStabilityConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn classify_from(
    cfg: &PoseStabilityConfig,
    win: &PoseStabilityCounts,
    jitter: &PoseDistStats,
    skew: &PoseDistStats,
) -> PoseStabilityHealth {
    let unstable = (cfg.unstable_flips > 0 && win.pose_flips >= cfg.unstable_flips)
        || (cfg.unstable_jumps > 0 && win.translation_jumps >= cfg.unstable_jumps)
        || (win.pose_flips > 0 && win.translation_jumps > 0)
        || (cfg.unstable_jitter_p99_mpx > 0 && jitter.p99 >= cfg.unstable_jitter_p99_mpx)
        || (cfg.unstable_skew_p99_permille > 0
            && skew.p99 >= cfg.unstable_skew_p99_permille as u32);
    if unstable {
        return PoseStabilityHealth::Unstable;
    }
    if cfg.flipping_flips > 0 && win.pose_flips >= cfg.flipping_flips {
        return PoseStabilityHealth::Flipping;
    }
    let jittery = (cfg.jittery_jumps > 0 && win.translation_jumps >= cfg.jittery_jumps)
        || (cfg.jittery_jitter_p99_mpx > 0 && jitter.p99 >= cfg.jittery_jitter_p99_mpx)
        || (cfg.jittery_skew_p99_permille > 0 && skew.p99 >= cfg.jittery_skew_p99_permille as u32);
    if jittery {
        PoseStabilityHealth::Jittery
    } else {
        PoseStabilityHealth::Locked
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

fn write_counts(w: &mut ByteWriter<'_>, c: &PoseStabilityCounts) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 6] = [
        (b"{\"observations\":", c.observations),
        (b",\"pose_flips\":", c.pose_flips),
        (b",\"translation_jumps\":", c.translation_jumps),
        (b",\"high_jitter_frames\":", c.high_jitter_frames),
        (b",\"high_skew_frames\":", c.high_skew_frames),
        (b",\"max_jump_mm\":", c.max_jump_mm),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &PoseDistStats) -> Result<(), WebFrameError> {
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
/// [`PoseStabilitySnapshot`] (strictly omitting any `min` keys).
pub fn write_pose_stability_json(
    snap: &PoseStabilitySnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"health\":\"")?;
    w.bytes(snap.health.as_str().as_bytes())?;
    kv_u32(w, b"\",\"tracked_tags\":", u32::from(snap.tracked_tags))?;
    kv_u32(w, b",\"window_samples\":", snap.window_samples)?;
    kv_u32(w, b",\"windows_completed\":", snap.windows_completed)?;

    kv_u32(w, b",\"last\":{\"tag_id\":", u32::from(snap.last.tag_id))?;
    kv_i32(w, b",\"dot_q20\":", snap.last.dot_q20)?;
    kv_u32(w, b",\"jump_mm\":", snap.last.jump_mm)?;
    w.bytes(b",\"pose_flip\":")?;
    w.bool_lit(snap.last.pose_flip)?;
    w.bytes(b",\"translation_jump\":")?;
    w.bool_lit(snap.last.translation_jump)?;
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"jitter_mpx\":")?;
    write_dist(w, &snap.jitter_mpx)?;
    w.bytes(b",\"skew_permille\":")?;
    write_dist(w, &snap.skew_permille)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
