//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` guided on-device camera
//! calibration capture session ([`McuSensorCalibSession`]).
//!
//! Tracks spatial coverage across an `8x6` image grid (`grid_mask: u64`, 48 cells), scale
//! diversity (`near | mid | far`), and board tilt diversity (`pitch_pos | pitch_neg | yaw_pos |
//! yaw_neg`). Enforces stability dwell, jitter/sharpness/exposure/tag-count quality gates,
//! capture cooldown spacing, and pose/cell novelty so duplicate shots are skipped cleanly until
//! the session reaches `ReadyToSolve`.

use super::web_frame::{ByteWriter, WebFrameError};

/// Spatial coverage grid width (`8` columns).
pub const CALIB_GRID_COLS: usize = 8;
/// Spatial coverage grid height (`6` rows).
pub const CALIB_GRID_ROWS: usize = 6;
/// Total cells in the `8x6` coverage grid (`48`).
pub const CALIB_GRID_CELLS: usize = CALIB_GRID_COLS * CALIB_GRID_ROWS;

/// Scale diversity bit: target appears far (small image span).
pub const CALIB_SCALE_FAR: u8 = 1 << 0;
/// Scale diversity bit: target appears at mid range.
pub const CALIB_SCALE_MID: u8 = 1 << 1;
/// Scale diversity bit: target appears near (large image span).
pub const CALIB_SCALE_NEAR: u8 = 1 << 2;
/// Bitmask requiring all 3 scale buckets (`far | mid | near`).
pub const CALIB_SCALE_ALL: u8 = CALIB_SCALE_FAR | CALIB_SCALE_MID | CALIB_SCALE_NEAR;

/// Tilt diversity bit: positive board pitch (`>= tilt_threshold_cdeg`).
pub const CALIB_TILT_PITCH_POS: u8 = 1 << 0;
/// Tilt diversity bit: negative board pitch (`<= -tilt_threshold_cdeg`).
pub const CALIB_TILT_PITCH_NEG: u8 = 1 << 1;
/// Tilt diversity bit: positive board yaw (`>= tilt_threshold_cdeg`).
pub const CALIB_TILT_YAW_POS: u8 = 1 << 2;
/// Tilt diversity bit: negative board yaw (`<= -tilt_threshold_cdeg`).
pub const CALIB_TILT_YAW_NEG: u8 = 1 << 3;
/// Bitmask requiring all 4 tilt buckets (`pitch_pos | pitch_neg | yaw_pos | yaw_neg`).
pub const CALIB_TILT_ALL: u8 =
    CALIB_TILT_PITCH_POS | CALIB_TILT_PITCH_NEG | CALIB_TILT_YAW_POS | CALIB_TILT_YAW_NEG;

/// Cause why a candidate calibration frame was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CalibRejectReason {
    TooFewTags = 0,
    BadExposure = 1,
    Blurry = 2,
    TooMuchJitter = 3,
    CooldownActive = 4,
    RedundantView = 5,
}

impl CalibRejectReason {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TooFewTags => "too_few_tags",
            Self::BadExposure => "bad_exposure",
            Self::Blurry => "blurry",
            Self::TooMuchJitter => "too_much_jitter",
            Self::CooldownActive => "cooldown_active",
            Self::RedundantView => "redundant_view",
        }
    }
}

/// Interactive capture guidance decision returned by [`McuSensorCalibSession::record_observation`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum CalibCaptureDecision {
    #[default]
    Waiting,
    HoldSteady {
        dwell_progress: u16,
    },
    CaptureAccepted {
        shot_index: u16,
        cell: u8,
        progress_permille: u16,
    },
    Rejected(CalibRejectReason),
    ReadyToSolve,
}

impl CalibCaptureDecision {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::HoldSteady { .. } => "hold_steady",
            Self::CaptureAccepted { .. } => "capture_accepted",
            Self::Rejected(_) => "rejected",
            Self::ReadyToSolve => "ready_to_solve",
        }
    }
}

/// Per-frame candidate calibration board observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CalibObservation {
    /// Number of decoded board tags/markers visible in the frame.
    pub tag_count: u16,
    /// Board centroid X coordinate in permille of image width (`0..=1000`).
    pub center_x_permille: u16,
    /// Board centroid Y coordinate in permille of image height (`0..=1000`).
    pub center_y_permille: u16,
    /// Board bounding span in permille of frame diagonal/width (`0..=1000`).
    pub board_span_permille: u16,
    /// Board pitch angle in centidegrees (`1200` = `+12.00 deg`).
    pub pitch_cdeg: i16,
    /// Board yaw angle in centidegrees (`-1500` = `-15.00 deg`).
    pub yaw_cdeg: i16,
    /// Inter-frame corner jitter in milli-pixels (`350` = `0.350 px`).
    pub jitter_mpx: u16,
    /// Focus sharpness score in `x100` integer units.
    pub sharpness_x100: u32,
    /// `true` if frame exposure & highlight clipping are within acceptable calibration bounds.
    pub exposure_ok: bool,
    /// Monotonic local millisecond timestamp (`u32`, wrap-safe cooldown check).
    pub now_ms: u32,
}

/// Pure-integer capture quality & coverage policy for [`McuSensorCalibSession`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibSessionConfig {
    /// Total accepted calibration shots required before `ReadyToSolve`.
    pub required_shots: u16,
    /// Distinct `8x6` grid cells required (`0..=48`).
    pub required_cells: u8,
    /// Required scale diversity bitmask (`CALIB_SCALE_ALL` = `far | mid | near`).
    pub required_scale_mask: u8,
    /// Required tilt diversity bitmask (`CALIB_TILT_ALL`).
    pub required_tilt_mask: u8,
    /// Minimum visible tags required on the calibration target.
    pub required_tags: u16,
    /// Consecutive steady frames required to accept one shot.
    pub required_dwell_frames: u16,
    /// Maximum allowed corner jitter in milli-pixels.
    pub max_jitter_mpx: u16,
    /// Minimum sharpness (`x100`) required for crisp corner localization.
    pub sharpness_floor_x100: u32,
    /// Minimum spacing in milliseconds between accepted shots.
    pub cooldown_ms: u32,
    /// Span permille threshold separating `far` from `mid`.
    pub mid_span_permille: u16,
    /// Span permille threshold separating `mid` from `near`.
    pub near_span_permille: u16,
    /// Absolute angle in centidegrees required to credit a tilt quadrant (`1200` = `12 deg`).
    pub tilt_threshold_cdeg: i16,
    /// Center-distance novelty threshold in permille when revisiting an already-covered cell.
    pub novelty_center_permille: u16,
    /// Angular novelty threshold in centidegrees when revisiting an already-covered cell.
    pub novelty_angle_cdeg: u16,
}

impl Default for CalibSessionConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CalibSessionConfig {
    /// Creates a balanced interactive lens-calibration capture policy (`const fn`).
    pub const fn new() -> Self {
        Self {
            required_shots: 16,
            required_cells: 12,
            required_scale_mask: CALIB_SCALE_ALL,
            required_tilt_mask: CALIB_TILT_ALL,
            required_tags: 4,
            required_dwell_frames: 4,
            max_jitter_mpx: 350,
            sharpness_floor_x100: 400,
            cooldown_ms: 600,
            mid_span_permille: 300,
            near_span_permille: 550,
            tilt_threshold_cdeg: 1_200,
            novelty_center_permille: 90,
            novelty_angle_cdeg: 800,
        }
    }
}

/// Complete telemetry snapshot of [`McuSensorCalibSession`] (strictly omitting any `min` keys).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibSessionSnapshot {
    pub shots_accepted: u16,
    pub shots_rejected: u32,
    pub grid_mask: u64,
    pub cells_covered: u8,
    pub scale_mask: u8,
    pub tilt_mask: u8,
    pub dwell_progress: u16,
    pub progress_permille: u16,
    pub ready_to_solve: bool,
    pub last_cell: u8,
    pub last_decision: CalibCaptureDecision,
}

/// Zero-alloc `#![no_std]` guided on-device camera calibration capture assistant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuSensorCalibSession {
    cfg: CalibSessionConfig,
    shots_accepted: u16,
    shots_rejected: u32,
    grid_mask: u64,
    scale_mask: u8,
    tilt_mask: u8,
    dwell_progress: u16,
    progress_permille: u16,
    ready_to_solve: bool,
    last_capture_ms: u32,
    last_cell: u8,
    last_cx: u16,
    last_cy: u16,
    last_pitch_cdeg: i16,
    last_yaw_cdeg: i16,
    last_decision: CalibCaptureDecision,
}

impl Default for McuSensorCalibSession {
    fn default() -> Self {
        Self::new(CalibSessionConfig::new())
    }
}

impl McuSensorCalibSession {
    /// Creates an empty calibration capture session (`const fn` for `static` or stack placement).
    pub const fn new(cfg: CalibSessionConfig) -> Self {
        Self {
            cfg,
            shots_accepted: 0,
            shots_rejected: 0,
            grid_mask: 0,
            scale_mask: 0,
            tilt_mask: 0,
            dwell_progress: 0,
            progress_permille: 0,
            ready_to_solve: false,
            last_capture_ms: 0,
            last_cell: 0,
            last_cx: 0,
            last_cy: 0,
            last_pitch_cdeg: 0,
            last_yaw_cdeg: 0,
            last_decision: CalibCaptureDecision::Waiting,
        }
    }

    /// Resets all captured coverage, streaks, and counters while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub const fn config(&self) -> CalibSessionConfig {
        self.cfg
    }

    /// Evaluates one candidate frame observation and returns the interactive capture decision.
    /// Zero allocation, zero float, zero `div64`.
    pub fn record_observation(&mut self, obs: CalibObservation) -> CalibCaptureDecision {
        if self.ready_to_solve {
            self.last_decision = CalibCaptureDecision::ReadyToSolve;
            return CalibCaptureDecision::ReadyToSolve;
        }

        if obs.tag_count == 0 {
            self.dwell_progress = 0;
            self.last_decision = CalibCaptureDecision::Waiting;
            return CalibCaptureDecision::Waiting;
        }

        if obs.tag_count < self.cfg.required_tags {
            return self.reject(CalibRejectReason::TooFewTags);
        }
        if !obs.exposure_ok {
            return self.reject(CalibRejectReason::BadExposure);
        }
        if obs.sharpness_x100 < self.cfg.sharpness_floor_x100 {
            return self.reject(CalibRejectReason::Blurry);
        }
        if obs.jitter_mpx > self.cfg.max_jitter_mpx {
            return self.reject(CalibRejectReason::TooMuchJitter);
        }

        if self.shots_accepted > 0
            && obs.now_ms.wrapping_sub(self.last_capture_ms) < self.cfg.cooldown_ms
        {
            return self.reject(CalibRejectReason::CooldownActive);
        }

        let cell = grid_cell(obs.center_x_permille, obs.center_y_permille);
        let cell_bit = 1u64 << cell;
        let scale_bit = classify_scale(
            obs.board_span_permille,
            self.cfg.mid_span_permille,
            self.cfg.near_span_permille,
        );
        let tilt_bits = classify_tilt(obs.pitch_cdeg, obs.yaw_cdeg, self.cfg.tilt_threshold_cdeg);

        let is_novel = self.shots_accepted == 0
            || (self.grid_mask & cell_bit) == 0
            || (self.scale_mask & scale_bit) == 0
            || (self.tilt_mask & tilt_bits) != tilt_bits
            || obs.center_x_permille.abs_diff(self.last_cx) >= self.cfg.novelty_center_permille
            || obs.center_y_permille.abs_diff(self.last_cy) >= self.cfg.novelty_center_permille
            || obs.pitch_cdeg.abs_diff(self.last_pitch_cdeg) >= self.cfg.novelty_angle_cdeg
            || obs.yaw_cdeg.abs_diff(self.last_yaw_cdeg) >= self.cfg.novelty_angle_cdeg;

        if !is_novel {
            return self.reject(CalibRejectReason::RedundantView);
        }

        self.dwell_progress = self.dwell_progress.saturating_add(1);
        let req_dwell = self.cfg.required_dwell_frames.max(1);
        if self.dwell_progress < req_dwell {
            let dec = CalibCaptureDecision::HoldSteady {
                dwell_progress: self.dwell_progress,
            };
            self.last_decision = dec;
            return dec;
        }

        // Accept calibration shot.
        self.dwell_progress = 0;
        self.shots_accepted = self.shots_accepted.saturating_add(1);
        self.grid_mask |= cell_bit;
        self.scale_mask |= scale_bit;
        self.tilt_mask |= tilt_bits;
        self.last_capture_ms = obs.now_ms;
        self.last_cell = cell;
        self.last_cx = obs.center_x_permille;
        self.last_cy = obs.center_y_permille;
        self.last_pitch_cdeg = obs.pitch_cdeg;
        self.last_yaw_cdeg = obs.yaw_cdeg;

        let cells_covered = self.cells_covered();
        let req_cells = if usize::from(self.cfg.required_cells) > CALIB_GRID_CELLS {
            CALIB_GRID_CELLS as u8
        } else {
            self.cfg.required_cells
        };
        let req_scale = self.cfg.required_scale_mask & CALIB_SCALE_ALL;
        let req_tilt = self.cfg.required_tilt_mask & CALIB_TILT_ALL;

        let shot_q = quarter_progress(
            u32::from(self.shots_accepted),
            u32::from(self.cfg.required_shots),
        );
        let cell_q = quarter_progress(u32::from(cells_covered), u32::from(req_cells));
        let scale_q = quarter_progress(
            (self.scale_mask & req_scale).count_ones(),
            req_scale.count_ones(),
        );
        let tilt_q = quarter_progress(
            (self.tilt_mask & req_tilt).count_ones(),
            req_tilt.count_ones(),
        );
        let progress = shot_q
            .saturating_add(cell_q)
            .saturating_add(scale_q)
            .saturating_add(tilt_q);
        self.progress_permille = if progress > 1000 {
            1000
        } else {
            progress as u16
        };

        self.ready_to_solve = self.shots_accepted >= self.cfg.required_shots
            && cells_covered >= req_cells
            && (self.scale_mask & req_scale) == req_scale
            && (self.tilt_mask & req_tilt) == req_tilt;

        let dec = CalibCaptureDecision::CaptureAccepted {
            shot_index: self.shots_accepted,
            cell,
            progress_permille: self.progress_permille,
        };
        self.last_decision = dec;
        dec
    }

    #[inline]
    pub const fn shots_accepted(&self) -> u16 {
        self.shots_accepted
    }

    #[inline]
    pub const fn shots_rejected(&self) -> u32 {
        self.shots_rejected
    }

    #[inline]
    pub const fn grid_mask(&self) -> u64 {
        self.grid_mask
    }

    #[inline]
    pub const fn cells_covered(&self) -> u8 {
        self.grid_mask.count_ones() as u8
    }

    #[inline]
    pub const fn scale_mask(&self) -> u8 {
        self.scale_mask
    }

    #[inline]
    pub const fn tilt_mask(&self) -> u8 {
        self.tilt_mask
    }

    #[inline]
    pub const fn progress_permille(&self) -> u16 {
        self.progress_permille
    }

    #[inline]
    pub const fn is_ready_to_solve(&self) -> bool {
        self.ready_to_solve
    }

    /// Returns a complete snapshot of session coverage and capture state.
    #[inline]
    pub const fn snapshot(&self) -> CalibSessionSnapshot {
        CalibSessionSnapshot {
            shots_accepted: self.shots_accepted,
            shots_rejected: self.shots_rejected,
            grid_mask: self.grid_mask,
            cells_covered: self.cells_covered(),
            scale_mask: self.scale_mask,
            tilt_mask: self.tilt_mask,
            dwell_progress: self.dwell_progress,
            progress_permille: self.progress_permille,
            ready_to_solve: self.ready_to_solve,
            last_cell: self.last_cell,
            last_decision: self.last_decision,
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_calib_session_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_calib_session_json(self, out)
    }

    #[inline]
    fn reject(&mut self, reason: CalibRejectReason) -> CalibCaptureDecision {
        self.dwell_progress = 0;
        self.shots_rejected = self.shots_rejected.saturating_add(1);
        let dec = CalibCaptureDecision::Rejected(reason);
        self.last_decision = dec;
        dec
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuSensorCalibSession`]
/// (strictly omitting any `min` keys).
pub fn write_calib_session_json(
    session: &McuSensorCalibSession,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = session.snapshot();
    let cfg = session.config();

    w.bytes(b"{\"ready_to_solve\":")?;
    w.bool_lit(s.ready_to_solve)?;
    w.bytes(b",\"last_decision\":\"")?;
    w.bytes(s.last_decision.as_str().as_bytes())?;
    w.bytes(b"\",\"shots_accepted\":")?;
    w.u32(u32::from(s.shots_accepted))?;
    w.bytes(b",\"required_shots\":")?;
    w.u32(u32::from(cfg.required_shots))?;
    w.bytes(b",\"shots_rejected\":")?;
    w.u32(s.shots_rejected)?;
    w.bytes(b",\"grid_mask\":")?;
    write_u64_no_div64(&mut w, s.grid_mask)?;
    w.bytes(b",\"cells_covered\":")?;
    w.u32(u32::from(s.cells_covered))?;
    w.bytes(b",\"required_cells\":")?;
    w.u32(u32::from(cfg.required_cells))?;
    w.bytes(b",\"scale_mask\":")?;
    w.u32(u32::from(s.scale_mask))?;
    w.bytes(b",\"required_scale_mask\":")?;
    w.u32(u32::from(cfg.required_scale_mask))?;
    w.bytes(b",\"tilt_mask\":")?;
    w.u32(u32::from(s.tilt_mask))?;
    w.bytes(b",\"required_tilt_mask\":")?;
    w.u32(u32::from(cfg.required_tilt_mask))?;
    w.bytes(b",\"dwell_progress\":")?;
    w.u32(u32::from(s.dwell_progress))?;
    w.bytes(b",\"required_dwell_frames\":")?;
    w.u32(u32::from(cfg.required_dwell_frames))?;
    w.bytes(b",\"progress_permille\":")?;
    w.u32(u32::from(s.progress_permille))?;
    w.bytes(b",\"last_cell\":")?;
    w.u32(u32::from(s.last_cell))?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn grid_cell(center_x_permille: u16, center_y_permille: u16) -> u8 {
    let cx = if center_x_permille >= 1000 {
        999
    } else {
        center_x_permille as u32
    };
    let cy = if center_y_permille >= 1000 {
        999
    } else {
        center_y_permille as u32
    };
    let col = (cx * CALIB_GRID_COLS as u32) / 1000;
    let row = (cy * CALIB_GRID_ROWS as u32) / 1000;
    (row * CALIB_GRID_COLS as u32 + col) as u8
}

#[inline]
const fn classify_scale(span: u16, mid: u16, near: u16) -> u8 {
    if span < mid {
        CALIB_SCALE_FAR
    } else if span < near {
        CALIB_SCALE_MID
    } else {
        CALIB_SCALE_NEAR
    }
}

#[inline]
const fn classify_tilt(pitch_cdeg: i16, yaw_cdeg: i16, thresh: i16) -> u8 {
    let t = if thresh < 0 {
        thresh.saturating_neg()
    } else {
        thresh
    };
    let mut mask = 0u8;
    if pitch_cdeg >= t {
        mask |= CALIB_TILT_PITCH_POS;
    }
    if pitch_cdeg <= -t {
        mask |= CALIB_TILT_PITCH_NEG;
    }
    if yaw_cdeg >= t {
        mask |= CALIB_TILT_YAW_POS;
    }
    if yaw_cdeg <= -t {
        mask |= CALIB_TILT_YAW_NEG;
    }
    mask
}

#[inline]
const fn quarter_progress(have: u32, req: u32) -> u32 {
    if req == 0 || have >= req {
        return 250;
    }
    (have * 250) / req
}

#[inline]
fn write_u32_9digits(w: &mut ByteWriter<'_>, mut v: u32) -> Result<(), WebFrameError> {
    let mut digits = [b'0'; 9];
    let mut i = 9;
    while i > 0 {
        i -= 1;
        digits[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    w.bytes(&digits)
}

#[inline]
fn divmod_u64_by_1e9(n: u64) -> (u64, u32) {
    if n < 1_000_000_000 {
        return (0, n as u32);
    }
    let mut q = 0u64;
    let mut r = 0u64;
    let mut bit = 64u32;
    while bit > 0 {
        bit -= 1;
        r = (r << 1) | ((n >> bit) & 1);
        if r >= 1_000_000_000 {
            r -= 1_000_000_000;
            q |= 1u64 << bit;
        }
    }
    (q, r as u32)
}

fn write_u64_no_div64(w: &mut ByteWriter<'_>, v: u64) -> Result<(), WebFrameError> {
    if v < 1_000_000_000 {
        return w.u32(v as u32);
    }
    let (q1, lo) = divmod_u64_by_1e9(v);
    if q1 < 1_000_000_000 {
        w.u32(q1 as u32)?;
        return write_u32_9digits(w, lo);
    }
    let (hi, mid) = divmod_u64_by_1e9(q1);
    w.u32(hi as u32)?;
    write_u32_9digits(w, mid)?;
    write_u32_9digits(w, lo)
}
