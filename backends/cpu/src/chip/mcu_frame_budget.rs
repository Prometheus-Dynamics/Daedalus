//! Zero-alloc, zero-`unsafe`, `#![no_std]` real-time per-frame deadline budget guard
//! ([`McuFrameBudgetGuard`]) for bare-metal camera & display pipelines.
//!
//! Enforces a hard worst-case frame-time ceiling (`frame_deadline_us`, e.g. `33_333` us @ 30 FPS
//! or `16_667` us @ 60 FPS) minus a reserved commit/sync tail (`commit_reserve_us`, e.g. `2_500`
//! us). Provides deterministic `O(1)` admission gates for optional per-frame work (generic stages,
//! AR cube overlays, preview encoding, HUD card redraws) so bursts of optional work shed cleanly
//! instead of pushing a frame past sensor VSYNC into a 2x frame-period spike.
//!
//! Pure 32-bit integer arithmetic: zero heap, zero float, zero 64-bit division, zero `core::fmt`.

use super::metrics::StageClock;
use super::str_buf::StrBuf;
use super::web_frame::{ByteWriter, WebFrameError};

/// Hard frame deadline for 30 FPS sensor/display lock (`33_333` us).
pub const DEADLINE_30FPS_US: u32 = 33_333;
/// Hard frame deadline for 60 FPS sensor/display lock (`16_667` us).
pub const DEADLINE_60FPS_US: u32 = 16_667;
/// Default tail reserve for display commit / VSYNC / publish (`2_500` us).
pub const DEFAULT_COMMIT_RESERVE_US: u32 = 2_500;

/// Per-frame shed bitmask: preview encoding was skipped to protect the deadline.
pub const SHED_BIT_PREVIEW: u8 = 1 << 0;
/// Per-frame shed bitmask: HUD card redraw was skipped to protect the deadline.
pub const SHED_BIT_HUD: u8 = 1 << 1;
/// Per-frame shed bitmask: one or more AR cubes were shed to protect the deadline.
pub const SHED_BIT_CUBES: u8 = 1 << 2;
/// Per-frame shed bitmask: an optional stage was skipped via [`McuFrameBudgetGuard::allow_stage`].
pub const SHED_BIT_STAGE: u8 = 1 << 3;

/// Declarative per-frame real-time budget configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFrameBudgetConfig {
    /// Hard end-to-end frame deadline in microseconds (e.g. `33_333` @ 30 FPS or `16_667` @ 60 FPS).
    pub frame_deadline_us: u32,
    /// Tail time reserved for display commit / VSYNC / publish (`2_500` us default).
    pub commit_reserve_us: u32,
    /// Optional additional safety margin subtracted from usable optional-work budget (`0` default).
    pub safety_margin_us: u32,
}

impl McuFrameBudgetConfig {
    /// Preset for 30 FPS (`33_333` us deadline, `2_500` us commit reserve).
    pub const PRESET_30FPS: Self = Self::new(DEADLINE_30FPS_US, DEFAULT_COMMIT_RESERVE_US);
    /// Preset for 60 FPS (`16_667` us deadline, `2_500` us commit reserve).
    pub const PRESET_60FPS: Self = Self::new(DEADLINE_60FPS_US, DEFAULT_COMMIT_RESERVE_US);

    /// Creates a budget config with explicit deadline and commit reserve.
    #[inline]
    pub const fn new(frame_deadline_us: u32, commit_reserve_us: u32) -> Self {
        Self {
            frame_deadline_us,
            commit_reserve_us,
            safety_margin_us: 0,
        }
    }

    /// Creates a budget config from an integer target FPS (`0` falls back to 30 FPS).
    #[inline]
    pub const fn from_target_fps(target_fps: u16, commit_reserve_us: u32) -> Self {
        let deadline = match 1_000_000u32.checked_div(target_fps as u32) {
            Some(us) => us,
            None => DEADLINE_30FPS_US,
        };
        Self::new(deadline, commit_reserve_us)
    }

    /// Adds an extra safety margin in microseconds subtracted from usable optional-work budget.
    #[inline]
    pub const fn with_safety_margin(mut self, safety_margin_us: u32) -> Self {
        self.safety_margin_us = safety_margin_us;
        self
    }

    /// Usable budget before the commit reserve and safety margin (`frame_deadline_us - reserve -
    /// margin`, saturating at `0`).
    #[inline]
    pub const fn usable_budget_us(&self) -> u32 {
        self.frame_deadline_us
            .saturating_sub(self.commit_reserve_us)
            .saturating_sub(self.safety_margin_us)
    }
}

impl Default for McuFrameBudgetConfig {
    fn default() -> Self {
        Self::PRESET_30FPS
    }
}

/// Summary produced when a frame finishes via [`McuFrameBudgetGuard::finish_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct FrameBudgetOutcome {
    pub total_us: u32,
    pub deadline_us: u32,
    /// Signed remaining headroom (`deadline_us - total_us`; negative means deadline overrun).
    pub headroom_us: i32,
    pub met_deadline: bool,
    pub shed_mask: u8,
    pub cubes_admitted: u16,
    pub cubes_shed: u16,
}

/// Zero-alloc `#![no_std]` real-time frame deadline guard and optional-work admission gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFrameBudgetGuard {
    config: McuFrameBudgetConfig,
    frame_start_us: u32,
    frame_shed_mask: u8,
    frame_cubes_admitted: u16,
    frame_cubes_shed: u16,
    shed_preview_count: u32,
    shed_hud_count: u32,
    shed_cube_count: u32,
    shed_cube_frames: u32,
    shed_stage_count: u32,
    deadline_hits: u32,
    deadline_misses: u32,
    frames_completed: u32,
    max_frame_us: u32,
    last_frame_us: u32,
    last_headroom_us: i32,
    worst_headroom_us: i32,
}

impl Default for McuFrameBudgetGuard {
    fn default() -> Self {
        Self::for_30fps()
    }
}

impl McuFrameBudgetGuard {
    /// Creates a new frame budget guard with the given declarative configuration.
    pub const fn new(config: McuFrameBudgetConfig) -> Self {
        Self {
            config,
            frame_start_us: 0,
            frame_shed_mask: 0,
            frame_cubes_admitted: 0,
            frame_cubes_shed: 0,
            shed_preview_count: 0,
            shed_hud_count: 0,
            shed_cube_count: 0,
            shed_cube_frames: 0,
            shed_stage_count: 0,
            deadline_hits: 0,
            deadline_misses: 0,
            frames_completed: 0,
            max_frame_us: 0,
            last_frame_us: 0,
            last_headroom_us: 0,
            worst_headroom_us: i32::MAX,
        }
    }

    /// Creates a guard preconfigured for 30 FPS (`33_333` us deadline, `2_500` us commit reserve).
    #[inline]
    pub const fn for_30fps() -> Self {
        Self::new(McuFrameBudgetConfig::PRESET_30FPS)
    }

    /// Creates a guard preconfigured for 60 FPS (`16_667` us deadline, `2_500` us commit reserve).
    #[inline]
    pub const fn for_60fps() -> Self {
        Self::new(McuFrameBudgetConfig::PRESET_60FPS)
    }

    #[inline]
    pub const fn config(&self) -> McuFrameBudgetConfig {
        self.config
    }

    /// Updates deadline/reserve settings at runtime without wiping accumulated counters.
    #[inline]
    pub fn set_config(&mut self, config: McuFrameBudgetConfig) {
        self.config = config;
    }

    /// Resets all lifetime shedding, deadline, and headroom counters while keeping configuration.
    pub fn reset_counters(&mut self) {
        self.frame_shed_mask = 0;
        self.frame_cubes_admitted = 0;
        self.frame_cubes_shed = 0;
        self.shed_preview_count = 0;
        self.shed_hud_count = 0;
        self.shed_cube_count = 0;
        self.shed_cube_frames = 0;
        self.shed_stage_count = 0;
        self.deadline_hits = 0;
        self.deadline_misses = 0;
        self.frames_completed = 0;
        self.max_frame_us = 0;
        self.last_frame_us = 0;
        self.last_headroom_us = 0;
        self.worst_headroom_us = i32::MAX;
    }

    /// Marks the start of a new frame at timestamp `start_us` and clears per-frame shed flags.
    #[inline]
    pub fn begin_frame(&mut self, start_us: u32) {
        self.frame_start_us = start_us;
        self.frame_shed_mask = 0;
        self.frame_cubes_admitted = 0;
        self.frame_cubes_shed = 0;
    }

    /// Marks the start of a new frame using `clock`.
    #[inline]
    pub fn begin_frame_clock<C: StageClock>(&mut self, clock: &C) {
        self.begin_frame(clock.now_us());
    }

    /// Elapsed microseconds since [`Self::begin_frame`] using wrap-safe 32-bit subtraction.
    #[inline]
    pub fn elapsed_since_start<C: StageClock>(&self, clock: &C) -> u32 {
        clock.now_us().wrapping_sub(self.frame_start_us)
    }

    /// Remaining optional-work budget in microseconds before `commit_reserve_us + safety_margin_us`.
    #[inline]
    pub const fn remaining_us(&self, elapsed_us: u32) -> u32 {
        self.config.usable_budget_us().saturating_sub(elapsed_us)
    }

    /// Raw microseconds remaining until `frame_deadline_us` (including commit reserve).
    #[inline]
    pub const fn raw_remaining_to_deadline_us(&self, elapsed_us: u32) -> u32 {
        self.config.frame_deadline_us.saturating_sub(elapsed_us)
    }

    /// Pure non-mutating check: returns `true` if `est_us` fits inside [`Self::remaining_us`].
    #[inline]
    pub const fn can_admit(&self, elapsed_us: u32, est_us: u32) -> bool {
        est_us <= self.remaining_us(elapsed_us)
    }

    /// `O(1)` admission gate for an optional pipeline stage estimated at `est_us`.
    #[inline]
    pub fn allow_stage(&mut self, elapsed_us: u32, est_us: u32) -> bool {
        if self.can_admit(elapsed_us, est_us) {
            true
        } else {
            self.shed_stage_count = self.shed_stage_count.saturating_add(1);
            self.frame_shed_mask |= SHED_BIT_STAGE;
            false
        }
    }

    /// `O(1)` admission gate computing how many of `desired` AR cubes fit inside the remaining
    /// frame budget at `us_per_cube` each. Sheds excess cubes cleanly and records `shed_cube_count`.
    #[inline]
    pub fn admit_ar_cubes(&mut self, elapsed_us: u32, desired: u16, us_per_cube: u32) -> u16 {
        if desired == 0 {
            return 0;
        }
        let usable = self.config.usable_budget_us();
        let admitted = if elapsed_us > usable {
            0
        } else {
            let rem = usable - elapsed_us;
            match rem.checked_div(us_per_cube) {
                None => desired,
                Some(max_fit) if max_fit >= u32::from(desired) => desired,
                Some(max_fit) => max_fit as u16,
            }
        };
        let shed = desired.saturating_sub(admitted);
        self.frame_cubes_admitted = self.frame_cubes_admitted.saturating_add(admitted);
        if shed > 0 {
            self.frame_cubes_shed = self.frame_cubes_shed.saturating_add(shed);
            self.shed_cube_count = self.shed_cube_count.saturating_add(u32::from(shed));
            self.shed_cube_frames = self.shed_cube_frames.saturating_add(1);
            self.frame_shed_mask |= SHED_BIT_CUBES;
        }
        admitted
    }

    /// `O(1)` admission gate for optional preview encoding estimated at `est_us`.
    #[inline]
    pub fn allow_preview_encode(&mut self, elapsed_us: u32, est_us: u32) -> bool {
        if self.can_admit(elapsed_us, est_us) {
            true
        } else {
            self.shed_preview_count = self.shed_preview_count.saturating_add(1);
            self.frame_shed_mask |= SHED_BIT_PREVIEW;
            false
        }
    }

    /// `O(1)` admission gate for optional HUD card redraw estimated at `est_us`.
    #[inline]
    pub fn allow_hud_card_redraw(&mut self, elapsed_us: u32, est_us: u32) -> bool {
        if self.can_admit(elapsed_us, est_us) {
            true
        } else {
            self.shed_hud_count = self.shed_hud_count.saturating_add(1);
            self.frame_shed_mask |= SHED_BIT_HUD;
            false
        }
    }

    /// Finalizes a frame with total duration `total_elapsed_us`, updating `deadline_hits`,
    /// `deadline_misses`, `max_frame_us`, and `worst_headroom_us`.
    pub fn finish_frame(&mut self, total_elapsed_us: u32) -> FrameBudgetOutcome {
        let deadline = self.config.frame_deadline_us;
        let headroom = signed_headroom_us(deadline, total_elapsed_us);
        let met_deadline = total_elapsed_us <= deadline;

        if met_deadline {
            self.deadline_hits = self.deadline_hits.saturating_add(1);
        } else {
            self.deadline_misses = self.deadline_misses.saturating_add(1);
        }
        if self.frames_completed == 0 || headroom < self.worst_headroom_us {
            self.worst_headroom_us = headroom;
        }
        if total_elapsed_us > self.max_frame_us {
            self.max_frame_us = total_elapsed_us;
        }
        self.frames_completed = self.frames_completed.saturating_add(1);
        self.last_frame_us = total_elapsed_us;
        self.last_headroom_us = headroom;

        FrameBudgetOutcome {
            total_us: total_elapsed_us,
            deadline_us: deadline,
            headroom_us: headroom,
            met_deadline,
            shed_mask: self.frame_shed_mask,
            cubes_admitted: self.frame_cubes_admitted,
            cubes_shed: self.frame_cubes_shed,
        }
    }

    /// Finalizes the current frame by reading `clock` relative to [`Self::begin_frame_clock`].
    #[inline]
    pub fn finish_frame_clock<C: StageClock>(&mut self, clock: &C) -> FrameBudgetOutcome {
        let total = self.elapsed_since_start(clock);
        self.finish_frame(total)
    }

    #[inline]
    pub const fn shed_preview_count(&self) -> u32 {
        self.shed_preview_count
    }

    #[inline]
    pub const fn shed_hud_count(&self) -> u32 {
        self.shed_hud_count
    }

    #[inline]
    pub const fn shed_cube_count(&self) -> u32 {
        self.shed_cube_count
    }

    #[inline]
    pub const fn shed_cube_frames(&self) -> u32 {
        self.shed_cube_frames
    }

    #[inline]
    pub const fn shed_stage_count(&self) -> u32 {
        self.shed_stage_count
    }

    #[inline]
    pub const fn deadline_hits(&self) -> u32 {
        self.deadline_hits
    }

    #[inline]
    pub const fn deadline_misses(&self) -> u32 {
        self.deadline_misses
    }

    #[inline]
    pub const fn frames_completed(&self) -> u32 {
        self.frames_completed
    }

    #[inline]
    pub const fn max_frame_us(&self) -> u32 {
        self.max_frame_us
    }

    #[inline]
    pub const fn last_frame_us(&self) -> u32 {
        self.last_frame_us
    }

    #[inline]
    pub const fn last_headroom_us(&self) -> i32 {
        self.last_headroom_us
    }

    /// Lowest (most critical) signed headroom observed across completed frames (`None` before the
    /// first frame completes). Negative values indicate microseconds past `frame_deadline_us`.
    #[inline]
    pub const fn worst_headroom_us(&self) -> Option<i32> {
        if self.frames_completed == 0 {
            None
        } else {
            Some(self.worst_headroom_us)
        }
    }

    /// Pure 32-bit integer deadline hit rate in permille (`0..=1000`, `1000` when no frames run).
    #[inline]
    pub const fn deadline_hit_rate_permille(&self) -> u16 {
        let total = self.frames_completed;
        let permille = if self.deadline_hits <= (u32::MAX / 1000) {
            match (self.deadline_hits * 1000).checked_div(total) {
                Some(v) => v,
                None => 1000,
            }
        } else {
            let scaled_hits = self.deadline_hits >> 10;
            let scaled_total = total >> 10;
            match (scaled_hits * 1000).checked_div(scaled_total) {
                Some(v) => v,
                None => 1000,
            }
        };
        if permille > 1000 {
            1000
        } else {
            permille as u16
        }
    }

    /// Formats a compact zero-`core::fmt` single-line status summary into `out`.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("BUDGET ");
        ok &= out.push_u32(self.config.frame_deadline_us);
        ok &= out.push_str("us MAX:");
        ok &= out.push_u32(self.max_frame_us);
        ok &= out.push_str("us HEAD:");
        if let Some(w) = self.worst_headroom_us() {
            ok &= out.push_i32(w);
            ok &= out.push_str("us");
        } else {
            ok &= out.push_str("n/a");
        }
        ok &= out.push_str(" HIT:");
        ok &= out.push_u32(self.deadline_hits);
        ok &= out.push_byte(b'/');
        ok &= out.push_u32(self.frames_completed);
        ok &= out.push_str(" SHED:p=");
        ok &= out.push_u32(self.shed_preview_count);
        ok &= out.push_str(",h=");
        ok &= out.push_u32(self.shed_hud_count);
        ok &= out.push_str(",c=");
        ok &= out.push_u32(self.shed_cube_count);
        ok
    }

    /// Writes a zero-`core::fmt` JSON summary into `out` (strictly omitting `min` latency stats).
    pub fn write_budget_json_no_std(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_frame_budget_json_no_std(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON exporter for [`McuFrameBudgetGuard`].
pub fn write_frame_budget_json_no_std(
    guard: &McuFrameBudgetGuard,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let cfg = guard.config();
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"frame_deadline_us\":")?;
    w.u32(cfg.frame_deadline_us)?;
    w.bytes(b",\"commit_reserve_us\":")?;
    w.u32(cfg.commit_reserve_us)?;
    w.bytes(b",\"safety_margin_us\":")?;
    w.u32(cfg.safety_margin_us)?;
    w.bytes(b",\"usable_budget_us\":")?;
    w.u32(cfg.usable_budget_us())?;
    w.bytes(b",\"frames_completed\":")?;
    w.u32(guard.frames_completed())?;
    w.bytes(b",\"deadline_hits\":")?;
    w.u32(guard.deadline_hits())?;
    w.bytes(b",\"deadline_misses\":")?;
    w.u32(guard.deadline_misses())?;
    w.bytes(b",\"hit_rate_permille\":")?;
    w.u32(u32::from(guard.deadline_hit_rate_permille()))?;
    w.bytes(b",\"last_frame_us\":")?;
    w.u32(guard.last_frame_us())?;
    w.bytes(b",\"max_frame_us\":")?;
    w.u32(guard.max_frame_us())?;
    w.bytes(b",\"last_headroom_us\":")?;
    w.i32(guard.last_headroom_us())?;
    w.bytes(b",\"worst_headroom_us\":")?;
    if let Some(worst) = guard.worst_headroom_us() {
        w.i32(worst)?;
    } else {
        w.bytes(b"null")?;
    }
    w.bytes(b",\"shed_preview_count\":")?;
    w.u32(guard.shed_preview_count())?;
    w.bytes(b",\"shed_hud_count\":")?;
    w.u32(guard.shed_hud_count())?;
    w.bytes(b",\"shed_cube_count\":")?;
    w.u32(guard.shed_cube_count())?;
    w.bytes(b",\"shed_cube_frames\":")?;
    w.u32(guard.shed_cube_frames())?;
    w.bytes(b",\"shed_stage_count\":")?;
    w.u32(guard.shed_stage_count())?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn signed_headroom_us(deadline_us: u32, total_us: u32) -> i32 {
    if deadline_us >= total_us {
        let diff = deadline_us - total_us;
        if diff > (i32::MAX as u32) {
            i32::MAX
        } else {
            diff as i32
        }
    } else {
        let over = total_us - deadline_us;
        if over > (i32::MAX as u32) {
            i32::MIN
        } else {
            -(over as i32)
        }
    }
}
