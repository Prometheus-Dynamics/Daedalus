//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! real-time display framebuffer commit & VSYNC health monitor ([`McuDisplayPipelineMonitor`]).
//!
//! Tracks `frames_committed`, `underrun_count`, `vsync_timeout_count`, `skipped_commits`,
//! pure-32-bit `refresh_fps_x10`, rolling `dirty_area_permille`, lockstep double-buffered
//! [`LogLinearHist`] distributions for `vsync_wait_us` and `redraw_us` (`AVG/P50/P90/P99/MAX` +
//! `lifetime_max`, strictly omitting `min`), non-latching [`DisplayVerdict`] (`Smooth |
//! TearingRisk | Underrun`), and zero-`core::fmt` `/v1/display/health` JSON via
//! [`write_display_pipeline_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_DISPLAY_OCTAVES: usize = 16;
pub const DEFAULT_DISPLAY_WINDOW: u32 = 120;
pub const DEFAULT_DISPLAY_TARGET_PERIOD_US: u32 = 16_667;
pub const DEFAULT_DISPLAY_FB_PIXELS: u32 = 800 * 480;
pub const DEFAULT_TEARING_REDRAW_P99_PERMILLE: u16 = 850;
pub const DEFAULT_TEARING_VSYNC_TIMEOUTS: u32 = 1;
pub const DEFAULT_TEARING_SKIPPED_COMMITS: u32 = 2;
pub const DEFAULT_UNDERRUN_COUNT_THRESHOLD: u32 = 1;
pub const DEFAULT_UNDERRUN_VSYNC_TIMEOUTS: u32 = 5;
pub const DEFAULT_UNDERRUN_SKIP_RATE_PERMILLE: u16 = 200;

/// Non-latching real-time display framebuffer commit & VSYNC health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DisplayVerdict {
    #[default]
    Smooth = 0,
    TearingRisk = 1,
    Underrun = 2,
}

impl DisplayVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Smooth => "smooth",
            Self::TearingRisk => "tearing_risk",
            Self::Underrun => "underrun",
        }
    }
}

/// Configuration for [`McuDisplayPipelineMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DisplayPipelineConfig {
    pub target_period_us: u32,
    pub fb_pixels: u32,
    pub tearing_redraw_p99_permille: u16,
    pub tearing_vsync_timeouts: u32,
    pub tearing_skipped_commits: u32,
    pub underrun_count_threshold: u32,
    pub underrun_vsync_timeouts: u32,
    pub underrun_skip_rate_permille: u16,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for DisplayPipelineConfig {
    fn default() -> Self {
        Self::new(DEFAULT_DISPLAY_TARGET_PERIOD_US, DEFAULT_DISPLAY_FB_PIXELS)
    }
}

impl DisplayPipelineConfig {
    pub const fn new(target_period_us: u32, fb_pixels: u32) -> Self {
        Self {
            target_period_us,
            fb_pixels,
            tearing_redraw_p99_permille: DEFAULT_TEARING_REDRAW_P99_PERMILLE,
            tearing_vsync_timeouts: DEFAULT_TEARING_VSYNC_TIMEOUTS,
            tearing_skipped_commits: DEFAULT_TEARING_SKIPPED_COMMITS,
            underrun_count_threshold: DEFAULT_UNDERRUN_COUNT_THRESHOLD,
            underrun_vsync_timeouts: DEFAULT_UNDERRUN_VSYNC_TIMEOUTS,
            underrun_skip_rate_permille: DEFAULT_UNDERRUN_SKIP_RATE_PERMILLE,
            window_samples: DEFAULT_DISPLAY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame display commit observation fed to [`McuDisplayPipelineMonitor::record_commit`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DisplayCommitSample {
    pub vsync_wait_us: u32,
    pub redraw_us: u32,
    pub dirty_pixels: u32,
    pub committed: bool,
    pub underrun: bool,
    pub vsync_timeout: bool,
    pub skipped: bool,
    pub now_ms: u32,
}

impl DisplayCommitSample {
    #[inline]
    pub const fn smooth(
        vsync_wait_us: u32,
        redraw_us: u32,
        dirty_pixels: u32,
        now_ms: u32,
    ) -> Self {
        Self {
            vsync_wait_us,
            redraw_us,
            dirty_pixels,
            committed: true,
            underrun: false,
            vsync_timeout: false,
            skipped: false,
            now_ms,
        }
    }
}

/// Immediate per-frame evaluation returned by [`McuDisplayPipelineMonitor::record_commit`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DisplayCommitOutcome {
    pub sample: DisplayCommitSample,
    pub dirty_area_permille: u16,
    pub verdict: DisplayVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DisplayDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl DisplayDistStats {
    #[inline]
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Window or lifetime display commit & fault counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DisplayPipelineCounts {
    pub events: u32,
    pub frames_committed: u32,
    pub underrun_count: u32,
    pub vsync_timeout_count: u32,
    pub skipped_commits: u32,
    dirty_permille_sum: u32,
}

impl DisplayPipelineCounts {
    pub const EMPTY: Self = Self {
        events: 0,
        frames_committed: 0,
        underrun_count: 0,
        vsync_timeout_count: 0,
        skipped_commits: 0,
        dirty_permille_sum: 0,
    };

    #[inline]
    pub const fn skip_rate_permille(&self) -> u16 {
        permille_u32(self.skipped_commits, self.events)
    }

    #[inline]
    pub const fn avg_dirty_area_permille(&self) -> u16 {
        match self.dirty_permille_sum.checked_div(self.events) {
            Some(v) if v <= 1_000 => v as u16,
            Some(_) => 1_000,
            None => 0,
        }
    }

    #[inline]
    fn record(&mut self, s: DisplayCommitSample, dirty_pm: u16) {
        self.events = self.events.saturating_add(1);
        if s.committed {
            self.frames_committed = self.frames_committed.saturating_add(1);
        }
        if s.underrun {
            self.underrun_count = self.underrun_count.saturating_add(1);
        }
        if s.vsync_timeout {
            self.vsync_timeout_count = self.vsync_timeout_count.saturating_add(1);
        }
        if s.skipped {
            self.skipped_commits = self.skipped_commits.saturating_add(1);
        }
        self.dirty_permille_sum = self.dirty_permille_sum.saturating_add(dirty_pm as u32);
    }
}

/// Complete point-in-time snapshot of [`McuDisplayPipelineMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DisplayPipelineSnapshot {
    pub verdict: DisplayVerdict,
    pub target_period_us: u32,
    pub fb_pixels: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub frames_committed: u32,
    pub underrun_count: u32,
    pub vsync_timeout_count: u32,
    pub skipped_commits: u32,
    pub refresh_fps_x10: u32,
    pub dirty_area_permille: u16,
    pub last: DisplayCommitOutcome,
    pub window: DisplayPipelineCounts,
    pub lifetime: DisplayPipelineCounts,
    pub vsync_wait_us: DisplayDistStats,
    pub redraw_us: DisplayDistStats,
}

impl DisplayPipelineSnapshot {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_display_pipeline_health_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` real-time display framebuffer commit & VSYNC health monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuDisplayPipelineMonitor<const OCTAVES: usize = DEFAULT_DISPLAY_OCTAVES> {
    cfg: DisplayPipelineConfig,
    last: DisplayCommitOutcome,
    windows_completed: u32,
    active_has_start: bool,
    active_start_ms: u32,
    active_end_ms: u32,
    published_elapsed_ms: u32,
    vsync_lifetime_max_us: u32,
    redraw_lifetime_max_us: u32,
    active_counts: DisplayPipelineCounts,
    published_counts: DisplayPipelineCounts,
    lifetime_counts: DisplayPipelineCounts,
    active_vsync: LogLinearHist<OCTAVES>,
    published_vsync: LogLinearHist<OCTAVES>,
    active_redraw: LogLinearHist<OCTAVES>,
    published_redraw: LogLinearHist<OCTAVES>,
}

impl Default for McuDisplayPipelineMonitor<DEFAULT_DISPLAY_OCTAVES> {
    fn default() -> Self {
        Self::new(DisplayPipelineConfig::default())
    }
}

impl<const OCTAVES: usize> McuDisplayPipelineMonitor<OCTAVES> {
    pub const fn new(cfg: DisplayPipelineConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            last: DisplayCommitOutcome {
                sample: DisplayCommitSample {
                    vsync_wait_us: 0,
                    redraw_us: 0,
                    dirty_pixels: 0,
                    committed: false,
                    underrun: false,
                    vsync_timeout: false,
                    skipped: false,
                    now_ms: 0,
                },
                dirty_area_permille: 0,
                verdict: DisplayVerdict::Smooth,
            },
            windows_completed: 0,
            active_has_start: false,
            active_start_ms: 0,
            active_end_ms: 0,
            published_elapsed_ms: 0,
            vsync_lifetime_max_us: 0,
            redraw_lifetime_max_us: 0,
            active_counts: DisplayPipelineCounts::EMPTY,
            published_counts: DisplayPipelineCounts::EMPTY,
            lifetime_counts: DisplayPipelineCounts::EMPTY,
            active_vsync: h,
            published_vsync: h,
            active_redraw: h,
            published_redraw: h,
        }
    }

    #[inline]
    pub const fn config(&self) -> &DisplayPipelineConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: DisplayPipelineConfig) {
        self.cfg = sanitize_config(cfg);
    }

    #[inline]
    pub fn record_smooth(
        &mut self,
        vsync_wait_us: u32,
        redraw_us: u32,
        dirty_pixels: u32,
        now_ms: u32,
    ) -> DisplayCommitOutcome {
        self.record_commit(DisplayCommitSample::smooth(
            vsync_wait_us,
            redraw_us,
            dirty_pixels,
            now_ms,
        ))
    }

    pub fn record_commit(&mut self, s: DisplayCommitSample) -> DisplayCommitOutcome {
        if !self.active_has_start {
            self.active_start_ms = s.now_ms;
            self.active_has_start = true;
        }
        self.active_end_ms = s.now_ms;

        let dirty_pm = permille_u32(s.dirty_pixels, self.cfg.fb_pixels);
        self.active_counts.record(s, dirty_pm);
        self.lifetime_counts.record(s, dirty_pm);

        self.active_vsync.record(s.vsync_wait_us);
        if s.vsync_wait_us > self.vsync_lifetime_max_us {
            self.vsync_lifetime_max_us = s.vsync_wait_us;
        }
        self.active_redraw.record(s.redraw_us);
        if s.redraw_us > self.redraw_lifetime_max_us {
            self.redraw_lifetime_max_us = s.redraw_us;
        }

        if self.active_counts.events >= self.cfg.window_samples {
            self.published_counts = self.active_counts;
            self.active_counts = DisplayPipelineCounts::EMPTY;
            self.published_elapsed_ms = elapsed_ms_since(self.active_end_ms, self.active_start_ms);
            self.active_start_ms = self.active_end_ms;
            self.published_vsync = self.active_vsync;
            self.active_vsync.reset();
            self.published_redraw = self.active_redraw;
            self.active_redraw.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        let verdict = self.verdict();
        let outcome = DisplayCommitOutcome {
            sample: s,
            dirty_area_permille: dirty_pm,
            verdict,
        };
        self.last = outcome;
        outcome
    }

    #[inline]
    pub fn verdict(&self) -> DisplayVerdict {
        let win = self.window_counts();
        let redraw =
            DisplayDistStats::from_hist(self.current_redraw(), self.redraw_lifetime_max_us);
        classify_verdict(&self.cfg, &win, &redraw)
    }

    pub fn snapshot(&self) -> DisplayPipelineSnapshot {
        let use_pub = self.windows_completed > 0;
        let win = self.window_counts();
        let elapsed_ms = if use_pub {
            self.published_elapsed_ms
        } else if self.active_has_start {
            elapsed_ms_since(self.active_end_ms, self.active_start_ms)
        } else {
            0
        };
        let vsync = DisplayDistStats::from_hist(self.current_vsync(), self.vsync_lifetime_max_us);
        let redraw =
            DisplayDistStats::from_hist(self.current_redraw(), self.redraw_lifetime_max_us);
        DisplayPipelineSnapshot {
            verdict: classify_verdict(&self.cfg, &win, &redraw),
            target_period_us: self.cfg.target_period_us,
            fb_pixels: self.cfg.fb_pixels,
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            frames_committed: win.frames_committed,
            underrun_count: win.underrun_count,
            vsync_timeout_count: win.vsync_timeout_count,
            skipped_commits: win.skipped_commits,
            refresh_fps_x10: fps_x10_u32(win.frames_committed, elapsed_ms),
            dirty_area_permille: win.avg_dirty_area_permille(),
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            vsync_wait_us: vsync,
            redraw_us: redraw,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_display_pipeline_health_json(&self.snapshot(), out)
    }

    const fn window_counts(&self) -> DisplayPipelineCounts {
        if self.windows_completed > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    const fn current_vsync(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_vsync
        } else {
            &self.active_vsync
        }
    }

    const fn current_redraw(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_redraw
        } else {
            &self.active_redraw
        }
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: DisplayPipelineConfig) -> DisplayPipelineConfig {
    if cfg.target_period_us == 0 {
        cfg.target_period_us = 1;
    }
    if cfg.fb_pixels == 0 {
        cfg.fb_pixels = 1;
    }
    cfg.tearing_redraw_p99_permille = clamp_pm(cfg.tearing_redraw_p99_permille);
    cfg.underrun_skip_rate_permille = clamp_pm(cfg.underrun_skip_rate_permille);
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn permille_of_u32(val: u32, pm: u16) -> u32 {
    let p = pm as u32;
    (val / 1_000)
        .saturating_mul(p)
        .saturating_add(((val % 1_000) * p) / 1_000)
}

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
        match ((num >> 10) * 1_000).checked_div(den >> 10) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

/// Pure 32-bit refresh rate in tenths of FPS (`frames * 10_000 / elapsed_ms`).
#[inline]
pub const fn fps_x10_u32(frames: u32, elapsed_ms: u32) -> u32 {
    if frames == 0 {
        return 0;
    }
    if frames <= (u32::MAX / 10_000) {
        match (frames * 10_000).checked_div(elapsed_ms) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match frames.checked_div(elapsed_ms) {
            Some(q) => q.saturating_mul(10_000),
            None => 0,
        }
    }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &DisplayPipelineConfig,
    win: &DisplayPipelineCounts,
    redraw: &DisplayDistStats,
) -> DisplayVerdict {
    if win.events == 0 {
        return DisplayVerdict::Smooth;
    }
    let has_redraw = redraw.samples > 0;
    if hits(win.underrun_count, cfg.underrun_count_threshold)
        || hits(win.vsync_timeout_count, cfg.underrun_vsync_timeouts)
        || hits(
            win.skip_rate_permille() as u32,
            cfg.underrun_skip_rate_permille as u32,
        )
        || (has_redraw && redraw.p99 > cfg.target_period_us)
    {
        return DisplayVerdict::Underrun;
    }
    let tight_us = permille_of_u32(cfg.target_period_us, cfg.tearing_redraw_p99_permille);
    if hits(win.vsync_timeout_count, cfg.tearing_vsync_timeouts)
        || hits(win.skipped_commits, cfg.tearing_skipped_commits)
        || (has_redraw && cfg.tearing_redraw_p99_permille > 0 && redraw.p99 >= tight_us)
    {
        DisplayVerdict::TearingRisk
    } else {
        DisplayVerdict::Smooth
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_counts(w: &mut ByteWriter<'_>, c: &DisplayPipelineCounts) -> Result<(), WebFrameError> {
    let dirty = u32::from(c.avg_dirty_area_permille());
    write_kv_u32s(
        w,
        &[
            (b"{\"events\":", c.events),
            (b",\"frames_committed\":", c.frames_committed),
            (b",\"underrun_count\":", c.underrun_count),
            (b",\"vsync_timeout_count\":", c.vsync_timeout_count),
            (b",\"skipped_commits\":", c.skipped_commits),
            (b",\"dirty_area_permille\":", dirty),
        ],
    )?;
    w.byte(b'}')
}

fn write_dist(w: &mut ByteWriter<'_>, d: &DisplayDistStats) -> Result<(), WebFrameError> {
    write_kv_u32s(
        w,
        &[
            (b"{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`DisplayPipelineSnapshot`] suitable for `/v1/display/health` (strictly omitting any `min`
/// keys).
pub fn write_display_pipeline_health_json(
    snap: &DisplayPipelineSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let l = snap.last;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"target_period_us\":", snap.target_period_us),
            (b",\"fb_pixels\":", snap.fb_pixels),
            (b",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"frames_committed\":", snap.frames_committed),
            (b",\"underrun_count\":", snap.underrun_count),
            (b",\"vsync_timeout_count\":", snap.vsync_timeout_count),
            (b",\"skipped_commits\":", snap.skipped_commits),
            (b",\"refresh_fps_x10\":", snap.refresh_fps_x10),
            (
                b",\"dirty_area_permille\":",
                u32::from(snap.dirty_area_permille),
            ),
            (b",\"last\":{\"vsync_wait_us\":", l.sample.vsync_wait_us),
            (b",\"redraw_us\":", l.sample.redraw_us),
            (
                b",\"dirty_area_permille\":",
                u32::from(l.dirty_area_permille),
            ),
        ],
    )?;
    for (k, v) in [
        (b",\"committed\":" as &[u8], l.sample.committed),
        (b",\"underrun\":", l.sample.underrun),
        (b",\"vsync_timeout\":", l.sample.vsync_timeout),
        (b",\"skipped\":", l.sample.skipped),
    ] {
        w.bytes(k)?;
        w.bool_lit(v)?;
    }
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"vsync_wait_us\":")?;
    write_dist(w, &snap.vsync_wait_us)?;
    w.bytes(b",\"redraw_us\":")?;
    write_dist(w, &snap.redraw_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
