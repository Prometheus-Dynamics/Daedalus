//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! camera capture and relay frame integrity monitor ([`McuCameraFrameIntegrityMonitor`]).
//!
//! Tracks per-frame capture and relay anomalies in fixed-size rolling windows alongside lifetime
//! totals:
//! - `total_frames`, `sof_skip_count`, `frame_drop_count`, `crc_err_count`, `dma_underrun_count`,
//!   and `stale_frame_count`,
//! - Pure-32-bit rolling `drop_rate_permille` and `crc_err_rate_permille`,
//! - Consecutive clean-frame streak (`clean_streak` and `max_clean_streak`),
//! - Inter-frame period jitter `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//!   `min`) via double-buffered [`LogLinearHist`],
//! - Non-latching [`IntegrityVerdict`] (`Clean | Degraded | Faulted`), and
//! - Zero-`core::fmt` `/v1/camera/integrity` JSON serialization via
//!   [`write_camera_frame_integrity_json`] (strictly zero `min` keys).

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default log-linear histogram octave count (`16`, covering `0..262_143 us` at `base_shift=0`).
pub const DEFAULT_CAMERA_INTEGRITY_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_CAMERA_INTEGRITY_WINDOW: u32 = 120;
/// Default expected inter-frame period (`20_000 us` = `50 Hz`).
pub const DEFAULT_CAMERA_TARGET_PERIOD_US: u32 = 20_000;
/// Default rolling drop rate (`>=`) entering [`IntegrityVerdict::Degraded`] (`10` = `1.0%`).
pub const DEFAULT_DEGRADED_DROP_RATE_PERMILLE: u16 = 10;
/// Default rolling drop rate (`>=`) entering [`IntegrityVerdict::Faulted`] (`100` = `10.0%`).
pub const DEFAULT_FAULTED_DROP_RATE_PERMILLE: u16 = 100;
/// Default rolling CRC error rate (`>=`) entering [`IntegrityVerdict::Degraded`] (`5` = `0.5%`).
pub const DEFAULT_DEGRADED_CRC_RATE_PERMILLE: u16 = 5;
/// Default rolling CRC error rate (`>=`) entering [`IntegrityVerdict::Faulted`] (`50` = `5.0%`).
pub const DEFAULT_FAULTED_CRC_RATE_PERMILLE: u16 = 50;
/// Default P99 inter-frame jitter (`>=`) entering [`IntegrityVerdict::Degraded`] (`2_000 us`).
pub const DEFAULT_DEGRADED_JITTER_P99_US: u32 = 2_000;
/// Default P99 inter-frame jitter (`>=`) entering [`IntegrityVerdict::Faulted`] (`8_000 us`).
pub const DEFAULT_FAULTED_JITTER_P99_US: u32 = 8_000;
/// Default per-window DMA underrun count (`>=`) entering [`IntegrityVerdict::Degraded`] (`1`).
pub const DEFAULT_DEGRADED_DMA_UNDERRUNS: u32 = 1;
/// Default per-window DMA underrun count (`>=`) entering [`IntegrityVerdict::Faulted`] (`5`).
pub const DEFAULT_FAULTED_DMA_UNDERRUNS: u32 = 5;
/// Default per-window stale frame count (`>=`) entering [`IntegrityVerdict::Degraded`] (`2`).
pub const DEFAULT_DEGRADED_STALE_FRAMES: u32 = 2;
/// Default per-window stale frame count (`>=`) entering [`IntegrityVerdict::Faulted`] (`10`).
pub const DEFAULT_FAULTED_STALE_FRAMES: u32 = 10;
/// Default per-window SOF skip count (`>=`) entering [`IntegrityVerdict::Degraded`] (`2`).
pub const DEFAULT_DEGRADED_SOF_SKIPS: u32 = 2;
/// Default per-window SOF skip count (`>=`) entering [`IntegrityVerdict::Faulted`] (`10`).
pub const DEFAULT_FAULTED_SOF_SKIPS: u32 = 10;

/// Non-latching camera capture & relay frame integrity verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum IntegrityVerdict {
    #[default]
    Clean = 0,
    Degraded = 1,
    Faulted = 2,
}

impl IntegrityVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuCameraFrameIntegrityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraFrameIntegrityConfig {
    /// Expected inter-frame interval in microseconds (`0` clamps to `1`; e.g. `20_000` for 50 Hz).
    pub target_period_us: u32,
    /// Rolling drop rate permille (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_drop_rate_permille: u16,
    /// Rolling drop rate permille (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_drop_rate_permille: u16,
    /// Rolling CRC error rate permille (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_crc_rate_permille: u16,
    /// Rolling CRC error rate permille (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_crc_rate_permille: u16,
    /// Window P99 jitter in microseconds (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_jitter_p99_us: u32,
    /// Window P99 jitter in microseconds (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_jitter_p99_us: u32,
    /// Window DMA underrun count (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_dma_underruns: u32,
    /// Window DMA underrun count (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_dma_underruns: u32,
    /// Window stale frame count (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_stale_frames: u32,
    /// Window stale frame count (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_stale_frames: u32,
    /// Window SOF skip count (`>=`) entering [`IntegrityVerdict::Degraded`] (`0` disables).
    pub degraded_sof_skips: u32,
    /// Window SOF skip count (`>=`) entering [`IntegrityVerdict::Faulted`] (`0` disables).
    pub faulted_sof_skips: u32,
    /// Rolling window size in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear jitter histograms (`0`).
    pub base_shift: u8,
}

impl Default for CameraFrameIntegrityConfig {
    fn default() -> Self {
        Self::new(DEFAULT_CAMERA_TARGET_PERIOD_US)
    }
}

impl CameraFrameIntegrityConfig {
    pub const fn new(target_period_us: u32) -> Self {
        Self {
            target_period_us,
            degraded_drop_rate_permille: DEFAULT_DEGRADED_DROP_RATE_PERMILLE,
            faulted_drop_rate_permille: DEFAULT_FAULTED_DROP_RATE_PERMILLE,
            degraded_crc_rate_permille: DEFAULT_DEGRADED_CRC_RATE_PERMILLE,
            faulted_crc_rate_permille: DEFAULT_FAULTED_CRC_RATE_PERMILLE,
            degraded_jitter_p99_us: DEFAULT_DEGRADED_JITTER_P99_US,
            faulted_jitter_p99_us: DEFAULT_FAULTED_JITTER_P99_US,
            degraded_dma_underruns: DEFAULT_DEGRADED_DMA_UNDERRUNS,
            faulted_dma_underruns: DEFAULT_FAULTED_DMA_UNDERRUNS,
            degraded_stale_frames: DEFAULT_DEGRADED_STALE_FRAMES,
            faulted_stale_frames: DEFAULT_FAULTED_STALE_FRAMES,
            degraded_sof_skips: DEFAULT_DEGRADED_SOF_SKIPS,
            faulted_sof_skips: DEFAULT_FAULTED_SOF_SKIPS,
            window_samples: DEFAULT_CAMERA_INTEGRITY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame capture & relay integrity observation fed to
/// [`McuCameraFrameIntegrityMonitor::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraFrameIntegritySample {
    /// Measured inter-frame period in microseconds (`0` skips jitter histogram update).
    pub period_us: u32,
    /// Start-of-frame interrupt skipped prior to or during this frame slot.
    pub sof_skip: bool,
    /// Frame dropped in capture or relay pipeline.
    pub frame_drop: bool,
    /// Frame or relay transport failed CRC validation.
    pub crc_err: bool,
    /// Capture DMA / FIFO experienced an underrun during this frame.
    pub dma_underrun: bool,
    /// Stale or duplicate frame delivered instead of a fresh exposure.
    pub stale_frame: bool,
}

impl CameraFrameIntegritySample {
    /// Constructs a clean frame sample with measured inter-frame `period_us`.
    #[inline]
    pub const fn clean(period_us: u32) -> Self {
        Self {
            period_us,
            sof_skip: false,
            frame_drop: false,
            crc_err: false,
            dma_underrun: false,
            stale_frame: false,
        }
    }

    /// Returns `true` when zero integrity anomaly flags are asserted.
    #[inline]
    pub const fn is_clean(self) -> bool {
        !self.sof_skip
            && !self.frame_drop
            && !self.crc_err
            && !self.dma_underrun
            && !self.stale_frame
    }
}

/// Immediate per-frame evaluation returned by [`McuCameraFrameIntegrityMonitor::record_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraFrameIntegrityOutcome {
    pub sample: CameraFrameIntegritySample,
    pub jitter_us: u32,
    pub clean: bool,
    pub clean_streak: u32,
    pub verdict: IntegrityVerdict,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` inter-frame period jitter distribution
/// (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraJitterDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl CameraJitterDistStats {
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

/// Window or lifetime frame integrity counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraIntegrityCounts {
    pub total_frames: u32,
    pub sof_skip_count: u32,
    pub frame_drop_count: u32,
    pub crc_err_count: u32,
    pub dma_underrun_count: u32,
    pub stale_frame_count: u32,
}

impl CameraIntegrityCounts {
    pub const EMPTY: Self = Self {
        total_frames: 0,
        sof_skip_count: 0,
        frame_drop_count: 0,
        crc_err_count: 0,
        dma_underrun_count: 0,
        stale_frame_count: 0,
    };

    /// Pure 32-bit `frame_drop_count * 1000 / total_frames` (`0` when `total_frames == 0`).
    #[inline]
    pub const fn drop_rate_permille(&self) -> u16 {
        permille_u32(self.frame_drop_count, self.total_frames)
    }

    /// Pure 32-bit `crc_err_count * 1000 / total_frames` (`0` when `total_frames == 0`).
    #[inline]
    pub const fn crc_err_rate_permille(&self) -> u16 {
        permille_u32(self.crc_err_count, self.total_frames)
    }

    #[inline]
    fn record(&mut self, s: CameraFrameIntegritySample) {
        self.total_frames = self.total_frames.saturating_add(1);
        if s.sof_skip {
            self.sof_skip_count = self.sof_skip_count.saturating_add(1);
        }
        if s.frame_drop {
            self.frame_drop_count = self.frame_drop_count.saturating_add(1);
        }
        if s.crc_err {
            self.crc_err_count = self.crc_err_count.saturating_add(1);
        }
        if s.dma_underrun {
            self.dma_underrun_count = self.dma_underrun_count.saturating_add(1);
        }
        if s.stale_frame {
            self.stale_frame_count = self.stale_frame_count.saturating_add(1);
        }
    }
}

/// Complete point-in-time snapshot of [`McuCameraFrameIntegrityMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraFrameIntegritySnapshot {
    pub verdict: IntegrityVerdict,
    pub target_period_us: u32,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub total_frames: u32,
    pub sof_skip_count: u32,
    pub frame_drop_count: u32,
    pub crc_err_count: u32,
    pub dma_underrun_count: u32,
    pub stale_frame_count: u32,
    pub drop_rate_permille: u16,
    pub crc_err_rate_permille: u16,
    pub clean_streak: u32,
    pub max_clean_streak: u32,
    pub last: CameraFrameIntegrityOutcome,
    pub window: CameraIntegrityCounts,
    pub lifetime: CameraIntegrityCounts,
    pub jitter_us: CameraJitterDistStats,
}

impl CameraFrameIntegritySnapshot {
    /// Serializes this snapshot into compact `/v1/camera/integrity` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_camera_frame_integrity_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` camera capture & relay frame integrity monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCameraFrameIntegrityMonitor<const OCTAVES: usize = DEFAULT_CAMERA_INTEGRITY_OCTAVES> {
    cfg: CameraFrameIntegrityConfig,
    last: CameraFrameIntegrityOutcome,
    clean_streak: u32,
    max_clean_streak: u32,
    windows_completed: u32,
    jitter_lifetime_max_us: u32,
    active_counts: CameraIntegrityCounts,
    published_counts: CameraIntegrityCounts,
    lifetime_counts: CameraIntegrityCounts,
    active_jitter: LogLinearHist<OCTAVES>,
    published_jitter: LogLinearHist<OCTAVES>,
}

impl Default for McuCameraFrameIntegrityMonitor<DEFAULT_CAMERA_INTEGRITY_OCTAVES> {
    fn default() -> Self {
        Self::new(CameraFrameIntegrityConfig::default())
    }
}

impl<const OCTAVES: usize> McuCameraFrameIntegrityMonitor<OCTAVES> {
    /// Creates a new camera frame integrity monitor with sanitized `cfg`.
    pub const fn new(cfg: CameraFrameIntegrityConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let empty_hist = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            last: CameraFrameIntegrityOutcome {
                sample: CameraFrameIntegritySample::clean(0),
                jitter_us: 0,
                clean: true,
                clean_streak: 0,
                verdict: IntegrityVerdict::Clean,
            },
            clean_streak: 0,
            max_clean_streak: 0,
            windows_completed: 0,
            jitter_lifetime_max_us: 0,
            active_counts: CameraIntegrityCounts::EMPTY,
            published_counts: CameraIntegrityCounts::EMPTY,
            lifetime_counts: CameraIntegrityCounts::EMPTY,
            active_jitter: empty_hist,
            published_jitter: empty_hist,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CameraFrameIntegrityConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: CameraFrameIntegrityConfig) {
        self.cfg = sanitize_config(cfg);
    }

    #[inline]
    pub const fn clean_streak(&self) -> u32 {
        self.clean_streak
    }

    #[inline]
    pub const fn max_clean_streak(&self) -> u32 {
        self.max_clean_streak
    }

    /// Convenience helper for recording a clean frame with inter-frame interval `period_us`.
    #[inline]
    pub fn record_clean(&mut self, period_us: u32) -> CameraFrameIntegrityOutcome {
        self.record_frame(CameraFrameIntegritySample::clean(period_us))
    }

    /// Records one camera capture/relay frame event, updates lockstep rolling windows and
    /// consecutive clean streak, and returns the immediate [`CameraFrameIntegrityOutcome`].
    pub fn record_frame(
        &mut self,
        sample: CameraFrameIntegritySample,
    ) -> CameraFrameIntegrityOutcome {
        let clean = sample.is_clean();
        if clean {
            self.clean_streak = self.clean_streak.saturating_add(1);
            if self.clean_streak > self.max_clean_streak {
                self.max_clean_streak = self.clean_streak;
            }
        } else {
            self.clean_streak = 0;
        }

        let jitter_us = if sample.period_us > 0 {
            let j = sample.period_us.abs_diff(self.cfg.target_period_us);
            self.active_jitter.record(j);
            if j > self.jitter_lifetime_max_us {
                self.jitter_lifetime_max_us = j;
            }
            j
        } else {
            0
        };

        self.active_counts.record(sample);
        self.lifetime_counts.record(sample);

        if self.active_counts.total_frames >= self.cfg.window_samples {
            self.published_counts = self.active_counts;
            self.active_counts = CameraIntegrityCounts::EMPTY;
            self.published_jitter = self.active_jitter;
            self.active_jitter.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        let verdict = self.verdict();
        let outcome = CameraFrameIntegrityOutcome {
            sample,
            jitter_us,
            clean,
            clean_streak: self.clean_streak,
            verdict,
        };
        self.last = outcome;
        outcome
    }

    /// Current non-latching [`IntegrityVerdict`].
    #[inline]
    pub fn verdict(&self) -> IntegrityVerdict {
        let win = self.window_counts();
        let jitter = CameraJitterDistStats::from_hist(
            self.current_jitter_hist(),
            self.jitter_lifetime_max_us,
        );
        classify_verdict(&self.cfg, &win, &jitter)
    }

    /// Returns a point-in-time [`CameraFrameIntegritySnapshot`].
    pub fn snapshot(&self) -> CameraFrameIntegritySnapshot {
        let win = self.window_counts();
        let jitter = CameraJitterDistStats::from_hist(
            self.current_jitter_hist(),
            self.jitter_lifetime_max_us,
        );
        CameraFrameIntegritySnapshot {
            verdict: classify_verdict(&self.cfg, &win, &jitter),
            target_period_us: self.cfg.target_period_us,
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            total_frames: win.total_frames,
            sof_skip_count: win.sof_skip_count,
            frame_drop_count: win.frame_drop_count,
            crc_err_count: win.crc_err_count,
            dma_underrun_count: win.dma_underrun_count,
            stale_frame_count: win.stale_frame_count,
            drop_rate_permille: win.drop_rate_permille(),
            crc_err_rate_permille: win.crc_err_rate_permille(),
            clean_streak: self.clean_streak,
            max_clean_streak: self.max_clean_streak,
            last: self.last,
            window: win,
            lifetime: self.lifetime_counts,
            jitter_us: jitter,
        }
    }

    /// Clears all rolling histograms, streaks, and counters while preserving configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact `/v1/camera/integrity` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_camera_frame_integrity_json(&snap, out)
    }

    #[inline]
    const fn window_counts(&self) -> CameraIntegrityCounts {
        if self.windows_completed > 0 {
            self.published_counts
        } else {
            self.active_counts
        }
    }

    #[inline]
    const fn current_jitter_hist(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_jitter
        } else {
            &self.active_jitter
        }
    }
}

const fn sanitize_config(mut cfg: CameraFrameIntegrityConfig) -> CameraFrameIntegrityConfig {
    if cfg.target_period_us == 0 {
        cfg.target_period_us = 1;
    }
    if cfg.degraded_drop_rate_permille > 1_000 {
        cfg.degraded_drop_rate_permille = 1_000;
    }
    if cfg.faulted_drop_rate_permille > 1_000 {
        cfg.faulted_drop_rate_permille = 1_000;
    }
    if cfg.degraded_crc_rate_permille > 1_000 {
        cfg.degraded_crc_rate_permille = 1_000;
    }
    if cfg.faulted_crc_rate_permille > 1_000 {
        cfg.faulted_crc_rate_permille = 1_000;
    }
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

const fn hits_u16(val: u16, threshold: u16) -> bool {
    threshold > 0 && val >= threshold
}

const fn hits_u32(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &CameraFrameIntegrityConfig,
    win: &CameraIntegrityCounts,
    jitter: &CameraJitterDistStats,
) -> IntegrityVerdict {
    if win.total_frames == 0 {
        return IntegrityVerdict::Clean;
    }
    let drop_pm = win.drop_rate_permille();
    let crc_pm = win.crc_err_rate_permille();
    let has_jitter = jitter.samples > 0;

    if hits_u16(drop_pm, cfg.faulted_drop_rate_permille)
        || hits_u16(crc_pm, cfg.faulted_crc_rate_permille)
        || hits_u32(win.dma_underrun_count, cfg.faulted_dma_underruns)
        || hits_u32(win.stale_frame_count, cfg.faulted_stale_frames)
        || hits_u32(win.sof_skip_count, cfg.faulted_sof_skips)
        || (has_jitter && hits_u32(jitter.p99, cfg.faulted_jitter_p99_us))
    {
        return IntegrityVerdict::Faulted;
    }

    if hits_u16(drop_pm, cfg.degraded_drop_rate_permille)
        || hits_u16(crc_pm, cfg.degraded_crc_rate_permille)
        || hits_u32(win.dma_underrun_count, cfg.degraded_dma_underruns)
        || hits_u32(win.stale_frame_count, cfg.degraded_stale_frames)
        || hits_u32(win.sof_skip_count, cfg.degraded_sof_skips)
        || (has_jitter && hits_u32(jitter.p99, cfg.degraded_jitter_p99_us))
    {
        IntegrityVerdict::Degraded
    } else {
        IntegrityVerdict::Clean
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

fn write_counts(w: &mut ByteWriter<'_>, c: &CameraIntegrityCounts) -> Result<(), WebFrameError> {
    let fields: [(&[u8], u32); 8] = [
        (b"{\"total_frames\":", c.total_frames),
        (b",\"sof_skip_count\":", c.sof_skip_count),
        (b",\"frame_drop_count\":", c.frame_drop_count),
        (b",\"crc_err_count\":", c.crc_err_count),
        (b",\"dma_underrun_count\":", c.dma_underrun_count),
        (b",\"stale_frame_count\":", c.stale_frame_count),
        (
            b",\"drop_rate_permille\":",
            u32::from(c.drop_rate_permille()),
        ),
        (
            b",\"crc_err_rate_permille\":",
            u32::from(c.crc_err_rate_permille()),
        ),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.byte(b'}')
}

fn write_jitter(w: &mut ByteWriter<'_>, d: &CameraJitterDistStats) -> Result<(), WebFrameError> {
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
/// [`CameraFrameIntegritySnapshot`] suitable for `/v1/camera/integrity` (strictly omitting any
/// `min` keys).
pub fn write_camera_frame_integrity_json(
    snap: &CameraFrameIntegritySnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    let top: [(&[u8], u32); 13] = [
        (b"\",\"target_period_us\":", snap.target_period_us),
        (b",\"window_samples\":", snap.window_samples),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"total_frames\":", snap.total_frames),
        (b",\"sof_skip_count\":", snap.sof_skip_count),
        (b",\"frame_drop_count\":", snap.frame_drop_count),
        (b",\"crc_err_count\":", snap.crc_err_count),
        (b",\"dma_underrun_count\":", snap.dma_underrun_count),
        (b",\"stale_frame_count\":", snap.stale_frame_count),
        (
            b",\"drop_rate_permille\":",
            u32::from(snap.drop_rate_permille),
        ),
        (
            b",\"crc_err_rate_permille\":",
            u32::from(snap.crc_err_rate_permille),
        ),
        (b",\"clean_streak\":", snap.clean_streak),
        (b",\"max_clean_streak\":", snap.max_clean_streak),
    ];
    for (k, v) in top {
        kv_u32(w, k, v)?;
    }

    let l = snap.last;
    kv_u32(w, b",\"last\":{\"period_us\":", l.sample.period_us)?;
    kv_u32(w, b",\"jitter_us\":", l.jitter_us)?;
    let flags: [(&[u8], bool); 6] = [
        (b",\"clean\":", l.clean),
        (b",\"sof_skip\":", l.sample.sof_skip),
        (b",\"frame_drop\":", l.sample.frame_drop),
        (b",\"crc_err\":", l.sample.crc_err),
        (b",\"dma_underrun\":", l.sample.dma_underrun),
        (b",\"stale_frame\":", l.sample.stale_frame),
    ];
    for (k, v) in flags {
        kv_bool(w, k, v)?;
    }
    w.bytes(b"},\"window\":")?;
    write_counts(w, &snap.window)?;
    w.bytes(b",\"lifetime\":")?;
    write_counts(w, &snap.lifetime)?;
    w.bytes(b",\"jitter_us\":")?;
    write_jitter(w, &snap.jitter_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
