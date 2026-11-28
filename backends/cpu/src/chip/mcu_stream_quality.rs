//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! dynamic stream quality & cadence governor ([`McuStreamQualityGovernor`]).
//!
//! Couples [`McuMaxLatencyGuard`]'s [`SlaAction`], live TX queue utilization
//! (`tx_queue_util_permille`), and remaining frame headroom (`headroom_us`) into five
//! hysteresis-guarded operating tiers ([`StreamTier`]: `Full | Balanced | Light | Minimal |
//! Paused`) with concrete runtime stream knobs (`preview_cadence_frames`, `jpeg_quality`,
//! `jpeg_decim_shift`, `relay_cadence_frames`, `live_ws_cadence_frames`):
//! - Downgrades promptly under latency, TX-queue, or headroom pressure so preview/relay traffic
//!   never pushes full-loop `MAX` over budget.
//! - Upgrades one tier at a time only after `upgrade_clean_frames` consecutive frames with
//!   hysteresis margin, preventing oscillation; never latches permanently paused.
//! - Tracks `tier_transitions`, `downgrades`, `upgrades`, `paused_frames`, double-buffered
//!   [`RollingLogLinearHist`] `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` (strictly omitting
//!   `min`) for `tx_queue_util_permille` and `headroom_us`, and exports compact zero-`core::fmt`
//!   JSON via [`write_stream_quality_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::mcu_latency_guard::SlaAction;
use super::web_frame::{ByteWriter, WebFrameError};

/// Number of ordered stream quality operating tiers (`5`).
pub const STREAM_TIER_COUNT: usize = 5;
/// Default log-linear histogram octave count (`16`, covering `0..262_143` at `base_shift=0`).
pub const DEFAULT_STREAM_QUALITY_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_STREAM_QUALITY_WINDOW: u32 = 120;
/// Default consecutive pressure frames required before stepping down (`2`).
pub const DEFAULT_STREAM_DOWNGRADE_STREAK: u16 = 2;
/// Default consecutive clean headroom frames required before stepping up one tier (`30`).
pub const DEFAULT_STREAM_UPGRADE_CLEAN_FRAMES: u16 = 30;

/// Ordered hysteresis-protected preview/relay stream operating tier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum StreamTier {
    #[default]
    Full = 0,
    Balanced = 1,
    Light = 2,
    Minimal = 3,
    Paused = 4,
}

impl StreamTier {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Balanced => "balanced",
            Self::Light => "light",
            Self::Minimal => "minimal",
            Self::Paused => "paused",
        }
    }

    #[inline]
    pub const fn is_paused(self) -> bool {
        matches!(self, Self::Paused)
    }

    /// Steps one tier safer toward [`Self::Paused`].
    #[inline]
    pub const fn step_down(self) -> Self {
        match self {
            Self::Full => Self::Balanced,
            Self::Balanced => Self::Light,
            Self::Light => Self::Minimal,
            Self::Minimal | Self::Paused => Self::Paused,
        }
    }

    /// Steps one tier richer toward [`Self::Full`].
    #[inline]
    pub const fn step_up(self) -> Self {
        match self {
            Self::Full | Self::Balanced => Self::Full,
            Self::Light => Self::Balanced,
            Self::Minimal => Self::Light,
            Self::Paused => Self::Minimal,
        }
    }
}

/// Concrete runtime streaming knobs emitted for each [`StreamTier`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamKnobs {
    /// Preview emit cadence in frames (`0` = paused, `1` = every frame, `N` = every Nth frame).
    pub preview_cadence_frames: u8,
    /// Preview JPEG quality (`0` = paused, `1..=100`).
    pub jpeg_quality: u8,
    /// Preview spatial decimation shift (`0` = 1x, `1` = 1/2x, `2` = 1/4x).
    pub jpeg_decim_shift: u8,
    /// Relay stream emit cadence in frames (`0` = paused).
    pub relay_cadence_frames: u8,
    /// Live WebSocket/SSE telemetry emit cadence in frames (`0` = paused).
    pub live_ws_cadence_frames: u8,
}

/// Default per-tier runtime knobs (`Full | Balanced | Light | Minimal | Paused`).
pub const DEFAULT_STREAM_TIER_KNOBS: [StreamKnobs; STREAM_TIER_COUNT] = [
    StreamKnobs {
        preview_cadence_frames: 1,
        jpeg_quality: 82,
        jpeg_decim_shift: 0,
        relay_cadence_frames: 1,
        live_ws_cadence_frames: 1,
    },
    StreamKnobs {
        preview_cadence_frames: 2,
        jpeg_quality: 72,
        jpeg_decim_shift: 0,
        relay_cadence_frames: 2,
        live_ws_cadence_frames: 2,
    },
    StreamKnobs {
        preview_cadence_frames: 4,
        jpeg_quality: 60,
        jpeg_decim_shift: 1,
        relay_cadence_frames: 4,
        live_ws_cadence_frames: 4,
    },
    StreamKnobs {
        preview_cadence_frames: 8,
        jpeg_quality: 45,
        jpeg_decim_shift: 2,
        relay_cadence_frames: 8,
        live_ws_cadence_frames: 8,
    },
    StreamKnobs {
        preview_cadence_frames: 0,
        jpeg_quality: 0,
        jpeg_decim_shift: 2,
        relay_cadence_frames: 0,
        live_ws_cadence_frames: 0,
    },
];

/// Hysteresis and pressure thresholds for [`McuStreamQualityGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamQualityConfig {
    pub tiers: [StreamKnobs; STREAM_TIER_COUNT],
    /// Consecutive pressure frames required before stepping down (`0` clamps to `1`).
    pub downgrade_streak: u16,
    /// Consecutive clean headroom frames required before upgrading one tier (`0` clamps to `1`).
    pub upgrade_clean_frames: u16,
    /// TX queue utilization permille (`>=`) targeting [`StreamTier::Balanced`] (`450`).
    pub queue_balanced_permille: u16,
    /// TX queue utilization permille (`>=`) targeting [`StreamTier::Light`] (`650`).
    pub queue_light_permille: u16,
    /// TX queue utilization permille (`>=`) targeting [`StreamTier::Minimal`] (`820`).
    pub queue_minimal_permille: u16,
    /// TX queue utilization permille (`>=`) targeting [`StreamTier::Paused`] (`940`).
    pub queue_pause_permille: u16,
    /// Frame headroom (`<`) targeting [`StreamTier::Balanced`] (`4_000 us`).
    pub headroom_balanced_us: u32,
    /// Frame headroom (`<`) targeting [`StreamTier::Light`] (`2_500 us`).
    pub headroom_light_us: u32,
    /// Frame headroom (`<`) targeting [`StreamTier::Minimal`] (`1_200 us`).
    pub headroom_minimal_us: u32,
    /// Frame headroom (`<`) targeting [`StreamTier::Paused`] (`400 us`).
    pub headroom_pause_us: u32,
    /// Extra TX-queue hysteresis margin below the downgrade threshold to allow upgrade (`100`).
    pub upgrade_queue_margin_permille: u16,
    /// Extra headroom hysteresis margin above the downgrade threshold to allow upgrade (`600 us`).
    pub upgrade_headroom_margin_us: u32,
    /// Rolling histogram window length in frames (`0` clamps to `1`).
    pub window_samples: u32,
    /// Base shift for internal log-linear histograms (`0`).
    pub base_shift: u8,
}

impl Default for StreamQualityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamQualityConfig {
    pub const fn new() -> Self {
        Self {
            tiers: DEFAULT_STREAM_TIER_KNOBS,
            downgrade_streak: DEFAULT_STREAM_DOWNGRADE_STREAK,
            upgrade_clean_frames: DEFAULT_STREAM_UPGRADE_CLEAN_FRAMES,
            queue_balanced_permille: 450,
            queue_light_permille: 650,
            queue_minimal_permille: 820,
            queue_pause_permille: 940,
            headroom_balanced_us: 4_000,
            headroom_light_us: 2_500,
            headroom_minimal_us: 1_200,
            headroom_pause_us: 400,
            upgrade_queue_margin_permille: 100,
            upgrade_headroom_margin_us: 600,
            window_samples: DEFAULT_STREAM_QUALITY_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame telemetry input fed to [`McuStreamQualityGovernor::evaluate_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamQualitySample {
    pub sla_action: SlaAction,
    /// Live TX queue utilization in permille (`0..=1000`).
    pub tx_queue_util_permille: u16,
    /// Remaining frame budget headroom in microseconds.
    pub headroom_us: u32,
}

/// Immediate per-frame decision returned by [`McuStreamQualityGovernor::evaluate_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamQualityDecision {
    pub tier: StreamTier,
    pub knobs: StreamKnobs,
    pub changed: bool,
    pub sla_action: SlaAction,
    pub pressure_streak: u16,
    pub clean_streak: u16,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` distribution summary (strictly omitting
/// `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamQualityDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl StreamQualityDistStats {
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

/// Complete point-in-time snapshot of [`McuStreamQualityGovernor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamQualitySnapshot {
    pub tier: StreamTier,
    pub knobs: StreamKnobs,
    pub last_sla_action: SlaAction,
    pub last_tx_queue_util_permille: u16,
    pub last_headroom_us: u32,
    pub frames_evaluated: u32,
    pub windows_completed: u32,
    pub tier_transitions: u32,
    pub downgrades: u32,
    pub upgrades: u32,
    pub paused_frames: u32,
    pub pressure_streak: u16,
    pub clean_streak: u16,
    pub tx_queue_util_permille: StreamQualityDistStats,
    pub headroom_us: StreamQualityDistStats,
}

impl StreamQualitySnapshot {
    /// Serializes this snapshot into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_stream_quality_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` dynamic stream quality & cadence governor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuStreamQualityGovernor<const OCTAVES: usize = DEFAULT_STREAM_QUALITY_OCTAVES> {
    cfg: StreamQualityConfig,
    tier: StreamTier,
    last_sla_action: SlaAction,
    last_tx_queue_util_permille: u16,
    last_headroom_us: u32,
    frames_evaluated: u32,
    tier_transitions: u32,
    downgrades: u32,
    upgrades: u32,
    paused_frames: u32,
    pressure_streak: u16,
    clean_streak: u16,
    tx_queue_hist: RollingLogLinearHist<OCTAVES>,
    headroom_hist: RollingLogLinearHist<OCTAVES>,
}

impl Default for McuStreamQualityGovernor<DEFAULT_STREAM_QUALITY_OCTAVES> {
    fn default() -> Self {
        Self::new(StreamQualityConfig::default())
    }
}

impl<const OCTAVES: usize> McuStreamQualityGovernor<OCTAVES> {
    /// Creates a new stream quality governor starting at [`StreamTier::Full`].
    pub const fn new(cfg: StreamQualityConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            tx_queue_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            headroom_hist: RollingLogLinearHist::with_base_shift(
                cfg.window_samples,
                cfg.base_shift,
            ),
            cfg,
            tier: StreamTier::Full,
            last_sla_action: SlaAction::None,
            last_tx_queue_util_permille: 0,
            last_headroom_us: 0,
            frames_evaluated: 0,
            tier_transitions: 0,
            downgrades: 0,
            upgrades: 0,
            paused_frames: 0,
            pressure_streak: 0,
            clean_streak: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &StreamQualityConfig {
        &self.cfg
    }

    /// Updates knobs and thresholds live without resetting state or histograms.
    pub fn set_config(&mut self, cfg: StreamQualityConfig) {
        self.cfg = sanitize_config(cfg);
    }

    #[inline]
    pub const fn tier(&self) -> StreamTier {
        self.tier
    }

    #[inline]
    pub const fn knobs(&self) -> StreamKnobs {
        self.cfg.tiers[self.tier.index()]
    }

    /// Evaluates one frame's [`SlaAction`], TX queue utilization, and headroom, updates rolling
    /// histograms and hysteresis streaks, and returns the active [`StreamQualityDecision`].
    pub fn evaluate_frame(&mut self, sample: StreamQualitySample) -> StreamQualityDecision {
        let queue_pm = if sample.tx_queue_util_permille > 1_000 {
            1_000
        } else {
            sample.tx_queue_util_permille
        };
        self.frames_evaluated = self.frames_evaluated.saturating_add(1);
        self.last_sla_action = sample.sla_action;
        self.last_tx_queue_util_permille = queue_pm;
        self.last_headroom_us = sample.headroom_us;

        let _ = self.tx_queue_hist.record(u32::from(queue_pm));
        let _ = self.headroom_hist.record(sample.headroom_us);

        let sla_tier = tier_for_sla(sample.sla_action);
        let queue_tier = tier_for_queue(&self.cfg, queue_pm);
        let headroom_tier = tier_for_headroom(&self.cfg, sample.headroom_us);
        let desired_down = max_tier(sla_tier, max_tier(queue_tier, headroom_tier));

        let mut changed = false;
        if desired_down > self.tier {
            self.clean_streak = 0;
            self.pressure_streak = self.pressure_streak.saturating_add(1);
            let emergency =
                sample.sla_action >= SlaAction::ShedAuxiliary || sample.headroom_us == 0;
            if emergency || self.pressure_streak >= self.cfg.downgrade_streak {
                self.tier = desired_down;
                self.downgrades = self.downgrades.saturating_add(1);
                self.tier_transitions = self.tier_transitions.saturating_add(1);
                self.pressure_streak = 0;
                changed = true;
            }
        } else if self.tier > StreamTier::Full
            && can_upgrade_one(&self.cfg, self.tier, sla_tier, queue_pm, sample.headroom_us)
        {
            self.pressure_streak = 0;
            self.clean_streak = self.clean_streak.saturating_add(1);
            if self.clean_streak >= self.cfg.upgrade_clean_frames {
                self.tier = self.tier.step_up();
                self.upgrades = self.upgrades.saturating_add(1);
                self.tier_transitions = self.tier_transitions.saturating_add(1);
                self.clean_streak = 0;
                changed = true;
            }
        } else {
            self.pressure_streak = 0;
            self.clean_streak = 0;
        }

        if self.tier.is_paused() {
            self.paused_frames = self.paused_frames.saturating_add(1);
        }

        StreamQualityDecision {
            tier: self.tier,
            knobs: self.knobs(),
            changed,
            sla_action: sample.sla_action,
            pressure_streak: self.pressure_streak,
            clean_streak: self.clean_streak,
        }
    }

    /// Manually forces a specific [`StreamTier`], clearing hysteresis streaks.
    pub fn force_tier(&mut self, tier: StreamTier) -> StreamQualityDecision {
        let changed = tier != self.tier;
        if changed {
            if tier > self.tier {
                self.downgrades = self.downgrades.saturating_add(1);
            } else {
                self.upgrades = self.upgrades.saturating_add(1);
            }
            self.tier = tier;
            self.tier_transitions = self.tier_transitions.saturating_add(1);
        }
        self.pressure_streak = 0;
        self.clean_streak = 0;
        StreamQualityDecision {
            tier: self.tier,
            knobs: self.knobs(),
            changed,
            sla_action: self.last_sla_action,
            pressure_streak: 0,
            clean_streak: 0,
        }
    }

    /// Returns a point-in-time [`StreamQualitySnapshot`].
    pub fn snapshot(&self) -> StreamQualitySnapshot {
        StreamQualitySnapshot {
            tier: self.tier,
            knobs: self.knobs(),
            last_sla_action: self.last_sla_action,
            last_tx_queue_util_permille: self.last_tx_queue_util_permille,
            last_headroom_us: self.last_headroom_us,
            frames_evaluated: self.frames_evaluated,
            windows_completed: self.headroom_hist.windows_completed(),
            tier_transitions: self.tier_transitions,
            downgrades: self.downgrades,
            upgrades: self.upgrades,
            paused_frames: self.paused_frames,
            pressure_streak: self.pressure_streak,
            clean_streak: self.clean_streak,
            tx_queue_util_permille: StreamQualityDistStats::from_rolling(&self.tx_queue_hist),
            headroom_us: StreamQualityDistStats::from_rolling(&self.headroom_hist),
        }
    }

    /// Resets back to [`StreamTier::Full`] and clears all counters/histograms while preserving
    /// configuration.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Serializes the current snapshot into compact zero-`core::fmt` JSON (zero `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let snap = self.snapshot();
        write_stream_quality_json(&snap, out)
    }
}

const fn sanitize_config(mut cfg: StreamQualityConfig) -> StreamQualityConfig {
    if cfg.downgrade_streak == 0 {
        cfg.downgrade_streak = 1;
    }
    if cfg.upgrade_clean_frames == 0 {
        cfg.upgrade_clean_frames = 1;
    }
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

#[inline]
const fn max_tier(a: StreamTier, b: StreamTier) -> StreamTier {
    if (a as u8) >= (b as u8) { a } else { b }
}

#[inline]
const fn tier_for_sla(action: SlaAction) -> StreamTier {
    match action {
        SlaAction::None => StreamTier::Full,
        SlaAction::DeferTelemetry => StreamTier::Balanced,
        SlaAction::SkipPreview => StreamTier::Light,
        SlaAction::ShedAuxiliary => StreamTier::Minimal,
        SlaAction::StepDownMode => StreamTier::Paused,
    }
}

#[inline]
const fn tier_for_queue(cfg: &StreamQualityConfig, queue_pm: u16) -> StreamTier {
    if cfg.queue_pause_permille > 0 && queue_pm >= cfg.queue_pause_permille {
        StreamTier::Paused
    } else if cfg.queue_minimal_permille > 0 && queue_pm >= cfg.queue_minimal_permille {
        StreamTier::Minimal
    } else if cfg.queue_light_permille > 0 && queue_pm >= cfg.queue_light_permille {
        StreamTier::Light
    } else if cfg.queue_balanced_permille > 0 && queue_pm >= cfg.queue_balanced_permille {
        StreamTier::Balanced
    } else {
        StreamTier::Full
    }
}

#[inline]
const fn tier_for_headroom(cfg: &StreamQualityConfig, headroom_us: u32) -> StreamTier {
    if cfg.headroom_pause_us > 0 && headroom_us < cfg.headroom_pause_us {
        StreamTier::Paused
    } else if cfg.headroom_minimal_us > 0 && headroom_us < cfg.headroom_minimal_us {
        StreamTier::Minimal
    } else if cfg.headroom_light_us > 0 && headroom_us < cfg.headroom_light_us {
        StreamTier::Light
    } else if cfg.headroom_balanced_us > 0 && headroom_us < cfg.headroom_balanced_us {
        StreamTier::Balanced
    } else {
        StreamTier::Full
    }
}

#[inline]
const fn can_upgrade_one(
    cfg: &StreamQualityConfig,
    current: StreamTier,
    sla_tier: StreamTier,
    queue_pm: u16,
    headroom_us: u32,
) -> bool {
    let target = current.step_up();
    if (sla_tier as u8) > (target as u8) {
        return false;
    }
    let q_thresh = match current {
        StreamTier::Full => return false,
        StreamTier::Balanced => cfg.queue_balanced_permille,
        StreamTier::Light => cfg.queue_light_permille,
        StreamTier::Minimal => cfg.queue_minimal_permille,
        StreamTier::Paused => cfg.queue_pause_permille,
    };
    if q_thresh > 0 && queue_pm > q_thresh.saturating_sub(cfg.upgrade_queue_margin_permille) {
        return false;
    }
    let h_thresh = match current {
        StreamTier::Full => return false,
        StreamTier::Balanced => cfg.headroom_balanced_us,
        StreamTier::Light => cfg.headroom_light_us,
        StreamTier::Minimal => cfg.headroom_minimal_us,
        StreamTier::Paused => cfg.headroom_pause_us,
    };
    if h_thresh > 0 && headroom_us < h_thresh.saturating_add(cfg.upgrade_headroom_margin_us) {
        return false;
    }
    true
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_dist(w: &mut ByteWriter<'_>, d: &StreamQualityDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", d.samples)?;
    kv_u32(w, b",\"avg\":", d.avg)?;
    kv_u32(w, b",\"p50\":", d.p50)?;
    kv_u32(w, b",\"p90\":", d.p90)?;
    kv_u32(w, b",\"p99\":", d.p99)?;
    kv_u32(w, b",\"max\":", d.max)?;
    kv_u32(w, b",\"lifetime_max\":", d.lifetime_max)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`StreamQualitySnapshot`] (strictly omitting any `min` keys).
pub fn write_stream_quality_json(
    snap: &StreamQualitySnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"tier\":\"")?;
    w.bytes(snap.tier.as_str().as_bytes())?;
    w.bytes(b"\",\"last_sla_action\":\"")?;
    w.bytes(snap.last_sla_action.as_str().as_bytes())?;
    let knobs = snap.knobs;
    let knob_fields: [(&[u8], u32); 5] = [
        (
            b"\",\"knobs\":{\"preview_cadence_frames\":",
            u32::from(knobs.preview_cadence_frames),
        ),
        (b",\"jpeg_quality\":", u32::from(knobs.jpeg_quality)),
        (b",\"jpeg_decim_shift\":", u32::from(knobs.jpeg_decim_shift)),
        (
            b",\"relay_cadence_frames\":",
            u32::from(knobs.relay_cadence_frames),
        ),
        (
            b",\"live_ws_cadence_frames\":",
            u32::from(knobs.live_ws_cadence_frames),
        ),
    ];
    for (k, v) in knob_fields {
        kv_u32(w, k, v)?;
    }
    let fields: [(&[u8], u32); 10] = [
        (
            b"},\"last_tx_queue_util_permille\":",
            u32::from(snap.last_tx_queue_util_permille),
        ),
        (b",\"last_headroom_us\":", snap.last_headroom_us),
        (b",\"frames_evaluated\":", snap.frames_evaluated),
        (b",\"windows_completed\":", snap.windows_completed),
        (b",\"tier_transitions\":", snap.tier_transitions),
        (b",\"downgrades\":", snap.downgrades),
        (b",\"upgrades\":", snap.upgrades),
        (b",\"paused_frames\":", snap.paused_frames),
        (b",\"pressure_streak\":", u32::from(snap.pressure_streak)),
        (b",\"clean_streak\":", u32::from(snap.clean_streak)),
    ];
    for (k, v) in fields {
        kv_u32(w, k, v)?;
    }
    w.bytes(b",\"tx_queue_util_permille\":")?;
    write_dist(w, &snap.tx_queue_util_permille)?;
    w.bytes(b",\"headroom_us\":")?;
    write_dist(w, &snap.headroom_us)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
