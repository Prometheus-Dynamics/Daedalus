//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` AIMD preview & telemetry
//! stream rate controller ([`McuStreamRateController`]).
//!
//! Pairs link queue occupancy, encoded frame sizes, RTT, TX drops, and frame-budget slack into
//! fast multiplicative backoff on congestion and hysteresis-gated slow additive recovery when
//! the transport and vision loop are clear. Outputs bounded `(jpeg_quality, preview_period_ms,
//! telemetry_period_ms, congestion_state)` plans that never stall streaming indefinitely and
//! exports rolling `AVG / P50 / P90 / P99 / MAX` encoded bytes & TX queue occupancy (strictly
//! omitting `min`).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` samples).
pub const DEFAULT_STREAM_RATE_WINDOW: usize = 32;
/// Default JPEG quality floor (`30`).
pub const DEFAULT_FLOOR_JPEG_QUALITY: u8 = 30;
/// Default JPEG quality ceiling (`85`).
pub const DEFAULT_CEILING_JPEG_QUALITY: u8 = 85;
/// Default fastest preview frame period (`67 ms` ≈ `15 Hz`).
pub const DEFAULT_FLOOR_PREVIEW_PERIOD_MS: u16 = 67;
/// Default slowest preview frame period (`500 ms` = `2 Hz`, never stalls forever).
pub const DEFAULT_CEILING_PREVIEW_PERIOD_MS: u16 = 500;
/// Default fastest telemetry cadence (`33 ms` ≈ `30 Hz`).
pub const DEFAULT_FLOOR_TELEMETRY_PERIOD_MS: u16 = 33;
/// Default slowest telemetry cadence (`250 ms` = `4 Hz`).
pub const DEFAULT_CEILING_TELEMETRY_PERIOD_MS: u16 = 250;

/// Link & pipeline congestion classification produced by [`McuStreamRateController`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CongestionState {
    /// TX queue, RTT, and frame slack are clean; eligible for slow additive recovery.
    #[default]
    Clear = 0,
    /// Moderate queue occupancy or elevated RTT; hold current quality and cadence steady.
    Mild = 1,
    /// Heavy TX queue occupancy, high RTT, or low frame slack; apply moderate backoff.
    Backpressure = 2,
    /// TX drops, near-full queue, severe RTT spike, or zero frame slack; fast multiplicative
    /// backoff.
    Shedding = 3,
}

impl CongestionState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::Mild => "mild",
            Self::Backpressure => "backpressure",
            Self::Shedding => "shedding",
        }
    }
}

/// Pure-integer AIMD & hysteresis configuration for [`McuStreamRateController`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamRateConfig {
    /// Lowest JPEG quality permitted under heavy congestion (`1..=100`).
    pub floor_quality: u8,
    /// Highest JPEG quality permitted when link & CPU are clear (`floor_quality..=100`).
    pub ceiling_quality: u8,
    /// Shortest (fastest) preview frame interval in milliseconds (`>= 1`).
    pub floor_preview_period_ms: u16,
    /// Longest (slowest) preview frame interval in milliseconds (`>= floor_preview_period_ms`).
    pub ceiling_preview_period_ms: u16,
    /// Shortest (fastest) telemetry frame interval in milliseconds (`>= 1`).
    pub floor_telemetry_period_ms: u16,
    /// Longest (slowest) telemetry frame interval in milliseconds (`>= floor_telemetry_period_ms`).
    pub ceiling_telemetry_period_ms: u16,
    /// TX queue occupancy permille (`0..=1000`) at or above which [`CongestionState::Mild`] holds.
    pub mild_queue_permille: u16,
    /// TX queue occupancy permille at or above which [`CongestionState::Backpressure`] triggers.
    pub backpressure_queue_permille: u16,
    /// TX queue occupancy permille at or above which [`CongestionState::Shedding`] triggers.
    pub shed_queue_permille: u16,
    /// RTT threshold (`us`) above which `Mild` holds (`2x` -> `Backpressure`, `3x` -> `Shedding`).
    pub high_rtt_us: u32,
    /// Remaining frame slack (`us`) below which `Backpressure` triggers (`0` slack -> `Shedding`).
    pub low_slack_us: u32,
    /// Additive JPEG quality increase per recovery step.
    pub quality_step_up: u8,
    /// Steep JPEG quality drop on [`CongestionState::Shedding`] (half on `Backpressure`).
    pub quality_step_down: u8,
    /// Additive preview period reduction (`ms`) per recovery step.
    pub preview_recover_step_ms: u16,
    /// Additive telemetry period reduction (`ms`) per recovery step.
    pub telemetry_recover_step_ms: u16,
    /// Consecutive `Clear` samples required before each additive recovery step.
    pub recovery_streak_required: u16,
}

impl Default for StreamRateConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamRateConfig {
    /// Creates a balanced multi-transport streaming AIMD configuration (`const fn`).
    pub const fn new() -> Self {
        Self {
            floor_quality: DEFAULT_FLOOR_JPEG_QUALITY,
            ceiling_quality: DEFAULT_CEILING_JPEG_QUALITY,
            floor_preview_period_ms: DEFAULT_FLOOR_PREVIEW_PERIOD_MS,
            ceiling_preview_period_ms: DEFAULT_CEILING_PREVIEW_PERIOD_MS,
            floor_telemetry_period_ms: DEFAULT_FLOOR_TELEMETRY_PERIOD_MS,
            ceiling_telemetry_period_ms: DEFAULT_CEILING_TELEMETRY_PERIOD_MS,
            mild_queue_permille: 400,
            backpressure_queue_permille: 700,
            shed_queue_permille: 880,
            high_rtt_us: 40_000,
            low_slack_us: 2_000,
            quality_step_up: 2,
            quality_step_down: 12,
            preview_recover_step_ms: 15,
            telemetry_recover_step_ms: 10,
            recovery_streak_required: 6,
        }
    }
}

/// Active preview & telemetry pacing plan emitted by [`McuStreamRateController::record_sample`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StreamRatePlan {
    pub jpeg_quality: u8,
    pub preview_period_ms: u16,
    pub telemetry_period_ms: u16,
    pub congestion_state: CongestionState,
}

/// Complete telemetry snapshot of [`McuStreamRateController`] (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamRateSnapshot {
    pub plan: StreamRatePlan,
    pub samples: u32,
    pub total_tx_drops: u32,
    pub backoff_events: u32,
    pub recovery_steps: u32,
    pub clean_streak: u16,
    pub encoded_bytes: StageWindowStats,
    pub tx_queue_permille: StageWindowStats,
}

/// Zero-alloc `#![no_std]` pure-integer AIMD streaming & telemetry rate controller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuStreamRateController<const W: usize = DEFAULT_STREAM_RATE_WINDOW> {
    cfg: StreamRateConfig,
    plan: StreamRatePlan,
    samples: u32,
    total_tx_drops: u32,
    backoff_events: u32,
    recovery_steps: u32,
    clean_streak: u16,
    encoded_bytes_window: StageWindow<W>,
    queue_window: StageWindow<W>,
}

impl Default for McuStreamRateController<DEFAULT_STREAM_RATE_WINDOW> {
    fn default() -> Self {
        Self::new(StreamRateConfig::new())
    }
}

impl<const W: usize> McuStreamRateController<W> {
    /// Creates a rate controller starting at `(ceiling_quality, floor_preview_period_ms,
    /// floor_telemetry_period_ms)` (`const fn` for `static` or stack placement).
    pub const fn new(cfg: StreamRateConfig) -> Self {
        let floor_q = clamp_u8(cfg.floor_quality, 1, 100);
        let ceil_q = clamp_u8(cfg.ceiling_quality, floor_q, 100);
        let floor_prev = if cfg.floor_preview_period_ms == 0 {
            1
        } else {
            cfg.floor_preview_period_ms
        };
        let floor_tel = if cfg.floor_telemetry_period_ms == 0 {
            1
        } else {
            cfg.floor_telemetry_period_ms
        };
        Self {
            cfg,
            plan: StreamRatePlan {
                jpeg_quality: ceil_q,
                preview_period_ms: floor_prev,
                telemetry_period_ms: floor_tel,
                congestion_state: CongestionState::Clear,
            },
            samples: 0,
            total_tx_drops: 0,
            backoff_events: 0,
            recovery_steps: 0,
            clean_streak: 0,
            encoded_bytes_window: StageWindow::new(),
            queue_window: StageWindow::new(),
        }
    }

    /// Resets all rolling windows, event counters, and returns to nominal ceiling quality /
    /// fastest cadence while preserving configuration.
    pub fn reset(&mut self) {
        let fresh = Self::new(self.cfg);
        *self = fresh;
    }

    #[inline]
    pub const fn config(&self) -> StreamRateConfig {
        self.cfg
    }

    /// Ingests one frame/tick link & pipeline observation and returns the updated
    /// [`StreamRatePlan`]. Zero allocation, zero float, zero `div64`.
    pub fn record_sample(
        &mut self,
        tx_queue_permille: u16,
        encoded_bytes: u32,
        link_rtt_us: u32,
        tx_drops: u32,
        frame_slack_us: u32,
    ) -> StreamRatePlan {
        self.samples = self.samples.saturating_add(1);
        self.total_tx_drops = self.total_tx_drops.saturating_add(tx_drops);
        if encoded_bytes > 0 {
            self.encoded_bytes_window.record(encoded_bytes);
        }
        let q_pm = if tx_queue_permille > 1000 {
            1000
        } else {
            tx_queue_permille
        };
        self.queue_window.record(u32::from(q_pm));

        let (floor_q, ceil_q, floor_prev, ceil_prev, floor_tel, ceil_tel) =
            self.normalized_bounds();

        let shedding = tx_drops > 0
            || q_pm >= self.cfg.shed_queue_permille
            || frame_slack_us == 0
            || (self.cfg.high_rtt_us > 0 && link_rtt_us >= self.cfg.high_rtt_us.saturating_mul(3));
        let backpressure = q_pm >= self.cfg.backpressure_queue_permille
            || (self.cfg.low_slack_us > 0 && frame_slack_us < self.cfg.low_slack_us)
            || (self.cfg.high_rtt_us > 0 && link_rtt_us >= self.cfg.high_rtt_us.saturating_mul(2));
        let mild = q_pm >= self.cfg.mild_queue_permille
            || (self.cfg.high_rtt_us > 0 && link_rtt_us > self.cfg.high_rtt_us);

        let state = if shedding {
            CongestionState::Shedding
        } else if backpressure {
            CongestionState::Backpressure
        } else if mild {
            CongestionState::Mild
        } else {
            CongestionState::Clear
        };

        let mut quality = clamp_u8(self.plan.jpeg_quality, floor_q, ceil_q);
        let mut prev_ms = clamp_u16(self.plan.preview_period_ms, floor_prev, ceil_prev);
        let mut tel_ms = clamp_u16(self.plan.telemetry_period_ms, floor_tel, ceil_tel);

        match state {
            CongestionState::Shedding => {
                self.clean_streak = 0;
                self.backoff_events = self.backoff_events.saturating_add(1);
                let drop_q = self.cfg.quality_step_down.max(1);
                quality = clamp_u8(quality.saturating_sub(drop_q), floor_q, ceil_q);
                let next_prev = prev_ms.saturating_add((prev_ms >> 1).max(1));
                prev_ms = clamp_u16(next_prev, floor_prev, ceil_prev);
                let next_tel = tel_ms.saturating_add((tel_ms >> 1).max(1));
                tel_ms = clamp_u16(next_tel, floor_tel, ceil_tel);
            }
            CongestionState::Backpressure => {
                self.clean_streak = 0;
                self.backoff_events = self.backoff_events.saturating_add(1);
                let drop_q = (self.cfg.quality_step_down >> 1).max(1);
                quality = clamp_u8(quality.saturating_sub(drop_q), floor_q, ceil_q);
                let next_prev = prev_ms.saturating_add((prev_ms >> 2).max(1));
                prev_ms = clamp_u16(next_prev, floor_prev, ceil_prev);
                let next_tel = tel_ms.saturating_add((tel_ms >> 2).max(1));
                tel_ms = clamp_u16(next_tel, floor_tel, ceil_tel);
            }
            CongestionState::Mild => {
                self.clean_streak = 0;
            }
            CongestionState::Clear => {
                self.clean_streak = self.clean_streak.saturating_add(1);
                let req = self.cfg.recovery_streak_required.max(1);
                if self.clean_streak >= req {
                    self.clean_streak = 0;
                    if quality < ceil_q || prev_ms > floor_prev || tel_ms > floor_tel {
                        self.recovery_steps = self.recovery_steps.saturating_add(1);
                        quality = clamp_u8(
                            quality.saturating_add(self.cfg.quality_step_up.max(1)),
                            floor_q,
                            ceil_q,
                        );
                        prev_ms = clamp_u16(
                            prev_ms.saturating_sub(self.cfg.preview_recover_step_ms.max(1)),
                            floor_prev,
                            ceil_prev,
                        );
                        tel_ms = clamp_u16(
                            tel_ms.saturating_sub(self.cfg.telemetry_recover_step_ms.max(1)),
                            floor_tel,
                            ceil_tel,
                        );
                    }
                }
            }
        }

        self.plan = StreamRatePlan {
            jpeg_quality: quality,
            preview_period_ms: prev_ms,
            telemetry_period_ms: tel_ms,
            congestion_state: state,
        };
        self.plan
    }

    #[inline]
    pub const fn plan(&self) -> StreamRatePlan {
        self.plan
    }

    #[inline]
    pub const fn samples(&self) -> u32 {
        self.samples
    }

    #[inline]
    pub const fn total_tx_drops(&self) -> u32 {
        self.total_tx_drops
    }

    #[inline]
    pub const fn backoff_events(&self) -> u32 {
        self.backoff_events
    }

    #[inline]
    pub const fn recovery_steps(&self) -> u32 {
        self.recovery_steps
    }

    #[inline]
    pub const fn clean_streak(&self) -> u16 {
        self.clean_streak
    }

    /// Returns a full snapshot of active pacing plan, counters, and rolling `AVG / P50 / P90 /
    /// P99 / MAX` encoded frame bytes & TX queue occupancy permille (strictly omitting `min`).
    pub fn snapshot(&self) -> StreamRateSnapshot {
        StreamRateSnapshot {
            plan: self.plan,
            samples: self.samples,
            total_tx_drops: self.total_tx_drops,
            backoff_events: self.backoff_events,
            recovery_steps: self.recovery_steps,
            clean_streak: self.clean_streak,
            encoded_bytes: self.encoded_bytes_window.summary(),
            tx_queue_permille: self.queue_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_stream_rate_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_stream_rate_json(self, out)
    }

    #[inline]
    const fn normalized_bounds(&self) -> (u8, u8, u16, u16, u16, u16) {
        let floor_q = clamp_u8(self.cfg.floor_quality, 1, 100);
        let ceil_q = clamp_u8(self.cfg.ceiling_quality, floor_q, 100);
        let floor_prev = if self.cfg.floor_preview_period_ms == 0 {
            1
        } else {
            self.cfg.floor_preview_period_ms
        };
        let ceil_prev = if self.cfg.ceiling_preview_period_ms < floor_prev {
            floor_prev
        } else {
            self.cfg.ceiling_preview_period_ms
        };
        let floor_tel = if self.cfg.floor_telemetry_period_ms == 0 {
            1
        } else {
            self.cfg.floor_telemetry_period_ms
        };
        let ceil_tel = if self.cfg.ceiling_telemetry_period_ms < floor_tel {
            floor_tel
        } else {
            self.cfg.ceiling_telemetry_period_ms
        };
        (floor_q, ceil_q, floor_prev, ceil_prev, floor_tel, ceil_tel)
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuStreamRateController`]
/// (strictly omitting any `min` keys).
pub fn write_stream_rate_json<const W: usize>(
    controller: &McuStreamRateController<W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = controller.snapshot();
    let cfg = controller.config();

    w.bytes(b"{\"congestion_state\":\"")?;
    w.bytes(s.plan.congestion_state.as_str().as_bytes())?;
    w.bytes(b"\",\"jpeg_quality\":")?;
    w.u32(u32::from(s.plan.jpeg_quality))?;
    w.bytes(b",\"preview_period_ms\":")?;
    w.u32(u32::from(s.plan.preview_period_ms))?;
    w.bytes(b",\"telemetry_period_ms\":")?;
    w.u32(u32::from(s.plan.telemetry_period_ms))?;
    w.bytes(b",\"samples\":")?;
    w.u32(s.samples)?;
    w.bytes(b",\"total_tx_drops\":")?;
    w.u32(s.total_tx_drops)?;
    w.bytes(b",\"backoff_events\":")?;
    w.u32(s.backoff_events)?;
    w.bytes(b",\"recovery_steps\":")?;
    w.u32(s.recovery_steps)?;
    w.bytes(b",\"clean_streak\":")?;
    w.u32(u32::from(s.clean_streak))?;
    w.bytes(b",\"floor_quality\":")?;
    w.u32(u32::from(cfg.floor_quality))?;
    w.bytes(b",\"ceiling_quality\":")?;
    w.u32(u32::from(cfg.ceiling_quality))?;
    w.bytes(b",\"floor_preview_period_ms\":")?;
    w.u32(u32::from(cfg.floor_preview_period_ms))?;
    w.bytes(b",\"ceiling_preview_period_ms\":")?;
    w.u32(u32::from(cfg.ceiling_preview_period_ms))?;
    w.bytes(b",\"floor_telemetry_period_ms\":")?;
    w.u32(u32::from(cfg.floor_telemetry_period_ms))?;
    w.bytes(b",\"ceiling_telemetry_period_ms\":")?;
    w.u32(u32::from(cfg.ceiling_telemetry_period_ms))?;
    w.bytes(b",\"encoded_bytes\":")?;
    write_window_stats_json(&mut w, &s.encoded_bytes)?;
    w.bytes(b",\"tx_queue_permille\":")?;
    write_window_stats_json(&mut w, &s.tx_queue_permille)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn clamp_u8(v: u8, lo: u8, hi: u8) -> u8 {
    if v < lo {
        lo
    } else if v > hi {
        hi
    } else {
        v
    }
}

#[inline]
const fn clamp_u16(v: u16, lo: u16, hi: u16) -> u16 {
    if v < lo {
        lo
    } else if v > hi {
        hi
    } else {
        v
    }
}
