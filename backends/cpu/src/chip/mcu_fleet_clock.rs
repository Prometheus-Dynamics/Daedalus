//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` fixed-point fleet clock
//! offset & PPM crystal drift discipliner ([`McuFleetClockDiscipline`]).
//!
//! Synchronizes a local MCU microsecond clock against a fleet master clock from 4-timestamp
//! exchanges `(t1_local_tx_us, t2_peer_rx_us, t3_peer_tx_us, t4_local_rx_us)` or direct
//! `(local_us, fleet_us, rtt_us)` samples, rejects asymmetric RTT spikes, applies hard steps on
//! coarse initial offsets and damped slews once locked, tracks bounded Q8.8 crystal drift
//! (`drift_ppm_q8`), predicts holdover drift when sync beacons pause, and exports rolling
//! `AVG / P50 / P90 / P99 / MAX` residual error & RTT snapshots (strictly omitting `min`).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::throughput::rate_per_sec_from_us;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`16` sync samples).
pub const DEFAULT_CLOCK_WINDOW: usize = 16;
/// Default hard RTT rejection ceiling (`50,000 us` = 50 ms).
pub const DEFAULT_MAX_RTT_US: u32 = 50_000;
/// Default adaptive RTT spike margin above median (`2,000 us` = 2 ms).
pub const DEFAULT_RTT_SPIKE_MARGIN_US: u32 = 2_000;
/// Default adaptive RTT spike multiplier in hundredths (`250` = `2.50x` median RTT).
pub const DEFAULT_RTT_SPIKE_RATIO_X100: u16 = 250;
/// Default coarse step threshold (`5,000 us` = 5 ms; larger residuals hard-step, smaller slew).
pub const DEFAULT_STEP_THRESHOLD_US: u32 = 5_000;
/// Default maximum slew adjustment per sync sample (`500 us`).
pub const DEFAULT_MAX_SLEW_STEP_US: u32 = 500;
/// Default residual error threshold (`500 us`) required to count toward `Locked`.
pub const DEFAULT_LOCK_RESIDUAL_US: u32 = 500;
/// Default consecutive low-residual samples required to transition into [`ClockLockState::Locked`].
pub const DEFAULT_LOCK_SAMPLES_REQUIRED: u16 = 4;
/// Default Q8.8 crystal frequency drift bound (`25,600` = `±100.0 ppm`).
pub const DEFAULT_MAX_DRIFT_PPM_Q8: i32 = 25_600;
/// Default elapsed local interval floor before updating crystal drift (`100,000 us` = 100 ms).
pub const DEFAULT_DRIFT_INTERVAL_FLOOR_US: u32 = 100_000;
/// Default beacon silence timeout before entering [`ClockLockState::Holdover`] (`5,000,000 us`).
pub const DEFAULT_HOLDOVER_TIMEOUT_US: u32 = 5_000_000;
/// Default beacon silence expiration before dropping from `Holdover` to `Unlocked` (`60,000,000 us`).
pub const DEFAULT_HOLDOVER_EXPIRE_US: u32 = 60_000_000;

/// Synchronization state of [`McuFleetClockDiscipline`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ClockLockState {
    /// No valid sync anchor yet (or holdover expired).
    #[default]
    Unlocked = 0,
    /// Valid anchor established; slewing residuals toward `lock_residual_us`.
    Acquiring = 1,
    /// Clock offset and PPM drift are tightly converged within `lock_residual_us`.
    Locked = 2,
    /// Sync beacons paused beyond `holdover_timeout_us`; coasting on crystal `drift_ppm_q8`.
    Holdover = 3,
}

impl ClockLockState {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unlocked => "unlocked",
            Self::Acquiring => "acquiring",
            Self::Locked => "locked",
            Self::Holdover => "holdover",
        }
    }
}

/// Pure-integer configuration for [`McuFleetClockDiscipline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetClockConfig {
    /// Hard ceiling on acceptable round-trip time in microseconds.
    pub max_rtt_us: u32,
    /// Minimum adaptive spike headroom above window median RTT in microseconds.
    pub rtt_spike_margin_us: u32,
    /// Adaptive spike ratio relative to window median RTT in hundredths (`250` = `2.50x`).
    pub rtt_spike_ratio_x100: u16,
    /// Residual magnitude above which offset hard-steps instead of slewing (`us`).
    pub step_threshold_us: u32,
    /// Maximum slew adjustment applied per sync sample (`us`).
    pub max_slew_step_us: u32,
    /// Residual ceiling (`us`) required for consecutive samples to achieve `Locked`.
    pub lock_residual_us: u32,
    /// Consecutive low-residual samples required to enter [`ClockLockState::Locked`].
    pub lock_samples_required: u16,
    /// Symmetric bound on learned Q8.8 crystal frequency skew (`256 = 1.0 ppm`).
    pub max_drift_ppm_q8: i32,
    /// Minimum local elapsed interval (`us`) required between samples for PPM drift updates.
    pub drift_interval_floor_us: u32,
    /// Silence duration (`us`) before `Locked` transitions to [`ClockLockState::Holdover`].
    pub holdover_timeout_us: u32,
    /// Silence duration (`us`) before `Holdover` expires to `Unlocked` (`0` disables expiry).
    pub holdover_expire_us: u32,
}

impl Default for FleetClockConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FleetClockConfig {
    /// Creates a standard multi-MCU fleet clock discipline configuration (`const fn`).
    pub const fn new() -> Self {
        Self {
            max_rtt_us: DEFAULT_MAX_RTT_US,
            rtt_spike_margin_us: DEFAULT_RTT_SPIKE_MARGIN_US,
            rtt_spike_ratio_x100: DEFAULT_RTT_SPIKE_RATIO_X100,
            step_threshold_us: DEFAULT_STEP_THRESHOLD_US,
            max_slew_step_us: DEFAULT_MAX_SLEW_STEP_US,
            lock_residual_us: DEFAULT_LOCK_RESIDUAL_US,
            lock_samples_required: DEFAULT_LOCK_SAMPLES_REQUIRED,
            max_drift_ppm_q8: DEFAULT_MAX_DRIFT_PPM_Q8,
            drift_interval_floor_us: DEFAULT_DRIFT_INTERVAL_FLOOR_US,
            holdover_timeout_us: DEFAULT_HOLDOVER_TIMEOUT_US,
            holdover_expire_us: DEFAULT_HOLDOVER_EXPIRE_US,
        }
    }
}

/// Complete telemetry snapshot of [`McuFleetClockDiscipline`] (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockSnapshot {
    pub state: ClockLockState,
    pub offset_us: i64,
    pub drift_ppm_q8: i32,
    pub accepted_samples: u32,
    pub rejected_rtt_spikes: u32,
    pub step_count: u32,
    pub slew_count: u32,
    pub holdover_entries: u32,
    pub lock_streak: u16,
    pub residual_us: StageWindowStats,
    pub rtt_us: StageWindowStats,
}

/// Zero-alloc `#![no_std]` fixed-point fleet clock offset & PPM drift discipliner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFleetClockDiscipline<const W: usize = DEFAULT_CLOCK_WINDOW> {
    cfg: FleetClockConfig,
    state: ClockLockState,
    offset_us: i64,
    anchor_local_us: i64,
    last_sync_local_us: i64,
    prev_meas_local_us: i64,
    prev_meas_offset_us: i64,
    has_prev_meas: bool,
    drift_ppm_q8: i32,
    accepted_samples: u32,
    rejected_rtt_spikes: u32,
    step_count: u32,
    slew_count: u32,
    holdover_entries: u32,
    lock_streak: u16,
    residual_window: StageWindow<W>,
    rtt_window: StageWindow<W>,
}

impl Default for McuFleetClockDiscipline<DEFAULT_CLOCK_WINDOW> {
    fn default() -> Self {
        Self::new(FleetClockConfig::new())
    }
}

impl<const W: usize> McuFleetClockDiscipline<W> {
    /// Creates an unlocked fleet clock discipliner (`const fn` for `static` or stack placement).
    pub const fn new(cfg: FleetClockConfig) -> Self {
        Self {
            cfg,
            state: ClockLockState::Unlocked,
            offset_us: 0,
            anchor_local_us: 0,
            last_sync_local_us: 0,
            prev_meas_local_us: 0,
            prev_meas_offset_us: 0,
            has_prev_meas: false,
            drift_ppm_q8: 0,
            accepted_samples: 0,
            rejected_rtt_spikes: 0,
            step_count: 0,
            slew_count: 0,
            holdover_entries: 0,
            lock_streak: 0,
            residual_window: StageWindow::new(),
            rtt_window: StageWindow::new(),
        }
    }

    /// Resets clock lock, offset, learned PPM drift, and rolling windows while keeping config.
    pub fn reset(&mut self) {
        self.state = ClockLockState::Unlocked;
        self.offset_us = 0;
        self.anchor_local_us = 0;
        self.last_sync_local_us = 0;
        self.prev_meas_local_us = 0;
        self.prev_meas_offset_us = 0;
        self.has_prev_meas = false;
        self.drift_ppm_q8 = 0;
        self.accepted_samples = 0;
        self.rejected_rtt_spikes = 0;
        self.step_count = 0;
        self.slew_count = 0;
        self.holdover_entries = 0;
        self.lock_streak = 0;
        self.residual_window.reset();
        self.rtt_window.reset();
    }

    #[inline]
    pub const fn config(&self) -> FleetClockConfig {
        self.cfg
    }

    /// Ingests a standard 4-timestamp sync exchange
    /// `(t1_local_tx_us, t2_peer_rx_us, t3_peer_tx_us, t4_local_rx_us)`.
    ///
    /// Computes `rtt_us = (t4 - t1) - (t3 - t2)` and `offset_us = ((t2 - t1) + (t3 - t4)) >> 1`
    /// with zero division and feeds [`Self::record_sync_sample`].
    pub fn record_four_way(
        &mut self,
        t1_local_tx_us: i64,
        t2_peer_rx_us: i64,
        t3_peer_tx_us: i64,
        t4_local_rx_us: i64,
    ) -> ClockLockState {
        let local_span = t4_local_rx_us.saturating_sub(t1_local_tx_us);
        let peer_proc = t3_peer_tx_us.saturating_sub(t2_peer_rx_us);
        if local_span < 0 || peer_proc < 0 || peer_proc > local_span {
            self.rejected_rtt_spikes = self.rejected_rtt_spikes.saturating_add(1);
            return self.state;
        }
        let rtt_i64 = local_span - peer_proc;
        let rtt_us = u32::try_from(rtt_i64).unwrap_or(u32::MAX);
        let offset_us = t2_peer_rx_us
            .saturating_sub(t1_local_tx_us)
            .saturating_add(t3_peer_tx_us.saturating_sub(t4_local_rx_us))
            >> 1;
        let fleet_at_t4 = t4_local_rx_us.saturating_add(offset_us);
        self.record_sync_sample(t4_local_rx_us, fleet_at_t4, rtt_us)
    }

    /// Ingests a direct `(local_us, fleet_us, rtt_us)` sync sample, rejecting RTT outliers and
    /// updating offset, crystal `drift_ppm_q8`, and [`ClockLockState`].
    ///
    /// Pure integer arithmetic (zero float, zero `div64`, zero allocation).
    pub fn record_sync_sample(
        &mut self,
        local_us: i64,
        fleet_us: i64,
        rtt_us: u32,
    ) -> ClockLockState {
        if rtt_us > self.cfg.max_rtt_us {
            self.rejected_rtt_spikes = self.rejected_rtt_spikes.saturating_add(1);
            return self.state;
        }

        let rtt_st = self.rtt_window.summary();
        if rtt_st.window_count >= 3 {
            let ratio_cap = scale_x100_u32(rtt_st.p50_us, self.cfg.rtt_spike_ratio_x100);
            let margin_cap = rtt_st.p50_us.saturating_add(self.cfg.rtt_spike_margin_us);
            let spike_limit = if ratio_cap >= margin_cap {
                ratio_cap
            } else {
                margin_cap
            };
            if rtt_us > spike_limit {
                self.rejected_rtt_spikes = self.rejected_rtt_spikes.saturating_add(1);
                return self.state;
            }
        }

        self.rtt_window.record(rtt_us);
        let meas_offset_us = fleet_us.saturating_sub(local_us);

        if self.accepted_samples == 0 || self.state == ClockLockState::Unlocked {
            self.accepted_samples = self.accepted_samples.saturating_add(1);
            self.offset_us = meas_offset_us;
            self.anchor_local_us = local_us;
            self.last_sync_local_us = local_us;
            self.prev_meas_local_us = local_us;
            self.prev_meas_offset_us = meas_offset_us;
            self.has_prev_meas = true;
            self.step_count = self.step_count.saturating_add(1);
            self.lock_streak = 1;
            self.state = if self.cfg.lock_samples_required <= 1 {
                ClockLockState::Locked
            } else {
                ClockLockState::Acquiring
            };
            return self.state;
        }

        self.accepted_samples = self.accepted_samples.saturating_add(1);
        let dt_anchor = local_us.saturating_sub(self.anchor_local_us);
        let predicted_offset = self
            .offset_us
            .saturating_add(drift_adjust_us(dt_anchor, self.drift_ppm_q8));
        let residual_us = meas_offset_us.saturating_sub(predicted_offset);
        let abs_residual_u32 = u32::try_from(residual_us.unsigned_abs()).unwrap_or(u32::MAX);
        self.residual_window.record(abs_residual_u32);

        if abs_residual_u32 > self.cfg.step_threshold_us {
            // Coarse step on large discontinuity; reset drift baseline cleanly.
            self.offset_us = meas_offset_us;
            self.anchor_local_us = local_us;
            self.last_sync_local_us = local_us;
            self.prev_meas_local_us = local_us;
            self.prev_meas_offset_us = meas_offset_us;
            self.has_prev_meas = true;
            self.step_count = self.step_count.saturating_add(1);
            self.lock_streak = 1;
            self.state = ClockLockState::Acquiring;
            return self.state;
        }

        // Learn crystal PPM skew from elapsed interval between consecutive accepted measurements.
        if self.has_prev_meas {
            let dt_meas = local_us.saturating_sub(self.prev_meas_local_us);
            if dt_meas >= i64::from(self.cfg.drift_interval_floor_us.max(1)) {
                let d_off = meas_offset_us.saturating_sub(self.prev_meas_offset_us);
                let bound = self.cfg.max_drift_ppm_q8.abs();
                let est_ppm_q8 = estimate_drift_ppm_q8(d_off, dt_meas, bound);
                let blended = if self.slew_count == 0 {
                    est_ppm_q8
                } else {
                    self.drift_ppm_q8
                        .saturating_add((est_ppm_q8.saturating_sub(self.drift_ppm_q8)) >> 2)
                };
                self.drift_ppm_q8 = clamp_i32(blended, -bound, bound);
                self.prev_meas_local_us = local_us;
                self.prev_meas_offset_us = meas_offset_us;
            }
        } else {
            self.prev_meas_local_us = local_us;
            self.prev_meas_offset_us = meas_offset_us;
            self.has_prev_meas = true;
        }

        // Smooth damped slew toward measured offset.
        let max_slew = i64::from(self.cfg.max_slew_step_us.max(1));
        let half_res = if residual_us > 0 {
            ((residual_us + 1) >> 1).min(max_slew)
        } else if residual_us < 0 {
            -(((residual_us.unsigned_abs() + 1) >> 1) as i64).min(max_slew)
        } else {
            0
        };
        self.offset_us = predicted_offset.saturating_add(half_res);
        self.anchor_local_us = local_us;
        self.last_sync_local_us = local_us;
        self.slew_count = self.slew_count.saturating_add(1);

        if abs_residual_u32 <= self.cfg.lock_residual_us {
            self.lock_streak = self.lock_streak.saturating_add(1);
            if self.lock_streak >= self.cfg.lock_samples_required.max(1) {
                self.state = ClockLockState::Locked;
            } else {
                self.state = ClockLockState::Acquiring;
            }
        } else {
            self.lock_streak = 0;
            self.state = ClockLockState::Acquiring;
        }

        self.state
    }

    /// Evaluates beacon silence at `now_local_us`, transitioning `Locked -> Holdover` after
    /// `holdover_timeout_us` and optionally `Holdover -> Unlocked` after `holdover_expire_us`.
    pub fn update_holdover(&mut self, now_local_us: i64) -> ClockLockState {
        if self.accepted_samples == 0 || self.state == ClockLockState::Unlocked {
            return self.state;
        }
        let silent_us = now_local_us.saturating_sub(self.last_sync_local_us);
        if self.state == ClockLockState::Locked
            && silent_us > i64::from(self.cfg.holdover_timeout_us)
        {
            self.state = ClockLockState::Holdover;
            self.holdover_entries = self.holdover_entries.saturating_add(1);
        }
        if self.state == ClockLockState::Holdover
            && self.cfg.holdover_expire_us > 0
            && silent_us > i64::from(self.cfg.holdover_expire_us)
        {
            self.state = ClockLockState::Unlocked;
            self.lock_streak = 0;
        }
        self.state
    }

    /// Converts a local MCU timestamp (`local_us`) into the synchronized fleet timeline using the
    /// disciplined offset and crystal PPM drift model (`None` when [`ClockLockState::Unlocked`]).
    #[inline]
    pub const fn local_to_fleet_us(&self, local_us: i64) -> Option<i64> {
        if matches!(self.state, ClockLockState::Unlocked) || self.accepted_samples == 0 {
            return None;
        }
        let dt_us = local_us.saturating_sub(self.anchor_local_us);
        let eff_offset = self
            .offset_us
            .saturating_add(drift_adjust_us(dt_us, self.drift_ppm_q8));
        Some(local_us.saturating_add(eff_offset))
    }

    /// Converts a synchronized fleet timestamp (`fleet_us`) back into the local MCU timeline
    /// (`None` when [`ClockLockState::Unlocked`]).
    #[inline]
    pub const fn fleet_to_local_us(&self, fleet_us: i64) -> Option<i64> {
        if matches!(self.state, ClockLockState::Unlocked) || self.accepted_samples == 0 {
            return None;
        }
        let local0 = fleet_us.saturating_sub(self.offset_us);
        let dt0 = local0.saturating_sub(self.anchor_local_us);
        let eff_offset = self
            .offset_us
            .saturating_add(drift_adjust_us(dt0, self.drift_ppm_q8));
        Some(fleet_us.saturating_sub(eff_offset))
    }

    #[inline]
    pub const fn state(&self) -> ClockLockState {
        self.state
    }

    #[inline]
    pub const fn offset_us(&self) -> i64 {
        self.offset_us
    }

    #[inline]
    pub const fn drift_ppm_q8(&self) -> i32 {
        self.drift_ppm_q8
    }

    #[inline]
    pub const fn accepted_samples(&self) -> u32 {
        self.accepted_samples
    }

    #[inline]
    pub const fn rejected_rtt_spikes(&self) -> u32 {
        self.rejected_rtt_spikes
    }

    #[inline]
    pub const fn step_count(&self) -> u32 {
        self.step_count
    }

    #[inline]
    pub const fn slew_count(&self) -> u32 {
        self.slew_count
    }

    #[inline]
    pub const fn holdover_entries(&self) -> u32 {
        self.holdover_entries
    }

    #[inline]
    pub const fn lock_streak(&self) -> u16 {
        self.lock_streak
    }

    /// Returns a full snapshot of lock state, offset, drift, and rolling `AVG / P50 / P90 / P99 /
    /// MAX` residual & RTT statistics (strictly omitting `min`).
    pub fn snapshot(&self) -> ClockSnapshot {
        ClockSnapshot {
            state: self.state,
            offset_us: self.offset_us,
            drift_ppm_q8: self.drift_ppm_q8,
            accepted_samples: self.accepted_samples,
            rejected_rtt_spikes: self.rejected_rtt_spikes,
            step_count: self.step_count,
            slew_count: self.slew_count,
            holdover_entries: self.holdover_entries,
            lock_streak: self.lock_streak,
            residual_us: self.residual_window.summary(),
            rtt_us: self.rtt_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON export (strictly omitting any `min` keys).
    pub fn write_clock_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_clock_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-`div64`, zero-alloc JSON serializer for [`McuFleetClockDiscipline`]
/// (strictly omitting any `min` keys).
pub fn write_clock_json<const W: usize>(
    clock: &McuFleetClockDiscipline<W>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = clock.snapshot();
    let cfg = clock.config();

    w.bytes(b"{\"state\":\"")?;
    w.bytes(s.state.as_str().as_bytes())?;
    w.bytes(b"\",\"offset_us\":")?;
    write_i64_no_div64(&mut w, s.offset_us)?;
    w.bytes(b",\"drift_ppm_q8\":")?;
    write_i32_dec(&mut w, s.drift_ppm_q8)?;
    w.bytes(b",\"accepted_samples\":")?;
    w.u32(s.accepted_samples)?;
    w.bytes(b",\"rejected_rtt_spikes\":")?;
    w.u32(s.rejected_rtt_spikes)?;
    w.bytes(b",\"step_count\":")?;
    w.u32(s.step_count)?;
    w.bytes(b",\"slew_count\":")?;
    w.u32(s.slew_count)?;
    w.bytes(b",\"holdover_entries\":")?;
    w.u32(s.holdover_entries)?;
    w.bytes(b",\"lock_streak\":")?;
    w.u32(u32::from(s.lock_streak))?;
    w.bytes(b",\"lock_samples_required\":")?;
    w.u32(u32::from(cfg.lock_samples_required))?;
    w.bytes(b",\"max_rtt_us\":")?;
    w.u32(cfg.max_rtt_us)?;
    w.bytes(b",\"step_threshold_us\":")?;
    w.u32(cfg.step_threshold_us)?;
    w.bytes(b",\"lock_residual_us\":")?;
    w.u32(cfg.lock_residual_us)?;
    w.bytes(b",\"max_drift_ppm_q8\":")?;
    write_i32_dec(&mut w, cfg.max_drift_ppm_q8)?;
    w.bytes(b",\"holdover_timeout_us\":")?;
    w.u32(cfg.holdover_timeout_us)?;
    w.bytes(b",\"residual_us\":")?;
    write_window_stats_json(&mut w, &s.residual_us)?;
    w.bytes(b",\"rtt_us\":")?;
    write_window_stats_json(&mut w, &s.rtt_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}

/// Division-free crystal drift adjustment `(dt_us * drift_ppm_q8) / (1_000_000 * 256)`.
///
/// Uses `256_000_000 = 2^14 * 15_625` and reciprocal `2^28 / 15_625 ≈ 17_180` (error `< 0.0008%`)
/// with zero 64-bit division instructions.
#[inline]
const fn drift_adjust_us(dt_us: i64, drift_ppm_q8: i32) -> i64 {
    if dt_us == 0 || drift_ppm_q8 == 0 {
        return 0;
    }
    let neg = (dt_us < 0) ^ (drift_ppm_q8 < 0);
    let abs_dt = dt_us.unsigned_abs();
    let abs_ppm = drift_ppm_q8.unsigned_abs() as u64;
    let prod = abs_dt.saturating_mul(abs_ppm);
    let p1 = prod >> 14;
    let mag = (p1.saturating_mul(17_180).saturating_add(1u64 << 27)) >> 28;
    let signed = if mag > i64::MAX as u64 {
        i64::MAX
    } else {
        mag as i64
    };
    if neg { -signed } else { signed }
}

/// Pure-32-bit zero-`div64` Q8.8 PPM drift estimator `(d_offset_us * 256_000_000) / dt_us`.
#[inline]
const fn estimate_drift_ppm_q8(d_offset_us: i64, dt_us: i64, bound: i32) -> i32 {
    if d_offset_us == 0 || dt_us <= 0 || bound <= 0 {
        return 0;
    }
    let neg = d_offset_us < 0;
    let mut num = d_offset_us.unsigned_abs();
    let mut den = dt_us.unsigned_abs();
    while den > u32::MAX as u64 || num > (u32::MAX / 256) as u64 {
        num >>= 1;
        den >>= 1;
    }
    if den == 0 {
        return if neg { -bound } else { bound };
    }
    let mag_u32 = rate_per_sec_from_us((num as u32) * 256, den as u32);
    let bound_u32 = bound as u32;
    let clamped = if mag_u32 > bound_u32 {
        bound_u32 as i32
    } else {
        mag_u32 as i32
    };
    if neg { -clamped } else { clamped }
}

#[inline]
const fn scale_x100_u32(val: u32, ratio_x100: u16) -> u32 {
    let r = ratio_x100 as u32;
    if val <= (u32::MAX / 1000) && r <= 1000 {
        (val * r) / 100
    } else {
        (val / 100).saturating_mul(r)
    }
}

#[inline]
const fn clamp_i32(v: i32, lo: i32, hi: i32) -> i32 {
    if v < lo {
        lo
    } else if v > hi {
        hi
    } else {
        v
    }
}

#[inline]
fn write_i32_dec(w: &mut ByteWriter<'_>, v: i32) -> Result<(), WebFrameError> {
    if v < 0 {
        w.byte(b'-')?;
    }
    w.u32(v.unsigned_abs())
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

fn write_i64_no_div64(w: &mut ByteWriter<'_>, v: i64) -> Result<(), WebFrameError> {
    if v < 0 {
        w.byte(b'-')?;
    }
    let mag = v.unsigned_abs();
    if mag < 1_000_000_000 {
        return w.u32(mag as u32);
    }
    let (q1, lo) = divmod_u64_by_1e9(mag);
    if q1 < 1_000_000_000 {
        w.u32(q1 as u32)?;
        return write_u32_9digits(w, lo);
    }
    let (hi, mid) = divmod_u64_by_1e9(q1);
    w.u32(hi as u32)?;
    write_u32_9digits(w, mid)?;
    write_u32_9digits(w, lo)
}
