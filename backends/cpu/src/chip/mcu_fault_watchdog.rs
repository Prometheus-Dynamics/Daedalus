//! Zero-alloc, zero-`unsafe`, `#![no_std]` camera/pipeline fault watchdog and opt-in safe-profile
//! fallback for [`super::McuBankRunner`] and [`super::McuPipelineBank`].
//!
//! Catches stalled captures, ISP hardware errors, flat/blank frames (`min_luma == max_luma` or
//! zero luma variance), DMA underruns, and sensor errors on every frame boundary and fails loud
//! through three deterministic zero-`core::fmt` outputs:
//! - Compact `48`-byte LE binary [`McuFaultEvent`] with wire tag `0x1C` and Castagnoli CRC-32C.
//! - Single-line `FAULT:` ASCII serial record ([`McuFaultEvent::format_fault_line`]).
//! - Zero-`core::fmt` JSON health/fault snippet ([`McuFaultWatchdog::write_health_json_no_std`]).
//!
//! By default (`safe_fallback_pipeline_id: None`), the watchdog never disables or switches a
//! pipeline automatically. Callers may opt into automatic safe-profile fallback via
//! [`McuFaultWatchdogConfig::with_safe_fallback`], with hysteresis auto-recovery after
//! `recovery_healthy_frames` consecutive healthy frames and exponential retry backoff capped at
//! `8_000_000` us (8 s).

use super::mcu_fault_event::{
    FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN, FAULT_BIT_ISP_ERROR,
    FAULT_BIT_SENSOR_ERROR, McuCameraFault, McuFaultCounts, McuFaultEvent, McuFrameHealthSample,
    McuWatchdogState, PIPELINE_ID_NONE,
};
use super::mcu_pipeline::{McuStageKind, StageExecError};
use super::mcu_pipeline_bank::{
    BankFrameOutcome, McuBankRunner, McuPipelineBank, McuStageBus, PIPELINE_SLOT_NONE,
};
use super::metrics::StageClock;
use super::str_buf::StrBuf;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default capture stage timeout threshold (`200_000` us = 200 ms).
pub const DEFAULT_CAPTURE_TIMEOUT_US: u32 = 200_000;
/// Default consecutive faulty frames before tripping / triggering opt-in fallback.
pub const DEFAULT_CONSECUTIVE_FAULT_LIMIT: u16 = 3;
/// Default consecutive healthy frames required for hysteresis auto-recovery.
pub const DEFAULT_RECOVERY_HEALTHY_FRAMES: u16 = 5;
/// Default initial retry backoff (`250_000` us = 250 ms).
pub const DEFAULT_INITIAL_BACKOFF_US: u32 = 250_000;
/// Hard ceiling for retry backoff (`8_000_000` us = 8 s).
pub const MAX_WATCHDOG_BACKOFF_US: u32 = 8_000_000;

/// Declarative thresholds and opt-in fallback policy for [`McuFaultWatchdog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFaultWatchdogConfig {
    /// Capture stage elapsed threshold in microseconds (`0` disables timeout detection).
    pub capture_timeout_us: u32,
    /// Maximum integer luma variance still classified as blank (`0` means exact zero variance).
    pub blank_variance_threshold: u16,
    /// Enables flat/blank frame checking (`min_luma == max_luma || luma_variance <= threshold`).
    pub check_blank_frame: bool,
    /// Consecutive faulty frames required before tripping / triggering fallback (clamped `>= 1`).
    pub consecutive_fault_limit: u16,
    /// Consecutive healthy frames required for hysteresis auto-recovery (clamped `>= 1`).
    pub recovery_healthy_frames: u16,
    /// Optional opt-in safe profile pipeline ID in [`McuPipelineBank`] (`None` by default).
    pub safe_fallback_pipeline_id: Option<u16>,
    /// Initial retry backoff in microseconds (doubled per consecutive fault).
    pub initial_backoff_us: u32,
    /// Maximum retry backoff in microseconds (hard-capped at [`MAX_WATCHDOG_BACKOFF_US`]).
    pub max_backoff_us: u32,
}

impl McuFaultWatchdogConfig {
    /// Default declarative thresholds with automatic fallback disabled (opt-in only).
    pub const DEFAULT: Self = Self {
        capture_timeout_us: DEFAULT_CAPTURE_TIMEOUT_US,
        blank_variance_threshold: 0,
        check_blank_frame: true,
        consecutive_fault_limit: DEFAULT_CONSECUTIVE_FAULT_LIMIT,
        recovery_healthy_frames: DEFAULT_RECOVERY_HEALTHY_FRAMES,
        safe_fallback_pipeline_id: None,
        initial_backoff_us: DEFAULT_INITIAL_BACKOFF_US,
        max_backoff_us: MAX_WATCHDOG_BACKOFF_US,
    };

    /// Opts into automatic safe-profile fallback to `pipeline_id` on trip.
    #[inline]
    pub const fn with_safe_fallback(mut self, pipeline_id: u16) -> Self {
        self.safe_fallback_pipeline_id = Some(pipeline_id);
        self
    }

    /// Returns a copy with all bounds clamped (`>= 1` streaks, backoff capped at `8 s`).
    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.consecutive_fault_limit == 0 {
            self.consecutive_fault_limit = 1;
        }
        if self.recovery_healthy_frames == 0 {
            self.recovery_healthy_frames = 1;
        }
        if self.max_backoff_us > MAX_WATCHDOG_BACKOFF_US {
            self.max_backoff_us = MAX_WATCHDOG_BACKOFF_US;
        }
        if self.initial_backoff_us > self.max_backoff_us {
            self.initial_backoff_us = self.max_backoff_us;
        }
        self
    }
}

impl Default for McuFaultWatchdogConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Action taken by [`McuFaultWatchdog`] on the current frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum McuWatchdogAction {
    /// Routine healthy frame or idle frame; no state transition.
    None,
    /// Fault recorded below `consecutive_fault_limit` (or while already tripped/in fallback).
    FaultObserved { primary: McuCameraFault, mask: u8 },
    /// Reached `consecutive_fault_limit` with no safe fallback slot switched.
    Tripped { primary: McuCameraFault, mask: u8 },
    /// Reached `consecutive_fault_limit` and switched [`McuPipelineBank`] to the safe fallback.
    SwitchedToSafeFallback {
        from_pipeline_id: u16,
        to_pipeline_id: u16,
        primary: McuCameraFault,
        mask: u8,
    },
    /// Cleared `Degraded` or `Tripped` state back to `Healthy` after hysteresis.
    RecoveredToHealthy,
    /// Restored the original primary pipeline in [`McuPipelineBank`] after hysteresis.
    RecoveredToPrimary {
        from_pipeline_id: u16,
        to_pipeline_id: u16,
    },
}

/// Result returned from each [`McuFaultWatchdog`] frame observation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuWatchdogOutcome {
    pub fault_mask: u8,
    pub primary_fault: McuCameraFault,
    pub state: McuWatchdogState,
    pub action: McuWatchdogAction,
    pub event: Option<McuFaultEvent>,
}

/// Zero-alloc `#![no_std]` camera/pipeline fault watchdog with hysteresis recovery and opt-in
/// safe-profile fallback on [`McuPipelineBank`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFaultWatchdog {
    config: McuFaultWatchdogConfig,
    state: McuWatchdogState,
    saved_pipeline_id: Option<u16>,
    active_pipeline_id: Option<u16>,
    consecutive_faults: u16,
    consecutive_healthy: u16,
    total_faults: u32,
    fallback_triggers: u32,
    recoveries: u32,
    backoff_us: u32,
    counts: McuFaultCounts,
    last_fault_mask: u8,
    last_sample: McuFrameHealthSample,
    last_event: Option<McuFaultEvent>,
}

impl McuFaultWatchdog {
    /// Creates a new watchdog in the [`McuWatchdogState::Healthy`] state.
    pub const fn new(config: McuFaultWatchdogConfig) -> Self {
        Self {
            config: config.normalized(),
            state: McuWatchdogState::Healthy,
            saved_pipeline_id: None,
            active_pipeline_id: None,
            consecutive_faults: 0,
            consecutive_healthy: 0,
            total_faults: 0,
            fallback_triggers: 0,
            recoveries: 0,
            backoff_us: 0,
            counts: McuFaultCounts::ZERO,
            last_fault_mask: 0,
            last_sample: McuFrameHealthSample {
                active_slot: PIPELINE_SLOT_NONE,
                pipeline_id: PIPELINE_ID_NONE,
                frame_seq: 0,
                capture_elapsed_us: 0,
                isp_error_mask: 0,
                min_luma: 0,
                max_luma: 0,
                luma_variance: 0,
                dma_underrun_count: 0,
                sensor_error_code: 0,
                frame_present: false,
                stage_exec_err: false,
            },
            last_event: None,
        }
    }

    #[inline]
    pub const fn config(&self) -> McuFaultWatchdogConfig {
        self.config
    }

    /// Updates declarative thresholds without dropping accumulated fault counters.
    #[inline]
    pub fn set_config(&mut self, config: McuFaultWatchdogConfig) {
        self.config = config.normalized();
        if self.backoff_us > self.config.max_backoff_us {
            self.backoff_us = self.config.max_backoff_us;
        }
    }

    #[inline]
    pub const fn state(&self) -> McuWatchdogState {
        self.state
    }

    #[inline]
    pub const fn is_healthy(&self) -> bool {
        matches!(self.state, McuWatchdogState::Healthy)
    }

    #[inline]
    pub const fn is_fallback_active(&self) -> bool {
        matches!(self.state, McuWatchdogState::FallbackActive)
    }

    #[inline]
    pub const fn saved_pipeline_id(&self) -> Option<u16> {
        self.saved_pipeline_id
    }

    #[inline]
    pub const fn active_pipeline_id(&self) -> Option<u16> {
        self.active_pipeline_id
    }

    #[inline]
    pub const fn consecutive_faults(&self) -> u16 {
        self.consecutive_faults
    }

    #[inline]
    pub const fn consecutive_healthy(&self) -> u16 {
        self.consecutive_healthy
    }

    #[inline]
    pub const fn total_faults(&self) -> u32 {
        self.total_faults
    }

    #[inline]
    pub const fn fallback_triggers(&self) -> u32 {
        self.fallback_triggers
    }

    #[inline]
    pub const fn recoveries(&self) -> u32 {
        self.recoveries
    }

    #[inline]
    pub const fn backoff_us(&self) -> u32 {
        self.backoff_us
    }

    #[inline]
    pub const fn counts(&self) -> McuFaultCounts {
        self.counts
    }

    #[inline]
    pub const fn last_event(&self) -> Option<McuFaultEvent> {
        self.last_event
    }

    /// Evaluates `sample` against the configured declarative fault thresholds.
    pub const fn evaluate_mask(&self, sample: &McuFrameHealthSample) -> u8 {
        let mut mask = 0u8;
        if self.config.capture_timeout_us > 0
            && sample.capture_elapsed_us >= self.config.capture_timeout_us
        {
            mask |= FAULT_BIT_CSI_TIMEOUT;
        }
        if sample.isp_error_mask != 0 {
            mask |= FAULT_BIT_ISP_ERROR;
        }
        if self.config.check_blank_frame
            && sample.frame_present
            && (sample.min_luma == sample.max_luma
                || sample.luma_variance <= self.config.blank_variance_threshold)
        {
            mask |= FAULT_BIT_BLANK_FRAME;
        }
        if sample.dma_underrun_count > 0 {
            mask |= FAULT_BIT_DMA_UNDERRUN;
        }
        if sample.sensor_error_code != 0 {
            mask |= FAULT_BIT_SENSOR_ERROR;
        }
        mask
    }

    /// Evaluates one frame health sample, updates streak/backoff/hysteresis state, and performs
    /// opt-in safe-profile fallback or recovery on `bank` when thresholds are crossed.
    pub fn observe_sample<const N: usize, const STAGES: usize>(
        &mut self,
        bank: &McuPipelineBank<N, STAGES>,
        sample: &McuFrameHealthSample,
    ) -> McuWatchdogOutcome {
        self.last_sample = *sample;
        if sample.pipeline_id != PIPELINE_ID_NONE {
            self.active_pipeline_id = Some(sample.pipeline_id);
        }

        // If an operator manually switched away from the safe fallback slot, honor it and do not
        // overwrite their selection upon recovery.
        if self.state == McuWatchdogState::FallbackActive
            && let Some(safe_id) = self.config.safe_fallback_pipeline_id
            && sample.pipeline_id != PIPELINE_ID_NONE
            && sample.pipeline_id != safe_id
        {
            self.saved_pipeline_id = None;
        }

        let mask = self.evaluate_mask(sample);
        self.last_fault_mask = mask;
        let primary = McuCameraFault::from_mask(mask);

        if mask != 0 {
            self.consecutive_healthy = 0;
            self.consecutive_faults = self.consecutive_faults.saturating_add(1);
            self.total_faults = self.total_faults.saturating_add(1);
            self.counts.record_mask(mask);
            self.advance_backoff();

            let mut event_flags = if sample.stage_exec_err {
                McuFaultEvent::FLAG_STAGE_EXEC_ERR
            } else {
                0
            };

            let action = if self.state == McuWatchdogState::FallbackActive {
                event_flags |= McuFaultEvent::FLAG_FALLBACK_ACTIVE;
                McuWatchdogAction::FaultObserved { primary, mask }
            } else if self.consecutive_faults >= self.config.consecutive_fault_limit {
                if let Some(safe_id) = self.config.safe_fallback_pipeline_id
                    && safe_id != sample.pipeline_id
                    && bank.start_by_id(safe_id).is_ok()
                {
                    let from_id = sample.pipeline_id;
                    self.saved_pipeline_id = if from_id != PIPELINE_ID_NONE {
                        Some(from_id)
                    } else {
                        None
                    };
                    self.active_pipeline_id = Some(safe_id);
                    self.state = McuWatchdogState::FallbackActive;
                    self.fallback_triggers = self.fallback_triggers.saturating_add(1);
                    event_flags |= McuFaultEvent::FLAG_FALLBACK_ACTIVE
                        | McuFaultEvent::FLAG_FALLBACK_TRIGGERED;
                    McuWatchdogAction::SwitchedToSafeFallback {
                        from_pipeline_id: from_id,
                        to_pipeline_id: safe_id,
                        primary,
                        mask,
                    }
                } else {
                    let was_tripped = self.state == McuWatchdogState::Tripped;
                    self.state = McuWatchdogState::Tripped;
                    if was_tripped {
                        McuWatchdogAction::FaultObserved { primary, mask }
                    } else {
                        McuWatchdogAction::Tripped { primary, mask }
                    }
                }
            } else {
                self.state = McuWatchdogState::Degraded;
                McuWatchdogAction::FaultObserved { primary, mask }
            };

            let event = self.build_event(sample, primary, mask, event_flags);
            self.last_event = Some(event);
            return McuWatchdogOutcome {
                fault_mask: mask,
                primary_fault: primary,
                state: self.state,
                action,
                event: Some(event),
            };
        }

        // Healthy frame: clear active fault streak and apply hysteresis before recovering.
        self.consecutive_faults = 0;
        self.consecutive_healthy = self.consecutive_healthy.saturating_add(1);

        if self.state == McuWatchdogState::Healthy {
            return McuWatchdogOutcome {
                fault_mask: 0,
                primary_fault: McuCameraFault::None,
                state: self.state,
                action: McuWatchdogAction::None,
                event: None,
            };
        }

        if self.consecutive_healthy >= self.config.recovery_healthy_frames {
            let prev_state = self.state;
            self.state = McuWatchdogState::Healthy;
            self.backoff_us = 0;
            self.recoveries = self.recoveries.saturating_add(1);

            let action = if prev_state == McuWatchdogState::FallbackActive
                && let Some(orig_id) = self.saved_pipeline_id.take()
                && bank.start_by_id(orig_id).is_ok()
            {
                let from_id = sample.pipeline_id;
                self.active_pipeline_id = Some(orig_id);
                McuWatchdogAction::RecoveredToPrimary {
                    from_pipeline_id: from_id,
                    to_pipeline_id: orig_id,
                }
            } else {
                self.saved_pipeline_id = None;
                McuWatchdogAction::RecoveredToHealthy
            };

            let event = self.build_event(
                sample,
                McuCameraFault::None,
                0,
                McuFaultEvent::FLAG_RECOVERED,
            );
            self.last_event = Some(event);
            return McuWatchdogOutcome {
                fault_mask: 0,
                primary_fault: McuCameraFault::None,
                state: self.state,
                action,
                event: Some(event),
            };
        }

        McuWatchdogOutcome {
            fault_mask: 0,
            primary_fault: McuCameraFault::None,
            state: self.state,
            action: McuWatchdogAction::None,
            event: None,
        }
    }

    /// Inspects the outcome of [`McuBankRunner::run_frame`] together with `bus`. Idle frames
    /// leave watchdog streaks untouched.
    pub fn observe_bank_result<const N: usize, const STAGES: usize, E>(
        &mut self,
        bank: &McuPipelineBank<N, STAGES>,
        bus: &McuStageBus,
        result: &Result<BankFrameOutcome, StageExecError<E>>,
    ) -> McuWatchdogOutcome {
        match result {
            Ok(BankFrameOutcome::Idle { .. }) => McuWatchdogOutcome {
                fault_mask: 0,
                primary_fault: McuCameraFault::None,
                state: self.state,
                action: McuWatchdogAction::None,
                event: None,
            },
            Ok(BankFrameOutcome::Executed {
                slot_index,
                pipeline_id,
                ..
            }) => {
                let sample =
                    McuFrameHealthSample::from_stage_bus(*slot_index as u8, *pipeline_id, bus);
                self.observe_sample(bank, &sample)
            }
            Err(err) => {
                let slot_opt = bank.active_slot();
                let slot_u8 = slot_opt.map_or(PIPELINE_SLOT_NONE, |i| i as u8);
                let pipeline_id = slot_opt
                    .and_then(|i| bank.slot(i))
                    .map(|s| s.id)
                    .or(self.active_pipeline_id)
                    .unwrap_or(PIPELINE_ID_NONE);
                let sample = McuFrameHealthSample::from_stage_error(slot_u8, pipeline_id, bus, err);
                self.observe_sample(bank, &sample)
            }
        }
    }

    /// Runs one frame through `runner` and immediately evaluates it with this watchdog.
    pub fn run_watched_frame<
        const N: usize,
        const STAGES: usize,
        const WINDOW: usize,
        C: StageClock,
        E,
        F,
    >(
        &mut self,
        runner: &mut McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        clock: &C,
        bus: &mut McuStageBus,
        exec_stage: F,
    ) -> (
        Result<BankFrameOutcome, StageExecError<E>>,
        McuWatchdogOutcome,
    )
    where
        F: FnMut(
            usize,
            usize,
            McuStageKind,
            &super::mcu_pipeline::McuPipelineConfig,
            &mut McuStageBus,
        ) -> Result<(), E>,
    {
        let res = runner.run_frame(bank, clock, bus, exec_stage);
        let wd = self.observe_bank_result(bank, bus, &res);
        (res, wd)
    }

    /// Operator manual override: clears fault streak/backoff and restores the saved primary
    /// pipeline if fallback was active.
    pub fn force_recover<const N: usize, const STAGES: usize>(
        &mut self,
        bank: &McuPipelineBank<N, STAGES>,
    ) -> McuWatchdogAction {
        let prev = self.state;
        self.state = McuWatchdogState::Healthy;
        self.consecutive_faults = 0;
        self.consecutive_healthy = 0;
        self.backoff_us = 0;
        self.last_fault_mask = 0;
        if prev == McuWatchdogState::FallbackActive
            && let Some(orig_id) = self.saved_pipeline_id.take()
            && bank.start_by_id(orig_id).is_ok()
        {
            let from_id = self.active_pipeline_id.unwrap_or(PIPELINE_ID_NONE);
            self.active_pipeline_id = Some(orig_id);
            self.recoveries = self.recoveries.saturating_add(1);
            return McuWatchdogAction::RecoveredToPrimary {
                from_pipeline_id: from_id,
                to_pipeline_id: orig_id,
            };
        }
        self.saved_pipeline_id = None;
        if prev != McuWatchdogState::Healthy {
            self.recoveries = self.recoveries.saturating_add(1);
            McuWatchdogAction::RecoveredToHealthy
        } else {
            McuWatchdogAction::None
        }
    }

    /// Formats the most recent fault/recovery event as a `FAULT:` serial line without `core::fmt`.
    pub fn format_last_fault_line<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if let Some(ev) = self.last_event {
            ev.format_fault_line(out)
        } else {
            let clean = McuFaultEvent {
                primary_fault: McuCameraFault::None,
                fault_mask: 0,
                watchdog_state: self.state,
                active_slot: self.last_sample.active_slot,
                pipeline_id: self.active_pipeline_id.unwrap_or(PIPELINE_ID_NONE),
                frame_seq: self.last_sample.frame_seq,
                capture_elapsed_us: self.last_sample.capture_elapsed_us,
                isp_error_mask: self.last_sample.isp_error_mask,
                min_luma: self.last_sample.min_luma,
                max_luma: self.last_sample.max_luma,
                luma_variance: self.last_sample.luma_variance,
                dma_underrun_count: self.last_sample.dma_underrun_count,
                sensor_error_code: self.last_sample.sensor_error_code,
                consecutive_faults: self.consecutive_faults,
                consecutive_healthy: self.consecutive_healthy,
                total_faults: self.total_faults,
                backoff_us: self.backoff_us,
                fallback_pipeline_id: self
                    .config
                    .safe_fallback_pipeline_id
                    .unwrap_or(PIPELINE_ID_NONE),
                flags: 0,
            };
            clean.format_fault_line(out)
        }
    }

    /// Writes a zero-`core::fmt` JSON health/fault snippet into `out` matching canonical camera
    /// fault names (`csi_timeout`, `isp_error`, `blank_frame`, `dma_underrun`, `sensor_error`).
    pub fn write_health_json_no_std(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        let mut w = ByteWriter::new(out);
        let primary = McuCameraFault::from_mask(self.last_fault_mask);
        w.bytes(b"{\"healthy\":")?;
        w.bool_lit(self.is_healthy())?;
        w.bytes(b",\"state\":\"")?;
        w.bytes(self.state.as_str().as_bytes())?;
        w.bytes(b"\",\"fault\":")?;
        if primary == McuCameraFault::None {
            w.bytes(b"null")?;
        } else {
            w.byte(b'"')?;
            w.bytes(primary.as_str().as_bytes())?;
            w.byte(b'"')?;
        }
        w.bytes(b",\"faults\":[")?;
        write_fault_mask_array(&mut w, self.last_fault_mask)?;
        w.bytes(b"],\"fault_mask\":")?;
        w.u32(u32::from(self.last_fault_mask))?;
        w.bytes(b",\"active_pipeline_id\":")?;
        if let Some(active) = self.active_pipeline_id {
            w.u32(u32::from(active))?;
        } else {
            w.bytes(b"null")?;
        }
        w.bytes(b",\"saved_pipeline_id\":")?;
        if let Some(saved) = self.saved_pipeline_id {
            w.u32(u32::from(saved))?;
        } else {
            w.bytes(b"null")?;
        }
        w.bytes(b",\"consecutive_faults\":")?;
        w.u32(u32::from(self.consecutive_faults))?;
        w.bytes(b",\"consecutive_fault_limit\":")?;
        w.u32(u32::from(self.config.consecutive_fault_limit))?;
        w.bytes(b",\"consecutive_healthy\":")?;
        w.u32(u32::from(self.consecutive_healthy))?;
        w.bytes(b",\"recovery_healthy_frames\":")?;
        w.u32(u32::from(self.config.recovery_healthy_frames))?;
        w.bytes(b",\"total_faults\":")?;
        w.u32(self.total_faults)?;
        w.bytes(b",\"fallback_triggers\":")?;
        w.u32(self.fallback_triggers)?;
        w.bytes(b",\"recoveries\":")?;
        w.u32(self.recoveries)?;
        w.bytes(b",\"backoff_us\":")?;
        w.u32(self.backoff_us)?;
        w.bytes(b",\"counts\":{\"csi_timeout\":")?;
        w.u32(self.counts.csi_timeout)?;
        w.bytes(b",\"isp_error\":")?;
        w.u32(self.counts.isp_error)?;
        w.bytes(b",\"blank_frame\":")?;
        w.u32(self.counts.blank_frame)?;
        w.bytes(b",\"dma_underrun\":")?;
        w.u32(self.counts.dma_underrun)?;
        w.bytes(b",\"sensor_error\":")?;
        w.u32(self.counts.sensor_error)?;
        w.bytes(b"},\"last_frame_seq\":")?;
        w.u32(self.last_sample.frame_seq)?;
        w.bytes(b",\"last_capture_us\":")?;
        w.u32(self.last_sample.capture_elapsed_us)?;
        w.bytes(b",\"last_isp_error_mask\":")?;
        w.u32(self.last_sample.isp_error_mask)?;
        w.bytes(b",\"last_luma_min\":")?;
        w.u32(u32::from(self.last_sample.min_luma))?;
        w.bytes(b",\"last_luma_max\":")?;
        w.u32(u32::from(self.last_sample.max_luma))?;
        w.bytes(b",\"last_luma_variance\":")?;
        w.u32(u32::from(self.last_sample.luma_variance))?;
        w.bytes(b",\"last_dma_underrun\":")?;
        w.u32(u32::from(self.last_sample.dma_underrun_count))?;
        w.bytes(b",\"last_sensor_error\":")?;
        w.u32(u32::from(self.last_sample.sensor_error_code))?;
        w.byte(b'}')?;
        Ok(w.len())
    }

    #[inline]
    fn advance_backoff(&mut self) {
        let cap = self.config.max_backoff_us;
        if cap == 0 || self.config.initial_backoff_us == 0 {
            self.backoff_us = 0;
            return;
        }
        let next = if self.backoff_us == 0 {
            self.config.initial_backoff_us
        } else {
            self.backoff_us.saturating_mul(2)
        };
        self.backoff_us = if next > cap { cap } else { next };
    }

    #[inline]
    fn build_event(
        &self,
        sample: &McuFrameHealthSample,
        primary_fault: McuCameraFault,
        fault_mask: u8,
        flags: u16,
    ) -> McuFaultEvent {
        McuFaultEvent {
            primary_fault,
            fault_mask,
            watchdog_state: self.state,
            active_slot: sample.active_slot,
            pipeline_id: sample.pipeline_id,
            frame_seq: sample.frame_seq,
            capture_elapsed_us: sample.capture_elapsed_us,
            isp_error_mask: sample.isp_error_mask,
            min_luma: sample.min_luma,
            max_luma: sample.max_luma,
            luma_variance: sample.luma_variance,
            dma_underrun_count: sample.dma_underrun_count,
            sensor_error_code: sample.sensor_error_code,
            consecutive_faults: self.consecutive_faults,
            consecutive_healthy: self.consecutive_healthy,
            total_faults: self.total_faults,
            backoff_us: self.backoff_us,
            fallback_pipeline_id: self
                .config
                .safe_fallback_pipeline_id
                .unwrap_or(PIPELINE_ID_NONE),
            flags,
        }
    }
}

fn write_fault_mask_array(w: &mut ByteWriter<'_>, mask: u8) -> Result<(), WebFrameError> {
    const ITEMS: [(u8, &[u8]); 5] = [
        (FAULT_BIT_CSI_TIMEOUT, b"\"csi_timeout\""),
        (FAULT_BIT_ISP_ERROR, b"\"isp_error\""),
        (FAULT_BIT_BLANK_FRAME, b"\"blank_frame\""),
        (FAULT_BIT_DMA_UNDERRUN, b"\"dma_underrun\""),
        (FAULT_BIT_SENSOR_ERROR, b"\"sensor_error\""),
    ];
    let mut first = true;
    let mut i = 0;
    while i < ITEMS.len() {
        let (bit, label) = ITEMS[i];
        if (mask & bit) != 0 {
            if !first {
                w.byte(b',')?;
            }
            w.bytes(label)?;
            first = false;
        }
        i += 1;
    }
    Ok(())
}
