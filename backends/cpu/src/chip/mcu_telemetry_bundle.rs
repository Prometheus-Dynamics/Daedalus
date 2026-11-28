//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` unified
//! `/v1/mcu/diagnostics` JSON envelope composer ([`McuTelemetryBundleWriter`],
//! [`McuDiagnosticsBundle`], [`write_diagnostics_bundle_json`]).
//!
//! Composes optional diagnostic snapshots from up to 10 chip subsystems (`frame_budget`,
//! `camera_fault`, `thermal_power`, `watchdog`, `ota_rollout`, `fleet_clock`, `stream_rate`,
//! `nvram_ring`, `awb`, `calib_session`) into a single deterministic JSON object in one pass,
//! omitting absent (`None`) sections without trailing commas, returning `None` cleanly on buffer
//! overflow, and strictly omitting any `min` keys across the entire payload.

use super::mcu_awb_controller::AwbCommand;
use super::mcu_calib_session::CalibSessionSnapshot;
use super::mcu_camera_fault::CameraFaultSnapshot;
use super::mcu_fleet_clock::ClockSnapshot;
use super::mcu_frame_budget_governor::FrameBudgetGovernorSnapshot;
use super::mcu_nvram_ring::NvramRingSnapshot;
use super::mcu_ota_rollout::OtaRolloutSnapshot;
use super::mcu_pipeline::write_window_stats_json;
use super::mcu_stream_rate::StreamRateSnapshot;
use super::mcu_thermal_power::{PowerWindowStats, TempWindowStats, ThermalPowerSnapshot};
use super::mcu_watchdog::WatchdogSnapshot;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default schema version emitted by [`McuTelemetryBundleWriter::default`].
pub const MCU_DIAGNOSTICS_SCHEMA_VERSION: u8 = 1;

/// Alias for [`ThermalPowerSnapshot`] matching diagnostics-bundle naming.
pub type ThermalBudgetSnapshot = ThermalPowerSnapshot;

/// Lightweight borrowed collection of optional MCU subsystem diagnostic snapshots.
#[derive(Clone, Copy, Debug, Default)]
pub struct McuDiagnosticsBundle<'a> {
    pub frame_budget: Option<&'a FrameBudgetGovernorSnapshot>,
    pub camera_fault: Option<&'a CameraFaultSnapshot>,
    pub thermal_power: Option<&'a ThermalBudgetSnapshot>,
    pub watchdog: Option<&'a WatchdogSnapshot>,
    pub ota_rollout: Option<&'a OtaRolloutSnapshot>,
    pub fleet_clock: Option<&'a ClockSnapshot>,
    pub stream_rate: Option<&'a StreamRateSnapshot>,
    pub nvram_ring: Option<&'a NvramRingSnapshot>,
    pub awb: Option<&'a AwbCommand>,
    pub calib_session: Option<&'a CalibSessionSnapshot>,
}

impl<'a> McuDiagnosticsBundle<'a> {
    /// Creates an empty bundle with all 10 optional sections set to `None` (`const fn`).
    pub const fn empty() -> Self {
        Self {
            frame_budget: None,
            camera_fault: None,
            thermal_power: None,
            watchdog: None,
            ota_rollout: None,
            fleet_clock: None,
            stream_rate: None,
            nvram_ring: None,
            awb: None,
            calib_session: None,
        }
    }

    /// Counts how many optional diagnostic sections are populated (`0..=10`).
    #[inline]
    pub const fn sections_present(&self) -> u8 {
        (self.frame_budget.is_some() as u8)
            + (self.camera_fault.is_some() as u8)
            + (self.thermal_power.is_some() as u8)
            + (self.watchdog.is_some() as u8)
            + (self.ota_rollout.is_some() as u8)
            + (self.fleet_clock.is_some() as u8)
            + (self.stream_rate.is_some() as u8)
            + (self.nvram_ring.is_some() as u8)
            + (self.awb.is_some() as u8)
            + (self.calib_session.is_some() as u8)
    }
}

/// Reusable zero-alloc `/v1/mcu/diagnostics` JSON bundle writer with emission/overflow counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuTelemetryBundleWriter {
    schema_version: u8,
    bundles_emitted: u32,
    overflow_count: u32,
    last_bytes_written: usize,
}

impl Default for McuTelemetryBundleWriter {
    fn default() -> Self {
        Self::new(MCU_DIAGNOSTICS_SCHEMA_VERSION)
    }
}

impl McuTelemetryBundleWriter {
    /// Creates a bundle writer pinned to `schema_version` (`const fn`).
    pub const fn new(schema_version: u8) -> Self {
        Self {
            schema_version,
            bundles_emitted: 0,
            overflow_count: 0,
            last_bytes_written: 0,
        }
    }

    #[inline]
    pub const fn schema_version(&self) -> u8 {
        self.schema_version
    }

    #[inline]
    pub const fn bundles_emitted(&self) -> u32 {
        self.bundles_emitted
    }

    #[inline]
    pub const fn overflow_count(&self) -> u32 {
        self.overflow_count
    }

    #[inline]
    pub const fn last_bytes_written(&self) -> usize {
        self.last_bytes_written
    }

    #[inline]
    pub fn reset_stats(&mut self) {
        self.bundles_emitted = 0;
        self.overflow_count = 0;
        self.last_bytes_written = 0;
    }

    /// Composes `bundle` into `buf` and updates emission/overflow statistics.
    pub fn write_bundle(
        &mut self,
        buf: &mut [u8],
        uptime_ms: u32,
        bundle: &McuDiagnosticsBundle<'_>,
    ) -> Option<usize> {
        match write_diagnostics_bundle_json(buf, self.schema_version, uptime_ms, bundle) {
            Some(n) => {
                self.bundles_emitted = self.bundles_emitted.saturating_add(1);
                self.last_bytes_written = n;
                Some(n)
            }
            None => {
                self.overflow_count = self.overflow_count.saturating_add(1);
                None
            }
        }
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

#[inline]
fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

#[inline]
fn kv_str(w: &mut ByteWriter<'_>, key: &[u8], val: &str) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.byte(b'"')?;
    w.bytes(val.as_bytes())?;
    w.byte(b'"')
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

fn write_u64_no_div64(w: &mut ByteWriter<'_>, mag: u64) -> Result<(), WebFrameError> {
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

fn write_i64_no_div64(w: &mut ByteWriter<'_>, v: i64) -> Result<(), WebFrameError> {
    if v < 0 {
        w.byte(b'-')?;
    }
    write_u64_no_div64(w, v.unsigned_abs())
}

fn write_temp_stats(w: &mut ByteWriter<'_>, s: &TempWindowStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", s.samples)?;
    kv_i32(w, b",\"last\":", s.last_c_x10 as i32)?;
    kv_i32(w, b",\"avg\":", s.avg_c_x10 as i32)?;
    kv_i32(w, b",\"p50\":", s.p50_c_x10 as i32)?;
    kv_i32(w, b",\"p90\":", s.p90_c_x10 as i32)?;
    kv_i32(w, b",\"p99\":", s.p99_c_x10 as i32)?;
    kv_i32(w, b",\"max\":", s.max_c_x10 as i32)?;
    kv_i32(w, b",\"lifetime_max\":", s.lifetime_max_c_x10 as i32)?;
    w.byte(b'}')
}

fn write_power_stats(w: &mut ByteWriter<'_>, s: &PowerWindowStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", s.samples)?;
    kv_u32(w, b",\"last\":", s.last_mw)?;
    kv_u32(w, b",\"avg\":", s.avg_mw)?;
    kv_u32(w, b",\"p50\":", s.p50_mw)?;
    kv_u32(w, b",\"p90\":", s.p90_mw)?;
    kv_u32(w, b",\"p99\":", s.p99_mw)?;
    kv_u32(w, b",\"max\":", s.max_mw)?;
    kv_u32(w, b",\"lifetime_max\":", s.lifetime_max_mw)?;
    w.byte(b'}')
}

fn write_frame_budget(
    w: &mut ByteWriter<'_>,
    s: &FrameBudgetGovernorSnapshot,
) -> Result<(), WebFrameError> {
    let p = s.last_plan;
    kv_str(w, b"{\"pressure\":", s.pressure.as_str())?;
    kv_u32(w, b",\"frames_recorded\":", s.frames_recorded)?;
    kv_u32(w, b",\"plans_issued\":", s.plans_issued)?;
    kv_u32(w, b",\"deadline_overruns\":", s.deadline_overruns)?;
    kv_u32(w, b",\"shed_discovery\":", s.shed_discovery_count)?;
    kv_u32(w, b",\"shed_encode\":", s.shed_encode_count)?;
    kv_u32(w, b",\"shed_hud\":", s.shed_hud_count)?;
    kv_bool(
        w,
        b",\"plan\":{\"run_discovery_slice\":",
        p.run_discovery_slice,
    )?;
    kv_bool(w, b",\"run_preview_encode\":", p.run_preview_encode)?;
    kv_bool(w, b",\"run_hud_redraw\":", p.run_hud_redraw)?;
    kv_u32(w, b",\"max_fallback_rois\":", p.max_fallback_rois as u32)?;
    kv_u32(w, b",\"predicted_total_us\":", p.predicted_total_us)?;
    kv_u32(w, b",\"remaining_slack_us\":", p.remaining_slack_us)?;
    w.bytes(b"},\"total_us\":")?;
    write_window_stats_json(w, &s.total_us)?;
    w.bytes(b",\"detect_us\":")?;
    write_window_stats_json(w, &s.detect_us)?;
    w.bytes(b",\"encode_us\":")?;
    write_window_stats_json(w, &s.encode_us)?;
    w.byte(b'}')
}

fn write_camera_fault(
    w: &mut ByteWriter<'_>,
    s: &CameraFaultSnapshot,
) -> Result<(), WebFrameError> {
    kv_str(w, b"{\"state\":", s.state.as_str())?;
    kv_str(w, b",\"last_action\":", s.last_action.as_str())?;
    kv_u32(w, b",\"frames\":", s.frames)?;
    kv_u32(w, b",\"total_fault_frames\":", s.total_fault_frames)?;
    kv_u32(w, b",\"active_faults\":", s.active_faults as u32)?;
    kv_u32(w, b",\"sticky_faults\":", s.sticky_faults as u32)?;
    kv_u32(w, b",\"consecutive_faults\":", s.consecutive_faults as u32)?;
    kv_u32(w, b",\"healthy_streak\":", s.healthy_streak as u32)?;
    kv_u32(
        w,
        b",\"total_recovery_attempts\":",
        s.total_recovery_attempts,
    )?;
    kv_u32(w, b",\"current_backoff_us\":", s.current_backoff_us)?;
    w.bytes(b",\"capture_us\":")?;
    write_window_stats_json(w, &s.capture_us)?;
    w.byte(b'}')
}

fn write_thermal_power(
    w: &mut ByteWriter<'_>,
    s: &ThermalBudgetSnapshot,
) -> Result<(), WebFrameError> {
    let p = s.plan;
    kv_str(w, b"{\"zone\":", s.zone.as_str())?;
    kv_str(w, b",\"temp_zone\":", s.temp_zone.as_str())?;
    kv_str(w, b",\"power_zone\":", s.power_zone.as_str())?;
    kv_bool(w, b",\"thermal_throttled\":", p.thermal_throttled)?;
    kv_u32(
        w,
        b",\"plan\":{\"target_fps_cap_x10\":",
        p.target_fps_cap_x10 as u32,
    )?;
    kv_u32(w, b",\"discovery_stride\":", p.discovery_stride as u32)?;
    kv_bool(w, b",\"allow_preview_encode\":", p.allow_preview_encode)?;
    kv_u32(w, b",\"led_duty_permille\":", p.led_duty_permille as u32)?;
    kv_u32(w, b",\"fan_duty_permille\":", p.fan_duty_permille as u32)?;
    kv_i32(w, b"},\"headroom_c_x10\":", s.thermal_headroom_c_x10 as i32)?;
    kv_u32(w, b",\"power_headroom_mw\":", s.power_headroom_mw)?;
    kv_i32(w, b",\"rise_c_x10\":", s.thermal_rise_c_x10 as i32)?;
    kv_u32(w, b",\"time_in_throttle_ms\":", s.time_in_throttle_ms)?;
    kv_u32(w, b",\"zone_transitions\":", s.zone_transitions)?;
    kv_u32(w, b",\"throttle_entries\":", s.throttle_entries)?;
    w.bytes(b",\"temp_c_x10\":")?;
    write_temp_stats(w, &s.temp_stats)?;
    w.bytes(b",\"power_mw\":")?;
    write_power_stats(w, &s.power_stats)?;
    w.byte(b'}')
}

fn write_watchdog(w: &mut ByteWriter<'_>, s: &WatchdogSnapshot) -> Result<(), WebFrameError> {
    let d = s.decision;
    kv_str(w, b"{\"action\":", d.action.as_str())?;
    kv_bool(w, b",\"feed_wdt\":", d.feed_hardware_wdt)?;
    kv_u32(w, b",\"registered\":", s.registered_tasks as u32)?;
    kv_u32(w, b",\"enabled\":", s.enabled_tasks as u32)?;
    kv_u32(w, b",\"critical\":", s.critical_tasks as u32)?;
    kv_u32(w, b",\"hung_mask\":", d.hung_critical_mask)?;
    kv_u32(w, b",\"overdue_mask\":", d.overdue_non_critical_mask)?;
    kv_u32(w, b",\"first_hung_task\":", d.first_hung_task as u32)?;
    kv_u32(w, b",\"overdue_ms\":", d.overdue_ms)?;
    kv_u32(w, b",\"feed_count\":", s.feed_count)?;
    kv_u32(w, b",\"warn_count\":", s.warn_count)?;
    kv_u32(w, b",\"starve_count\":", s.starve_count)?;
    kv_bool(w, b",\"breadcrumb_valid\":", s.breadcrumb.is_valid())?;
    w.byte(b'}')
}

fn write_ota_rollout(w: &mut ByteWriter<'_>, s: &OtaRolloutSnapshot) -> Result<(), WebFrameError> {
    kv_str(w, b"{\"state\":", s.state.as_str())?;
    kv_str(w, b",\"last_action\":", s.last_action.as_str())?;
    kv_str(w, b",\"rollback_reason\":", s.rollback_reason.as_str())?;
    kv_str(w, b",\"active_slot\":", s.active_slot.as_str())?;
    kv_u32(w, b",\"staged_image_crc32c\":", s.staged_image_crc32c)?;
    kv_u32(w, b",\"boot_attempt\":", s.boot_attempt as u32)?;
    kv_u32(w, b",\"uptime_ms\":", s.uptime_ms)?;
    kv_u32(w, b",\"total_ticks\":", s.total_ticks)?;
    kv_u32(
        w,
        b",\"consecutive_healthy_ticks\":",
        s.consecutive_healthy_ticks as u32,
    )?;
    kv_u32(
        w,
        b",\"consecutive_unhealthy_ticks\":",
        s.consecutive_unhealthy_ticks as u32,
    )?;
    kv_u32(w, b",\"thermal_throttle_ticks\":", s.thermal_throttle_ticks)?;
    kv_u32(w, b",\"confirmations\":", s.confirmations)?;
    kv_u32(w, b",\"rollbacks_completed\":", s.rollbacks_completed)?;
    w.byte(b'}')
}

fn write_fleet_clock(w: &mut ByteWriter<'_>, s: &ClockSnapshot) -> Result<(), WebFrameError> {
    kv_str(w, b"{\"state\":", s.state.as_str())?;
    w.bytes(b",\"offset_us\":")?;
    write_i64_no_div64(w, s.offset_us)?;
    kv_i32(w, b",\"drift_ppm_q8\":", s.drift_ppm_q8)?;
    kv_u32(w, b",\"accepted_samples\":", s.accepted_samples)?;
    kv_u32(w, b",\"rejected_rtt_spikes\":", s.rejected_rtt_spikes)?;
    kv_u32(w, b",\"step_count\":", s.step_count)?;
    kv_u32(w, b",\"slew_count\":", s.slew_count)?;
    kv_u32(w, b",\"holdover_entries\":", s.holdover_entries)?;
    kv_u32(w, b",\"lock_streak\":", s.lock_streak as u32)?;
    w.bytes(b",\"residual_us\":")?;
    write_window_stats_json(w, &s.residual_us)?;
    w.bytes(b",\"rtt_us\":")?;
    write_window_stats_json(w, &s.rtt_us)?;
    w.byte(b'}')
}

fn write_stream_rate(w: &mut ByteWriter<'_>, s: &StreamRateSnapshot) -> Result<(), WebFrameError> {
    let p = s.plan;
    kv_str(w, b"{\"congestion_state\":", p.congestion_state.as_str())?;
    kv_u32(w, b",\"jpeg_quality\":", p.jpeg_quality as u32)?;
    kv_u32(w, b",\"preview_period_ms\":", p.preview_period_ms as u32)?;
    kv_u32(
        w,
        b",\"telemetry_period_ms\":",
        p.telemetry_period_ms as u32,
    )?;
    kv_u32(w, b",\"samples\":", s.samples)?;
    kv_u32(w, b",\"total_tx_drops\":", s.total_tx_drops)?;
    kv_u32(w, b",\"backoff_events\":", s.backoff_events)?;
    kv_u32(w, b",\"recovery_steps\":", s.recovery_steps)?;
    kv_u32(w, b",\"clean_streak\":", s.clean_streak as u32)?;
    w.bytes(b",\"encoded_bytes\":")?;
    write_window_stats_json(w, &s.encoded_bytes)?;
    w.bytes(b",\"tx_queue_permille\":")?;
    write_window_stats_json(w, &s.tx_queue_permille)?;
    w.byte(b'}')
}

fn write_nvram_ring(w: &mut ByteWriter<'_>, s: &NvramRingSnapshot) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"capacity\":", s.capacity as u32)?;
    kv_u32(w, b",\"valid\":", s.valid_count as u32)?;
    kv_u32(w, b",\"corrupt_discarded\":", s.corrupt_discarded)?;
    kv_u32(w, b",\"next_seq\":", s.next_seq)?;
    kv_u32(w, b",\"head_slot\":", s.head_slot as u32)?;
    kv_u32(w, b",\"oldest_seq\":", s.oldest_seq)?;
    kv_u32(w, b",\"newest_seq\":", s.newest_seq)?;
    kv_u32(w, b",\"total_pushed\":", s.total_pushed)?;
    kv_u32(w, b",\"wrap_count\":", s.wrap_count)?;
    w.byte(b'}')
}

fn write_awb(w: &mut ByteWriter<'_>, c: &AwbCommand) -> Result<(), WebFrameError> {
    w.bytes(b"{\"gains_q8\":[")?;
    w.u32(c.gains_q8[0] as u32)?;
    w.byte(b',')?;
    w.u32(c.gains_q8[1] as u32)?;
    w.byte(b',')?;
    w.u32(c.gains_q8[2] as u32)?;
    kv_bool(w, b"],\"settled\":", c.settled)?;
    kv_bool(w, b",\"held_dark\":", c.held_dark)?;
    kv_bool(w, b",\"clamped\":", c.clamped)?;
    kv_u32(w, b",\"cct_kelvin_est\":", c.cct_kelvin_est as u32)?;
    w.byte(b'}')
}

fn write_calib_session(
    w: &mut ByteWriter<'_>,
    s: &CalibSessionSnapshot,
) -> Result<(), WebFrameError> {
    kv_str(w, b"{\"decision\":", s.last_decision.as_str())?;
    kv_u32(w, b",\"shots_accepted\":", s.shots_accepted as u32)?;
    kv_u32(w, b",\"shots_rejected\":", s.shots_rejected)?;
    w.bytes(b",\"grid_mask\":")?;
    write_u64_no_div64(w, s.grid_mask)?;
    kv_u32(w, b",\"cells_covered\":", s.cells_covered as u32)?;
    kv_u32(w, b",\"scale_mask\":", s.scale_mask as u32)?;
    kv_u32(w, b",\"tilt_mask\":", s.tilt_mask as u32)?;
    kv_u32(w, b",\"dwell_progress\":", s.dwell_progress as u32)?;
    kv_u32(w, b",\"progress_permille\":", s.progress_permille as u32)?;
    kv_bool(w, b",\"ready_to_solve\":", s.ready_to_solve)?;
    kv_u32(w, b",\"last_cell\":", s.last_cell as u32)?;
    w.byte(b'}')
}

fn write_bundle_inner(
    buf: &mut [u8],
    schema_version: u8,
    uptime_ms: u32,
    bundle: &McuDiagnosticsBundle<'_>,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(buf);

    kv_u32(&mut w, b"{\"schema\":", schema_version as u32)?;
    kv_u32(&mut w, b",\"uptime_ms\":", uptime_ms)?;
    kv_u32(
        &mut w,
        b",\"sections_present\":",
        bundle.sections_present() as u32,
    )?;

    if let Some(s) = bundle.frame_budget {
        w.bytes(b",\"frame_budget\":")?;
        write_frame_budget(&mut w, s)?;
    }
    if let Some(s) = bundle.camera_fault {
        w.bytes(b",\"camera_fault\":")?;
        write_camera_fault(&mut w, s)?;
    }
    if let Some(s) = bundle.thermal_power {
        w.bytes(b",\"thermal_power\":")?;
        write_thermal_power(&mut w, s)?;
    }
    if let Some(s) = bundle.watchdog {
        w.bytes(b",\"watchdog\":")?;
        write_watchdog(&mut w, s)?;
    }
    if let Some(s) = bundle.ota_rollout {
        w.bytes(b",\"ota_rollout\":")?;
        write_ota_rollout(&mut w, s)?;
    }
    if let Some(s) = bundle.fleet_clock {
        w.bytes(b",\"fleet_clock\":")?;
        write_fleet_clock(&mut w, s)?;
    }
    if let Some(s) = bundle.stream_rate {
        w.bytes(b",\"stream_rate\":")?;
        write_stream_rate(&mut w, s)?;
    }
    if let Some(s) = bundle.nvram_ring {
        w.bytes(b",\"nvram_ring\":")?;
        write_nvram_ring(&mut w, s)?;
    }
    if let Some(c) = bundle.awb {
        w.bytes(b",\"awb\":")?;
        write_awb(&mut w, c)?;
    }
    if let Some(s) = bundle.calib_session {
        w.bytes(b",\"calib_session\":")?;
        write_calib_session(&mut w, s)?;
    }

    w.byte(b'}')?;
    Ok(w.len())
}

/// Composes a single deterministic `/v1/mcu/diagnostics` JSON envelope from `bundle` into `buf`
/// with zero heap allocation, zero `core::fmt`, zero floats, zero `div64`, and strictly zero
/// `min` keys.
///
/// Omits every `None` section cleanly with no trailing commas and returns `None` on buffer
/// overflow.
pub fn write_diagnostics_bundle_json(
    buf: &mut [u8],
    schema_version: u8,
    uptime_ms: u32,
    bundle: &McuDiagnosticsBundle<'_>,
) -> Option<usize> {
    write_bundle_inner(buf, schema_version, uptime_ms, bundle).ok()
}
