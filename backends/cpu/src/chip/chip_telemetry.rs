//! Zero-alloc drop-in bare-metal telemetry facade ([`ChipTelemetry`]) combining
//! [`PipelineBudget`], [`FpsMeter`], [`LatencyHist`], [`CpuLoadMeter`], [`TelemetryScheduler`],
//! and [`FaultLog`] behind a single per-frame API.
//!
//! Feeds compact zero-`core::fmt` HUD lines via [`ChipTelemetry::format_hud_line`] and prioritizes
//! deterministic little-endian wire frames (`0x06` fault drains, `0x04` dirty parameter patches,
//! `0x05` device stats, `0x02` pipeline budgets, `0x03` parameter snapshot heartbeats) directly
//! into a caller-supplied byte slice via [`ChipTelemetry::poll_next_wire_frame`].

use super::fault_log::{FaultEvent, FaultLog};
use super::log_linear_hist::{LogLinearHist, RollingLogLinearHist};
use super::metrics::{BudgetStatus, PipelineBudget};
#[cfg(feature = "chip-params")]
use super::param::{ParamTable, Tunable};
use super::power::PowerMetrics;
use super::rolling_hist::RollingLatencyHist;
use super::stats::{CpuLoadMeter, DeviceStats, FpsMeter, LatencyHist};
use super::str_buf::StrBuf;
use super::system_metrics::{StreamInfo, SystemMetrics};
pub use super::telemetry::{DeviceContext, TelemetryExtras};
use super::telemetry::{TelemetryConfig, TelemetryScheduler};

/// Default bucket count for [`ChipTelemetry`]'s embedded [`LatencyHist`] (`base_shift = 4`:
/// `16 us` resolution up to `131 ms` in 52 B RAM).
pub const DEFAULT_HIST_BUCKETS: usize = 14;
const DEFAULT_HIST_BASE_SHIFT: u8 = 4;

/// Default octave count for [`ChipTelemetry`]'s opt-in [`RollingLogLinearHist`] (`16` octaves
/// x 8 sub-buckets = `0..262_143 us` at `1 us` base resolution with `<= 6.25%` quantile error).
pub const DEFAULT_HDR_OCTAVES: usize = 16;

const AUX_SYS: u8 = 1 << 0;
const AUX_STREAM: u8 = 1 << 1;
const AUX_POWER: u8 = 1 << 2;
const AUX_LINK: u8 = 1 << 3;
const AUX_SENSOR: u8 = 1 << 4;
const AUX_BOOT: u8 = 1 << 5;

/// Zero-alloc bare-metal telemetry facade tying together stage budgets, frame-rate metering,
/// latency percentiles, CPU load, scheduled wire emission, and an offline fault ring.
///
/// Constructible in a `const` / `static` with [`Self::new`] or [`Self::with_cadence`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChipTelemetry<const STAGES: usize, const FAULTS: usize> {
    budget: PipelineBudget<STAGES>,
    fps: FpsMeter,
    latency: RollingLatencyHist<DEFAULT_HIST_BUCKETS>,
    hdr_latency: Option<RollingLogLinearHist<DEFAULT_HDR_OCTAVES>>,
    cpu_load: CpuLoadMeter,
    scheduler: TelemetryScheduler,
    faults: FaultLog<FAULTS>,
    drop_count: u32,
    emit_aux: u8,
    pending_aux: u8,
    pending_stats: bool,
    pending_budget: bool,
    pending_param_snapshot: bool,
}

impl<const STAGES: usize, const FAULTS: usize> ChipTelemetry<STAGES, FAULTS> {
    /// Creates a new telemetry facade for a `target_us` frame budget and `config` cadence.
    ///
    /// By default, latency stats accumulate across the session (`window_samples = u32::MAX`);
    /// chain [`Self::with_window`], [`Self::with_hdr_latency`], [`Self::with_system_metrics`]
    /// (`0x07`), [`Self::with_stream_info`] (`0x08`), [`Self::with_power_metrics`] (`0x09`),
    /// [`Self::with_link_metrics`] (`0x0A`), and [`Self::with_sensor_metrics`] (`0x0B`) as needed.
    pub const fn new(target_us: u32, config: TelemetryConfig) -> Self {
        Self {
            budget: PipelineBudget::new(target_us),
            fps: FpsMeter::new(),
            latency: RollingLatencyHist::with_base_shift(u32::MAX, DEFAULT_HIST_BASE_SHIFT),
            hdr_latency: None,
            cpu_load: CpuLoadMeter::new(),
            scheduler: TelemetryScheduler::new(config),
            faults: FaultLog::new(),
            drop_count: 0,
            emit_aux: 0,
            pending_aux: 0,
            pending_stats: false,
            pending_budget: false,
            pending_param_snapshot: config.emit_params_on_start,
        }
    }

    /// Creates a telemetry facade with periodic stats/budget emission every `report_every_frames`
    /// frames (plus immediate overrun reports) and optional `param_heartbeat_frames` snapshot
    /// cadence (`0` = dirty-only).
    pub const fn with_cadence(
        target_us: u32,
        report_every_frames: u32,
        param_heartbeat_frames: u32,
    ) -> Self {
        Self::new(
            target_us,
            TelemetryConfig::new(report_every_frames, param_heartbeat_frames),
        )
    }

    /// Enables double-buffered rolling latency windows of `window_samples` frames (`>= 1`) so
    /// live dashboards report steady recent `AVG / P50 / P90 / P99 / MAX` without sticking on a
    /// one-time boot glitch.
    pub const fn with_window(mut self, window_samples: u32) -> Self {
        self.latency = RollingLatencyHist::with_base_shift(window_samples, DEFAULT_HIST_BASE_SHIFT);
        if let Some(hdr) = self.hdr_latency {
            self.hdr_latency = Some(RollingLogLinearHist::with_base_shift(
                window_samples,
                hdr.current().base_shift(),
            ));
        }
        self
    }

    /// Opts into sub-octave [`RollingLogLinearHist`] (`16` octaves, `base_shift = 0`,
    /// `0..262_143 us`, `<= 6.25%` quantile error) so [`Self::device_stats`],
    /// [`Self::format_hud_line`], and emitted `0x05` frames report high-precision `P50 / P90 / P99`.
    pub const fn with_hdr_latency(self) -> Self {
        self.with_hdr_latency_shift(0)
    }

    /// Like [`Self::with_hdr_latency`], with an explicit `base_shift` (`2^base_shift` us unit;
    /// e.g. `2` for `4 us .. 1.05 s`).
    pub const fn with_hdr_latency_shift(mut self, base_shift: u8) -> Self {
        self.hdr_latency = Some(RollingLogLinearHist::with_base_shift(
            self.latency.window_samples(),
            base_shift,
        ));
        self
    }

    /// Enables (or resets) high-precision sub-octave latency telemetry at runtime using the
    /// configured window length and `base_shift`.
    pub fn enable_hdr_latency(&mut self, base_shift: u8) {
        self.hdr_latency = Some(RollingLogLinearHist::with_base_shift(
            self.latency.window_samples(),
            base_shift,
        ));
    }

    /// Disables high-precision sub-octave latency telemetry and reverts to [`LatencyHist`].
    pub fn disable_hdr_latency(&mut self) {
        self.hdr_latency = None;
    }

    /// Returns `true` when sub-octave [`RollingLogLinearHist`] telemetry is enabled.
    #[inline]
    pub const fn has_hdr_latency(&self) -> bool {
        self.hdr_latency.is_some()
    }

    /// Updates the rolling latency window size (`0` clamps to `1`) at runtime.
    #[inline]
    pub fn set_latency_window(&mut self, window_samples: u32) {
        self.latency.set_window_samples(window_samples);
        if let Some(hdr) = &mut self.hdr_latency {
            hdr.set_window_samples(window_samples);
        }
    }

    #[inline]
    fn set_emit_aux(&mut self, bit: u8, enable: bool) {
        if enable {
            self.emit_aux |= bit;
        } else {
            self.emit_aux &= !bit;
            self.pending_aux &= !bit;
        }
    }

    /// Opts into scheduling tag `0x07` [`SystemMetrics`] frames on the same cadence as `0x05`
    /// [`DeviceStats`].
    pub const fn with_system_metrics(mut self) -> Self {
        self.emit_aux |= AUX_SYS;
        self
    }

    /// Enables or disables automatic tag `0x07` [`SystemMetrics`] scheduling at runtime.
    #[inline]
    pub fn set_emit_system_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_SYS, enable);
    }

    /// Opts into scheduling tag `0x08` [`StreamInfo`] frames on the same cadence as `0x05`
    /// [`DeviceStats`].
    pub const fn with_stream_info(mut self) -> Self {
        self.emit_aux |= AUX_STREAM;
        self
    }

    /// Enables or disables automatic tag `0x08` [`StreamInfo`] scheduling at runtime.
    #[inline]
    pub fn set_emit_stream_info(&mut self, enable: bool) {
        self.set_emit_aux(AUX_STREAM, enable);
    }

    /// Opts into scheduling tag `0x09` [`PowerMetrics`] frames on the same cadence as `0x05`
    /// [`DeviceStats`].
    pub const fn with_power_metrics(mut self) -> Self {
        self.emit_aux |= AUX_POWER;
        self
    }

    /// Enables or disables automatic tag `0x09` [`PowerMetrics`] scheduling at runtime.
    #[inline]
    pub fn set_emit_power_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_POWER, enable);
    }

    /// Opts into scheduling tag `0x0A` [`LinkMetrics`] frames on the same cadence as `0x05`
    /// [`DeviceStats`].
    pub const fn with_link_metrics(mut self) -> Self {
        self.emit_aux |= AUX_LINK;
        self
    }

    /// Enables or disables automatic tag `0x0A` [`LinkMetrics`] scheduling at runtime.
    #[inline]
    pub fn set_emit_link_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_LINK, enable);
    }

    /// Opts into scheduling tag `0x0B` [`super::SensorMetrics`] frames on the same cadence as
    /// `0x05` [`DeviceStats`].
    pub const fn with_sensor_metrics(mut self) -> Self {
        self.emit_aux |= AUX_SENSOR;
        self
    }

    /// Enables or disables automatic tag `0x0B` [`super::SensorMetrics`] scheduling at runtime.
    #[inline]
    pub fn set_emit_sensor_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_SENSOR, enable);
    }

    /// Opts into scheduling tag `0x0C` [`super::BootMetrics`] frames on the same cadence as `0x05`
    /// [`DeviceStats`].
    pub const fn with_boot_metrics(mut self) -> Self {
        self.emit_aux |= AUX_BOOT;
        self
    }

    /// Enables or disables automatic tag `0x0C` [`super::BootMetrics`] scheduling at runtime.
    #[inline]
    pub fn set_emit_boot_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_BOOT, enable);
    }

    /// Records one pipeline stage duration in microseconds (`0..STAGES`).
    #[inline]
    pub fn record_stage(&mut self, stage: usize, duration_us: u32) -> bool {
        self.budget.record_stage(stage, duration_us)
    }

    /// Records one completed frame with explicit `active_us` work duration and total `period_us`
    /// frame-to-frame interval, updating FPS, latency percentiles, CPU load, budget status, and
    /// scheduled wire emission flags.
    #[inline]
    pub fn record_frame(&mut self, active_us: u32, period_us: u32) -> BudgetStatus {
        let _ = self.fps.tick_period(period_us);
        self.latency.record(active_us);
        if let Some(hdr) = &mut self.hdr_latency {
            hdr.record(active_us);
        }
        let _ = self.cpu_load.record(active_us, period_us);
        let status = self.budget.finish_frame_with(active_us);
        self.latch_due(status);
        status
    }

    /// Records one completed frame using a wrapping `u32` microsecond clock timestamp `now_us` and
    /// measured `active_us` work duration.
    ///
    /// On the very first call (while `FpsMeter` primes its timestamp reference), `cpu_load` uses
    /// `budget.target_us()` as the reference period when non-zero.
    #[inline]
    pub fn record_frame_at(&mut self, now_us: u32, active_us: u32) -> BudgetStatus {
        let period_us = match self.fps.tick_at(now_us) {
            Some(_) => self.fps.last_period_us(),
            None => self.budget.target_us(),
        };
        self.latency.record(active_us);
        if let Some(hdr) = &mut self.hdr_latency {
            hdr.record(active_us);
        }
        let _ = self.cpu_load.record(active_us, period_us);
        let status = self.budget.finish_frame_with(active_us);
        self.latch_due(status);
        status
    }

    #[inline]
    fn latch_due(&mut self, status: BudgetStatus) {
        let due = self.scheduler.on_frame(status);
        if due.budget {
            self.pending_stats = true;
            self.pending_aux |= self.emit_aux;
            self.pending_budget = true;
        }
        if due.params {
            self.pending_param_snapshot = true;
        }
    }

    /// Increments the frame drop counter by one.
    #[inline]
    pub fn record_drop(&mut self) {
        self.drop_count = self.drop_count.saturating_add(1);
    }

    /// Adds `count` dropped frames to the drop counter.
    #[inline]
    pub fn add_drops(&mut self, count: u32) {
        self.drop_count = self.drop_count.saturating_add(count);
    }

    /// Records a timestamped fault event into the offline ring buffer (queued at highest wire
    /// priority for host drain).
    #[inline]
    pub fn record_fault(
        &mut self,
        timestamp_us: u32,
        subsystem: u8,
        severity: u8,
        code: u16,
        detail: u32,
    ) -> FaultEvent {
        self.faults
            .record(timestamp_us, subsystem, severity, code, detail)
    }

    /// Queues an immediate `0x05` `DeviceStats` frame on the next poll.
    #[inline]
    pub fn request_stats(&mut self) {
        self.pending_stats = true;
    }

    /// Queues an immediate `0x07` `SystemMetrics` frame on the next `_with_sys` / `_full` poll.
    #[inline]
    pub fn request_system_metrics(&mut self) {
        self.pending_aux |= AUX_SYS;
    }

    /// Queues an immediate `0x08` `StreamInfo` frame on the next `_full` / `_all` poll.
    #[inline]
    pub fn request_stream_info(&mut self) {
        self.pending_aux |= AUX_STREAM;
    }

    /// Queues an immediate `0x09` `PowerMetrics` frame on the next `_all` / `_extras` poll.
    #[inline]
    pub fn request_power_metrics(&mut self) {
        self.pending_aux |= AUX_POWER;
    }

    /// Queues an immediate `0x0A` `LinkMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_link_metrics(&mut self) {
        self.pending_aux |= AUX_LINK;
    }

    /// Queues an immediate `0x0B` `SensorMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_sensor_metrics(&mut self) {
        self.pending_aux |= AUX_SENSOR;
    }

    /// Queues an immediate `0x0C` `BootMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_boot_metrics(&mut self) {
        self.pending_aux |= AUX_BOOT;
    }

    /// Queues an immediate `0x02` `PipelineBudget` frame on the next poll.
    #[inline]
    pub fn request_budget(&mut self) {
        self.pending_budget = true;
    }

    /// Queues an immediate `0x03` parameter snapshot frame on the next poll.
    #[inline]
    pub fn request_param_snapshot(&mut self) {
        self.pending_param_snapshot = true;
    }

    /// Queues a full telemetry resync (`0x05` stats, opted-in `0x07..=0x0B` auxiliary frames,
    /// `0x02` budget, `0x03` param snapshot, plus any retained `0x06` faults).
    #[inline]
    pub fn request_reconnect_sync(&mut self) {
        self.pending_stats = true;
        self.pending_aux |= self.emit_aux;
        self.pending_budget = true;
        self.pending_param_snapshot = true;
    }

    /// Builds a [`DeviceStats`] (`0x05`) snapshot from live meters and `ctx`.
    pub fn device_stats(&self, ctx: &DeviceContext) -> DeviceStats {
        let mut stats = match &self.hdr_latency {
            Some(hdr) => hdr.to_device_stats(&self.fps),
            None => DeviceStats::from_meters(&self.fps, self.latency.current()),
        };
        stats.frame_count = self.budget.frame().count;
        stats.drop_count = self.drop_count;
        stats.heap_used_bytes = ctx.heap_used_bytes;
        stats.heap_free_bytes = ctx.heap_free_bytes;
        stats.uptime_s = ctx.uptime_s;
        stats.temp_c_x10 = ctx.temp_c_x10;
        stats.cpu_mhz = ctx.cpu_mhz;
        stats.active_cores = ctx.active_cores;
        stats
    }

    /// Formats a compact zero-`core::fmt`, zero-float live HUD line into `out`, e.g.
    /// `"30.0 FPS AVG:21.4 P50:21.4 P90:21.4 P99:21.4 MAX:21.4ms HEAP:64K 42.0C CPU:64.2% F:2"`.
    ///
    /// Returns `true` if the full HUD line fit without truncation.
    pub fn format_hud_line<const N: usize>(
        &self,
        ctx: &DeviceContext,
        out: &mut StrBuf<N>,
    ) -> bool {
        let mut ok = self.device_stats(ctx).format_hud(out);
        ok &= out.push_byte(b' ');
        ok &= self.cpu_load.format_hud(out);
        let faults = self.faults.total_recorded();
        if faults > 0 {
            ok &= out.push_str(" F:");
            ok &= out.push_u32(faults);
        }
        ok
    }

    /// Emits the highest-priority pending device telemetry frame (`0x06` fault drain -> `0x05`
    /// `DeviceStats` -> `0x02` `PipelineBudget`) into `out_buf` without requiring a parameter
    /// table. Returns `Some(len)` when a frame was written, or `None` when nothing is due (or
    /// `out_buf` cannot fit the next frame).
    pub fn poll_next_device_frame(
        &mut self,
        ctx: &DeviceContext,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        if let Some(n) = self.try_emit_faults(out_buf) {
            return Some(n);
        }
        if let Some(n) = self.try_emit_stats(ctx, out_buf) {
            return Some(n);
        }
        self.try_emit_budget(out_buf)
    }

    /// Emits the highest-priority pending device telemetry frame (`0x06` fault drain -> `0x05`
    /// `DeviceStats` -> `0x07` `SystemMetrics` -> `0x02` `PipelineBudget`) into `out_buf` without
    /// requiring a parameter table.
    pub fn poll_next_device_frame_with_sys(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        self.poll_next_device_frame_full(ctx, sys, None, out_buf)
    }

    /// Emits the highest-priority pending device telemetry frame (`0x06` fault drain -> `0x05`
    /// `DeviceStats` -> `0x07` `SystemMetrics` -> `0x08` `StreamInfo` -> `0x02` `PipelineBudget`)
    /// into `out_buf` without requiring a parameter table.
    pub fn poll_next_device_frame_full(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        stream: Option<&StreamInfo>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        self.poll_next_device_frame_all(ctx, sys, stream, None, out_buf)
    }

    /// Emits the highest-priority pending device telemetry frame (`0x06` fault drain -> `0x05`
    /// `DeviceStats` -> `0x07` `SystemMetrics` -> `0x08` `StreamInfo` -> `0x09` `PowerMetrics` ->
    /// `0x02` `PipelineBudget`) into `out_buf` without requiring a parameter table.
    pub fn poll_next_device_frame_all(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        stream: Option<&StreamInfo>,
        power: Option<&PowerMetrics>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        let extras = TelemetryExtras {
            system: sys,
            stream,
            power,
            link: None,
            sensor: None,
            boot: None,
        };
        self.poll_next_device_frame_extras(ctx, &extras, out_buf)
    }

    /// Emits the highest-priority pending device telemetry frame across tags `0x02..=0x0B`
    /// (`0x06` fault drain -> `0x05` `DeviceStats` -> `0x07` `SystemMetrics` -> `0x08`
    /// `StreamInfo` -> `0x09` `PowerMetrics` -> `0x0A` `LinkMetrics` -> `0x0B` `SensorMetrics` ->
    /// `0x02` `PipelineBudget`).
    pub fn poll_next_device_frame_extras(
        &mut self,
        ctx: &DeviceContext,
        extras: &TelemetryExtras<'_>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        if let Some(n) = self.try_emit_faults(out_buf) {
            return Some(n);
        }
        if let Some(n) = self.try_emit_stats(ctx, out_buf) {
            return Some(n);
        }
        if let Some(n) = self.try_emit_extras(extras, out_buf) {
            return Some(n);
        }
        self.try_emit_budget(out_buf)
    }

    /// Prioritizes and emits whichever LE wire frame is due next directly into `out_buf`:
    /// 1. `0x06` [`FaultLog`] MTU-chunked drain (while retained faults exist)
    /// 2. `0x04` [`ParamTable`] dirty delta patch (while any parameter is dirty)
    /// 3. `0x05` [`DeviceStats`] summary
    /// 4. `0x02` [`PipelineBudget`] stage & overrun report
    /// 5. `0x03` [`ParamTable`] full snapshot heartbeat / initial sync
    ///
    /// Returns `Some(written_len)` ready for zero-alloc transport publish, or `None` when nothing
    /// is due (or `out_buf` is too small for the next pending frame).
    #[cfg(feature = "chip-params")]
    pub fn poll_next_wire_frame<const P: usize>(
        &mut self,
        ctx: &DeviceContext,
        params: Option<&mut ParamTable<P>>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        self.poll_next_wire_frame_full(ctx, None, None, params, out_buf)
    }

    /// Like [`Self::poll_next_wire_frame`], additionally emitting scheduled tag `0x07`
    /// [`SystemMetrics`] frames right after `0x05` [`DeviceStats`] when `sys` is `Some`.
    #[cfg(feature = "chip-params")]
    pub fn poll_next_wire_frame_with_sys<const P: usize>(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        params: Option<&mut ParamTable<P>>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        self.poll_next_wire_frame_full(ctx, sys, None, params, out_buf)
    }

    /// Unified wire-frame emitter covering tags `0x02..=0x08` (`0x06` fault drain -> `0x04` dirty
    /// param patch -> `0x05` `DeviceStats` -> `0x07` `SystemMetrics` -> `0x08` `StreamInfo` ->
    /// `0x02` `PipelineBudget` -> `0x03` param snapshot).
    #[cfg(feature = "chip-params")]
    pub fn poll_next_wire_frame_full<const P: usize>(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        stream: Option<&StreamInfo>,
        params: Option<&mut ParamTable<P>>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        self.poll_next_wire_frame_all(ctx, sys, stream, None, params, out_buf)
    }

    /// Complete wire-frame emitter covering every chip telemetry tag (`0x02..=0x09`) in priority
    /// order: `0x06` fault drain -> `0x04` dirty param patch -> `0x05` `DeviceStats` -> `0x07`
    /// `SystemMetrics` -> `0x08` `StreamInfo` -> `0x09` `PowerMetrics` -> `0x02` `PipelineBudget`
    /// -> `0x03` param snapshot.
    #[cfg(feature = "chip-params")]
    pub fn poll_next_wire_frame_all<const P: usize>(
        &mut self,
        ctx: &DeviceContext,
        sys: Option<&SystemMetrics>,
        stream: Option<&StreamInfo>,
        power: Option<&PowerMetrics>,
        params: Option<&mut ParamTable<P>>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        let extras = TelemetryExtras {
            system: sys,
            stream,
            power,
            link: None,
            sensor: None,
            boot: None,
        };
        self.poll_next_wire_frame_extras(ctx, &extras, params, out_buf)
    }

    /// Complete wire-frame emitter covering every chip telemetry tag (`0x02..=0x0B`) in priority
    /// order: `0x06` fault drain -> `0x04` dirty param patch -> `0x05` `DeviceStats` -> `0x07`
    /// `SystemMetrics` -> `0x08` `StreamInfo` -> `0x09` `PowerMetrics` -> `0x0A` `LinkMetrics` ->
    /// `0x0B` `SensorMetrics` -> `0x02` `PipelineBudget` -> `0x03` param snapshot.
    #[cfg(feature = "chip-params")]
    pub fn poll_next_wire_frame_extras<const P: usize>(
        &mut self,
        ctx: &DeviceContext,
        extras: &TelemetryExtras<'_>,
        mut params: Option<&mut ParamTable<P>>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        if let Some(n) = self.try_emit_faults(out_buf) {
            return Some(n);
        }
        if let Some(table) = params.as_deref_mut()
            && table.has_dirty()
            && let Ok(Some(n)) = table.take_dirty_patch_frame(out_buf)
        {
            return Some(n);
        }
        if let Some(n) = self.try_emit_stats(ctx, out_buf) {
            return Some(n);
        }
        if let Some(n) = self.try_emit_extras(extras, out_buf) {
            return Some(n);
        }
        if let Some(n) = self.try_emit_budget(out_buf) {
            return Some(n);
        }
        if self.pending_param_snapshot
            && let Some(table) = params
            && let Ok(n) = table.encode_snapshot_frame(out_buf)
        {
            self.pending_param_snapshot = false;
            table.clear_dirty();
            return Some(n);
        }
        None
    }

    fn try_emit_faults(&mut self, out_buf: &mut [u8]) -> Option<usize> {
        let min_nonempty = FaultLog::<FAULTS>::HEADER_WIRE_LEN + FaultEvent::WIRE_LEN;
        if !self.faults.is_empty() && out_buf.len() >= min_nonempty {
            return self.faults.drain_into(out_buf).ok();
        }
        None
    }

    fn try_emit_stats(&mut self, ctx: &DeviceContext, out_buf: &mut [u8]) -> Option<usize> {
        if self.pending_stats
            && let Ok(n) = self.device_stats(ctx).encode(out_buf)
        {
            self.pending_stats = false;
            return Some(n);
        }
        None
    }

    fn try_emit_extras(
        &mut self,
        extras: &TelemetryExtras<'_>,
        out_buf: &mut [u8],
    ) -> Option<usize> {
        if (self.pending_aux & AUX_SYS) != 0
            && let Some(m) = extras.system
            && let Ok(n) = m.encode(out_buf)
        {
            self.pending_aux &= !AUX_SYS;
            return Some(n);
        }
        if (self.pending_aux & AUX_STREAM) != 0
            && let Some(s) = extras.stream
            && let Ok(n) = s.encode(out_buf)
        {
            self.pending_aux &= !AUX_STREAM;
            return Some(n);
        }
        if (self.pending_aux & AUX_POWER) != 0
            && let Some(p) = extras.power
            && let Ok(n) = p.encode(out_buf)
        {
            self.pending_aux &= !AUX_POWER;
            return Some(n);
        }
        if (self.pending_aux & AUX_LINK) != 0
            && let Some(l) = extras.link
            && let Ok(n) = l.encode(out_buf)
        {
            self.pending_aux &= !AUX_LINK;
            return Some(n);
        }
        if (self.pending_aux & AUX_SENSOR) != 0
            && let Some(s) = extras.sensor
            && let Ok(n) = s.encode(out_buf)
        {
            self.pending_aux &= !AUX_SENSOR;
            return Some(n);
        }
        if (self.pending_aux & AUX_BOOT) != 0
            && let Some(b) = extras.boot
            && let Ok(n) = b.encode(out_buf)
        {
            self.pending_aux &= !AUX_BOOT;
            return Some(n);
        }
        None
    }

    fn try_emit_budget(&mut self, out_buf: &mut [u8]) -> Option<usize> {
        if self.pending_budget
            && let Ok(n) = self.budget.encode(out_buf)
        {
            self.pending_budget = false;
            return Some(n);
        }
        None
    }

    /// Returns `true` when at least one device telemetry frame (faults, stats, auxiliary metrics,
    /// budget, or param snapshot) is queued for emission.
    pub const fn has_pending_frame(&self) -> bool {
        !self.faults.is_empty()
            || self.pending_stats
            || self.pending_aux != 0
            || self.pending_budget
            || self.pending_param_snapshot
    }

    pub const fn budget(&self) -> &PipelineBudget<STAGES> {
        &self.budget
    }

    pub fn budget_mut(&mut self) -> &mut PipelineBudget<STAGES> {
        &mut self.budget
    }

    pub const fn fps(&self) -> &FpsMeter {
        &self.fps
    }

    /// Active or most recently published latency histogram window.
    pub const fn latency(&self) -> &LatencyHist<DEFAULT_HIST_BUCKETS> {
        self.latency.current()
    }

    /// Underlying double-buffered [`RollingLatencyHist`] (exposes `lifetime_max_us()` and window
    /// status).
    pub const fn rolling_latency(&self) -> &RollingLatencyHist<DEFAULT_HIST_BUCKETS> {
        &self.latency
    }

    /// Active or most recently published high-precision [`LogLinearHist`] window when opted in via
    /// [`Self::with_hdr_latency`].
    pub const fn hdr_latency(&self) -> Option<&LogLinearHist<DEFAULT_HDR_OCTAVES>> {
        match &self.hdr_latency {
            Some(hdr) => Some(hdr.current()),
            None => None,
        }
    }

    /// Underlying double-buffered [`RollingLogLinearHist`] when opted in via
    /// [`Self::with_hdr_latency`].
    pub const fn rolling_hdr_latency(&self) -> Option<&RollingLogLinearHist<DEFAULT_HDR_OCTAVES>> {
        self.hdr_latency.as_ref()
    }

    pub const fn cpu_load(&self) -> &CpuLoadMeter {
        &self.cpu_load
    }

    pub const fn scheduler(&self) -> &TelemetryScheduler {
        &self.scheduler
    }

    pub fn scheduler_mut(&mut self) -> &mut TelemetryScheduler {
        &mut self.scheduler
    }

    pub const fn faults(&self) -> &FaultLog<FAULTS> {
        &self.faults
    }

    pub fn faults_mut(&mut self) -> &mut FaultLog<FAULTS> {
        &mut self.faults
    }

    pub const fn drop_count(&self) -> u32 {
        self.drop_count
    }

    /// Resets all meters, fault history, drop counter, and scheduler state.
    pub fn reset(&mut self) {
        self.budget.reset();
        self.fps.reset();
        self.latency.reset();
        if let Some(hdr) = &mut self.hdr_latency {
            hdr.reset();
        }
        self.cpu_load.reset();
        self.scheduler.reset();
        self.faults.reset();
        self.drop_count = 0;
        self.pending_stats = false;
        self.pending_aux = 0;
        self.pending_budget = false;
        self.pending_param_snapshot = self.scheduler.config().emit_params_on_start;
    }
}
