//! Zero-alloc dirty-tracked telemetry emission scheduler for bare-metal frame loops.
//!
//! Decides per frame whether to emit a `0x02` [`super::PipelineBudget`] report (every `K` frames
//! and/or immediately on budget overrun) and a `0x03` parameter snapshot (only when parameters
//! changed or on an optional heartbeat cadence), keeping serial/network bandwidth minimal.

use super::boot::BootMetrics;
use super::camera::CameraMetrics;
use super::camera_3a::Camera3aMetrics;
use super::color_blob::ColorBlobMetrics;
use super::cycle_profile::CycleProfile;
use super::display::DisplayMetrics;
use super::flow::FlowMetrics;
use super::link::LinkMetrics;
use super::metrics::BudgetStatus;
use super::multi_tag_pose::MultiTagPoseMetrics;
use super::pose::PoseMetrics;
use super::power::PowerMetrics;
use super::power_budget::PowerBudgetMetrics;
use super::safety::SafetyWatchdogMetrics;
use super::sensor::SensorMetrics;
use super::stage_timeline::StageTimeline;
use super::stats::DeviceStats;
use super::stereo::StereoMetrics;
use super::system_metrics::{StreamInfo, SystemMetrics};
use super::vision::VisionMetrics;
use super::vo::VisualOdometryMetrics;

/// Cadence and trigger configuration for [`TelemetryScheduler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TelemetryConfig {
    /// Emit a `0x02` `PipelineBudget` report every `budget_every_frames` frames (`0` disables
    /// periodic emission).
    pub budget_every_frames: u32,
    /// Emit a `0x02` `PipelineBudget` report immediately whenever a frame overruns its budget.
    pub emit_budget_on_overrun: bool,
    /// Emit a `0x03` parameter snapshot every `param_heartbeat_frames` frames even when no
    /// parameter changed (`0` disables heartbeat — emit only on dirty).
    pub param_heartbeat_frames: u32,
    /// Emit an initial `0x03` parameter snapshot on the first frame so a host learns defaults.
    pub emit_params_on_start: bool,
}

impl TelemetryConfig {
    /// Periodic budget every `budget_every_frames` frames (plus immediate overrun reports) and
    /// dirty-tracked param snapshots with an optional heartbeat (`0` = dirty-only).
    pub const fn new(budget_every_frames: u32, param_heartbeat_frames: u32) -> Self {
        Self {
            budget_every_frames,
            emit_budget_on_overrun: true,
            param_heartbeat_frames,
            emit_params_on_start: true,
        }
    }
}

/// Per-frame emission decision returned by [`TelemetryScheduler::on_frame`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct TelemetryDue {
    /// Encode and publish a `0x02` `PipelineBudget` report this frame.
    pub budget: bool,
    /// Encode and publish a `0x03` parameter snapshot this frame.
    pub params: bool,
}

impl TelemetryDue {
    pub const NONE: Self = Self {
        budget: false,
        params: false,
    };

    pub const fn any(self) -> bool {
        self.budget || self.params
    }
}

/// Zero-alloc dirty-tracked scheduler deciding when to emit `0x02` budget and `0x03` parameter
/// telemetry frames in a bare-metal loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TelemetryScheduler {
    config: TelemetryConfig,
    frames_since_budget: u32,
    frames_since_params: u32,
    params_dirty: bool,
    budget_dirty: bool,
}

impl TelemetryScheduler {
    /// Creates a scheduler with `config`. `const fn` so it can sit directly in a `static`.
    pub const fn new(config: TelemetryConfig) -> Self {
        Self {
            config,
            frames_since_budget: 0,
            frames_since_params: 0,
            params_dirty: config.emit_params_on_start,
            budget_dirty: false,
        }
    }

    /// Creates a scheduler with periodic budget every `budget_every_frames` frames (plus overrun
    /// triggers) and dirty-tracked param snapshots with optional `param_heartbeat_frames` cadence.
    pub const fn with_cadence(budget_every_frames: u32, param_heartbeat_frames: u32) -> Self {
        Self::new(TelemetryConfig::new(
            budget_every_frames,
            param_heartbeat_frames,
        ))
    }

    pub const fn config(&self) -> TelemetryConfig {
        self.config
    }

    pub fn set_config(&mut self, config: TelemetryConfig) {
        self.config = config;
    }

    /// Marks parameters dirty so the next [`Self::on_frame`] schedules a `0x03` snapshot.
    #[inline]
    pub fn mark_params_dirty(&mut self) {
        self.params_dirty = true;
    }

    /// Marks budget telemetry dirty (for example to retry after a full TX buffer).
    #[inline]
    pub fn mark_budget_dirty(&mut self) {
        self.budget_dirty = true;
    }

    /// Re-queues any reports in `failed` for retry on the next frame (e.g. if TX was full).
    #[inline]
    pub fn retry(&mut self, failed: TelemetryDue) {
        if failed.budget {
            self.budget_dirty = true;
        }
        if failed.params {
            self.params_dirty = true;
        }
    }

    pub const fn is_params_dirty(&self) -> bool {
        self.params_dirty
    }

    /// Advances frame counters and returns which telemetry frames should be emitted now.
    #[inline]
    pub fn on_frame(&mut self, status: BudgetStatus) -> TelemetryDue {
        self.frames_since_budget = self.frames_since_budget.saturating_add(1);
        self.frames_since_params = self.frames_since_params.saturating_add(1);

        let budget = self.budget_dirty
            || (self.config.emit_budget_on_overrun && status.is_overrun())
            || (self.config.budget_every_frames > 0
                && self.frames_since_budget >= self.config.budget_every_frames);

        let params = self.params_dirty
            || (self.config.param_heartbeat_frames > 0
                && self.frames_since_params >= self.config.param_heartbeat_frames);

        if budget {
            self.budget_dirty = false;
            self.frames_since_budget = 0;
        }
        if params {
            self.params_dirty = false;
            self.frames_since_params = 0;
        }

        TelemetryDue { budget, params }
    }

    /// Resets frame counters and restores initial dirty flags from `config`.
    pub fn reset(&mut self) {
        self.frames_since_budget = 0;
        self.frames_since_params = 0;
        self.params_dirty = self.config.emit_params_on_start;
        self.budget_dirty = false;
    }
}

/// System metadata snapshot supplied by firmware when building [`DeviceStats`] (`0x05`) or HUD
/// lines without coupling [`super::ChipTelemetry`] to board-specific HALs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DeviceContext {
    /// Used heap memory in bytes (`0` on heapless firmware).
    pub heap_used_bytes: u32,
    /// Free heap memory in bytes (`0` when unknown).
    pub heap_free_bytes: u32,
    /// Device uptime in seconds.
    pub uptime_s: u32,
    /// Die or board temperature in tenths of degrees Celsius ([`DeviceStats::TEMP_NA`] = N/A).
    pub temp_c_x10: i16,
    /// Active CPU frequency in MHz (`0` when unknown).
    pub cpu_mhz: u16,
    /// Active processing core count (`1` for single-core, `2` for dual-core, etc.).
    pub active_cores: u8,
}

impl Default for DeviceContext {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl DeviceContext {
    /// Default system context (`0` heap, `0 s` uptime, [`DeviceStats::TEMP_NA`], `1` active core).
    pub const EMPTY: Self = Self {
        heap_used_bytes: 0,
        heap_free_bytes: 0,
        uptime_s: 0,
        temp_c_x10: DeviceStats::TEMP_NA,
        cpu_mhz: 0,
        active_cores: 1,
    };
}

pub(crate) const AUX_SYS: u32 = 1 << 0;
pub(crate) const AUX_STREAM: u32 = 1 << 1;
pub(crate) const AUX_POWER: u32 = 1 << 2;
pub(crate) const AUX_LINK: u32 = 1 << 3;
pub(crate) const AUX_SENSOR: u32 = 1 << 4;
pub(crate) const AUX_BOOT: u32 = 1 << 5;
pub(crate) const AUX_CAMERA: u32 = 1 << 6;
pub(crate) const AUX_VISION: u32 = 1 << 7;
pub(crate) const AUX_STAGE_TIMELINE: u32 = 1 << 8;
pub(crate) const AUX_POSE: u32 = 1 << 9;
pub(crate) const AUX_CYCLE_PROFILE: u32 = 1 << 10;
pub(crate) const AUX_FLOW: u32 = 1 << 11;
pub(crate) const AUX_DISPLAY: u32 = 1 << 12;
pub(crate) const AUX_STEREO: u32 = 1 << 13;
pub(crate) const AUX_COLOR_BLOB: u32 = 1 << 14;
pub(crate) const AUX_VO: u32 = 1 << 15;
pub(crate) const AUX_CAMERA_3A: u32 = 1 << 16;
pub(crate) const AUX_MULTI_TAG_POSE: u32 = 1 << 17;
pub(crate) const AUX_SAFETY: u32 = 1 << 18;
pub(crate) const AUX_POWER_BUDGET: u32 = 1 << 19;

/// Optional auxiliary telemetry snapshots (`0x07` [`SystemMetrics`], `0x08` [`StreamInfo`],
/// `0x09` [`PowerMetrics`], `0x0A` [`LinkMetrics`], `0x0B` [`SensorMetrics`], `0x0C`
/// [`BootMetrics`], `0x0D` [`CameraMetrics`], `0x0E` [`VisionMetrics`], `0x0F` [`StageTimeline`],
/// `0x10` [`PoseMetrics`], `0x11` [`CycleProfile`], `0x12` [`FlowMetrics`], `0x13`
/// [`DisplayMetrics`], `0x14` [`StereoMetrics`], `0x15` [`ColorBlobMetrics`], `0x16`
/// [`VisualOdometryMetrics`], `0x17` [`Camera3aMetrics`], `0x18` [`MultiTagPoseMetrics`], `0x19`
/// [`SafetyWatchdogMetrics`], `0x1A` [`PowerBudgetMetrics`]) passed to
/// [`super::ChipTelemetry::poll_next_device_frame_extras`] and
/// [`super::ChipTelemetry::poll_next_wire_frame_extras`].
#[derive(Clone, Copy, Debug, Default)]
pub struct TelemetryExtras<'a> {
    pub system: Option<&'a SystemMetrics>,
    pub stream: Option<&'a StreamInfo>,
    pub power: Option<&'a PowerMetrics>,
    pub link: Option<&'a LinkMetrics>,
    pub sensor: Option<&'a SensorMetrics>,
    pub boot: Option<&'a BootMetrics>,
    pub camera: Option<&'a CameraMetrics>,
    pub vision: Option<&'a VisionMetrics>,
    pub stage_timeline: Option<&'a StageTimeline>,
    pub pose: Option<&'a PoseMetrics>,
    pub cycle_profile: Option<&'a CycleProfile>,
    pub flow: Option<&'a FlowMetrics>,
    pub display: Option<&'a DisplayMetrics>,
    pub stereo: Option<&'a StereoMetrics>,
    pub color_blob: Option<&'a ColorBlobMetrics>,
    pub vo: Option<&'a VisualOdometryMetrics>,
    pub camera_3a: Option<&'a Camera3aMetrics>,
    pub multi_tag_pose: Option<&'a MultiTagPoseMetrics>,
    pub safety: Option<&'a SafetyWatchdogMetrics>,
    pub power_budget: Option<&'a PowerBudgetMetrics>,
}

impl<'a> TelemetryExtras<'a> {
    pub const EMPTY: Self = Self {
        system: None,
        stream: None,
        power: None,
        link: None,
        sensor: None,
        boot: None,
        camera: None,
        vision: None,
        stage_timeline: None,
        pose: None,
        cycle_profile: None,
        flow: None,
        display: None,
        stereo: None,
        color_blob: None,
        vo: None,
        camera_3a: None,
        multi_tag_pose: None,
        safety: None,
        power_budget: None,
    };

    pub const fn with_system(mut self, system: &'a SystemMetrics) -> Self {
        self.system = Some(system);
        self
    }

    pub const fn with_stream(mut self, stream: &'a StreamInfo) -> Self {
        self.stream = Some(stream);
        self
    }

    pub const fn with_power(mut self, power: &'a PowerMetrics) -> Self {
        self.power = Some(power);
        self
    }

    pub const fn with_link(mut self, link: &'a LinkMetrics) -> Self {
        self.link = Some(link);
        self
    }

    pub const fn with_sensor(mut self, sensor: &'a SensorMetrics) -> Self {
        self.sensor = Some(sensor);
        self
    }

    pub const fn with_boot(mut self, boot: &'a BootMetrics) -> Self {
        self.boot = Some(boot);
        self
    }

    pub const fn with_camera(mut self, camera: &'a CameraMetrics) -> Self {
        self.camera = Some(camera);
        self
    }

    pub const fn with_vision(mut self, vision: &'a VisionMetrics) -> Self {
        self.vision = Some(vision);
        self
    }

    pub const fn with_stage_timeline(mut self, stage_timeline: &'a StageTimeline) -> Self {
        self.stage_timeline = Some(stage_timeline);
        self
    }

    pub const fn with_pose(mut self, pose: &'a PoseMetrics) -> Self {
        self.pose = Some(pose);
        self
    }

    pub const fn with_cycle_profile(mut self, cycle_profile: &'a CycleProfile) -> Self {
        self.cycle_profile = Some(cycle_profile);
        self
    }

    pub const fn with_flow(mut self, flow: &'a FlowMetrics) -> Self {
        self.flow = Some(flow);
        self
    }

    pub const fn with_display(mut self, display: &'a DisplayMetrics) -> Self {
        self.display = Some(display);
        self
    }

    pub const fn with_stereo(mut self, stereo: &'a StereoMetrics) -> Self {
        self.stereo = Some(stereo);
        self
    }

    pub const fn with_color_blob(mut self, color_blob: &'a ColorBlobMetrics) -> Self {
        self.color_blob = Some(color_blob);
        self
    }

    pub const fn with_vo(mut self, vo: &'a VisualOdometryMetrics) -> Self {
        self.vo = Some(vo);
        self
    }

    pub const fn with_camera_3a(mut self, camera_3a: &'a Camera3aMetrics) -> Self {
        self.camera_3a = Some(camera_3a);
        self
    }

    pub const fn with_multi_tag_pose(mut self, multi_tag_pose: &'a MultiTagPoseMetrics) -> Self {
        self.multi_tag_pose = Some(multi_tag_pose);
        self
    }

    pub const fn with_safety(mut self, safety: &'a SafetyWatchdogMetrics) -> Self {
        self.safety = Some(safety);
        self
    }

    pub const fn with_power_budget(mut self, power_budget: &'a PowerBudgetMetrics) -> Self {
        self.power_budget = Some(power_budget);
        self
    }

    pub(crate) fn encode_next(&self, pending_aux: &mut u32, out_buf: &mut [u8]) -> Option<usize> {
        if (*pending_aux & AUX_SYS) != 0
            && let Some(m) = self.system
            && let Ok(n) = m.encode(out_buf)
        {
            *pending_aux &= !AUX_SYS;
            return Some(n);
        }
        if (*pending_aux & AUX_STREAM) != 0
            && let Some(s) = self.stream
            && let Ok(n) = s.encode(out_buf)
        {
            *pending_aux &= !AUX_STREAM;
            return Some(n);
        }
        if (*pending_aux & AUX_POWER) != 0
            && let Some(p) = self.power
            && let Ok(n) = p.encode(out_buf)
        {
            *pending_aux &= !AUX_POWER;
            return Some(n);
        }
        if (*pending_aux & AUX_LINK) != 0
            && let Some(l) = self.link
            && let Ok(n) = l.encode(out_buf)
        {
            *pending_aux &= !AUX_LINK;
            return Some(n);
        }
        if (*pending_aux & AUX_SENSOR) != 0
            && let Some(s) = self.sensor
            && let Ok(n) = s.encode(out_buf)
        {
            *pending_aux &= !AUX_SENSOR;
            return Some(n);
        }
        if (*pending_aux & AUX_BOOT) != 0
            && let Some(b) = self.boot
            && let Ok(n) = b.encode(out_buf)
        {
            *pending_aux &= !AUX_BOOT;
            return Some(n);
        }
        if (*pending_aux & AUX_CAMERA) != 0
            && let Some(c) = self.camera
            && let Ok(n) = c.encode(out_buf)
        {
            *pending_aux &= !AUX_CAMERA;
            return Some(n);
        }
        if (*pending_aux & AUX_VISION) != 0
            && let Some(v) = self.vision
            && let Ok(n) = v.encode(out_buf)
        {
            *pending_aux &= !AUX_VISION;
            return Some(n);
        }
        if (*pending_aux & AUX_STAGE_TIMELINE) != 0
            && let Some(t) = self.stage_timeline
            && let Ok(n) = t.encode(out_buf)
        {
            *pending_aux &= !AUX_STAGE_TIMELINE;
            return Some(n);
        }
        if (*pending_aux & AUX_POSE) != 0
            && let Some(p) = self.pose
            && let Ok(n) = p.encode(out_buf)
        {
            *pending_aux &= !AUX_POSE;
            return Some(n);
        }
        if (*pending_aux & AUX_CYCLE_PROFILE) != 0
            && let Some(c) = self.cycle_profile
            && let Ok(n) = c.encode(out_buf)
        {
            *pending_aux &= !AUX_CYCLE_PROFILE;
            return Some(n);
        }
        if (*pending_aux & AUX_FLOW) != 0
            && let Some(f) = self.flow
            && let Ok(n) = f.encode(out_buf)
        {
            *pending_aux &= !AUX_FLOW;
            return Some(n);
        }
        if (*pending_aux & AUX_DISPLAY) != 0
            && let Some(d) = self.display
            && let Ok(n) = d.encode(out_buf)
        {
            *pending_aux &= !AUX_DISPLAY;
            return Some(n);
        }
        if (*pending_aux & AUX_STEREO) != 0
            && let Some(s) = self.stereo
            && let Ok(n) = s.encode(out_buf)
        {
            *pending_aux &= !AUX_STEREO;
            return Some(n);
        }
        if (*pending_aux & AUX_COLOR_BLOB) != 0
            && let Some(c) = self.color_blob
            && let Ok(n) = c.encode(out_buf)
        {
            *pending_aux &= !AUX_COLOR_BLOB;
            return Some(n);
        }
        if (*pending_aux & AUX_VO) != 0
            && let Some(v) = self.vo
            && let Ok(n) = v.encode(out_buf)
        {
            *pending_aux &= !AUX_VO;
            return Some(n);
        }
        if (*pending_aux & AUX_CAMERA_3A) != 0
            && let Some(c) = self.camera_3a
            && let Ok(n) = c.encode(out_buf)
        {
            *pending_aux &= !AUX_CAMERA_3A;
            return Some(n);
        }
        if (*pending_aux & AUX_MULTI_TAG_POSE) != 0
            && let Some(m) = self.multi_tag_pose
            && let Ok(n) = m.encode(out_buf)
        {
            *pending_aux &= !AUX_MULTI_TAG_POSE;
            return Some(n);
        }
        if (*pending_aux & AUX_SAFETY) != 0
            && let Some(s) = self.safety
            && let Ok(n) = s.encode(out_buf)
        {
            *pending_aux &= !AUX_SAFETY;
            return Some(n);
        }
        if (*pending_aux & AUX_POWER_BUDGET) != 0
            && let Some(p) = self.power_budget
            && let Ok(n) = p.encode(out_buf)
        {
            *pending_aux &= !AUX_POWER_BUDGET;
            return Some(n);
        }
        None
    }
}
