//! Auxiliary telemetry opt-in, runtime toggle, and on-demand request methods for
//! [`super::ChipTelemetry`] (`0x07..=0x11`).

use super::chip_telemetry::ChipTelemetry;
use super::telemetry::{
    AUX_BOOT, AUX_CAMERA, AUX_CAMERA_3A, AUX_COLOR_BLOB, AUX_CYCLE_PROFILE, AUX_DISPLAY, AUX_FLOW,
    AUX_LINK, AUX_MULTI_TAG_POSE, AUX_POSE, AUX_POWER, AUX_POWER_BUDGET, AUX_SAFETY, AUX_SENSOR,
    AUX_STAGE_TIMELINE, AUX_STEREO, AUX_STREAM, AUX_SYS, AUX_VISION, AUX_VO,
};

impl<const STAGES: usize, const FAULTS: usize> ChipTelemetry<STAGES, FAULTS> {
    #[inline]
    fn set_emit_aux(&mut self, bit: u32, enable: bool) {
        if enable {
            self.emit_aux |= bit;
        } else {
            self.emit_aux &= !bit;
            self.pending_aux &= !bit;
        }
    }

    /// Opts into tag `0x07` [`super::SystemMetrics`] scheduling.
    pub const fn with_system_metrics(mut self) -> Self {
        self.emit_aux |= AUX_SYS;
        self
    }
    #[inline]
    pub fn set_emit_system_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_SYS, enable);
    }

    /// Opts into tag `0x08` [`super::StreamInfo`] scheduling.
    pub const fn with_stream_info(mut self) -> Self {
        self.emit_aux |= AUX_STREAM;
        self
    }
    #[inline]
    pub fn set_emit_stream_info(&mut self, enable: bool) {
        self.set_emit_aux(AUX_STREAM, enable);
    }

    /// Opts into tag `0x09` [`super::PowerMetrics`] scheduling.
    pub const fn with_power_metrics(mut self) -> Self {
        self.emit_aux |= AUX_POWER;
        self
    }
    #[inline]
    pub fn set_emit_power_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_POWER, enable);
    }

    /// Opts into tag `0x0A` [`super::LinkMetrics`] scheduling.
    pub const fn with_link_metrics(mut self) -> Self {
        self.emit_aux |= AUX_LINK;
        self
    }
    #[inline]
    pub fn set_emit_link_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_LINK, enable);
    }

    /// Opts into tag `0x0B` [`super::SensorMetrics`] scheduling.
    pub const fn with_sensor_metrics(mut self) -> Self {
        self.emit_aux |= AUX_SENSOR;
        self
    }
    #[inline]
    pub fn set_emit_sensor_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_SENSOR, enable);
    }

    /// Opts into tag `0x0C` [`super::BootMetrics`] scheduling.
    pub const fn with_boot_metrics(mut self) -> Self {
        self.emit_aux |= AUX_BOOT;
        self
    }
    #[inline]
    pub fn set_emit_boot_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_BOOT, enable);
    }

    /// Opts into tag `0x0D` [`super::CameraMetrics`] scheduling.
    pub const fn with_camera_metrics(mut self) -> Self {
        self.emit_aux |= AUX_CAMERA;
        self
    }
    #[inline]
    pub fn set_emit_camera_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_CAMERA, enable);
    }

    /// Opts into tag `0x0E` [`super::VisionMetrics`] scheduling.
    pub const fn with_vision_metrics(mut self) -> Self {
        self.emit_aux |= AUX_VISION;
        self
    }
    #[inline]
    pub fn set_emit_vision_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_VISION, enable);
    }

    /// Opts into tag `0x0F` [`super::StageTimeline`] scheduling.
    pub const fn with_stage_timeline(mut self) -> Self {
        self.emit_aux |= AUX_STAGE_TIMELINE;
        self
    }
    #[inline]
    pub fn set_emit_stage_timeline(&mut self, enable: bool) {
        self.set_emit_aux(AUX_STAGE_TIMELINE, enable);
    }

    /// Opts into tag `0x10` [`super::PoseMetrics`] scheduling.
    pub const fn with_pose_metrics(mut self) -> Self {
        self.emit_aux |= AUX_POSE;
        self
    }
    #[inline]
    pub fn set_emit_pose_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_POSE, enable);
    }

    /// Opts into tag `0x11` [`super::CycleProfile`] scheduling.
    pub const fn with_cycle_profile(mut self) -> Self {
        self.emit_aux |= AUX_CYCLE_PROFILE;
        self
    }
    #[inline]
    pub fn set_emit_cycle_profile(&mut self, enable: bool) {
        self.set_emit_aux(AUX_CYCLE_PROFILE, enable);
    }

    /// Opts into tag `0x12` [`super::FlowMetrics`] scheduling.
    pub const fn with_flow_metrics(mut self) -> Self {
        self.emit_aux |= AUX_FLOW;
        self
    }
    #[inline]
    pub fn set_emit_flow_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_FLOW, enable);
    }

    /// Opts into tag `0x13` [`super::DisplayMetrics`] scheduling.
    pub const fn with_display_metrics(mut self) -> Self {
        self.emit_aux |= AUX_DISPLAY;
        self
    }
    #[inline]
    pub fn set_emit_display_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_DISPLAY, enable);
    }

    /// Opts into tag `0x14` [`super::StereoMetrics`] scheduling.
    pub const fn with_stereo_metrics(mut self) -> Self {
        self.emit_aux |= AUX_STEREO;
        self
    }
    #[inline]
    pub fn set_emit_stereo_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_STEREO, enable);
    }

    /// Opts into tag `0x15` [`super::ColorBlobMetrics`] scheduling.
    pub const fn with_color_blob_metrics(mut self) -> Self {
        self.emit_aux |= AUX_COLOR_BLOB;
        self
    }
    #[inline]
    pub fn set_emit_color_blob_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_COLOR_BLOB, enable);
    }

    /// Opts into tag `0x16` [`super::VisualOdometryMetrics`] scheduling.
    pub const fn with_vo_metrics(mut self) -> Self {
        self.emit_aux |= AUX_VO;
        self
    }
    #[inline]
    pub fn set_emit_vo_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_VO, enable);
    }

    /// Opts into tag `0x17` [`super::Camera3aMetrics`] scheduling.
    pub const fn with_camera_3a_metrics(mut self) -> Self {
        self.emit_aux |= AUX_CAMERA_3A;
        self
    }
    #[inline]
    pub fn set_emit_camera_3a_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_CAMERA_3A, enable);
    }

    /// Opts into tag `0x18` [`super::MultiTagPoseMetrics`] scheduling.
    pub const fn with_multi_tag_pose_metrics(mut self) -> Self {
        self.emit_aux |= AUX_MULTI_TAG_POSE;
        self
    }
    #[inline]
    pub fn set_emit_multi_tag_pose_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_MULTI_TAG_POSE, enable);
    }

    /// Opts into tag `0x19` [`super::SafetyWatchdogMetrics`] scheduling.
    pub const fn with_safety_watchdog_metrics(mut self) -> Self {
        self.emit_aux |= AUX_SAFETY;
        self
    }
    #[inline]
    pub fn set_emit_safety_watchdog_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_SAFETY, enable);
    }

    /// Opts into tag `0x1A` [`super::PowerBudgetMetrics`] scheduling.
    pub const fn with_power_budget_metrics(mut self) -> Self {
        self.emit_aux |= AUX_POWER_BUDGET;
        self
    }
    #[inline]
    pub fn set_emit_power_budget_metrics(&mut self, enable: bool) {
        self.set_emit_aux(AUX_POWER_BUDGET, enable);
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

    /// Queues an immediate `0x0D` `CameraMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_camera_metrics(&mut self) {
        self.pending_aux |= AUX_CAMERA;
    }

    /// Queues an immediate `0x0E` `VisionMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_vision_metrics(&mut self) {
        self.pending_aux |= AUX_VISION;
    }

    /// Queues an immediate `0x0F` `StageTimeline` frame on the next `_extras` poll.
    #[inline]
    pub fn request_stage_timeline(&mut self) {
        self.pending_aux |= AUX_STAGE_TIMELINE;
    }

    /// Queues an immediate `0x10` `PoseMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_pose_metrics(&mut self) {
        self.pending_aux |= AUX_POSE;
    }

    /// Queues an immediate `0x11` `CycleProfile` frame on the next `_extras` poll.
    #[inline]
    pub fn request_cycle_profile(&mut self) {
        self.pending_aux |= AUX_CYCLE_PROFILE;
    }

    /// Queues an immediate `0x12` `FlowMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_flow_metrics(&mut self) {
        self.pending_aux |= AUX_FLOW;
    }

    /// Queues an immediate `0x13` `DisplayMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_display_metrics(&mut self) {
        self.pending_aux |= AUX_DISPLAY;
    }

    /// Queues an immediate `0x14` `StereoMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_stereo_metrics(&mut self) {
        self.pending_aux |= AUX_STEREO;
    }

    /// Queues an immediate `0x15` `ColorBlobMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_color_blob_metrics(&mut self) {
        self.pending_aux |= AUX_COLOR_BLOB;
    }

    /// Queues an immediate `0x16` `VisualOdometryMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_vo_metrics(&mut self) {
        self.pending_aux |= AUX_VO;
    }

    /// Queues an immediate `0x17` `Camera3aMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_camera_3a_metrics(&mut self) {
        self.pending_aux |= AUX_CAMERA_3A;
    }

    /// Queues an immediate `0x18` `MultiTagPoseMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_multi_tag_pose_metrics(&mut self) {
        self.pending_aux |= AUX_MULTI_TAG_POSE;
    }

    /// Queues an immediate `0x19` `SafetyWatchdogMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_safety_watchdog_metrics(&mut self) {
        self.pending_aux |= AUX_SAFETY;
    }

    /// Queues an immediate `0x1A` `PowerBudgetMetrics` frame on the next `_extras` poll.
    #[inline]
    pub fn request_power_budget_metrics(&mut self) {
        self.pending_aux |= AUX_POWER_BUDGET;
    }
}
