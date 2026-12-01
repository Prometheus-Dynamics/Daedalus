//! What generated firmware runs on. No heap.

mod bench;
mod boot;
mod camera;
mod camera_3a;
mod chip_telemetry;
mod chip_telemetry_aux;
mod clock;
mod color_blob;
mod cycle_profile;
mod display;
mod drop_stats;
mod epoch_dispatch;
mod errors;
mod fault_log;
mod flow;
mod governor;
mod health;
mod jitter;
mod link;
mod log_linear_hist;
mod mcu_ae_budget;
mod mcu_alert_engine;
mod mcu_architecture_audit_receipt;
mod mcu_awb_controller;
mod mcu_boot_health;
mod mcu_boot_loop_guard;
mod mcu_boot_selftest;
mod mcu_byte_ring;
mod mcu_cache_perf_monitor;
mod mcu_calib_blob;
mod mcu_calib_drift;
mod mcu_calib_health;
mod mcu_calib_session;
mod mcu_calibration_integrity_monitor;
mod mcu_camera_fault;
mod mcu_camera_frame_integrity;
mod mcu_camera_transport_budget_codec;
mod mcu_camera_transport_budget_monitor;
mod mcu_command_queue;
mod mcu_compute_efficiency_receipt;
mod mcu_config_blob;
mod mcu_coplanar_consensus;
mod mcu_core_balance;
mod mcu_diag_archive;
mod mcu_diag_ring;
mod mcu_discovery_schedule_monitor;
mod mcu_display_pipeline_monitor;
mod mcu_display_subsystem_receipt;
mod mcu_dma_contention;
mod mcu_dsi_display_phy_monitor;
mod mcu_dual_core_barrier_monitor;
mod mcu_exposure_pacer;
mod mcu_exposure_telemetry;
mod mcu_fault_event;
mod mcu_fault_watchdog;
mod mcu_flash_xip_bench_monitor;
mod mcu_fleet_beacons;
mod mcu_fleet_clock;
mod mcu_fleet_executive_rollup;
mod mcu_fleet_peers;
mod mcu_focus_assist;
mod mcu_frame_budget;
mod mcu_frame_budget_governor;
mod mcu_frame_pacer;
mod mcu_frame_pacing_advisor;
mod mcu_full_fleet_health_rollup;
mod mcu_full_node_health_receipt;
mod mcu_health_beacon;
mod mcu_health_rollup;
mod mcu_i2c_bus_health_monitor;
mod mcu_isr_latency_monitor;
mod mcu_latency_guard;
mod mcu_link_health;
mod mcu_media_pipeline_receipt;
mod mcu_memory_bus;
mod mcu_memory_headroom;
mod mcu_memory_pool_profiler;
mod mcu_memory_tier_budget_monitor;
mod mcu_mipi_csi_phy_monitor;
mod mcu_monitors;
mod mcu_multicam_sync;
mod mcu_net_health;
mod mcu_network_stack_monitor;
mod mcu_network_time_sync_monitor;
mod mcu_node_executive_receipt;
mod mcu_nvram_ring;
mod mcu_ops_health_receipt;
mod mcu_ota_rollout;
mod mcu_ota_update_monitor;
mod mcu_pacer_thermal;
mod mcu_peripherals_health_receipt;
mod mcu_pipeline;
mod mcu_pipeline_bank;
mod mcu_pipeline_config;
mod mcu_platform_health_receipt;
mod mcu_pose_stability;
mod mcu_power_rails;
mod mcu_power_thermal_governor;
mod mcu_quad_stability;
mod mcu_relay_link_monitor;
mod mcu_reliability_receipt;
mod mcu_resolution_scaling_codec;
mod mcu_resolution_scaling_monitor;
mod mcu_runtime_audit_receipt;
mod mcu_runtime_supervisor;
mod mcu_sensor_clock_monitor;
mod mcu_sensor_imu_monitor;
mod mcu_sensor_mode_gov;
mod mcu_serial_tunnel;
mod mcu_spi_lcd_dma_monitor;
mod mcu_stage_breakdown;
mod mcu_stage_budget_profiler;
mod mcu_stage_profiler;
mod mcu_stage_snapshot;
mod mcu_storage_flash_monitor;
mod mcu_stream_encoder_monitor;
mod mcu_stream_quality;
mod mcu_stream_rate;
mod mcu_telemetry_bundle;
mod mcu_telemetry_mux;
mod mcu_thermal_headroom_advisor;
mod mcu_thermal_optics;
mod mcu_thermal_power;
mod mcu_touch_ui_latency_monitor;
mod mcu_tunnel_throughput_monitor;
mod mcu_vision_compliance;
mod mcu_vision_end_to_end_receipt;
mod mcu_vision_mode;
mod mcu_vision_orchestrator;
mod mcu_vision_pacing_receipt;
mod mcu_vision_pipeline_budget;
mod mcu_vision_session;
mod mcu_watchdog;
mod mcu_watchdog_reset_monitor;
mod mcu_work_scheduler;
mod memory;
mod metrics;
mod multi_tag_pose;
mod nv_blob;
#[cfg(feature = "chip-params")]
mod param;
mod pose;
mod power;
mod power_budget;
mod profiler;
mod rolling_hist;
mod safety;
mod sample_ring;
#[cfg(feature = "chip-params")]
mod scalar;
mod sensor;
mod slot_ring;
mod stage_timeline;
mod stage_window_profiler;
mod stall;
mod stats;
mod stereo;
mod str_buf;
mod system_metrics;
mod telemetry;
mod throughput;
mod triple_slot;
mod vision;
mod vo;
pub mod web_frame;
mod web_frame_metrics;
pub mod wire;

use daedalus_abi::{FixedError, StepCx};

#[cfg(feature = "chip-params")]
pub use crate::scalar_kind::ScalarKind;
pub use bench::{BenchSummary, DEFAULT_BENCH_BASE_SHIFT, run_bench, run_bench_with_shift};
pub use boot::{BootMetrics, ResetReason};
pub use camera::CameraMetrics;
pub use camera_3a::Camera3aMetrics;
pub use chip_telemetry::{
    ChipTelemetry, DEFAULT_HDR_OCTAVES, DEFAULT_HIST_BUCKETS, DeviceContext, TelemetryExtras,
};
pub use clock::Clock;
pub use color_blob::ColorBlobMetrics;
pub use cycle_profile::{CycleEntry, CycleProfile, MAX_CYCLE_ENTRIES};
pub use daedalus_runner::{FixedQueue as Queue, Overflow, QueueFull};
pub use display::DisplayMetrics;
pub use drop_stats::DropReasonStats;
pub use epoch_dispatch::{EpochDispatch, PollEpoch};
pub use errors::ChipError;
pub use fault_log::{FaultEvent, FaultLog, FaultLogIter};
#[cfg(feature = "alloc")]
pub use fault_log::{FaultLogReport, decode_fault_log};
pub use flow::FlowMetrics;
pub use governor::{GovernorConfig, GovernorDecision, GovernorState, ThermalGovernor};
pub use health::{DeadlinePacer, HealthMonitor};
pub use jitter::JitterTracker;
pub use link::LinkMetrics;
pub use log_linear_hist::{LogLinearHist, RollingLogLinearHist, SUB_BUCKETS_PER_OCTAVE};
pub use mcu_monitors::*;
pub use memory::MemoryBreakdown;
pub use metrics::{
    BudgetStatus, FrameTimer, PipelineBudget, PipelineRunner, STAGE_STAT_WIRE_LEN, StageClock,
    StageMetrics, StageStat,
};
#[cfg(feature = "alloc")]
pub use metrics::{
    PipelineBudgetReport, StageMetricsReport, decode_pipeline_budget, decode_stage_metrics,
};
pub use multi_tag_pose::MultiTagPoseMetrics;
pub use nv_blob::{
    NV_BLOB_HEADER_LEN, NV_BLOB_MAGIC, NV_BLOB_OVERHEAD, NV_BLOB_TRAILER_LEN, NV_BLOB_VERSION,
    crc32c, crc32c_update,
};
#[cfg(feature = "chip-params")]
pub use nv_blob::{NvBlobError, param_schema_hash};
#[cfg(feature = "chip-params")]
pub use param::{
    PARAM_ENTRY_MAX_LEN, PARAM_FRAME_HEADER_LEN, ParamError, ParamFrameKind, ParamSpec, ParamTable,
    ParamUpdate, Tunable, checked, encode_param_frame,
};
pub use pose::PoseMetrics;
pub use power::{EnergyMeter, PowerMetrics};
pub use power_budget::PowerBudgetMetrics;
pub use profiler::{PipelineProfiler, StageBreakdownEntry};
pub use rolling_hist::RollingLatencyHist;
pub use safety::SafetyWatchdogMetrics;
pub use sample_ring::{SampleRing, SampleRingIter, SampleValue, SparklineRing};
#[cfg(feature = "chip-params")]
pub use scalar::{Scalar, ScalarType};
pub use sensor::SensorMetrics;
pub use slot_ring::SlotRing;
pub use stage_timeline::{StageId, StageSample, StageTimeline};
pub use stage_window_profiler::{StageWindow, StageWindowStats, WindowStageProfiler};
pub use stall::{StallDetector, StallReport};
pub use stats::{
    CpuLoadMeter, DeviceStats, FpsMeter, LatencyHist, PerfTier, period_us_to_fps_x10,
    ratio_to_permille,
};
pub use stereo::StereoMetrics;
pub use str_buf::StrBuf;
pub use system_metrics::{CoreLoadTracker, StreamInfo, SystemMetrics};
pub use telemetry::{TelemetryConfig, TelemetryDue, TelemetryScheduler};
pub use throughput::{ThroughputMeter, format_rate_bps, rate_per_sec_from_us};
pub use triple_slot::{TripleReader, TripleSlot, TripleWriter};
pub use vision::VisionMetrics;
pub use vo::VisualOdometryMetrics;

/// Pushes to edge `edge`.
#[inline]
pub fn push<T: Copy, const N: usize>(
    queue: &mut Queue<T, N>,
    value: T,
    overflow: Overflow,
    edge: u16,
) -> Result<(), ChipError> {
    queue
        .push(value, overflow)
        .map_err(|_| ChipError::QueueFull { edge })
}

/// The error a failed node returns from a tick.
#[inline]
pub fn node_error<E: FixedError>(node: u16, error: &E) -> ChipError {
    ChipError::Node {
        node,
        code: error.code(),
    }
}

/// The context of a tick at time `now_ns`.
#[inline]
pub fn context(now_ns: u64) -> StepCx {
    let mut cx = StepCx::new();
    cx.now_ns = now_ns;
    cx
}
