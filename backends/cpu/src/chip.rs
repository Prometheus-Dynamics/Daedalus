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
mod mcu_command_queue;
mod mcu_config_blob;
mod mcu_coplanar_consensus;
mod mcu_core_balance;
mod mcu_diag_archive;
mod mcu_diag_ring;
mod mcu_discovery_schedule_monitor;
mod mcu_display_pipeline_monitor;
mod mcu_dma_contention;
mod mcu_exposure_pacer;
mod mcu_exposure_telemetry;
mod mcu_fault_event;
mod mcu_fault_watchdog;
mod mcu_fleet_beacons;
mod mcu_fleet_clock;
mod mcu_fleet_executive_rollup;
mod mcu_fleet_peers;
mod mcu_focus_assist;
mod mcu_frame_budget;
mod mcu_frame_budget_governor;
mod mcu_frame_pacer;
mod mcu_health_beacon;
mod mcu_health_rollup;
mod mcu_isr_latency_monitor;
mod mcu_latency_guard;
mod mcu_link_health;
mod mcu_media_pipeline_receipt;
mod mcu_memory_bus;
mod mcu_memory_headroom;
mod mcu_memory_pool_profiler;
mod mcu_multicam_sync;
mod mcu_net_health;
mod mcu_network_time_sync_monitor;
mod mcu_node_executive_receipt;
mod mcu_nvram_ring;
mod mcu_ota_rollout;
mod mcu_pacer_thermal;
mod mcu_pipeline;
mod mcu_pipeline_bank;
mod mcu_pipeline_config;
mod mcu_platform_health_receipt;
mod mcu_pose_stability;
mod mcu_power_rails;
mod mcu_quad_stability;
mod mcu_relay_link_monitor;
mod mcu_runtime_audit_receipt;
mod mcu_runtime_supervisor;
mod mcu_sensor_clock_monitor;
mod mcu_sensor_mode_gov;
mod mcu_serial_tunnel;
mod mcu_stage_breakdown;
mod mcu_stage_profiler;
mod mcu_stage_snapshot;
mod mcu_stream_encoder_monitor;
mod mcu_stream_quality;
mod mcu_stream_rate;
mod mcu_telemetry_bundle;
mod mcu_telemetry_mux;
mod mcu_thermal_optics;
mod mcu_thermal_power;
mod mcu_tunnel_throughput_monitor;
mod mcu_vision_compliance;
mod mcu_vision_mode;
mod mcu_vision_orchestrator;
mod mcu_vision_pipeline_budget;
mod mcu_vision_session;
mod mcu_watchdog;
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
pub use mcu_ae_budget::{
    AE_UNITY_Q8, AeBudgetCommand, AeBudgetConfig, AeBudgetDistStats, AeBudgetSnapshot,
    AeBudgetState, AeMeterSample, BANDING_50HZ_HALF_CYCLE_US, BANDING_60HZ_HALF_CYCLE_US,
    DEFAULT_AE_BUDGET_OCTAVES, DEFAULT_AE_BUDGET_WINDOW, McuBudgetCappedAeController,
    mul_q8_round_u32, ratio_q8_u32, write_ae_budget_json,
};
pub use mcu_alert_engine::{
    ActiveAlert, AlertCode, AlertPolicyConfig, AlertSeverity, AlertSubsystem, AlertSummary,
    DEFAULT_MAX_ALERTS, McuDiagnosticAlertEngine, evaluate_diagnostics_bundle, write_alerts_json,
};
pub use mcu_awb_controller::{
    AWB_CCT_CEILING_KELVIN, AWB_CCT_FLOOR_KELVIN, AWB_GAIN_Q8_HW_CEILING, AWB_GAIN_Q8_UNIT,
    AWB_PRESET_DAYLIGHT_Q8, AWB_PRESET_FLUORESCENT_Q8, AWB_PRESET_TUNGSTEN_Q8, AwbCommand,
    AwbConfig, AwbMode, McuAwbGainController, estimate_cct_kelvin, write_awb_json,
};
pub use mcu_boot_health::{
    BootDecision, BootHealthAbSelection, BootHealthBlobError, BootResetReason, BootSlotState,
    DEFAULT_MAX_BOOT_ATTEMPTS, DEFAULT_STABLE_FRAMES_REQUIRED, MCU_BOOT_HEALTH_LEN,
    MCU_BOOT_HEALTH_MAGIC, MCU_BOOT_HEALTH_PAYLOAD_LEN, MCU_BOOT_HEALTH_VERSION,
    McuBootHealthAbStore, McuBootHealthBlob, McuBootHealthGuard, write_boot_health_json,
};
pub use mcu_boot_loop_guard::{
    BOOT_LOOP_MAGIC, BOOT_LOOP_RECORD_LEN, BOOT_LOOP_VERSION, BootLoopAction, BootLoopConfig,
    BootLoopError, BootLoopSnapshot, BootLoopState, DEFAULT_HALT_DIAGNOSTIC_STREAK,
    DEFAULT_HEALTHY_UPTIME_S, DEFAULT_ROLLBACK_OTA_STREAK, DEFAULT_SAFE_MODE_STREAK,
    McuBootLoopGuard, ResetCause, write_boot_loop_json,
};
pub use mcu_boot_selftest::{
    BootReadiness, BootSelfTestSnapshot, DEFAULT_BOOT_SELFTEST_CHECKS, McuBootSelfTestLedger,
    SELFTEST_TAG_LEN, SelfTestError, SelfTestOutcome, SelfTestRecord, sanitize_selftest_tag,
    sanitize_selftest_tag_bytes, write_boot_selftest_json,
};
pub use mcu_byte_ring::{McuAtomicByteRing, McuRingStats, write_ring_stats_json};
pub use mcu_cache_perf_monitor::{
    CacheDistStats, CachePerfConfig, CachePerfCounts, CachePerfOutcome, CachePerfSample,
    CachePerfSnapshot, CachePerfVerdict, DEFAULT_CACHE_PERF_OCTAVES, DEFAULT_CACHE_PERF_WINDOW,
    DEFAULT_CACHE_SAT_L1D_PERMILLE, DEFAULT_CACHE_SAT_L1I_PERMILLE, DEFAULT_CACHE_SAT_STALL_P99_US,
    DEFAULT_CACHE_THRASH_L1D_PERMILLE, DEFAULT_CACHE_THRASH_L1I_PERMILLE,
    DEFAULT_CACHE_THRASH_STALL_P99_US, McuCachePerfMonitor, write_cache_perf_health_json,
};
pub use mcu_calib_blob::{
    CalibrationAbSelection, CalibrationBlobError, CalibrationSource, MCU_CALIB_BLOB_LEN,
    MCU_CALIB_BLOB_MAGIC, MCU_CALIB_BLOB_PAYLOAD_LEN, MCU_CALIB_BLOB_VERSION,
    McuCalibrationAbStore, McuCalibrationBlob, McuCameraExtrinsics, QUAT_Q15_NORM_SQ_MAX,
    QUAT_Q15_NORM_SQ_MIN, validate_calibration, write_calibration_json,
};
pub use mcu_calib_drift::{
    CalibDriftConfig, CalibDriftCounts, CalibDriftDistStats, CalibDriftLastFrame,
    CalibDriftOutcome, CalibDriftSample, CalibDriftSnapshot, CalibrationHealth,
    DEFAULT_CALIB_DRIFT_OCTAVES, DEFAULT_CALIB_DRIFT_WINDOW, DEFAULT_DRIFTING_PERMILLE,
    DEFAULT_DRIFTING_POSE_FLIPS, DEFAULT_DRIFTING_REPROJ_P99_MPX, DEFAULT_HIGH_REPROJ_MPX,
    DEFAULT_RECALIBRATE_DRIFT_PERMILLE, DEFAULT_RECALIBRATE_POSE_FLIPS,
    DEFAULT_RECALIBRATE_REPROJ_P99_MPX, McuCalibrationDriftMonitor, focal_drift_permille,
    write_calib_drift_json,
};
pub use mcu_calib_health::{
    CalibHealthState, DEFAULT_CALIB_HEALTH_WINDOW, DEFAULT_COMMIT_SAMPLES, DEFAULT_DRIFT_DEBOUNCE,
    DEFAULT_MAX_DRIFT_PERMILLE, DEFAULT_MAX_REPROJ_MILLI_PX, DEFAULT_MAX_SPREAD_PERMILLE,
    FX_X10_LOWER_BOUND, FX_X10_UPPER_BOUND, McuCalibHealthConfig, McuCalibHealthMonitor,
    McuCalibHealthSummary, write_calib_health_json,
};
pub use mcu_calib_session::{
    CALIB_GRID_CELLS, CALIB_GRID_COLS, CALIB_GRID_ROWS, CALIB_SCALE_ALL, CALIB_SCALE_FAR,
    CALIB_SCALE_MID, CALIB_SCALE_NEAR, CALIB_TILT_ALL, CALIB_TILT_PITCH_NEG, CALIB_TILT_PITCH_POS,
    CALIB_TILT_YAW_NEG, CALIB_TILT_YAW_POS, CalibCaptureDecision, CalibObservation,
    CalibRejectReason, CalibSessionConfig, CalibSessionSnapshot, McuSensorCalibSession,
    write_calib_session_json,
};
pub use mcu_calibration_integrity_monitor::{
    CALIB_INTEGRITY_COVERAGE_MASK, CALIB_INTEGRITY_GRID_CELLS, CALIB_INTEGRITY_GRID_COLS,
    CALIB_INTEGRITY_GRID_ROWS, CalibIntegrityConfig, CalibIntegrityDistStats, CalibIntegritySample,
    CalibIntegritySnapshot, CalibIntegrityVerdict, DEFAULT_CALIB_BASELINE_FX_X100,
    DEFAULT_CALIB_BASELINE_FY_X100, DEFAULT_CALIB_COVERAGE_PERMILLE,
    DEFAULT_CALIB_INTEGRITY_OCTAVES, DEFAULT_CALIB_INTEGRITY_WINDOW, DEFAULT_CALIB_SAMPLES_TARGET,
    DEFAULT_CONVERGING_FOCAL_PERMILLE, DEFAULT_CONVERGING_OUTLIER_PERMILLE,
    DEFAULT_CONVERGING_REPROJ_P99_X100, DEFAULT_DRIFT_ALERT_FOCAL_PERMILLE,
    DEFAULT_DRIFT_ALERT_OUTLIER_PERMILLE, DEFAULT_DRIFT_ALERT_REPROJ_P99_X100,
    DEFAULT_OUTLIER_EVAL_FLOOR, McuCalibrationIntegrityMonitor, calib_grid_cell_bit,
    write_calibration_integrity_json,
};
pub use mcu_camera_fault::{
    CAM_FAULT_BLANK_ZERO, CAM_FAULT_BUS_UNDERRUN, CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_FIFO_OVERFLOW,
    CAM_FAULT_FLAT_CONSTANT, CAM_FAULT_GREEN_STALL, CAM_FAULT_MASK_ALL, CAM_FAULT_STATIC_BARS,
    CameraFaultConfig, CameraFaultOutcome, CameraFaultSnapshot, CameraFaultState,
    CameraRecoveryAction, DEFAULT_CAMERA_FAULT_WINDOW, DEFAULT_CAMERA_INITIAL_BACKOFF_US,
    MAX_CAMERA_BACKOFF_US, McuCameraFaultDetector, write_fault_json,
};
pub use mcu_camera_frame_integrity::{
    CameraFrameIntegrityConfig, CameraFrameIntegrityOutcome, CameraFrameIntegritySample,
    CameraFrameIntegritySnapshot, CameraIntegrityCounts, CameraJitterDistStats,
    DEFAULT_CAMERA_INTEGRITY_OCTAVES, DEFAULT_CAMERA_INTEGRITY_WINDOW,
    DEFAULT_CAMERA_TARGET_PERIOD_US, DEFAULT_DEGRADED_CRC_RATE_PERMILLE,
    DEFAULT_DEGRADED_DMA_UNDERRUNS, DEFAULT_DEGRADED_DROP_RATE_PERMILLE,
    DEFAULT_DEGRADED_JITTER_P99_US, DEFAULT_DEGRADED_SOF_SKIPS, DEFAULT_DEGRADED_STALE_FRAMES,
    DEFAULT_FAULTED_CRC_RATE_PERMILLE, DEFAULT_FAULTED_DMA_UNDERRUNS,
    DEFAULT_FAULTED_DROP_RATE_PERMILLE, DEFAULT_FAULTED_JITTER_P99_US, DEFAULT_FAULTED_SOF_SKIPS,
    DEFAULT_FAULTED_STALE_FRAMES, IntegrityVerdict, McuCameraFrameIntegrityMonitor,
    write_camera_frame_integrity_json,
};
pub use mcu_command_queue::{
    CmdAckStatus, CmdEnqueueOutcome, CmdEnqueuePolicy, CommandQueueSnapshot, ControlCmdKind,
    DEFAULT_CMD_ACK_WINDOW, DEFAULT_CMD_QUEUE_CAP, McuCommandAck, McuCommandQueue,
    McuControlCommand, write_command_queue_json,
};
pub use mcu_config_blob::{
    ConfigAbSelection, ConfigBlobError, ConfigSlot, MCU_CONFIG_BLOB_LEN, MCU_CONFIG_BLOB_MAGIC,
    MCU_CONFIG_BLOB_PAYLOAD_LEN, MCU_CONFIG_BLOB_VERSION, McuCameraDefaults, McuConfigAbStore,
    McuConfigBlob, McuPinholeCalib,
};
pub use mcu_coplanar_consensus::{
    COPLANAR_ALIGN_Q10_UNIT, CoplanarConsensusConfig, CoplanarConsensusCounts,
    CoplanarConsensusHealth, CoplanarConsensusOutcome, CoplanarConsensusSample,
    CoplanarConsensusSnapshot, CoplanarDistStats, DEFAULT_COPLANAR_OCTAVES,
    DEFAULT_COPLANAR_WINDOW, DEFAULT_REQUIRED_INLIERS, McuCoplanarConsensusMonitor,
    write_coplanar_consensus_json,
};
pub use mcu_core_balance::{
    CoreBalanceConfig, CoreBalanceCounts, CoreBalanceDistStats, CoreBalanceHealth,
    CoreBalanceOutcome, CoreBalanceSample, CoreBalanceSnapshot, DEFAULT_CORE_BALANCE_OCTAVES,
    DEFAULT_CORE_BALANCE_WINDOW, DEFAULT_CORE_SATURATED_PERMILLE,
    DEFAULT_CORE_SATURATED_WINDOW_PERMILLE, DEFAULT_CORE_SKEWED_IMBALANCE_PERMILLE,
    DEFAULT_CORE_SKEWED_WINDOW_PERMILLE, DEFAULT_CORE_STARVE_BUSY_PERMILLE,
    DEFAULT_CORE_STARVE_IDLE_PERMILLE, DEFAULT_CORE_STARVED_WINDOW_PERMILLE,
    McuDualCoreBalanceMonitor, core_imbalance_permille, core_parallel_efficiency_permille,
    write_core_balance_json,
};
pub use mcu_diag_archive::{
    ArchiveIter, ArchiveRecordOutcome, ArchiveState, ArchiveTempStats, ArchiveTriggerConfig,
    ArchiveTriggerReason, DEFAULT_ARCHIVE_ALERT_TRIGGER_MASK, DEFAULT_ARCHIVE_CAP, DFDA_HEADER_LEN,
    DFDA_MAGIC, DFDA_VERSION, DfdaError, DfdaSummary, FLIGHT_RECORD_LEN, FlightFrameRecord,
    McuFieldDiagnosticArchive, decode_dfda_v1, write_dfda_summary_json,
};
pub use mcu_diag_ring::{
    DEFAULT_DIAG_FAULTS_CAP, DEFAULT_DIAG_SNAPSHOTS_CAP, DiagFaultRecord, DiagFreezePolicy,
    DiagSnapshotRecord, McuDiagRing, write_diag_ring_json_no_std,
};
pub use mcu_discovery_schedule_monitor::{
    DEFAULT_DISCOVERY_OCTAVES, DEFAULT_DISCOVERY_OVERLOADED_BARRIERS_X100,
    DEFAULT_DISCOVERY_OVERLOADED_RATIO_X100, DEFAULT_DISCOVERY_OVERLOADED_SLICE_P99_US,
    DEFAULT_DISCOVERY_SKEWED_BARRIERS_X100, DEFAULT_DISCOVERY_SKEWED_RATIO_X100,
    DEFAULT_DISCOVERY_SKEWED_SLICE_P99_US, DEFAULT_DISCOVERY_TIERS, DEFAULT_DISCOVERY_WINDOW,
    DISCOVERY_NO_TIER, DISCOVERY_TIER_TAG_LEN, DiscoveryDistStats, DiscoveryScheduleConfig,
    DiscoveryScheduleError, DiscoveryScheduleSnapshot, DiscoveryScheduleVerdict,
    DiscoverySliceSample, DiscoveryTierCounts, DiscoveryTierSnapshot, McuDiscoveryScheduleMonitor,
    ratio_x100_u32, sanitize_discovery_tier_tag, write_discovery_schedule_json,
};
pub use mcu_display_pipeline_monitor::{
    DEFAULT_DISPLAY_FB_PIXELS, DEFAULT_DISPLAY_OCTAVES, DEFAULT_DISPLAY_TARGET_PERIOD_US,
    DEFAULT_DISPLAY_WINDOW, DEFAULT_TEARING_REDRAW_P99_PERMILLE, DEFAULT_TEARING_SKIPPED_COMMITS,
    DEFAULT_TEARING_VSYNC_TIMEOUTS, DEFAULT_UNDERRUN_COUNT_THRESHOLD,
    DEFAULT_UNDERRUN_SKIP_RATE_PERMILLE, DEFAULT_UNDERRUN_VSYNC_TIMEOUTS, DisplayCommitOutcome,
    DisplayCommitSample, DisplayDistStats, DisplayPipelineConfig, DisplayPipelineCounts,
    DisplayPipelineSnapshot, DisplayVerdict, McuDisplayPipelineMonitor, fps_x10_u32,
    write_display_pipeline_health_json,
};
pub use mcu_dma_contention::{
    DEFAULT_DMA_BUS_BUDGET_KIB_PER_S, DEFAULT_DMA_CHANNELS, DEFAULT_DMA_CONTENDED_STALL_US,
    DEFAULT_DMA_CONTENDED_UTIL_PERMILLE, DEFAULT_DMA_CONTENTION_OCTAVES,
    DEFAULT_DMA_CONTENTION_WINDOW, DEFAULT_DMA_SATURATED_STALL_US,
    DEFAULT_DMA_SATURATED_UTIL_PERMILLE, DEFAULT_DMA_UNDERRUN_THRESHOLD, DMA_CHANNEL_TAG_LEN,
    DmaBusHealth, DmaBusOutcome, DmaBusSnapshot, DmaChannelSample, DmaChannelSnapshot,
    DmaContentionConfig, DmaContentionError, DmaDistStats, McuDmaBusContentionMonitor,
    bytes_to_kib_per_s, sanitize_dma_channel_tag, write_dma_contention_json,
};
pub use mcu_exposure_pacer::{
    AntiFlickerMode, ExposureCommand, ExposureConfig, ExposureMode, FLICKER_PERIOD_50HZ_US,
    FLICKER_PERIOD_60HZ_US, GAIN_Q8_UNIT, McuExposurePacer, write_exposure_json,
};
pub use mcu_exposure_telemetry::{
    DEFAULT_BUDGET_LIMITED_WINDOW_PERMILLE, DEFAULT_CLIP_PERMILLE_LIMIT,
    DEFAULT_CLIPPED_WINDOW_PERMILLE, DEFAULT_DARK_LUMA_FLOOR, DEFAULT_DARK_PERMILLE_LIMIT,
    DEFAULT_DIM_HIGH_GAIN_WINDOW_PERMILLE, DEFAULT_EXPOSURE_FAULT_FRAMES,
    DEFAULT_EXPOSURE_TELEMETRY_OCTAVES, DEFAULT_EXPOSURE_TELEMETRY_WINDOW, DEFAULT_WARN_GAIN_Q8,
    ExposureDistStats, ExposureHealth, ExposureTelemetryConfig, ExposureTelemetryOutcome,
    ExposureTelemetrySample, ExposureTelemetrySnapshot, ExposureWindowCounts,
    McuExposureTelemetryMonitor, write_exposure_telemetry_json,
};
pub use mcu_fault_event::{
    FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN, FAULT_BIT_ISP_ERROR,
    FAULT_BIT_SENSOR_ERROR, FAULT_MASK_ALL, McuCameraFault, McuFaultCounts, McuFaultEvent,
    McuFrameHealthSample, McuWatchdogState, PIPELINE_ID_NONE,
};
pub use mcu_fault_watchdog::{
    DEFAULT_CAPTURE_TIMEOUT_US, DEFAULT_CONSECUTIVE_FAULT_LIMIT, DEFAULT_INITIAL_BACKOFF_US,
    DEFAULT_RECOVERY_HEALTHY_FRAMES, MAX_WATCHDOG_BACKOFF_US, McuFaultWatchdog,
    McuFaultWatchdogConfig, McuWatchdogAction, McuWatchdogOutcome,
};
pub use mcu_fleet_beacons::{
    BeaconDecodeError, BeaconIngestEvent, BeaconIngestKind, DEFAULT_BEACON_STALE_TIMEOUT_MS,
    DEFAULT_FLEET_BEACON_NODES, FleetBeaconNodeEntry, FleetBeaconsSnapshot, FleetTempDistStats,
    FleetU32DistStats, McuFleetBeaconAggregator, write_fleet_beacons_json,
};
pub use mcu_fleet_clock::{
    ClockLockState, ClockSnapshot, DEFAULT_CLOCK_WINDOW, DEFAULT_DRIFT_INTERVAL_FLOOR_US,
    DEFAULT_HOLDOVER_EXPIRE_US, DEFAULT_HOLDOVER_TIMEOUT_US, DEFAULT_LOCK_RESIDUAL_US,
    DEFAULT_LOCK_SAMPLES_REQUIRED, DEFAULT_MAX_DRIFT_PPM_Q8, DEFAULT_MAX_RTT_US,
    DEFAULT_MAX_SLEW_STEP_US, DEFAULT_RTT_SPIKE_MARGIN_US, DEFAULT_RTT_SPIKE_RATIO_X100,
    DEFAULT_STEP_THRESHOLD_US, FleetClockConfig, McuFleetClockDiscipline, write_clock_json,
};
pub use mcu_fleet_executive_rollup::{
    DEFAULT_FLEET_EXEC_NODES, DEFAULT_FLEET_EXEC_OCTAVES, DEFAULT_FLEET_EXEC_STALE_MS,
    DEFAULT_FLEET_EXEC_WINDOW, EXEC_BEACON_LEN, EXEC_BEACON_MAGIC, EXEC_BEACON_VERSION,
    ExecBeaconError, ExecutiveBeacon, FleetExecNodeSnapshot, FleetExecutiveConfig,
    FleetExecutiveRollupSnapshot, FleetExecutiveVerdict, FleetIngestOutcome, FleetLatencyDistStats,
    McuFleetExecutiveRollup, decode_executive_beacon, encode_executive_beacon,
    write_fleet_executive_rollup_json,
};
pub use mcu_fleet_peers::{
    DEFAULT_MAX_FLEET_PEERS, DEFAULT_STALE_TIMEOUT_MS, FleetPeerIter, FleetPeerRole,
    FleetPeersSnapshot, FleetTempStats, McuFleetPeerTable, PeerEntry, PeerUpdate,
    PeerUpsertOutcome, write_fleet_peers_json,
};
pub use mcu_focus_assist::{
    DEFAULT_FLAT_MAX_GRAD_FLOOR, DEFAULT_FLAT_SHARPNESS_FLOOR_X100, DEFAULT_FOCUS_WINDOW,
    DEFAULT_LOCK_PERMILLE, DEFAULT_LOCK_STREAK_REQUIRED, DEFAULT_NEAR_PEAK_PERMILLE,
    DEFAULT_TREND_DEADBAND_PERMILLE, DEFAULT_UNLOCK_PERMILLE, FocusAssistState, FocusTrend,
    McuFocusAssistConfig, McuFocusAssistMeter, McuFocusAssistSummary, write_focus_assist_json,
};
pub use mcu_frame_budget::{
    DEADLINE_30FPS_US, DEADLINE_60FPS_US, DEFAULT_COMMIT_RESERVE_US, FrameBudgetOutcome,
    McuFrameBudgetConfig, McuFrameBudgetGuard, SHED_BIT_CUBES, SHED_BIT_HUD, SHED_BIT_PREVIEW,
    SHED_BIT_STAGE, write_frame_budget_json_no_std,
};
pub use mcu_frame_budget_governor::{
    BudgetPressure, DEFAULT_BUDGET_GOVERNOR_WINDOW, DEFAULT_DENSE_TRACKED_THRESHOLD,
    DEFAULT_HEADROOM_US, DEFAULT_MAX_FALLBACK_ROIS, DEFAULT_RECOVERY_ROI_COST_US,
    DEFAULT_TARGET_PERIOD_US, DEFAULT_TIGHT_SLACK_US, FrameBudgetGovernorConfig,
    FrameBudgetGovernorSnapshot, FrameBudgetPlan, FrameStageCosts, McuFrameBudgetGovernor,
    StageBudgetHints, write_budget_json,
};
pub use mcu_frame_pacer::{
    DEFAULT_FRAME_PACER_MARGIN_US, DEFAULT_FRAME_PACER_OCTAVES, DEFAULT_FRAME_PACER_WINDOW,
    DEFAULT_LOCKED_ON_TIME_PERMILLE, DEFAULT_SLIPPING_ON_TIME_PERMILLE,
    DEFAULT_SLIPPING_SINGLE_SLIPS, DEFAULT_STALLED_ON_TIME_PERMILLE, DEFAULT_STALLED_SEVERE_SLIPS,
    DEFAULT_STALLED_VSYNC_TIMEOUTS, FramePacerDisciplineConfig, FramePacerSnapshot,
    FramePacingHealth, FramePacingOutcome, FramePacingSample, FrameSlipClass, FrameSlipCounts,
    McuFramePacerDiscipline, PacingLatencyStats, classify_frame_period, write_frame_pacer_json,
};
pub use mcu_health_beacon::{
    BEACON_TEMP_NA, BEACON_WORST_NONE, HEALTH_BEACON_LEN, HEALTH_BEACON_MAGIC, HealthBeaconError,
    HealthBeaconMeta, McuCompactHealthBeacon, fnv1a_node_id_hash, pack_rollup_verdicts,
    unpack_verdict, write_health_beacon_json,
};
pub use mcu_health_rollup::{
    DEFAULT_CRITICAL_PENALTY_PERMILLE, DEFAULT_DEGRADED_PENALTY_PERMILLE,
    DEFAULT_WARN_PENALTY_PERMILLE, HealthRollupConfig, LatencyGuardSummary, McuSystemHealthRollup,
    ROLLUP_SUBSYSTEM_COUNT, RollupSubsystem, StageProfilerSummary, SubsystemRollupEntry,
    SubsystemVerdict, SystemHealthInputs, SystemHealthRollup, write_health_rollup_json,
};
pub use mcu_isr_latency_monitor::{
    DEFAULT_ISR_BUSY_DUTY_PERMILLE, DEFAULT_ISR_BUSY_HANDLER_P99_US, DEFAULT_ISR_BUSY_MISSED,
    DEFAULT_ISR_BUSY_OVERRUNS, DEFAULT_ISR_IRQS, DEFAULT_ISR_OCTAVES,
    DEFAULT_ISR_OVERRUN_BUDGET_US, DEFAULT_ISR_STORM_DUTY_PERMILLE,
    DEFAULT_ISR_STORM_HANDLER_P99_US, DEFAULT_ISR_STORM_MISSED, DEFAULT_ISR_STORM_OVERRUNS,
    DEFAULT_ISR_WINDOW, ISR_IRQ_TAG_LEN, ISR_NO_IRQ, IrqCounts, IrqSlotSnapshot, IsrDistStats,
    IsrFireSample, IsrLatencyConfig, IsrLatencySnapshot, IsrMonitorError, IsrVerdict,
    McuIsrLatencyMonitor, sanitize_isr_irq_tag, write_isr_latency_health_json,
};
pub use mcu_latency_guard::{
    DEFAULT_CHRONIC_BREACH_COUNT, DEFAULT_CHRONIC_BREACH_STREAK, DEFAULT_HYSTERESIS_CLEAN_FRAMES,
    DEFAULT_LATENCY_GUARD_STAGES, DEFAULT_LATENCY_GUARD_WINDOW, DEFAULT_MARGIN_TIGHT_PERMILLE,
    LATENCY_GUARD_TAG_LEN, LatencyGuardConfig, LatencyGuardError, LatencyGuardOutcome,
    LatencyGuardSnapshot, LatencySlaVerdict, McuMaxLatencyGuard, SlaAction,
    StageLatencyGuardSnapshot, sanitize_guard_stage_tag, write_latency_guard_json,
};
pub use mcu_link_health::{
    DEFAULT_DEGRADED_LOSS_PERMILLE, DEFAULT_DEGRADED_RTT_US, DEFAULT_LINK_COUNT,
    DEFAULT_LINK_RTT_WINDOW, DEFAULT_PROMOTE_STREAK_REQUIRED, LinkSlotConfig, LinkSlotSnapshot,
    LinkState, LinkTransportKind, McuLinkHealthTracker, write_links_json,
};
pub use mcu_media_pipeline_receipt::{
    DEFAULT_MEDIA_CRITICAL_PENALTY, DEFAULT_MEDIA_DEGRADED_PENALTY, MEDIA_PIPELINE_STAGE_COUNT,
    McuMediaPipelineReceipt, MediaPipelineConfig, MediaPipelineInputs, MediaPipelineReceipt,
    MediaStage, MediaStageEntry, MediaVerdict, write_media_pipeline_receipt_json,
};
pub use mcu_memory_bus::{
    DEFAULT_MEMORY_BUS_WINDOW, MEMORY_BUS_CHANNEL_NAMES, MEMORY_BUS_CHANNELS, McuMemoryBusConfig,
    McuMemoryBusGuard, McuMemoryBusSummary, MemoryBusChannel, MemoryPressure, PeakBusFrame,
    write_memory_bus_json,
};
pub use mcu_memory_headroom::{
    CoreStackSample, CoreStackSnapshot, DEFAULT_EXHAUSTED_OOM_EVENTS, DEFAULT_MEM_HEADROOM_OCTAVES,
    DEFAULT_MEM_HEADROOM_WINDOW, DEFAULT_PSRAM_CRITICAL_PERMILLE, DEFAULT_PSRAM_EXHAUSTED_PERMILLE,
    DEFAULT_PSRAM_TIGHT_PERMILLE, DEFAULT_SRAM_CRITICAL_PERMILLE, DEFAULT_SRAM_EXHAUSTED_PERMILLE,
    DEFAULT_SRAM_TIGHT_PERMILLE, DEFAULT_STACK_CRITICAL_PERMILLE, DEFAULT_STACK_EXHAUSTED_PERMILLE,
    DEFAULT_STACK_TIGHT_PERMILLE, HeapRegionSnapshot, MAX_MEMORY_CORES, McuMemoryHeadroomMonitor,
    MemoryHeadroomConfig, MemoryHeadroomOutcome, MemoryHeadroomSample, MemoryHeadroomSnapshot,
    MemoryHealth, MemoryUsageStats, heap_frag_permille, write_memory_headroom_json,
};
pub use mcu_memory_pool_profiler::{
    DEFAULT_MEMORY_POOL_OCTAVES, DEFAULT_MEMORY_POOL_WINDOW, DEFAULT_MEMORY_POOLS,
    DEFAULT_POOL_EXHAUSTED_FAILURES, DEFAULT_POOL_EXHAUSTED_UTIL_PERMILLE,
    DEFAULT_POOL_FRAG_PERMILLE, DEFAULT_POOL_HIGH_UTIL_PERMILLE, MEMORY_POOL_NONE,
    MEMORY_POOL_TAG_LEN, McuMemoryPoolProfiler, MemoryPoolConfig, MemoryPoolDistStats,
    MemoryPoolError, MemoryPoolProfilerSnapshot, MemoryPoolSample, MemoryPoolSnapshot,
    PoolHealthVerdict, pool_frag_permille, sanitize_memory_pool_tag,
    write_memory_pool_profiler_json,
};
pub use mcu_multicam_sync::{
    CamSyncSlotSnapshot, DEFAULT_MULTICAM_MAX_CAMS, DEFAULT_MULTICAM_SYNC_WINDOW,
    DEFAULT_STALE_CAPTURE_US, DEFAULT_SYNC_TOLERANCE_US, MULTICAM_TAG_LEN, MULTICAM_TS_MISSING,
    McuMultiCamSyncMonitor, MultiCamBundleOutcome, MultiCamDistStats, MultiCamSyncConfig,
    MultiCamSyncCounts, MultiCamSyncError, MultiCamSyncHealth, MultiCamSyncSnapshot,
    sanitize_cam_tag, write_multicam_sync_json,
};
pub use mcu_net_health::{
    DEFAULT_NET_DEGRADED_DROP_PERMILLE, DEFAULT_NET_DEGRADED_POLL_MAX_US,
    DEFAULT_NET_DEGRADED_RTT_MAX_US, DEFAULT_NET_FAULT_DROP_PERMILLE,
    DEFAULT_NET_FAULT_FLAP_THRESHOLD, DEFAULT_NET_FAULT_POLL_MAX_US, DEFAULT_NET_FLAP_THRESHOLD,
    DEFAULT_NET_HEALTH_OCTAVES, DEFAULT_NET_HEALTH_WINDOW, DEFAULT_NET_TCP_SOCKET_CAP,
    McuNetworkHealthMonitor, NetAddrMode, NetHealthConfig, NetHealthSnapshot, NetLatencyStats,
    NetLinkHealth, NetPollOutcome, NetPollSample, NetTrafficSnapshot, write_net_health_json,
};
pub use mcu_network_time_sync_monitor::{
    DEFAULT_TIME_SYNC_HOLDOVER_ENTER_MS, DEFAULT_TIME_SYNC_HOLDOVER_EXPIRE_MS,
    DEFAULT_TIME_SYNC_LOCK_STREAK_TARGET, DEFAULT_TIME_SYNC_LOCKED_DRIFT_PPM_X10,
    DEFAULT_TIME_SYNC_LOCKED_OFFSET_US, DEFAULT_TIME_SYNC_OCTAVES,
    DEFAULT_TIME_SYNC_REJECT_STREAK_UNLOCK, DEFAULT_TIME_SYNC_UNLOCKED_DRIFT_PPM_X10,
    DEFAULT_TIME_SYNC_UNLOCKED_OFFSET_US, DEFAULT_TIME_SYNC_WINDOW, McuNetworkTimeSyncMonitor,
    NetworkTimeSyncConfig, NetworkTimeSyncSnapshot, TimeSyncDistStats, TimeSyncSample,
    TimeSyncSource, TimeSyncVerdict, write_network_time_sync_json,
};
pub use mcu_node_executive_receipt::{
    DEFAULT_EXECUTIVE_BLOCKED_PENALTY, DEFAULT_EXECUTIVE_DEGRADED_PENALTY, ExecutiveDomain,
    ExecutiveDomainEntry, ExecutiveVerdict, McuNodeExecutiveReceipt, NODE_EXECUTIVE_DOMAIN_COUNT,
    NodeExecutiveConfig, NodeExecutiveInputs, NodeExecutiveReceipt,
    write_node_executive_receipt_json,
};
pub use mcu_nvram_ring::{
    DEFAULT_NVRAM_RING_SLOTS, McuNvramRingLog, NVRAM_EVENT_KIND_COUNT, NVRAM_RECORD_LEN,
    NVRAM_RECORD_MAGIC, NVRAM_RECORD_VERSION, NvramEventKind, NvramEventRecord, NvramRecordError,
    NvramRingIter, NvramRingSnapshot, write_nvram_ring_json, write_nvram_ring_recent_json,
};
pub use mcu_ota_rollout::{
    DEFAULT_MAX_TRIAL_BOOTS, DEFAULT_MAX_UNHEALTHY_TICKS, DEFAULT_REQUIRED_HEALTHY_TICKS,
    DEFAULT_REQUIRED_UPTIME_MS, DEFAULT_TRIAL_DEADLINE_MS, McuOtaRolloutGuard, OtaAction,
    OtaRolloutConfig, OtaRolloutSnapshot, OtaRolloutState, RollbackReason, write_ota_rollout_json,
};
pub use mcu_pacer_thermal::{
    DEFAULT_JITTER_TOLERANCE_US, DEFAULT_PACER_WINDOW, FramePacerSample, McuFramePacer,
    McuFramePacerConfig, McuThermalConfig, McuThermalGuard, McuThermalPolicy, McuThermalState,
    ThermalTransition, write_pacer_thermal_json,
};
pub use mcu_pipeline::{
    DEFAULT_MCU_PIPELINE_STAGES, DEFAULT_MCU_PROFILER_WINDOW, FrameExecOutcome, HotReconfigTable,
    McuPipelineConfig, McuPipelinePlan, McuPipelineRunner, McuStageDesc, McuStageKind,
    PipelineConfigError, PipelineConfigPatch, PipelinePlanFull, StageExecError,
    parse_patch_pipeline_path,
};
pub use mcu_pipeline_bank::{
    BankFrameOutcome, DEFAULT_MCU_PIPELINE_BANK_LEN, McuBankRunner, McuPipelineBank,
    McuPipelineRoute, McuPipelineSlot, McuStageBus, PIPELINE_SLOT_NONE, PipelineBankError,
    parse_pipeline_route,
};
pub use mcu_platform_health_receipt::{
    DEFAULT_PLATFORM_CRITICAL_PENALTY, DEFAULT_PLATFORM_DEGRADED_PENALTY, McuPlatformHealthReceipt,
    PLATFORM_HEALTH_MONITOR_COUNT, PlatformHealthConfig, PlatformHealthInputs,
    PlatformHealthMonitor, PlatformHealthReceipt, PlatformHealthVerdict, PlatformMonitorEntry,
    write_platform_health_receipt_json,
};
pub use mcu_pose_stability::{
    DEFAULT_FLIP_DOT_THRESHOLD_Q20, DEFAULT_JUMP_THRESHOLD_MM, DEFAULT_POSE_MAX_GAP_FRAMES,
    DEFAULT_POSE_MAX_TAGS, DEFAULT_POSE_STABILITY_WINDOW, McuPoseStabilityMonitor, POSE_Q10_UNIT,
    POSE_Q20_UNIT, PoseDistStats, PoseObservation, PoseStabilityConfig, PoseStabilityCounts,
    PoseStabilityHealth, PoseStabilityOutcome, PoseStabilitySnapshot, PoseTagTrack, dist3_mm,
    isqrt_u32, jump_exceeds_mm, normal_dot_q20, write_pose_stability_json,
};
pub use mcu_power_rails::{
    DEFAULT_POE_CLASS_BUDGET_MW, DEFAULT_POWER_RAIL_WINDOW, DEFAULT_POWER_RAILS,
    McuPowerRailMonitor, PowerRailConfig, PowerRailError, PowerRailSnapshot, PowerRailsSnapshot,
    RailHealthState, RailReadingOutcome, compute_power_mw, write_power_rails_json,
};
pub use mcu_quad_stability::{
    DEFAULT_MAX_DIAG_SKEW_PERMILLE, DEFAULT_MAX_JUMP_Q4, DEFAULT_MAX_OPP_SKEW_PERMILLE,
    DEFAULT_MAX_SIDE_DELTA_PERMILLE, DEFAULT_QUAD_MAX_TAGS, DEFAULT_QUAD_WINDOW,
    McuQuadStabilityConfig, McuQuadStabilityGuard, McuQuadStabilitySummary, QuadStabilitySample,
    QuadStabilityVerdict, write_quad_stability_json,
};
pub use mcu_relay_link_monitor::{
    DEFAULT_RELAY_LOSSY_CRC_PERMILLE, DEFAULT_RELAY_LOSSY_DROP_PERMILLE,
    DEFAULT_RELAY_LOSSY_LATENCY_P99_US, DEFAULT_RELAY_OCTAVES, DEFAULT_RELAY_SINKS,
    DEFAULT_RELAY_STALE_TIMEOUT_MS, DEFAULT_RELAY_STALLED_CRC_PERMILLE,
    DEFAULT_RELAY_STALLED_DROP_PERMILLE, DEFAULT_RELAY_STALLED_LATENCY_P99_US,
    DEFAULT_RELAY_WINDOW, McuRelayLinkMonitor, RELAY_SINK_TAG_LEN, RelayLatencyDistStats,
    RelayLinkConfig, RelayLinkError, RelayLinkHealthSnapshot, RelaySinkCounts, RelaySinkSnapshot,
    RelaySinkTxSample, RelayVerdict, sanitize_relay_sink_tag, throughput_kbps_u32,
    write_relay_link_health_json,
};
pub use mcu_runtime_audit_receipt::{
    DEFAULT_RUNTIME_DEGRADED_PENALTY, DEFAULT_RUNTIME_FAULTED_PENALTY, McuRuntimeAuditReceipt,
    RUNTIME_AUDIT_MONITOR_COUNT, RuntimeAuditConfig, RuntimeAuditInputs, RuntimeAuditMonitor,
    RuntimeAuditMonitorEntry, RuntimeAuditReceipt, RuntimeAuditVerdict,
    write_runtime_audit_receipt_json,
};
pub use mcu_runtime_supervisor::{
    DEFAULT_SUPERVISOR_RING, McuFramePlan, McuRuntimeSupervisor, McuSupervisorConfig,
    McuSupervisorTick, SUPERVISOR_STAGES,
};
pub use mcu_sensor_clock_monitor::{
    ClockDistStats, ClockVerdict, DEFAULT_CLOCK_DRIFTING_ERR_P99_US, DEFAULT_CLOCK_DRIFTING_GAPS,
    DEFAULT_CLOCK_DRIFTING_PPM, DEFAULT_CLOCK_DRIFTING_SHORTS, DEFAULT_CLOCK_GAP_PERMILLE,
    DEFAULT_CLOCK_SHORT_PERMILLE, DEFAULT_CLOCK_UNSTABLE_ERR_P99_US, DEFAULT_CLOCK_UNSTABLE_GAPS,
    DEFAULT_CLOCK_UNSTABLE_PPM, DEFAULT_CLOCK_UNSTABLE_SHORTS, DEFAULT_SENSOR_CLOCK_OCTAVES,
    DEFAULT_SENSOR_CLOCK_PERIOD_US, DEFAULT_SENSOR_CLOCK_WINDOW, McuSensorClockMonitor,
    SensorClockConfig, SensorClockCounts, SensorClockOutcome, SensorClockSnapshot,
    fps_x10_from_period_us, period_drift_ppm_i32, write_sensor_clock_health_json,
};
pub use mcu_sensor_mode_gov::{
    DEFAULT_DOWNSHIFT_BREACHES, DEFAULT_SENSOR_MODE_CAP, DEFAULT_THERMAL_RECOVER_C_X10,
    DEFAULT_THERMAL_STEPDOWN_C_X10, DEFAULT_UPSHIFT_CLEAN_WINDOWS,
    DEFAULT_UPSHIFT_HEADROOM_PERMILLE, McuSensorModeGovernor, ModeGovernorConfig,
    ModeGovernorDecision, ModeGovernorHealth, ModeShiftReason, ModeWindowSample,
    SENSOR_MODE_TAG_LEN, SENSOR_MODE_TEMP_NA, SensorModeError, SensorModeGovSnapshot,
    SensorModeProfile, permille_of_u32, sanitize_mode_tag, write_sensor_mode_gov_json,
};
pub use mcu_serial_tunnel::{
    DEFAULT_SERIAL_TUNNEL_OCTAVES, DEFAULT_SERIAL_TUNNEL_WINDOW, DEFAULT_SERIAL_TX_QUEUE_CAP_BYTES,
    DEFAULT_TUNNEL_BP_DROP_PERMILLE, DEFAULT_TUNNEL_BP_QUEUE_PERMILLE,
    DEFAULT_TUNNEL_NOISY_ERROR_PERMILLE, DEFAULT_TUNNEL_STALL_TIMEOUT_MS,
    DEFAULT_TUNNEL_STALLED_ERROR_PERMILLE, DEFAULT_TUNNEL_STALLED_RTT_MAX_US,
    McuSerialTunnelMonitor, SerialTunnelConfig, SerialTunnelCounts, SerialTunnelHealth,
    SerialTunnelKind, SerialTunnelOutcome, SerialTunnelSample, SerialTunnelSnapshot,
    TunnelDistStats, write_serial_tunnel_json,
};
pub use mcu_stage_breakdown::{
    DEFAULT_BREAKDOWN_STAGES, DEFAULT_BREAKDOWN_WINDOW, DEFAULT_DETECTOR_STAGE_NAMES,
    McuStageTimingBreakdown, PeakFrameBreakdown, write_breakdown_json, write_breakdown_line,
};
pub use mcu_stage_profiler::{
    DEFAULT_SPIKE_THRESHOLD_US, DEFAULT_STAGE_PROFILER_OCTAVES, DEFAULT_STAGE_PROFILER_STAGES,
    DEFAULT_STAGE_PROFILER_WINDOW, FrameProfileOutcome, McuPipelineStageProfiler, STAGE_IDX_NONE,
    STAGE_TAG_LEN, StageLatencyStats, StageProfilerError, WorstFrameRecord, sanitize_stage_tag,
    sanitize_stage_tag_bytes, write_stage_profiler_json,
};
pub use mcu_stage_snapshot::{
    MAX_SNAPSHOT_STAGES, McuStageSnapshot, McuStageSnapshotEntry,
    write_pipeline_templates_json_no_std,
};
pub use mcu_stream_encoder_monitor::{
    DEFAULT_ENCODER_BP_ENCODE_P99_US, DEFAULT_ENCODER_BP_SKIP_PERMILLE, DEFAULT_ENCODER_OCTAVES,
    DEFAULT_ENCODER_SAT_ENCODE_P99_US, DEFAULT_ENCODER_SAT_SKIP_PERMILLE, DEFAULT_ENCODER_STREAMS,
    DEFAULT_ENCODER_WINDOW, ENCODER_STREAM_TAG_LEN, EncoderDistStats, EncoderStreamCounts,
    EncoderStreamSnapshot, EncoderVerdict, McuStreamEncoderMonitor, StreamEncodeSample,
    StreamEncoderConfig, StreamEncoderError, StreamEncoderHealthSnapshot, bitrate_kbps_u32,
    compression_ratio_x10_u32, sanitize_encoder_stream_tag, write_stream_encoder_health_json,
};
pub use mcu_stream_quality::{
    DEFAULT_STREAM_DOWNGRADE_STREAK, DEFAULT_STREAM_QUALITY_OCTAVES, DEFAULT_STREAM_QUALITY_WINDOW,
    DEFAULT_STREAM_TIER_KNOBS, DEFAULT_STREAM_UPGRADE_CLEAN_FRAMES, McuStreamQualityGovernor,
    STREAM_TIER_COUNT, StreamKnobs, StreamQualityConfig, StreamQualityDecision,
    StreamQualityDistStats, StreamQualitySample, StreamQualitySnapshot, StreamTier,
    write_stream_quality_json,
};
pub use mcu_stream_rate::{
    CongestionState, DEFAULT_CEILING_JPEG_QUALITY, DEFAULT_CEILING_PREVIEW_PERIOD_MS,
    DEFAULT_CEILING_TELEMETRY_PERIOD_MS, DEFAULT_FLOOR_JPEG_QUALITY,
    DEFAULT_FLOOR_PREVIEW_PERIOD_MS, DEFAULT_FLOOR_TELEMETRY_PERIOD_MS, DEFAULT_STREAM_RATE_WINDOW,
    McuStreamRateController, StreamRateConfig, StreamRatePlan, StreamRateSnapshot,
    write_stream_rate_json,
};
pub use mcu_telemetry_bundle::{
    MCU_DIAGNOSTICS_SCHEMA_VERSION, McuDiagnosticsBundle, McuTelemetryBundleWriter,
    ThermalBudgetSnapshot, write_diagnostics_bundle_json,
};
pub use mcu_telemetry_mux::{
    DEFAULT_FAULT_REPEAT_INITIAL_US, DEFAULT_SNAPSHOT_INTERVAL_US, FaultEmitReason,
    MAX_FAULT_REPEAT_BACKOFF_US, MAX_MUX_WIRE_LEN, McuTelemetryMux, McuTelemetryMuxConfig,
    SnapshotEmitReason, TelemetryMuxTick, write_full_status_json_no_std,
};
pub use mcu_thermal_optics::{
    CompensatedIntrinsics, DEFAULT_COMPENSATING_PERMILLE, DEFAULT_HIGH_TEMP_C_X10,
    DEFAULT_LOW_TEMP_C_X10, DEFAULT_MAX_DELTA_PERMILLE, DEFAULT_NOMINAL_BAND_C_X10,
    DEFAULT_REF_TEMP_C_X10, DEFAULT_THERMAL_OPTICS_OCTAVES, DEFAULT_THERMAL_OPTICS_WINDOW,
    McuThermalOpticsCompensator, THERMAL_OPTICS_TEMP_NA, ThermalOpticsConfig, ThermalOpticsCounts,
    ThermalOpticsDistStats, ThermalOpticsHealth, ThermalOpticsSnapshot, mul_ppm_round_u32,
    write_thermal_optics_json,
};
pub use mcu_thermal_power::{
    DEFAULT_THERMAL_POWER_WINDOW, DEFAULT_ZONE_PROFILES, McuThermalPowerBudget, PowerWindowStats,
    TempWindowStats, ThermalBudgetPlan, ThermalPowerBudgetConfig, ThermalPowerSample,
    ThermalPowerSnapshot, ThermalZone, ThermalZoneProfile, write_thermal_budget_json,
};
pub use mcu_tunnel_throughput_monitor::{
    DEFAULT_TUNNEL_TP_CONTENDED_CRC_PERMILLE, DEFAULT_TUNNEL_TP_CONTENDED_EVICTIONS,
    DEFAULT_TUNNEL_TP_CONTENDED_RESYNCS, DEFAULT_TUNNEL_TP_CONTENDED_SERVICE_P99_US,
    DEFAULT_TUNNEL_TP_LOSSY_CRC_PERMILLE, DEFAULT_TUNNEL_TP_LOSSY_RESYNCS,
    DEFAULT_TUNNEL_TP_LOSSY_SERVICE_P99_US, DEFAULT_TUNNEL_TP_OCTAVES, DEFAULT_TUNNEL_TP_WINDOW,
    McuTunnelThroughputMonitor, TunnelFrameSample, TunnelThroughputConfig, TunnelThroughputCounts,
    TunnelThroughputDistStats, TunnelThroughputOutcome, TunnelThroughputSnapshot, TunnelVerdict,
    bytes_to_kbps_u32, write_tunnel_throughput_health_json,
};
pub use mcu_vision_compliance::{
    ComplianceCheck, ComplianceCheckEntry, ComplianceVerdict, DEFAULT_COMPLIANCE_FAIL_PENALTY,
    DEFAULT_COMPLIANCE_WARN_PENALTY, McuVisionComplianceReceipt, VISION_COMPLIANCE_CHECK_COUNT,
    VisionComplianceConfig, VisionComplianceInputs, VisionComplianceReceipt,
    write_vision_compliance_json,
};
pub use mcu_vision_mode::{
    McuVisionModeController, ModeInterlocks, ModeRejectReason, ModeTransitionOutcome,
    VISION_MODE_COUNT, VisionMode, VisionModeSnapshot, write_vision_mode_json,
};
pub use mcu_vision_orchestrator::{
    McuVisionRuntimeOrchestrator, ORCHESTRATOR_ACK_WINDOW, ORCHESTRATOR_CMD_CAP,
    ORCHESTRATOR_MAX_ALERTS, ORCHESTRATOR_STATS_WINDOW, RuntimeFrameInput, RuntimeFramePlan,
    RuntimeOrchestratorConfig,
};
pub use mcu_vision_pipeline_budget::{
    BudgetVerdict, DEFAULT_VISION_BUDGET_OCTAVES, DEFAULT_VISION_BUDGET_WINDOW,
    DEFAULT_VISION_OVERRUN_RATE_PERMILLE, DEFAULT_VISION_TARGET_PERIOD_US,
    DEFAULT_VISION_TIGHT_UTIL_PERMILLE, McuVisionPipelineBudget, VISION_PIPELINE_STAGE_COUNT,
    VisionBudgetCounts, VisionBudgetDistStats, VisionBudgetStage, VisionPipelineBudgetConfig,
    VisionPipelineBudgetSnapshot, VisionPipelineFrameOutcome, VisionStageTimings,
    write_vision_pipeline_budget_json,
};
pub use mcu_vision_session::{
    DEFAULT_VISION_BLIND_DROPOUT, DEFAULT_VISION_INTERMITTENT_DROPOUT,
    DEFAULT_VISION_INTERMITTENT_PERMILLE, DEFAULT_VISION_LOCKED_PERMILLE,
    DEFAULT_VISION_MAX_FULL_SEARCH_PERMILLE, DEFAULT_VISION_SESSION_OCTAVES,
    DEFAULT_VISION_SESSION_WINDOW, McuVisionSessionLedger, VisionDistStats, VisionSessionConfig,
    VisionSessionCounts, VisionSessionOutcome, VisionSessionSample, VisionSessionSnapshot,
    VisionTrackingHealth, popcount_u64, write_vision_session_json,
};
pub use mcu_watchdog::{
    DEFAULT_WATCHDOG_TASKS, DEFAULT_WATCHDOG_WINDOW, HeartbeatGapStats, McuWatchdogSupervisor,
    WATCHDOG_BREADCRUMB_LEN, WATCHDOG_BREADCRUMB_MAGIC, WATCHDOG_BREADCRUMB_VERSION,
    WATCHDOG_NO_TASK, WatchdogAction, WatchdogBreadcrumbError, WatchdogCrashBreadcrumb,
    WatchdogDecision, WatchdogError, WatchdogSnapshot, WatchdogTaskConfig, WatchdogTaskSnapshot,
    write_watchdog_json,
};
pub use mcu_work_scheduler::{
    DEFAULT_EWMA_ALPHA_SHIFT, DEFAULT_HEAVY_JOB_THRESHOLD_US, DEFAULT_WORK_SCHEDULER_JOBS,
    DEFAULT_WORK_SCHEDULER_WINDOW, McuFrameWorkScheduler, WORK_JOB_TAG_LEN, WorkDistStats,
    WorkJobConfig, WorkJobSnapshot, WorkSchedulerConfig, WorkSchedulerError, WorkSchedulerHealth,
    WorkSchedulerSnapshot, sanitize_work_job_tag, update_ewma_u32, write_work_scheduler_json,
};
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
