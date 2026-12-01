//! Re-exports for `#![no_std]` MCU telemetry, control, and receipt monitors.

pub use super::mcu_ae_budget::{
    AE_UNITY_Q8, AeBudgetCommand, AeBudgetConfig, AeBudgetDistStats, AeBudgetSnapshot,
    AeBudgetState, AeMeterSample, BANDING_50HZ_HALF_CYCLE_US, BANDING_60HZ_HALF_CYCLE_US,
    DEFAULT_AE_BUDGET_OCTAVES, DEFAULT_AE_BUDGET_WINDOW, McuBudgetCappedAeController,
    mul_q8_round_u32, ratio_q8_u32, write_ae_budget_json,
};
pub use super::mcu_alert_engine::{
    ActiveAlert, AlertCode, AlertPolicyConfig, AlertSeverity, AlertSubsystem, AlertSummary,
    DEFAULT_MAX_ALERTS, McuDiagnosticAlertEngine, evaluate_diagnostics_bundle, write_alerts_json,
};
pub use super::mcu_architecture_audit_receipt::{
    ARCH_AUDIT_TAG_LEN, ARCH_MASK_ALL, ARCH_MASK_DUAL_CORE, ARCH_MASK_MEM_TIER, ARCH_MASK_XIP,
    ARCH_TAG_DUAL_CORE, ARCH_TAG_MEM_TIER, ARCH_TAG_NONE, ARCH_TAG_XIP, ArchitectureAuditConfig,
    ArchitectureAuditInputs, ArchitectureAuditReceipt, ArchitectureAuditVerdict, DAA1_MAGIC,
    DAA1_VERSION, DAA1_WIRE_LEN, DEFAULT_ARCH_BOTTLENECKED_PENALTY, DEFAULT_ARCH_FAULTED_PENALTY,
    Daa1Error, McuArchitectureAuditReceipt, decode_daa1, encode_daa1,
    write_architecture_audit_receipt_json,
};
pub use super::mcu_awb_controller::{
    AWB_CCT_CEILING_KELVIN, AWB_CCT_FLOOR_KELVIN, AWB_GAIN_Q8_HW_CEILING, AWB_GAIN_Q8_UNIT,
    AWB_PRESET_DAYLIGHT_Q8, AWB_PRESET_FLUORESCENT_Q8, AWB_PRESET_TUNGSTEN_Q8, AwbCommand,
    AwbConfig, AwbMode, McuAwbGainController, estimate_cct_kelvin, write_awb_json,
};
pub use super::mcu_boot_health::{
    BootDecision, BootHealthAbSelection, BootHealthBlobError, BootResetReason, BootSlotState,
    DEFAULT_MAX_BOOT_ATTEMPTS, DEFAULT_STABLE_FRAMES_REQUIRED, MCU_BOOT_HEALTH_LEN,
    MCU_BOOT_HEALTH_MAGIC, MCU_BOOT_HEALTH_PAYLOAD_LEN, MCU_BOOT_HEALTH_VERSION,
    McuBootHealthAbStore, McuBootHealthBlob, McuBootHealthGuard, write_boot_health_json,
};
pub use super::mcu_boot_loop_guard::{
    BOOT_LOOP_MAGIC, BOOT_LOOP_RECORD_LEN, BOOT_LOOP_VERSION, BootLoopAction, BootLoopConfig,
    BootLoopError, BootLoopSnapshot, BootLoopState, DEFAULT_HALT_DIAGNOSTIC_STREAK,
    DEFAULT_HEALTHY_UPTIME_S, DEFAULT_ROLLBACK_OTA_STREAK, DEFAULT_SAFE_MODE_STREAK,
    McuBootLoopGuard, ResetCause, write_boot_loop_json,
};
pub use super::mcu_boot_selftest::{
    BootReadiness, BootSelfTestSnapshot, DEFAULT_BOOT_SELFTEST_CHECKS, McuBootSelfTestLedger,
    SELFTEST_TAG_LEN, SelfTestError, SelfTestOutcome, SelfTestRecord, sanitize_selftest_tag,
    sanitize_selftest_tag_bytes, write_boot_selftest_json,
};
pub use super::mcu_byte_ring::{McuAtomicByteRing, McuRingStats, write_ring_stats_json};
pub use super::mcu_cache_perf_monitor::{
    CacheDistStats, CachePerfConfig, CachePerfCounts, CachePerfOutcome, CachePerfSample,
    CachePerfSnapshot, CachePerfVerdict, DEFAULT_CACHE_PERF_OCTAVES, DEFAULT_CACHE_PERF_WINDOW,
    DEFAULT_CACHE_SAT_L1D_PERMILLE, DEFAULT_CACHE_SAT_L1I_PERMILLE, DEFAULT_CACHE_SAT_STALL_P99_US,
    DEFAULT_CACHE_THRASH_L1D_PERMILLE, DEFAULT_CACHE_THRASH_L1I_PERMILLE,
    DEFAULT_CACHE_THRASH_STALL_P99_US, McuCachePerfMonitor, write_cache_perf_health_json,
};
pub use super::mcu_calib_blob::{
    CalibrationAbSelection, CalibrationBlobError, CalibrationSource, MCU_CALIB_BLOB_LEN,
    MCU_CALIB_BLOB_MAGIC, MCU_CALIB_BLOB_PAYLOAD_LEN, MCU_CALIB_BLOB_VERSION,
    McuCalibrationAbStore, McuCalibrationBlob, McuCameraExtrinsics, QUAT_Q15_NORM_SQ_MAX,
    QUAT_Q15_NORM_SQ_MIN, validate_calibration, write_calibration_json,
};
pub use super::mcu_calib_drift::{
    CalibDriftConfig, CalibDriftCounts, CalibDriftDistStats, CalibDriftLastFrame,
    CalibDriftOutcome, CalibDriftSample, CalibDriftSnapshot, CalibrationHealth,
    DEFAULT_CALIB_DRIFT_OCTAVES, DEFAULT_CALIB_DRIFT_WINDOW, DEFAULT_DRIFTING_PERMILLE,
    DEFAULT_DRIFTING_POSE_FLIPS, DEFAULT_DRIFTING_REPROJ_P99_MPX, DEFAULT_HIGH_REPROJ_MPX,
    DEFAULT_RECALIBRATE_DRIFT_PERMILLE, DEFAULT_RECALIBRATE_POSE_FLIPS,
    DEFAULT_RECALIBRATE_REPROJ_P99_MPX, McuCalibrationDriftMonitor, focal_drift_permille,
    write_calib_drift_json,
};
pub use super::mcu_calib_health::{
    CalibHealthState, DEFAULT_CALIB_HEALTH_WINDOW, DEFAULT_COMMIT_SAMPLES, DEFAULT_DRIFT_DEBOUNCE,
    DEFAULT_MAX_DRIFT_PERMILLE, DEFAULT_MAX_REPROJ_MILLI_PX, DEFAULT_MAX_SPREAD_PERMILLE,
    FX_X10_LOWER_BOUND, FX_X10_UPPER_BOUND, McuCalibHealthConfig, McuCalibHealthMonitor,
    McuCalibHealthSummary, write_calib_health_json,
};
pub use super::mcu_calib_session::{
    CALIB_GRID_CELLS, CALIB_GRID_COLS, CALIB_GRID_ROWS, CALIB_SCALE_ALL, CALIB_SCALE_FAR,
    CALIB_SCALE_MID, CALIB_SCALE_NEAR, CALIB_TILT_ALL, CALIB_TILT_PITCH_NEG, CALIB_TILT_PITCH_POS,
    CALIB_TILT_YAW_NEG, CALIB_TILT_YAW_POS, CalibCaptureDecision, CalibObservation,
    CalibRejectReason, CalibSessionConfig, CalibSessionSnapshot, McuSensorCalibSession,
    write_calib_session_json,
};
pub use super::mcu_calibration_integrity_monitor::{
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
pub use super::mcu_camera_fault::{
    CAM_FAULT_BLANK_ZERO, CAM_FAULT_BUS_UNDERRUN, CAM_FAULT_CSI_TIMEOUT, CAM_FAULT_FIFO_OVERFLOW,
    CAM_FAULT_FLAT_CONSTANT, CAM_FAULT_GREEN_STALL, CAM_FAULT_MASK_ALL, CAM_FAULT_STATIC_BARS,
    CameraFaultConfig, CameraFaultOutcome, CameraFaultSnapshot, CameraFaultState,
    CameraRecoveryAction, DEFAULT_CAMERA_FAULT_WINDOW, DEFAULT_CAMERA_INITIAL_BACKOFF_US,
    MAX_CAMERA_BACKOFF_US, McuCameraFaultDetector, write_fault_json,
};
pub use super::mcu_camera_frame_integrity::{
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
pub use super::mcu_camera_transport_budget_monitor::{
    CamTransportDistStats, CameraPixelEncoding, CameraTransportBudgetConfig,
    CameraTransportBudgetSnapshot, CameraTransportBudgetSummary, CameraTransportKind,
    CameraTransportLimiter, CameraTransportSample, DCT1_MAGIC, DCT1_VERSION, DCT1_WIRE_LEN,
    DEFAULT_CAM_DISPLAY_SCANOUT_KBPS, DEFAULT_CAM_MEMORY_BW_KBPS, DEFAULT_CAM_TRANSPORT_BW_KBPS,
    DEFAULT_CAM_TRANSPORT_HEIGHT, DEFAULT_CAM_TRANSPORT_TARGET_FPS_X10,
    DEFAULT_CAM_TRANSPORT_WIDTH, DEFAULT_CAM_TRANSPORT_WINDOW, Dct1Error,
    McuCameraTransportBudgetMonitor, bandwidth_kbps_to_fps_x10, compute_headroom_pct, decode_dct1,
    encode_dct1, memory_bus_bytes_per_frame, write_camera_transport_budget_json,
};
pub use super::mcu_command_queue::{
    CmdAckStatus, CmdEnqueueOutcome, CmdEnqueuePolicy, CommandQueueSnapshot, ControlCmdKind,
    DEFAULT_CMD_ACK_WINDOW, DEFAULT_CMD_QUEUE_CAP, McuCommandAck, McuCommandQueue,
    McuControlCommand, write_command_queue_json,
};
pub use super::mcu_compute_efficiency_receipt::{
    BOTTLENECK_TAG_BARRIER, BOTTLENECK_TAG_CORE_IMB, BOTTLENECK_TAG_CORE_SAT, BOTTLENECK_TAG_NONE,
    BOTTLENECK_TAG_XIP_BUS, BOTTLENECK_TAG_XIP_BW, COMPUTE_EFF_MASK_ALL,
    COMPUTE_EFF_MASK_DUAL_CORE, COMPUTE_EFF_MASK_FLASH_XIP, COMPUTE_EFF_TAG_LEN,
    ComputeEfficiencyConfig, ComputeEfficiencyInputs, ComputeEfficiencyReceipt,
    ComputeEfficiencyVerdict, DCE1_MAGIC, DCE1_VERSION, DCE1_WIRE_LEN,
    DEFAULT_EFF_CORE_SAT_PENALTY, DEFAULT_EFF_CORE_SKEW_PENALTY, DEFAULT_EFF_XIP_BUS_PENALTY,
    DEFAULT_EFF_XIP_BW_PENALTY, Dce1Error, McuComputeEfficiencyReceipt, decode_dce1, encode_dce1,
    write_compute_efficiency_receipt_json,
};
pub use super::mcu_config_blob::{
    ConfigAbSelection, ConfigBlobError, ConfigSlot, MCU_CONFIG_BLOB_LEN, MCU_CONFIG_BLOB_MAGIC,
    MCU_CONFIG_BLOB_PAYLOAD_LEN, MCU_CONFIG_BLOB_VERSION, McuCameraDefaults, McuConfigAbStore,
    McuConfigBlob, McuPinholeCalib,
};
pub use super::mcu_coplanar_consensus::{
    COPLANAR_ALIGN_Q10_UNIT, CoplanarConsensusConfig, CoplanarConsensusCounts,
    CoplanarConsensusHealth, CoplanarConsensusOutcome, CoplanarConsensusSample,
    CoplanarConsensusSnapshot, CoplanarDistStats, DEFAULT_COPLANAR_OCTAVES,
    DEFAULT_COPLANAR_WINDOW, DEFAULT_REQUIRED_INLIERS, McuCoplanarConsensusMonitor,
    write_coplanar_consensus_json,
};
pub use super::mcu_core_balance::{
    CoreBalanceConfig, CoreBalanceCounts, CoreBalanceDistStats, CoreBalanceHealth,
    CoreBalanceOutcome, CoreBalanceSample, CoreBalanceSnapshot, DEFAULT_CORE_BALANCE_OCTAVES,
    DEFAULT_CORE_BALANCE_WINDOW, DEFAULT_CORE_SATURATED_PERMILLE,
    DEFAULT_CORE_SATURATED_WINDOW_PERMILLE, DEFAULT_CORE_SKEWED_IMBALANCE_PERMILLE,
    DEFAULT_CORE_SKEWED_WINDOW_PERMILLE, DEFAULT_CORE_STARVE_BUSY_PERMILLE,
    DEFAULT_CORE_STARVE_IDLE_PERMILLE, DEFAULT_CORE_STARVED_WINDOW_PERMILLE,
    McuDualCoreBalanceMonitor, core_imbalance_permille, core_parallel_efficiency_permille,
    write_core_balance_json,
};
pub use super::mcu_diag_archive::{
    ArchiveIter, ArchiveRecordOutcome, ArchiveState, ArchiveTempStats, ArchiveTriggerConfig,
    ArchiveTriggerReason, DEFAULT_ARCHIVE_ALERT_TRIGGER_MASK, DEFAULT_ARCHIVE_CAP, DFDA_HEADER_LEN,
    DFDA_MAGIC, DFDA_VERSION, DfdaError, DfdaSummary, FLIGHT_RECORD_LEN, FlightFrameRecord,
    McuFieldDiagnosticArchive, decode_dfda_v1, write_dfda_summary_json,
};
pub use super::mcu_diag_ring::{
    DEFAULT_DIAG_FAULTS_CAP, DEFAULT_DIAG_SNAPSHOTS_CAP, DiagFaultRecord, DiagFreezePolicy,
    DiagSnapshotRecord, McuDiagRing, write_diag_ring_json_no_std,
};
pub use super::mcu_discovery_schedule_monitor::{
    DEFAULT_DISCOVERY_OCTAVES, DEFAULT_DISCOVERY_OVERLOADED_BARRIERS_X100,
    DEFAULT_DISCOVERY_OVERLOADED_RATIO_X100, DEFAULT_DISCOVERY_OVERLOADED_SLICE_P99_US,
    DEFAULT_DISCOVERY_SKEWED_BARRIERS_X100, DEFAULT_DISCOVERY_SKEWED_RATIO_X100,
    DEFAULT_DISCOVERY_SKEWED_SLICE_P99_US, DEFAULT_DISCOVERY_TIERS, DEFAULT_DISCOVERY_WINDOW,
    DISCOVERY_NO_TIER, DISCOVERY_TIER_TAG_LEN, DiscoveryDistStats, DiscoveryScheduleConfig,
    DiscoveryScheduleError, DiscoveryScheduleSnapshot, DiscoveryScheduleVerdict,
    DiscoverySliceSample, DiscoveryTierCounts, DiscoveryTierSnapshot, McuDiscoveryScheduleMonitor,
    ratio_x100_u32, sanitize_discovery_tier_tag, write_discovery_schedule_json,
};
pub use super::mcu_display_pipeline_monitor::{
    DEFAULT_DISPLAY_FB_PIXELS, DEFAULT_DISPLAY_OCTAVES, DEFAULT_DISPLAY_TARGET_PERIOD_US,
    DEFAULT_DISPLAY_WINDOW, DEFAULT_TEARING_REDRAW_P99_PERMILLE, DEFAULT_TEARING_SKIPPED_COMMITS,
    DEFAULT_TEARING_VSYNC_TIMEOUTS, DEFAULT_UNDERRUN_COUNT_THRESHOLD,
    DEFAULT_UNDERRUN_SKIP_RATE_PERMILLE, DEFAULT_UNDERRUN_VSYNC_TIMEOUTS, DisplayCommitOutcome,
    DisplayCommitSample, DisplayDistStats, DisplayPipelineConfig, DisplayPipelineCounts,
    DisplayPipelineSnapshot, DisplayVerdict, McuDisplayPipelineMonitor, fps_x10_u32,
    write_display_pipeline_health_json,
};
pub use super::mcu_display_subsystem_receipt::{
    DDP1_MAGIC, DDP1_VERSION, DDP1_WIRE_LEN, DEFAULT_DISPLAY_DEGRADED_PENALTY,
    DEFAULT_DISPLAY_FAULTED_PENALTY, DISPLAY_MASK_ALL, DISPLAY_MASK_DSI_PHY, DISPLAY_MASK_PIPELINE,
    DISPLAY_MASK_SPI_DMA, DISPLAY_SUBSYSTEM_TAG_LEN, DISPLAY_TAG_DSI_PHY, DISPLAY_TAG_NONE,
    DISPLAY_TAG_PIPELINE, DISPLAY_TAG_SPI_DMA, Ddp1Error, DisplaySubsystemConfig,
    DisplaySubsystemInputs, DisplaySubsystemReceipt, DisplaySubsystemVerdict,
    McuDisplaySubsystemReceipt, decode_ddp1, encode_ddp1, write_display_subsystem_receipt_json,
};
pub use super::mcu_dma_contention::{
    DEFAULT_DMA_BUS_BUDGET_KIB_PER_S, DEFAULT_DMA_CHANNELS, DEFAULT_DMA_CONTENDED_STALL_US,
    DEFAULT_DMA_CONTENDED_UTIL_PERMILLE, DEFAULT_DMA_CONTENTION_OCTAVES,
    DEFAULT_DMA_CONTENTION_WINDOW, DEFAULT_DMA_SATURATED_STALL_US,
    DEFAULT_DMA_SATURATED_UTIL_PERMILLE, DEFAULT_DMA_UNDERRUN_THRESHOLD, DMA_CHANNEL_TAG_LEN,
    DmaBusHealth, DmaBusOutcome, DmaBusSnapshot, DmaChannelSample, DmaChannelSnapshot,
    DmaContentionConfig, DmaContentionError, DmaDistStats, McuDmaBusContentionMonitor,
    bytes_to_kib_per_s, sanitize_dma_channel_tag, write_dma_contention_json,
};
pub use super::mcu_dsi_display_phy_monitor::{
    DEFAULT_DSI_EXPECTED_PCLK_KHZ, DEFAULT_DSI_EXPECTED_REFRESH_MHZ, DEFAULT_DSI_LANE_COUNT,
    DEFAULT_DSI_MAX_COMMIT_US, DEFAULT_DSI_MAX_TEAR_EVENTS, DEFAULT_DSI_MAX_UNDERRUNS,
    DEFAULT_DSI_PHY_WINDOW, DsiDisplayDistStats, DsiDisplayPhyConfig, DsiDisplayPhySample,
    DsiDisplayPhySnapshot, DsiDisplayPhyVerdict, McuDsiDisplayPhyMonitor, refresh_mhz_to_period_us,
    write_dsi_display_phy_json,
};
pub use super::mcu_dual_core_barrier_monitor::{
    DEFAULT_DUAL_CORE_BARRIER_WINDOW, DEFAULT_MAX_BARRIER_WAIT_US, DEFAULT_MAX_BARRIERS_PER_FRAME,
    DEFAULT_MAX_CORE_UTIL_PERMILLE, DEFAULT_MAX_IMBALANCE_PERMILLE, DualCoreBalanceVerdict,
    DualCoreBarrierConfig, DualCoreBarrierSample, DualCoreBarrierSnapshot, DualCoreDistStats,
    McuDualCoreBarrierMonitor, write_dual_core_balance_json,
};
pub use super::mcu_exposure_pacer::{
    AntiFlickerMode, ExposureCommand, ExposureConfig, ExposureMode, FLICKER_PERIOD_50HZ_US,
    FLICKER_PERIOD_60HZ_US, GAIN_Q8_UNIT, McuExposurePacer, write_exposure_json,
};
pub use super::mcu_exposure_telemetry::{
    DEFAULT_BUDGET_LIMITED_WINDOW_PERMILLE, DEFAULT_CLIP_PERMILLE_LIMIT,
    DEFAULT_CLIPPED_WINDOW_PERMILLE, DEFAULT_DARK_LUMA_FLOOR, DEFAULT_DARK_PERMILLE_LIMIT,
    DEFAULT_DIM_HIGH_GAIN_WINDOW_PERMILLE, DEFAULT_EXPOSURE_FAULT_FRAMES,
    DEFAULT_EXPOSURE_TELEMETRY_OCTAVES, DEFAULT_EXPOSURE_TELEMETRY_WINDOW, DEFAULT_WARN_GAIN_Q8,
    ExposureDistStats, ExposureHealth, ExposureTelemetryConfig, ExposureTelemetryOutcome,
    ExposureTelemetrySample, ExposureTelemetrySnapshot, ExposureWindowCounts,
    McuExposureTelemetryMonitor, write_exposure_telemetry_json,
};
pub use super::mcu_fault_event::{
    FAULT_BIT_BLANK_FRAME, FAULT_BIT_CSI_TIMEOUT, FAULT_BIT_DMA_UNDERRUN, FAULT_BIT_ISP_ERROR,
    FAULT_BIT_SENSOR_ERROR, FAULT_MASK_ALL, McuCameraFault, McuFaultCounts, McuFaultEvent,
    McuFrameHealthSample, McuWatchdogState, PIPELINE_ID_NONE,
};
pub use super::mcu_fault_watchdog::{
    DEFAULT_CAPTURE_TIMEOUT_US, DEFAULT_CONSECUTIVE_FAULT_LIMIT, DEFAULT_INITIAL_BACKOFF_US,
    DEFAULT_RECOVERY_HEALTHY_FRAMES, MAX_WATCHDOG_BACKOFF_US, McuFaultWatchdog,
    McuFaultWatchdogConfig, McuWatchdogAction, McuWatchdogOutcome,
};
pub use super::mcu_flash_xip_bench_monitor::{
    DEFAULT_EXPECTED_FLASH_MHZ, DEFAULT_FLASH_XIP_WINDOW, DEFAULT_MAX_ICACHE_MISS_PERMILLE,
    DEFAULT_MAX_XIP_STALL_US, DEFAULT_REQUIRED_EXT_RAM_KB_S, DEFAULT_REQUIRED_XIP_KB_S,
    FlashBusMode, FlashXipBenchConfig, FlashXipBenchSample, FlashXipBenchSnapshot,
    FlashXipDistStats, FlashXipVerdict, McuFlashXipBenchMonitor, theoretical_xip_peak_kb_s,
    write_flash_xip_bench_json,
};
pub use super::mcu_fleet_beacons::{
    BeaconDecodeError, BeaconIngestEvent, BeaconIngestKind, DEFAULT_BEACON_STALE_TIMEOUT_MS,
    DEFAULT_FLEET_BEACON_NODES, FleetBeaconNodeEntry, FleetBeaconsSnapshot, FleetTempDistStats,
    FleetU32DistStats, McuFleetBeaconAggregator, write_fleet_beacons_json,
};
pub use super::mcu_fleet_clock::{
    ClockLockState, ClockSnapshot, DEFAULT_CLOCK_WINDOW, DEFAULT_DRIFT_INTERVAL_FLOOR_US,
    DEFAULT_HOLDOVER_EXPIRE_US, DEFAULT_HOLDOVER_TIMEOUT_US, DEFAULT_LOCK_RESIDUAL_US,
    DEFAULT_LOCK_SAMPLES_REQUIRED, DEFAULT_MAX_DRIFT_PPM_Q8, DEFAULT_MAX_RTT_US,
    DEFAULT_MAX_SLEW_STEP_US, DEFAULT_RTT_SPIKE_MARGIN_US, DEFAULT_RTT_SPIKE_RATIO_X100,
    DEFAULT_STEP_THRESHOLD_US, FleetClockConfig, McuFleetClockDiscipline, write_clock_json,
};
pub use super::mcu_fleet_executive_rollup::{
    DEFAULT_FLEET_EXEC_NODES, DEFAULT_FLEET_EXEC_OCTAVES, DEFAULT_FLEET_EXEC_STALE_MS,
    DEFAULT_FLEET_EXEC_WINDOW, EXEC_BEACON_LEN, EXEC_BEACON_MAGIC, EXEC_BEACON_VERSION,
    ExecBeaconError, ExecutiveBeacon, FleetExecNodeSnapshot, FleetExecutiveConfig,
    FleetExecutiveRollupSnapshot, FleetExecutiveVerdict, FleetIngestOutcome, FleetLatencyDistStats,
    McuFleetExecutiveRollup, decode_executive_beacon, encode_executive_beacon,
    write_fleet_executive_rollup_json,
};
pub use super::mcu_fleet_peers::{
    DEFAULT_MAX_FLEET_PEERS, DEFAULT_STALE_TIMEOUT_MS, FleetPeerIter, FleetPeerRole,
    FleetPeersSnapshot, FleetTempStats, McuFleetPeerTable, PeerEntry, PeerUpdate,
    PeerUpsertOutcome, write_fleet_peers_json,
};
pub use super::mcu_focus_assist::{
    DEFAULT_FLAT_MAX_GRAD_FLOOR, DEFAULT_FLAT_SHARPNESS_FLOOR_X100, DEFAULT_FOCUS_WINDOW,
    DEFAULT_LOCK_PERMILLE, DEFAULT_LOCK_STREAK_REQUIRED, DEFAULT_NEAR_PEAK_PERMILLE,
    DEFAULT_TREND_DEADBAND_PERMILLE, DEFAULT_UNLOCK_PERMILLE, FocusAssistState, FocusTrend,
    McuFocusAssistConfig, McuFocusAssistMeter, McuFocusAssistSummary, write_focus_assist_json,
};
pub use super::mcu_frame_budget::{
    DEADLINE_30FPS_US, DEADLINE_60FPS_US, DEFAULT_COMMIT_RESERVE_US, FrameBudgetOutcome,
    McuFrameBudgetConfig, McuFrameBudgetGuard, SHED_BIT_CUBES, SHED_BIT_HUD, SHED_BIT_PREVIEW,
    SHED_BIT_STAGE, write_frame_budget_json_no_std,
};
pub use super::mcu_frame_budget_governor::{
    BudgetPressure, DEFAULT_BUDGET_GOVERNOR_WINDOW, DEFAULT_DENSE_TRACKED_THRESHOLD,
    DEFAULT_HEADROOM_US, DEFAULT_MAX_FALLBACK_ROIS, DEFAULT_RECOVERY_ROI_COST_US,
    DEFAULT_TARGET_PERIOD_US, DEFAULT_TIGHT_SLACK_US, FrameBudgetGovernorConfig,
    FrameBudgetGovernorSnapshot, FrameBudgetPlan, FrameStageCosts, McuFrameBudgetGovernor,
    StageBudgetHints, write_budget_json,
};
pub use super::mcu_frame_pacer::{
    DEFAULT_FRAME_PACER_MARGIN_US, DEFAULT_FRAME_PACER_OCTAVES, DEFAULT_FRAME_PACER_WINDOW,
    DEFAULT_LOCKED_ON_TIME_PERMILLE, DEFAULT_SLIPPING_ON_TIME_PERMILLE,
    DEFAULT_SLIPPING_SINGLE_SLIPS, DEFAULT_STALLED_ON_TIME_PERMILLE, DEFAULT_STALLED_SEVERE_SLIPS,
    DEFAULT_STALLED_VSYNC_TIMEOUTS, FramePacerDisciplineConfig, FramePacerSnapshot,
    FramePacingHealth, FramePacingOutcome, FramePacingSample, FrameSlipClass, FrameSlipCounts,
    McuFramePacerDiscipline, PacingLatencyStats, classify_frame_period, write_frame_pacer_json,
};
pub use super::mcu_frame_pacing_advisor::{
    DEFAULT_INITIAL_VTS, DEFAULT_LINE_TIME_NS, DEFAULT_PACING_ADVISOR_WINDOW,
    DEFAULT_PACING_HYSTERESIS_FRAMES, DEFAULT_SOF_CLIFF_MARGIN_US, DEFAULT_SPEEDUP_DEADBAND_US,
    DEFAULT_VTS_CEILING, DEFAULT_VTS_FLOOR, FramePacingAdvisorConfig, FramePacingAdvisorSnapshot,
    McuFramePacingAdvisor, PacingAction, PacingAdvisorSample, PacingAdvisorVerdict,
    PacingDistStats, period_us_to_vts_ceil, vts_to_fps_x10, vts_to_period_us,
    write_frame_pacing_advisor_json,
};
pub use super::mcu_full_fleet_health_rollup::{
    DEFAULT_FULL_FLEET_NODES, DEFAULT_FULL_FLEET_STALE_MS, DFF1_MAGIC, DFF1_VERSION, DFF1_WIRE_LEN,
    Dff1Error, FULL_FLEET_NODE_ID_LEN, FullFleetConfig, FullFleetHealthSummary,
    FullFleetIngestOutcome, McuFullFleetHealthRollup, decode_dff1, encode_dff1,
    write_full_fleet_health_json,
};
pub use super::mcu_full_node_health_receipt::{
    DEFAULT_FULL_NODE_DEGRADED_PENALTY, DEFAULT_FULL_NODE_FAULTED_PENALTY, DFN1_MAGIC,
    DFN1_VERSION, DFN1_WIRE_LEN, Dfn1Error, FULL_NODE_DOMAIN_COUNT, FULL_NODE_DOMAIN_MASK_ALL,
    FULL_NODE_TAG_LEN, FullNodeDomain, FullNodeDomainEntry, FullNodeHealthConfig,
    FullNodeHealthInputs, FullNodeHealthReceipt, FullNodeVerdict, McuFullNodeHealthReceipt,
    decode_dfn1, encode_dfn1, write_full_node_health_receipt_json,
};
pub use super::mcu_health_beacon::{
    BEACON_TEMP_NA, BEACON_WORST_NONE, HEALTH_BEACON_LEN, HEALTH_BEACON_MAGIC, HealthBeaconError,
    HealthBeaconMeta, McuCompactHealthBeacon, fnv1a_node_id_hash, pack_rollup_verdicts,
    unpack_verdict, write_health_beacon_json,
};
pub use super::mcu_health_rollup::{
    DEFAULT_CRITICAL_PENALTY_PERMILLE, DEFAULT_DEGRADED_PENALTY_PERMILLE,
    DEFAULT_WARN_PENALTY_PERMILLE, HealthRollupConfig, LatencyGuardSummary, McuSystemHealthRollup,
    ROLLUP_SUBSYSTEM_COUNT, RollupSubsystem, StageProfilerSummary, SubsystemRollupEntry,
    SubsystemVerdict, SystemHealthInputs, SystemHealthRollup, write_health_rollup_json,
};
pub use super::mcu_i2c_bus_health_monitor::{
    DEFAULT_I2C_BUSES, DEFAULT_I2C_CONTENDED_ERR_PERMILLE, DEFAULT_I2C_CONTENDED_RECOVERIES,
    DEFAULT_I2C_CONTENDED_TXN_P99_US, DEFAULT_I2C_FAULTED_ERR_PERMILLE,
    DEFAULT_I2C_FAULTED_RECOVERIES, DEFAULT_I2C_FAULTED_TIMEOUTS, DEFAULT_I2C_FAULTED_TXN_P99_US,
    DEFAULT_I2C_OCTAVES, DEFAULT_I2C_WINDOW, I2C_BUS_TAG_LEN, I2C_NO_BUS, I2cBusError,
    I2cBusHealthConfig, I2cBusHealthSnapshot, I2cBusSnapshot, I2cBusVerdict, I2cDistStats,
    I2cTxnSample, I2cTxnStatus, McuI2cBusHealthMonitor, sanitize_i2c_bus_tag,
    write_i2c_bus_health_json,
};
pub use super::mcu_isr_latency_monitor::{
    DEFAULT_ISR_BUSY_DUTY_PERMILLE, DEFAULT_ISR_BUSY_HANDLER_P99_US, DEFAULT_ISR_BUSY_MISSED,
    DEFAULT_ISR_BUSY_OVERRUNS, DEFAULT_ISR_IRQS, DEFAULT_ISR_OCTAVES,
    DEFAULT_ISR_OVERRUN_BUDGET_US, DEFAULT_ISR_STORM_DUTY_PERMILLE,
    DEFAULT_ISR_STORM_HANDLER_P99_US, DEFAULT_ISR_STORM_MISSED, DEFAULT_ISR_STORM_OVERRUNS,
    DEFAULT_ISR_WINDOW, ISR_IRQ_TAG_LEN, ISR_NO_IRQ, IrqCounts, IrqSlotSnapshot, IsrDistStats,
    IsrFireSample, IsrLatencyConfig, IsrLatencySnapshot, IsrMonitorError, IsrVerdict,
    McuIsrLatencyMonitor, sanitize_isr_irq_tag, write_isr_latency_health_json,
};
pub use super::mcu_latency_guard::{
    DEFAULT_CHRONIC_BREACH_COUNT, DEFAULT_CHRONIC_BREACH_STREAK, DEFAULT_HYSTERESIS_CLEAN_FRAMES,
    DEFAULT_LATENCY_GUARD_STAGES, DEFAULT_LATENCY_GUARD_WINDOW, DEFAULT_MARGIN_TIGHT_PERMILLE,
    LATENCY_GUARD_TAG_LEN, LatencyGuardConfig, LatencyGuardError, LatencyGuardOutcome,
    LatencyGuardSnapshot, LatencySlaVerdict, McuMaxLatencyGuard, SlaAction,
    StageLatencyGuardSnapshot, sanitize_guard_stage_tag, write_latency_guard_json,
};
pub use super::mcu_link_health::{
    DEFAULT_DEGRADED_LOSS_PERMILLE, DEFAULT_DEGRADED_RTT_US, DEFAULT_LINK_COUNT,
    DEFAULT_LINK_RTT_WINDOW, DEFAULT_PROMOTE_STREAK_REQUIRED, LinkSlotConfig, LinkSlotSnapshot,
    LinkState, LinkTransportKind, McuLinkHealthTracker, write_links_json,
};
pub use super::mcu_media_pipeline_receipt::{
    DEFAULT_MEDIA_CRITICAL_PENALTY, DEFAULT_MEDIA_DEGRADED_PENALTY, MEDIA_PIPELINE_STAGE_COUNT,
    McuMediaPipelineReceipt, MediaPipelineConfig, MediaPipelineInputs, MediaPipelineReceipt,
    MediaStage, MediaStageEntry, MediaVerdict, write_media_pipeline_receipt_json,
};
pub use super::mcu_memory_bus::{
    DEFAULT_MEMORY_BUS_WINDOW, MEMORY_BUS_CHANNEL_NAMES, MEMORY_BUS_CHANNELS, McuMemoryBusConfig,
    McuMemoryBusGuard, McuMemoryBusSummary, MemoryBusChannel, MemoryPressure, PeakBusFrame,
    write_memory_bus_json,
};
pub use super::mcu_memory_headroom::{
    CoreStackSample, CoreStackSnapshot, DEFAULT_EXHAUSTED_OOM_EVENTS, DEFAULT_MEM_HEADROOM_OCTAVES,
    DEFAULT_MEM_HEADROOM_WINDOW, DEFAULT_PSRAM_CRITICAL_PERMILLE, DEFAULT_PSRAM_EXHAUSTED_PERMILLE,
    DEFAULT_PSRAM_TIGHT_PERMILLE, DEFAULT_SRAM_CRITICAL_PERMILLE, DEFAULT_SRAM_EXHAUSTED_PERMILLE,
    DEFAULT_SRAM_TIGHT_PERMILLE, DEFAULT_STACK_CRITICAL_PERMILLE, DEFAULT_STACK_EXHAUSTED_PERMILLE,
    DEFAULT_STACK_TIGHT_PERMILLE, HeapRegionSnapshot, MAX_MEMORY_CORES, McuMemoryHeadroomMonitor,
    MemoryHeadroomConfig, MemoryHeadroomOutcome, MemoryHeadroomSample, MemoryHeadroomSnapshot,
    MemoryHealth, MemoryUsageStats, heap_frag_permille, write_memory_headroom_json,
};
pub use super::mcu_memory_pool_profiler::{
    DEFAULT_MEMORY_POOL_OCTAVES, DEFAULT_MEMORY_POOL_WINDOW, DEFAULT_MEMORY_POOLS,
    DEFAULT_POOL_EXHAUSTED_FAILURES, DEFAULT_POOL_EXHAUSTED_UTIL_PERMILLE,
    DEFAULT_POOL_FRAG_PERMILLE, DEFAULT_POOL_HIGH_UTIL_PERMILLE, MEMORY_POOL_NONE,
    MEMORY_POOL_TAG_LEN, McuMemoryPoolProfiler, MemoryPoolConfig, MemoryPoolDistStats,
    MemoryPoolError, MemoryPoolProfilerSnapshot, MemoryPoolSample, MemoryPoolSnapshot,
    PoolHealthVerdict, pool_frag_permille, sanitize_memory_pool_tag,
    write_memory_pool_profiler_json,
};
pub use super::mcu_memory_tier_budget_monitor::{
    DEFAULT_EXPECTED_HOT_IRAM_TEXT_BYTES, DEFAULT_EXT_RAM_TOTAL_BYTES,
    DEFAULT_INTERNAL_SRAM_TOTAL_BYTES, DEFAULT_MAX_EXT_RAM_USED_BYTES,
    DEFAULT_MAX_HOT_BUFFER_EXT_SPILLS, DEFAULT_MAX_INTERNAL_SRAM_USED_BYTES,
    DEFAULT_MAX_STEADY_HEAP_DELTA_BYTES, DEFAULT_MEMORY_TIER_WINDOW, McuMemoryTierBudgetMonitor,
    MemoryTierBudgetConfig, MemoryTierBudgetSnapshot, MemoryTierDistStats, MemoryTierSample,
    MemoryTierVerdict, write_memory_tier_budget_json,
};
pub use super::mcu_mipi_csi_phy_monitor::{
    DEFAULT_CSI_EXPECTED_LANE_MBPS, DEFAULT_CSI_LANE_COUNT, DEFAULT_CSI_MAX_CRC_ERRORS,
    DEFAULT_CSI_MAX_ECC_PER_WINDOW, DEFAULT_CSI_MAX_FIFO_UNDERRUNS,
    DEFAULT_CSI_MAX_VSYNC_JITTER_US, DEFAULT_CSI_NOMINAL_VSYNC_US, DEFAULT_MIPI_CSI_WINDOW,
    McuMipiCsiPhyMonitor, MipiCsiDistStats, MipiCsiPhyConfig, MipiCsiPhySample, MipiCsiPhySnapshot,
    MipiCsiPhyVerdict, write_mipi_csi_phy_json,
};
pub use super::mcu_multicam_sync::{
    CamSyncSlotSnapshot, DEFAULT_MULTICAM_MAX_CAMS, DEFAULT_MULTICAM_SYNC_WINDOW,
    DEFAULT_STALE_CAPTURE_US, DEFAULT_SYNC_TOLERANCE_US, MULTICAM_TAG_LEN, MULTICAM_TS_MISSING,
    McuMultiCamSyncMonitor, MultiCamBundleOutcome, MultiCamDistStats, MultiCamSyncConfig,
    MultiCamSyncCounts, MultiCamSyncError, MultiCamSyncHealth, MultiCamSyncSnapshot,
    sanitize_cam_tag, write_multicam_sync_json,
};
pub use super::mcu_net_health::{
    DEFAULT_NET_DEGRADED_DROP_PERMILLE, DEFAULT_NET_DEGRADED_POLL_MAX_US,
    DEFAULT_NET_DEGRADED_RTT_MAX_US, DEFAULT_NET_FAULT_DROP_PERMILLE,
    DEFAULT_NET_FAULT_FLAP_THRESHOLD, DEFAULT_NET_FAULT_POLL_MAX_US, DEFAULT_NET_FLAP_THRESHOLD,
    DEFAULT_NET_HEALTH_OCTAVES, DEFAULT_NET_HEALTH_WINDOW, DEFAULT_NET_TCP_SOCKET_CAP,
    McuNetworkHealthMonitor, NetAddrMode, NetHealthConfig, NetHealthSnapshot, NetLatencyStats,
    NetLinkHealth, NetPollOutcome, NetPollSample, NetTrafficSnapshot, write_net_health_json,
};
pub use super::mcu_network_stack_monitor::{
    DEFAULT_NET_STACK_DEGRADED_ACL_DENIED, DEFAULT_NET_STACK_DEGRADED_MALFORMED,
    DEFAULT_NET_STACK_DEGRADED_POLL_P99_US, DEFAULT_NET_STACK_FAULTED_ACD_CONFLICTS,
    DEFAULT_NET_STACK_FAULTED_ACL_DENIED, DEFAULT_NET_STACK_FAULTED_MALFORMED,
    DEFAULT_NET_STACK_FAULTED_POLL_P99_US, DEFAULT_NET_STACK_OCTAVES, DEFAULT_NET_STACK_WINDOW,
    McuNetworkStackMonitor, NetStackDistStats, NetStackPollSample, NetStackVerdict,
    NetworkStackConfig, NetworkStackSnapshot, write_network_stack_health_json,
};
pub use super::mcu_network_time_sync_monitor::{
    DEFAULT_TIME_SYNC_HOLDOVER_ENTER_MS, DEFAULT_TIME_SYNC_HOLDOVER_EXPIRE_MS,
    DEFAULT_TIME_SYNC_LOCK_STREAK_TARGET, DEFAULT_TIME_SYNC_LOCKED_DRIFT_PPM_X10,
    DEFAULT_TIME_SYNC_LOCKED_OFFSET_US, DEFAULT_TIME_SYNC_OCTAVES,
    DEFAULT_TIME_SYNC_REJECT_STREAK_UNLOCK, DEFAULT_TIME_SYNC_UNLOCKED_DRIFT_PPM_X10,
    DEFAULT_TIME_SYNC_UNLOCKED_OFFSET_US, DEFAULT_TIME_SYNC_WINDOW, McuNetworkTimeSyncMonitor,
    NetworkTimeSyncConfig, NetworkTimeSyncSnapshot, TimeSyncDistStats, TimeSyncSample,
    TimeSyncSource, TimeSyncVerdict, write_network_time_sync_json,
};
pub use super::mcu_node_executive_receipt::{
    DEFAULT_EXECUTIVE_BLOCKED_PENALTY, DEFAULT_EXECUTIVE_DEGRADED_PENALTY, ExecutiveDomain,
    ExecutiveDomainEntry, ExecutiveVerdict, McuNodeExecutiveReceipt, NODE_EXECUTIVE_DOMAIN_COUNT,
    NodeExecutiveConfig, NodeExecutiveInputs, NodeExecutiveReceipt,
    write_node_executive_receipt_json,
};
pub use super::mcu_nvram_ring::{
    DEFAULT_NVRAM_RING_SLOTS, McuNvramRingLog, NVRAM_EVENT_KIND_COUNT, NVRAM_RECORD_LEN,
    NVRAM_RECORD_MAGIC, NVRAM_RECORD_VERSION, NvramEventKind, NvramEventRecord, NvramRecordError,
    NvramRingIter, NvramRingSnapshot, write_nvram_ring_json, write_nvram_ring_recent_json,
};
pub use super::mcu_ops_health_receipt::{
    DEFAULT_OPS_CRITICAL_PENALTY, DEFAULT_OPS_DEGRADED_PENALTY, McuOpsHealthReceipt,
    OPS_HEALTH_MONITOR_COUNT, OpsHealthConfig, OpsHealthInputs, OpsHealthMonitor, OpsHealthReceipt,
    OpsHealthVerdict, OpsMonitorEntry, write_ops_health_receipt_json,
};
pub use super::mcu_ota_rollout::{
    DEFAULT_MAX_TRIAL_BOOTS, DEFAULT_MAX_UNHEALTHY_TICKS, DEFAULT_REQUIRED_HEALTHY_TICKS,
    DEFAULT_REQUIRED_UPTIME_MS, DEFAULT_TRIAL_DEADLINE_MS, McuOtaRolloutGuard, OtaAction,
    OtaRolloutConfig, OtaRolloutSnapshot, OtaRolloutState, RollbackReason, write_ota_rollout_json,
};
pub use super::mcu_ota_update_monitor::{
    DEFAULT_OTA_FAULT_CHUNK_WRITE_P99_US, DEFAULT_OTA_FAULT_CRC_ERRORS,
    DEFAULT_OTA_FAULT_DOWNGRADE_REJECTS, DEFAULT_OTA_UPDATE_OCTAVES, DEFAULT_OTA_UPDATE_WINDOW,
    McuOtaUpdateMonitor, OtaChunkSample, OtaDistStats, OtaHealthVerdict, OtaStage, OtaUpdateConfig,
    OtaUpdateSnapshot, write_ota_update_health_json,
};
pub use super::mcu_pacer_thermal::{
    DEFAULT_JITTER_TOLERANCE_US, DEFAULT_PACER_WINDOW, FramePacerSample, McuFramePacer,
    McuFramePacerConfig, McuThermalConfig, McuThermalGuard, McuThermalPolicy, McuThermalState,
    ThermalTransition, write_pacer_thermal_json,
};
pub use super::mcu_peripherals_health_receipt::{
    DEFAULT_PERIPHERALS_DEGRADED_PENALTY, DEFAULT_PERIPHERALS_FAULTED_PENALTY,
    McuPeripheralsHealthReceipt, PERIPHERALS_MONITOR_COUNT, PeripheralsHealthConfig,
    PeripheralsHealthInputs, PeripheralsHealthReceipt, PeripheralsMonitor, PeripheralsMonitorEntry,
    PeripheralsVerdict, write_peripherals_health_receipt_json,
};
pub use super::mcu_pipeline::{
    DEFAULT_MCU_PIPELINE_STAGES, DEFAULT_MCU_PROFILER_WINDOW, FrameExecOutcome, HotReconfigTable,
    McuPipelineConfig, McuPipelinePlan, McuPipelineRunner, McuStageDesc, McuStageKind,
    PipelineConfigError, PipelineConfigPatch, PipelinePlanFull, StageExecError,
    parse_patch_pipeline_path,
};
pub use super::mcu_pipeline_bank::{
    BankFrameOutcome, DEFAULT_MCU_PIPELINE_BANK_LEN, McuBankRunner, McuPipelineBank,
    McuPipelineRoute, McuPipelineSlot, McuStageBus, PIPELINE_SLOT_NONE, PipelineBankError,
    parse_pipeline_route,
};
pub use super::mcu_platform_health_receipt::{
    DEFAULT_PLATFORM_CRITICAL_PENALTY, DEFAULT_PLATFORM_DEGRADED_PENALTY, McuPlatformHealthReceipt,
    PLATFORM_HEALTH_MONITOR_COUNT, PlatformHealthConfig, PlatformHealthInputs,
    PlatformHealthMonitor, PlatformHealthReceipt, PlatformHealthVerdict, PlatformMonitorEntry,
    write_platform_health_receipt_json,
};
pub use super::mcu_pose_stability::{
    DEFAULT_FLIP_DOT_THRESHOLD_Q20, DEFAULT_JUMP_THRESHOLD_MM, DEFAULT_POSE_MAX_GAP_FRAMES,
    DEFAULT_POSE_MAX_TAGS, DEFAULT_POSE_STABILITY_WINDOW, McuPoseStabilityMonitor, POSE_Q10_UNIT,
    POSE_Q20_UNIT, PoseDistStats, PoseObservation, PoseStabilityConfig, PoseStabilityCounts,
    PoseStabilityHealth, PoseStabilityOutcome, PoseStabilitySnapshot, PoseTagTrack, dist3_mm,
    isqrt_u32, jump_exceeds_mm, normal_dot_q20, write_pose_stability_json,
};
pub use super::mcu_power_rails::{
    DEFAULT_POE_CLASS_BUDGET_MW, DEFAULT_POWER_RAIL_WINDOW, DEFAULT_POWER_RAILS,
    McuPowerRailMonitor, PowerRailConfig, PowerRailError, PowerRailSnapshot, PowerRailsSnapshot,
    RailHealthState, RailReadingOutcome, compute_power_mw, write_power_rails_json,
};
pub use super::mcu_power_thermal_governor::{
    DEFAULT_POWER_THERMAL_OCTAVES, DEFAULT_POWER_THERMAL_WINDOW, DEFAULT_PTG_EMERGENCY_POWER_MW,
    DEFAULT_PTG_EMERGENCY_TEMP_C_X10, DEFAULT_PTG_HEAVY_POWER_MW, DEFAULT_PTG_HEAVY_TEMP_C_X10,
    DEFAULT_PTG_MILD_POWER_MW, DEFAULT_PTG_MILD_TEMP_C_X10, DEFAULT_PTG_POWER_HYST_MW,
    DEFAULT_PTG_RAIL_BROWNOUT_MV, DEFAULT_PTG_RAIL_HYST_MV, DEFAULT_PTG_RAIL_WARN_MV,
    DEFAULT_PTG_TEMP_HYST_C_X10, DEFAULT_PTG_THERMAL_LIMIT_C_X10, McuPowerThermalGovernor,
    PowerThermalConfig, PowerThermalDistStats, PowerThermalSample, PowerThermalSnapshot,
    PowerThermalVerdict, THROTTLE_EMERGENCY, THROTTLE_HEAVY, THROTTLE_MILD, THROTTLE_NONE,
    throttle_level_as_str, write_power_thermal_governor_json,
};
pub use super::mcu_quad_stability::{
    DEFAULT_MAX_DIAG_SKEW_PERMILLE, DEFAULT_MAX_JUMP_Q4, DEFAULT_MAX_OPP_SKEW_PERMILLE,
    DEFAULT_MAX_SIDE_DELTA_PERMILLE, DEFAULT_QUAD_MAX_TAGS, DEFAULT_QUAD_WINDOW,
    McuQuadStabilityConfig, McuQuadStabilityGuard, McuQuadStabilitySummary, QuadStabilitySample,
    QuadStabilityVerdict, write_quad_stability_json,
};
pub use super::mcu_relay_link_monitor::{
    DEFAULT_RELAY_LOSSY_CRC_PERMILLE, DEFAULT_RELAY_LOSSY_DROP_PERMILLE,
    DEFAULT_RELAY_LOSSY_LATENCY_P99_US, DEFAULT_RELAY_OCTAVES, DEFAULT_RELAY_SINKS,
    DEFAULT_RELAY_STALE_TIMEOUT_MS, DEFAULT_RELAY_STALLED_CRC_PERMILLE,
    DEFAULT_RELAY_STALLED_DROP_PERMILLE, DEFAULT_RELAY_STALLED_LATENCY_P99_US,
    DEFAULT_RELAY_WINDOW, McuRelayLinkMonitor, RELAY_SINK_TAG_LEN, RelayLatencyDistStats,
    RelayLinkConfig, RelayLinkError, RelayLinkHealthSnapshot, RelaySinkCounts, RelaySinkSnapshot,
    RelaySinkTxSample, RelayVerdict, sanitize_relay_sink_tag, throughput_kbps_u32,
    write_relay_link_health_json,
};
pub use super::mcu_reliability_receipt::{
    DEFAULT_RELIABILITY_DEGRADED_PENALTY, DEFAULT_RELIABILITY_FAULTED_PENALTY,
    McuReliabilityReceipt, RELIABILITY_MONITOR_COUNT, ReliabilityConfig, ReliabilityInputs,
    ReliabilityMonitor, ReliabilityMonitorEntry, ReliabilityReceipt, ReliabilityVerdict,
    write_reliability_receipt_json,
};
pub use super::mcu_resolution_scaling_monitor::{
    DEFAULT_CPU_BOUND_PERMILLE, DEFAULT_DISPLAY_BUS_BOUND_PERMILLE, DEFAULT_PSRAM_BYTES_THRESHOLD,
    DEFAULT_PSRAM_SCALING_RATIO_X100, DEFAULT_RES_SCALING_TIERS, DEFAULT_RES_SCALING_WINDOW,
    DEFAULT_XIP_BOUND_PERMILLE, DRS1_MAGIC, DRS1_VERSION, DRS1_WIRE_LEN, Drs1Error,
    McuResolutionScalingMonitor, ResScalingDistStats, ResolutionBottleneck,
    ResolutionScalingConfig, ResolutionScalingError, ResolutionScalingSnapshot,
    ResolutionScalingSummary, ResolutionTierSample, ResolutionTierSnapshot,
    compute_scaling_ratio_x100, compute_us_per_kpix, decode_drs1, encode_drs1,
    write_resolution_scaling_json,
};
pub use super::mcu_runtime_audit_receipt::{
    DEFAULT_RUNTIME_DEGRADED_PENALTY, DEFAULT_RUNTIME_FAULTED_PENALTY, McuRuntimeAuditReceipt,
    RUNTIME_AUDIT_MONITOR_COUNT, RuntimeAuditConfig, RuntimeAuditInputs, RuntimeAuditMonitor,
    RuntimeAuditMonitorEntry, RuntimeAuditReceipt, RuntimeAuditVerdict,
    write_runtime_audit_receipt_json,
};
pub use super::mcu_runtime_supervisor::{
    DEFAULT_SUPERVISOR_RING, McuFramePlan, McuRuntimeSupervisor, McuSupervisorConfig,
    McuSupervisorTick, SUPERVISOR_STAGES,
};
pub use super::mcu_sensor_clock_monitor::{
    ClockDistStats, ClockVerdict, DEFAULT_CLOCK_DRIFTING_ERR_P99_US, DEFAULT_CLOCK_DRIFTING_GAPS,
    DEFAULT_CLOCK_DRIFTING_PPM, DEFAULT_CLOCK_DRIFTING_SHORTS, DEFAULT_CLOCK_GAP_PERMILLE,
    DEFAULT_CLOCK_SHORT_PERMILLE, DEFAULT_CLOCK_UNSTABLE_ERR_P99_US, DEFAULT_CLOCK_UNSTABLE_GAPS,
    DEFAULT_CLOCK_UNSTABLE_PPM, DEFAULT_CLOCK_UNSTABLE_SHORTS, DEFAULT_SENSOR_CLOCK_OCTAVES,
    DEFAULT_SENSOR_CLOCK_PERIOD_US, DEFAULT_SENSOR_CLOCK_WINDOW, McuSensorClockMonitor,
    SensorClockConfig, SensorClockCounts, SensorClockOutcome, SensorClockSnapshot,
    fps_x10_from_period_us, period_drift_ppm_i32, write_sensor_clock_health_json,
};
pub use super::mcu_sensor_imu_monitor::{
    DEFAULT_IMU_FAULT_ACCEL_JITTER_P99_MG, DEFAULT_IMU_FAULT_FIFO_OVERFLOWS,
    DEFAULT_IMU_FAULT_GYRO_P99_MDPS, DEFAULT_IMU_FAULT_READ_ERRORS, DEFAULT_IMU_GRAVITY_MG,
    DEFAULT_IMU_OCTAVES, DEFAULT_IMU_TARGET_RATE_HZ, DEFAULT_IMU_VIB_ACCEL_JITTER_P99_MG,
    DEFAULT_IMU_VIB_BLUR_RISK_PERMILLE, DEFAULT_IMU_VIB_GYRO_P99_MDPS, DEFAULT_IMU_WINDOW,
    ImuDistStats, ImuHealthVerdict, ImuMotionSample, McuSensorImuMonitor, SensorImuConfig,
    SensorImuSnapshot, imu_accel_jitter_from_xyz_mg, imu_peak_axis_u32,
    write_sensor_imu_health_json,
};
pub use super::mcu_sensor_mode_gov::{
    DEFAULT_DOWNSHIFT_BREACHES, DEFAULT_SENSOR_MODE_CAP, DEFAULT_THERMAL_RECOVER_C_X10,
    DEFAULT_THERMAL_STEPDOWN_C_X10, DEFAULT_UPSHIFT_CLEAN_WINDOWS,
    DEFAULT_UPSHIFT_HEADROOM_PERMILLE, McuSensorModeGovernor, ModeGovernorConfig,
    ModeGovernorDecision, ModeGovernorHealth, ModeShiftReason, ModeWindowSample,
    SENSOR_MODE_TAG_LEN, SENSOR_MODE_TEMP_NA, SensorModeError, SensorModeGovSnapshot,
    SensorModeProfile, permille_of_u32, sanitize_mode_tag, write_sensor_mode_gov_json,
};
pub use super::mcu_serial_tunnel::{
    DEFAULT_SERIAL_TUNNEL_OCTAVES, DEFAULT_SERIAL_TUNNEL_WINDOW, DEFAULT_SERIAL_TX_QUEUE_CAP_BYTES,
    DEFAULT_TUNNEL_BP_DROP_PERMILLE, DEFAULT_TUNNEL_BP_QUEUE_PERMILLE,
    DEFAULT_TUNNEL_NOISY_ERROR_PERMILLE, DEFAULT_TUNNEL_STALL_TIMEOUT_MS,
    DEFAULT_TUNNEL_STALLED_ERROR_PERMILLE, DEFAULT_TUNNEL_STALLED_RTT_MAX_US,
    McuSerialTunnelMonitor, SerialTunnelConfig, SerialTunnelCounts, SerialTunnelHealth,
    SerialTunnelKind, SerialTunnelOutcome, SerialTunnelSample, SerialTunnelSnapshot,
    TunnelDistStats, write_serial_tunnel_json,
};
pub use super::mcu_spi_lcd_dma_monitor::{
    DEFAULT_EXPECTED_SPI_MHZ, DEFAULT_MAX_BYTES_PER_FRAME, DEFAULT_MAX_CPU_WAIT_US,
    DEFAULT_MAX_DMA_TX_US, DEFAULT_REQUIRED_OVERLAP_PERMILLE, DEFAULT_SPI_LCD_DMA_WINDOW,
    McuSpiLcdDmaMonitor, SpiLcdDmaConfig, SpiLcdDmaDistStats, SpiLcdDmaSample, SpiLcdDmaSnapshot,
    SpiLcdDmaVerdict, compute_dma_overlap_permille, compute_effective_kb_s, write_spi_lcd_dma_json,
};
pub use super::mcu_stage_breakdown::{
    DEFAULT_BREAKDOWN_STAGES, DEFAULT_BREAKDOWN_WINDOW, DEFAULT_DETECTOR_STAGE_NAMES,
    McuStageTimingBreakdown, PeakFrameBreakdown, write_breakdown_json, write_breakdown_line,
};
pub use super::mcu_stage_budget_profiler::{
    DEFAULT_STAGE_BUDGET_STAGES, DEFAULT_STAGE_BUDGET_WINDOW,
    DEFAULT_STAGE_CRITICAL_OVERRUN_PERMILLE, DEFAULT_STAGE_CRITICAL_SPIKES,
    DEFAULT_STAGE_FRAME_BUDGET_US, McuStageBudgetProfiler, STAGE_BUDGET_NO_STAGE,
    STAGE_BUDGET_TAG_LEN, StageBudgetDistStats, StageBudgetError, StageBudgetFrameOutcome,
    StageBudgetProfilerConfig, StageBudgetProfilerSnapshot, StageBudgetSlotSnapshot,
    StageBudgetVerdict, sanitize_stage_budget_tag, stage_util_permille_u32,
    write_stage_budget_profiler_json,
};
pub use super::mcu_stage_profiler::{
    DEFAULT_SPIKE_THRESHOLD_US, DEFAULT_STAGE_PROFILER_OCTAVES, DEFAULT_STAGE_PROFILER_STAGES,
    DEFAULT_STAGE_PROFILER_WINDOW, FrameProfileOutcome, McuPipelineStageProfiler, STAGE_IDX_NONE,
    STAGE_TAG_LEN, StageLatencyStats, StageProfilerError, WorstFrameRecord, sanitize_stage_tag,
    sanitize_stage_tag_bytes, write_stage_profiler_json,
};
pub use super::mcu_stage_snapshot::{
    MAX_SNAPSHOT_STAGES, McuStageSnapshot, McuStageSnapshotEntry,
    write_pipeline_templates_json_no_std,
};
pub use super::mcu_storage_flash_monitor::{
    DEFAULT_STORAGE_CAPACITY_KIB, DEFAULT_STORAGE_ERASE_LIMIT, DEFAULT_STORAGE_FAULT_COMMIT_P99_US,
    DEFAULT_STORAGE_FAULT_CRC_FAILURES, DEFAULT_STORAGE_FAULT_ROLLBACKS,
    DEFAULT_STORAGE_FAULT_UTIL_PERMILLE, DEFAULT_STORAGE_FAULT_WEAR_PERMILLE,
    DEFAULT_STORAGE_FLASH_OCTAVES, DEFAULT_STORAGE_FLASH_WINDOW,
    DEFAULT_STORAGE_WARN_COMMIT_P99_US, DEFAULT_STORAGE_WARN_ROLLBACKS,
    DEFAULT_STORAGE_WARN_UTIL_PERMILLE, DEFAULT_STORAGE_WARN_WEAR_PERMILLE, McuStorageFlashMonitor,
    StorageCommitSample, StorageDistStats, StorageFlashConfig, StorageFlashSnapshot,
    StorageHealthVerdict, write_storage_flash_health_json,
};
pub use super::mcu_stream_encoder_monitor::{
    DEFAULT_ENCODER_BP_ENCODE_P99_US, DEFAULT_ENCODER_BP_SKIP_PERMILLE, DEFAULT_ENCODER_OCTAVES,
    DEFAULT_ENCODER_SAT_ENCODE_P99_US, DEFAULT_ENCODER_SAT_SKIP_PERMILLE, DEFAULT_ENCODER_STREAMS,
    DEFAULT_ENCODER_WINDOW, ENCODER_STREAM_TAG_LEN, EncoderDistStats, EncoderStreamCounts,
    EncoderStreamSnapshot, EncoderVerdict, McuStreamEncoderMonitor, StreamEncodeSample,
    StreamEncoderConfig, StreamEncoderError, StreamEncoderHealthSnapshot, bitrate_kbps_u32,
    compression_ratio_x10_u32, sanitize_encoder_stream_tag, write_stream_encoder_health_json,
};
pub use super::mcu_stream_quality::{
    DEFAULT_STREAM_DOWNGRADE_STREAK, DEFAULT_STREAM_QUALITY_OCTAVES, DEFAULT_STREAM_QUALITY_WINDOW,
    DEFAULT_STREAM_TIER_KNOBS, DEFAULT_STREAM_UPGRADE_CLEAN_FRAMES, McuStreamQualityGovernor,
    STREAM_TIER_COUNT, StreamKnobs, StreamQualityConfig, StreamQualityDecision,
    StreamQualityDistStats, StreamQualitySample, StreamQualitySnapshot, StreamTier,
    write_stream_quality_json,
};
pub use super::mcu_stream_rate::{
    CongestionState, DEFAULT_CEILING_JPEG_QUALITY, DEFAULT_CEILING_PREVIEW_PERIOD_MS,
    DEFAULT_CEILING_TELEMETRY_PERIOD_MS, DEFAULT_FLOOR_JPEG_QUALITY,
    DEFAULT_FLOOR_PREVIEW_PERIOD_MS, DEFAULT_FLOOR_TELEMETRY_PERIOD_MS, DEFAULT_STREAM_RATE_WINDOW,
    McuStreamRateController, StreamRateConfig, StreamRatePlan, StreamRateSnapshot,
    write_stream_rate_json,
};
pub use super::mcu_telemetry_bundle::{
    MCU_DIAGNOSTICS_SCHEMA_VERSION, McuDiagnosticsBundle, McuTelemetryBundleWriter,
    ThermalBudgetSnapshot, write_diagnostics_bundle_json,
};
pub use super::mcu_telemetry_mux::{
    DEFAULT_FAULT_REPEAT_INITIAL_US, DEFAULT_SNAPSHOT_INTERVAL_US, FaultEmitReason,
    MAX_FAULT_REPEAT_BACKOFF_US, MAX_MUX_WIRE_LEN, McuTelemetryMux, McuTelemetryMuxConfig,
    SnapshotEmitReason, TelemetryMuxTick, write_full_status_json_no_std,
};
pub use super::mcu_thermal_headroom_advisor::{
    DEFAULT_CRIT_TEMP_MC, DEFAULT_MAX_RISE_MC_PER_S, DEFAULT_THERMAL_ADVISOR_WINDOW,
    DEFAULT_THERMAL_HYSTERESIS_MC, DEFAULT_THROTTLE_TEMP_MC, DEFAULT_WARN_TEMP_MC,
    McuThermalHeadroomAdvisor, TIME_TO_THROTTLE_INF_S, ThermalAdvice, ThermalHeadroomConfig,
    ThermalHeadroomDistStats, ThermalHeadroomSample, ThermalHeadroomSnapshot,
    compute_rise_mc_per_s, compute_time_to_throttle_s, write_thermal_headroom_advisor_json,
};
pub use super::mcu_thermal_optics::{
    CompensatedIntrinsics, DEFAULT_COMPENSATING_PERMILLE, DEFAULT_HIGH_TEMP_C_X10,
    DEFAULT_LOW_TEMP_C_X10, DEFAULT_MAX_DELTA_PERMILLE, DEFAULT_NOMINAL_BAND_C_X10,
    DEFAULT_REF_TEMP_C_X10, DEFAULT_THERMAL_OPTICS_OCTAVES, DEFAULT_THERMAL_OPTICS_WINDOW,
    McuThermalOpticsCompensator, THERMAL_OPTICS_TEMP_NA, ThermalOpticsConfig, ThermalOpticsCounts,
    ThermalOpticsDistStats, ThermalOpticsHealth, ThermalOpticsSnapshot, mul_ppm_round_u32,
    write_thermal_optics_json,
};
pub use super::mcu_thermal_power::{
    DEFAULT_THERMAL_POWER_WINDOW, DEFAULT_ZONE_PROFILES, McuThermalPowerBudget, PowerWindowStats,
    TempWindowStats, ThermalBudgetPlan, ThermalPowerBudgetConfig, ThermalPowerSample,
    ThermalPowerSnapshot, ThermalZone, ThermalZoneProfile, write_thermal_budget_json,
};
pub use super::mcu_touch_ui_latency_monitor::{
    DEFAULT_TOUCH_FAULTED_DROPS, DEFAULT_TOUCH_FAULTED_I2C_ERR_PERMILLE,
    DEFAULT_TOUCH_FAULTED_P99_US, DEFAULT_TOUCH_SLUGGISH_DROPS,
    DEFAULT_TOUCH_SLUGGISH_I2C_ERR_PERMILLE, DEFAULT_TOUCH_SLUGGISH_P99_US,
    DEFAULT_TOUCH_UI_OCTAVES, DEFAULT_TOUCH_UI_WINDOW, McuTouchUiLatencyMonitor, TouchUiConfig,
    TouchUiDistStats, TouchUiSample, TouchUiSnapshot, TouchUiVerdict, write_touch_ui_latency_json,
};
pub use super::mcu_tunnel_throughput_monitor::{
    DEFAULT_TUNNEL_TP_CONTENDED_CRC_PERMILLE, DEFAULT_TUNNEL_TP_CONTENDED_EVICTIONS,
    DEFAULT_TUNNEL_TP_CONTENDED_RESYNCS, DEFAULT_TUNNEL_TP_CONTENDED_SERVICE_P99_US,
    DEFAULT_TUNNEL_TP_LOSSY_CRC_PERMILLE, DEFAULT_TUNNEL_TP_LOSSY_RESYNCS,
    DEFAULT_TUNNEL_TP_LOSSY_SERVICE_P99_US, DEFAULT_TUNNEL_TP_OCTAVES, DEFAULT_TUNNEL_TP_WINDOW,
    McuTunnelThroughputMonitor, TunnelFrameSample, TunnelThroughputConfig, TunnelThroughputCounts,
    TunnelThroughputDistStats, TunnelThroughputOutcome, TunnelThroughputSnapshot, TunnelVerdict,
    bytes_to_kbps_u32, write_tunnel_throughput_health_json,
};
pub use super::mcu_vision_compliance::{
    ComplianceCheck, ComplianceCheckEntry, ComplianceVerdict, DEFAULT_COMPLIANCE_FAIL_PENALTY,
    DEFAULT_COMPLIANCE_WARN_PENALTY, McuVisionComplianceReceipt, VISION_COMPLIANCE_CHECK_COUNT,
    VisionComplianceConfig, VisionComplianceInputs, VisionComplianceReceipt,
    write_vision_compliance_json,
};
pub use super::mcu_vision_end_to_end_receipt::{
    DEFAULT_VISION_E2E_FAULTED_PENALTY, DEFAULT_VISION_E2E_TIGHT_PENALTY, DVE1_MAGIC, DVE1_VERSION,
    DVE1_WIRE_LEN, Dve1Error, EndToEndVisionVerdict, McuVisionPipelineEndToEndReceipt,
    VISION_E2E_MASK_ALL, VISION_E2E_MASK_CSI_PHY, VISION_E2E_MASK_DISPLAY, VISION_E2E_MASK_PACING,
    VISION_E2E_TAG_CSI_PHY, VISION_E2E_TAG_DISPLAY, VISION_E2E_TAG_LEN, VISION_E2E_TAG_NONE,
    VISION_E2E_TAG_PACING, VisionEndToEndConfig, VisionPipelineEndToEndInputs,
    VisionPipelineEndToEndReceipt, decode_dve1, encode_dve1, write_vision_end_to_end_receipt_json,
};
pub use super::mcu_vision_mode::{
    McuVisionModeController, ModeInterlocks, ModeRejectReason, ModeTransitionOutcome,
    VISION_MODE_COUNT, VisionMode, VisionModeSnapshot, write_vision_mode_json,
};
pub use super::mcu_vision_orchestrator::{
    McuVisionRuntimeOrchestrator, ORCHESTRATOR_ACK_WINDOW, ORCHESTRATOR_CMD_CAP,
    ORCHESTRATOR_MAX_ALERTS, ORCHESTRATOR_STATS_WINDOW, RuntimeFrameInput, RuntimeFramePlan,
    RuntimeOrchestratorConfig,
};
pub use super::mcu_vision_pacing_receipt::{
    DEFAULT_RECEIPT_TIGHT_HEADROOM_US, DEFAULT_RECEIPT_TIGHT_UTIL_PERMILLE, DVP1_MAGIC,
    DVP1_MAX_US, DVP1_VERSION, DVP1_WIRE_LEN, Dvp1Error, McuVisionPacingReceipt,
    PacingReceiptVerdict, VISION_PACING_MASK_ADVISOR, VISION_PACING_MASK_ALL,
    VISION_PACING_MASK_STAGES, VISION_PACING_TAG_LEN, VisionPacingInputs, VisionPacingReceipt,
    VisionPacingReceiptConfig, decode_dvp1, encode_dvp1, write_vision_pacing_receipt_json,
};
pub use super::mcu_vision_pipeline_budget::{
    BudgetVerdict, DEFAULT_VISION_BUDGET_OCTAVES, DEFAULT_VISION_BUDGET_WINDOW,
    DEFAULT_VISION_OVERRUN_RATE_PERMILLE, DEFAULT_VISION_TARGET_PERIOD_US,
    DEFAULT_VISION_TIGHT_UTIL_PERMILLE, McuVisionPipelineBudget, VISION_PIPELINE_STAGE_COUNT,
    VisionBudgetCounts, VisionBudgetDistStats, VisionBudgetStage, VisionPipelineBudgetConfig,
    VisionPipelineBudgetSnapshot, VisionPipelineFrameOutcome, VisionStageTimings,
    write_vision_pipeline_budget_json,
};
pub use super::mcu_vision_session::{
    DEFAULT_VISION_BLIND_DROPOUT, DEFAULT_VISION_INTERMITTENT_DROPOUT,
    DEFAULT_VISION_INTERMITTENT_PERMILLE, DEFAULT_VISION_LOCKED_PERMILLE,
    DEFAULT_VISION_MAX_FULL_SEARCH_PERMILLE, DEFAULT_VISION_SESSION_OCTAVES,
    DEFAULT_VISION_SESSION_WINDOW, McuVisionSessionLedger, VisionDistStats, VisionSessionConfig,
    VisionSessionCounts, VisionSessionOutcome, VisionSessionSample, VisionSessionSnapshot,
    VisionTrackingHealth, popcount_u64, write_vision_session_json,
};
pub use super::mcu_watchdog::{
    DEFAULT_WATCHDOG_TASKS, DEFAULT_WATCHDOG_WINDOW, HeartbeatGapStats, McuWatchdogSupervisor,
    WATCHDOG_BREADCRUMB_LEN, WATCHDOG_BREADCRUMB_MAGIC, WATCHDOG_BREADCRUMB_VERSION,
    WATCHDOG_NO_TASK, WatchdogAction, WatchdogBreadcrumbError, WatchdogCrashBreadcrumb,
    WatchdogDecision, WatchdogError, WatchdogSnapshot, WatchdogTaskConfig, WatchdogTaskSnapshot,
    write_watchdog_json,
};
pub use super::mcu_watchdog_reset_monitor::{
    DEFAULT_WDT_FAULT_NEAR_MISSES, DEFAULT_WDT_NEAR_MISS_PERMILLE, DEFAULT_WDT_RESET_OCTAVES,
    DEFAULT_WDT_RESET_WINDOW, DEFAULT_WDT_TIMEOUT_MS, DEFAULT_WDT_UNEXPECTED_SOAK_S,
    McuWatchdogResetMonitor, WatchdogDistStats, WatchdogResetConfig, WatchdogResetSnapshot,
    WatchdogVerdict, WdtResetCause, write_watchdog_reset_health_json,
};
pub use super::mcu_work_scheduler::{
    DEFAULT_EWMA_ALPHA_SHIFT, DEFAULT_HEAVY_JOB_THRESHOLD_US, DEFAULT_WORK_SCHEDULER_JOBS,
    DEFAULT_WORK_SCHEDULER_WINDOW, McuFrameWorkScheduler, WORK_JOB_TAG_LEN, WorkDistStats,
    WorkJobConfig, WorkJobSnapshot, WorkSchedulerConfig, WorkSchedulerError, WorkSchedulerHealth,
    WorkSchedulerSnapshot, sanitize_work_job_tag, update_ewma_u32, write_work_scheduler_json,
};
