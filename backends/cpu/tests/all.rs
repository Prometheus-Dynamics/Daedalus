//! This crate's integration tests that need no process of their own, as one test binary:
//! one link instead of one per file. A file that needs a process to itself is a
//! `[[test]]` of its own in Cargo.toml, with the reason beside it. A new file goes in one
//! or the other; the boundary check refuses a test file in neither.

#[cfg(feature = "blob")]
#[path = "blob.rs"]
mod blob;
#[cfg(feature = "blob")]
#[path = "blob_library.rs"]
mod blob_library;
#[cfg(all(feature = "blob", feature = "receive"))]
#[path = "blob_receive.rs"]
mod blob_receive;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_anomalies.rs"]
mod chip_anomalies;
#[cfg(feature = "chip")]
#[path = "chip_bench.rs"]
mod chip_bench;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_bench_diff.rs"]
mod chip_bench_diff;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_bench_telemetry.rs"]
mod chip_bench_telemetry;
#[cfg(feature = "chip")]
#[path = "chip_boot.rs"]
mod chip_boot;
#[cfg(feature = "chip")]
#[path = "chip_camera.rs"]
mod chip_camera;
#[cfg(feature = "chip")]
#[path = "chip_camera_3a.rs"]
mod chip_camera_3a;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_capture_dir.rs"]
mod chip_capture_dir;
#[cfg(feature = "chip")]
#[path = "chip_color_blob.rs"]
mod chip_color_blob;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_csv.rs"]
mod chip_csv;
#[cfg(feature = "chip")]
#[path = "chip_cycle_profile.rs"]
mod chip_cycle_profile;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_dashboard.rs"]
mod chip_dashboard;
#[cfg(feature = "chip")]
#[path = "chip_display.rs"]
mod chip_display;
#[cfg(feature = "chip")]
#[path = "chip_epoch_dispatch.rs"]
mod chip_epoch_dispatch;
#[cfg(feature = "chip")]
#[path = "chip_fault_load.rs"]
mod chip_fault_load;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_fleet_alerts.rs"]
mod chip_fleet_alerts;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_fleet_diff.rs"]
mod chip_fleet_diff;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_fleet_json.rs"]
mod chip_fleet_json;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_fleet_log.rs"]
mod chip_fleet_log;
#[cfg(feature = "chip")]
#[path = "chip_flow.rs"]
mod chip_flow;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_html_report.rs"]
mod chip_html_report;
#[cfg(feature = "chip")]
#[path = "chip_jitter.rs"]
mod chip_jitter;
#[cfg(feature = "chip")]
#[path = "chip_link.rs"]
mod chip_link;
#[cfg(feature = "chip")]
#[path = "chip_log_linear.rs"]
mod chip_log_linear;
#[cfg(feature = "chip")]
#[path = "chip_mcu_ae_budget.rs"]
mod chip_mcu_ae_budget;
#[cfg(feature = "chip")]
#[path = "chip_mcu_alert_engine.rs"]
mod chip_mcu_alert_engine;
#[cfg(feature = "chip")]
#[path = "chip_mcu_architecture_audit_receipt.rs"]
mod chip_mcu_architecture_audit_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_awb_controller.rs"]
mod chip_mcu_awb_controller;
#[cfg(feature = "chip")]
#[path = "chip_mcu_boot_health.rs"]
mod chip_mcu_boot_health;
#[cfg(feature = "chip")]
#[path = "chip_mcu_boot_loop_guard.rs"]
mod chip_mcu_boot_loop_guard;
#[cfg(feature = "chip")]
#[path = "chip_mcu_boot_selftest.rs"]
mod chip_mcu_boot_selftest;
#[cfg(feature = "chip")]
#[path = "chip_mcu_byte_ring.rs"]
mod chip_mcu_byte_ring;
#[cfg(feature = "chip")]
#[path = "chip_mcu_cache_perf_monitor.rs"]
mod chip_mcu_cache_perf_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_calib_blob.rs"]
mod chip_mcu_calib_blob;
#[cfg(feature = "chip")]
#[path = "chip_mcu_calib_drift.rs"]
mod chip_mcu_calib_drift;
#[cfg(feature = "chip")]
#[path = "chip_mcu_calib_health.rs"]
mod chip_mcu_calib_health;
#[cfg(feature = "chip")]
#[path = "chip_mcu_calib_session.rs"]
mod chip_mcu_calib_session;
#[cfg(feature = "chip")]
#[path = "chip_mcu_calibration_integrity_monitor.rs"]
mod chip_mcu_calibration_integrity_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_camera_fault.rs"]
mod chip_mcu_camera_fault;
#[cfg(feature = "chip")]
#[path = "chip_mcu_camera_frame_integrity.rs"]
mod chip_mcu_camera_frame_integrity;
#[cfg(feature = "chip")]
#[path = "chip_mcu_camera_transport_budget_monitor.rs"]
mod chip_mcu_camera_transport_budget_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_command_queue.rs"]
mod chip_mcu_command_queue;
#[cfg(feature = "chip")]
#[path = "chip_mcu_compute_efficiency_receipt.rs"]
mod chip_mcu_compute_efficiency_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_config_blob.rs"]
mod chip_mcu_config_blob;
#[cfg(feature = "chip")]
#[path = "chip_mcu_coplanar_consensus.rs"]
mod chip_mcu_coplanar_consensus;
#[cfg(feature = "chip")]
#[path = "chip_mcu_core_balance.rs"]
mod chip_mcu_core_balance;
#[cfg(feature = "chip")]
#[path = "chip_mcu_diag_archive.rs"]
mod chip_mcu_diag_archive;
#[cfg(feature = "chip")]
#[path = "chip_mcu_diag_ring.rs"]
mod chip_mcu_diag_ring;
#[cfg(feature = "chip")]
#[path = "chip_mcu_discovery_schedule_monitor.rs"]
mod chip_mcu_discovery_schedule_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_display_pipeline_monitor.rs"]
mod chip_mcu_display_pipeline_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_display_subsystem_receipt.rs"]
mod chip_mcu_display_subsystem_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_dma_contention.rs"]
mod chip_mcu_dma_contention;
#[cfg(feature = "chip")]
#[path = "chip_mcu_dsi_display_phy_monitor.rs"]
mod chip_mcu_dsi_display_phy_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_dual_core_barrier_monitor.rs"]
mod chip_mcu_dual_core_barrier_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_exposure_pacer.rs"]
mod chip_mcu_exposure_pacer;
#[cfg(feature = "chip")]
#[path = "chip_mcu_exposure_telemetry.rs"]
mod chip_mcu_exposure_telemetry;
#[cfg(feature = "chip")]
#[path = "chip_mcu_fault_watchdog.rs"]
mod chip_mcu_fault_watchdog;
#[cfg(feature = "chip")]
#[path = "chip_mcu_flash_xip_bench_monitor.rs"]
mod chip_mcu_flash_xip_bench_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_fleet_beacons.rs"]
mod chip_mcu_fleet_beacons;
#[cfg(feature = "chip")]
#[path = "chip_mcu_fleet_clock.rs"]
mod chip_mcu_fleet_clock;
#[cfg(feature = "chip")]
#[path = "chip_mcu_fleet_executive_rollup.rs"]
mod chip_mcu_fleet_executive_rollup;
#[cfg(feature = "chip")]
#[path = "chip_mcu_fleet_peers.rs"]
mod chip_mcu_fleet_peers;
#[cfg(feature = "chip")]
#[path = "chip_mcu_focus_assist.rs"]
mod chip_mcu_focus_assist;
#[cfg(feature = "chip")]
#[path = "chip_mcu_frame_budget.rs"]
mod chip_mcu_frame_budget;
#[cfg(feature = "chip")]
#[path = "chip_mcu_frame_budget_governor.rs"]
mod chip_mcu_frame_budget_governor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_frame_pacer.rs"]
mod chip_mcu_frame_pacer;
#[cfg(feature = "chip")]
#[path = "chip_mcu_frame_pacing_advisor.rs"]
mod chip_mcu_frame_pacing_advisor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_full_fleet_health_rollup.rs"]
mod chip_mcu_full_fleet_health_rollup;
#[cfg(feature = "chip")]
#[path = "chip_mcu_full_node_health_receipt.rs"]
mod chip_mcu_full_node_health_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_health_beacon.rs"]
mod chip_mcu_health_beacon;
#[cfg(feature = "chip")]
#[path = "chip_mcu_health_rollup.rs"]
mod chip_mcu_health_rollup;
#[cfg(feature = "chip")]
#[path = "chip_mcu_i2c_bus_health_monitor.rs"]
mod chip_mcu_i2c_bus_health_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_isr_latency_monitor.rs"]
mod chip_mcu_isr_latency_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_latency_guard.rs"]
mod chip_mcu_latency_guard;
#[cfg(feature = "chip")]
#[path = "chip_mcu_link_health.rs"]
mod chip_mcu_link_health;
#[cfg(feature = "chip")]
#[path = "chip_mcu_media_pipeline_receipt.rs"]
mod chip_mcu_media_pipeline_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_memory_bus.rs"]
mod chip_mcu_memory_bus;
#[cfg(feature = "chip")]
#[path = "chip_mcu_memory_headroom.rs"]
mod chip_mcu_memory_headroom;
#[cfg(feature = "chip")]
#[path = "chip_mcu_memory_pool_profiler.rs"]
mod chip_mcu_memory_pool_profiler;
#[cfg(feature = "chip")]
#[path = "chip_mcu_memory_tier_budget_monitor.rs"]
mod chip_mcu_memory_tier_budget_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_mipi_csi_phy_monitor.rs"]
mod chip_mcu_mipi_csi_phy_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_multicam_sync.rs"]
mod chip_mcu_multicam_sync;
#[cfg(feature = "chip")]
#[path = "chip_mcu_net_health.rs"]
mod chip_mcu_net_health;
#[cfg(feature = "chip")]
#[path = "chip_mcu_network_stack_monitor.rs"]
mod chip_mcu_network_stack_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_network_time_sync_monitor.rs"]
mod chip_mcu_network_time_sync_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_node_executive_receipt.rs"]
mod chip_mcu_node_executive_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_nvram_ring.rs"]
mod chip_mcu_nvram_ring;
#[cfg(feature = "chip")]
#[path = "chip_mcu_ops_health_receipt.rs"]
mod chip_mcu_ops_health_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_ota_rollout.rs"]
mod chip_mcu_ota_rollout;
#[cfg(feature = "chip")]
#[path = "chip_mcu_ota_update_monitor.rs"]
mod chip_mcu_ota_update_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_pacer_thermal.rs"]
mod chip_mcu_pacer_thermal;
#[cfg(feature = "chip")]
#[path = "chip_mcu_peripherals_health_receipt.rs"]
mod chip_mcu_peripherals_health_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_pipeline.rs"]
mod chip_mcu_pipeline;
#[cfg(feature = "chip")]
#[path = "chip_mcu_pipeline_bank.rs"]
mod chip_mcu_pipeline_bank;
#[cfg(feature = "chip")]
#[path = "chip_mcu_platform_health_receipt.rs"]
mod chip_mcu_platform_health_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_pose_stability.rs"]
mod chip_mcu_pose_stability;
#[cfg(feature = "chip")]
#[path = "chip_mcu_power_rails.rs"]
mod chip_mcu_power_rails;
#[cfg(feature = "chip")]
#[path = "chip_mcu_power_thermal_governor.rs"]
mod chip_mcu_power_thermal_governor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_quad_stability.rs"]
mod chip_mcu_quad_stability;
#[cfg(feature = "chip")]
#[path = "chip_mcu_relay_link_monitor.rs"]
mod chip_mcu_relay_link_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_reliability_receipt.rs"]
mod chip_mcu_reliability_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_resolution_scaling_monitor.rs"]
mod chip_mcu_resolution_scaling_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_runtime_audit_receipt.rs"]
mod chip_mcu_runtime_audit_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_runtime_supervisor.rs"]
mod chip_mcu_runtime_supervisor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_sensor_clock_monitor.rs"]
mod chip_mcu_sensor_clock_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_sensor_imu_monitor.rs"]
mod chip_mcu_sensor_imu_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_sensor_mode_gov.rs"]
mod chip_mcu_sensor_mode_gov;
#[cfg(feature = "chip")]
#[path = "chip_mcu_serial_tunnel.rs"]
mod chip_mcu_serial_tunnel;
#[cfg(feature = "chip")]
#[path = "chip_mcu_spi_lcd_dma_monitor.rs"]
mod chip_mcu_spi_lcd_dma_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stage_breakdown.rs"]
mod chip_mcu_stage_breakdown;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stage_budget_profiler.rs"]
mod chip_mcu_stage_budget_profiler;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stage_profiler.rs"]
mod chip_mcu_stage_profiler;
#[cfg(feature = "chip")]
#[path = "chip_mcu_storage_flash_monitor.rs"]
mod chip_mcu_storage_flash_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stream_encoder_monitor.rs"]
mod chip_mcu_stream_encoder_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stream_quality.rs"]
mod chip_mcu_stream_quality;
#[cfg(feature = "chip")]
#[path = "chip_mcu_stream_rate.rs"]
mod chip_mcu_stream_rate;
#[cfg(feature = "chip")]
#[path = "chip_mcu_telemetry_bundle.rs"]
mod chip_mcu_telemetry_bundle;
#[cfg(feature = "chip")]
#[path = "chip_mcu_telemetry_mux.rs"]
mod chip_mcu_telemetry_mux;
#[cfg(feature = "chip")]
#[path = "chip_mcu_thermal_headroom_advisor.rs"]
mod chip_mcu_thermal_headroom_advisor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_thermal_optics.rs"]
mod chip_mcu_thermal_optics;
#[cfg(feature = "chip")]
#[path = "chip_mcu_thermal_power.rs"]
mod chip_mcu_thermal_power;
#[cfg(feature = "chip")]
#[path = "chip_mcu_touch_ui_latency_monitor.rs"]
mod chip_mcu_touch_ui_latency_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_tunnel_throughput_monitor.rs"]
mod chip_mcu_tunnel_throughput_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_compliance.rs"]
mod chip_mcu_vision_compliance;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_end_to_end_receipt.rs"]
mod chip_mcu_vision_end_to_end_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_mode.rs"]
mod chip_mcu_vision_mode;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_orchestrator.rs"]
mod chip_mcu_vision_orchestrator;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_pacing_receipt.rs"]
mod chip_mcu_vision_pacing_receipt;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_pipeline_budget.rs"]
mod chip_mcu_vision_pipeline_budget;
#[cfg(feature = "chip")]
#[path = "chip_mcu_vision_session.rs"]
mod chip_mcu_vision_session;
#[cfg(feature = "chip")]
#[path = "chip_mcu_watchdog.rs"]
mod chip_mcu_watchdog;
#[cfg(feature = "chip")]
#[path = "chip_mcu_watchdog_reset_monitor.rs"]
mod chip_mcu_watchdog_reset_monitor;
#[cfg(feature = "chip")]
#[path = "chip_mcu_work_scheduler.rs"]
mod chip_mcu_work_scheduler;
#[cfg(feature = "chip")]
#[path = "chip_metrics.rs"]
mod chip_metrics;
#[cfg(feature = "chip")]
#[path = "chip_multi_tag_pose.rs"]
mod chip_multi_tag_pose;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_openmetrics.rs"]
mod chip_openmetrics;
#[cfg(feature = "chip")]
#[path = "chip_pose.rs"]
mod chip_pose;
#[cfg(feature = "chip")]
#[path = "chip_power.rs"]
mod chip_power;
#[cfg(feature = "chip")]
#[path = "chip_power_budget.rs"]
mod chip_power_budget;
#[cfg(feature = "chip")]
#[path = "chip_profiler.rs"]
mod chip_profiler;
#[cfg(feature = "chip")]
#[path = "chip_queue.rs"]
mod chip_queue;
#[cfg(feature = "chip")]
#[path = "chip_safety.rs"]
mod chip_safety;
#[cfg(feature = "chip-params")]
#[path = "chip_scalar.rs"]
mod chip_scalar;
#[cfg(feature = "chip")]
#[path = "chip_sensor.rs"]
mod chip_sensor;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_serial_ingest.rs"]
mod chip_serial_ingest;
#[cfg(feature = "chip")]
#[path = "chip_slot_ring.rs"]
mod chip_slot_ring;
#[cfg(feature = "chip")]
#[path = "chip_sparkline_nv.rs"]
mod chip_sparkline_nv;
#[cfg(feature = "chip")]
#[path = "chip_stage_timeline.rs"]
mod chip_stage_timeline;
#[cfg(feature = "chip")]
#[path = "chip_stall.rs"]
mod chip_stall;
#[cfg(feature = "chip")]
#[path = "chip_stereo.rs"]
mod chip_stereo;
#[cfg(feature = "chip")]
#[path = "chip_system_metrics.rs"]
mod chip_system_metrics;
#[cfg(feature = "chip")]
#[path = "chip_throughput.rs"]
mod chip_throughput;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_timeline_html.rs"]
mod chip_timeline_html;
#[cfg(feature = "chip")]
#[path = "chip_triple_slot.rs"]
mod chip_triple_slot;
#[cfg(feature = "chip")]
#[path = "chip_vision.rs"]
mod chip_vision;
#[cfg(feature = "chip")]
#[path = "chip_vo.rs"]
mod chip_vo;
#[cfg(feature = "chip")]
#[path = "chip_web_frame.rs"]
mod chip_web_frame;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_web_server.rs"]
mod chip_web_server;
#[cfg(all(feature = "std", feature = "chip-params"))]
#[path = "chip_web_sse.rs"]
mod chip_web_sse;
#[cfg(feature = "chip-params")]
#[path = "chip_wire.rs"]
mod chip_wire;
#[path = "closure_node.rs"]
mod closure_node;
mod common;
#[path = "compound_ports.rs"]
mod compound_ports;
#[path = "config_faults.rs"]
mod config_faults;
#[path = "const_shapes.rs"]
mod const_shapes;
#[path = "conversion_copy_refused.rs"]
mod conversion_copy_refused;
#[path = "convert_once.rs"]
mod convert_once;
#[path = "default_fallback.rs"]
mod default_fallback;
#[cfg(any(feature = "blob", all(feature = "blob", feature = "receive")))]
#[path = "shared/blob_fixture.rs"]
mod fixture;
#[cfg(feature = "merge")]
#[path = "fusion_equivalence.rs"]
mod fusion_equivalence;
#[path = "handed_bytes.rs"]
mod handed_bytes;
#[path = "host_input_policy.rs"]
mod host_input_policy;
#[path = "inside.rs"]
mod inside;
#[path = "keyed_feed.rs"]
mod keyed_feed;
#[path = "list_view.rs"]
mod list_view;
#[cfg(feature = "merge")]
#[path = "merge.rs"]
mod merge;
#[path = "metric_trace.rs"]
mod metric_trace;
#[path = "no_alloc.rs"]
mod no_alloc;
#[path = "node_fault.rs"]
mod node_fault;
#[path = "node_metrics.rs"]
mod node_metrics;
#[path = "out_view.rs"]
mod out_view;
#[cfg(feature = "merge")]
#[path = "outputs.rs"]
mod outputs;
#[path = "owned_code.rs"]
mod owned_code;
#[path = "patch_const.rs"]
mod patch_const;
#[cfg(feature = "merge")]
#[path = "reload_state.rs"]
mod reload_state;
#[path = "steps.rs"]
mod steps;
#[path = "take_wait.rs"]
mod take_wait;
#[path = "transfer.rs"]
mod transfer;
#[path = "wait.rs"]
mod wait;

// Every file here counts allocations per thread (daedalus_abi::counting), so they share one
// counting allocator and one process.
#[global_allocator]
static ALLOC: daedalus_abi::counting::CountingAlloc = daedalus_abi::counting::CountingAlloc;
