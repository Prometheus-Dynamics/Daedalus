//! Integration tests for `#![no_std]` zero-alloc [`McuSystemHealthRollup`]: end-to-end live
//! composition of all 9 MCU health monitors (`power`, `peers`, `stages`, `net`, `pacer`,
//! `memory`, `exposure`, `calib`, `serial`), sparse subset mode for tiny chips, deterministic
//! `health_score_permille` deduction & clamping, `active_subsystem_mask`, `worst_subsystem_tag`,
//! `/v1/health/rollup` JSON contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BootLoopConfig, CalibDriftConfig, CoreBalanceConfig, CoreStackSample, DmaChannelSample,
    DmaContentionConfig, ExposureTelemetryConfig, FleetPeerRole, FramePacerDisciplineConfig,
    FramePacingSample, LatencyGuardConfig, LinkTransportKind, McuBootLoopGuard,
    McuCalibrationDriftMonitor, McuDmaBusContentionMonitor, McuDualCoreBalanceMonitor,
    McuExposureTelemetryMonitor, McuFleetPeerTable, McuFramePacerDiscipline, McuMaxLatencyGuard,
    McuMemoryHeadroomMonitor, McuNetworkHealthMonitor, McuPipelineStageProfiler,
    McuPowerRailMonitor, McuSensorModeGovernor, McuSerialTunnelMonitor, McuSystemHealthRollup,
    McuThermalOpticsCompensator, McuVisionSessionLedger, MemoryHeadroomConfig,
    MemoryHeadroomSample, ModeGovernorConfig, ModeWindowSample, NetAddrMode, NetHealthConfig,
    NetPollSample, PeerUpdate, PowerRailConfig, ResetCause, RollupSubsystem, SensorModeProfile,
    SerialTunnelConfig, SerialTunnelKind, SerialTunnelSample, StageProfilerSummary,
    SubsystemVerdict, SystemHealthInputs, ThermalOpticsConfig, VisionSessionConfig,
    write_health_rollup_json,
};

#[test]
fn all_nine_live_monitors_healthy_mixed_and_saturated() {
    let evaluator = McuSystemHealthRollup::default();

    // 1. Power rail monitor (healthy 5V rail).
    let mut power: McuPowerRailMonitor<4, 8> = McuPowerRailMonitor::new(12_950);
    let r0 = power
        .register_rail(PowerRailConfig::new(
            "5V_IN", 5_000, 4_750, 4_850, 5_300, 3_000, true,
        ))
        .unwrap();
    let _ = power.record_reading(r0, 5_000, 800);

    // 2. Fleet peers (2 healthy peers with coordinator).
    let mut peers: McuFleetPeerTable<4> = McuFleetPeerTable::new();
    let _ = peers.upsert_peer(
        1_000,
        PeerUpdate {
            peer_id: 1,
            name_tag: PeerUpdate::name_tag_from_str("coord"),
            ipv4: [10, 0, 0, 1],
            transport: LinkTransportKind::Ethernet,
            role: FleetPeerRole::Coordinator,
            alert_bitmask: 0,
            highest_severity: 0,
            temp_c_x10: 420,
            fps_x10: 300,
            rtt_us: 400,
        },
    );

    // 3. Stage profiler (steady 18 ms < 50 ms threshold).
    let mut stages: McuPipelineStageProfiler<4> = McuPipelineStageProfiler::new(4, 50_000);
    let _ = stages.register_stages(&["wait", "det", "jpeg", "eth"]);
    let _ = stages.record_frame(1, 18_000, &[1_500, 12_000, 2_000, 1_000]);

    // 4. Net health (Nominal Ethernet + DHCP IP).
    let mut net: McuNetworkHealthMonitor =
        McuNetworkHealthMonitor::new(NetHealthConfig::new(LinkTransportKind::Ethernet));
    net.set_ipv4(NetAddrMode::Dhcp, [192, 168, 1, 20]);
    let _ = net.record_poll(
        1_000,
        NetPollSample {
            link_up: true,
            poll_us: 1_200,
            rtt_us: Some(500),
            rx_frames: 50,
            tx_frames: 50,
            rx_bytes: 50_000,
            tx_bytes: 50_000,
            active_tcp_sockets: 2,
            ..NetPollSample::default()
        },
    );

    // 5. Frame pacer (Locked 30 Hz).
    let mut pacer_cfg = FramePacerDisciplineConfig::PRESET_30HZ;
    pacer_cfg.window_samples = 4;
    let mut pacer: McuFramePacerDiscipline = McuFramePacerDiscipline::new(pacer_cfg);
    let _ = pacer.record_frame(FramePacingSample {
        frame_period_us: 33_333,
        capture_wait_us: 2_000,
        display_vsync_us: 1_000,
        vsync_timeout: false,
        underrun: false,
    });

    // 6. Memory headroom (Nominal).
    let mut mem: McuMemoryHeadroomMonitor =
        McuMemoryHeadroomMonitor::new(MemoryHeadroomConfig::new());
    let _ = mem.record_sample(MemoryHeadroomSample {
        sram_total_bytes: 512 * 1024,
        sram_used_bytes: 200 * 1024,
        sram_largest_free_bytes: 256 * 1024,
        psram_total_bytes: 16 * 1024 * 1024,
        psram_used_bytes: 4 * 1024 * 1024,
        psram_largest_free_bytes: 10 * 1024 * 1024,
        cores: [
            CoreStackSample {
                total_bytes: 32 * 1024,
                used_bytes: 10 * 1024,
            },
            CoreStackSample::EMPTY,
        ],
        oom_events_delta: 0,
    });

    // 7. Exposure telemetry (Nominal).
    let mut exp: McuExposureTelemetryMonitor =
        McuExposureTelemetryMonitor::new(ExposureTelemetryConfig::new());
    let _ = exp.record_frame(8_000, 512, 120, 40, 10, 33_333);

    // 8. Calibration drift (Locked).
    let mut calib: McuCalibrationDriftMonitor =
        McuCalibrationDriftMonitor::new(CalibDriftConfig::new(8_000, 8_000));
    let _ = calib.record_frame(8_040, 7_980, 700, 0);

    // 9. Serial tunnel (Nominal UART).
    let mut serial: McuSerialTunnelMonitor =
        McuSerialTunnelMonitor::new(SerialTunnelConfig::new(SerialTunnelKind::Uart));
    let _ = serial.record_tick(
        1_000,
        SerialTunnelSample {
            rx_frames: 10,
            tx_frames: 10,
            rx_bytes: 1_000,
            tx_bytes: 1_000,
            tx_queue_depth_bytes: 512,
            rtt_us: Some(600),
            ..SerialTunnelSample::default()
        },
    );

    // 10. Vision session ledger (Locked).
    let mut vision: McuVisionSessionLedger =
        McuVisionSessionLedger::new(VisionSessionConfig::new());
    let _ = vision.record_frame(2, 2, false, 8_500, 0x03);

    // 11. Max latency guard (Compliant).
    let mut lg_cfg = LatencyGuardConfig::new(33_333);
    lg_cfg.chronic_breach_streak = 2;
    let mut lat_guard: McuMaxLatencyGuard<4> = McuMaxLatencyGuard::new(lg_cfg);
    let _ = lat_guard.register_stage("det", 20_000);
    let _ = lat_guard.record_frame(16_000, &[12_000]);

    // 12. Dual-core balance monitor (Balanced).
    let mut cores: McuDualCoreBalanceMonitor =
        McuDualCoreBalanceMonitor::new(CoreBalanceConfig::new());
    let _ = cores.record_frame(10_000, 10_000, 20_000);

    // 13. DMA bus contention monitor (Clear).
    let mut dma: McuDmaBusContentionMonitor<4> =
        McuDmaBusContentionMonitor::new(DmaContentionConfig::new(200_000));
    let _ = dma.register_channels(&["csi", "ppa", "dsi", "emac"]);
    let _ = dma.record_frame(
        16_667,
        &[
            DmaChannelSample {
                bytes: 256 * 1024,
                stall_us: 50,
                underruns: 0,
                timeouts: 0,
            },
            DmaChannelSample::default(),
            DmaChannelSample::default(),
            DmaChannelSample::default(),
        ],
    );

    // 14. Boot-loop guard (healthy clean power-on boot).
    let mut boot_loop = McuBootLoopGuard::new(BootLoopConfig::new());
    let _ = boot_loop.record_boot(ResetCause::PowerOn);

    // 15. Thermal optics compensator (healthy at reference 25.0 C).
    let mut to_cfg = ThermalOpticsConfig::new(250, 6_000, 6_000, 3_200, 2_400);
    to_cfg.df_ppm_per_c_x10 = -20;
    to_cfg.max_delta_permille = 15;
    let mut optics: McuThermalOpticsCompensator = McuThermalOpticsCompensator::new(to_cfg);
    let _ = optics.compensate(250);

    // 16. Sensor mode governor (healthy optimal fastest mode).
    let mut mg_cfg = ModeGovernorConfig::new();
    mg_cfg.downshift_breaches = 1;
    let mut mode_gov: McuSensorModeGovernor<3> = McuSensorModeGovernor::new(mg_cfg);
    let _ = mode_gov.register_mode(SensorModeProfile::new(
        "640_120", 640, 480, 8_333, 8_000, 6_000,
    ));
    let _ = mode_gov.register_mode(SensorModeProfile::new(
        "640_60", 640, 480, 16_667, 16_000, 12_000,
    ));
    let _ = mode_gov.register_mode(SensorModeProfile::new(
        "320_30", 320, 240, 33_333, 32_000, 24_000,
    ));
    let _ = mode_gov.evaluate_window(ModeWindowSample {
        loop_max_us: 6_000,
        exposure_us: 3_000,
        temp_c_x10: 450,
    });

    // All 16 healthy -> Ok, score = 1000, full u16 mask = 0xFFFF.
    let p_snap = power.snapshot();
    let f_snap = peers.snapshot();
    let s_snap = StageProfilerSummary::from_profiler(&stages);
    let n_snap = net.snapshot(1_000);
    let fp_snap = pacer.snapshot();
    let m_snap = mem.snapshot();
    let e_snap = exp.snapshot();
    let c_snap = calib.snapshot();
    let st_snap = serial.snapshot(1_000);
    let v_snap = vision.snapshot();
    let lg_snap = lat_guard.snapshot();
    let cb_snap = cores.snapshot();
    let dma_snap = dma.snapshot();
    let bl_snap = boot_loop.snapshot();
    let to_snap = optics.snapshot();
    let sm_snap = mode_gov.snapshot();

    let all_ok = evaluator.evaluate(&SystemHealthInputs {
        power: Some(&p_snap),
        fleet_peers: Some(&f_snap),
        stage_profiler: Some(&s_snap),
        net_health: Some(&n_snap),
        frame_pacer: Some(&fp_snap),
        memory: Some(&m_snap),
        exposure: Some(&e_snap),
        calib_drift: Some(&c_snap),
        serial_tunnel: Some(&st_snap),
        vision: Some(&v_snap),
        latency_guard: Some(&lg_snap),
        core_balance: Some(&cb_snap),
        dma_bus: Some(&dma_snap),
        boot_loop: Some(&bl_snap),
        thermal_optics: Some(&to_snap),
        sensor_mode_gov: Some(&sm_snap),
    });
    assert_eq!(all_ok.overall, SubsystemVerdict::Ok);
    assert_eq!(all_ok.health_score_permille, 1_000);
    assert_eq!(all_ok.active_count, 16);
    assert_eq!(all_ok.ok_count, 16);
    assert_eq!(all_ok.active_subsystem_mask, 0xFFFF);
    assert_eq!(all_ok.worst_subsystem, None);
    assert_eq!(all_ok.worst_subsystem_tag, [0; 8]);

    // Inject mixed anomalies: exposure -> DimHighGain (Warn, -75), calib -> Recalibrate (Degraded, -200),
    // pacer -> Stalled (Critical, -400) => score = 1000 - 675 = 325, worst = FramePacer ("pacer").
    let _ = exp.record_frame(12_000, 2_560, 20, 850, 0, 33_333);
    let _ = calib.record_frame(9_000, 8_000, 6_000, 0);
    let _ = pacer.record_frame(FramePacingSample {
        frame_period_us: 150_000,
        capture_wait_us: 120_000,
        display_vsync_us: 1_500,
        vsync_timeout: false,
        underrun: false,
    });
    let fp_bad = pacer.snapshot();
    let e_bad = exp.snapshot();
    let c_bad = calib.snapshot();
    let mixed = evaluator.evaluate(&SystemHealthInputs {
        power: Some(&p_snap),
        fleet_peers: Some(&f_snap),
        stage_profiler: Some(&s_snap),
        net_health: Some(&n_snap),
        frame_pacer: Some(&fp_bad),
        memory: Some(&m_snap),
        exposure: Some(&e_bad),
        calib_drift: Some(&c_bad),
        serial_tunnel: Some(&st_snap),
        vision: Some(&v_snap),
        latency_guard: Some(&lg_snap),
        core_balance: Some(&cb_snap),
        dma_bus: Some(&dma_snap),
        boot_loop: Some(&bl_snap),
        thermal_optics: Some(&to_snap),
        sensor_mode_gov: Some(&sm_snap),
    });
    assert_eq!(mixed.overall, SubsystemVerdict::Critical);
    assert_eq!(mixed.ok_count, 13);
    assert_eq!(mixed.warn_count, 1);
    assert_eq!(mixed.degraded_count, 1);
    assert_eq!(mixed.critical_count, 1);
    assert_eq!(mixed.health_score_permille, 325);
    assert_eq!(mixed.worst_subsystem, Some(RollupSubsystem::FramePacer));
    assert_eq!(mixed.worst_subsystem_tag, *b"pacer\0\0\0");

    // SensorModeGov escalation: SteppedDown -> Warn, ExposureCapped -> Degraded, ThermalCapped -> Critical.
    let _ = mode_gov.evaluate_window(ModeWindowSample {
        loop_max_us: 9_500,
        exposure_us: 3_000,
        temp_c_x10: 500,
    });
    let sm_warn = mode_gov.snapshot();
    let sm_warn_r = evaluator.evaluate(&SystemHealthInputs {
        sensor_mode_gov: Some(&sm_warn),
        ..SystemHealthInputs::default()
    });
    assert_eq!(sm_warn_r.overall, SubsystemVerdict::Warn);
    assert_eq!(
        sm_warn_r.worst_subsystem,
        Some(RollupSubsystem::SensorModeGov)
    );
    assert_eq!(sm_warn_r.worst_subsystem_tag, *b"mode\0\0\0\0");
    assert_eq!(
        sm_warn_r
            .get(RollupSubsystem::SensorModeGov)
            .unwrap()
            .detail,
        1
    );

    let _ = mode_gov.evaluate_window(ModeWindowSample {
        loop_max_us: 9_000,
        exposure_us: 15_000,
        temp_c_x10: 500,
    });
    let sm_deg = mode_gov.snapshot();
    let sm_deg_r = evaluator.evaluate(&SystemHealthInputs {
        sensor_mode_gov: Some(&sm_deg),
        ..SystemHealthInputs::default()
    });
    assert_eq!(sm_deg_r.overall, SubsystemVerdict::Degraded);
    assert_eq!(
        sm_deg_r.get(RollupSubsystem::SensorModeGov).unwrap().detail,
        2
    );

    let _ = mode_gov.evaluate_window(ModeWindowSample {
        loop_max_us: 9_000,
        exposure_us: 3_000,
        temp_c_x10: 820,
    });
    let sm_crit = mode_gov.snapshot();
    let sm_crit_r = evaluator.evaluate(&SystemHealthInputs {
        sensor_mode_gov: Some(&sm_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(sm_crit_r.overall, SubsystemVerdict::Critical);
    assert_eq!(
        sm_crit_r.worst_subsystem,
        Some(RollupSubsystem::SensorModeGov)
    );
    assert_eq!(sm_crit_r.worst_subsystem_tag, *b"mode\0\0\0\0");

    // ThermalOptics escalation: Compensating -> Warn, Clamped -> Degraded, OutOfRange -> Critical.
    let _ = optics.compensate(750); // -10 permille -> Compensating
    let to_warn = optics.snapshot();
    let to_warn_r = evaluator.evaluate(&SystemHealthInputs {
        thermal_optics: Some(&to_warn),
        ..SystemHealthInputs::default()
    });
    assert_eq!(to_warn_r.overall, SubsystemVerdict::Warn);
    assert_eq!(
        to_warn_r.worst_subsystem,
        Some(RollupSubsystem::ThermalOptics)
    );
    assert_eq!(to_warn_r.worst_subsystem_tag, *b"optics\0\0");
    assert_eq!(
        to_warn_r
            .get(RollupSubsystem::ThermalOptics)
            .unwrap()
            .detail,
        10
    );

    let _ = optics.compensate(1_050); // +80 C -> -16 permille > 15 -> Clamped
    let to_deg = optics.snapshot();
    let to_deg_r = evaluator.evaluate(&SystemHealthInputs {
        thermal_optics: Some(&to_deg),
        ..SystemHealthInputs::default()
    });
    assert_eq!(to_deg_r.overall, SubsystemVerdict::Degraded);
    assert_eq!(
        to_deg_r.get(RollupSubsystem::ThermalOptics).unwrap().detail,
        15
    );

    let _ = optics.compensate(1_200); // > 105 C -> OutOfRange
    let to_crit = optics.snapshot();
    let to_crit_r = evaluator.evaluate(&SystemHealthInputs {
        thermal_optics: Some(&to_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(to_crit_r.overall, SubsystemVerdict::Critical);
    assert_eq!(
        to_crit_r.worst_subsystem,
        Some(RollupSubsystem::ThermalOptics)
    );
    assert_eq!(to_crit_r.worst_subsystem_tag, *b"optics\0\0");

    // BootLoop escalation: 1 unclean -> Warn, SafeMode (2) -> Degraded, RollbackOta (4) -> Critical.
    let _ = boot_loop.record_boot(ResetCause::TaskWdt);
    let bl_warn = boot_loop.snapshot();
    let bl_warn_r = evaluator.evaluate(&SystemHealthInputs {
        boot_loop: Some(&bl_warn),
        ..SystemHealthInputs::default()
    });
    assert_eq!(bl_warn_r.overall, SubsystemVerdict::Warn);
    assert_eq!(bl_warn_r.worst_subsystem, Some(RollupSubsystem::BootLoop));
    assert_eq!(bl_warn_r.worst_subsystem_tag, *b"boot\0\0\0\0");
    assert_eq!(bl_warn_r.get(RollupSubsystem::BootLoop).unwrap().detail, 1);

    let _ = boot_loop.record_boot(ResetCause::Brownout);
    let bl_deg = boot_loop.snapshot();
    let bl_deg_r = evaluator.evaluate(&SystemHealthInputs {
        boot_loop: Some(&bl_deg),
        ..SystemHealthInputs::default()
    });
    assert_eq!(bl_deg_r.overall, SubsystemVerdict::Degraded);
    assert_eq!(bl_deg_r.get(RollupSubsystem::BootLoop).unwrap().detail, 2);

    let _ = boot_loop.record_boot(ResetCause::Panic);
    let _ = boot_loop.record_boot(ResetCause::IntWdt);
    let bl_crit = boot_loop.snapshot();
    let bl_crit_r = evaluator.evaluate(&SystemHealthInputs {
        boot_loop: Some(&bl_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(bl_crit_r.overall, SubsystemVerdict::Critical);
    assert_eq!(bl_crit_r.worst_subsystem, Some(RollupSubsystem::BootLoop));
    assert_eq!(bl_crit_r.worst_subsystem_tag, *b"boot\0\0\0\0");
    assert_eq!(bl_crit_r.get(RollupSubsystem::BootLoop).unwrap().detail, 4);

    // DmaBus Underrun -> Critical standalone check.
    let _ = dma.record_frame(
        16_667,
        &[DmaChannelSample {
            bytes: 256 * 1024,
            stall_us: 500,
            underruns: 1,
            timeouts: 0,
        }],
    );
    let dma_crit = dma.snapshot();
    let dma_only = evaluator.evaluate(&SystemHealthInputs {
        dma_bus: Some(&dma_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(dma_only.overall, SubsystemVerdict::Critical);
    assert_eq!(dma_only.worst_subsystem, Some(RollupSubsystem::DmaBus));
    assert_eq!(dma_only.worst_subsystem_tag, *b"dma\0\0\0\0\0");

    // CoreBalance Starved (72.5% / 29.0%) -> Degraded standalone check.
    let mut starved_cores: McuDualCoreBalanceMonitor =
        McuDualCoreBalanceMonitor::new(CoreBalanceConfig::new());
    let _ = starved_cores.record_frame(14_500, 5_800, 20_000);
    let cb_starved = starved_cores.snapshot();
    let cb_only = evaluator.evaluate(&SystemHealthInputs {
        core_balance: Some(&cb_starved),
        ..SystemHealthInputs::default()
    });
    assert_eq!(cb_only.overall, SubsystemVerdict::Degraded);
    assert_eq!(cb_only.worst_subsystem, Some(RollupSubsystem::CoreBalance));
    assert_eq!(cb_only.worst_subsystem_tag, *b"cores\0\0\0");

    // LatencyGuard ChronicBreach -> Critical standalone check.
    let _ = lat_guard.record_frame(60_000, &[40_000]);
    let _ = lat_guard.record_frame(70_000, &[45_000]);
    let lg_crit = lat_guard.snapshot();
    let lg_only = evaluator.evaluate(&SystemHealthInputs {
        latency_guard: Some(&lg_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(lg_only.overall, SubsystemVerdict::Critical);
    assert_eq!(lg_only.worst_subsystem, Some(RollupSubsystem::LatencyGuard));
    assert_eq!(lg_only.worst_subsystem_tag, *b"latency\0");

    // Vision Blind -> Critical standalone check.
    let mut blind_vision: McuVisionSessionLedger =
        McuVisionSessionLedger::new(VisionSessionConfig::new());
    let _ = blind_vision.record_frame(0, 0, true, 16_000, 0);
    let v_blind = blind_vision.snapshot();
    let vis_only = evaluator.evaluate(&SystemHealthInputs {
        vision: Some(&v_blind),
        ..SystemHealthInputs::default()
    });
    assert_eq!(vis_only.overall, SubsystemVerdict::Critical);
    assert_eq!(vis_only.worst_subsystem, Some(RollupSubsystem::Vision));
    assert_eq!(vis_only.worst_subsystem_tag, *b"vision\0\0");

    // Multi-critical saturation clamps score cleanly to 0 and breaks ties to lowest bit (Power).
    let _ = power.record_reading(r0, 4_200, 2_500); // critical rail brownout
    mem.record_oom(); // memory exhausted
    let p_crit = power.snapshot();
    let m_crit = mem.snapshot();
    let sat = evaluator.evaluate(&SystemHealthInputs {
        power: Some(&p_crit),
        frame_pacer: Some(&fp_bad),
        memory: Some(&m_crit),
        ..SystemHealthInputs::default()
    });
    assert_eq!(sat.overall, SubsystemVerdict::Critical);
    assert_eq!(sat.critical_count, 3);
    assert_eq!(sat.health_score_permille, 0);
    assert_eq!(sat.worst_subsystem, Some(RollupSubsystem::Power));
    assert_eq!(sat.worst_subsystem_tag, *b"power\0\0\0");
}

#[test]
fn sparse_subset_empty_zero_heap_and_json_contract() {
    let mut empty_buf = [0u8; 512];
    let mut sparse_buf = [0u8; 1024];

    let ((empty_len, sparse_len), allocs) = counted(|| {
        let evaluator = McuSystemHealthRollup::default();

        let (empty_rollup, e_n) = evaluator
            .evaluate_and_write_json(&SystemHealthInputs::default(), &mut empty_buf)
            .unwrap();
        assert_eq!(empty_rollup.overall, SubsystemVerdict::Ok);
        assert_eq!(empty_rollup.active_count, 0);
        assert_eq!(empty_rollup.active_subsystem_mask, 0);
        assert_eq!(empty_rollup.health_score_permille, 1_000);

        // Constrained 0-PSRAM chip passing only Memory + SerialTunnel.
        let mut mem: McuMemoryHeadroomMonitor =
            McuMemoryHeadroomMonitor::new(MemoryHeadroomConfig::new());
        let _ = mem.record_sample(MemoryHeadroomSample {
            sram_total_bytes: 512 * 1024,
            sram_used_bytes: 400 * 1024, // 78% -> Tight -> Warn
            sram_largest_free_bytes: 64 * 1024,
            ..MemoryHeadroomSample::default()
        });
        let mut serial: McuSerialTunnelMonitor =
            McuSerialTunnelMonitor::new(SerialTunnelConfig::new(SerialTunnelKind::UsbCdc));
        let _ = serial.record_tick(
            500,
            SerialTunnelSample {
                rx_frames: 18,
                tx_frames: 20,
                crc_errors: 2, // 100 permille -> Noisy -> Degraded
                ..SerialTunnelSample::default()
            },
        );

        let m_snap = mem.snapshot();
        let st_snap = serial.snapshot(500);
        let inputs = SystemHealthInputs {
            memory: Some(&m_snap),
            serial_tunnel: Some(&st_snap),
            ..SystemHealthInputs::default()
        };

        let rollup = evaluator.evaluate(&inputs);
        assert_eq!(rollup.active_count, 2);
        assert_eq!(
            rollup.active_subsystem_mask,
            RollupSubsystem::Memory.bit() | RollupSubsystem::SerialTunnel.bit()
        );
        assert_eq!(rollup.get(RollupSubsystem::Power), None);
        assert_eq!(
            rollup.get(RollupSubsystem::Memory).unwrap().verdict,
            SubsystemVerdict::Warn
        );
        assert_eq!(
            rollup.get(RollupSubsystem::SerialTunnel).unwrap().verdict,
            SubsystemVerdict::Degraded
        );
        assert_eq!(rollup.overall, SubsystemVerdict::Degraded);
        assert_eq!(rollup.health_score_permille, 725); // 1000 - 75 - 200
        assert_eq!(rollup.worst_subsystem, Some(RollupSubsystem::SerialTunnel));

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_health_rollup_json(&rollup, &mut tiny),
            Err(WebFrameError)
        );
        let s_n = rollup.write_json(&mut sparse_buf).unwrap();
        (e_n, s_n)
    });

    assert_eq!(allocs, 0, "McuSystemHealthRollup must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"overall\":\"ok\",\"health_score_permille\":1000"));
    assert!(empty_json.contains("\"worst_subsystem\":\"\",\"subsystems\":[]"));

    let sparse_json = core::str::from_utf8(&sparse_buf[..sparse_len]).unwrap();
    assert!(sparse_json.starts_with('{') && sparse_json.ends_with('}'));
    assert!(sparse_json.contains("\"overall\":\"degraded\",\"health_score_permille\":725"));
    assert!(sparse_json.contains("\"active_count\":2,\"ok_count\":0,\"warn_count\":1,\"degraded_count\":1,\"critical_count\":0"));
    assert!(sparse_json.contains("\"worst_subsystem\":\"serial\""));
    assert!(sparse_json.contains("\"name\":\"memory\",\"verdict\":\"warn\""));
    assert!(sparse_json.contains("\"name\":\"serial\",\"verdict\":\"degraded\""));
    assert!(!sparse_json.contains("\"name\":\"power\""));
    assert!(
        !sparse_json.contains("\"min\"")
            && !sparse_json.contains("\"min_")
            && !sparse_json.contains("_min\""),
        "JSON must strictly omit any min keys: {sparse_json}"
    );
}
