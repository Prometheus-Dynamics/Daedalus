//! Integration tests for `#![no_std]` zero-alloc [`McuCompactHealthBeacon`]: fixed 64-byte
//! `"DHB1"` little-endian CRC-32C round-trip from a 16-subsystem (`0xFFFF`) [`SystemHealthRollup`],
//! `16 × 2-bit` `verdict_packed` encoding/decoding, fail-closed corruption & bounds checks,
//! `write_health_beacon_json` contract (strictly zero `min` keys), and `CountingAlloc` zero-heap
//! proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BEACON_WORST_NONE, BootLoopConfig, CalibDriftConfig, CoreBalanceConfig, CoreStackSample,
    DmaChannelSample, DmaContentionConfig, ExposureTelemetryConfig, FleetPeerRole,
    FramePacerDisciplineConfig, FramePacingSample, HEALTH_BEACON_LEN, HEALTH_BEACON_MAGIC,
    HealthBeaconError, HealthBeaconMeta, LatencyGuardConfig, LinkTransportKind, McuBootLoopGuard,
    McuCalibrationDriftMonitor, McuCompactHealthBeacon, McuDmaBusContentionMonitor,
    McuDualCoreBalanceMonitor, McuExposureTelemetryMonitor, McuFleetPeerTable,
    McuFramePacerDiscipline, McuMaxLatencyGuard, McuMemoryHeadroomMonitor, McuNetworkHealthMonitor,
    McuPipelineStageProfiler, McuPowerRailMonitor, McuSensorModeGovernor, McuSerialTunnelMonitor,
    McuSystemHealthRollup, McuThermalOpticsCompensator, McuVisionSessionLedger,
    MemoryHeadroomConfig, MemoryHeadroomSample, ModeGovernorConfig, ModeWindowSample, NetAddrMode,
    NetHealthConfig, NetPollSample, PeerUpdate, PowerRailConfig, ROLLUP_SUBSYSTEM_COUNT,
    ResetCause, RollupSubsystem, SensorModeProfile, SerialTunnelConfig, SerialTunnelKind,
    SerialTunnelSample, StageProfilerSummary, SubsystemVerdict, SystemHealthInputs,
    ThermalOpticsConfig, VisionSessionConfig, fnv1a_node_id_hash, pack_rollup_verdicts,
    unpack_verdict, write_health_beacon_json,
};

#[test]
fn full_16_subsystem_beacon_roundtrip_and_fail_closed_validation() {
    let evaluator = McuSystemHealthRollup::default();

    // Instantiate all 16 live monitors with a mix of Ok / Warn / Degraded / Critical verdicts!
    let mut power: McuPowerRailMonitor<4, 8> = McuPowerRailMonitor::new(12_950);
    let r0 = power
        .register_rail(PowerRailConfig::new(
            "5V_IN", 5_000, 4_750, 4_850, 5_300, 3_000, true,
        ))
        .unwrap();
    let _ = power.record_reading(r0, 5_000, 800); // Ok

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
            fps_x10: 600,
            rtt_us: 1_200,
        },
    );

    let mut stages: McuPipelineStageProfiler<4> = McuPipelineStageProfiler::new(4, 25_000);
    let _ = stages.register_stages(&["det"]);
    let _ = stages.record_frame(1, 2_500, &[2_500]);

    let mut net: McuNetworkHealthMonitor =
        McuNetworkHealthMonitor::new(NetHealthConfig::new(LinkTransportKind::Ethernet));
    net.set_ipv4(NetAddrMode::Dhcp, [192, 168, 1, 20]);
    let _ = net.record_poll(
        1_000,
        NetPollSample {
            link_up: true,
            poll_us: 1_500,
            rtt_us: Some(800),
            rx_frames: 50,
            tx_frames: 50,
            ..NetPollSample::default()
        },
    );

    let mut pacer_cfg = FramePacerDisciplineConfig::PRESET_30HZ;
    pacer_cfg.window_samples = 4;
    let mut pacer: McuFramePacerDiscipline = McuFramePacerDiscipline::new(pacer_cfg);
    let _ = pacer.record_frame(FramePacingSample {
        frame_period_us: 33_333,
        capture_wait_us: 1_000,
        display_vsync_us: 800,
        vsync_timeout: false,
        underrun: false,
    });

    let mut mem: McuMemoryHeadroomMonitor =
        McuMemoryHeadroomMonitor::new(MemoryHeadroomConfig::new());
    let _ = mem.record_sample(MemoryHeadroomSample {
        sram_total_bytes: 512 * 1024,
        sram_used_bytes: 192 * 1024,
        sram_largest_free_bytes: 256 * 1024,
        cores: [
            CoreStackSample {
                total_bytes: 16_384,
                used_bytes: 6_000,
            },
            CoreStackSample::EMPTY,
        ],
        ..MemoryHeadroomSample::default()
    });

    // Exposure -> DimHighGain (Warn)
    let mut exp: McuExposureTelemetryMonitor =
        McuExposureTelemetryMonitor::new(ExposureTelemetryConfig::new());
    let _ = exp.record_frame(12_000, 2_560, 20, 850, 0, 33_333);

    // Calib -> RecalibrateRecommended (Degraded)
    let mut calib: McuCalibrationDriftMonitor =
        McuCalibrationDriftMonitor::new(CalibDriftConfig::new(6_000, 6_000));
    let _ = calib.record_frame(9_000, 8_000, 6_000, 0);

    let mut serial: McuSerialTunnelMonitor =
        McuSerialTunnelMonitor::new(SerialTunnelConfig::new(SerialTunnelKind::UsbCdc));
    let _ = serial.record_tick(
        1_000,
        SerialTunnelSample {
            rx_frames: 10,
            tx_frames: 10,
            ..SerialTunnelSample::default()
        },
    );

    let mut vision: McuVisionSessionLedger =
        McuVisionSessionLedger::new(VisionSessionConfig::new());
    let _ = vision.record_frame(2, 1, false, 12_000, 0x03);

    let mut lat_guard: McuMaxLatencyGuard<4> =
        McuMaxLatencyGuard::new(LatencyGuardConfig::new(50_000));
    let _ = lat_guard.register_stage("det", 20_000);
    let _ = lat_guard.record_frame(20_000, &[8_000]);

    let mut cores: McuDualCoreBalanceMonitor =
        McuDualCoreBalanceMonitor::new(CoreBalanceConfig::new());
    let _ = cores.record_frame(8_000, 7_800, 20_000);

    let mut dma: McuDmaBusContentionMonitor<4> =
        McuDmaBusContentionMonitor::new(DmaContentionConfig::new(200_000));
    let _ = dma.register_channel("csi");
    let _ = dma.record_frame(
        16_667,
        &[DmaChannelSample {
            bytes: 300_000,
            stall_us: 100,
            underruns: 0,
            timeouts: 0,
        }],
    );

    let mut boot_loop = McuBootLoopGuard::new(BootLoopConfig::new());
    let _ = boot_loop.record_boot(ResetCause::PowerOn);

    let mut optics: McuThermalOpticsCompensator =
        McuThermalOpticsCompensator::new(ThermalOpticsConfig::new(250, 6_000, 6_000, 3_200, 2_400));
    let _ = optics.compensate(250);

    // SensorModeGov -> ThermalCapped (Critical) on bit 15!
    let mut mg_cfg = ModeGovernorConfig::new();
    mg_cfg.downshift_breaches = 1;
    let mut mode_gov: McuSensorModeGovernor<2> = McuSensorModeGovernor::new(mg_cfg);
    let _ = mode_gov.register_mode(SensorModeProfile::new(
        "640_120", 640, 480, 8_333, 8_000, 6_000,
    ));
    let _ = mode_gov.register_mode(SensorModeProfile::new(
        "320_30", 320, 240, 33_333, 32_000, 24_000,
    ));
    let _ = mode_gov.evaluate_window(ModeWindowSample {
        loop_max_us: 6_000,
        exposure_us: 3_000,
        temp_c_x10: 820,
    });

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

    let rollup = evaluator.evaluate(&SystemHealthInputs {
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
    assert_eq!(rollup.active_subsystem_mask, 0xFFFF);
    assert_eq!(rollup.active_count, ROLLUP_SUBSYSTEM_COUNT as u8);

    let meta = HealthBeaconMeta {
        node_id_hash: fnv1a_node_id_hash(b"cam-front-left"),
        seq: 42,
        uptime_s: 3_600,
        fps_x10: 598,
        det_p50_us: 4_120,
        det_max_us: 7_890,
        loop_p50_us: 14_200,
        loop_p99_us: 16_100,
        loop_max_us: 16_500,
        temp_c_x10: 615,
        sram_util_permille: 375,
        active_tags: 3,
        flags: 0x0001,
    };

    let mut pkt = [0u8; HEALTH_BEACON_LEN];
    assert_eq!(
        McuCompactHealthBeacon::encode_from_rollup(&rollup, meta, &mut pkt),
        Ok(HEALTH_BEACON_LEN)
    );
    assert_eq!(&pkt[..4], &HEALTH_BEACON_MAGIC);

    let decoded = McuCompactHealthBeacon::decode(&pkt).unwrap();
    assert_eq!(decoded.node_id_hash, meta.node_id_hash);
    assert_eq!(decoded.seq, 42);
    assert_eq!(decoded.uptime_s, 3_600);
    assert_eq!(decoded.active_subsystem_mask, 0xFFFF);
    assert_eq!(decoded.active_count, 16);
    assert_eq!(decoded.verdict_packed, pack_rollup_verdicts(&rollup));
    assert_eq!(decoded.health_score_permille, 325);
    assert_eq!(decoded.overall(), SubsystemVerdict::Critical);
    assert_eq!(
        decoded.worst_subsystem(),
        Some(RollupSubsystem::SensorModeGov)
    );
    assert_eq!(decoded.fps_x10, 598);
    assert_eq!(decoded.det_p50_us, 4_120);
    assert_eq!(decoded.det_max_us, 7_890);
    assert_eq!(decoded.loop_p50_us, 14_200);
    assert_eq!(decoded.loop_p99_us, 16_100);
    assert_eq!(decoded.loop_max_us, 16_500);
    assert_eq!(decoded.temp_c_x10, 615);
    assert_eq!(decoded.sram_util_permille, 375);
    assert_eq!(decoded.active_tags, 3);
    assert_eq!(decoded.flags, 1);

    // Check unpacked 2-bit verdicts across all 16 subsystems!
    assert_eq!(
        decoded.verdict_for(RollupSubsystem::Power),
        Some(SubsystemVerdict::Ok)
    );
    assert_eq!(
        decoded.verdict_for(RollupSubsystem::Exposure),
        Some(SubsystemVerdict::Warn)
    );
    assert_eq!(
        decoded.verdict_for(RollupSubsystem::CalibDrift),
        Some(SubsystemVerdict::Degraded)
    );
    assert_eq!(
        decoded.verdict_for(RollupSubsystem::SensorModeGov),
        Some(SubsystemVerdict::Critical)
    );
    assert_eq!(
        unpack_verdict(decoded.verdict_packed, RollupSubsystem::SensorModeGov),
        SubsystemVerdict::Critical
    );

    // Fail-closed decode checks.
    assert_eq!(
        McuCompactHealthBeacon::decode(&pkt[..63]),
        Err(HealthBeaconError::BufferTooSmall)
    );
    let mut bad_magic = pkt;
    bad_magic[0] = b'X';
    assert_eq!(
        McuCompactHealthBeacon::decode(&bad_magic),
        Err(HealthBeaconError::BadMagic)
    );
    let mut bad_crc = pkt;
    bad_crc[18] ^= 0x80;
    assert_eq!(
        McuCompactHealthBeacon::decode(&bad_crc),
        Err(HealthBeaconError::BadCrc)
    );
    let mut bad_crc_tail = pkt;
    bad_crc_tail[63] ^= 0x01;
    assert_eq!(
        McuCompactHealthBeacon::decode(&bad_crc_tail),
        Err(HealthBeaconError::BadCrc)
    );

    // Invalid field & verdict rejected on encode too.
    let mut invalid = decoded;
    invalid.overall_verdict = 9;
    assert_eq!(
        invalid.encode(&mut [0u8; 64]),
        Err(HealthBeaconError::InvalidVerdict)
    );

    let mut bad_score = decoded;
    bad_score.health_score_permille = 1_001;
    assert_eq!(
        bad_score.encode(&mut [0u8; 64]),
        Err(HealthBeaconError::InvalidField)
    );

    let mut bad_worst = decoded;
    bad_worst.worst_subsystem_id = 16;
    assert_eq!(
        bad_worst.encode(&mut [0u8; 64]),
        Err(HealthBeaconError::InvalidField)
    );

    // Empty rollup sets worst_subsystem_id = BEACON_WORST_NONE.
    let empty_rollup = evaluator.evaluate(&SystemHealthInputs::default());
    let empty_beacon = McuCompactHealthBeacon::from_rollup(&empty_rollup, HealthBeaconMeta::EMPTY);
    assert_eq!(empty_beacon.worst_subsystem_id, BEACON_WORST_NONE);
    assert_eq!(empty_beacon.worst_subsystem(), None);
    assert_eq!(empty_beacon.verdict_for(RollupSubsystem::Power), None);
}

#[test]
fn health_beacon_json_contract_and_zero_heap() {
    let mut wire = [0u8; HEALTH_BEACON_LEN];
    let mut json_buf = [0u8; 768];

    let (json_len, allocs) = counted(|| {
        let evaluator = McuSystemHealthRollup::default();
        let mut boot_loop = McuBootLoopGuard::new(BootLoopConfig::new());
        let _ = boot_loop.record_boot(ResetCause::TaskWdt);
        let bl_snap = boot_loop.snapshot();
        let rollup = evaluator.evaluate(&SystemHealthInputs {
            boot_loop: Some(&bl_snap),
            ..SystemHealthInputs::default()
        });

        let meta = HealthBeaconMeta {
            node_id_hash: fnv1a_node_id_hash(b"node-a"),
            seq: 7,
            uptime_s: 120,
            fps_x10: 600,
            det_p50_us: 3_100,
            det_max_us: 5_200,
            loop_p50_us: 12_000,
            loop_p99_us: 15_500,
            loop_max_us: 16_000,
            temp_c_x10: 485,
            sram_util_permille: 420,
            active_tags: 1,
            flags: 0,
        };
        assert_eq!(
            McuCompactHealthBeacon::encode_from_rollup(&rollup, meta, &mut wire),
            Ok(HEALTH_BEACON_LEN)
        );
        let decoded = McuCompactHealthBeacon::decode(&wire).unwrap();
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_health_beacon_json(&decoded, &mut tiny),
            Err(WebFrameError)
        );
        decoded.write_json(&mut json_buf).unwrap()
    });

    assert_eq!(allocs, 0, "McuCompactHealthBeacon must allocate zero heap");

    let json = core::str::from_utf8(&json_buf[..json_len]).unwrap();
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"magic\":\"DHB1\""));
    assert!(json.contains("\"seq\":7,\"uptime_s\":120"));
    assert!(json.contains("\"active_subsystem_mask\":8192,\"active_count\":1"));
    assert!(json.contains("\"overall_verdict\":\"warn\",\"worst_subsystem\":\"boot\""));
    assert!(json.contains("\"fps_x10\":600,\"det_p50_us\":3100,\"det_max_us\":5200"));
    assert!(json.contains("\"loop_p50_us\":12000,\"loop_p99_us\":15500,\"loop_max_us\":16000"));
    assert!(json.contains("\"temp_c_x10\":485,\"sram_util_permille\":420,\"active_tags\":1"));
    assert!(
        !json.contains("\"min\"") && !json.contains("\"min_") && !json.contains("_min\""),
        "JSON must strictly omit any min keys: {json}"
    );
}
