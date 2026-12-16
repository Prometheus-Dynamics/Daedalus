//! Integration tests for `#![no_std]` zero-alloc top-level 4-domain composer
//! [`McuNodeExecutiveReceipt`]:
//! - Partial subsets (`active_domain_mask` `0x00`, `0x0A`, `0x0F`),
//! - All-4 ready (`overall == Ready`, `active_domain_mask == 0x0F`, `executive_score_permille ==
//!   1000`, `worst_domain_str() == "none"`, `worst_sub_str() == "none"`),
//! - Degraded & Blocked escalations across `vision_compliance`, `media_pipeline`, `runtime_audit`,
//!   and `platform_health`, aggregating `worst_domain_tag`, `worst_sub_tag`, `worst_latency_us`,
//!   and `total_fault_events`,
//! - Zero-`core::fmt` `/v1/node/executive` JSON contract (`write_node_executive_receipt_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    CachePerfConfig, CachePerfSample, ExecutiveDomain, ExecutiveVerdict, IsrFireSample,
    IsrLatencyConfig, McuCachePerfMonitor, McuIsrLatencyMonitor, McuMediaPipelineReceipt,
    McuMemoryPoolProfiler, McuNodeExecutiveReceipt, McuPlatformHealthReceipt,
    McuPoseStabilityMonitor, McuRuntimeAuditReceipt, McuSensorClockMonitor,
    McuVisionComplianceReceipt, McuVisionPipelineBudget, MediaPipelineInputs, MemoryPoolConfig,
    MemoryPoolSample, NodeExecutiveConfig, NodeExecutiveInputs, PlatformHealthInputs,
    PoseObservation, PoseStabilityConfig, RuntimeAuditInputs, SensorClockConfig,
    VisionComplianceInputs, VisionPipelineBudgetConfig, VisionStageTimings,
    write_node_executive_receipt_json,
};

#[test]
fn node_executive_receipt_composes_all_four_domains_and_escalations() {
    let exec = McuNodeExecutiveReceipt::default();

    // 1. Empty inputs -> Ready, mask 0x00, score 1000, worst_domain/sub "none".
    let empty = exec.compose(&NodeExecutiveInputs::default());
    assert_eq!(empty.overall, ExecutiveVerdict::Ready);
    assert_eq!(empty.active_domain_mask, 0x00);
    assert_eq!(empty.ready_count, 0);
    assert_eq!(empty.executive_score_permille, 1_000);
    assert_eq!(empty.worst_domain_str(), "none");
    assert_eq!(empty.worst_sub_str(), "none");
    assert_eq!(empty.worst_latency_us, 0);
    assert_eq!(empty.total_fault_events, 0);

    // Build one representative live monitor per domain -> compose all 4 domain receipts!
    let mut pcfg = PoseStabilityConfig::new();
    pcfg.window_samples = 2;
    let mut pose: McuPoseStabilityMonitor = McuPoseStabilityMonitor::new(pcfg);
    for f in 1u32..=2 {
        let _ = pose.record_pose(
            f,
            PoseObservation {
                tag_id: 1,
                tx_mm: 1_000,
                ty_mm: 0,
                tz_mm: 2_000,
                nx_q10: 0,
                ny_q10: 0,
                nz_q10: 1_024,
                jitter_mpx: 100,
                skew_permille: 50,
            },
        );
    }
    let ps = pose.snapshot();
    let vis_r = McuVisionComplianceReceipt::default().evaluate(&VisionComplianceInputs {
        pose_stability: Some(&ps),
        ..VisionComplianceInputs::default()
    });

    let mut vcfg = VisionPipelineBudgetConfig::new(20_000);
    vcfg.window_samples = 2;
    let mut budget: McuVisionPipelineBudget = McuVisionPipelineBudget::new(vcfg);
    for _ in 0..2 {
        let _ = budget.record_frame(VisionStageTimings {
            detect_us: 5_000,
            pose_us: 1_500,
            overlay_us: 500,
            encode_us: 2_000,
            comms_us: 500,
        });
    }
    let bs = budget.snapshot();
    let med_r = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4> {
        vision_budget: Some(&bs),
        ..MediaPipelineInputs::default()
    });

    let mut ccfg = SensorClockConfig::new(20_000);
    ccfg.window_samples = 2;
    let mut clk: McuSensorClockMonitor = McuSensorClockMonitor::new(ccfg);
    for _ in 0..2 {
        let _ = clk.record_period_us(20_010);
    }
    let cs = clk.snapshot();
    let run_r = McuRuntimeAuditReceipt::default().compose(&RuntimeAuditInputs::<4, 4> {
        sensor_clock: Some(&cs),
        ..RuntimeAuditInputs::default()
    });

    let mut mcfg = MemoryPoolConfig::new();
    mcfg.window_samples = 2;
    let mut mem: McuMemoryPoolProfiler<4, 16> = McuMemoryPoolProfiler::new(mcfg);
    mem.register_pool(0, b"sram", 256_000).unwrap();
    for _ in 0..2 {
        let _ = mem
            .record_pool(MemoryPoolSample {
                pool_idx: 0,
                capacity_bytes: 256_000,
                used_bytes: 100_000,
                largest_free_block_bytes: 150_000,
                alloc_failures: 0,
            })
            .unwrap();
    }
    let ms = mem.snapshot();
    let plat_r = McuPlatformHealthReceipt::default().compose(&PlatformHealthInputs::<4, 8> {
        memory_pools: Some(&ms),
        ..PlatformHealthInputs::default()
    });

    // 2. Partial subset (media + platform -> mask 0x0A).
    let partial = exec.compose(&NodeExecutiveInputs {
        vision_compliance: None,
        media_pipeline: Some(&med_r),
        runtime_audit: None,
        platform_health: Some(&plat_r),
    });
    assert_eq!(partial.active_domain_mask, 0x0A);
    assert_eq!(partial.ready_count, 2);
    assert_eq!(partial.overall, ExecutiveVerdict::Ready);

    // 3. All 4 ready -> mask 0x0F, score 1000, worst_latency_us == 9_500.
    let all_ready = exec.compose(&NodeExecutiveInputs {
        vision_compliance: Some(&vis_r),
        media_pipeline: Some(&med_r),
        runtime_audit: Some(&run_r),
        platform_health: Some(&plat_r),
    });
    assert_eq!(all_ready.active_domain_mask, 0x0F);
    assert_eq!(all_ready.overall, ExecutiveVerdict::Ready);
    assert_eq!(all_ready.ready_count, 4);
    assert_eq!(all_ready.executive_score_permille, 1_000);
    assert_eq!(all_ready.worst_domain_str(), "none");
    assert_eq!(all_ready.worst_sub_str(), "none");
    assert_eq!(all_ready.worst_latency_us, 9_500);

    // 4. Escalate: media -> Degraded (tight vision budget 18_000 us), runtime -> Blocked (2 clock
    // gaps), platform -> Blocked (1 alloc failure + 1 ISR overrun + 2_500 us cache stall).
    for _ in 0..2 {
        let _ = budget.record_frame(VisionStageTimings {
            detect_us: 12_000,
            pose_us: 2_000,
            overlay_us: 1_000,
            encode_us: 2_500,
            comms_us: 500,
        });
        let _ = clk.record_period_us(40_000);
        let _ = mem
            .record_pool(MemoryPoolSample {
                pool_idx: 0,
                capacity_bytes: 256_000,
                used_bytes: 250_000,
                largest_free_block_bytes: 4_000,
                alloc_failures: 1,
            })
            .unwrap();
    }
    let mut icfg = IsrLatencyConfig::new();
    icfg.window_samples = 2;
    let mut isr: McuIsrLatencyMonitor<8, 16> = McuIsrLatencyMonitor::new(icfg);
    isr.register_irq(0, b"csi_sof", 100).unwrap();
    for i in 0u32..2 {
        let _ = isr
            .record_irq(IsrFireSample {
                irq_idx: 0,
                handler_us: 150, // overrun
                missed: 0,
                now_us: 1_000 + i * 2_000,
            })
            .unwrap();
    }
    let mut kcfg = CachePerfConfig::new();
    kcfg.window_samples = 2;
    let mut cache: McuCachePerfMonitor = McuCachePerfMonitor::new(kcfg);
    for _ in 0..2 {
        let _ = cache.record_sample(CachePerfSample {
            l1i_accesses: 100_000,
            l1i_misses: 1_000,
            l1d_accesses: 100_000,
            l1d_misses: 1_000,
            writebacks: 1,
            invalidates: 1,
            sync_bytes: 4_096,
            sync_stall_us: 2_500,
        });
    }

    let bs2 = budget.snapshot();
    let cs2 = clk.snapshot();
    let ms2 = mem.snapshot();
    let is2 = isr.snapshot();
    let ks2 = cache.snapshot();
    let med_r2 = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4> {
        vision_budget: Some(&bs2),
        ..MediaPipelineInputs::default()
    });
    let run_r2 = McuRuntimeAuditReceipt::default().compose(&RuntimeAuditInputs::<4, 4> {
        sensor_clock: Some(&cs2),
        ..RuntimeAuditInputs::default()
    });
    let plat_r2 = McuPlatformHealthReceipt::default().compose(&PlatformHealthInputs::<4, 8> {
        memory_pools: Some(&ms2),
        isr_latency: Some(&is2),
        cache_perf: Some(&ks2),
    });

    let blocked = exec.compose(&NodeExecutiveInputs {
        vision_compliance: Some(&vis_r),
        media_pipeline: Some(&med_r2),
        runtime_audit: Some(&run_r2),
        platform_health: Some(&plat_r2),
    });
    assert_eq!(blocked.overall, ExecutiveVerdict::Blocked);
    assert_eq!(blocked.active_domain_mask, 0x0F);
    assert_eq!(blocked.ready_count, 1);
    assert_eq!(blocked.degraded_count, 1);
    assert_eq!(blocked.blocked_count, 2);
    // 1000 - 150 - 2*400 = 50
    assert_eq!(blocked.executive_score_permille, 50);
    assert_eq!(blocked.worst_domain_str(), "runtime");
    assert_eq!(blocked.worst_sub_str(), "clock");
    assert_eq!(
        blocked.domain(ExecutiveDomain::MediaPipeline).verdict,
        ExecutiveVerdict::Degraded
    );
    assert_eq!(
        blocked.domain(ExecutiveDomain::RuntimeAudit).verdict,
        ExecutiveVerdict::Blocked
    );
    assert_eq!(
        blocked.domain(ExecutiveDomain::PlatformHealth).verdict,
        ExecutiveVerdict::Blocked
    );
    assert!(blocked.worst_latency_us >= 18_000);
    // 2 clock gaps + 2 alloc failures + 2 ISR overruns = 6
    assert_eq!(blocked.total_fault_events, 6);
}

#[test]
fn node_executive_receipt_json_contract_and_zero_heap() {
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let mut vcfg = VisionPipelineBudgetConfig::new(20_000);
        vcfg.window_samples = 2;
        let mut budget: McuVisionPipelineBudget = McuVisionPipelineBudget::new(vcfg);
        for _ in 0..2 {
            let _ = budget.record_frame(VisionStageTimings {
                detect_us: 12_000,
                pose_us: 2_000,
                overlay_us: 1_000,
                encode_us: 2_500,
                comms_us: 500,
            });
        }
        let bs = budget.snapshot();
        let med_r = McuMediaPipelineReceipt::default().compose(&MediaPipelineInputs::<4> {
            vision_budget: Some(&bs),
            ..MediaPipelineInputs::default()
        });
        let exec = McuNodeExecutiveReceipt::new(NodeExecutiveConfig::new());
        let inputs = NodeExecutiveInputs {
            vision_compliance: None,
            media_pipeline: Some(&med_r),
            runtime_audit: None,
            platform_health: None,
        };
        let receipt = exec.compose(&inputs);
        assert_eq!(receipt.overall, ExecutiveVerdict::Degraded);
        assert_eq!(receipt.worst_domain_str(), "media");
        assert_eq!(receipt.worst_sub_str(), "vision");

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_node_executive_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        exec.write_json(&inputs, &mut buf).unwrap()
    });

    assert_eq!(allocs, 0, "steady-state compose + JSON must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"degraded\""));
    assert!(json.contains("\"worst_domain\":\"media\""));
    assert!(json.contains("\"worst_sub\":\"vision\""));
    assert!(json.contains("\"active_domain_mask\":2"));
    assert!(json.contains("\"degraded_count\":1"));
    assert!(json.contains("\"executive_score_permille\":850"));
    assert!(json.contains("\"worst_latency_us\":18000"));
    assert!(json.contains("\"total_fault_events\":0"));
    assert!(json.contains("\"domains\":{\"vision\":{\"present\":false"));
    assert!(json.contains(",\"media\":{\"present\":true"));
    assert!(json.contains(",\"runtime\":{\"present\":false"));
    assert!(json.contains(",\"platform\":{\"present\":false"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
