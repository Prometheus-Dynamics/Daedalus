//! Integration tests for `#![no_std]` zero-alloc [`McuIsrLatencyMonitor`]:
//! - Multi-IRQ hardware interrupt & DMA-callback tracking (`csi_sof`, `vdma`, `vsync`, `uart`,
//!   `emac`, `timer`), sanitized ASCII tags, per-IRQ `overrun_budget_us`, `fire_count`,
//!   `overrun_count`, `missed_count`, and lockstep [`LogLinearHist`] `handler_us`
//!   (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`),
//! - Pure-32-bit `isr_duty_permille`, `worst_irq_idx`, and non-latching [`IsrVerdict`]
//!   (`Quiet -> Busy -> Storm -> Quiet`),
//! - Zero-`core::fmt` `/v1/isr/health` JSON contract (`write_isr_latency_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), `reset()`, and `CountingAlloc`
//!   zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ISR_NO_IRQ, IsrFireSample, IsrLatencyConfig, IsrMonitorError, IsrVerdict, McuIsrLatencyMonitor,
    write_isr_latency_health_json,
};

#[test]
fn isr_latency_monitor_verdicts_duty_storm_and_recovery() {
    let mut cfg = IsrLatencyConfig::new();
    cfg.window_samples = 8;
    cfg.default_overrun_budget_us = 250;
    cfg.busy_duty_permille = 100; // 10%
    cfg.storm_duty_permille = 300; // 30%
    cfg.busy_handler_p99_us = 200;
    cfg.storm_handler_p99_us = 1_000;
    cfg.busy_overruns = 1;
    cfg.storm_overruns = 4;
    cfg.busy_missed = 1;
    cfg.storm_missed = 2;

    let mut mon: McuIsrLatencyMonitor<8, 16> = McuIsrLatencyMonitor::new(cfg);
    mon.register_irq(0, b"CSI-SOF", 150).unwrap();
    mon.register_irq(1, b"VDMA.0", 200).unwrap();
    mon.register_irq(2, b"VSYNC", 120).unwrap();
    mon.register_irq(3, b"EMAC", 0).unwrap(); // uses default 250 us
    assert_eq!(
        mon.register_irq(8, b"bad", 100),
        Err(IsrMonitorError::InvalidIrqIndex)
    );
    assert_eq!(mon.verdict(), IsrVerdict::Quiet);
    assert_eq!(mon.snapshot().worst_irq_idx, ISR_NO_IRQ);

    // 1. Quiet window: 8 ISRs of 40 us each (320 us total) over 7_000 us -> ~45 permille duty -> Quiet!
    for i in 0u32..8 {
        let v = mon
            .record_irq(IsrFireSample {
                irq_idx: (i % 4) as usize,
                handler_us: 40,
                missed: 0,
                now_us: 10_000 + i * 1_000,
            })
            .unwrap();
        assert_eq!(v, IsrVerdict::Quiet);
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.windows_completed, 1);
    assert_eq!(s1.verdict, IsrVerdict::Quiet);
    assert_eq!(s1.enabled_irqs, 4);
    assert_eq!(s1.total_fires, 8);
    assert_eq!(s1.total_overruns, 0);
    assert_eq!(s1.total_handler_us, 320);
    // 320 * 1000 / 7000 = 45 permille
    assert_eq!(s1.isr_duty_permille, 45);
    assert_eq!(s1.irqs[0].tag_str(), "csi-sof");
    assert_eq!(s1.irqs[1].tag_str(), "vdma_0");
    assert_eq!(s1.irqs[3].overrun_budget_us, 250);

    // 2. Busy window: 15% duty (150 us every 1_000 us -> 1_200 / 8_000 = 150 permille) + 1 overrun on
    // VSYNC (budget 120 us) -> Busy!
    let mut t = 18_000u32;
    for i in 0u32..8 {
        let _ = mon
            .record_irq(IsrFireSample {
                irq_idx: if i == 2 { 2 } else { 3 },
                handler_us: 150,
                missed: 0,
                now_us: t,
            })
            .unwrap();
        t = t.wrapping_add(1_000);
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.windows_completed, 2);
    assert_eq!(s2.verdict, IsrVerdict::Busy);
    assert_eq!(s2.isr_duty_permille, 150);
    assert_eq!(s2.total_overruns, 1);
    assert_eq!(s2.irqs[2].overrun_count, 1);

    // 3. Storm window: EMAC fires 1_200 us handlers + 2 missed interrupts + > 30% duty -> Storm!
    for i in 0u32..8 {
        let _ = mon
            .record_irq(IsrFireSample {
                irq_idx: 3,
                handler_us: 1_200,
                missed: if i < 2 { 1 } else { 0 },
                now_us: t,
            })
            .unwrap();
        t = t.wrapping_add(2_000);
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.windows_completed, 3);
    assert_eq!(s3.verdict, IsrVerdict::Storm);
    assert_eq!(s3.worst_irq_idx, 3);
    assert_eq!(s3.total_missed, 2);
    assert_eq!(s3.total_overruns, 8);
    assert!(s3.isr_duty_permille >= 300);
    assert_eq!(s3.irqs[3].handler_us.lifetime_max, 1_200);

    // 4. Non-latching recovery back to Quiet on a calm window!
    for i in 0u32..8 {
        let _ = mon
            .record_irq(IsrFireSample {
                irq_idx: (i % 4) as usize,
                handler_us: 30,
                missed: 0,
                now_us: t,
            })
            .unwrap();
        t = t.wrapping_add(1_000);
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, IsrVerdict::Quiet);
    assert_eq!(s4.total_overruns, 0);
    assert_eq!(s4.total_missed, 0);
    // 240 us across 9_000 us window (2_000 us tail gap from Storm + 7 * 1_000 us) = 26 permille.
    assert_eq!(s4.isr_duty_permille, 26);
    assert_eq!(s4.lifetime.overrun_count, 9);
    assert_eq!(s4.irqs[3].handler_us.lifetime_max, 1_200);
}

#[test]
fn isr_latency_monitor_json_contract_and_zero_heap() {
    let mut buf = [0u8; 3_072];

    let (len, allocs) = counted(|| {
        let mut cfg = IsrLatencyConfig::new();
        cfg.window_samples = 4;
        let mut mon: McuIsrLatencyMonitor<8, 16> = McuIsrLatencyMonitor::new(cfg);
        mon.register_irq(0, b"csi_sof", 150).unwrap();
        mon.register_irq(1, b"timer", 100).unwrap();

        for i in 0u32..4 {
            let _ = mon
                .record_irq(IsrFireSample {
                    irq_idx: (i & 1) as usize,
                    handler_us: if (i & 1) == 0 { 60 } else { 30 },
                    missed: 0,
                    now_us: 1_000 + i * 1_000,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.windows_completed, 1);
        assert_eq!(snap.verdict, IsrVerdict::Quiet);
        assert_eq!(snap.worst_irq_idx, 0);

        let mut tiny = [0u8; 40];
        assert_eq!(
            write_isr_latency_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();

        mon.reset();
        let cleared = mon.snapshot();
        assert_eq!(cleared.verdict, IsrVerdict::Quiet);
        assert_eq!(cleared.total_fires, 0);
        assert_eq!(cleared.enabled_irqs, 2);
        assert_eq!(cleared.worst_irq_idx, ISR_NO_IRQ);
        n
    });

    assert_eq!(allocs, 0, "steady-state path must not allocate");
    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"quiet\""));
    assert!(json.contains("\"enabled_irqs\":2"));
    assert!(json.contains("\"total_fires\":4"));
    assert!(json.contains("\"isr_duty_permille\":60"));
    assert!(json.contains("\"worst_irq_idx\":0"));
    assert!(json.contains("\"tag\":\"csi_sof\""));
    assert!(json.contains("\"tag\":\"timer\""));
    assert!(json.contains("\"handler_us\":{\"samples\":2"));
    assert!(json.contains("\"lifetime_max\":60"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
