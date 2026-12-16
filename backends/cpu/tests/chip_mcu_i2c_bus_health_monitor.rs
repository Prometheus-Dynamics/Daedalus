//! Integration tests for `#![no_std]` zero-alloc [`McuI2cBusHealthMonitor`]:
//! - Per-bus tag sanitization, invalid-bus rejection (`I2cBusError::InvalidBusIndex`),
//! - `Clean -> Contended -> Faulted -> Clean` non-latching state transitions across NACKs,
//!   arbitration losses, timeouts, 9-clock bus recoveries, and rolling `txn_us`
//!   `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//! - Aggregate `worst_bus_idx`, `reset()` preserving registered tags,
//! - Zero-`core::fmt` `/v1/i2c/health` JSON contract (`write_i2c_bus_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    I2C_NO_BUS, I2cBusError, I2cBusHealthConfig, I2cBusVerdict, I2cTxnSample, I2cTxnStatus,
    McuI2cBusHealthMonitor, write_i2c_bus_health_json,
};

#[test]
fn i2c_bus_health_multi_bus_contention_fault_and_non_latching_recovery() {
    let mut cfg = I2cBusHealthConfig::new();
    cfg.window_samples = 4;

    let mut mon: McuI2cBusHealthMonitor<2> = McuI2cBusHealthMonitor::new(cfg);
    mon.register_bus(0, "CAM_SCCB!").unwrap();
    mon.register_bus(1, "IMU-TCH").unwrap();
    assert_eq!(
        mon.register_bus(2, "bad"),
        Err(I2cBusError::InvalidBusIndex)
    );
    assert_eq!(
        mon.record_txn(I2cTxnSample {
            bus_idx: 2,
            ..I2cTxnSample::default()
        }),
        Err(I2cBusError::InvalidBusIndex)
    );

    // 1. Clean windows on both buses -> Clean, worst_bus_idx == I2C_NO_BUS.
    for bus in 0..2u8 {
        for _ in 0..4 {
            assert_eq!(
                mon.record_txn(I2cTxnSample {
                    bus_idx: bus,
                    txn_us: 320,
                    status: I2cTxnStatus::Ok,
                    bus_recovered: false,
                }),
                Ok(I2cBusVerdict::Clean)
            );
        }
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, I2cBusVerdict::Clean);
    assert_eq!(s1.active_buses, 2);
    assert_eq!(s1.worst_bus_idx, I2C_NO_BUS);
    assert_eq!(s1.buses[0].tag_str(), "cam_sccb");
    assert_eq!(s1.buses[1].tag_str(), "imu-tch");

    // 2. Bus 1 sees 1 arbitration loss + 1 bus recovery -> Contended (worst_bus_idx == 1).
    let _ = mon
        .record_txn(I2cTxnSample {
            bus_idx: 1,
            txn_us: 3_200,
            status: I2cTxnStatus::ArbLost,
            bus_recovered: true,
        })
        .unwrap();
    for _ in 0..3 {
        let _ = mon
            .record_txn(I2cTxnSample {
                bus_idx: 1,
                txn_us: 350,
                status: I2cTxnStatus::Ok,
                bus_recovered: false,
            })
            .unwrap();
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, I2cBusVerdict::Faulted); // 1/4 = 250‰ >= 150‰ faulted threshold!
    assert_eq!(s2.worst_bus_idx, 1);
    assert_eq!(s2.buses[1].arb_lost_count, 1);
    assert_eq!(s2.buses[1].bus_recovery_count, 1);
    assert_eq!(s2.buses[1].err_rate_permille, 250);
    assert_eq!(s2.total_bus_recoveries, 1);

    // 3. Bus 1 rolls a slow-but-error-free window (3_000 us >= 2_500 us) -> Contended!
    for _ in 0..4 {
        let _ = mon
            .record_txn(I2cTxnSample {
                bus_idx: 1,
                txn_us: 3_000,
                status: I2cTxnStatus::Ok,
                bus_recovered: false,
            })
            .unwrap();
    }
    assert_eq!(mon.verdict(), I2cBusVerdict::Contended);
    assert_eq!(mon.snapshot().worst_bus_idx, 1);

    // 4. Clean fast window on bus 1 -> recovers non-latchingly back to Clean!
    for _ in 0..4 {
        let _ = mon
            .record_txn(I2cTxnSample {
                bus_idx: 1,
                txn_us: 300,
                status: I2cTxnStatus::Ok,
                bus_recovered: false,
            })
            .unwrap();
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, I2cBusVerdict::Clean);
    assert_eq!(s3.worst_bus_idx, I2C_NO_BUS);
    assert_eq!(s3.buses[1].txn_us.lifetime_max, 3_200);
    assert_eq!(s3.total_errors, 1);
}

#[test]
fn i2c_bus_health_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = I2cBusHealthConfig::new();
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_536];
    let (len, allocs) = counted(|| {
        let mut mon: McuI2cBusHealthMonitor<2> = McuI2cBusHealthMonitor::new(cfg);
        mon.register_bus(0, "sccb").unwrap();
        mon.register_bus(1, "pmic").unwrap();
        for i in 0..4u32 {
            let _ = mon
                .record_txn(I2cTxnSample {
                    bus_idx: 0,
                    txn_us: 250 + i * 50,
                    status: I2cTxnStatus::Ok,
                    bus_recovered: false,
                })
                .unwrap();
            let _ = mon
                .record_txn(I2cTxnSample {
                    bus_idx: 1,
                    txn_us: 400 + i * 25,
                    status: I2cTxnStatus::Ok,
                    bus_recovered: false,
                })
                .unwrap();
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, I2cBusVerdict::Clean);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_i2c_bus_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().buses[0].tag_str(), "sccb");
        assert_eq!(mon.snapshot().buses[0].txns_ok, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"clean\""));
    assert!(json.contains("\"active_buses\":2"));
    assert!(json.contains("\"tag\":\"sccb\""));
    assert!(json.contains("\"tag\":\"pmic\""));
    assert!(json.contains("\"txns_ok\":4"));
    assert!(json.contains("\"nack_count\":0"));
    assert!(json.contains("\"arb_lost_count\":0"));
    assert!(json.contains("\"timeout_count\":0"));
    assert!(json.contains("\"bus_recovery_count\":0"));
    assert!(json.contains("\"txn_us\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":475"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
