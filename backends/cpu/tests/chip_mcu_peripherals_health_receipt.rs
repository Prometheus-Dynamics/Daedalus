//! Integration tests for `#![no_std]` zero-alloc borrowed 3-monitor peripherals composer
//! [`McuPeripheralsHealthReceipt`]:
//! - Composes live snapshots of `McuSensorImuMonitor`, `McuTouchUiLatencyMonitor`, and
//!   `McuI2cBusHealthMonitor` across empty, all-Nominal, Degraded, and Faulted scenarios,
//! - Verifies `active_monitor_mask` (`0x07`), `nominal / degraded / faulted` counts,
//!   `peripherals_score_permille`, `worst_monitor_str()`, `motion_blur_risk_permille`,
//!   `total_i2c_errors`, `worst_touch_p99_us`,
//! - Zero-`core::fmt` `/v1/peripherals/health` JSON contract
//!   (`write_peripherals_health_receipt_json`, `WebFrameError` on small buffer, strictly zero
//!   `min` keys) and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    I2cBusHealthConfig, I2cTxnSample, I2cTxnStatus, ImuMotionSample, McuI2cBusHealthMonitor,
    McuPeripheralsHealthReceipt, McuSensorImuMonitor, McuTouchUiLatencyMonitor,
    PeripheralsHealthInputs, PeripheralsVerdict, SensorImuConfig, TouchUiConfig, TouchUiSample,
    write_peripherals_health_receipt_json,
};

fn build_nominal_monitors() -> (
    McuSensorImuMonitor,
    McuTouchUiLatencyMonitor,
    McuI2cBusHealthMonitor<2>,
) {
    let mut icfg = SensorImuConfig::new(200);
    icfg.window_samples = 4;
    let mut imu = McuSensorImuMonitor::new(icfg);
    for _ in 0..4 {
        let _ = imu.record_sample(ImuMotionSample {
            gyro_peak_mdps: 1_800,
            accel_jitter_mg: 14,
            sample_rate_hz: 200,
            fifo_overflow: false,
            read_ok: true,
        });
    }

    let mut tcfg = TouchUiConfig::new();
    tcfg.window_samples = 4;
    let mut touch = McuTouchUiLatencyMonitor::new(tcfg);
    for _ in 0..4 {
        let _ = touch.record_event(TouchUiSample {
            response_us: 6_000,
            view_id: 0,
            i2c_ok: true,
            dropped: false,
        });
    }

    let mut bcfg = I2cBusHealthConfig::new();
    bcfg.window_samples = 4;
    let mut i2c: McuI2cBusHealthMonitor<2> = McuI2cBusHealthMonitor::new(bcfg);
    i2c.register_bus(0, "sccb").unwrap();
    i2c.register_bus(1, "imu").unwrap();
    for bus in 0..2u8 {
        for _ in 0..4 {
            let _ = i2c
                .record_txn(I2cTxnSample {
                    bus_idx: bus,
                    txn_us: 300,
                    status: I2cTxnStatus::Ok,
                    bus_recovered: false,
                })
                .unwrap();
        }
    }

    (imu, touch, i2c)
}

#[test]
fn peripherals_health_receipt_composes_all_three_monitors_across_verdicts() {
    let composer = McuPeripheralsHealthReceipt::default();

    // 1. Empty inputs -> Nominal, mask 0x00, score 1000, worst "none".
    let empty = composer.compose(&PeripheralsHealthInputs::<2>::default());
    assert_eq!(empty.overall, PeripheralsVerdict::Nominal);
    assert_eq!(empty.active_monitor_mask, 0x00);
    assert_eq!(empty.peripherals_score_permille, 1_000);
    assert_eq!(empty.worst_monitor_str(), "none");

    // 2. All 3 nominal -> Nominal, mask 0x07, score 1000, worst "none".
    let (mut imu, mut touch, mut i2c) = build_nominal_monitors();
    let (is, ts, bs) = (imu.snapshot(), touch.snapshot(), i2c.snapshot());
    let r_ok = composer.compose(&PeripheralsHealthInputs {
        sensor_imu: Some(&is),
        touch_ui: Some(&ts),
        i2c_bus: Some(&bs),
    });
    assert_eq!(r_ok.overall, PeripheralsVerdict::Nominal);
    assert_eq!(r_ok.active_monitor_mask, 0x07);
    assert_eq!(r_ok.nominal_count, 3);
    assert_eq!(r_ok.degraded_count, 0);
    assert_eq!(r_ok.faulted_count, 0);
    assert_eq!(r_ok.peripherals_score_permille, 1_000);
    assert_eq!(r_ok.worst_monitor_str(), "none");
    assert_eq!(r_ok.total_i2c_errors, 0);
    assert!(r_ok.worst_touch_p99_us >= 5_000);

    // 3. Vibrate IMU -> Degraded, score 800, worst "imu".
    for _ in 0..4 {
        let _ = imu.record_sample(ImuMotionSample {
            gyro_peak_mdps: 54_000,
            accel_jitter_mg: 420,
            sample_rate_hz: 200,
            fifo_overflow: false,
            read_ok: true,
        });
    }
    let is_vib = imu.snapshot();
    let r_deg = composer.compose(&PeripheralsHealthInputs {
        sensor_imu: Some(&is_vib),
        touch_ui: Some(&ts),
        i2c_bus: Some(&bs),
    });
    assert_eq!(r_deg.overall, PeripheralsVerdict::Degraded);
    assert_eq!(r_deg.nominal_count, 2);
    assert_eq!(r_deg.degraded_count, 1);
    assert_eq!(r_deg.peripherals_score_permille, 800);
    assert_eq!(r_deg.worst_monitor_str(), "imu");
    assert!(r_deg.motion_blur_risk_permille >= 500);

    // 4. Fault touch (120 ms p99) + fault I2C (2 NACKs/4 = 500‰) -> Faulted!
    for _ in 0..4 {
        let _ = touch.record_event(TouchUiSample {
            response_us: 120_000,
            view_id: 1,
            i2c_ok: true,
            dropped: false,
        });
    }
    for i in 0..4u8 {
        let _ = i2c
            .record_txn(I2cTxnSample {
                bus_idx: 1,
                txn_us: 400,
                status: if i < 2 {
                    I2cTxnStatus::Nack
                } else {
                    I2cTxnStatus::Ok
                },
                bus_recovered: false,
            })
            .unwrap();
    }
    let (ts2, bs2) = (touch.snapshot(), i2c.snapshot());
    let r_flt = composer.compose(&PeripheralsHealthInputs {
        sensor_imu: Some(&is_vib),
        touch_ui: Some(&ts2),
        i2c_bus: Some(&bs2),
    });
    assert_eq!(r_flt.overall, PeripheralsVerdict::Faulted);
    assert_eq!(r_flt.degraded_count, 1);
    assert_eq!(r_flt.faulted_count, 2);
    assert_eq!(r_flt.peripherals_score_permille, 0);
    assert_eq!(r_flt.total_i2c_errors, 2);
    assert!(r_flt.worst_touch_p99_us >= 100_000);
    assert_eq!(r_flt.worst_monitor_str(), "touch");
}

#[test]
fn peripherals_health_receipt_json_contract_zero_min_and_zero_heap_proof() {
    let (imu, touch, i2c) = build_nominal_monitors();
    let composer = McuPeripheralsHealthReceipt::default();
    let mut buf = [0u8; 1_024];

    let (len, allocs) = counted(|| {
        let (is, ts, bs) = (imu.snapshot(), touch.snapshot(), i2c.snapshot());
        let receipt = composer.compose(&PeripheralsHealthInputs {
            sensor_imu: Some(&is),
            touch_ui: Some(&ts),
            i2c_bus: Some(&bs),
        });
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_peripherals_health_receipt_json(&receipt, &mut tiny),
            Err(WebFrameError)
        );
        receipt.write_json(&mut buf).unwrap()
    });
    assert_eq!(allocs, 0, "compose + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"overall\":\"nominal\""));
    assert!(json.contains("\"worst_monitor\":\"none\""));
    assert!(json.contains("\"active_monitor_mask\":7"));
    assert!(json.contains("\"nominal_count\":3"));
    assert!(json.contains("\"peripherals_score_permille\":1000"));
    assert!(json.contains("\"motion_blur_risk_permille\":"));
    assert!(json.contains("\"total_i2c_errors\":0"));
    assert!(json.contains("\"worst_touch_p99_us\":"));
    assert!(json.contains("\"name\":\"imu\""));
    assert!(json.contains("\"name\":\"touch\""));
    assert!(json.contains("\"name\":\"i2c\""));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
