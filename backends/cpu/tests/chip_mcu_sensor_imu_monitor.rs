//! Integration tests for `#![no_std]` zero-alloc [`McuSensorImuMonitor`]:
//! - Pure-32-bit `imu_peak_axis_u32` and `imu_accel_jitter_from_xyz_mg` helpers,
//! - `Steady -> Vibrating -> Faulted -> Steady` non-latching state transitions across gyro
//!   motion-blur rate, accel vibration jitter, FIFO overflows, and bus read errors,
//! - Rolling `gyro_peak_mdps` & `accel_jitter_mg` `AVG/P50/P90/P99/MAX` + `lifetime_max`,
//!   `motion_blur_risk_permille`, `reset()`,
//! - Zero-`core::fmt` `/v1/imu/health` JSON contract (`write_sensor_imu_health_json`,
//!   `WebFrameError` on small buffer, strictly zero `min` keys), and `CountingAlloc` zero-heap
//!   proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    ImuHealthVerdict, ImuMotionSample, McuSensorImuMonitor, SensorImuConfig,
    imu_accel_jitter_from_xyz_mg, imu_peak_axis_u32, write_sensor_imu_health_json,
};

#[test]
fn sensor_imu_helpers_vibration_faults_and_non_latching_recovery() {
    assert_eq!(imu_peak_axis_u32(-12_000, 4_500, 8_000), 12_000);
    assert_eq!(imu_accel_jitter_from_xyz_mg(0, 0, 1_000), 0);
    assert_eq!(imu_accel_jitter_from_xyz_mg(600, 800, 0), 0);
    assert_eq!(imu_accel_jitter_from_xyz_mg(0, 0, -1_400), 400);

    let mut cfg = SensorImuConfig::new(200);
    cfg.window_samples = 4;
    cfg.fault_fifo_overflows = 2;
    cfg.fault_read_errors = 2;

    let mut mon: McuSensorImuMonitor = McuSensorImuMonitor::new(cfg);
    assert_eq!(mon.verdict(), ImuHealthVerdict::Steady);

    // 1. Quiet stationary window -> Steady, low motion_blur_risk_permille.
    for _ in 0..4 {
        assert_eq!(
            mon.record_sample(ImuMotionSample {
                gyro_peak_mdps: 1_800,
                accel_jitter_mg: 14,
                sample_rate_hz: 200,
                fifo_overflow: false,
                read_ok: true,
            }),
            ImuHealthVerdict::Steady
        );
    }
    let s1 = mon.snapshot();
    assert_eq!(s1.verdict, ImuHealthVerdict::Steady);
    assert_eq!(s1.samples_ok, 4);
    assert_eq!(s1.sample_rate_hz, 200);
    assert!(s1.motion_blur_risk_permille < 50);
    assert_eq!(s1.windows_completed, 1);

    // 2. High vibration window (gyro 54_000 mdps, accel jitter 420 mg) -> Vibrating, blur risk ~600‰.
    for _ in 0..4 {
        let _ = mon.record_sample(ImuMotionSample {
            gyro_peak_mdps: 54_000,
            accel_jitter_mg: 420,
            sample_rate_hz: 200,
            fifo_overflow: false,
            read_ok: true,
        });
    }
    let s2 = mon.snapshot();
    assert_eq!(s2.verdict, ImuHealthVerdict::Vibrating);
    assert!(s2.motion_blur_risk_permille >= 500);

    // 3. Bus read errors + FIFO overflows in window -> Faulted!
    for i in 0..4u8 {
        let _ = mon.record_sample(ImuMotionSample {
            gyro_peak_mdps: 2_000,
            accel_jitter_mg: 20,
            sample_rate_hz: 0,
            fifo_overflow: i < 2,
            read_ok: i >= 2,
        });
    }
    let s3 = mon.snapshot();
    assert_eq!(s3.verdict, ImuHealthVerdict::Faulted);
    assert_eq!(s3.fifo_overflow_count, 2);
    assert_eq!(s3.read_error_count, 2);
    assert_eq!(s3.samples_ok, 2);
    assert_eq!(s3.gyro_peak_mdps.lifetime_max, 54_000);
    assert_eq!(s3.accel_jitter_mg.lifetime_max, 420);

    // 4. Clean steady window rolls over -> recovers non-latchingly back to Steady!
    for _ in 0..4 {
        let _ = mon.record_sample(ImuMotionSample {
            gyro_peak_mdps: 1_500,
            accel_jitter_mg: 12,
            sample_rate_hz: 200,
            fifo_overflow: false,
            read_ok: true,
        });
    }
    let s4 = mon.snapshot();
    assert_eq!(s4.verdict, ImuHealthVerdict::Steady);
    assert_eq!(s4.fifo_overflow_count, 0);
    assert_eq!(s4.read_error_count, 0);
    assert_eq!(s4.lifetime_fifo_overflows, 2);
    assert_eq!(s4.lifetime_read_errors, 2);
}

#[test]
fn sensor_imu_json_contract_zero_min_and_zero_heap_proof() {
    let mut cfg = SensorImuConfig::new(250);
    cfg.window_samples = 4;

    let mut buf = [0u8; 1_024];
    let (len, allocs) = counted(|| {
        let mut mon: McuSensorImuMonitor = McuSensorImuMonitor::new(cfg);
        for i in 0..4u32 {
            let _ = mon.record_sample(ImuMotionSample {
                gyro_peak_mdps: 2_000 + i * 200,
                accel_jitter_mg: 15 + i * 5,
                sample_rate_hz: 250,
                fifo_overflow: false,
                read_ok: true,
            });
        }
        let snap = mon.snapshot();
        assert_eq!(snap.verdict, ImuHealthVerdict::Steady);
        let mut tiny = [0u8; 32];
        assert_eq!(
            write_sensor_imu_health_json(&snap, &mut tiny),
            Err(WebFrameError)
        );
        let n = mon.write_json(&mut buf).unwrap();
        mon.reset();
        assert_eq!(mon.snapshot().lifetime_samples_ok, 0);
        assert_eq!(mon.snapshot().windows_completed, 0);
        n
    });
    assert_eq!(allocs, 0, "steady-state ingest + JSON must not allocate");

    let json = core::str::from_utf8(&buf[..len]).expect("valid UTF-8 JSON");
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"verdict\":\"steady\""));
    assert!(json.contains("\"samples_ok\":4"));
    assert!(json.contains("\"fifo_overflow_count\":0"));
    assert!(json.contains("\"read_error_count\":0"));
    assert!(json.contains("\"sample_rate_hz\":250"));
    assert!(json.contains("\"motion_blur_risk_permille\":"));
    assert!(json.contains("\"gyro_peak_mdps\":{\"samples\":4"));
    assert!(json.contains("\"accel_jitter_mg\":{\"samples\":4"));
    assert!(json.contains("\"lifetime_max\":2600"));
    assert!(json.contains("\"lifetime_max\":30"));

    // Strict zero-`min` metric contract.
    assert!(!json.contains("\"min\":"));
    assert!(!json.contains("\"min_"));
    assert!(!json.contains("_min\":"));
}
