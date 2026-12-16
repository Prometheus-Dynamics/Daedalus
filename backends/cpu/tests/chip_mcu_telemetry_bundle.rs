//! Integration tests for `#![no_std]` zero-alloc [`McuTelemetryBundleWriter`],
//! [`McuDiagnosticsBundle`], and [`write_diagnostics_bundle_json`]: all-10-present / sparse /
//! empty / tiny-buffer overflow cases, strict RFC-8259 JSON validation (zero trailing commas,
//! strictly zero `min` keys), 64-bit signed/unsigned formatting without `div64`, and
//! `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{
    AwbConfig, CalibObservation, CalibSessionConfig, CameraFaultConfig, ConfigSlot,
    FleetClockConfig, FrameBudgetGovernorConfig, FrameStageCosts, MCU_DIAGNOSTICS_SCHEMA_VERSION,
    McuAwbGainController, McuCameraFaultDetector, McuDiagnosticsBundle, McuFleetClockDiscipline,
    McuFrameBudgetGovernor, McuNvramRingLog, McuOtaRolloutGuard, McuSensorCalibSession,
    McuStreamRateController, McuTelemetryBundleWriter, McuThermalPowerBudget,
    McuWatchdogSupervisor, NvramEventKind, OtaRolloutConfig, StageBudgetHints, StreamRateConfig,
    ThermalPowerBudgetConfig, ThermalPowerSample, WatchdogTaskConfig,
    write_diagnostics_bundle_json,
};

/// Minimal strict RFC-8259 JSON validator verifying exact syntax (no trailing commas, valid
/// numbers/strings/booleans/objects/arrays) and rejecting any `"min"` key.
struct JsonValidator<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonValidator<'a> {
    fn validate(s: &'a str) {
        let mut v = Self {
            bytes: s.as_bytes(),
            pos: 0,
        };
        v.parse_object();
        assert_eq!(v.pos, v.bytes.len(), "trailing bytes after JSON object");
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect(&mut self, b: u8) {
        assert_eq!(
            self.peek(),
            Some(b),
            "expected '{}' at {}",
            b as char,
            self.pos
        );
        self.pos += 1;
    }

    fn parse_string(&mut self) -> &'a str {
        self.expect(b'"');
        let start = self.pos;
        while let Some(b) = self.peek() {
            assert!(
                b >= 0x20 && b != b'\\',
                "invalid/unescaped byte at {}",
                self.pos
            );
            if b == b'"' {
                let s = core::str::from_utf8(&self.bytes[start..self.pos]).unwrap();
                self.pos += 1;
                return s;
            }
            self.pos += 1;
        }
        panic!("unterminated JSON string");
    }

    fn parse_number(&mut self) {
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let start = self.pos;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                self.pos += 1;
            } else {
                break;
            }
        }
        assert!(self.pos > start, "expected digits at {}", start);
    }

    fn parse_value(&mut self) {
        match self.peek() {
            Some(b'{') => self.parse_object(),
            Some(b'[') => self.parse_array(),
            Some(b'"') => {
                let _ = self.parse_string();
            }
            Some(b't') => {
                assert_eq!(&self.bytes[self.pos..self.pos + 4], b"true");
                self.pos += 4;
            }
            Some(b'f') => {
                assert_eq!(&self.bytes[self.pos..self.pos + 5], b"false");
                self.pos += 5;
            }
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            other => panic!("unexpected token {:?} at {}", other, self.pos),
        }
    }

    fn parse_array(&mut self) {
        self.expect(b'[');
        if self.peek() == Some(b']') {
            self.pos += 1;
            return;
        }
        loop {
            self.parse_value();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return;
                }
                other => panic!("unexpected {:?} in array at {}", other, self.pos),
            }
        }
    }

    fn parse_object(&mut self) {
        self.expect(b'{');
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return;
        }
        loop {
            let key = self.parse_string();
            assert!(
                key != "min" && !key.starts_with("min_") && !key.ends_with("_min"),
                "forbidden min key in diagnostics bundle JSON: {key}"
            );
            self.expect(b':');
            self.parse_value();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return;
                }
                other => panic!("unexpected {:?} in object at {}", other, self.pos),
            }
        }
    }
}

#[test]
fn diagnostics_bundle_all_sparse_empty_overflow_valid_json_and_zero_alloc() {
    // 1. Populate all 10 live chip subsystems.
    let mut fb = McuFrameBudgetGovernor::<8>::new(FrameBudgetGovernorConfig::for_30hz());
    fb.record_frame_costs(FrameStageCosts {
        detect_us: 10_000,
        overlay_us: 1_500,
        encode_us: 4_000,
        io_us: 800,
        total_us: 16_300,
    });
    let _ = fb.plan_next_frame(1_000_000, 2, StageBudgetHints::new());
    let fb_snap = fb.snapshot();

    let mut cam = McuCameraFaultDetector::<8>::new(CameraFaultConfig::new());
    let _ = cam.record_frame(true, 0, 14_000);
    let cam_snap = cam.snapshot();

    let mut therm = McuThermalPowerBudget::<8>::new(ThermalPowerBudgetConfig::new());
    let _ = therm.record_sample(ThermalPowerSample::new(625, Some(3_700), Some(250), 100));
    let therm_snap = therm.snapshot();

    let mut wdt = McuWatchdogSupervisor::<4, 8>::new();
    let _ = wdt.register_task(WatchdogTaskConfig::new(1, "capture", 100, true), 1_000);
    let _ = wdt.heartbeat(1, 1_020);
    let _ = wdt.evaluate(1_040);
    let wdt_snap = wdt.snapshot(1_040);

    let mut ota = McuOtaRolloutGuard::new(OtaRolloutConfig::new(), ConfigSlot::A);
    let _ = ota.begin_trial(ConfigSlot::B, 1, 0xCAFE_BABE);
    let _ = ota.record_health_tick(true, true, true, false, 1_000);
    let ota_snap = ota.snapshot();

    let mut clk = McuFleetClockDiscipline::<8>::new(FleetClockConfig::new());
    let _ = clk.record_sync_sample(1_000_000, -12_344_678_901i64, 420);
    let clk_snap = clk.snapshot();

    let mut rate = McuStreamRateController::<8>::new(StreamRateConfig::new());
    let _ = rate.record_sample(250, 14_500, 8_000, 0, 12_000);
    let rate_snap = rate.snapshot();

    let mut nvram = McuNvramRingLog::<8>::new();
    let _ = nvram.push(NvramEventKind::Boot, 1, 0, 50, 0, 0);
    let nvram_snap = nvram.snapshot();

    let mut awb = McuAwbGainController::new(AwbConfig::new());
    let awb_cmd = awb.step_rgb_means(110, 128, 140, 128);

    let mut calib = McuSensorCalibSession::new(CalibSessionConfig {
        required_dwell_frames: 1,
        ..CalibSessionConfig::new()
    });
    let _ = calib.record_observation(CalibObservation {
        tag_count: 16,
        center_x_permille: 990,
        center_y_permille: 990, // cell 47 -> exercises 48-bit u64 grid_mask formatting!
        board_span_permille: 600,
        pitch_cdeg: 1_500,
        yaw_cdeg: -1_500,
        jitter_mpx: 100,
        sharpness_x100: 1_800,
        exposure_ok: true,
        now_ms: 2_000,
    });
    let calib_snap = calib.snapshot();

    let full_bundle = McuDiagnosticsBundle {
        frame_budget: Some(&fb_snap),
        camera_fault: Some(&cam_snap),
        thermal_power: Some(&therm_snap),
        watchdog: Some(&wdt_snap),
        ota_rollout: Some(&ota_snap),
        fleet_clock: Some(&clk_snap),
        stream_rate: Some(&rate_snap),
        nvram_ring: Some(&nvram_snap),
        awb: Some(&awb_cmd),
        calib_session: Some(&calib_snap),
    };
    let sparse_bundle = McuDiagnosticsBundle {
        thermal_power: Some(&therm_snap),
        watchdog: Some(&wdt_snap),
        calib_session: Some(&calib_snap),
        ..McuDiagnosticsBundle::empty()
    };
    let empty_bundle = McuDiagnosticsBundle::empty();

    let mut full_buf = [0u8; 4096];
    let mut sparse_buf = [0u8; 2048];
    let mut empty_buf = [0u8; 128];
    let mut tiny_buf = [0u8; 24];

    let ((full_len, sparse_len, empty_len), allocs) = counted(|| {
        let mut writer = McuTelemetryBundleWriter::default();
        assert_eq!(writer.schema_version(), MCU_DIAGNOSTICS_SCHEMA_VERSION);
        assert_eq!(full_bundle.sections_present(), 10);
        assert_eq!(sparse_bundle.sections_present(), 3);
        assert_eq!(empty_bundle.sections_present(), 0);

        let f_n = writer
            .write_bundle(&mut full_buf, 123_456, &full_bundle)
            .unwrap();
        let s_n = writer
            .write_bundle(&mut sparse_buf, 123_456, &sparse_bundle)
            .unwrap();
        let e_n = write_diagnostics_bundle_json(&mut empty_buf, 1, 99, &empty_bundle).unwrap();

        // Tiny buffer returns None cleanly without panicking and increments overflow_count.
        assert_eq!(
            writer.write_bundle(&mut tiny_buf, 123_456, &full_bundle),
            None
        );
        assert_eq!(
            write_diagnostics_bundle_json(&mut tiny_buf, 1, 123_456, &empty_bundle),
            None
        );

        assert_eq!(writer.bundles_emitted(), 2);
        assert_eq!(writer.overflow_count(), 1);
        assert_eq!(writer.last_bytes_written(), s_n);
        writer.reset_stats();
        assert_eq!(writer.bundles_emitted(), 0);
        assert_eq!(writer.overflow_count(), 0);
        (f_n, s_n, e_n)
    });

    assert_eq!(
        allocs, 0,
        "McuTelemetryBundleWriter must allocate zero heap"
    );

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    let sparse_json = core::str::from_utf8(&sparse_buf[..sparse_len]).unwrap();
    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();

    // Strict RFC-8259 validation + zero-min-key enforcement on all 3 payloads!
    JsonValidator::validate(full_json);
    JsonValidator::validate(sparse_json);
    JsonValidator::validate(empty_json);

    assert_eq!(
        empty_json,
        "{\"schema\":1,\"uptime_ms\":99,\"sections_present\":0}"
    );
    assert!(sparse_json.contains("\"sections_present\":3"));
    assert!(sparse_json.contains("\"thermal_power\":{"));
    assert!(sparse_json.contains("\"watchdog\":{"));
    assert!(sparse_json.contains("\"calib_session\":{"));
    assert!(!sparse_json.contains("\"frame_budget\""));
    assert!(!sparse_json.contains("\"ota_rollout\""));

    assert!(full_json.contains("\"schema\":1,\"uptime_ms\":123456,\"sections_present\":10"));
    assert!(full_json.contains("\"offset_us\":-12345678901"));
    // Cell 47 = 1u64 << 47 = 140737488355328.
    assert!(full_json.contains("\"grid_mask\":140737488355328"));
    assert!(full_json.contains("\"awb\":{\"gains_q8\":["));
    assert!(
        !full_json.contains("\"min\"") && !full_json.contains("min_"),
        "Bundle JSON must strictly omit any min keys: {full_json}"
    );
}
