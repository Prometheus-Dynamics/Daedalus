//! Deterministic RFC 8259 JSON snapshot tests for `FleetTelemetry::to_json` (zero external
//! JSON crates).

use std::collections::BTreeMap;

use daedalus_cpu::chip::{
    ChipTelemetry, DeviceContext, DeviceStats, FaultEvent, ParamSpec, ParamTable, Scalar,
    ScalarKind, StageMetrics,
};
use daedalus_cpu::param_host::{ChipWireFrame, FleetTelemetry};

#[derive(Debug, PartialEq)]
enum JsonVal {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JsonVal>),
    Obj(BTreeMap<String, JsonVal>),
}

impl JsonVal {
    fn as_obj(&self) -> &BTreeMap<String, JsonVal> {
        let Self::Obj(m) = self else {
            panic!("expected JSON object, got {self:?}");
        };
        m
    }
    fn as_arr(&self) -> &[JsonVal] {
        let Self::Arr(a) = self else {
            panic!("expected JSON array, got {self:?}");
        };
        a
    }
    fn as_str(&self) -> &str {
        let Self::Str(s) = self else {
            panic!("expected JSON string, got {self:?}");
        };
        s
    }
    fn as_num(&self) -> &str {
        let Self::Num(n) = self else {
            panic!("expected JSON number, got {self:?}");
        };
        n
    }
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, byte: u8) -> Result<(), String> {
        self.skip_ws();
        match self.bump() {
            Some(b) if b == byte => Ok(()),
            other => Err(format!(
                "expected {:?} at {}, got {other:?}",
                byte as char, self.pos
            )),
        }
    }

    fn parse_str(&mut self) -> Result<String, String> {
        self.expect(b'"')?;
        let mut out = String::new();
        while let Some(b) = self.bump() {
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self.bump().ok_or("truncated escape")?;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hex = self
                                .bytes
                                .get(self.pos..self.pos + 4)
                                .ok_or("truncated \\uXXXX")?;
                            self.pos += 4;
                            let code = u32::from_str_radix(
                                core::str::from_utf8(hex).map_err(|_| "bad utf8")?,
                                16,
                            )
                            .map_err(|_| "bad hex")?;
                            out.push(char::from_u32(code).ok_or("bad scalar")?);
                        }
                        _ => return Err(format!("invalid escape \\{}", esc as char)),
                    }
                }
                c if c < 0x20 => return Err(format!("unescaped control byte 0x{c:02x}")),
                c => out.push(c as char),
            }
        }
        Err("unterminated string".to_string())
    }

    fn parse_val(&mut self) -> Result<JsonVal, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => {
                self.pos += 1;
                let mut map = BTreeMap::new();
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(JsonVal::Obj(map));
                }
                loop {
                    let key = self.parse_str()?;
                    self.expect(b':')?;
                    let val = self.parse_val()?;
                    assert!(
                        map.insert(key.clone(), val).is_none(),
                        "duplicate JSON key {key}"
                    );
                    self.skip_ws();
                    match self.bump() {
                        Some(b',') => continue,
                        Some(b'}') => return Ok(JsonVal::Obj(map)),
                        other => return Err(format!("expected ',' or '}}', got {other:?}")),
                    }
                }
            }
            Some(b'[') => {
                self.pos += 1;
                let mut arr = Vec::new();
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(JsonVal::Arr(arr));
                }
                loop {
                    arr.push(self.parse_val()?);
                    self.skip_ws();
                    match self.bump() {
                        Some(b',') => continue,
                        Some(b']') => return Ok(JsonVal::Arr(arr)),
                        other => return Err(format!("expected ',' or ']', got {other:?}")),
                    }
                }
            }
            Some(b'"') => Ok(JsonVal::Str(self.parse_str()?)),
            Some(b't') => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
                    self.pos += 4;
                    Ok(JsonVal::Bool(true))
                } else {
                    Err("bad literal".to_string())
                }
            }
            Some(b'f') => {
                if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
                    self.pos += 5;
                    Ok(JsonVal::Bool(false))
                } else {
                    Err("bad literal".to_string())
                }
            }
            Some(b'n') => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
                    self.pos += 4;
                    Ok(JsonVal::Null)
                } else {
                    Err("bad literal".to_string())
                }
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.pos;
                while matches!(
                    self.peek(),
                    Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                ) {
                    self.pos += 1;
                }
                let s = core::str::from_utf8(&self.bytes[start..self.pos])
                    .map_err(|_| "bad utf8")?
                    .to_string();
                Ok(JsonVal::Num(s))
            }
            other => Err(format!("unexpected byte {other:?} at {}", self.pos)),
        }
    }
}

fn parse_json(src: &str) -> JsonVal {
    let mut p = Parser::new(src);
    let val = p.parse_val().unwrap_or_else(|e| panic!("{e} in:\n{src}"));
    p.skip_ws();
    assert_eq!(p.pos, src.len(), "trailing bytes in JSON:\n{src}");
    val
}

#[test]
fn fleet_to_json_is_valid_rfc8259_round_trips_all_fields_and_is_order_independent() {
    const SPECS: [ParamSpec; 4] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
        ParamSpec::full(ScalarKind::F32),
        ParamSpec::full(ScalarKind::I16),
    ];

    // Empty fleet snapshot.
    let empty = FleetTelemetry::new().to_json(0, 1_000);
    assert_eq!(
        empty,
        "{\"now_ms\":0,\"stale_after_ms\":1000,\"devices\":[]}"
    );
    let parsed_empty = parse_json(&empty);
    assert!(parsed_empty.as_obj()["devices"].as_arr().is_empty());

    // Build two devices: one with full telemetry + escaped device_id, one with TEMP_NA + stage_metrics + NaN scalar.
    let mut tel = ChipTelemetry::<2, 4>::with_cadence(33_333, 1, 0);
    let mut params = ParamTable::new(
        &SPECS,
        [
            Scalar::U8(42),
            Scalar::Bool(true),
            Scalar::F32(0.5),
            Scalar::I16(-12),
        ],
    );
    let ctx = DeviceContext {
        heap_used_bytes: 65_536,
        heap_free_bytes: 131_072,
        uptime_s: 90,
        temp_c_x10: 415,
        cpu_mhz: 240,
        active_cores: 2,
    };
    tel.record_stage(0, 8_000);
    tel.record_stage(1, 13_400);
    tel.record_frame(21_400, 33_333);
    tel.record_fault(12_345, 2, FaultEvent::SEVERITY_ERROR, 0x0042, 0xBEEF);

    let mut frames_a = Vec::new();
    let mut tx = [0u8; 160];
    while let Some(len) = tel.poll_next_wire_frame(&ctx, Some(&mut params), &mut tx) {
        frames_a.push(tx[..len].to_vec());
    }

    let mut stage_m = StageMetrics::<2>::new();
    stage_m.record(0, 500);
    stage_m.record(1, 1_500);
    let mut stage_buf = [0u8; StageMetrics::<2>::WIRE_LEN];
    let stage_len = stage_m.encode(&mut stage_buf).unwrap();

    let stats_na = DeviceStats {
        fps_x10: 600,
        temp_c_x10: DeviceStats::TEMP_NA,
        active_cores: 1,
        ..DeviceStats::EMPTY
    };
    let mut stats_buf = [0u8; DeviceStats::WIRE_LEN];
    let stats_len = stats_na.encode(&mut stats_buf).unwrap();

    let weird_id = "cam-\"01\"\\lab\n\t\x07";
    let mut fleet_ab = FleetTelemetry::new();
    for raw in &frames_a {
        fleet_ab.ingest_bytes(weird_id, 5_500, raw).unwrap();
    }
    fleet_ab
        .ingest_bytes("z-sensor", 1_000, &stage_buf[..stage_len])
        .unwrap();
    fleet_ab
        .ingest_bytes("z-sensor", 1_000, &stats_buf[..stats_len])
        .unwrap();
    fleet_ab.ingest(
        "z-sensor",
        1_000,
        ChipWireFrame::ParamPatch(vec![daedalus_cpu::chip::ParamUpdate {
            id: 0,
            value: Scalar::F32(f32::NAN),
        }]),
    );

    // Opposite ingestion order must yield byte-for-byte identical JSON!
    let mut fleet_ba = FleetTelemetry::new();
    fleet_ba
        .ingest_bytes("z-sensor", 1_000, &stage_buf[..stage_len])
        .unwrap();
    fleet_ba
        .ingest_bytes("z-sensor", 1_000, &stats_buf[..stats_len])
        .unwrap();
    fleet_ba.ingest(
        "z-sensor",
        1_000,
        ChipWireFrame::ParamPatch(vec![daedalus_cpu::chip::ParamUpdate {
            id: 0,
            value: Scalar::F32(f32::NAN),
        }]),
    );
    for raw in &frames_a {
        fleet_ba.ingest_bytes(weird_id, 5_500, raw).unwrap();
    }

    let json = fleet_ab.to_json(6_000, 2_000);
    assert_eq!(json, fleet_ab.to_json(6_000, 2_000));
    assert_eq!(json, fleet_ba.to_json(6_000, 2_000));

    let root = parse_json(&json);
    let root_obj = root.as_obj();
    assert_eq!(root_obj["now_ms"].as_num(), "6000");
    assert_eq!(root_obj["stale_after_ms"].as_num(), "2000");

    let devices = root_obj["devices"].as_arr();
    assert_eq!(devices.len(), 2);

    // Device 0: weird_id (sorted before "z-sensor"), OK, CPU 642 permille, 1 fault, 4 params.
    let d0 = devices[0].as_obj();
    assert_eq!(d0["device_id"].as_str(), weird_id);
    assert_eq!(d0["status"].as_str(), "OK");
    assert_eq!(d0["stale"], JsonVal::Bool(false));
    assert_eq!(d0["age_ms"].as_num(), "500");
    assert_eq!(d0["cpu_load_permille"].as_num(), "642");
    let d0_stats = d0["device_stats"].as_obj();
    assert_eq!(d0_stats["fps_x10"].as_num(), "300");
    assert_eq!(d0_stats["avg_us"].as_num(), "21400");
    assert_eq!(d0_stats["p50_us"].as_num(), "32768");
    assert_eq!(d0_stats["p90_us"].as_num(), "32768");
    assert_eq!(d0_stats["p99_us"].as_num(), "32768");
    assert_eq!(d0_stats["max_us"].as_num(), "21400");
    assert_eq!(d0_stats["temp_c_x10"].as_num(), "415");
    assert_eq!(d0["budget"].as_obj()["target_us"].as_num(), "33333");
    assert_eq!(d0["budget"].as_obj()["stages"].as_arr().len(), 2);
    assert_eq!(d0["stage_metrics"], JsonVal::Null);
    assert_eq!(d0["fault_total"].as_num(), "1");
    assert_eq!(d0["faults"].as_arr()[0].as_obj()["code"].as_num(), "66");
    assert_eq!(d0["params"].as_obj()["0"].as_num(), "42");
    assert_eq!(d0["params"].as_obj()["1"], JsonVal::Bool(true));
    assert_eq!(d0["params"].as_obj()["2"].as_num(), "0.5");
    assert_eq!(d0["params"].as_obj()["3"].as_num(), "-12");

    // Device 1: z-sensor, STALE, TEMP_NA -> null, non-finite NaN -> null, stage_metrics present.
    let d1 = devices[1].as_obj();
    assert_eq!(d1["device_id"].as_str(), "z-sensor");
    assert_eq!(d1["status"].as_str(), "STALE");
    assert_eq!(d1["stale"], JsonVal::Bool(true));
    assert_eq!(d1["cpu_load_permille"], JsonVal::Null);
    assert_eq!(d1["device_stats"].as_obj()["temp_c_x10"], JsonVal::Null);
    assert_eq!(d1["budget"], JsonVal::Null);
    assert_eq!(d1["stage_metrics"].as_obj()["stages"].as_arr().len(), 2);
    assert_eq!(d1["params"].as_obj()["0"], JsonVal::Null);
}

#[test]
fn fleet_log_ndjson_records_replays_time_travels_and_reproduces_identical_fleet_state() {
    use daedalus_cpu::chip::{StreamInfo, SystemMetrics};
    use daedalus_cpu::param_host::{
        FleetLogError, FleetLogWriter, parse_log_line, read_fleet_log, replay_fleet_log,
        replay_fleet_log_until,
    };

    const SPECS: [ParamSpec; 2] = [
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
    ];

    let mut tel_a = ChipTelemetry::<2, 4>::with_cadence(16_667, 1, 0)
        .with_system_metrics()
        .with_stream_info();
    let mut params_a = ParamTable::new(&SPECS, [Scalar::U8(10), Scalar::Bool(false)]);
    let ctx_a = DeviceContext {
        heap_used_bytes: 32_768,
        heap_free_bytes: 196_608,
        uptime_s: 30,
        temp_c_x10: 390,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let sys_a = SystemMetrics {
        core_count: 2,
        core_permille: [450, 250, 0, 0],
        sram_used_kb: 64,
        sram_total_kb: 512,
        psram_used_kb: 512,
        psram_total_kb: 8_192,
        chip_temp_c_x10: 390,
        sensor_temp_c_x10: 375,
    };
    let stream_a = StreamInfo {
        width: 640,
        height: 480,
        fourcc: *b"RAW8",
        detected_count: 3,
        flags: StreamInfo::FLAG_LIVE_CAMERA,
        tier_met_fps: 60,
    };

    // Record live session via FleetLogWriter::record_and_ingest across two devices (one with
    // escaped characters in device_id) at t = 1_000 ms and t = 3_000 ms.
    let mut live_fleet = FleetTelemetry::new();
    let mut recorder = FleetLogWriter::new(Vec::<u8>::new());
    let mut tx = [0u8; 160];

    tel_a.record_stage(0, 2_000);
    tel_a.record_stage(1, 3_000);
    tel_a.record_frame(5_000, 16_667);
    tel_a.record_fault(100, 1, FaultEvent::SEVERITY_WARN, 7, 1);
    while let Some(len) = tel_a.poll_next_wire_frame_full(
        &ctx_a,
        Some(&sys_a),
        Some(&stream_a),
        Some(&mut params_a),
        &mut tx,
    ) {
        recorder
            .record_and_ingest(&mut live_fleet, 1_000, "board-\"a\"", &tx[..len])
            .unwrap();
    }

    // Second timestamp (t = 3_000 ms): board-a tunes a param (0x04 delta patch) and board-b reports stream info.
    params_a.set(0, 99u8).unwrap();
    params_a.set(1, true).unwrap();
    while let Some(len) = tel_a.poll_next_wire_frame_full(
        &ctx_a,
        Some(&sys_a),
        Some(&stream_a),
        Some(&mut params_a),
        &mut tx,
    ) {
        recorder
            .record_and_ingest(&mut live_fleet, 3_000, "board-\"a\"", &tx[..len])
            .unwrap();
    }
    let stream_b = StreamInfo {
        width: 1280,
        height: 720,
        fourcc: *b"R8  ",
        detected_count: 1,
        flags: StreamInfo::FLAG_LIVE_CAMERA | StreamInfo::FLAG_FULL_SEARCH,
        tier_met_fps: 30,
    };
    let len_b = stream_b.encode(&mut tx).unwrap();
    recorder
        .record_and_ingest(&mut live_fleet, 3_000, "board-b\\lab", &tx[..len_b])
        .unwrap();
    recorder.flush().unwrap();
    let recorded_count = recorder.recorded_count();
    let ndjson_bytes = recorder.into_inner();
    let ndjson_str = core::str::from_utf8(&ndjson_bytes).unwrap();

    // Every non-empty NDJSON line must itself be valid RFC 8259 JSON!
    for line in ndjson_str.lines() {
        let parsed = parse_json(line);
        assert!(parsed.as_obj().contains_key("payload_hex"));
    }
    let entries = read_fleet_log(ndjson_bytes.as_slice()).unwrap();
    assert_eq!(entries.len() as u64, recorded_count);
    assert_eq!(entries[0].device_id, "board-\"a\"");

    // Full offline replay reproduces byte-for-byte identical FleetTelemetry state, table, and JSON!
    let mut replayed_fleet = FleetTelemetry::new();
    let replayed = replay_fleet_log(ndjson_bytes.as_slice(), &mut replayed_fleet).unwrap();
    assert_eq!(replayed as u64, recorded_count);
    assert_eq!(replayed_fleet, live_fleet);
    assert_eq!(
        replayed_fleet.format_table(3_500, 2_000),
        live_fleet.format_table(3_500, 2_000)
    );
    assert_eq!(
        replayed_fleet.to_json(3_500, 2_000),
        live_fleet.to_json(3_500, 2_000)
    );

    // Time-travel replay up to t = 1_500 ms excludes the t = 3_000 ms delta patch and board-b!
    let mut early_fleet = FleetTelemetry::new();
    let early_n = replay_fleet_log_until(ndjson_bytes.as_slice(), &mut early_fleet, 1_500).unwrap();
    assert!(early_n < replayed);
    assert_eq!(early_fleet.len(), 1);
    assert_eq!(
        early_fleet.device("board-\"a\"").unwrap().params.get(&0),
        Some(&Scalar::U8(10))
    );

    // Malformed lines report exact 1-based line numbers cleanly.
    assert!(parse_log_line("{\"now_ms\":1,\"device_id\":\"a\",\"payload_hex\":\"abc\"}").is_err());
    let bad_ndjson = b"\n{\"now_ms\":1,\"device_id\":\"a\",\"payload_hex\":\"ff00\"}\n";
    let mut scratch = FleetTelemetry::new();
    let err = replay_fleet_log(bad_ndjson.as_slice(), &mut scratch).unwrap_err();
    assert!(matches!(err, FleetLogError::Wire { line: 2, .. }));
}

#[test]
fn fleet_bench_table_aggregates_stretch_ladder_from_fleet_and_ndjson_log_in_ascii_md_json() {
    use daedalus_cpu::chip::{PerfTier, StreamInfo, SystemMetrics};
    use daedalus_cpu::param_host::{FleetBenchTable, FleetLogWriter, STRETCH_LADDER};

    assert_eq!(STRETCH_LADDER.len(), 7);

    // Record a multi-board Stretch-Ladder sweep into NDJSON:
    // - board-fast sweeps 640x480 RAW8 (meets 240 FPS) AND 1280x720 RAW8 (meets 60 FPS),
    //   with a thermal peak of 46.5 C / 41.0 C sensor on 720p.
    // - board-hd runs 1920x1080 RAW8 (meets 30 FPS) with PSRAM headroom.
    let mut writer = FleetLogWriter::new(Vec::<u8>::new());
    let mut tx = [0u8; 64];

    let mut emit_sample =
        |ts_ms: u64, board: &str, stream: StreamInfo, stats: DeviceStats, sys: SystemMetrics| {
            let n1 = stream.encode(&mut tx).unwrap();
            writer.record(ts_ms, board, &tx[..n1]).unwrap();
            let n2 = stats.encode(&mut tx).unwrap();
            writer.record(ts_ms, board, &tx[..n2]).unwrap();
            let n3 = sys.encode(&mut tx).unwrap();
            writer.record(ts_ms, board, &tx[..n3]).unwrap();
        };

    // board-fast @ 480p (avg 3.9 ms -> meets 640x480@240!)
    emit_sample(
        1_000,
        "board-fast",
        StreamInfo {
            width: 640,
            height: 480,
            fourcc: *b"RAW8",
            detected_count: 4,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 240,
        },
        DeviceStats {
            fps_x10: 2564,
            avg_us: 3_900,
            p50_us: 4_096,
            p90_us: 4_096,
            p99_us: 8_192,
            max_us: 5_200,
            ..DeviceStats::EMPTY
        },
        SystemMetrics {
            core_count: 2,
            core_permille: [784, 421, 0, 0],
            sram_used_kb: 128,
            sram_total_kb: 512,
            psram_used_kb: 1_024,
            psram_total_kb: 8_192,
            chip_temp_c_x10: 410,
            sensor_temp_c_x10: 380,
        },
    );

    // board-fast @ 720p (two snapshots: peak temp 46.5 C and max_us 19_000 us preserved!)
    let stream_720 = StreamInfo {
        width: 1280,
        height: 720,
        fourcc: *b"RAW8",
        detected_count: 3,
        flags: StreamInfo::FLAG_LIVE_CAMERA,
        tier_met_fps: 60,
    };
    emit_sample(
        2_000,
        "board-fast",
        stream_720,
        DeviceStats {
            fps_x10: 667,
            avg_us: 15_000,
            p50_us: 16_384,
            p90_us: 16_384,
            p99_us: 16_384,
            max_us: 19_000,
            ..DeviceStats::EMPTY
        },
        SystemMetrics {
            core_count: 2,
            core_permille: [850, 600, 0, 0],
            sram_used_kb: 200,
            sram_total_kb: 512,
            psram_used_kb: 2_048,
            psram_total_kb: 8_192,
            chip_temp_c_x10: 465,
            sensor_temp_c_x10: 410,
        },
    );
    emit_sample(
        2_500,
        "board-fast",
        stream_720,
        DeviceStats {
            fps_x10: 667,
            avg_us: 15_000,
            p50_us: 16_384,
            p90_us: 16_384,
            p99_us: 16_384,
            max_us: 16_200,
            ..DeviceStats::EMPTY
        },
        SystemMetrics {
            core_count: 2,
            core_permille: [840, 590, 0, 0],
            sram_used_kb: 200,
            sram_total_kb: 512,
            psram_used_kb: 2_048,
            psram_total_kb: 8_192,
            chip_temp_c_x10: 440,
            sensor_temp_c_x10: 400,
        },
    );

    // board-hd @ 1080p (avg 31.0 ms -> meets 1920x1080@30!)
    emit_sample(
        3_000,
        "board-hd",
        StreamInfo {
            width: 1920,
            height: 1080,
            fourcc: *b"RAW8",
            detected_count: 2,
            flags: StreamInfo::FLAG_LIVE_CAMERA,
            tier_met_fps: 30,
        },
        DeviceStats {
            fps_x10: 323,
            avg_us: 31_000,
            p50_us: 32_768,
            p90_us: 32_768,
            p99_us: 32_768,
            max_us: 34_500,
            ..DeviceStats::EMPTY
        },
        SystemMetrics {
            core_count: 2,
            core_permille: [910, 720, 0, 0],
            sram_used_kb: 256,
            sram_total_kb: 768,
            psram_used_kb: 4_096,
            psram_total_kb: 32_768,
            chip_temp_c_x10: 510,
            sensor_temp_c_x10: SystemMetrics::TEMP_NA,
        },
    );

    let ndjson = writer.into_inner();
    let table = FleetBenchTable::from_log_reader(ndjson.as_slice()).unwrap();
    assert_eq!(table.len(), 3);

    let r480 = table.get("board-fast", 640, 480, "RAW8").unwrap();
    assert_eq!(r480.tier_met, Some(PerfTier::new(640, 480, 240)));
    assert_eq!(r480.sram_headroom_kb, 384);
    assert_eq!(r480.psram_headroom_kb, 7_168);

    let r720 = table.get("board-fast", 1280, 720, "RAW8").unwrap();
    assert_eq!(r720.tier_met, Some(PerfTier::new(1280, 720, 60)));
    assert_eq!(r720.max_us, 19_000);
    assert_eq!(r720.peak_chip_temp_c_x10, Some(465));
    assert_eq!(r720.peak_sensor_temp_c_x10, Some(410));

    let r1080 = table.get("board-hd", 1920, 1080, "RAW8").unwrap();
    assert_eq!(r1080.tier_met, Some(PerfTier::new(1920, 1080, 30)));
    assert_eq!(r1080.sram_headroom_kb, 512);
    assert_eq!(r1080.psram_headroom_kb, 28_672);

    // ASCII, Markdown, and RFC 8259 JSON outputs are deterministic and omit `min`.
    let ascii = table.to_ascii();
    assert_eq!(ascii, table.to_ascii());
    assert!(
        ascii.contains("AVGms")
            && ascii.contains("P50ms")
            && ascii.contains("P90ms")
            && ascii.contains("P99ms")
            && ascii.contains("MAXms")
    );
    assert!(!ascii.contains("MIN"));
    assert!(
        ascii.contains("640x480@240")
            && ascii.contains("1280x720@60")
            && ascii.contains("1920x1080@30")
    );
    assert!(
        ascii.contains("78.4/42.1") && ascii.contains("46.5/41.0") && ascii.contains("28672/32768")
    );

    let md = table.to_markdown();
    assert_eq!(md.lines().count(), 5); // header + separator + 3 rows
    assert!(md.starts_with("| Board | Stream | FPS | AVGms | P50ms | P90ms | P99ms | MAXms |"));
    assert!(!md.contains("Min"));

    let json = table.to_json();
    assert_eq!(json, table.to_json());
    assert!(!json.contains("min_us"));
    let parsed = parse_json(&json);
    let rows = parsed.as_obj()["rows"].as_arr();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0].as_obj()["tier_met"].as_obj()["target_fps"].as_num(),
        "240"
    );
    assert_eq!(rows[1].as_obj()["peak_chip_temp_c_x10"].as_num(), "465");
    assert_eq!(rows[2].as_obj()["psram_headroom_kb"].as_num(), "28672");

    // Live FleetTelemetry::bench_table() works directly too.
    let mut live = FleetTelemetry::new();
    daedalus_cpu::param_host::replay_fleet_log(ndjson.as_slice(), &mut live).unwrap();
    let live_bench = live.bench_table();
    assert_eq!(live_bench.len(), 2); // latest active resolution per board (720p for board-fast, 1080p for board-hd)
    assert!(live_bench.get("board-fast", 1280, 720, "RAW8").is_some());
    assert!(live_bench.get("board-hd", 1920, 1080, "RAW8").is_some());
}
