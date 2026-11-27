//! End-to-end loopback integration test for zero-dependency `FleetWebServer` over `127.0.0.1:0`
//! (`GET /`, `GET /api/status`, `GET /metrics`, live pushed `GET /events` SSE, error codes, and
//! clean shutdown).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use daedalus_cpu::chip::{DeviceStats, SystemMetrics};
use daedalus_cpu::param_host::{
    ChipWireFrame, FleetLogError, FleetTelemetry, FleetWebServer, ParamCommand,
};

fn http_get(addr: SocketAddr, req: &str) -> String {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(req.as_bytes()).expect("write req");
    s.flush().unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).expect("read resp");
    resp
}

fn read_sse_event<R: BufRead>(reader: &mut R) -> String {
    let mut frame = String::new();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read sse line");
        assert!(n > 0, "unexpected EOF before SSE event boundary");
        frame.push_str(&line);
        if line == "\n" || line == "\r\n" {
            return frame;
        }
    }
}

#[test]
fn fleet_web_server_serves_html_json_openmetrics_live_sse_and_shuts_down_cleanly() {
    let mut fleet = FleetTelemetry::new();
    let stats_a = DeviceStats {
        fps_x10: 600,
        avg_us: 14_100,
        p50_us: 13_900,
        p90_us: 15_000,
        p99_us: 15_600,
        max_us: 16_000,
        heap_used_bytes: 180 * 1024,
        heap_free_bytes: 332 * 1024,
        uptime_s: 42,
        frame_count: 2_520,
        drop_count: 0,
        temp_c_x10: 415,
        cpu_mhz: 360,
        active_cores: 2,
    };
    fleet.ingest("board-a", 1_000, ChipWireFrame::DeviceStats(stats_a));

    let server = FleetWebServer::start_loopback(0, fleet, 5_000, None).expect("start server");
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback());
    assert!(addr.port() > 0);
    assert!(server.url().starts_with("http://127.0.0.1:"));

    // 1. GET / -> compact <16 KiB live SSE web app.
    let index = http_get(addr, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(index.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"));
    let (_, index_body) = index.split_once("\r\n\r\n").expect("split index");
    assert!(index_body.len() < 16_384);
    assert!(index_body.contains("new EventSource(EP)"));
    assert!(index_body.contains("fleet_status"));
    assert!(!index_body.contains("min_us"));

    // 2. GET /api/status -> live JSON strictly omitting min.
    let status = http_get(addr, "GET /api/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(status.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(status.contains("\"id\":\"board-a\""));
    assert!(status.contains(
        "\"latency_us\":{\"avg\":14100,\"p50\":13900,\"p90\":15000,\"p99\":15600,\"max\":16000}"
    ));
    assert!(!status.contains("min_us"));
    assert!(!status.contains("\"min\""));

    // 3. GET /metrics -> OpenMetrics 1.0 exposition.
    let metrics = http_get(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(metrics.starts_with(
        "HTTP/1.1 200 OK\r\nContent-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\n"
    ));
    assert!(metrics.contains("mcu_fps{device=\"board-a\"} 60.0\n"));
    assert!(metrics.ends_with("# EOF\n"));

    // 4. GET /events -> persistent SSE stream receiving initial frame + live pushed update.
    let mut sse_stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect sse");
    sse_stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    sse_stream
        .write_all(b"GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write sse req");
    sse_stream.flush().unwrap();

    let mut reader = BufReader::new(sse_stream);
    let mut hdrs = String::new();
    let mut hline = String::new();
    loop {
        hline.clear();
        reader.read_line(&mut hline).expect("read sse hdr");
        hdrs.push_str(&hline);
        if hline == "\r\n" || hline == "\n" {
            break;
        }
    }
    assert!(hdrs.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"));

    // Initial SSE event (id: 1).
    let ev1 = read_sse_event(&mut reader);
    assert!(ev1.contains("id: 1\n"));
    assert!(ev1.contains("event: fleet_status\n"));
    assert!(ev1.contains("\"id\":\"board-a\""));
    assert!(!ev1.contains("\"id\":\"board-b\""));

    // Push a second board live -> SSE client receives id: 2 immediately.
    let stats_b = DeviceStats {
        fps_x10: 300,
        avg_us: 31_000,
        ..stats_a
    };
    let mut raw_b = [0u8; DeviceStats::WIRE_LEN];
    let n_b = stats_b.encode(&mut raw_b).unwrap();
    let gen2 = server
        .ingest_bytes("board-b", 1_500, &raw_b[..n_b])
        .expect("ingest live frame");
    assert_eq!(gen2, 2);
    assert_eq!(server.event_generation(), 2);

    let ev2 = read_sse_event(&mut reader);
    assert!(ev2.contains("id: 2\n"));
    assert!(ev2.contains("event: fleet_status\n"));
    assert!(ev2.contains("\"id\":\"board-a\""));
    assert!(ev2.contains("\"id\":\"board-b\""));
    assert!(ev2.contains("\"fps\":30.0"));

    // 5. Error paths: 404, 405, 400 (path traversal), and POST /api/param (501 -> 200 -> 400).
    let not_found = http_get(addr, "GET /nope HTTP/1.1\r\n\r\n");
    assert!(not_found.starts_with("HTTP/1.1 404 Not Found\r\n"));
    let method_err = http_get(addr, "POST /api/status HTTP/1.1\r\n\r\n");
    assert!(method_err.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
    let bad_req = http_get(addr, "GET /assets/../secret HTTP/1.1\r\n\r\n");
    assert!(bad_req.starts_with("HTTP/1.1 400 Bad Request\r\n"));
    let bad_param_query = http_get(addr, "POST /api/param?bad=1 HTTP/1.1\r\n\r\n");
    assert!(bad_param_query.starts_with("HTTP/1.1 400 Bad Request\r\n"));

    // Without a param handler -> 501 Not Implemented JSON ACK.
    let unimpl = http_get(addr, "POST /api/param?id=7&val=-42 HTTP/1.1\r\n\r\n");
    assert!(
        unimpl.starts_with("HTTP/1.1 501 Not Implemented\r\nContent-Type: application/json\r\n")
    );
    assert!(unimpl.ends_with("{\"ok\":false,\"id\":7,\"val\":-42,\"error\":501}"));

    // Install thread-safe param handler -> 200 OK JSON ACK on accepted, 400 on rejected.
    let seen = Arc::new(Mutex::new(Vec::<ParamCommand>::new()));
    let seen_cb = Arc::clone(&seen);
    server.set_param_handler(move |cmd| {
        seen_cb.lock().unwrap().push(cmd);
        if cmd.id < 16 { Ok(()) } else { Err(2) }
    });
    let ok_param = http_get(addr, "POST /api/param?id=7&val=-42 HTTP/1.1\r\n\r\n");
    assert!(ok_param.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(ok_param.ends_with("{\"ok\":true,\"id\":7,\"val\":-42}"));
    let rej_param = http_get(addr, "POST /api/param?id=99&val=5 HTTP/1.1\r\n\r\n");
    assert!(
        rej_param.starts_with("HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\n")
    );
    assert!(rej_param.ends_with("{\"ok\":false,\"id\":99,\"val\":5,\"error\":2}"));
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            ParamCommand { id: 7, value: -42 },
            ParamCommand { id: 99, value: 5 }
        ]
    );

    // 6. Live USB-serial JSONL bridge -> immediate Condvar SSE push + history sparkline ring!
    let jsonl_line = r#"{"ts_ms":2000,"seq":1,"port":"/dev/ttyACM0","serial":"MCU-01","line":"BENCH 640x480 RAW8 fps=58.5 min=9.1ms avg=14.2ms p50=13.9ms p90=15.0ms p99=16.1ms max=17.4ms"}"#;
    let n1 = server
        .ingest_jsonl_line("serial-cam", jsonl_line)
        .expect("ingest jsonl envelope");
    assert!(n1 >= 1);
    assert_eq!(server.event_generation(), 3);

    let ev3 = read_sse_event(&mut reader);
    assert!(ev3.contains("id: 3\n"));
    assert!(ev3.contains("\"id\":\"serial-cam\""));
    assert!(ev3.contains("\"fps\":58.5"));
    assert!(ev3.contains("\"history\":{\"fps\":[58.5],\"avg_us\":[14200],\"p99_us\":[16100]}"));
    assert!(!ev3.contains("\"min\""));
    assert!(!ev3.contains("min_us"));

    // Second raw structured serial line appends to the board's sparkline history ring.
    let raw_serial = "BENCH 640x480 RAW8 fps=60.0 min=8.5ms avg=13.5ms p50=13.1ms p90=14.0ms p99=15.2ms max=16.0ms";
    let n2 = server
        .ingest_jsonl_line("serial-cam", raw_serial)
        .expect("ingest raw serial line");
    assert!(n2 >= 1);
    assert_eq!(server.event_generation(), 4);

    let ev4 = read_sse_event(&mut reader);
    assert!(ev4.contains("id: 4\n"));
    assert!(ev4.contains(
        "\"history\":{\"fps\":[58.5,60.0],\"avg_us\":[14200,13500],\"p99_us\":[16100,15200]}"
    ));

    // Blank / non-telemetry lines return Ok(0) without bumping SSE generation; malformed JSON errors.
    assert_eq!(server.ingest_jsonl_line("serial-cam", "   ").unwrap(), 0);
    assert_eq!(
        server
            .ingest_jsonl_line("serial-cam", "[BOOT] ready ok")
            .unwrap(),
        0
    );
    assert_eq!(server.event_generation(), 4);
    assert!(matches!(
        server.ingest_jsonl_line("serial-cam", "{not valid json"),
        Err(FleetLogError::Parse { .. })
    ));

    // GET /api/status also reflects the 2-point history ring and strictly omits min.
    let status2 = http_get(addr, "GET /api/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(status2.contains(
        "\"history\":{\"fps\":[58.5,60.0],\"avg_us\":[14200,13500],\"p99_us\":[16100,15200]}"
    ));
    assert!(!status2.contains("\"min\""));
    assert!(!status2.contains("min_us"));

    // 7. Live export & anomaly HTTP endpoints (/api/anomalies, /api/export/md, /csv, /report.html).
    // Inject a sustained SRAM leak progression on board-a so /api/anomalies detects sram_leak.
    let mut sys_buf = [0u8; SystemMetrics::WIRE_LEN];
    for step in 0..5u32 {
        let sys = SystemMetrics {
            core_count: 2,
            core_permille: [400, 350, 0, 0],
            sram_used_kb: 100 + step * 40, // +40 KiB every 10s = +240 KiB/min -> SRAM leak!
            sram_total_kb: 512,
            psram_used_kb: 1_024,
            psram_total_kb: 8_192,
            chip_temp_c_x10: 420,
            sensor_temp_c_x10: DeviceStats::TEMP_NA,
        };
        let sn = sys.encode(&mut sys_buf).unwrap();
        let _ = server
            .ingest_bytes("board-a", 10_000 + u64::from(step) * 10_000, &sys_buf[..sn])
            .expect("ingest sys");
    }

    let anom = http_get(
        addr,
        "GET /api/anomalies HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(anom.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(anom.contains("\"kind\":\"sram_leak\""));
    assert!(anom.contains("\"device_id\":\"board-a\""));
    assert!(anom.contains("\"clean\":false"));

    let md = http_get(
        addr,
        "GET /api/export/md HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(md.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/markdown; charset=utf-8\r\n"));
    assert!(md.contains("| DEVICE |"));
    assert!(md.contains("| board-a |"));
    assert!(md.contains("| serial-cam |"));
    assert!(!md.contains("MINms"));

    let csv = http_get(
        addr,
        "GET /api/export/csv HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(csv.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/csv; charset=utf-8\r\n"));
    assert!(csv.contains("device_id,status,age_ms,"));
    assert!(csv.contains("board-a,"));
    assert!(csv.contains("serial-cam,"));
    assert!(!csv.contains("min_us"));

    let rep = http_get(
        addr,
        "GET /api/export/report.html HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(rep.starts_with("HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"));
    assert!(rep.contains("<!DOCTYPE html>"));
    assert!(rep.contains("<svg"));
    assert!(rep.contains("board-a"));
    assert!(!rep.contains("min_us"));

    let bad_method = http_get(addr, "POST /api/export/csv HTTP/1.1\r\n\r\n");
    assert!(bad_method.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));

    // 8. Clean shutdown even while SSE client is still connected!
    server.shutdown();
    drop(reader);
}

#[test]
fn fleet_web_server_serial_ingest_handles_space_and_adjacent_fps_with_monotonic_global_max() {
    let server = FleetWebServer::start_loopback(0, FleetTelemetry::new(), 10_000, None)
        .expect("start loopback server");
    let addr = server.local_addr();

    // Window 1: space-separated "45.2 FPS" format with high peak max=31.4ms (and min= ignored).
    let w1 = r#"{"ts_ms":1000,"seq":1,"port":"/dev/ttyACM0","serial":"HW-01","line":"HB 640x480 45.2 FPS min=10.0ms avg=21.5ms p50=21.0ms p90=23.2ms p99=26.4ms max=31.4ms"}"#;
    assert!(server.ingest_jsonl_line("", w1).expect("ingest w1") >= 2);

    // Window 2: adjacent "46.8FPS" format with lower window max=22.0ms and inverted p90 < p50.
    let w2 = "HB 640x480 46.8FPS min=9.0ms avg=20.0ms p50=19.8ms p90=19.2ms p99=21.5ms max=22.0ms";
    assert!(
        server
            .ingest_jsonl_line_at("HW-01", 2_000, w2)
            .expect("ingest w2")
            >= 2
    );

    // Window 3: kv "fps=48.0" with no max token -> global max=31400 preserved & monotonic.
    let w3 = "HB 640x480 fps=48.0 avg=19.0ms p50=18.5ms p90=19.4ms p99=20.8ms";
    assert!(
        server
            .ingest_jsonl_line_at("HW-01", 3_000, w3)
            .expect("ingest w3")
            >= 2
    );

    let status = http_get(addr, "GET /api/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(status.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(status.contains("\"id\":\"HW-01\""));
    assert!(status.contains("\"fps\":48.0"));
    assert!(status.contains(
        "\"latency_us\":{\"avg\":19000,\"p50\":18500,\"p90\":19400,\"p99\":20800,\"max\":31400}"
    ));
    assert!(status.contains("\"history\":{\"fps\":[45.2,46.8,48.0]"));
    assert!(!status.contains("\"min\""));
    assert!(!status.contains("min_us"));

    let om = http_get(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(om.contains("mcu_fps{device=\"HW-01\"} 48.0\n"));
    assert!(om.contains("mcu_latency_us{device=\"HW-01\",stat=\"max\"} 31400\n"));
    assert!(!om.contains("stat=\"min\""));

    server.shutdown();
}
