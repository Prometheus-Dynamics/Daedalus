//! Tests for zero-alloc `#![no_std]` `chip::web_frame` HTTP/1.1 request parser, response/SSE
//! framers, and compact zero-`core::fmt` board-status JSON serializer.

use daedalus_cpu::chip::web_frame::{
    HttpParseError, HttpRoute, HttpStatus, OPENMETRICS_CONTENT_TYPE, ParamCommand, WebFrameError,
    parse_http_request, write_http_head, write_http_response, write_openmetrics_no_std,
    write_param_ack_json_no_std, write_sse_data_frame, write_sse_headers, write_status_json_no_std,
};
use daedalus_cpu::chip::{
    CameraMetrics, DeviceStats, DisplayMetrics, SystemMetrics, VisionMetrics,
};

#[test]
fn parse_http_request_recognizes_routes_and_rejects_traversal_and_bad_methods() {
    assert_eq!(
        parse_http_request(b"GET / HTTP/1.1\r\nHost: board\r\n\r\n"),
        Ok(HttpRoute::Index)
    );
    assert_eq!(
        parse_http_request(b"GET /api/status?fmt=compact HTTP/1.1\r\n\r\n"),
        Ok(HttpRoute::ApiStatus)
    );
    assert_eq!(
        parse_http_request(b"GET /events HTTP/1.1\r\nAccept: text/event-stream\r\n\r\n"),
        Ok(HttpRoute::Events)
    );
    assert_eq!(
        parse_http_request(b"GET /metrics HTTP/1.1\r\n\r\n"),
        Ok(HttpRoute::Metrics)
    );
    assert_eq!(
        parse_http_request(b"POST /api/param?id=7&val=-42 HTTP/1.1\r\n\r\n"),
        Ok(HttpRoute::SetParam(ParamCommand { id: 7, value: -42 }))
    );
    assert_eq!(
        parse_http_request(b"POST /api/param?val=-2147483648&id=65535 HTTP/1.1\r\n\r\n"),
        Ok(HttpRoute::SetParam(ParamCommand {
            id: 65535,
            value: i32::MIN
        }))
    );
    assert_eq!(
        parse_http_request(b"GET /api/param?id=1&val=2 HTTP/1.1\r\n\r\n"),
        Err(HttpParseError::MethodNotAllowed)
    );
    for bad_param in [
        b"POST /api/param HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?id=1 HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?val=1 HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?id=65536&val=1 HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?id=1&val=2147483648 HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?id=1&val=2&extra=3 HTTP/1.1\r\n\r\n".as_slice(),
        b"POST /api/param?id=1&id=2&val=3 HTTP/1.1\r\n\r\n".as_slice(),
    ] {
        assert_eq!(
            parse_http_request(bad_param),
            Err(HttpParseError::BadRequest)
        );
    }
    assert_eq!(
        parse_http_request(b"GET /assets/app.js HTTP/1.1\r\n\r\n"),
        Ok(HttpRoute::Asset("app.js"))
    );
    assert_eq!(
        parse_http_request(b"GET /assets/css/theme-dark.css?v=1 HTTP/1.0\r\n\r\n"),
        Ok(HttpRoute::Asset("css/theme-dark.css"))
    );

    // Incomplete request line.
    assert_eq!(
        parse_http_request(b"GET /api/status HTTP/1.1"),
        Err(HttpParseError::Incomplete)
    );

    // Method not allowed.
    assert_eq!(
        parse_http_request(b"POST /api/status HTTP/1.1\r\n\r\n"),
        Err(HttpParseError::MethodNotAllowed)
    );
    assert_eq!(
        parse_http_request(b"DELETE /events HTTP/1.1\r\n\r\n"),
        Err(HttpParseError::MethodNotAllowed)
    );

    // Unknown route -> 404.
    assert_eq!(
        parse_http_request(b"GET /unknown HTTP/1.1\r\n\r\n"),
        Err(HttpParseError::NotFound)
    );

    // Traversal, percent-encoding, backslash, double slash, empty asset -> 400.
    for bad in [
        b"GET /assets/../secret HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/.. HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/%2e%2e/etc/passwd HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/sub\\file.js HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets//app.js HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/ HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/dir/ HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /assets/. HTTP/1.1\r\n\r\n".as_slice(),
        b"GET /../etc/passwd HTTP/1.1\r\n\r\n".as_slice(),
        b"GET / HTTP/2.0\r\n\r\n".as_slice(),
        b"bad / HTTP/1.1\r\n\r\n".as_slice(),
    ] {
        assert_eq!(
            parse_http_request(bad),
            Err(HttpParseError::BadRequest),
            "expected BadRequest for {:?}",
            core::str::from_utf8(bad)
        );
    }
}

#[test]
fn write_status_json_http_and_sse_frames_are_zero_fmt_valid_and_omit_min() {
    let stats = DeviceStats {
        fps_x10: 600,
        avg_us: 14_100,
        p50_us: 13_900,
        p90_us: 15_000,
        p99_us: 15_600,
        max_us: 16_000,
        heap_used_bytes: 180 * 1024,
        heap_free_bytes: 332 * 1024,
        uptime_s: 90,
        frame_count: 5_400,
        drop_count: 1,
        temp_c_x10: -45,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let sys = SystemMetrics {
        core_permille: [450, 380, 0, 0],
        core_count: 2,
        sram_used_kb: 180,
        sram_total_kb: 512,
        psram_used_kb: 1024,
        psram_total_kb: 8192,
        chip_temp_c_x10: 415,
        sensor_temp_c_x10: DeviceStats::TEMP_NA,
    };
    let cam = CameraMetrics {
        width: 1280,
        height: 720,
        sensor_fps_x10: 600,
        exposure_us: 8_200,
        gain_q8: 384,
        disp_boost_q8: 256,
        mean_luma: 124,
        wb_gains_q8: [270, 256, 290],
        csi_drops: 0,
        display_underruns: 0,
        flags: 0,
    };
    let vis = VisionMetrics {
        width: 1280,
        height: 720,
        full_us: 14_200,
        trk_us: 1_800,
        detected_count: 3,
        relock_hits: 12,
        fallback_count: 1,
        pose_count: 3,
        subpx_err_x100: 14,
        mode_flags: VisionMetrics::MODE_TRK | VisionMetrics::MODE_DIRECT_RELOCK,
    };
    let disp = DisplayMetrics {
        panel_w: 480,
        panel_h: 800,
        refresh_hz_x10: 600,
        backlight_permille: 800,
        draw_us: 2_100,
        commit_us: 400,
        vsync_wait_us: 800,
        underruns: 0,
        vsync_timeouts: 1,
        touch_x: 240,
        touch_y: 400,
        flags: DisplayMetrics::FLAG_TOUCH_ACTIVE
            | DisplayMetrics::FLAG_TRIPLE_BUF
            | DisplayMetrics::FLAG_VSYNC_LOCKED,
    };

    let mut json_buf = [0u8; 1024];
    let jn = write_status_json_no_std(
        &mut json_buf,
        &stats,
        Some(&sys),
        Some(&cam),
        Some(&vis),
        Some(&disp),
    )
    .expect("write status json");
    let json = core::str::from_utf8(&json_buf[..jn]).expect("utf8 json");

    assert!(json.starts_with("{\"schema_version\":1,\"fps\":60.0,"));
    assert!(json.contains(
        "\"latency_us\":{\"avg\":14100,\"p50\":13900,\"p90\":15000,\"p99\":15600,\"max\":16000}"
    ));
    assert!(json.contains("\"temp_c\":-4.5"));
    assert!(json.contains("\"core_permille\":[450,380]"));
    assert!(json.contains("\"chip_temp_c\":41.5"));
    assert!(json.contains("\"exposure_us\":8200"));
    assert!(json.contains("\"mode\":\"TRK\""));
    assert!(json.contains("\"panel_w\":480,\"panel_h\":800"));
    assert!(json.contains("\"touch_active\":true,\"triple_buf\":true,\"vsync_locked\":true"));
    assert!(json.ends_with('}'));
    assert!(!json.contains("min_us"));
    assert!(!json.contains("\"min\""));

    // Small buffer returns Err(WebFrameError) without panicking.
    let mut tiny = [0u8; 32];
    assert_eq!(
        write_status_json_no_std(&mut tiny, &stats, None, None, None, None),
        Err(WebFrameError)
    );

    // HTTP/1.1 response framing.
    let mut http_buf = [0u8; 1536];
    let hn = write_http_response(
        &mut http_buf,
        HttpStatus::Ok200,
        "application/json",
        &json_buf[..jn],
    )
    .expect("write http response");
    let http = core::str::from_utf8(&http_buf[..hn]).expect("utf8 http");
    assert!(http.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
    assert!(http.contains("\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{"));
    assert!(http.ends_with(json));

    // Streamable header writer for cached flash assets.
    let mut head_buf = [0u8; 256];
    let hlen = write_http_head(
        &mut head_buf,
        HttpStatus::Ok200,
        "text/javascript",
        4_096,
        "public, max-age=3600",
    )
    .expect("write head");
    let head = core::str::from_utf8(&head_buf[..hlen]).expect("utf8 head");
    assert!(head.contains("Content-Length: 4096\r\nCache-Control: public, max-age=3600\r\n"));

    // SSE headers + CR/LF-sanitized data frame.
    let mut sse_hdr = [0u8; 160];
    let sh = write_sse_headers(&mut sse_hdr).expect("sse hdr");
    assert!(
        core::str::from_utf8(&sse_hdr[..sh])
            .unwrap()
            .contains("Content-Type: text/event-stream\r\n")
    );
    let mut sse_buf = [0u8; 1280];
    let sn = write_sse_data_frame(&mut sse_buf, 7, "fleet_status\r\nEvil", &json_buf[..jn])
        .expect("sse frame");
    let sse = core::str::from_utf8(&sse_buf[..sn]).expect("utf8 sse");
    assert!(sse.starts_with("id: 7\nevent: fleet_statusEvil\ndata: {"));
    assert!(sse.ends_with("}\n\n"));

    // Param command JSON ACK (ok + error + i32::MIN).
    let mut ack_buf = [0u8; 64];
    let an = write_param_ack_json_no_std(
        &mut ack_buf,
        ParamCommand {
            id: 3,
            value: i32::MIN,
        },
        true,
        0,
    )
    .expect("ack ok");
    assert_eq!(
        core::str::from_utf8(&ack_buf[..an]).unwrap(),
        "{\"ok\":true,\"id\":3,\"val\":-2147483648}"
    );
    let en =
        write_param_ack_json_no_std(&mut ack_buf, ParamCommand { id: 3, value: 999 }, false, 2)
            .expect("ack err");
    assert_eq!(
        core::str::from_utf8(&ack_buf[..en]).unwrap(),
        "{\"ok\":false,\"id\":3,\"val\":999,\"error\":2}"
    );

    // Zero-fmt OpenMetrics 1.0 text exposition strictly omitting min.
    let mut om_buf = [0u8; 2048];
    let on = write_openmetrics_no_std(
        &mut om_buf,
        &stats,
        Some(&sys),
        Some(&cam),
        Some(&vis),
        Some(&disp),
    )
    .expect("write openmetrics");
    let om = core::str::from_utf8(&om_buf[..on]).expect("utf8 openmetrics");
    assert!(OPENMETRICS_CONTENT_TYPE.contains("application/openmetrics-text"));
    assert!(om.contains("mcu_fps 60.0\n"));
    assert!(om.contains("mcu_frame_latency_us{stat=\"avg\"} 14100\n"));
    assert!(om.contains("mcu_frame_latency_us{stat=\"p50\"} 13900\n"));
    assert!(om.contains("mcu_frame_latency_us{stat=\"p90\"} 15000\n"));
    assert!(om.contains("mcu_frame_latency_us{stat=\"p99\"} 15600\n"));
    assert!(om.contains("mcu_frame_latency_us{stat=\"max\"} 16000\n"));
    assert!(om.contains("mcu_core_load_pct{core=\"0\"} 45.0\n"));
    assert!(om.contains("mcu_chip_temp_celsius 41.5\n"));
    assert!(om.contains("mcu_camera_exposure_us 8200\n"));
    assert!(om.contains("mcu_vision_trk_us 1800\n"));
    assert!(om.contains("mcu_display_refresh_hz 60.0\n"));
    assert!(om.contains("mcu_display_stage_us{stage=\"draw\"} 2100\n"));
    assert!(om.ends_with("# EOF\n"));
    assert!(!om.contains("stat=\"min\""));
    assert!(!om.contains("min_us"));
}
