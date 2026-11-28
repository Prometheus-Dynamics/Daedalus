//! Integration tests for `#![no_std]` zero-alloc [`McuBootSelfTestLedger`]: deterministic
//! boot self-test recording, tag sanitization, `BootReadiness` (`Ready | Degraded | Blocked`),
//! `total_boot_us` & slowest-check attribution, ledger-full bounds, `/v1/selftest` JSON contract
//! (strictly zero `min` keys), and `CountingAlloc` zero-heap proof.

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::web_frame::WebFrameError;
use daedalus_cpu::chip::{
    BootReadiness, McuBootSelfTestLedger, SelfTestError, SelfTestOutcome, sanitize_selftest_tag,
    write_boot_selftest_json,
};

#[test]
fn readiness_states_slowest_check_sanitization_and_bounds() {
    assert_eq!(sanitize_selftest_tag("long_check_name"), *b"long_che");
    assert_eq!(sanitize_selftest_tag("c\"s\\i\n"), *b"c_s_i_\0\0");

    let mut ledger: McuBootSelfTestLedger<4> = McuBootSelfTestLedger::new();
    assert!(ledger.is_empty());
    assert_eq!(ledger.readiness(), BootReadiness::Ready);
    assert_eq!(ledger.snapshot().slowest_check_idx, None);

    // Required pass + optional skip -> Ready.
    assert_eq!(
        ledger.record_check("psram", SelfTestOutcome::Pass, true, 1_200, 0),
        Ok(0)
    );
    assert_eq!(
        ledger.record_check("dsi", SelfTestOutcome::Skipped, false, 50, 0),
        Ok(1)
    );
    assert_eq!(ledger.readiness(), BootReadiness::Ready);
    assert_eq!(ledger.total_boot_us(), 1_250);

    // Optional fail -> Degraded (not Blocked).
    assert_eq!(
        ledger.record_check("eth\"phy", SelfTestOutcome::Fail, false, 8_400, 0x04),
        Ok(2)
    );
    assert_eq!(ledger.readiness(), BootReadiness::Degraded);
    assert_eq!(ledger.get(2).unwrap().name_bytes(), b"eth_phy");

    // Required fail -> Blocked; slowest check is index 2 ("eth_phy", 8400 us).
    assert_eq!(
        ledger.record_check("csi", SelfTestOutcome::Fail, true, 3_000, 0x12),
        Ok(3)
    );
    assert_eq!(ledger.readiness(), BootReadiness::Blocked);

    // 5th check rejected with LedgerFull.
    assert_eq!(
        ledger.record_check("extra", SelfTestOutcome::Pass, false, 10, 0),
        Err(SelfTestError::LedgerFull)
    );

    let snap = ledger.snapshot();
    assert_eq!(snap.readiness, BootReadiness::Blocked);
    assert_eq!(snap.total_checks, 4);
    assert_eq!(snap.capacity, 4);
    assert_eq!(snap.total_boot_us, 12_650);
    assert_eq!(snap.passed_count, 1);
    assert_eq!(snap.warn_count, 0);
    assert_eq!(snap.failed_count, 2);
    assert_eq!(snap.required_failed_count, 1);
    assert_eq!(snap.skipped_count, 1);
    assert_eq!(snap.slowest_check_idx, Some(2));
    assert_eq!(snap.slowest_check_us, 8_400);
    assert_eq!(snap.slowest_check_tag, *b"eth_phy\0");

    // Reset + Warn check -> Degraded.
    ledger.reset();
    assert!(ledger.is_empty());
    assert_eq!(
        ledger.record_check("rtc", SelfTestOutcome::Warn, true, 400, 7),
        Ok(0)
    );
    assert_eq!(ledger.readiness(), BootReadiness::Degraded);
    assert_eq!(ledger.snapshot().warn_count, 1);
    assert_eq!(ledger.snapshot().required_failed_count, 0);
}

#[test]
fn zero_heap_and_selftest_json_contract() {
    let mut empty_buf = [0u8; 512];
    let mut full_buf = [0u8; 2048];

    let ((empty_len, full_len), allocs) = counted(|| {
        let mut ledger: McuBootSelfTestLedger<16> = McuBootSelfTestLedger::new();
        let e_n = ledger.write_json(&mut empty_buf).unwrap();

        ledger
            .record_check("clock", SelfTestOutcome::Pass, true, 420, 0)
            .unwrap();
        ledger
            .record_check("psram", SelfTestOutcome::Pass, true, 6_800, 0)
            .unwrap();
        ledger
            .record_check("sensor", SelfTestOutcome::Warn, true, 2_100, 3)
            .unwrap();
        ledger
            .record_check("sd_card", SelfTestOutcome::Skipped, false, 10, 0)
            .unwrap();

        let mut tiny = [0u8; 32];
        assert_eq!(
            write_boot_selftest_json(&ledger, &mut tiny),
            Err(WebFrameError)
        );
        let f_n = write_boot_selftest_json(&ledger, &mut full_buf).unwrap();

        ledger.reset();
        assert!(ledger.is_empty());
        (e_n, f_n)
    });

    assert_eq!(allocs, 0, "McuBootSelfTestLedger must allocate zero heap");

    let empty_json = core::str::from_utf8(&empty_buf[..empty_len]).unwrap();
    assert!(empty_json.starts_with('{') && empty_json.ends_with('}'));
    assert!(empty_json.contains("\"readiness\":\"ready\",\"total_checks\":0,\"capacity\":16"));
    assert!(empty_json.contains("\"slowest_check\":\"\",\"slowest_check_us\":0,\"checks\":[]"));

    let full_json = core::str::from_utf8(&full_buf[..full_len]).unwrap();
    assert!(full_json.starts_with('{') && full_json.ends_with('}'));
    assert!(full_json.contains("\"readiness\":\"degraded\",\"total_checks\":4,\"capacity\":16"));
    assert!(full_json.contains("\"total_boot_us\":9330,\"passed_count\":2,\"warn_count\":1,\"failed_count\":0,\"required_failed_count\":0,\"skipped_count\":1"));
    assert!(full_json.contains("\"slowest_check\":\"psram\",\"slowest_check_us\":6800"));
    assert!(full_json.contains("{\"idx\":2,\"name\":\"sensor\",\"outcome\":\"warn\",\"required\":true,\"duration_us\":2100,\"detail_code\":3}"));
    assert!(
        !full_json.contains("\"min\"")
            && !full_json.contains("\"min_")
            && !full_json.contains("_min\""),
        "JSON must strictly omit any min keys: {full_json}"
    );
}
