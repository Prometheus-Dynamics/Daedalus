//! End-to-end unit, zero-alloc, and multi-threaded SPSC stress tests for `#![no_std]`
//! `#![forbid(unsafe_code)]` `McuAtomicByteRing<const N: usize>` and `write_ring_stats_json`.

use std::sync::Arc;
use std::thread;

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::{McuAtomicByteRing, write_ring_stats_json};

// Proves `const fn new()` + `Sync` allow direct `static` placement with zero `unsafe`.
static STATIC_RING: McuAtomicByteRing<16> = McuAtomicByteRing::new();

#[test]
fn atomic_byte_ring_push_pop_overflow_high_water_json_and_zero_alloc() {
    let ring = McuAtomicByteRing::<16>::new();
    let mut out = [0u8; 32];
    let mut json_buf = [0u8; 512];
    let mut json_len = 0usize;

    let ((), allocs) = counted(|| {
        // Quick smoke check on the `static` instance too.
        assert!(STATIC_RING.try_push_byte(0xAA));
        assert_eq!(STATIC_RING.try_pop_byte(), Some(0xAA));
        assert!(STATIC_RING.is_empty());

        assert_eq!(ring.capacity(), 16);
        assert!(ring.is_empty());
        assert_eq!(ring.free_space(), 16);
        assert_eq!(ring.try_pop_byte(), None);
        assert_eq!(ring.peek_byte(), None);

        // Push 10 bytes, verify len/free/hwm/peek.
        let wrote = ring.push_slice(b"0123456789");
        assert_eq!(wrote, 10);
        assert_eq!(ring.len(), 10);
        assert_eq!(ring.free_space(), 6);
        assert_eq!(ring.high_water_mark(), 10);
        assert_eq!(ring.peek_byte(), Some(b'0'));
        assert!(!ring.has_overflowed());

        // Pop 6 bytes, then push 12 bytes to exercise wraparound across N=16 boundary.
        assert_eq!(ring.pop_slice(&mut out[..6]), 6);
        assert_eq!(&out[..6], b"012345");
        assert_eq!(ring.len(), 4);
        assert_eq!(ring.free_space(), 12);

        // Push 15 bytes when only 12 fit -> 12 written, 3 dropped, 1 overflow event!
        let wrote2 = ring.push_slice(b"ABCDEFGHIJKLMNO");
        assert_eq!(wrote2, 12);
        assert!(ring.is_full());
        assert_eq!(ring.len(), 16);
        assert_eq!(ring.free_space(), 0);
        assert_eq!(ring.high_water_mark(), 16);
        assert_eq!(ring.dropped_bytes(), 3);
        assert_eq!(ring.overflow_events(), 1);
        assert!(ring.has_overflowed());

        // Single-byte push on full ring fails loud and increments dropped_bytes & overflow_events.
        assert!(!ring.try_push_byte(b'Z'));
        assert_eq!(ring.dropped_bytes(), 4);
        assert_eq!(ring.overflow_events(), 2);

        // Drain all 16 bytes in exact FIFO order across the wrap boundary.
        assert_eq!(ring.pop_slice(&mut out[..16]), 16);
        assert_eq!(&out[..16], b"6789ABCDEFGHIJKL");
        assert!(ring.is_empty());
        assert_eq!(ring.high_water_mark(), 16);

        // Consumer-side clear discards queued bytes without altering overflow telemetry.
        assert_eq!(ring.push_slice(b"hello"), 5);
        assert_eq!(ring.clear(), 5);
        assert!(ring.is_empty());

        let snap = ring.snapshot();
        assert_eq!(snap.capacity, 16);
        assert_eq!(snap.used, 0);
        assert_eq!(snap.free_space(), 16);
        assert_eq!(snap.high_water_mark, 16);
        assert_eq!(snap.peak_fill_permille(), 1000);
        assert_eq!(snap.dropped_bytes, 4);
        assert_eq!(snap.overflow_events, 2);
        assert!(snap.overflowed);

        json_len = write_ring_stats_json(&snap, &mut json_buf).expect("write ring json");
    });

    assert_eq!(
        allocs, 0,
        "McuAtomicByteRing hot path must allocate zero bytes"
    );

    let json = core::str::from_utf8(&json_buf[..json_len]).expect("valid utf8");
    assert_eq!(
        json,
        "{\"capacity\":16,\"used\":0,\"free\":16,\"high_water_mark\":16,\"peak_fill_permille\":1000,\"dropped_bytes\":4,\"overflow_events\":2,\"overflowed\":true}"
    );
    assert!(!json.contains("\"min\""), "must strictly omit min");
    assert!(!json.contains("\"min_us\""), "must strictly omit min_us");

    // Undersized JSON buffer fails cleanly.
    let mut tiny = [0u8; 16];
    assert!(ring.write_stats_json(&mut tiny).is_err());
}

#[test]
fn atomic_byte_ring_spsc_multithreaded_lossless_stress() {
    const TOTAL: usize = 200_000;
    let ring = Arc::new(McuAtomicByteRing::<256>::new());
    let prod_ring = Arc::clone(&ring);

    let producer = thread::spawn(move || {
        let mut sent = 0usize;
        let mut chunk = [0u8; 37];
        let mut step = 0usize;
        while sent < TOTAL {
            if step.is_multiple_of(5) {
                let b = (sent.wrapping_mul(31).wrapping_add(7) & 0xFF) as u8;
                while prod_ring.free_space() == 0 {
                    thread::yield_now();
                }
                assert!(prod_ring.try_push_byte(b));
                sent += 1;
            } else {
                let want = ((step % 37) + 1).min(TOTAL - sent);
                for (i, slot) in chunk[..want].iter_mut().enumerate() {
                    let idx = sent + i;
                    *slot = (idx.wrapping_mul(31).wrapping_add(7) & 0xFF) as u8;
                }
                let mut offset = 0usize;
                while offset < want {
                    let avail = prod_ring.free_space();
                    if avail == 0 {
                        thread::yield_now();
                        continue;
                    }
                    let take = avail.min(want - offset);
                    let wrote = prod_ring.push_slice(&chunk[offset..offset + take]);
                    assert_eq!(wrote, take);
                    offset += wrote;
                }
                sent += want;
            }
            step += 1;
        }
    });

    let mut received = 0usize;
    let mut buf = [0u8; 29];
    let mut step = 0usize;
    while received < TOTAL {
        if step.is_multiple_of(4) {
            if let Some(b) = ring.try_pop_byte() {
                let expected = (received.wrapping_mul(31).wrapping_add(7) & 0xFF) as u8;
                assert_eq!(b, expected, "byte mismatch at index {received}");
                received += 1;
            } else {
                thread::yield_now();
            }
        } else {
            let want = ((step % 29) + 1).min(TOTAL - received);
            let n = ring.pop_slice(&mut buf[..want]);
            if n == 0 {
                thread::yield_now();
            } else {
                for &b in &buf[..n] {
                    let expected = (received.wrapping_mul(31).wrapping_add(7) & 0xFF) as u8;
                    assert_eq!(b, expected, "slice byte mismatch at index {received}");
                    received += 1;
                }
            }
        }
        step += 1;
    }

    producer.join().expect("producer finished cleanly");
    assert_eq!(received, TOTAL);
    assert!(ring.is_empty());
    assert_eq!(ring.dropped_bytes(), 0);
    assert!(!ring.has_overflowed());
    assert!(ring.high_water_mark() <= 256);
}

#[test]
fn atomic_byte_ring_spsc_multithreaded_overflow_accounting_stays_exact() {
    const TOTAL: usize = 100_000;
    let ring = Arc::new(McuAtomicByteRing::<64>::new());
    let prod_ring = Arc::clone(&ring);

    let producer = thread::spawn(move || {
        let mut sent = 0usize;
        let payload = [0x5Au8; 19];
        while sent < TOTAL {
            let chunk_len = payload.len().min(TOTAL - sent);
            let _ = prod_ring.push_slice(&payload[..chunk_len]);
            sent += chunk_len;
        }
    });

    let mut consumed = 0usize;
    let mut scratch = [0u8; 24];
    loop {
        let n = ring.pop_slice(&mut scratch);
        for &b in &scratch[..n] {
            assert_eq!(b, 0x5A);
        }
        consumed += n;
        if n == 0 {
            if producer.is_finished() {
                // Final drain after producer exit.
                loop {
                    let tail = ring.pop_slice(&mut scratch);
                    for &b in &scratch[..tail] {
                        assert_eq!(b, 0x5A);
                    }
                    consumed += tail;
                    if tail == 0 {
                        break;
                    }
                }
                break;
            }
            thread::yield_now();
        }
    }

    producer.join().expect("producer join");
    let dropped = ring.dropped_bytes() as usize;
    assert_eq!(
        consumed + dropped,
        TOTAL,
        "every pushed byte must be either consumed or accounted in dropped_bytes"
    );
    assert_eq!(ring.has_overflowed(), dropped > 0);
    assert!(ring.is_empty());
}
