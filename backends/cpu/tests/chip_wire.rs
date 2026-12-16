//! The bytes a parameter update is sent as.

#![cfg(feature = "chip-params")]

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{
    Reader, SliceWriter, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, WIRE_VERSION, WireError, Write,
};
use daedalus_cpu::chip::{
    ParamError, ParamFrameKind, ParamSpec, ParamTable, ParamUpdate, Scalar, ScalarKind, Tunable,
    checked, encode_param_frame,
};

fn encoded(update: ParamUpdate) -> Vec<u8> {
    let mut buf = [0; ParamUpdate::MAX_LEN];
    let len = update.to_slice(&mut buf).unwrap();
    buf[..len].to_vec()
}

#[test]
fn every_kind_round_trips() {
    for kind in ScalarKind::ALL {
        let (low, high) = Scalar::bounds(kind);
        for value in [low, high] {
            let update = ParamUpdate { id: 400, value };
            assert_eq!(
                ParamUpdate::decode(&encoded(update)),
                Ok(update),
                "{kind:?}"
            );
        }
    }
}

#[test]
fn the_golden_message_holds() {
    let update = ParamUpdate {
        id: 1,
        value: Scalar::F32(2.5),
    };
    assert_eq!(encoded(update), [0x01, 0x09, 0x00, 0x00, 0x20, 0x40]);
}

#[test]
fn messages_stay_within_the_longest_size() {
    let longest = ParamUpdate {
        id: u16::MAX,
        value: Scalar::U64(u64::MAX),
    };
    assert_eq!(encoded(longest).len(), ParamUpdate::MAX_LEN);
    let shortest = ParamUpdate {
        id: 0,
        value: Scalar::Bool(true),
    };
    assert_eq!(encoded(shortest).len(), 3);
}

#[test]
fn varints_match_postcard() {
    let mut buf = [0; 16];
    let mut out = SliceWriter::new(&mut buf);
    out.varint(300);
    out.zigzag(-5);
    let len = out.finish().unwrap();
    assert_eq!(buf[..len], [0xac, 0x02, 9]);
    let mut reader = Reader::new(&buf[..len]);
    assert_eq!((reader.varint(), reader.zigzag()), (Ok(300), Ok(-5)));
    assert_eq!(reader.finish(), Ok(()));
}

#[test]
fn bad_input_is_an_error() {
    assert_eq!(Reader::new(&[0x80]).varint(), Err(WireError));
    assert_eq!(Reader::new(&[]).u8(), Err(WireError));
    // A kind that doesn't exist, and a bool that isn't 0 or 1.
    assert_eq!(Reader::new(&[11, 0]).scalar(), Err(WireError));
    assert_eq!(Reader::new(&[0, 2]).scalar(), Err(WireError));
    // Bytes left over.
    assert!(ParamUpdate::decode(&[0, 0, 1, 0]).is_err());
    let mut tiny = [0; 1];
    let mut out = SliceWriter::new(&mut tiny);
    out.varint(300);
    assert_eq!(out.finish(), Err(WireError));
}

#[cfg(feature = "std")]
#[test]
fn scalar_tuning_batch_and_snapshot_round_trip_with_zero_device_alloc() {
    use daedalus_cpu::param_host::{decode_updates, encode_update, encode_updates};

    const NAMES: [&str; 3] = ["op.mode", "op.threshold", "op.invert"];
    const SPECS: [ParamSpec; 3] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
    ];

    struct Knobs {
        mode: u8,
        threshold: u8,
        invert: bool,
    }

    impl Tunable for Knobs {
        fn set_param(&mut self, id: u16, value: Scalar) -> Result<(), ParamError> {
            match id {
                0 => self.mode = checked(&SPECS[0], value)?,
                1 => self.threshold = checked(&SPECS[1], value)?,
                2 => self.invert = checked(&SPECS[2], value)?,
                _ => return Err(ParamError::Id),
            }
            Ok(())
        }

        fn param(&self, id: u16) -> Option<Scalar> {
            match id {
                0 => Some(Scalar::U8(self.mode)),
                1 => Some(Scalar::U8(self.threshold)),
                2 => Some(Scalar::Bool(self.invert)),
                _ => None,
            }
        }
    }

    let mut device = Knobs {
        mode: 0,
        threshold: 64,
        invert: false,
    };

    // Host packs 3 scalar knob updates into one compact byte payload.
    let batch = encode_updates(
        &NAMES,
        &SPECS,
        &[
            ("op.mode", Scalar::U8(2)),
            ("op.threshold", Scalar::U8(180)),
            ("op.invert", Scalar::Bool(true)),
        ],
    )
    .unwrap();
    assert_eq!(batch.len(), 9);

    // Single-update payloads also work with apply_updates.
    let single = encode_update(&NAMES, &SPECS, "op.threshold", Scalar::U8(200)).unwrap();

    // Device applies both payloads and writes back a snapshot without touching the heap.
    let mut snap = [0u8; 3 * ParamUpdate::MAX_LEN];
    let ((applied_batch, applied_single, snap_len), allocated) = counted(|| {
        let n1 = device.apply_updates(&batch).unwrap();
        let n2 = device.apply_updates(&single).unwrap();
        let len = device.encode_snapshot(&mut snap).unwrap();
        (n1, n2, len)
    });
    assert_eq!(allocated, 0);
    assert_eq!((applied_batch, applied_single, snap_len), (3, 1, 9));

    // Host decodes the device snapshot back into named scalars.
    assert_eq!(
        decode_updates(&NAMES, &snap[..snap_len]).unwrap(),
        vec![
            ("op.mode", Scalar::U8(2)),
            ("op.threshold", Scalar::U8(200)),
            ("op.invert", Scalar::Bool(true)),
        ]
    );

    // A truncated payload is rejected before any knob changes.
    let mut partial = encode_updates(
        &NAMES,
        &SPECS,
        &[("op.mode", Scalar::U8(1)), ("op.threshold", Scalar::U8(10))],
    )
    .unwrap();
    partial.pop();
    assert_eq!(device.apply_updates(&partial), Err(ParamError::Malformed));
    assert_eq!(
        (device.mode, device.threshold, device.invert),
        (2, 200, true)
    );

    // Empty payload is a no-op; undersized snapshot buffer fails cleanly; host enforces bounds.
    assert_eq!(device.apply_updates(&[]), Ok(0));
    let mut too_small = [0u8; 5];
    assert_eq!(device.encode_snapshot(&mut too_small), Err(WireError));
    assert_eq!(
        encode_updates(&NAMES, &SPECS, &[("op.mode", Scalar::U8(9))]),
        Err(ParamError::Range)
    );
}

#[cfg(feature = "std")]
#[test]
fn param_table_is_drop_in_atomic_and_zero_alloc() {
    use daedalus_cpu::param_host::{decode_updates, encode_updates};

    const NAMES: [&str; 3] = ["cv.mode", "cv.threshold", "cv.invert"];
    const SPECS: [ParamSpec; 3] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
    ];

    // Const construction works for statics; try_new validates & coerces defaults.
    const DEFAULT_TABLE: ParamTable<3> = ParamTable::new(
        &SPECS,
        [Scalar::U8(0), Scalar::U8(128), Scalar::Bool(false)],
    );
    assert_eq!(DEFAULT_TABLE.len(), 3);
    assert!(!DEFAULT_TABLE.is_empty());
    assert_eq!(
        ParamTable::try_new(
            &SPECS,
            [Scalar::I32(1), Scalar::U16(64), Scalar::Bool(true)]
        )
        .unwrap()
        .values(),
        &[Scalar::U8(1), Scalar::U8(64), Scalar::Bool(true)]
    );
    assert_eq!(
        ParamTable::try_new(&SPECS, [Scalar::U8(9), Scalar::U8(0), Scalar::Bool(false)]),
        Err(ParamError::Range)
    );

    let mut table = DEFAULT_TABLE;
    let payload = encode_updates(
        &NAMES,
        &SPECS,
        &[
            ("cv.mode", Scalar::U8(3)),
            ("cv.threshold", Scalar::U8(210)),
            ("cv.invert", Scalar::Bool(true)),
        ],
    )
    .unwrap();

    // Out-of-range second update in a raw wire batch must leave the first parameter unchanged.
    let mut bad_batch = [0u8; 2 * ParamUpdate::MAX_LEN];
    let n1 = ParamUpdate {
        id: 0,
        value: Scalar::U8(1),
    }
    .to_slice(&mut bad_batch)
    .unwrap();
    let n2 = ParamUpdate {
        id: 0,
        value: Scalar::U8(9),
    }
    .to_slice(&mut bad_batch[n1..])
    .unwrap();

    let mut snap = [0u8; ParamTable::<3>::MAX_SNAPSHOT_LEN];
    let ((applied, bad_res, snap_len, mode, threshold, invert), allocated) = counted(|| {
        let applied = table.apply_updates(&payload).unwrap();
        let bad_res = table.apply_updates(&bad_batch[..n1 + n2]);
        let snap_len = table.encode_snapshot(&mut snap).unwrap();
        let mode: Option<u8> = table.get(0);
        let threshold: Option<u8> = table.get(1);
        let invert: Option<bool> = table.get(2);
        (applied, bad_res, snap_len, mode, threshold, invert)
    });
    assert_eq!(allocated, 0);
    assert_eq!(applied, 3);
    assert_eq!(bad_res, Err(ParamError::Range));
    assert_eq!((mode, threshold, invert), (Some(3), Some(210), Some(true)));
    assert_eq!(table.get::<f32>(0), None);

    // Typed local setter also enforces bounds.
    table.set(0, 2u8).unwrap();
    assert_eq!(table.set(0, 7u8), Err(ParamError::Range));
    assert_eq!(table.get::<u8>(0), Some(2));

    // Host decodes the snapshot taken before the local set.
    assert_eq!(
        decode_updates(&NAMES, &snap[..snap_len]).unwrap(),
        vec![
            ("cv.mode", Scalar::U8(3)),
            ("cv.threshold", Scalar::U8(210)),
            ("cv.invert", Scalar::Bool(true)),
        ]
    );
}

#[cfg(feature = "std")]
#[test]
fn framed_le_param_patch_and_snapshot_round_trip_atomically_with_zero_device_alloc() {
    use daedalus_cpu::param_host::{
        decode_param_frame, decode_param_frame_raw, encode_patch_frame, encode_snapshot_frame,
    };

    const NAMES: [&str; 3] = ["cv.mode", "cv.threshold", "cv.invert"];
    const SPECS: [ParamSpec; 3] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
    ];

    let mut device = ParamTable::new(
        &SPECS,
        [Scalar::U8(0), Scalar::U8(128), Scalar::Bool(false)],
    );
    let mut replica = device;

    // Host encodes a deterministic little-endian patch frame for 2 knobs.
    let patch = encode_patch_frame(
        &NAMES,
        &SPECS,
        &[
            ("cv.mode", Scalar::U8(2)),
            ("cv.invert", Scalar::Bool(true)),
        ],
    )
    .unwrap();
    // Header: [TAG_PARAM_PATCH(0x04), WIRE_VERSION(1), count=2 LE (0x02, 0x00)]
    // Entry 0: id=0 LE (0x00, 0x00), U8 tag (0x05), val=2
    // Entry 1: id=2 LE (0x02, 0x00), Bool tag (0x00), val=1
    assert_eq!(
        patch,
        [
            TAG_PARAM_PATCH,
            WIRE_VERSION,
            2,
            0,
            0,
            0,
            ScalarKind::U8 as u8,
            2,
            2,
            0,
            ScalarKind::Bool as u8,
            1,
        ]
    );

    // Invalid patch (valid entry 0 followed by out-of-range entry 1) built without heap.
    let mut bad_patch = [0u8; ParamTable::<3>::WIRE_FRAME_MAX_LEN];
    let bad_len = encode_param_frame(
        ParamFrameKind::Patch,
        &[
            ParamUpdate {
                id: 1,
                value: Scalar::U8(42),
            },
            ParamUpdate {
                id: 0,
                value: Scalar::U8(9),
            },
        ],
        &mut bad_patch,
    )
    .unwrap();

    // Device applies valid patch, rejects invalid patch atomically, encodes snapshot frame,
    // and replays snapshot frame into a second ParamTable — all at 0 heap allocations.
    let mut snap_buf = [0u8; ParamTable::<3>::WIRE_FRAME_MAX_LEN];
    let ((applied, bad_res, snap_len, replayed), allocated) = counted(|| {
        let applied = device.apply_param_frame(&patch).unwrap();
        let bad_res = device.apply_param_frame(&bad_patch[..bad_len]);
        let snap_len = device.encode_snapshot_frame(&mut snap_buf).unwrap();
        let replayed = replica.apply_param_frame(&snap_buf[..snap_len]).unwrap();
        (applied, bad_res, snap_len, replayed)
    });

    assert_eq!(allocated, 0);
    assert_eq!(applied, (ParamFrameKind::Patch, 2));
    assert_eq!(bad_res, Err(ParamError::Range));
    assert_eq!(replayed, (ParamFrameKind::Snapshot, 3));
    assert_eq!(device, replica);
    assert_eq!(device.get::<u8>(0), Some(2));
    assert_eq!(device.get::<u8>(1), Some(128));
    assert_eq!(device.get::<bool>(2), Some(true));
    assert_eq!(&snap_buf[..4], &[TAG_PARAM_SNAPSHOT, WIRE_VERSION, 3, 0]);
    assert_eq!(snap_len, 4 + 3 * 4);

    // Host decodes named and raw snapshot frames identically.
    let decoded = decode_param_frame(&NAMES, &snap_buf[..snap_len]).unwrap();
    assert_eq!(decoded.kind, ParamFrameKind::Snapshot);
    assert_eq!(
        decoded.entries,
        vec![
            ("cv.mode", Scalar::U8(2)),
            ("cv.threshold", Scalar::U8(128)),
            ("cv.invert", Scalar::Bool(true)),
        ]
    );
    let (raw_kind, raw) = decode_param_frame_raw(&snap_buf[..snap_len]).unwrap();
    assert_eq!(raw_kind, ParamFrameKind::Snapshot);
    assert_eq!(raw.len(), 3);

    // Host encode_snapshot_frame produces byte-for-byte identical output to device snapshot.
    let host_snap = encode_snapshot_frame(
        &NAMES,
        &SPECS,
        &[
            ("cv.mode", Scalar::U8(2)),
            ("cv.threshold", Scalar::U8(128)),
            ("cv.invert", Scalar::Bool(true)),
        ],
    )
    .unwrap();
    assert_eq!(host_snap, &snap_buf[..snap_len]);

    // Malformed frames: bad tag, bad version, truncated, trailing byte, undersized buffer.
    let mut bad_tag = snap_buf;
    bad_tag[0] = 0x01;
    assert_eq!(
        device.apply_param_frame(&bad_tag[..snap_len]),
        Err(ParamError::Malformed)
    );
    let mut bad_ver = snap_buf;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(
        decode_param_frame(&NAMES, &bad_ver[..snap_len]),
        Err(ParamError::Malformed)
    );
    assert_eq!(
        device.apply_param_frame(&snap_buf[..snap_len - 1]),
        Err(ParamError::Malformed)
    );
    let mut trailing = snap_buf[..snap_len].to_vec();
    trailing.push(0);
    assert_eq!(
        device.apply_param_frame(&trailing),
        Err(ParamError::Malformed)
    );
    let mut tiny = [0u8; 8];
    assert_eq!(device.encode_snapshot_frame(&mut tiny), Err(WireError));
}

#[cfg(feature = "std")]
#[test]
fn decode_chip_frame_multiplexes_all_five_wire_tags() {
    use daedalus_cpu::chip::{DeviceStats, PipelineBudget};
    use daedalus_cpu::param_host::{
        ChipWireFrame, NamedChipWireFrame, decode_chip_frame, decode_chip_frame_named,
        encode_patch_frame,
    };

    const NAMES: [&str; 2] = ["cv.mode", "cv.threshold"];
    const SPECS: [ParamSpec; 2] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
    ];

    let mut budget = PipelineBudget::<2>::new(33_333);
    budget.record_frame(&[4_000, 12_000]);
    let mut m_buf = [0u8; daedalus_cpu::chip::StageMetrics::<2>::WIRE_LEN];
    let mut b_buf = [0u8; PipelineBudget::<2>::WIRE_LEN];
    let m_len = budget.metrics().encode(&mut m_buf).unwrap();
    let b_len = budget.encode(&mut b_buf).unwrap();

    let table = ParamTable::new(&SPECS, [Scalar::U8(2), Scalar::U8(180)]);
    let mut s_buf = [0u8; ParamTable::<2>::WIRE_FRAME_MAX_LEN];
    let s_len = table.encode_snapshot_frame(&mut s_buf).unwrap();

    let patch = encode_patch_frame(&NAMES, &SPECS, &[("cv.mode", Scalar::U8(1))]).unwrap();

    // Tag 0x01: StageMetrics
    match decode_chip_frame(&m_buf[..m_len]).unwrap() {
        ChipWireFrame::StageMetrics(rep) => assert_eq!(rep.stages.len(), 2),
        other => panic!("expected StageMetrics, got {other:?}"),
    }
    // Tag 0x02: PipelineBudget
    match decode_chip_frame(&b_buf[..b_len]).unwrap() {
        ChipWireFrame::PipelineBudget(rep) => {
            assert_eq!(rep.target_us, 33_333);
            assert_eq!(rep.frame.last_us, 16_000);
        }
        other => panic!("expected PipelineBudget, got {other:?}"),
    }
    // Tag 0x03: ParamSnapshot
    match decode_chip_frame(&s_buf[..s_len]).unwrap() {
        ChipWireFrame::ParamSnapshot(entries) => {
            assert_eq!(
                entries,
                vec![
                    ParamUpdate {
                        id: 0,
                        value: Scalar::U8(2),
                    },
                    ParamUpdate {
                        id: 1,
                        value: Scalar::U8(180),
                    },
                ]
            );
        }
        other => panic!("expected ParamSnapshot, got {other:?}"),
    }
    // Tag 0x04: ParamPatch
    match decode_chip_frame(&patch).unwrap() {
        ChipWireFrame::ParamPatch(entries) => {
            assert_eq!(
                entries,
                vec![ParamUpdate {
                    id: 0,
                    value: Scalar::U8(1),
                }]
            );
        }
        other => panic!("expected ParamPatch, got {other:?}"),
    }

    // Named multiplexer resolves param ids for tags 0x03 and 0x04 too.
    assert_eq!(
        decode_chip_frame_named(&NAMES, &s_buf[..s_len]).unwrap(),
        NamedChipWireFrame::ParamSnapshot(vec![
            ("cv.mode", Scalar::U8(2)),
            ("cv.threshold", Scalar::U8(180)),
        ])
    );
    assert_eq!(
        decode_chip_frame_named(&NAMES, &patch).unwrap(),
        NamedChipWireFrame::ParamPatch(vec![("cv.mode", Scalar::U8(1))])
    );
    assert!(matches!(
        decode_chip_frame_named(&NAMES, &m_buf[..m_len]).unwrap(),
        NamedChipWireFrame::StageMetrics(_)
    ));
    assert!(matches!(
        decode_chip_frame_named(&NAMES, &b_buf[..b_len]).unwrap(),
        NamedChipWireFrame::PipelineBudget(_)
    ));

    // Tag 0x05: DeviceStats
    let device_stats = DeviceStats {
        fps_x10: 600,
        avg_us: 16_000,
        p50_us: 16_384,
        p90_us: 16_384,
        p99_us: 32_768,
        max_us: 35_000,
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 384 * 1024,
        uptime_s: 42,
        frame_count: 2520,
        drop_count: 1,
        temp_c_x10: 415,
        cpu_mhz: 240,
        active_cores: 2,
    };
    let mut d_buf = [0u8; DeviceStats::WIRE_LEN];
    let d_len = device_stats.encode(&mut d_buf).unwrap();
    assert_eq!(
        decode_chip_frame(&d_buf[..d_len]).unwrap(),
        ChipWireFrame::DeviceStats(device_stats)
    );
    assert_eq!(
        decode_chip_frame_named(&NAMES, &d_buf[..d_len]).unwrap(),
        NamedChipWireFrame::DeviceStats(device_stats)
    );

    // Empty and unknown-tag frames fail cleanly.
    assert_eq!(decode_chip_frame(&[]), Err(ParamError::Malformed));
    assert_eq!(
        decode_chip_frame(&[0x7f, 1, 0, 0]),
        Err(ParamError::Malformed)
    );
    assert_eq!(
        decode_chip_frame_named(&NAMES, &[0x00]),
        Err(ParamError::Malformed)
    );
}

#[cfg(feature = "std")]
#[test]
fn fleet_telemetry_aggregates_all_tags_tracks_staleness_and_formats_deterministic_table() {
    use daedalus_cpu::chip::{DeviceStats, PipelineBudget};
    use daedalus_cpu::param_host::{FleetTelemetry, encode_patch_frame};

    const NAMES: [&str; 3] = ["cv.mode", "cv.threshold", "cv.invert"];
    const SPECS: [ParamSpec; 3] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
    ];

    let mut fleet = FleetTelemetry::new();
    assert!(fleet.is_empty());

    // Device "node-b" (inserted first to prove deterministic sorted output): sends budget,
    // stage metrics, device stats, param snapshot, and a param patch.
    let mut b_budget = PipelineBudget::<2>::new(33_333);
    b_budget.record_frame(&[12_000, 31_400]); // 43_400 us -> 1 overrun
    let mut b_budget_buf = [0u8; PipelineBudget::<2>::WIRE_LEN];
    let b_budget_len = b_budget.encode(&mut b_budget_buf).unwrap();
    fleet
        .ingest_bytes("node-b", 1_000, &b_budget_buf[..b_budget_len])
        .unwrap();

    let mut b_metrics_buf = [0u8; daedalus_cpu::chip::StageMetrics::<2>::WIRE_LEN];
    let b_metrics_len = b_budget.metrics().encode(&mut b_metrics_buf).unwrap();
    fleet
        .ingest_bytes("node-b", 1_050, &b_metrics_buf[..b_metrics_len])
        .unwrap();

    let b_stats = DeviceStats {
        fps_x10: 230,
        avg_us: 43_000,
        p50_us: 43_400,
        p90_us: 46_000,
        p99_us: 65_500,
        max_us: 70_000,
        heap_used_bytes: 264 * 1024,
        heap_free_bytes: 120 * 1024,
        uptime_s: 90,
        frame_count: 2000,
        drop_count: 1,
        temp_c_x10: 390,
        cpu_mhz: 240,
        active_cores: 1,
    };
    let mut b_stats_buf = [0u8; DeviceStats::WIRE_LEN];
    let b_stats_len = b_stats.encode(&mut b_stats_buf).unwrap();
    fleet
        .ingest_bytes("node-b", 1_100, &b_stats_buf[..b_stats_len])
        .unwrap();

    let b_table = ParamTable::new(
        &SPECS,
        [Scalar::U8(1), Scalar::U8(100), Scalar::Bool(false)],
    );
    let mut b_snap_buf = [0u8; ParamTable::<3>::WIRE_FRAME_MAX_LEN];
    let b_snap_len = b_table.encode_snapshot_frame(&mut b_snap_buf).unwrap();
    fleet
        .ingest_bytes("node-b", 1_150, &b_snap_buf[..b_snap_len])
        .unwrap();

    let b_patch = encode_patch_frame(&NAMES, &SPECS, &[("cv.mode", Scalar::U8(3))]).unwrap();
    fleet.ingest_bytes("node-b", 1_200, &b_patch).unwrap();

    // Device "node-a" (inserted second, sorts first): fresh at t = 6_000 ms.
    let a_stats = DeviceStats {
        fps_x10: 600,
        avg_us: 16_100,
        p50_us: 16_400,
        p90_us: 16_400,
        p99_us: 32_800,
        max_us: 33_000,
        heap_used_bytes: 128 * 1024,
        heap_free_bytes: 384 * 1024,
        uptime_s: 300,
        frame_count: 18_000,
        drop_count: 0,
        temp_c_x10: 415,
        cpu_mhz: 360,
        active_cores: 2,
    };
    let mut a_stats_buf = [0u8; DeviceStats::WIRE_LEN];
    let a_stats_len = a_stats.encode(&mut a_stats_buf).unwrap();
    fleet
        .ingest_bytes("node-a", 5_900, &a_stats_buf[..a_stats_len])
        .unwrap();

    assert_eq!(fleet.len(), 2);
    let rec_b = fleet.device("node-b").unwrap();
    assert_eq!(rec_b.frames_received, 5);
    assert_eq!(rec_b.params.get(&0), Some(&Scalar::U8(3)));
    assert_eq!(rec_b.params.get(&1), Some(&Scalar::U8(100)));
    assert_eq!(rec_b.params.get(&2), Some(&Scalar::Bool(false)));
    assert!(rec_b.stage_metrics.is_some());
    assert_eq!(rec_b.budget.as_ref().unwrap().overruns, 1);

    // At now_ms = 6_000 with 2_000 ms stale threshold: node-a is OK (100 ms), node-b is STALE (4800 ms).
    assert_eq!(fleet.stale_devices(6_000, 2_000), vec!["node-b"]);

    let table = fleet.format_table(6_000, 2_000);
    let lines: Vec<&str> = table.lines().collect();
    assert_eq!(lines.len(), 3);
    assert!(lines[0].starts_with("DEVICE"));
    assert!(lines[1].starts_with("node-a") && lines[1].contains("OK") && lines[1].contains("60.0"));
    assert!(
        lines[2].starts_with("node-b")
            && lines[2].contains("STALE")
            && lines[2].contains("23.0")
            && lines[2].contains("264")
    );
    // Repeated formatting is 100% deterministic.
    assert_eq!(table, fleet.format_table(6_000, 2_000));

    assert!(fleet.remove("node-a").is_some());
    assert_eq!(fleet.len(), 1);
}

#[cfg(feature = "std")]
#[test]
fn param_table_dirty_bitmask_emits_minimal_delta_patch_with_zero_alloc() {
    use daedalus_cpu::param_host::{decode_param_frame, decode_param_frame_raw};

    const NAMES: [&str; 4] = ["cv.mode", "cv.threshold", "cv.invert", "ae.exposure"];
    const SPECS: [ParamSpec; 4] = [
        ParamSpec {
            kind: ScalarKind::U8,
            min: Scalar::U8(0),
            max: Scalar::U8(3),
        },
        ParamSpec::full(ScalarKind::U8),
        ParamSpec::full(ScalarKind::Bool),
        ParamSpec::full(ScalarKind::U16),
    ];

    let mut table = ParamTable::new(
        &SPECS,
        [
            Scalar::U8(0),
            Scalar::U8(128),
            Scalar::Bool(false),
            Scalar::U16(1000),
        ],
    );
    let mut patch_buf = [0u8; ParamTable::<4>::WIRE_FRAME_MAX_LEN];

    let ((empty_res, len_one, len_two, too_small_res, after_clear), allocated) = counted(|| {
        // Fresh table has no dirty bits and emits None.
        assert!(!table.has_dirty());
        assert_eq!(table.dirty_mask(), 0);
        let empty_res = table.encode_dirty_patch_frame(&mut patch_buf).unwrap();

        // Setting a knob to its current value does not mark dirty.
        table.set(1, 128u8).unwrap();
        assert!(!table.has_dirty());

        // Changing 1 knob (slot 1: cv.threshold = 190) sets only bit 1 and emits a 1-entry 0x04 patch (8 bytes).
        table.set(1, 190u8).unwrap();
        assert_eq!(table.dirty_mask(), 1u64 << 1);
        let len_one = table
            .take_dirty_patch_frame(&mut patch_buf)
            .unwrap()
            .unwrap();
        assert!(!table.has_dirty());

        // Changing 2 knobs (slot 0 and slot 3): undersized buffer fails without clearing dirty bits.
        table.set(0, 2u8).unwrap();
        table.set(3, 2500u16).unwrap();
        assert_eq!(table.dirty_mask(), (1u64 << 0) | (1u64 << 3));
        let mut tiny = [0u8; 6];
        let too_small_res = table.take_dirty_patch_frame(&mut tiny);
        assert_eq!(table.dirty_mask(), (1u64 << 0) | (1u64 << 3));

        // Encoding into full buffer succeeds and clears dirty mask.
        let len_two = table
            .take_dirty_patch_frame(&mut patch_buf)
            .unwrap()
            .unwrap();
        let after_clear = table.encode_dirty_patch_frame(&mut patch_buf).unwrap();
        (empty_res, len_one, len_two, too_small_res, after_clear)
    });

    assert_eq!(allocated, 0);
    assert_eq!(empty_res, None);
    assert_eq!(len_one, 4 + 4); // header(4) + id(2) + kind(1) + u8(1)
    assert_eq!(too_small_res, Err(WireError));
    assert_eq!(after_clear, None);

    // Host decodes the 2-entry delta patch (only slots 0 and 3, NOT 1 or 2).
    let decoded = decode_param_frame(&NAMES, &patch_buf[..len_two]).unwrap();
    assert_eq!(decoded.kind, ParamFrameKind::Patch);
    assert_eq!(
        decoded.entries,
        vec![
            ("cv.mode", Scalar::U8(2)),
            ("ae.exposure", Scalar::U16(2500)),
        ]
    );
    let (raw_kind, raw) = decode_param_frame_raw(&patch_buf[..len_two]).unwrap();
    assert_eq!(raw_kind, ParamFrameKind::Patch);
    assert_eq!(raw.len(), 2);

    // mark_all_dirty marks every slot 0..4.
    table.mark_all_dirty();
    assert_eq!(table.dirty_mask(), 0b1111);
    table.clear_dirty();
    assert!(!table.has_dirty());
}
