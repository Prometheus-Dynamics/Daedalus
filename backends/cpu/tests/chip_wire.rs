//! The bytes a parameter update is sent as.

#![cfg(feature = "chip-params")]

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{Reader, SliceWriter, WireError, Write};
use daedalus_cpu::chip::{
    ParamError, ParamSpec, ParamTable, ParamUpdate, Scalar, ScalarKind, Tunable, checked,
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
