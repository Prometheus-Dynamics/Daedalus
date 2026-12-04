//! Every decoder in the crate, over every kind of message it reads. For each valid message: the
//! whole message decodes to itself; every truncation is refused, unless the shorter bytes are a
//! message in their own right; every byte replaced by 0x00, 0xFF and seeded values gives a result
//! (any result); and seeded random bytes give a result. Nothing panics: a panic fails the test
//! with the kind, the case and the bytes in hex.

use std::fmt::Debug;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use daedalus_types::Scalar;
use daedalus_wire::codec::{Reader, Writer};
use daedalus_wire::service::{ClientMsg, Inspection, Reply, Response, ServerMsg};
use daedalus_wire::shared::{ANY_TYPE, At, BY_REFERENCE, Place, Shared, Span};
use daedalus_wire::{
    BoundaryValue, Fault, FaultCode, Hello, HostMsg, LogLevel, Outputs, Progress, Run, RunStatus,
    Schema, WireType, WireValue, WorkerMsg, decode_value, encode_value, kind, read_packet,
    write_packet,
};

use crate::service_support::{self, client_messages, server_messages};
use crate::worker::{fixture, input_values};

/// Decodes bytes to the Debug text of what they gave, or to the Debug text of the error.
type Decode = Box<dyn Fn(&[u8]) -> Result<String, String>>;

/// Seeded random byte strings per case, of lengths 0 to 64.
const RANDOM_CASES: usize = 300;

struct Case {
    kind: &'static str,
    label: String,
    valid: Vec<u8>,
    /// The Debug text a decode of `valid` gives; `None` when `valid` must be refused.
    expect: Option<String>,
    /// Debug texts a shorter prefix may give: a message cut where an earlier version of it ended.
    tolerated: Vec<String>,
    decode: Decode,
}

impl Case {
    fn new(
        kind: &'static str,
        label: &str,
        valid: Vec<u8>,
        expect: Option<String>,
        tolerated: Vec<String>,
        decode: impl Fn(&[u8]) -> Result<String, String> + 'static,
    ) -> Case {
        Case {
            kind,
            label: label.chars().take(72).collect(),
            valid,
            expect,
            tolerated,
            decode: Box::new(decode),
        }
    }
}

fn err(error: impl Debug) -> String {
    format!("{error:?}")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// xorshift64: the same noise on every run, with no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn byte(&mut self) -> u8 {
        self.next() as u8
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Default)]
struct Tally {
    decodes: usize,
    failures: Vec<String>,
}

impl Tally {
    /// Decodes `bytes` under `case`. A panic is recorded with its input, and gives `None`.
    fn decode(&mut self, case: &Case, bytes: &[u8]) -> Option<Result<String, String>> {
        self.decodes += 1;
        match catch_unwind(AssertUnwindSafe(|| (case.decode)(bytes))) {
            Ok(result) => Some(result),
            Err(payload) => {
                let why = payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic with no text".to_owned());
                self.failures.push(format!(
                    "{} `{}`: panicked ({why}) on {} bytes: {}",
                    case.kind,
                    case.label,
                    bytes.len(),
                    hex(bytes)
                ));
                None
            }
        }
    }

    fn fail(&mut self, case: &Case, what: &str, bytes: &[u8]) {
        self.failures.push(format!(
            "{} `{}`: {what}: {}",
            case.kind,
            case.label,
            hex(bytes)
        ));
    }
}

fn check(tally: &mut Tally, case: &Case, rng: &mut Rng) {
    // The whole valid message decodes to the message it was made from.
    if let Some(result) = tally.decode(case, &case.valid) {
        match (&case.expect, result) {
            (Some(want), Ok(got)) if &got == want => {}
            (Some(want), Ok(got)) => {
                let what = format!("valid bytes decode to {got}, expected {want}");
                tally.fail(case, &what, &case.valid);
            }
            (Some(want), Err(error)) => {
                let what = format!("valid bytes refused ({error}), expected {want}");
                tally.fail(case, &what, &case.valid);
            }
            (None, Ok(got)) => {
                let what = format!("valid bytes accepted as {got}, expected a refusal");
                tally.fail(case, &what, &case.valid);
            }
            (None, Err(_)) => {}
        }
    }
    // Every truncation is refused, unless the shorter bytes are a message of their own.
    for cut in 0..case.valid.len() {
        let bytes = &case.valid[..cut];
        match tally.decode(case, bytes) {
            Some(Ok(got)) if !case.tolerated.contains(&got) => {
                let what = format!("cut at {cut} decodes to {got}");
                tally.fail(case, &what, bytes);
            }
            _ => {}
        }
    }
    // Every byte replaced: any result, no panic.
    for at in 0..case.valid.len() {
        for value in [0x00, 0xff, rng.byte(), rng.byte(), rng.byte(), rng.byte()] {
            let mut bytes = case.valid.clone();
            bytes[at] = value;
            tally.decode(case, &bytes);
        }
    }
    // Seeded random bytes, lengths 0 to 64. Every other one starts with the message's own kind
    // byte, so the noise reaches the field decoders too.
    for round in 0..RANDOM_CASES {
        let len = rng.below(65) as usize;
        let mut bytes: Vec<u8> = (0..len).map(|_| rng.byte()).collect();
        if let (0, Some(first), Some(&own)) = (round % 2, bytes.first_mut(), case.valid.first()) {
            *first = own;
        }
        tally.decode(case, &bytes);
    }
}

fn service_cases(cases: &mut Vec<Case>) {
    let schema = Rc::new(Schema::new());
    for message in client_messages() {
        let valid = message.encode(&schema).expect("encode");
        let want = format!("{message:?}");
        let owned = schema.clone();
        let refs = schema.clone();
        let label = want.clone();
        let reference = catch_unwind(AssertUnwindSafe(|| {
            ClientMsg::decode_ref(&valid, &schema).map(|borrowed| format!("{borrowed:?}"))
        }))
        .unwrap_or_else(|_| {
            panic!(
                "borrowed decode panicked on a valid request: {}",
                hex(&valid)
            )
        })
        .expect("the borrowed decoder reads a valid request");
        cases.push(Case::new(
            "service request",
            &label,
            valid.clone(),
            Some(want.clone()),
            Vec::new(),
            move |bytes| {
                ClientMsg::decode(bytes, &owned)
                    .map(|read| format!("{read:?}"))
                    .map_err(err)
            },
        ));
        cases.push(Case::new(
            "service request (borrowed)",
            &label,
            valid,
            Some(reference),
            Vec::new(),
            move |bytes| {
                ClientMsg::decode_ref(bytes, &refs)
                    .map(|read| format!("{read:?}"))
                    .map_err(err)
            },
        ));
    }
    for message in server_messages() {
        let valid = message.encode(&schema).expect("encode");
        let want = format!("{message:?}");
        // A cut where a server built at the first version ended reads as that version's message,
        // and a telemetry answer cut where its metric tail begins reads without the tail.
        let mut tolerated = Vec::new();
        let first = format!("{:?}", service_support::as_first_sent(message.clone()));
        if first != want {
            tolerated.push(first);
        }
        let mut before_metrics = message.clone();
        if let ServerMsg::Response(Response {
            result: Ok(Reply::Inspection(Inspection::Telemetry(info))),
            ..
        }) = &mut before_metrics
        {
            info.metrics.clear();
            info.metrics_omitted = 0;
            info.elapsed_ns = 0;
            info.timed_tick_ns = 0;
            tolerated.push(format!("{before_metrics:?}"));
        }
        let owned = schema.clone();
        cases.push(Case::new(
            "service reply",
            &want,
            valid,
            Some(want.clone()),
            tolerated,
            move |bytes| {
                ServerMsg::decode(bytes, &owned)
                    .map(|read| format!("{read:?}"))
                    .map_err(err)
            },
        ));
    }
}

fn shared_cases(cases: &mut Vec<Case>) {
    let messages = vec![
        (Shared::Ask { version: 1 }, false),
        (
            Shared::Grant {
                generation: 2,
                threshold: 4096,
                to_worker: 1,
                to_host: 2,
                buffers: vec![
                    Span {
                        descriptor: 0,
                        offset: 0,
                        size: 64,
                    },
                    Span {
                        descriptor: 1,
                        offset: 8,
                        size: 16,
                    },
                ],
            },
            true,
        ),
        (
            Shared::Plain {
                reason: "no room".to_owned(),
            },
            true,
        ),
        (
            Shared::InBuffer {
                kind: kind::RUN,
                buffer: 2,
                len: 5,
            },
            true,
        ),
        (
            Shared::InBuffer {
                kind: kind::RUN,
                buffer: 3,
                len: 9,
            },
            false,
        ),
        (
            Shared::Want {
                features: BY_REFERENCE,
            },
            false,
        ),
        (
            Shared::Agree {
                features: BY_REFERENCE,
                values: vec![0, 1],
            },
            true,
        ),
        (
            Shared::RunNote {
                packet: Some((4, 9)),
                out: Some(1),
                attach: vec![3],
                forget: Vec::new(),
            },
            true,
        ),
        (
            Shared::RunNote {
                packet: None,
                out: None,
                attach: Vec::new(),
                forget: vec![1, 2],
            },
            true,
        ),
    ];
    for (message, from_host) in messages {
        let mut out = Writer::new();
        message
            .encode(from_host, &mut out)
            .expect("encode a shared message");
        let valid = out.buf;
        let want = format!("{message:?}");
        let label = want.clone();
        if matches!(message, Shared::RunNote { .. }) {
            // A run note is read by `decode_note`, which gives the rest of the frame too.
            cases.push(Case::new(
                "shared run note",
                &label,
                valid.clone(),
                Some(format!("{want} rest 0")),
                Vec::new(),
                |bytes| {
                    Shared::decode_note(bytes)
                        .map(|(read, rest)| format!("{read:?} rest {}", rest.len()))
                        .map_err(err)
                },
            ));
            cases.push(Case::new(
                "shared message",
                &label,
                valid,
                Some(want.clone()),
                Vec::new(),
                |bytes| {
                    Shared::decode(bytes)
                        .map(|read| format!("{read:?}"))
                        .map_err(err)
                },
            ));
        } else {
            // Not a run note: `decode_note` refuses it, and reads its kind byte to say so.
            cases.push(Case::new(
                "shared message",
                &label,
                valid.clone(),
                Some(want.clone()),
                Vec::new(),
                |bytes| {
                    Shared::decode(bytes)
                        .map(|read| format!("{read:?}"))
                        .map_err(err)
                },
            ));
            cases.push(Case::new(
                "shared run note (refused)",
                &label,
                valid,
                None,
                Vec::new(),
                |bytes| {
                    Shared::decode_note(bytes)
                        .map(|(read, _)| format!("{read:?}"))
                        .map_err(err)
                },
            ));
        }
    }
}

fn worker_cases(cases: &mut Vec<Case>) {
    let (hello, schema) = fixture();
    let schema = Rc::new(schema);
    let host = vec![
        HostMsg::Run(Run {
            run: u64::MAX,
            region: 3,
            nodes: vec!["demo.node".to_owned()],
            inputs: input_values(),
        }),
        HostMsg::Run(Run {
            run: 1,
            region: 0,
            nodes: Vec::new(),
            inputs: Vec::new(),
        }),
        HostMsg::Cancel { run: 9 },
        HostMsg::StateExport {
            node: "demo.node".to_owned(),
        },
        HostMsg::StateImport {
            node: "demo.node".to_owned(),
            value: WireValue::I64(-1),
        },
        HostMsg::Ping,
        HostMsg::Shutdown,
    ];
    for message in host {
        let mut out = Writer::new();
        message
            .encode(&schema, &mut out)
            .expect("encode a host message");
        let want = format!("{message:?}");
        let owned = schema.clone();
        cases.push(Case::new(
            "host message",
            &want,
            out.buf,
            Some(want.clone()),
            Vec::new(),
            move |bytes| {
                HostMsg::decode(bytes, &owned)
                    .map(|read| format!("{read:?}"))
                    .map_err(err)
            },
        ));
    }

    let mut worker = vec![
        WorkerMsg::Hello(hello.clone()),
        WorkerMsg::Outputs(Outputs {
            run: 1,
            status: RunStatus::Ok,
            outputs: vec![BoundaryValue {
                node: "demo.node".to_owned(),
                port: "out".to_owned(),
                value: WireValue::U64(u64::MAX),
            }],
        }),
        WorkerMsg::Progress(Progress {
            run: 1,
            node_index: 0,
            message: "half".to_owned(),
            fraction: Some(0.5),
        }),
        WorkerMsg::Progress(Progress {
            run: 1,
            node_index: 4,
            message: String::new(),
            fraction: None,
        }),
        WorkerMsg::StateValue {
            node: "demo.node".to_owned(),
            value: WireValue::I64(42),
        },
        WorkerMsg::Pong,
        WorkerMsg::Detail {
            run: 5,
            text: "a node said so".to_owned(),
        },
        WorkerMsg::NodeCode { run: 5, code: 77 },
    ];
    for status in [RunStatus::Cancelled, RunStatus::Fault] {
        worker.push(WorkerMsg::Outputs(Outputs {
            run: 2,
            status,
            outputs: Vec::new(),
        }));
    }
    for level in [
        LogLevel::Error,
        LogLevel::Warn,
        LogLevel::Info,
        LogLevel::Debug,
        LogLevel::Trace,
    ] {
        worker.push(WorkerMsg::Log {
            level,
            text: "line".to_owned(),
        });
    }
    for code in [
        FaultCode::NodeError,
        FaultCode::NodePanic,
        FaultCode::BadInput,
        FaultCode::UnknownNode,
        FaultCode::Unsupported,
        FaultCode::Internal,
        FaultCode::MalformedPacket,
    ] {
        worker.push(WorkerMsg::Fault(Fault {
            run: 5,
            node: Some("demo.node".to_owned()),
            code,
            reason: "boom".to_owned(),
        }));
    }
    worker.push(WorkerMsg::Fault(Fault {
        run: 5,
        node: None,
        code: FaultCode::MalformedPacket,
        reason: String::new(),
    }));
    for message in worker {
        let mut out = Writer::new();
        message
            .encode(&schema, &mut out)
            .expect("encode a worker message");
        let want = format!("{message:?}");
        let owned = schema.clone();
        cases.push(Case::new(
            "worker message",
            &want,
            out.buf,
            Some(want.clone()),
            Vec::new(),
            move |bytes| {
                WorkerMsg::decode(bytes, &owned)
                    .map(|read| format!("{read:?}"))
                    .map_err(err)
            },
        ));
    }

    // A hello on its own, as the worker message's body carries it.
    let mut out = Writer::new();
    hello.encode(&mut out).expect("encode a hello");
    let want = format!("{hello:?}");
    cases.push(Case::new(
        "hello",
        &want,
        out.buf,
        Some(want.clone()),
        Vec::new(),
        |bytes| {
            let mut input = Reader::new(bytes);
            let read = Hello::decode(&mut input).map_err(err)?;
            input.finish().map_err(err)?;
            Ok(format!("{read:?}"))
        },
    ));

    // A port's type, as the hello and the schema carry it.
    let ty = WireType::Struct(vec![
        (
            "a".to_owned(),
            WireType::Optional(Box::new(WireType::Scalar(Scalar::U8))),
        ),
        (
            "b".to_owned(),
            WireType::Map(
                Box::new(WireType::Scalar(Scalar::String)),
                Box::new(WireType::List(Box::new(WireType::Tuple(vec![
                    WireType::Scalar(Scalar::Bool),
                    WireType::Opaque("rust:demo::Blob".to_owned()),
                ])))),
            ),
        ),
        (
            "c".to_owned(),
            WireType::Enum(vec![
                ("x".to_owned(), None),
                ("y".to_owned(), Some(WireType::Scalar(Scalar::F32))),
            ]),
        ),
    ]);
    let mut out = Writer::new();
    ty.encode(&mut out).expect("encode a type");
    let want = format!("{ty:?}");
    cases.push(Case::new(
        "wire type",
        &want,
        out.buf,
        Some(want.clone()),
        Vec::new(),
        |bytes| {
            let mut input = Reader::new(bytes);
            let read = WireType::decode(&mut input, 0).map_err(err)?;
            input.finish().map_err(err)?;
            Ok(format!("{read:?}"))
        },
    ));
}

/// Every value kind, typed as a port of that kind is typed. The schema has the opaque codec the
/// fixture has, and with `BY_REFERENCE` agreed, the form byte that lets a value be a place.
fn value_cases(cases: &mut Vec<Case>) {
    let plain = Rc::new({
        let mut schema = Schema::new();
        schema.codec("rust:demo::Blob");
        schema
    });
    let by_ref = Rc::new({
        let mut schema = Schema::new();
        schema.set_features(BY_REFERENCE | ANY_TYPE);
        schema
    });
    let scalars: [(Scalar, WireValue); 16] = [
        (Scalar::Unit, WireValue::Unit),
        (Scalar::Bool, WireValue::Bool(true)),
        (Scalar::I8, WireValue::I8(i8::MIN)),
        (Scalar::I16, WireValue::I16(-2)),
        (Scalar::I32, WireValue::I32(i32::MAX)),
        (Scalar::Int, WireValue::I64(i64::MIN)),
        (Scalar::ISize, WireValue::ISize(-7)),
        (Scalar::U8, WireValue::U8(u8::MAX)),
        (Scalar::U16, WireValue::U16(u16::MAX)),
        (Scalar::U32, WireValue::U32(u32::MAX)),
        (Scalar::U64, WireValue::U64(u64::MAX)),
        (Scalar::USize, WireValue::USize(0)),
        (Scalar::F32, WireValue::F32(1.5)),
        (Scalar::Float, WireValue::F64(-0.25)),
        (Scalar::String, WireValue::String("héllo".to_owned())),
        (Scalar::Bytes, WireValue::Bytes(vec![9, 8])),
    ];
    let scalar = |scalar: Scalar| WireType::Scalar(scalar);
    let mut values: Vec<(WireType, WireValue, Rc<Schema>)> = scalars
        .into_iter()
        .map(|(kind, value)| (scalar(kind), value, plain.clone()))
        .collect();
    values.push((
        WireType::Optional(Box::new(scalar(Scalar::U8))),
        WireValue::Optional(Some(Box::new(WireValue::U8(5)))),
        plain.clone(),
    ));
    values.push((
        WireType::Optional(Box::new(scalar(Scalar::U8))),
        WireValue::Optional(None),
        plain.clone(),
    ));
    values.push((
        WireType::List(Box::new(scalar(Scalar::U16))),
        WireValue::List(vec![WireValue::U16(1), WireValue::U16(2)]),
        plain.clone(),
    ));
    values.push((
        WireType::Map(
            Box::new(scalar(Scalar::String)),
            Box::new(scalar(Scalar::U64)),
        ),
        WireValue::Map(vec![(WireValue::String("k".to_owned()), WireValue::U64(3))]),
        plain.clone(),
    ));
    values.push((
        WireType::Tuple(vec![scalar(Scalar::Bool), scalar(Scalar::I32)]),
        WireValue::Tuple(vec![WireValue::Bool(false), WireValue::I32(-3)]),
        plain.clone(),
    ));
    let choice = WireType::Enum(vec![
        ("none".to_owned(), None),
        ("some".to_owned(), Some(scalar(Scalar::U8))),
    ]);
    values.push((
        choice.clone(),
        WireValue::Enum {
            variant: 0,
            payload: None,
        },
        plain.clone(),
    ));
    values.push((
        choice,
        WireValue::Enum {
            variant: 1,
            payload: Some(Box::new(WireValue::U8(7))),
        },
        plain.clone(),
    ));
    values.push((
        WireType::Struct(vec![("name".to_owned(), scalar(Scalar::String))]),
        WireValue::Struct(vec![WireValue::String("n".to_owned())]),
        plain.clone(),
    ));
    values.push((
        WireType::Opaque("rust:demo::Blob".to_owned()),
        WireValue::Opaque(vec![1, 2, 3]),
        plain.clone(),
    ));
    let placed = Place {
        at: At::Lent(1),
        offset: 4,
        len: 8,
    };
    values.push((
        WireType::List(Box::new(scalar(Scalar::U8))),
        WireValue::Placed(placed),
        by_ref.clone(),
    ));
    values.push((
        WireType::List(Box::new(scalar(Scalar::U8))),
        WireValue::List(vec![WireValue::U8(1)]),
        by_ref.clone(),
    ));
    values.push((
        scalar(Scalar::Bytes),
        WireValue::Placed(placed),
        by_ref.clone(),
    ));
    for (ty, value, schema) in values {
        let mut out = Writer::new();
        encode_value(&ty, &value, &schema, &mut out).expect("encode a value");
        let want = format!("{value:?}");
        let owned_ty = ty.clone();
        let owned = schema.clone();
        cases.push(Case::new(
            "value",
            &want,
            out.buf,
            Some(want.clone()),
            Vec::new(),
            move |bytes| {
                let mut input = Reader::new(bytes);
                let read = decode_value(&owned_ty, &mut input, &owned).map_err(err)?;
                input.finish().map_err(err)?;
                Ok(format!("{read:?}"))
            },
        ));
    }
}

fn packet_cases(cases: &mut Vec<Case>) {
    // A small cap keeps the noise cheap: a header under it allocates at most this much.
    const CAP: u32 = 4096;
    let body = {
        let mut out = Writer::new();
        WorkerMsg::Log {
            level: LogLevel::Info,
            text: "line".to_owned(),
        }
        .encode(&Schema::new(), &mut out)
        .expect("encode a log");
        out.buf
    };
    let mut framed = Vec::new();
    write_packet(&mut framed, &body, CAP).expect("write a packet");
    let want = format!("{body:?}");
    cases.push(Case::new(
        "packet",
        &want,
        framed,
        Some(want.clone()),
        Vec::new(),
        |bytes| {
            let mut buf = Vec::new();
            read_packet(&mut &bytes[..], CAP, &mut buf).map_err(err)?;
            Ok(format!("{buf:?}"))
        },
    ));
}

#[test]
fn every_decoder_is_total_over_every_message_kind() {
    let mut cases = Vec::new();
    service_cases(&mut cases);
    shared_cases(&mut cases);
    worker_cases(&mut cases);
    value_cases(&mut cases);
    packet_cases(&mut cases);

    let mut tally = Tally::default();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    for case in &cases {
        check(&mut tally, case, &mut rng);
    }
    assert!(
        tally.failures.is_empty(),
        "{} decode failures, first 20:\n{}",
        tally.failures.len(),
        tally
            .failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
