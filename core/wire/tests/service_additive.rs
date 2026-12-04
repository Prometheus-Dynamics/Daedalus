//! What may be added to the service protocol without a side built before it being refused, or
//! taking a message to mean something else.

use crate::service_support;

use daedalus_wire::codec::Writer;
use daedalus_wire::service::{
    Capabilities, ClientMsg, ErrorCode, Event, EventBody, Inspection, KNOWN, MetricRow, Op, OpKind,
    Reply, Request, Response, SERVICE_LAYOUT_HASH, ServerMsg, ServiceError, ServiceHello,
    StartConfig, TelemetryInfo, TelemetryLevel, TelemetryRow, telemetry_answer_len,
};
use daedalus_wire::{Schema, WireError};
use service_support::{client_messages, server_messages};

/// A message as a later version would send it: fields this version doesn't know at the end of
/// every record in it, and at the end of the message.
fn from_the_future(body: Vec<u8>) -> Vec<u8> {
    let mut body = body;
    body.extend_from_slice(&[0xEE; 5]);
    body
}

#[test]
fn fields_added_to_the_end_of_any_record_are_skipped() {
    let schema = Schema::new();
    for message in client_messages() {
        let plain = message.encode(&schema).expect("encode");
        let padded = message
            .encode_into(Writer::padded(7), &schema)
            .expect("encode");
        let body = from_the_future(padded);
        assert!(body.len() > plain.len());
        assert_eq!(
            ClientMsg::decode(&body, &schema).expect("decode"),
            message,
            "{message:?}"
        );
    }
    let mut sized = 0;
    for message in server_messages() {
        let plain = message.encode(&schema).expect("encode");
        let padded = message
            .encode_into(Writer::padded(7), &schema)
            .expect("encode");
        sized += usize::from(padded.len() > plain.len());
        assert_eq!(
            ServerMsg::decode(&from_the_future(padded), &schema).expect("decode"),
            message,
            "{message:?}"
        );
    }
    assert!(sized >= 8, "the samples have records nested in them");
}

/// The samples as this version first encoded them, kept as files. A side built then sends these
/// bytes, and every later version has to read them as the same messages. A field added since has
/// its default in what they decode to, which the two `as_first_sent` functions give.
fn corpus(name: &str, bodies: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus/service");
    let path = dir.join(name);
    // One file: each body with its length before it.
    if std::env::var_os("DAEDALUS_WRITE_SERVICE_CORPUS").is_some() {
        let mut all = Vec::new();
        for body in bodies {
            all.extend_from_slice(&(body.len() as u32).to_le_bytes());
            all.extend_from_slice(body);
        }
        std::fs::write(&path, all).expect("write the corpus");
    }
    let all = std::fs::read(&path).expect("the corpus is in the tree");
    let mut out = Vec::new();
    let mut rest = &all[..];
    while !rest.is_empty() {
        let len = u32::from_le_bytes(rest[..4].try_into().expect("a length")) as usize;
        out.push(rest[4..4 + len].to_vec());
        rest = &rest[4 + len..];
    }
    out
}

/// A client's sample as a side built at the first version sent it: with nothing added since.
/// Nothing has been added to what a client sends.
fn client_as_first_sent(message: ClientMsg) -> ClientMsg {
    message
}

#[test]
fn what_the_first_version_sent_is_still_read_as_the_same_messages() {
    let schema = Schema::new();
    let clients = client_messages();
    let now: Vec<Vec<u8>> = clients
        .iter()
        .map(|message| message.encode(&schema).expect("encode"))
        .collect();
    let kept = corpus("client.bin", &now);
    assert!(kept.len() <= clients.len(), "a sample was taken away");
    for (body, message) in kept.iter().zip(clients) {
        assert_eq!(
            ClientMsg::decode(body, &schema).expect("decode"),
            client_as_first_sent(message)
        );
    }
    let servers = server_messages();
    let now: Vec<Vec<u8>> = servers
        .iter()
        .map(|message| message.encode(&schema).expect("encode"))
        .collect();
    let kept = corpus("server.bin", &now);
    assert!(kept.len() <= servers.len(), "a sample was taken away");
    for (body, message) in kept.iter().zip(servers) {
        assert_eq!(
            ServerMsg::decode(body, &schema).expect("decode"),
            service_support::as_first_sent(message)
        );
    }
}

/// The layout hash covers only what every version shares. A value that changes here is a
/// breaking change: every client and server built before it is refused at the hello.
#[test]
fn the_layout_hash_moves_only_on_a_breaking_change() {
    assert_eq!(SERVICE_LAYOUT_HASH, PINNED, "the service layout changed");
}

const PINNED: u64 = 18420071168406881561;

#[test]
fn a_peer_that_relies_on_something_unknown_is_refused_by_its_name() {
    let mut hello = ServiceHello::server(Capabilities::all_ops());
    assert_eq!(hello.check(), Ok(()));
    assert_eq!(hello.knows, KNOWN);
    assert!(!hello.knows("run.priority"));
    hello.knows.push("run.priority".to_owned());
    assert!(hello.knows("run.priority"), "a side asks before it sends");
    // Knowing more than this side is no reason to refuse. Relying on it is.
    assert_eq!(hello.check(), Ok(()));
    hello.needs.push("run.priority".to_owned());
    let refused = hello.check().expect_err("needs something unknown");
    assert_eq!(
        refused,
        WireError::Needs {
            name: "run.priority".to_owned()
        }
    );
    assert_eq!(
        refused.to_string(),
        "the other side needs `run.priority`, which this side doesn't have: this side has to \
         be updated"
    );
    // The hello itself round-trips, so the refusal can name what it found.
    let schema = Schema::new();
    let body = ServerMsg::Hello(hello.clone())
        .encode(&schema)
        .expect("encode");
    assert_eq!(
        ServerMsg::decode(&body, &schema),
        Ok(ServerMsg::Hello(hello))
    );
}

#[test]
fn a_newer_server_that_serves_more_ops_is_no_reason_to_refuse() {
    let schema = Schema::new();
    let hello = ServiceHello::server(Capabilities::all_ops());
    let mut body = ServerMsg::Hello(hello.clone())
        .encode(&schema)
        .expect("encode");
    // The ops are a count and a byte each, after the kind, version, layout and packet cap. Add
    // one this side doesn't have.
    let at = 1 + 4 + 8 + 4;
    let count = u32::from_le_bytes(body[at..at + 4].try_into().expect("a count"));
    body[at..at + 4].copy_from_slice(&(count + 1).to_le_bytes());
    body.insert(at + 4, 200);
    let ServerMsg::Hello(read) = ServerMsg::decode(&body, &schema).expect("decode") else {
        panic!("a hello");
    };
    assert_eq!(
        read, hello,
        "the op it doesn't have is left out, and the rest stands"
    );
    assert_eq!(read.check(), Ok(()));
}

#[test]
fn an_op_this_server_doesnt_have_is_answered_unsupported_and_named() {
    let schema = Schema::new();
    let mut body = ClientMsg::Request(Request::new(77, Op::Ping))
        .encode(&schema)
        .expect("encode");
    let op = body.len() - 1;
    assert_eq!(body[op], OpKind::Ping as u8);
    body[op] = 200;
    body.extend_from_slice(&[1, 2, 3, 4]); // whatever fields that op has
    let refused = ClientMsg::decode(&body, &schema).expect_err("an op from the future");
    assert_eq!(refused, WireError::UnknownOp(200));
    // The server can still answer it by id, and the answer says what it was.
    assert_eq!(ClientMsg::request_id(&body), Some(77));
    let error = ServiceError::from_wire(&refused);
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert!(error.message.contains("op 200"), "{}", error.message);
}

#[test]
fn an_event_kind_or_error_code_from_a_newer_server_is_seen_as_unknown() {
    let schema = Schema::new();
    // An event of kind 77 with fields of its own.
    let mut body = vec![0xc2];
    body.extend_from_slice(&9u64.to_le_bytes());
    body.push(77);
    body.extend_from_slice(&[5, 6, 7]);
    assert_eq!(
        ServerMsg::decode(&body, &schema),
        Ok(ServerMsg::Event(Event {
            sub: 9,
            body: EventBody::Unknown { kind: 77 },
        }))
    );
    // An error with a code this side doesn't have keeps its message.
    let known = ServerMsg::Response(Response {
        id: 3,
        result: Err(ServiceError::new(ErrorCode::Busy, "the pool is full")),
    });
    let mut body = known.encode(&schema).expect("encode");
    let code = 1 + 8 + 1;
    body[code..code + 2].copy_from_slice(&900u16.to_le_bytes());
    let ServerMsg::Response(read) = ServerMsg::decode(&body, &schema).expect("decode") else {
        panic!("a response");
    };
    let error = read.result.expect_err("an error");
    assert_eq!(error.code, ErrorCode::Other);
    assert_eq!(error.message, "the pool is full");
    assert_eq!(ErrorCode::Other.name(), "other");
    assert_eq!(OpKind::named(200), OpKind::Other);
    assert!(!OpKind::ALL.contains(&OpKind::Other));
    assert!(!ErrorCode::ALL.contains(&ErrorCode::Other));
}

/// A take-out is op 20, added after the first version, with the plugin's name as its one field.
/// A host built before it has ops 1 to 19, so it reads the request as one it doesn't have: the
/// answer is `unsupported`, under the request's id, naming op 20, and the session goes on. Its
/// hello never lists the op, so a client that reads the hello first knows not to send it.
#[test]
fn a_take_out_sent_to_a_host_built_before_it_is_answered_unsupported_and_named() {
    let schema = Schema::new();
    let op = Op::TakeOutPlugin {
        name: "np".to_owned(),
    };
    let body = ClientMsg::Request(Request::new(41, op))
        .encode(&schema)
        .expect("encode");
    let at = body.len() - (4 + 2) - 1;
    assert_eq!(body[at], OpKind::TakeOutPlugin as u8);
    assert_eq!(OpKind::TakeOutPlugin as u8, 20);
    assert_eq!(&body[at + 1..], &[2, 0, 0, 0, b'n', b'p']);
    // What a host built before it does with the body: op 20 is past its last, so its decode
    // refuses it as an op it doesn't have, as this side refuses one past its own last.
    let mut older = body.clone();
    older[at] = 24;
    let refused = ClientMsg::decode(&older, &schema).expect_err("an op the host doesn't have");
    assert_eq!(refused, WireError::UnknownOp(24));
    assert_eq!(ClientMsg::request_id(&body), Some(41));
    let error = ServiceError::from_wire(&WireError::UnknownOp(20));
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert!(error.message.contains("op 20"), "{}", error.message);
}

/// A start that sends the node metrics and the overhead window round-trips them, the largest
/// window included.
#[test]
fn a_start_round_trips_its_metrics_flag_and_overhead_window() {
    let schema = Schema::new();
    for (node_metrics, overhead_window) in [(true, 9), (false, 0), (true, u32::MAX)] {
        let message = ClientMsg::Request(Request::new(
            3,
            Op::Start {
                graph: "g".to_owned(),
                config: StartConfig {
                    telemetry: TelemetryLevel::Detailed,
                    node_metrics,
                    overhead_window,
                    ..StartConfig::default()
                },
            },
        ));
        let body = message.encode(&schema).expect("encode");
        assert_eq!(ClientMsg::decode(&body, &schema).expect("decode"), message);
    }
}

/// A telemetry answer that ends at its step rows, as a server built before metrics sends it, reads
/// as no metrics and nothing omitted. The tail a current server adds to a row is its record's
/// length, the list's count, the row and the omitted count: twelve bytes and the row's own.
#[test]
fn a_telemetry_answer_that_ends_at_its_rows_reads_as_no_metrics() {
    let schema = Schema::new();
    let row = MetricRow::new("work", "seen", "count", 3, 1, 3);
    let info = TelemetryInfo {
        run: 1,
        level: TelemetryLevel::Detailed,
        rows: vec![TelemetryRow {
            step: 0,
            nodes: vec!["work".to_owned()],
            calls: 2,
            ..TelemetryRow::default()
        }],
        metrics: vec![row.clone()],
        ..TelemetryInfo::default()
    };
    let message = ServerMsg::Response(Response {
        id: 4,
        result: Ok(Reply::Inspection(Inspection::Telemetry(info.clone()))),
    });
    let whole = message.encode(&schema).expect("encode");
    // Record len (4) + list count (4) + row + metrics_omitted (4) + elapsed_ns (8) + timed_tick_ns (8).
    let tail = 28 + row.wire_len().expect("length");
    let first_version = &whole[..whole.len() - tail];
    let mut without = info;
    without.metrics.clear();
    assert_eq!(
        ServerMsg::decode(first_version, &schema).expect("decode"),
        ServerMsg::Response(Response {
            id: 4,
            result: Ok(Reply::Inspection(Inspection::Telemetry(without))),
        })
    );
}

/// The new fields are fixed-size: a start's flag and window are the same bytes whatever their
/// values, and a reply's tail is its record, the list's count and the omitted count, with each
/// metric row's bytes added to it. So a host can count an answer's size before it fills it.
#[test]
fn the_new_fields_are_fixed_size_and_a_metric_row_adds_only_its_bytes() {
    let schema = Schema::new();
    let start = |config: StartConfig| {
        ClientMsg::Request(Request::new(
            5,
            Op::Start {
                graph: "g".to_owned(),
                config,
            },
        ))
        .encode(&schema)
        .expect("encode")
    };
    let default = start(StartConfig::default());
    let set = start(StartConfig {
        node_metrics: true,
        overhead_window: u32::MAX,
        ..StartConfig::default()
    });
    assert_eq!(set.len(), default.len());

    let answer = |metrics: Vec<MetricRow>| {
        ServerMsg::Response(Response {
            id: 1,
            result: Ok(Reply::Inspection(Inspection::Telemetry(TelemetryInfo {
                run: 1,
                level: TelemetryLevel::Basic,
                metrics,
                ..TelemetryInfo::default()
            }))),
        })
        .encode(&schema)
        .expect("encode")
    };
    let row = MetricRow::new("work", "seen", "count", 3, 1, 3);
    let none = answer(Vec::new());
    let one = answer(vec![row.clone()]);
    assert_eq!(one.len() - none.len(), row.wire_len().expect("length"));
}

/// The size a host fills a telemetry answer to is exact: the answer without its metric rows, plus
/// each row's own length, is the answer's size on the wire.
#[test]
fn telemetry_answer_len_plus_each_metric_row_is_the_answer_on_the_wire() {
    let schema = Schema::new();
    let info = TelemetryInfo {
        run: 2,
        level: TelemetryLevel::Trace,
        rows: vec![TelemetryRow {
            step: 1,
            nodes: vec!["a".to_owned(), "b".to_owned()],
            ..TelemetryRow::default()
        }],
        metrics: vec![
            MetricRow::new("a", "seen", "count", u64::MAX, u64::MAX, 7),
            MetricRow::new("b", "span", "ns", 0, 0, 0),
        ],
        metrics_omitted: 5,
        ..TelemetryInfo::default()
    };
    let whole = ServerMsg::Response(Response {
        id: 0,
        result: Ok(Reply::Inspection(Inspection::Telemetry(info.clone()))),
    })
    .encode(&schema)
    .expect("encode")
    .len();
    let rows: usize = info
        .metrics
        .iter()
        .map(|row| row.wire_len().expect("length"))
        .sum();
    assert_eq!(telemetry_answer_len(&info).expect("length") + rows, whole);
}
