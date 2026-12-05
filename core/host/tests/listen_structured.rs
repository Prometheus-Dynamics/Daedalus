//! A port of a keyed type whose structure the registry knows crosses the service as that
//! structure, with no codec written for the type: the client sends `{views: [3, 7]}` as a typed
//! struct, the port gets the type's wire form (a `u32` count, then each id as an `i64`), and a take
//! reads an output's wire form back into the struct. A value of another structure is refused in
//! words naming the type and both structures.

mod listen_support;

use std::net::SocketAddr;
use std::sync::Arc;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_host::listen::{ServiceHost, WireCodecs};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_types::{Field, Scalar, TypeExpr, TypeKey};
use daedalus_wire::service::{ErrorCode, StartConfig, StopMode, TypedValue};
use daedalus_wire::{WireType, WireValue};
use listen_support::{TestBackend, graph_typed};

const KEY: &str = "acme:view_ids";

const STRUCTURE: TypeExpr = TypeExpr::Struct(&[Field {
    name: "views",
    ty: TypeExpr::List(&TypeExpr::Scalar(Scalar::Int)),
}]);

/// The support registry, and `t.echo.views`: its bytes in, the same bytes out, on ports of
/// [`KEY`], whose declaration says the type's structure as a loaded plugin's does.
fn registry() -> Registry {
    let mut registry = listen_support::registry();
    let port = |name: &str| {
        let mut port = OwnedPort::new(name, TypeRef::Key(TypeKey::new(KEY)));
        port.expr = Some(STRUCTURE);
        port
    };
    registry
        .register_owned(OwnedDecl::new(
            "t.echo.views",
            "listen test",
            vec![port("in")],
            vec![port("out")],
            OwnedBody {
                backend: "t".to_string(),
                text: "t.echo.views".to_string(),
                code: None,
            },
        ))
        .unwrap();
    registry
}

fn serving() -> (Arc<ServiceHost>, SocketAddr) {
    // A host whose backends read a cell's bytes, as a plugin's do, built as the daemon builds it.
    let host = ServiceHost::builder(registry())
        .backend(Arc::new(TestBackend))
        .codecs(WireCodecs::byte_form())
        .build();
    let (_listener, addr) = host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    (host, addr)
}

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

fn structure() -> WireType {
    WireType::Struct(vec![(
        "views".to_string(),
        WireType::List(Box::new(WireType::Scalar(Scalar::Int))),
    )])
}

fn views(ids: &[i64]) -> TypedValue {
    TypedValue::new(
        structure(),
        WireValue::Struct(vec![WireValue::List(
            ids.iter().map(|&id| WireValue::I64(id)).collect(),
        )]),
    )
}

fn refusal<T: std::fmt::Debug>(result: Result<T, ClientError>) -> (ErrorCode, String) {
    match result {
        Err(ClientError::Service(error)) => (error.code, error.message),
        other => panic!("expected a service error, got {other:?}"),
    }
}

fn start(client: &Client) -> u64 {
    client
        .put_graph("views", &graph_typed("t.echo.views", KEY))
        .unwrap();
    client.start("views", StartConfig::default()).unwrap()
}

#[test]
fn a_struct_with_a_list_crosses_in_both_directions() {
    let (host, addr) = serving();
    let client = connect(addr);
    let run = start(&client);
    // Short and long: past sixteen bytes the wire form is shared, not held in place.
    for ids in [&[][..], &[3, 7], &[1, -2, i64::MAX, i64::MIN, 0, 42]] {
        client.feed(run, "in", views(ids)).unwrap();
        let summary = client.step(run, 1).unwrap();
        assert_eq!((summary.step_calls, summary.faults), (1, 0), "{ids:?}");
        let taken = client.take(run, "out").unwrap().expect("an output");
        assert_eq!(taken, views(ids), "{ids:?}");
    }
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}

#[test]
fn a_value_of_another_structure_is_refused_in_words() {
    let (host, addr) = serving();
    let client = connect(addr);
    let run = start(&client);
    let list = |item: WireType| WireType::List(Box::new(item));
    let refused = [
        // The list alone, without the struct around it.
        (
            TypedValue::new(
                list(WireType::Scalar(Scalar::Int)),
                WireValue::List(vec![WireValue::I64(3)]),
            ),
            "list<i64>",
        ),
        // Another field name.
        (
            TypedValue::new(
                WireType::Struct(vec![(
                    "view".to_string(),
                    list(WireType::Scalar(Scalar::Int)),
                )]),
                WireValue::Struct(vec![WireValue::List(vec![WireValue::I64(3)])]),
            ),
            "{view: list<i64>}",
        ),
        // Narrower ids.
        (
            TypedValue::new(
                WireType::Struct(vec![(
                    "views".to_string(),
                    list(WireType::Scalar(Scalar::I32)),
                )]),
                WireValue::Struct(vec![WireValue::List(vec![WireValue::I32(3)])]),
            ),
            "{views: list<i32>}",
        ),
    ];
    for (value, sent) in refused {
        let (code, words) = refusal(client.feed(run, "in", value));
        assert_eq!(code, ErrorCode::ValueType);
        assert_eq!(
            words,
            format!(
                "port `in` carries `acme:view_ids`, which travels as {{views: list<i64>}}, not as \
                 {sent}"
            )
        );
    }

    // A value that is not the type it is sent as never leaves the client.
    let wrong = TypedValue::new(
        structure(),
        WireValue::Struct(vec![WireValue::List(vec![
            WireValue::I64(3),
            WireValue::String("seven".to_string()),
        ])]),
    );
    assert!(
        matches!(client.feed(run, "in", wrong), Err(ClientError::Wire(_))),
        "refused before it is sent"
    );

    // Nothing was fed: the run has nothing to step.
    let summary = client.step(run, 1).unwrap();
    assert_eq!(summary.step_calls, 0);
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
}
