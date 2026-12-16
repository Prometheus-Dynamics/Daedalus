//! A host port whose type refuses a copy. The service feeds and takes a run's ports over its
//! wire, which copies the value, so a run that carries one is refused at start, in the planner's
//! words.

mod listen_support;

use std::sync::Arc;
use std::thread;

use daedalus_host::listen::{ListenOptions, ServiceHost};
use daedalus_types::TypeKey;
use daedalus_wire::service::{
    ClientMsg, ErrorCode, Op, Reply, Request, ServerMsg, ServiceHello, StartConfig,
};
use daedalus_wire::{DEFAULT_CAP, Schema, read_packet, write_packet};
use listen_support::{FakeLoader, TestBackend, graph, registry};

/// One stdio session: a request, then its answer.
fn ask(
    host: &Arc<ServiceHost>,
    ops: Vec<Op>,
) -> Vec<Result<Reply, daedalus_wire::service::ServiceError>> {
    let (host_reads, mut writes) = std::io::pipe().unwrap();
    let (mut reads, host_writes) = std::io::pipe().unwrap();
    let serving = Arc::clone(host);
    thread::spawn(move || serving.serve_stream(host_reads, host_writes));
    let mut buf = Vec::new();
    let mut send = |message: ClientMsg| -> ServerMsg {
        let body = message.encode(&Schema::new()).unwrap();
        write_packet(&mut writes, &body, DEFAULT_CAP).unwrap();
        read_packet(&mut reads, DEFAULT_CAP, &mut buf).unwrap();
        ServerMsg::decode(&buf, &Schema::new()).unwrap()
    };
    assert!(matches!(
        send(ClientMsg::Hello(ServiceHello::client())),
        ServerMsg::Hello(_)
    ));
    let mut answers = Vec::new();
    for (id, op) in ops.into_iter().enumerate() {
        match send(ClientMsg::Request(Request::new(id as u64 + 1, op))) {
            ServerMsg::Response(response) => answers.push(response.result),
            other => panic!("expected a response, got {other:?}"),
        }
    }
    answers
}

/// A host whose registry refuses copies of `u32`, the type of the graph's ports.
fn refusing_host() -> Arc<ServiceHost> {
    let mut registry = registry();
    registry
        .refuse_copy(TypeKey::shared("u32").unwrap())
        .unwrap();
    ServiceHost::builder(registry)
        .backend(Arc::new(TestBackend))
        .plugins(Box::new(FakeLoader))
        .options(ListenOptions::default())
        .build()
}

#[test]
fn a_run_with_a_port_of_a_refused_type_is_refused_at_start() {
    let host = refusing_host();
    let answers = ask(
        &host,
        vec![
            Op::PutGraph {
                name: "g".to_string(),
                json: graph("t.double"),
            },
            Op::Start {
                graph: "g".to_string(),
                config: StartConfig::default(),
            },
        ],
    );
    let refused = answers[1].as_ref().unwrap_err();
    assert_eq!(refused.code, ErrorCode::Unsupported);
    assert_eq!(
        refused.message,
        "`u32` refuses a copy: the host port `in` is fed or taken over the service wire, which copies it"
    );
}
