//! A start that asks for `auto_step`, against a host built before it. Such a host reads the start
//! without the flag and the run never steps, so the client refuses the start in words and sends
//! nothing. Against a small server written here.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;

use daedalus_client::protocol::{
    Capabilities, ClientMsg, ErrorCode, OpKind, Reply, Response, ServerMsg, ServiceHello,
    StartConfig,
};
use daedalus_client::{Client, ClientError, Endpoint, Options, PREDATES_AUTO_STEP};
use daedalus_wire::{DEFAULT_CAP, Schema, read_packet, write_packet};

/// Answers every request as a started run, and counts the requests.
fn serve(ops: Vec<OpKind>, mut stream: TcpStream, requests: Arc<AtomicU32>) {
    let mut buf = Vec::new();
    if read_packet(&mut stream, DEFAULT_CAP, &mut buf).is_err() {
        return;
    }
    let capabilities = Capabilities {
        ops,
        ..Capabilities::default()
    };
    let hello = ServerMsg::Hello(ServiceHello::server(capabilities));
    let body = hello.encode(&Schema::new()).unwrap();
    if write_packet(&mut stream, &body, DEFAULT_CAP).is_err() {
        return;
    }
    while read_packet(&mut stream, DEFAULT_CAP, &mut buf).is_ok() {
        let Ok(ClientMsg::Request(request)) = ClientMsg::decode(&buf, &Schema::new()) else {
            return;
        };
        requests.fetch_add(1, Ordering::SeqCst);
        let response = ServerMsg::Response(Response {
            id: request.id,
            result: Ok(Reply::Started { run: 7 }),
        });
        let body = response.encode(&Schema::new()).unwrap();
        if write_packet(&mut stream, &body, DEFAULT_CAP).is_err() {
            return;
        }
    }
}

/// A client of a server whose hello lists `ops`, and how many requests the server was sent.
fn connect(ops: Vec<OpKind>) -> (Client, Arc<AtomicU32>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&requests);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (ops, counted) = (ops.clone(), Arc::clone(&counted));
            thread::spawn(move || serve(ops, stream, counted));
        }
    });
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (client, requests)
}

fn auto() -> StartConfig {
    StartConfig {
        auto_step: true,
        ..StartConfig::default()
    }
}

#[test]
fn a_host_built_before_auto_step_is_told_apart_in_words_and_sent_nothing() {
    let older: Vec<OpKind> = OpKind::ALL
        .iter()
        .copied()
        .filter(|op| *op != OpKind::Peek)
        .collect();
    let (client, requests) = connect(older);
    match client.start("g", auto()) {
        Err(ClientError::Service(error)) => {
            assert_eq!(error.code, ErrorCode::Unsupported);
            assert_eq!(error.message, PREDATES_AUTO_STEP);
            assert_eq!(
                error.message,
                "this host does not step a run by itself; it predates auto_step"
            );
        }
        other => panic!("expected the older host's words, got {other:?}"),
    }
    assert_eq!(requests.load(Ordering::SeqCst), 0, "nothing was sent");
    // A start that steps by request is the older host's own, and goes through.
    assert_eq!(client.start("g", StartConfig::default()).unwrap(), 7);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[test]
fn a_host_that_serves_peek_is_sent_the_start() {
    let (client, requests) = connect(OpKind::ALL.to_vec());
    assert_eq!(client.start("g", auto()).unwrap(), 7);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}
