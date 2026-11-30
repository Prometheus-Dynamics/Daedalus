//! Listing a host's nodes: the client pages to the end, sends its filter, and turns a host built
//! before the listing into plain words. Against a small server written here.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use daedalus_client::protocol::{
    Capabilities, ClientMsg, ErrorCode, InspectTarget, Inspection, NodeInfo, Op, Reply, Response,
    ServerMsg, ServiceError, ServiceHello,
};
use daedalus_client::{
    Client, ClientError, Endpoint, NodeFilter, Options, PREDATES_NODES, WireError,
};
use daedalus_wire::{DEFAULT_CAP, Schema, read_packet, write_packet};

/// How the server answers `inspect nodes`.
#[derive(Clone, Copy)]
enum Host {
    /// Pages of at most two nodes, by id, as a host does.
    Pages,
    /// As a host built before the target: it can't read the request, and says so by its tag.
    Older,
    /// A page that names its own start as the next, again and again.
    Stuck,
}

const IDS: [&str; 7] = ["a.1", "a.2", "b.1", "b.2", "b.3", "c.1", "c.2"];

fn answer(host: Host, op: &Op) -> Result<Reply, ServiceError> {
    let Op::Inspect {
        target:
            InspectTarget::Nodes {
                plugin,
                prefix,
                after,
                limit,
            },
    } = op
    else {
        panic!("only inspect nodes is sent here: {op:?}");
    };
    assert_eq!(*limit, 0, "the client lets the host size its pages");
    match host {
        // What a host built before target 5 does with it: its decode stops at the tag.
        Host::Older => Err(ServiceError::from_wire(&WireError::BadTag {
            what: "inspect target",
            tag: 5,
        })),
        Host::Stuck => Ok(Reply::Inspection(Inspection::Nodes {
            nodes: Vec::new(),
            next: Some(after.clone().unwrap_or_else(|| "a.1".to_owned())),
        })),
        Host::Pages => {
            assert_eq!(plugin.as_deref(), Some("p"));
            let matching: Vec<&str> = IDS
                .into_iter()
                .filter(|id| {
                    prefix
                        .as_deref()
                        .is_none_or(|prefix| id.starts_with(prefix))
                })
                .filter(|id| after.as_deref().is_none_or(|after| *id > after))
                .collect();
            let page: Vec<NodeInfo> = matching
                .iter()
                .take(2)
                .map(|id| NodeInfo::new(*id))
                .collect();
            let next = (matching.len() > 2).then(|| matching[1].to_owned());
            Ok(Reply::Inspection(Inspection::Nodes { nodes: page, next }))
        }
    }
}

fn serve(host: Host, mut stream: TcpStream, asked: Arc<Mutex<Vec<Option<String>>>>) {
    let mut buf = Vec::new();
    if read_packet(&mut stream, DEFAULT_CAP, &mut buf).is_err() {
        return;
    }
    let hello = ServerMsg::Hello(ServiceHello::server(Capabilities::all_ops()));
    let body = hello.encode(&Schema::new()).unwrap();
    if write_packet(&mut stream, &body, DEFAULT_CAP).is_err() {
        return;
    }
    while read_packet(&mut stream, DEFAULT_CAP, &mut buf).is_ok() {
        let Ok(ClientMsg::Request(request)) = ClientMsg::decode(&buf, &Schema::new()) else {
            return;
        };
        if let Op::Inspect {
            target: InspectTarget::Nodes { after, .. },
        } = &request.op
        {
            asked.lock().unwrap().push(after.clone());
        }
        let response = ServerMsg::Response(Response {
            id: request.id,
            result: answer(host, &request.op),
        });
        let body = response.encode(&Schema::new()).unwrap();
        if write_packet(&mut stream, &body, DEFAULT_CAP).is_err() {
            return;
        }
    }
}

/// A client of a server that answers as `host` does, and the `after` of each page it was asked.
fn connect(host: Host) -> (Client, Arc<Mutex<Vec<Option<String>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let served = Arc::clone(&asked);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let served = Arc::clone(&served);
            thread::spawn(move || serve(host, stream, served));
        }
    });
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (client, asked)
}

fn ids(nodes: &[NodeInfo]) -> Vec<&str> {
    nodes.iter().map(|node| node.id.as_str()).collect()
}

#[test]
fn the_client_pages_to_the_end_of_the_listing() {
    let (client, asked) = connect(Host::Pages);
    let all = client.nodes(&NodeFilter::all().plugin("p")).unwrap();
    assert_eq!(ids(&all), IDS);
    assert_eq!(
        *asked.lock().unwrap(),
        [None, Some("a.2"), Some("b.2"), Some("c.1")].map(|after| after.map(str::to_owned))
    );
    let b = client
        .nodes(&NodeFilter::all().plugin("p").prefix("b."))
        .unwrap();
    assert_eq!(ids(&b), ["b.1", "b.2", "b.3"]);
    let first = client
        .nodes_page(&NodeFilter::all().plugin("p"), None, 0)
        .unwrap();
    assert_eq!(ids(&first.nodes), ["a.1", "a.2"]);
    assert_eq!(first.next.as_deref(), Some("a.2"));
}

#[test]
fn a_host_built_before_the_listing_is_told_apart_in_words() {
    let (client, _) = connect(Host::Older);
    for result in [
        client.nodes(&NodeFilter::all()).map(drop),
        client.nodes_page(&NodeFilter::all(), None, 0).map(drop),
    ] {
        match result {
            Err(ClientError::Service(error)) => {
                assert_eq!(error.code, ErrorCode::Unsupported);
                assert_eq!(error.message, PREDATES_NODES);
                assert_eq!(
                    error.message,
                    "this host does not list nodes; it predates K11"
                );
            }
            other => panic!("expected the older host's words, got {other:?}"),
        }
    }
}

#[test]
fn a_page_that_does_not_move_on_is_an_error_and_not_a_loop() {
    let (client, asked) = connect(Host::Stuck);
    match client.nodes(&NodeFilter::all()) {
        Err(ClientError::Unexpected { reply, .. }) => assert!(reply.contains("a.1"), "{reply}"),
        other => panic!("expected an unexpected answer, got {other:?}"),
    }
    assert_eq!(asked.lock().unwrap().len(), 2);
}
