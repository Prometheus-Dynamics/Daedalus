//! A stored graph's document says what it needs of a host: the packages its nodes come from, and
//! at what version. A host that lacks one refuses the document when it is put, naming the
//! package, and stores nothing; it does not store it to fail later, at plan time, by node id.
//!
//! The reference here is written by hand, not taken from the code under test: one node, `p.double`,
//! registered as coming from `vision` 1.4.2, and the refusals spelled out as text.

mod listen_support;

use std::sync::Arc;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_graph::{GraphDoc, Requirement};
use daedalus_host::listen::{ListenOptions, ServiceHost};
use daedalus_registry::{
    BodyRecord, Fire, NoCode, NodeDecl, NodeRecord, PortDecl, Provider, SourceAt, TypeRef,
};
use daedalus_types::Scalar;
use daedalus_wire::service::{
    Diagnostic, ErrorCode, InspectTarget, Inspection, ServiceError, Severity,
};
use listen_support::{TestBackend, graph, registry};

static NO_CODE: NoCode = NoCode;

/// The test registry, with `p.double` from `vision` 1.4.2.
fn host() -> Client {
    let mut registry = registry();
    let port = |name| PortDecl::new(name, TypeRef::Key(Scalar::U32.key()));
    let decl: &'static NodeDecl = Box::leak(Box::new(NodeDecl {
        id: "p.double",
        at: SourceAt("listen_requires"),
        label: "",
        summary: "",
        description: "",
        inputs: Box::leak(Box::new([port("in")])),
        outputs: Box::leak(Box::new([port("out")])),
        config: &[],
        fanin: &[],
        fire: Fire::All,
        reusable: false,
        shareable: false,
        conversion: None,
        group: None,
        metrics: &[],
        provider: Provider {
            name: "vision",
            version: "1.4.2",
        },
    }));
    let record: &'static NodeRecord = Box::leak(Box::new(NodeRecord {
        decl,
        body: BodyRecord {
            backend: "t",
            at: SourceAt("listen_requires"),
            needs: &[],
            state: None,
            ports: &[],
            memory: &[],
            code: &NO_CODE,
            text: "p.double",
        },
    }));
    registry.register(record).unwrap();
    let host: Arc<ServiceHost> = ServiceHost::builder(registry)
        .backend(Arc::new(TestBackend))
        .options(ListenOptions::default())
        .build();
    let (_listener, addr) = host
        .listen_tcp("127.0.0.1:0".parse().unwrap())
        .expect("listen");
    // The listener keeps the host; the test ends with the process.
    std::mem::forget(host);
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

/// The `p.double` graph, requiring each of `requires`: `(package, version)`.
fn requiring(requires: &[(&str, Option<&str>)]) -> String {
    let mut doc = GraphDoc::parse(&graph("p.double")).unwrap();
    doc.requires = requires
        .iter()
        .map(|(id, version)| Requirement {
            id: id.to_string(),
            version: version.map(str::to_string),
        })
        .collect();
    doc.to_json().unwrap()
}

fn refused(client: &Client, json: &str) -> ServiceError {
    match client.put_graph("g", json) {
        Err(ClientError::Service(error)) => error,
        other => panic!("the document was not refused: {other:?}"),
    }
}

fn unmet(message: &str) -> Diagnostic {
    Diagnostic {
        severity: Severity::Error,
        code: "requires_unmet".to_string(),
        message: message.to_string(),
        node: None,
        port: None,
    }
}

fn stored(client: &Client) -> bool {
    match client.inspect(InspectTarget::Graph("g".to_string())) {
        Ok(Inspection::Graph { .. }) => true,
        Err(ClientError::Service(error)) if error.code == ErrorCode::UnknownGraph => false,
        other => panic!("inspecting the graph: {other:?}"),
    }
}

#[test]
fn a_document_requiring_a_package_the_host_lacks_is_refused_and_not_stored() {
    let client = host();
    let error = refused(&client, &requiring(&[("lidar", None), ("vision", None)]));
    assert_eq!(error.code, ErrorCode::PlanningFailed);
    assert_eq!(
        error.diagnostics,
        [unmet("requires `lidar`, and no node from it is registered")]
    );
    assert!(error.message.contains("`lidar`"), "{}", error.message);
    assert!(!stored(&client));
}

#[test]
fn a_document_requiring_a_version_the_host_cannot_meet_is_refused_and_not_stored() {
    let client = host();
    // A newer minor on the same line, then a newer major: 1.4.2 meets neither.
    let error = refused(&client, &requiring(&[("vision", Some("1.5.0"))]));
    assert_eq!(
        error.diagnostics,
        [unmet("requires `vision` 1.5.0, and the host has 1.4.2")]
    );
    let error = refused(&client, &requiring(&[("vision", Some("2"))]));
    assert_eq!(
        error.diagnostics,
        [unmet("requires `vision` 2, and the host has 1.4.2")]
    );
    assert!(!stored(&client));
}

#[test]
fn a_refused_document_leaves_the_graph_stored_before_it_as_it_was() {
    let client = host();
    client.put_graph("g", &requiring(&[])).unwrap();
    refused(&client, &requiring(&[("lidar", Some("0.1"))]));
    assert!(stored(&client), "a refused put replaced the stored graph");
}

#[test]
fn a_document_the_host_can_meet_is_stored_as_before() {
    let client = host();
    for requires in [
        &[][..],
        &[("vision", None)],
        &[("vision", Some("1.4.2"))],
        &[("vision", Some("1.2"))],
    ] {
        client.put_graph("g", &requiring(requires)).unwrap();
        assert!(stored(&client), "{requires:?}");
    }
}

#[test]
fn the_document_a_host_gives_back_carries_what_the_graph_needs_of_it() {
    let client = host();
    // Put with no `requires`: the host fills it on the way back, from what its nodes come from.
    client.put_graph("g", &requiring(&[])).unwrap();
    let Ok(Inspection::Graph { json, .. }) = client.inspect(InspectTarget::Graph("g".to_string()))
    else {
        panic!("the graph is stored");
    };
    let back = GraphDoc::parse(&json).unwrap();
    assert_eq!(
        back.requires,
        [Requirement {
            id: "vision".to_string(),
            version: Some("1.4.2".to_string()),
        }]
    );
    // And the document given back is one the host accepts again.
    client.put_graph("again", &json).unwrap();
}
