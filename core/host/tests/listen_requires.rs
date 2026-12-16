//! A stored graph's document says what it needs of a host: the packages its nodes come from, and
//! at what version. A host that lacks one refuses the document when it is put, naming the
//! package, and stores nothing; it does not store it to fail later, at plan time, by node id.
//!
//! The reference here is written by hand, not taken from the code under test: one node, `p.double`,
//! registered as coming from `vision` 1.4.2, and the refusals spelled out as text.

mod listen_support;

use std::sync::Arc;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_graph::{GraphDoc, Lit, Requirement};
use daedalus_host::listen::{ListenOptions, ServiceHost};
use daedalus_registry::{
    BodyRecord, Fire, NoCode, NodeDecl, NodeRecord, PortDecl, Provider, SourceAt, TypeRef,
};
use daedalus_types::{Literal, Scalar};
use daedalus_wire::service::{
    Diagnostic, ErrorCode, InspectTarget, Inspection, ServiceError, Severity,
};
use listen_support::{TestBackend, graph, registry};

static NO_CODE: NoCode = NoCode;

/// The test registry, with `p.double` from `vision` 1.4.2. Its optional input `by` takes at most
/// 1000.
fn host() -> Client {
    let mut registry = registry();
    let port = |name| PortDecl::new(name, TypeRef::Key(Scalar::U32.key()));
    let mut by = port("by");
    by.optional = true;
    by.rule.max = Some(Literal::Int(1000));
    let decl: &'static NodeDecl = Box::leak(Box::new(NodeDecl {
        id: "p.double",
        at: SourceAt("listen_requires"),
        label: "",
        summary: "",
        description: "",
        inputs: Box::leak(Box::new([port("in"), by])),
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

/// The `p.double` graph with `by` given as `value`.
fn by(value: i64) -> String {
    let mut doc = GraphDoc::parse(&requiring(&[])).unwrap();
    doc.graph.nodes[1]
        .consts
        .insert("by".to_string(), Lit::Int(value));
    doc.to_json().unwrap()
}

/// The value of `by` in the graph stored as `name`, or the code it is refused with.
fn stored_by(client: &Client, name: &str) -> Result<Option<Lit>, ErrorCode> {
    match client.inspect(InspectTarget::Graph(name.to_string())) {
        Ok(Inspection::Graph { json, .. }) => {
            let doc = GraphDoc::parse(&json).unwrap();
            Ok(doc.graph.nodes[1].consts.get("by").cloned())
        }
        Err(ClientError::Service(error)) => Err(error.code),
        other => panic!("not a graph: {other:?}"),
    }
}

#[test]
fn a_graph_with_an_error_is_not_stored_and_what_was_stored_stays() {
    let client = host();
    client.put_graph("g", &by(5)).unwrap();
    // The same name with a constant past its port's limit: refused with the planner's words,
    // and the graph stored before is the one still there.
    let error = refused(&client, &by(5000));
    assert_eq!(error.code, ErrorCode::PlanningFailed);
    let broken = "const `work.by` was refused: node `p.double` port `by`: 5000 breaks max 1000";
    assert_eq!(error.message, format!("graph `g` was not stored: {broken}"));
    assert_eq!(
        error
            .diagnostics
            .iter()
            .map(|found| (found.severity, &found.code[..]))
            .collect::<Vec<_>>(),
        [(Severity::Error, "const_rule_broken")]
    );
    assert_eq!(stored_by(&client, "g"), Ok(Some(Lit::Int(5))));
    // A new name with an error is not stored at all.
    match client.put_graph("fresh", &by(5000)) {
        Err(ClientError::Service(error)) => assert_eq!(error.code, ErrorCode::PlanningFailed),
        other => panic!("stored: {other:?}"),
    }
    assert_eq!(stored_by(&client, "fresh"), Err(ErrorCode::UnknownGraph));
    // A patch that breaks the limit is refused the same way and changes nothing.
    let patch = r#"{"version":1,"ops":[{"type":"set_const","node":{"index":1},"port":"by","value":{"type":"int","value":5000}}]}"#;
    match client.patch_graph("g", patch) {
        Err(ClientError::Service(error)) => {
            assert_eq!(error.code, ErrorCode::PlanningFailed);
            assert_eq!(error.message, format!("graph `g` was not stored: {broken}"));
        }
        other => panic!("patched: {other:?}"),
    }
    assert_eq!(stored_by(&client, "g"), Ok(Some(Lit::Int(5))));
    // Within the limit, both store.
    client.put_graph("g", &by(1000)).unwrap();
    assert_eq!(stored_by(&client, "g"), Ok(Some(Lit::Int(1000))));
    // A node the host has no declaration of yet is the host's state, not the graph's fault: the
    // graph is stored, answered with `node_missing`, and checked again when it is planned.
    let found = client.put_graph("later", &graph("p.later")).unwrap();
    assert_eq!(
        found
            .iter()
            .map(|found| (found.severity, &found.code[..]))
            .collect::<Vec<_>>(),
        [(Severity::Error, "node_missing")]
    );
    assert_eq!(stored_by(&client, "later"), Ok(None));
}

#[test]
fn stopped_graph_inspect_preserves_groups_and_doc_metadata() {
    use std::collections::BTreeMap;

    use daedalus_graph::{
        EdgeDoc, EdgePolicyDoc, GraphBody, GroupDoc, NodeDoc, NodeKindDoc, PortRefDoc,
        StageConstDoc, StagePolicyDoc, StagePortDoc,
    };
    use daedalus_wire::service::{StartConfig, StopMode};

    let client = host();

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.label = Some("io".to_string());
    bridge
        .port_types
        .insert("in".to_string(), "u32".to_string());
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());

    let mut group_node = NodeDoc::new("g.double_once");
    group_node.kind = NodeKindDoc::Group;
    group_node.label = Some("pipeline".to_string());

    let group = GroupDoc {
        id: "g.double_once".to_string(),
        stages: BTreeMap::from([("a".to_string(), "p.double".to_string())]),
        connects: Vec::new(),
        inputs: BTreeMap::from([
            (
                "in".to_string(),
                vec![StagePortDoc {
                    stage: "a".to_string(),
                    port: "in".to_string(),
                }],
            ),
            (
                "by".to_string(),
                vec![StagePortDoc {
                    stage: "a".to_string(),
                    port: "by".to_string(),
                }],
            ),
        ]),
        outputs: BTreeMap::from([(
            "out".to_string(),
            StagePortDoc {
                stage: "a".to_string(),
                port: "out".to_string(),
            },
        )]),
        consts: Vec::new(),
        metadata: BTreeMap::from([(
            "a".to_string(),
            BTreeMap::from([("exposed_param".to_string(), Lit::Str("gain".to_string()))]),
        )]),
        edge_policies: Vec::new(),
    };
    let pair_group = GroupDoc {
        id: "g.double_twice".to_string(),
        stages: BTreeMap::from([
            ("a".to_string(), "p.double".to_string()),
            ("b".to_string(), "p.double".to_string()),
        ]),
        connects: vec![(
            StagePortDoc {
                stage: "a".to_string(),
                port: "out".to_string(),
            },
            StagePortDoc {
                stage: "b".to_string(),
                port: "in".to_string(),
            },
        )],
        inputs: BTreeMap::from([(
            "in".to_string(),
            vec![StagePortDoc {
                stage: "a".to_string(),
                port: "in".to_string(),
            }],
        )]),
        outputs: BTreeMap::from([(
            "out".to_string(),
            StagePortDoc {
                stage: "b".to_string(),
                port: "out".to_string(),
            },
        )]),
        consts: vec![StageConstDoc {
            at: StagePortDoc {
                stage: "a".to_string(),
                port: "by".to_string(),
            },
            value: Lit::Int(2),
        }],
        metadata: BTreeMap::from([(
            "a".to_string(),
            BTreeMap::from([("exposed_param".to_string(), Lit::Str("gain".to_string()))]),
        )]),
        edge_policies: vec![StagePolicyDoc {
            at: StagePortDoc {
                stage: "b".to_string(),
                port: "in".to_string(),
            },
            policy: EdgePolicyDoc::LatestOnly,
        }],
    };
    let expected_groups = vec![group, pair_group];

    let body = GraphBody {
        nodes: vec![bridge, group_node],
        edges: vec![
            EdgeDoc {
                from: PortRefDoc {
                    node: 0,
                    port: "in".to_string(),
                },
                to: PortRefDoc {
                    node: 1,
                    port: "in".to_string(),
                },
                policy: EdgePolicyDoc::Fifo,
            },
            EdgeDoc {
                from: PortRefDoc {
                    node: 1,
                    port: "out".to_string(),
                },
                to: PortRefDoc {
                    node: 0,
                    port: "out".to_string(),
                },
                policy: EdgePolicyDoc::Fifo,
            },
        ],
        groups: expected_groups.clone(),
    };

    let mut doc = GraphDoc::new(body);
    doc.metadata.insert(
        "atlas".to_string(),
        serde_json::json!({
            "groups": {
                "g.double_once": {
                    "exposed_params": [{ "stage": "a", "port": "by", "label": "Gain" }]
                }
            }
        }),
    );

    // Round-trip through JSON directly first.
    let json = doc.to_json().unwrap();
    let parsed = GraphDoc::parse(&json).unwrap();
    assert_eq!(parsed.graph.groups, expected_groups);
    assert_eq!(parsed.metadata, doc.metadata);

    // Store with NO active runs (stopped state) and inspect back.
    client.put_graph("grouped", &json).unwrap();
    let Ok(Inspection::Host(host_info)) = client.inspect(InspectTarget::Host) else {
        panic!("expected host inspection");
    };
    assert!(host_info.runs.is_empty(), "no active run");

    let fetch = |name: &str| {
        let Ok(Inspection::Graph { json, .. }) =
            client.inspect(InspectTarget::Graph(name.to_string()))
        else {
            panic!("expected graph inspection for {name}");
        };
        GraphDoc::parse(&json).unwrap()
    };

    let back = fetch("grouped");
    assert_eq!(back.graph.groups, expected_groups);
    assert_eq!(back.metadata, doc.metadata);

    // Patching preserves both GraphBody.groups and GraphDoc.metadata.
    let patch = r#"{"version":1,"ops":[{"type":"set_const","node":{"index":1},"port":"by","value":{"type":"int","value":7}}]}"#;
    client.patch_graph("grouped", patch).unwrap();
    let after_patch = fetch("grouped");
    assert_eq!(after_patch.graph.groups, expected_groups);
    assert_eq!(after_patch.metadata, doc.metadata);
    assert_eq!(
        after_patch.graph.nodes[1].consts.get("by"),
        Some(&Lit::Int(7))
    );

    // Renaming preserves both GraphBody.groups and GraphDoc.metadata.
    client.rename_graph("grouped", "grouped_renamed").unwrap();
    let after_rename = fetch("grouped_renamed");
    assert_eq!(after_rename.graph.groups, expected_groups);
    assert_eq!(after_rename.metadata, doc.metadata);

    // Starting and stopping a run leaves the full stored GraphDoc inspectable in stopped state.
    let run = client
        .start("grouped_renamed", StartConfig::default())
        .unwrap();
    client.stop(run, StopMode::Immediate).unwrap();
    let Ok(Inspection::Host(host_info)) = client.inspect(InspectTarget::Host) else {
        panic!("expected host inspection");
    };
    assert!(host_info.runs.is_empty(), "back to stopped state");
    let after_stop = fetch("grouped_renamed");
    assert_eq!(after_stop.graph.groups, expected_groups);
    assert_eq!(after_stop.metadata, doc.metadata);
}
