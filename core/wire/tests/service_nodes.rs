//! `inspect nodes`: the request and its pages, what a host built before it answers, and the byte
//! count a host keeps a page under the packet cap with.

use crate::service_support;

use daedalus_wire::WireError;
use daedalus_wire::service::{
    ClientMsg, ClientMsgRef, ErrorCode, InspectTarget, Inspection, Lit, NodeInfo, Op, OpKind,
    OpRef, Reply, Request, Response, ServerMsg, ServiceError, nodes, nodes_answer_len,
};
use daedalus_wire::{MAX_DEPTH, Schema};
use service_support::node;

fn nodes_request() -> Op {
    Op::Inspect {
        target: InspectTarget::Nodes {
            plugin: None,
            prefix: Some("np.".to_owned()),
            after: Some("np.a".to_owned()),
            limit: 3,
        },
    }
}

/// `inspect nodes` is inspect target 5, added after the first version. A host built before it has
/// targets 0 to 4, so its decode refuses the request as a target it doesn't have: the answer is
/// `invalid_request: unknown inspect target tag 5`, under the request's id, and the session goes
/// on. This side refuses a target past its own last the same way.
#[test]
fn an_inspect_of_nodes_sent_to_a_host_built_before_it_is_refused_by_its_tag() {
    let schema = Schema::new();
    let body = ClientMsg::Request(Request::new(41, nodes_request()))
        .encode(&schema)
        .expect("encode");
    // The kind, the id, the session `default`, the op, then the target's tag.
    let at = 1 + 8 + 4 + "default".len() + 1;
    assert_eq!(body[at - 1], OpKind::Inspect as u8);
    assert_eq!(body[at], 5);
    let mut older = body.clone();
    older[at] = 6;
    let refused = ClientMsg::decode(&older, &schema).expect_err("a target the host doesn't have");
    assert_eq!(
        refused,
        WireError::BadTag {
            what: "inspect target",
            tag: 6
        }
    );
    // A host reads every request in place first: the same refusal.
    assert_eq!(
        ClientMsg::decode_ref(&older, &schema).expect_err("in place too"),
        refused
    );
    assert_eq!(ClientMsg::request_id(&body), Some(41));
    let error = ServiceError::from_wire(&WireError::BadTag {
        what: "inspect target",
        tag: 5,
    });
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert_eq!(error.message, "unknown inspect target tag 5");
    // This side reads it, in place as owned.
    let Ok(ClientMsgRef::Request(read)) = ClientMsg::decode_ref(&body, &schema) else {
        panic!("a request");
    };
    assert_eq!(read.op, OpRef::Owned(nodes_request()));
    assert_eq!(read.to_owned().op.target(), "nodes:np.a");
}

fn answer(nodes: Vec<NodeInfo>, next: Option<&str>) -> Vec<u8> {
    ServerMsg::Response(Response {
        id: u64::MAX,
        result: Ok(Reply::Inspection(Inspection::Nodes {
            nodes,
            next: next.map(str::to_owned),
        })),
    })
    .encode(&Schema::new())
    .expect("encode")
}

#[test]
fn a_nodes_answer_is_its_envelope_and_its_nodes_to_the_byte() {
    let mut long = NodeInfo::new("np.long");
    long.description = "x".repeat(70_000);
    let samples = [node(), NodeInfo::new("np.bare"), long];
    for next in [None, Some("np.long"), Some("")] {
        assert_eq!(answer(Vec::new(), next).len(), nodes_answer_len(0, next));
        for count in 1..=samples.len() {
            let page = samples[..count].to_vec();
            let bytes: usize = page.iter().map(|n| n.wire_len().expect("len")).sum();
            assert_eq!(answer(page, next).len(), nodes_answer_len(bytes, next));
        }
    }
}

#[test]
fn a_page_round_trips_and_a_constant_nested_past_the_bound_is_refused() {
    let schema = Schema::new();
    let body = answer(vec![node(), node()], Some("np.dressed"));
    let ServerMsg::Response(read) = ServerMsg::decode(&body, &schema).expect("decode") else {
        panic!("a response");
    };
    let Ok(Reply::Inspection(Inspection::Nodes { nodes, next })) = read.result else {
        panic!("a page");
    };
    assert_eq!(nodes, vec![node(), node()]);
    assert_eq!(next.as_deref(), Some("np.dressed"));
    assert_eq!(Lit::Float(f64::NAN), Lit::Float(f64::NAN), "equal by bits");
    assert_ne!(Lit::Float(0.0), Lit::Float(-0.0));

    let mut deep = Lit::Unit;
    for _ in 0..=MAX_DEPTH {
        deep = Lit::List(vec![deep]);
    }
    let mut port = nodes::PortInfo::new("x", "u32");
    port.default = Some(deep);
    let mut info = NodeInfo::new("np.deep");
    info.inputs = vec![port];
    let refused = ServerMsg::decode(&answer(vec![info], None), &schema).expect_err("too deep");
    assert_eq!(refused, WireError::TooDeep);
}
