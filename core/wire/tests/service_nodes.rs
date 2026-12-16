//! `inspect nodes`: the request and its pages, what a host built before it answers, and the byte
//! count a host keeps a page under the packet cap with.

use crate::service_support;

use daedalus_wire::WireError;
use daedalus_wire::codec::Writer;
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

/// A node as a host built before titles and port ranges wrote it: its port record ends at the
/// default, and the node's at `ports_only`.
fn node_as_first_sent() -> Vec<u8> {
    let mut out = Writer::new();
    out.record(|out| {
        for text in ["np.old", "", "", "", ""] {
            out.str(text)?;
        }
        out.u8(0); // no plugin
        out.len(0)?; // no backends
        out.len(1)?; // one input
        out.record(|out| {
            out.str("x")?;
            out.str("u32")?;
            out.bool(false);
            for text in ["X", "", ""] {
                out.str(text)?;
            }
            out.u8(0); // no default
            Ok(())
        })?;
        for _ in 0..3 {
            out.len(0)?; // no outputs, configs or metrics
        }
        out.bool(false);
        Ok(())
    })
    .expect("write");
    out.buf
}

/// Titles and port ranges came at the end of their records, so a page from a host built before
/// them reads with none: no title, no limit, no step, not odd. A page with them reads them back.
#[test]
fn a_node_sent_before_titles_and_ranges_reads_with_none() {
    let mut port = nodes::PortInfo::new("x", "u32");
    port.label = "X".to_owned();
    let mut old = NodeInfo::new("np.old");
    old.inputs = vec![port];
    // A page of one node is the empty page with the count made one and the node before `next`.
    let empty = answer(Vec::new(), None);
    let (head, tail) = empty.split_at(empty.len() - 5);
    assert_eq!(tail, [0, 0, 0, 0, 0], "a count of none, then no next");
    let mut body = head.to_vec();
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&node_as_first_sent());
    body.push(0);
    let schema = Schema::new();
    let ServerMsg::Response(read) = ServerMsg::decode(&body, &schema).expect("decode") else {
        panic!("a response");
    };
    let Ok(Reply::Inspection(Inspection::Nodes { nodes, .. })) = read.result else {
        panic!("a page");
    };
    assert_eq!(nodes, vec![old.clone()]);
    // What this version sends of the same node is longer by what it adds, and reads the same.
    assert!(answer(vec![old.clone()], None).len() > body.len());
    let ServerMsg::Response(read) =
        ServerMsg::decode(&answer(vec![node()], None), &schema).expect("decode")
    else {
        panic!("a response");
    };
    let Ok(Reply::Inspection(Inspection::Nodes { nodes, .. })) = read.result else {
        panic!("a page");
    };
    let by = &nodes[0].config[0].fields[0];
    assert_eq!(nodes[0].label, "Scale");
    assert_eq!(
        (&by.min, &by.max, &by.step, by.odd),
        (
            &Some(Lit::Int(1)),
            &Some(Lit::Int(31)),
            &Some(Lit::Int(2)),
            true
        )
    );
    assert_eq!(by.options, ["sgbm", "bm"]);
}

/// A node as a host built with numeric port ranges (min/max/step/odd) but before `options` wrote
/// it: its port record ends at `odd`, which reads as empty `options`.
#[test]
fn a_node_sent_before_port_options_reads_with_empty_options() {
    let mut out = Writer::new();
    out.record(|out| {
        for text in ["np.mid", "", "", "", ""] {
            out.str(text)?;
        }
        out.u8(0); // no plugin
        out.len(0)?; // no backends
        out.len(1)?; // one input
        out.record(|out| {
            out.str("algo")?;
            out.str("string")?;
            out.bool(false);
            for text in ["Algorithm", "", ""] {
                out.str(text)?;
            }
            out.u8(0); // no default
            out.u8(0); // no min
            out.u8(0); // no max
            out.u8(0); // no step
            out.bool(false); // not odd
            Ok(())
        })?;
        for _ in 0..3 {
            out.len(0)?; // no outputs, configs or metrics
        }
        out.bool(false);
        out.str("Mid")?;
        Ok(())
    })
    .expect("write");
    let empty = answer(Vec::new(), None);
    let (head, _tail) = empty.split_at(empty.len() - 5);
    let mut body = head.to_vec();
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&out.buf);
    body.push(0);
    let schema = Schema::new();
    let ServerMsg::Response(read) = ServerMsg::decode(&body, &schema).expect("decode") else {
        panic!("a response");
    };
    let Ok(Reply::Inspection(Inspection::Nodes { nodes, .. })) = read.result else {
        panic!("a page");
    };
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].label, "Mid");
    assert_eq!(nodes[0].inputs[0].name, "algo");
    assert!(nodes[0].inputs[0].options.is_empty());
}
