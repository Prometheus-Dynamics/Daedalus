//! End-to-end integration tests for the graph architecture overhaul:
//! 1. In-process inter-pipeline channel bus (`pipeline.publish` / `pipeline.subscribe` / `channels.list`)
//!    with zero duplicate compute across running graphs.
//! 2. Built-in nodes (`data.to_json`, `logic.{switch,gate,coalesce,compare}`) + catalog options.
//! 3. Zero-overhead-when-untapped stage taps (`tap`, `tap_read`, `untap`) for both JSON and raster previews.
//! 4. `GraphDoc.metadata` (`node_groups`, `frames`, `reroutes`) preserved verbatim across put -> start -> inspect.

mod listen_arch_support;

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use daedalus_client::protocol::{
    InspectTarget, Inspection, StartConfig, StopMode, TapKind, TypedValue,
};
use daedalus_client::{NodeFilter, WireType, WireValue};
use daedalus_graph::{GraphDoc, Lit, NodeDoc};
use daedalus_host::builtins::ALL_BUILTIN_NODES;
use daedalus_types::Scalar;
use listen_arch_support::{
    bool_val, bridge, doc_json, edge, graph_body, node_with_consts, start_host, u32_val,
};

#[test]
fn inter_pipeline_channel_bus_zero_duplicate_compute_and_channels_list() {
    let (host, calls, listener, client) = start_host();

    // Graph A: host_in("x") -> arch.compute -> daedalus:pipeline.publish(channel="doubled") -> host_out("a_out")
    let graph_a = doc_json(
        vec![
            bridge("bridge_in", &[("x", "u32")]),
            NodeDoc::new("arch.compute"),
            node_with_consts(
                "daedalus:pipeline.publish",
                &[("channel", Lit::Str("doubled".to_owned()))],
            ),
            bridge("bridge_out", &[("a_out", "u32")]),
        ],
        vec![
            edge(0, "x", 1, "in"),
            edge(1, "out", 2, "value"),
            edge(2, "out", 3, "a_out"),
        ],
    );
    assert!(client.put_graph("pipeline_a", &graph_a).unwrap().is_empty());

    // Graph B: daedalus:pipeline.subscribe(pipeline_a.doubled) -> host_out(b_val, b_avail, b_age)
    let graph_b = doc_json(
        vec![
            node_with_consts(
                "daedalus:pipeline.subscribe",
                &[
                    ("source_pipeline", Lit::Str("pipeline_a".to_owned())),
                    ("channel", Lit::Str("doubled".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                ],
            ),
            bridge(
                "bridge_b",
                &[("b_val", "u32"), ("b_avail", "bool"), ("b_age", "f64")],
            ),
        ],
        vec![
            edge(0, "value", 1, "b_val"),
            edge(0, "available", 1, "b_avail"),
            edge(0, "age_ms", 1, "b_age"),
        ],
    );
    assert!(client.put_graph("pipeline_b", &graph_b).unwrap().is_empty());

    // Graph C: subscribes to a missing channel with fallback input
    let graph_c = doc_json(
        vec![
            bridge("bridge_fb_in", &[("fb", "u32")]),
            node_with_consts(
                "daedalus:pipeline.subscribe",
                &[
                    ("source_pipeline", Lit::Str("missing_graph".to_owned())),
                    ("channel", Lit::Str("out".to_owned())),
                    ("max_age_ms", Lit::Int(500)),
                ],
            ),
            bridge(
                "bridge_fb_out",
                &[("c_val", "u32"), ("c_avail", "bool"), ("c_age", "f64")],
            ),
        ],
        vec![
            edge(0, "fb", 1, "fallback"),
            edge(1, "value", 2, "c_val"),
            edge(1, "available", 2, "c_avail"),
            edge(1, "age_ms", 2, "c_age"),
        ],
    );
    assert!(client.put_graph("pipeline_c", &graph_c).unwrap().is_empty());

    let run_a = client.start("pipeline_a", StartConfig::default()).unwrap();
    let run_b = client.start("pipeline_b", StartConfig::default()).unwrap();
    let run_c = client.start("pipeline_c", StartConfig::default()).unwrap();

    // Feed and step Graph A once: compute runs exactly once.
    client.feed(run_a, "x", u32_val(21)).unwrap();
    client.step(run_a, 1).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        client.take(run_a, "a_out").unwrap().unwrap().value,
        WireValue::U32(42)
    );

    // channels.list reports pipeline_a.doubled.
    let channels = client.list_channels().unwrap();
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].graph, "pipeline_a");
    assert_eq!(channels[0].channel, "doubled");
    assert_eq!(channels[0].full_name, "pipeline_a.doubled");
    assert_eq!(channels[0].type_name, "u32");
    assert_eq!(channels[0].seq, 1);
    assert!(channels[0].age_ms >= 0.0);

    // Step Graph B 3 times: reads 42 every time with ZERO recomputation in Graph A.
    for _ in 0..3 {
        client.step(run_b, 1).unwrap();
        assert_eq!(
            client.take(run_b, "b_val").unwrap().unwrap().value,
            WireValue::U32(42)
        );
        assert_eq!(
            client.take(run_b, "b_avail").unwrap().unwrap().value,
            WireValue::Bool(true)
        );
        let WireValue::F64(age) = client.take(run_b, "b_age").unwrap().unwrap().value else {
            panic!("expected f64 age_ms");
        };
        assert!((0.0..5000.0).contains(&age), "unexpected age_ms {age}");
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "subscriber must not trigger duplicate compute"
    );

    // Graph C gets fallback when source channel is absent.
    client.feed(run_c, "fb", u32_val(99)).unwrap();
    client.step(run_c, 1).unwrap();
    assert_eq!(
        client.take(run_c, "c_val").unwrap().unwrap().value,
        WireValue::U32(99)
    );
    assert_eq!(
        client.take(run_c, "c_avail").unwrap().unwrap().value,
        WireValue::Bool(false)
    );
    assert_eq!(
        client.take(run_c, "c_age").unwrap().unwrap().value,
        WireValue::F64(-1.0)
    );

    client.stop(run_a, StopMode::Immediate).unwrap();
    client.stop(run_b, StopMode::Immediate).unwrap();
    client.stop(run_c, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn builtins_catalog_to_json_and_logic_nodes() {
    let (host, _calls, listener, client) = start_host();

    // Verify all 7 built-in nodes appear in inspect_nodes with clean metadata and compare options.
    let listed = client.nodes(&NodeFilter::default()).unwrap();
    for id in ALL_BUILTIN_NODES {
        assert!(
            listed.iter().any(|n| n.id == id),
            "missing builtin node {id} in inspect_nodes"
        );
    }
    let cmp_node = listed
        .iter()
        .find(|n| n.id == "daedalus:logic.compare")
        .expect("compare node");
    let op_port = cmp_node
        .inputs
        .iter()
        .find(|p| p.name == "op")
        .expect("op port");
    assert_eq!(op_port.options, ["eq", "ne", "gt", "ge", "lt", "le"]);

    // 1. daedalus:data.to_json on a structured type (compact + pretty).
    let json_graph = doc_json(
        vec![
            bridge("in_b", &[("x", "u32")]),
            NodeDoc::new("arch.emit_det"),
            node_with_consts("daedalus:data.to_json", &[("pretty", Lit::Bool(false))]),
            node_with_consts("daedalus:data.to_json", &[("pretty", Lit::Bool(true))]),
            bridge("out_b", &[("compact", "string"), ("pretty", "string")]),
        ],
        vec![
            edge(0, "x", 1, "in"),
            edge(1, "out", 2, "value"),
            edge(1, "out", 3, "value"),
            edge(2, "json", 4, "compact"),
            edge(3, "json", 4, "pretty"),
        ],
    );
    client.put_graph("json_g", &json_graph).unwrap();
    let run = client.start("json_g", StartConfig::default()).unwrap();
    client.feed(run, "x", u32_val(7)).unwrap();
    client.step(run, 1).unwrap();
    let WireValue::String(compact) = client.take(run, "compact").unwrap().unwrap().value else {
        panic!("expected string");
    };
    let WireValue::String(pretty) = client.take(run, "pretty").unwrap().unwrap().value else {
        panic!("expected string");
    };
    assert!(pretty.contains('\n'), "pretty json should have newlines");
    let parsed: serde_json::Value = serde_json::from_str(&compact).expect("valid json");
    assert_eq!(parsed["label"], "target");
    assert_eq!(parsed["tags"], serde_json::json!([1, 7]));
    client.stop(run, StopMode::Immediate).unwrap();

    // 2. daedalus:logic.compare (all 6 ops) + switch + gate + coalesce.
    for (op, a, b, expected) in [
        ("eq", 5u32, 5u32, true),
        ("eq", 5, 6, false),
        ("ne", 5, 6, true),
        ("gt", 7, 5, true),
        ("gt", 5, 5, false),
        ("ge", 5, 5, true),
        ("lt", 3, 5, true),
        ("le", 5, 5, true),
    ] {
        let g = doc_json(
            vec![
                bridge("in_b", &[("a", "u32"), ("b", "u32")]),
                node_with_consts("daedalus:logic.compare", &[("op", Lit::Str(op.to_owned()))]),
                bridge("out_b", &[("res", "bool")]),
            ],
            vec![
                edge(0, "a", 1, "a"),
                edge(0, "b", 1, "b"),
                edge(1, "out", 2, "res"),
            ],
        );
        client.put_graph("cmp_g", &g).unwrap();
        let r = client.start("cmp_g", StartConfig::default()).unwrap();
        client.feed(r, "a", u32_val(a)).unwrap();
        client.feed(r, "b", u32_val(b)).unwrap();
        client.step(r, 1).unwrap();
        assert_eq!(
            client.take(r, "res").unwrap().unwrap().value,
            WireValue::Bool(expected),
            "op={op} a={a} b={b}"
        );
        client.stop(r, StopMode::Immediate).unwrap();
    }

    // 3. switch + gate + coalesce wired together.
    let route_graph = doc_json(
        vec![
            bridge(
                "in_b",
                &[
                    ("cond", "bool"),
                    ("t_val", "u32"),
                    ("f_val", "u32"),
                    ("allow", "bool"),
                    ("fb", "u32"),
                ],
            ),
            NodeDoc::new("daedalus:logic.switch"),
            NodeDoc::new("daedalus:logic.gate"),
            NodeDoc::new("daedalus:logic.coalesce"),
            bridge("out_b", &[("chosen", "u32"), ("used_primary", "bool")]),
        ],
        vec![
            edge(0, "cond", 1, "cond"),
            edge(0, "t_val", 1, "when_true"),
            edge(0, "f_val", 1, "when_false"),
            edge(1, "out", 2, "value"),
            edge(0, "allow", 2, "allow"),
            edge(2, "out", 3, "primary"),
            edge(0, "fb", 3, "fallback"),
            edge(3, "out", 4, "chosen"),
            edge(3, "used_primary", 4, "used_primary"),
        ],
    );
    client.put_graph("route_g", &route_graph).unwrap();
    let r = client.start("route_g", StartConfig::default()).unwrap();

    // Case A: cond=true, allow=true -> switch picks 100, gate allows, coalesce uses primary.
    client.feed(r, "cond", bool_val(true)).unwrap();
    client.feed(r, "t_val", u32_val(100)).unwrap();
    client.feed(r, "f_val", u32_val(200)).unwrap();
    client.feed(r, "allow", bool_val(true)).unwrap();
    client.feed(r, "fb", u32_val(999)).unwrap();
    client.step(r, 1).unwrap();
    assert_eq!(
        client.take(r, "chosen").unwrap().unwrap().value,
        WireValue::U32(100)
    );
    assert_eq!(
        client.take(r, "used_primary").unwrap().unwrap().value,
        WireValue::Bool(true)
    );

    // Case B: cond=false, allow=true -> switch picks 200, gate allows, coalesce uses primary.
    client.feed(r, "cond", bool_val(false)).unwrap();
    client.feed(r, "t_val", u32_val(100)).unwrap();
    client.feed(r, "f_val", u32_val(200)).unwrap();
    client.feed(r, "allow", bool_val(true)).unwrap();
    client.feed(r, "fb", u32_val(999)).unwrap();
    client.step(r, 1).unwrap();
    assert_eq!(
        client.take(r, "chosen").unwrap().unwrap().value,
        WireValue::U32(200)
    );
    assert_eq!(
        client.take(r, "used_primary").unwrap().unwrap().value,
        WireValue::Bool(true)
    );

    // Case C: allow=false -> gate skips primary, coalesce picks fallback 999 with used_primary=false.
    client.feed(r, "cond", bool_val(true)).unwrap();
    client.feed(r, "t_val", u32_val(100)).unwrap();
    client.feed(r, "f_val", u32_val(200)).unwrap();
    client.feed(r, "allow", bool_val(false)).unwrap();
    client.feed(r, "fb", u32_val(999)).unwrap();
    client.step(r, 1).unwrap();
    assert_eq!(
        client.take(r, "chosen").unwrap().unwrap().value,
        WireValue::U32(999)
    );
    assert_eq!(
        client.take(r, "used_primary").unwrap().unwrap().value,
        WireValue::Bool(false)
    );

    client.stop(r, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn stage_tap_live_json_and_preview_and_untap() {
    let (host, _calls, listener, client) = start_host();

    // Two-stage numeric pipeline: bridge_in -> node 1 (compute x2) -> node 2 (compute x2) -> bridge_out
    let g = doc_json(
        vec![
            bridge("in_b", &[("x", "u32")]),
            NodeDoc::new("arch.compute"),
            NodeDoc::new("arch.compute"),
            bridge("out_b", &[("y", "u32")]),
        ],
        vec![
            edge(0, "x", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "y"),
        ],
    );
    client.put_graph("tap_g", &g).unwrap();
    let run = client.start("tap_g", StartConfig::default()).unwrap();

    // Untapped: stepping produces no tap capture.
    client.feed(run, "x", u32_val(5)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(
        client.take(run, "y").unwrap().unwrap().value,
        WireValue::U32(20)
    );
    assert!(client.tap_read(run, 1, "out").unwrap().is_none());

    // Attach tap to intermediate node 1 ("out"): sees 7*2 = 14 while final output is 28.
    client.tap(run, 1, "out").unwrap();
    client.feed(run, "x", u32_val(7)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(
        client.take(run, "y").unwrap().unwrap().value,
        WireValue::U32(28)
    );
    let sample = client
        .tap_read(run, 1, "out")
        .unwrap()
        .expect("captured intermediate sample");
    assert_eq!(sample.kind, TapKind::Json);
    assert_eq!(sample.seq, 1);
    assert!(sample.timestamp_ns > 0);
    assert_eq!(sample.value_json.as_deref(), Some("14"));

    // Detach tap: clears buffer and stops capturing.
    client.untap(run, 1, "out").unwrap();
    client.feed(run, "x", u32_val(9)).unwrap();
    client.step(run, 1).unwrap();
    assert!(client.tap_read(run, 1, "out").unwrap().is_none());
    client.stop(run, StopMode::Immediate).unwrap();

    // Raster buffer preview tap: node 1 emits 2x2 RGBA struct -> node 2 passes through -> bridge_out.
    let raster_g = doc_json(
        vec![
            bridge("in_b", &[("seed", "u32")]),
            NodeDoc::new("arch.emit_raster"),
            NodeDoc::new("arch.pass_raster"),
            bridge("out_b", &[("buf", "arch.raster")]),
        ],
        vec![
            edge(0, "seed", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "buf"),
        ],
    );
    client.put_graph("raster_g", &raster_g).unwrap();
    let run_r = client.start("raster_g", StartConfig::default()).unwrap();
    client.tap(run_r, 1, "out").unwrap();
    client.feed(run_r, "seed", u32_val(128)).unwrap();
    client.step(run_r, 1).unwrap();
    let preview = client
        .tap_read(run_r, 1, "out")
        .unwrap()
        .expect("captured raster preview");
    assert_eq!(preview.kind, TapKind::Preview);
    assert_eq!(preview.kind.as_str(), "image");
    assert_eq!(preview.mime.as_deref(), Some("image/png"));
    assert_eq!(preview.width, 2);
    assert_eq!(preview.height, 2);
    assert_eq!(preview.seq, 1);
    let b64 = preview.data_b64.as_deref().expect("base64 png");
    // Standard PNG signature 89 50 4E 47 0D 0A 1A 0A encodes to "iVBORw0KGgo" in base64.
    assert!(
        b64.starts_with("iVBORw0KGgo"),
        "expected PNG header in base64, got {b64}"
    );
    client.untap(run_r, 1, "out").unwrap();
    client.stop(run_r, StopMode::Immediate).unwrap();

    host.shutdown();
    listener.join();
}

#[test]
fn graph_doc_metadata_survives_put_start_running_and_inspect() {
    let (host, _calls, listener, client) = start_host();

    let mut metadata = BTreeMap::new();
    metadata.insert(
        "node_groups".to_owned(),
        serde_json::json!([{"id": "g1", "title": "Preprocess", "nodes": [1]}]),
    );
    metadata.insert(
        "frames".to_owned(),
        serde_json::json!([{"id": "f1", "x": 10, "y": 20, "w": 300, "h": 200}]),
    );
    metadata.insert(
        "reroutes".to_owned(),
        serde_json::json!([{"id": "r1", "edge": 0, "x": 150, "y": 90}]),
    );

    let mut doc = GraphDoc::new(graph_body(
        vec![
            bridge("in_b", &[("x", "u32")]),
            NodeDoc::new("arch.compute"),
            bridge("out_b", &[("y", "u32")]),
        ],
        vec![edge(0, "x", 1, "in"), edge(1, "out", 2, "y")],
    ));
    doc.metadata = metadata.clone();
    let json = doc.to_json().expect("doc json");

    client.put_graph("meta_graph", &json).unwrap();
    let run = client
        .start(
            "meta_graph",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    // Inspect while actively running.
    let Inspection::Graph {
        json: active_json, ..
    } = client
        .inspect(InspectTarget::Graph("meta_graph".to_owned()))
        .unwrap()
    else {
        panic!("expected graph inspection");
    };
    let active_doc = GraphDoc::parse(&active_json).expect("parse active doc");
    assert_eq!(active_doc.metadata, metadata);

    // Stop and inspect again.
    client.stop(run, StopMode::Immediate).unwrap();
    let Inspection::Graph {
        json: stopped_json, ..
    } = client
        .inspect(InspectTarget::Graph("meta_graph".to_owned()))
        .unwrap()
    else {
        panic!("expected graph inspection");
    };
    let stopped_doc = GraphDoc::parse(&stopped_json).expect("parse stopped doc");
    assert_eq!(stopped_doc.metadata, metadata);

    host.shutdown();
    listener.join();
}

#[test]
fn topic_pub_sub_peer_bridge_and_read_push_channel() {
    let (host, _calls, listener, client) = start_host();

    // Publish with bare topic ("detections" -> "vision.cam.detections") and verbatim topic ("nav/pose").
    let pub_g = doc_json(
        vec![
            bridge("in_b", &[("x", "u32")]),
            NodeDoc::new("arch.compute"),
            node_with_consts(
                "bus.publish",
                &[("topic", Lit::Str("detections".to_owned()))],
            ),
            node_with_consts("bus.publish", &[("topic", Lit::Str("nav/pose".to_owned()))]),
            bridge("out_b", &[("y", "u32")]),
        ],
        vec![
            edge(0, "x", 1, "in"),
            edge(1, "out", 2, "value"),
            edge(2, "out", 3, "value"),
            edge(3, "out", 4, "y"),
        ],
    );
    assert!(client.put_graph("cam", &pub_g).unwrap().is_empty());

    // Subscribe to local prefixed topic AND remote peer topic ("raze-2|nav/pose").
    let sub_g = doc_json(
        vec![
            node_with_consts(
                "bus.subscribe",
                &[
                    ("topic", Lit::Str("vision.cam.detections".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                ],
            ),
            node_with_consts(
                "bus.subscribe",
                &[
                    ("topic", Lit::Str("nav/pose".to_owned())),
                    ("peer", Lit::Str("raze-2".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                ],
            ),
            bridge(
                "out_b",
                &[
                    ("local_val", "u32"),
                    ("local_avail", "bool"),
                    ("peer_val", "u32"),
                    ("peer_avail", "bool"),
                ],
            ),
        ],
        vec![
            edge(0, "value", 2, "local_val"),
            edge(0, "available", 2, "local_avail"),
            edge(1, "value", 2, "peer_val"),
            edge(1, "available", 2, "peer_avail"),
        ],
    );
    let diags = client.put_graph("consumer", &sub_g).unwrap();
    assert!(
        diags
            .iter()
            .all(|d| d.severity != daedalus_client::protocol::Severity::Error),
        "{diags:?}"
    );

    let run_pub = client.start("cam", StartConfig::default()).unwrap();
    let run_sub = client.start("consumer", StartConfig::default()).unwrap();

    client.feed(run_pub, "x", u32_val(21)).unwrap();
    client.step(run_pub, 1).unwrap();
    assert_eq!(
        client.take(run_pub, "y").unwrap().unwrap().value,
        WireValue::U32(42)
    );

    // ReadChannel exposes locally published value (seq, timestamp_ns, type_expr, json, bytes).
    let sample = client
        .read_channel("vision.cam.detections", "")
        .unwrap()
        .expect("published local sample");
    assert_eq!(sample.topic, "vision.cam.detections");
    assert_eq!(sample.peer, "");
    assert_eq!(sample.seq, 1);
    assert!(sample.timestamp_ns > 0);
    assert_eq!(sample.type_expr, "u32");
    assert_eq!(sample.json.as_deref(), Some("42"));
    assert_eq!(sample.bytes, 42u32.to_le_bytes());

    // PushChannel injects a remote peer topic into the bus for peer-scoped subscribers.
    client
        .push_channel("nav/pose", "raze-2", "u32", u32_val(777))
        .unwrap();

    let list = client.list_channels().unwrap();
    assert!(
        list.iter().any(|c| c.topic == "vision.cam.detections"
            && c.peer.is_empty()
            && c.type_expr == "u32"),
        "{list:?}"
    );
    assert!(
        list.iter().any(|c| c.topic == "nav/pose"
            && c.peer == "raze-2"
            && c.full_name == "raze-2|nav/pose"),
        "{list:?}"
    );

    client.step(run_sub, 1).unwrap();
    assert_eq!(
        client.take(run_sub, "local_val").unwrap().unwrap().value,
        WireValue::U32(42)
    );
    assert_eq!(
        client.take(run_sub, "local_avail").unwrap().unwrap().value,
        WireValue::Bool(true)
    );
    assert_eq!(
        client.take(run_sub, "peer_val").unwrap().unwrap().value,
        WireValue::U32(777)
    );
    assert_eq!(
        client.take(run_sub, "peer_avail").unwrap().unwrap().value,
        WireValue::Bool(true)
    );

    client.stop(run_pub, StopMode::Immediate).unwrap();
    client.stop(run_sub, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn data_to_json_accepts_every_type_without_refusal() {
    let (host, _calls, listener, client) = start_host();

    let g = doc_json(
        vec![
            bridge(
                "in_b",
                &[
                    ("b", "bool"),
                    ("f", "f64"),
                    ("s", "string"),
                    ("raw", "bytes"),
                    ("u", "unit"),
                    ("seed", "u32"),
                ],
            ),
            NodeDoc::new("arch.emit_det"),
            NodeDoc::new("daedalus:data.to_json"),
            NodeDoc::new("daedalus:data.to_json"),
            NodeDoc::new("daedalus:data.to_json"),
            NodeDoc::new("daedalus:data.to_json"),
            NodeDoc::new("daedalus:data.to_json"),
            NodeDoc::new("daedalus:data.to_json"),
            bridge(
                "out_b",
                &[
                    ("jb", "string"),
                    ("jf", "string"),
                    ("js", "string"),
                    ("jraw", "string"),
                    ("ju", "string"),
                    ("jdet", "string"),
                ],
            ),
        ],
        vec![
            edge(0, "seed", 1, "in"),
            edge(0, "b", 2, "value"),
            edge(0, "f", 3, "value"),
            edge(0, "s", 4, "value"),
            edge(0, "raw", 5, "value"),
            edge(0, "u", 6, "value"),
            edge(1, "out", 7, "value"),
            edge(2, "json", 8, "jb"),
            edge(3, "json", 8, "jf"),
            edge(4, "json", 8, "js"),
            edge(5, "json", 8, "jraw"),
            edge(6, "json", 8, "ju"),
            edge(7, "json", 8, "jdet"),
        ],
    );
    assert!(client.put_graph("all_json", &g).unwrap().is_empty());
    let run = client.start("all_json", StartConfig::default()).unwrap();

    client.feed(run, "b", bool_val(true)).unwrap();
    client
        .feed(
            run,
            "f",
            TypedValue::new(WireType::Scalar(Scalar::Float), WireValue::F64(3.25)),
        )
        .unwrap();
    client
        .feed(
            run,
            "s",
            TypedValue::new(
                WireType::Scalar(Scalar::String),
                WireValue::String("hello".to_owned()),
            ),
        )
        .unwrap();
    client
        .feed(
            run,
            "raw",
            TypedValue::new(
                WireType::Scalar(Scalar::Bytes),
                WireValue::Bytes(vec![0xde, 0xad]),
            ),
        )
        .unwrap();
    client
        .feed(
            run,
            "u",
            TypedValue::new(WireType::Scalar(Scalar::Unit), WireValue::Unit),
        )
        .unwrap();
    client.feed(run, "seed", u32_val(9)).unwrap();
    client.step(run, 1).unwrap();

    let take_str = |port: &str| match client.take(run, port).unwrap().unwrap().value {
        WireValue::String(s) => s,
        other => panic!("expected string on {port}, got {other:?}"),
    };
    assert_eq!(take_str("jb"), "true");
    assert_eq!(take_str("jf"), "3.25");
    assert_eq!(take_str("js"), "\"hello\"");
    assert_eq!(take_str("jraw"), "\"dead\"");
    assert_eq!(take_str("ju"), "null");
    let det: serde_json::Value = serde_json::from_str(&take_str("jdet")).expect("det json");
    assert_eq!(det["label"], "target");
    assert_eq!(det["tags"], serde_json::json!([1, 9]));

    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}
