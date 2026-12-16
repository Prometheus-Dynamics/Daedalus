//! This crate's plugin loaded into a service host, as the daemon loads one, and listed over the
//! service with `inspect nodes`: every node it brought, each with the ports, configs and metrics
//! its declaration has, field by field; then taken out, and gone from the listing.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use daedalus_backend::Backend;
use daedalus_client::protocol::{Lit, NodeInfo, PluginInfo, PluginOut, nodes};
use daedalus_client::{Client, Endpoint, NodeFilter, Options};
use daedalus_host::listen::{PluginLoader, ServiceHost};
use daedalus_loader::{Loader, PluginSet};
use daedalus_registry::{Entry, PortDecl, Registry, TypeRef};
use daedalus_types::Literal;

/// This crate's own library, which cargo builds with the test.
fn library() -> PathBuf {
    let exe = std::env::current_exe().expect("the test's own path");
    let name = format!(
        "{}daedalus_node_plugin{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    );
    let direct = exe.parent().expect("a directory").join(&name);
    if direct.is_file() {
        return direct;
    }
    for dir in exe.ancestors() {
        if dir.file_name().and_then(|n| n.to_str()) == Some("build") {
            if let Ok(entries) = std::fs::read_dir(dir.join("daedalus-node-plugin")) {
                let mut found: Vec<_> = entries
                    .flatten()
                    .map(|e| e.path().join("out").join(&name))
                    .filter(|p| p.is_file())
                    .map(|p| (std::fs::metadata(&p).and_then(|m| m.modified()).ok(), p))
                    .collect();
                found.sort();
                if let Some((_, path)) = found.pop() {
                    return path;
                }
            }
            if let Some(p) = dir.parent() {
                for cand in [p.join(&name), p.join("deps").join(&name)] {
                    if cand.is_file() {
                        return cand;
                    }
                }
            }
            break;
        }
    }
    panic!("{} was not built", direct.display());
}

/// Loads plugins through a [`PluginSet`], as the daemon's loader does.
#[derive(Default)]
struct Plugins {
    set: PluginSet,
}

impl PluginLoader for Plugins {
    fn load(
        &mut self,
        path: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<PluginInfo, String> {
        let plugin = Loader::new()
            .open(path)
            .map_err(|error| error.to_string())?;
        let plugin = self.set.add(plugin, registry, backends)?;
        Ok(PluginInfo {
            name: plugin.name().to_owned(),
            generation: 1,
            nodes: plugin.nodes().iter().map(|node| node.id.clone()).collect(),
            backends: plugin
                .backends()
                .iter()
                .map(|backend| backend.id().to_owned())
                .collect(),
        })
    }

    fn plugin_backends(&self, name: &str) -> Option<Vec<String>> {
        self.set.backends_of(name).map(<[String]>::to_vec)
    }

    fn take_out(
        &mut self,
        name: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Option<PluginOut> {
        let taken = self.set.take_out(name, registry, backends)?;
        let mut out = PluginOut::new(taken.name, 1);
        out.nodes = taken.nodes;
        Some(out)
    }
}

/// The constant as the wire carries it, written out here apart from the host's own mapping.
fn constant(value: &Literal) -> Lit {
    match value {
        Literal::Unit => Lit::Unit,
        Literal::Bool(value) => Lit::Bool(*value),
        Literal::Int(value) => Lit::Int(*value),
        Literal::Float(value) => Lit::Float(*value),
        Literal::Str(text) => Lit::Str((*text).to_owned()),
        Literal::Bytes(bytes) => Lit::Bytes(bytes.to_vec()),
        Literal::List(items) => Lit::List(items.iter().map(constant).collect()),
        Literal::Struct(fields) => Lit::Struct(
            fields
                .iter()
                .map(|(name, value)| ((*name).to_owned(), constant(value)))
                .collect(),
        ),
        Literal::Enum(name, payload) => Lit::Enum(
            (*name).to_owned(),
            payload.map(|item| Box::new(constant(item))),
        ),
    }
}

/// A listed port against its declaration, field by field.
fn same_port(listed: &nodes::PortInfo, decl: &PortDecl, ty: &TypeRef, node: &str) {
    let at = format!("{node} port {}", decl.name);
    assert_eq!(listed.name, decl.name, "{at}");
    match ty {
        TypeRef::Key(key) => assert_eq!(listed.type_key, key.as_str(), "{at}"),
        TypeRef::Expr(_) => assert!(!listed.type_key.is_empty(), "{at}"),
        TypeRef::Body => assert_eq!(listed.type_key, "", "{at}"),
    }
    assert_eq!(listed.optional, decl.optional || decl.conditional, "{at}");
    assert_eq!(listed.label, decl.label, "{at}");
    assert_eq!(listed.unit, decl.unit, "{at}");
    assert_eq!(listed.description, decl.description, "{at}");
    assert_eq!(listed.default, decl.default.as_ref().map(constant), "{at}");
    let rule = &decl.rule;
    assert_eq!(listed.min, rule.min.as_ref().map(constant), "{at}");
    assert_eq!(listed.max, rule.max.as_ref().map(constant), "{at}");
    assert_eq!(listed.step, rule.step.as_ref().map(constant), "{at}");
    assert_eq!(listed.odd, rule.odd, "{at}");
    assert_eq!(listed.options, rule.options, "{at}");
}

fn same_node(listed: &NodeInfo, entry: &Entry, plugin: &str) {
    let decl = entry.decl;
    let id = decl.id;
    assert_eq!(listed.id, id);
    assert_eq!(listed.label, decl.label, "{id}");
    assert_eq!(listed.summary, decl.summary, "{id}");
    assert_eq!(listed.description, decl.description, "{id}");
    assert_eq!(listed.provider, decl.provider.name, "{id}");
    assert_eq!(listed.version, decl.provider.version, "{id}");
    assert_eq!(listed.plugin.as_deref(), Some(plugin), "{id}");
    let backends: Vec<&str> = entry.bodies.iter().map(|body| body.backend).collect();
    assert_eq!(listed.backends, backends, "{id}");
    assert!(!listed.ports_only, "{id}: its declaration crossed whole");
    for (ports, decls) in [
        (&listed.inputs, decl.inputs),
        (&listed.outputs, decl.outputs),
    ] {
        assert_eq!(ports.len(), decls.len(), "{id}");
        for (port, decl) in ports.iter().zip(decls) {
            same_port(port, decl, &entry.port_type(decl), id);
        }
    }
    assert_eq!(listed.config.len(), decl.config.len(), "{id}");
    for (config, declared) in listed.config.iter().zip(decl.config) {
        assert_eq!(config.name, declared.name, "{id}");
        assert_eq!(config.fields.len(), declared.fields.len(), "{id}");
        for (field, decl) in config.fields.iter().zip(declared.fields) {
            same_port(field, decl, &decl.ty, id);
        }
    }
    let metrics: Vec<(&str, &str)> = listed
        .metrics
        .iter()
        .map(|metric| (metric.name.as_str(), metric.unit.as_str()))
        .collect();
    let declared: Vec<(&str, &str)> = decl
        .metrics
        .iter()
        .map(|metric| (metric.name, metric.unit.word()))
        .collect();
    assert_eq!(metrics, declared, "{id}");
}

fn find<'a>(nodes: &'a [NodeInfo], id: &str) -> &'a NodeInfo {
    nodes
        .iter()
        .find(|node| node.id == id)
        .unwrap_or_else(|| panic!("{id} is listed"))
}

#[test]
fn the_plugins_nodes_are_listed_over_the_service_as_declared_and_go_with_it() {
    let host = ServiceHost::builder(Registry::new())
        .plugins(Box::new(Plugins::default()))
        .build();
    let (_listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    let path = library();
    let loaded = client.load_plugin(&path.to_string_lossy()).unwrap();
    let plugin = loaded.name.clone();

    let listed = client.nodes(&NodeFilter::all().plugin(&plugin)).unwrap();
    let mut ids: Vec<String> = loaded.nodes.clone();
    ids.sort();
    ids.dedup();
    let listed_ids: Vec<String> = listed.iter().map(|node| node.id.clone()).collect();
    assert_eq!(listed_ids, ids, "every node it brought, in id order");
    assert_eq!(client.nodes(&NodeFilter::all()).unwrap(), listed);
    host.with_engine(|registry, _| {
        for node in &listed {
            same_node(node, registry.entry(&node.id).expect("registered"), &plugin);
        }
    });

    // What each part of a declaration is, written out, beside the check against the registry.
    let dressed = find(&listed, "np.dressed");
    assert_eq!(dressed.summary, "Scales a number, or gives nothing");
    let x = &dressed.inputs[0];
    assert_eq!((&x.label[..], &x.unit[..]), ("X", "px"));
    assert_eq!(x.description, "The number");
    assert_eq!(x.default, Some(Lit::Int(3)));
    assert_eq!(x.options, ["sgbm", "bm"]);
    assert_eq!(dressed.inputs[1].default, Some(Lit::Float(1.5)));
    assert!(
        dressed.outputs[0].optional,
        "an output that may give nothing"
    );
    let counted = find(&listed, "np.counted");
    assert_eq!(counted.metrics.len(), 1);
    assert_eq!(
        (&counted.metrics[0].name[..], &counted.metrics[0].unit[..]),
        ("seen", "count")
    );
    let shifted = find(&listed, "np.shifted");
    assert_eq!(shifted.config.len(), 1);
    let add = &shifted.config[0].fields[0];
    assert_eq!(
        (&add.name[..], &add.label[..], &add.unit[..]),
        ("add", "Add", "steps")
    );
    assert_eq!(add.default, Some(Lit::Int(1)));
    // Its title and its field's range crossed the plugin's declaration bytes.
    assert_eq!(shifted.label, "Shift");
    assert_eq!(
        (&add.min, &add.max, &add.step, add.odd),
        (
            &Some(Lit::Int(0)),
            &Some(Lit::Int(1000)),
            &Some(Lit::Int(1)),
            false
        )
    );
    let by = &find(&listed, "np.scale").inputs[1];
    assert_eq!((&by.min, &by.max), (&Some(Lit::Int(1)), &None));
    let prefixed = client
        .nodes(&NodeFilter::all().plugin(&plugin).prefix("np.s"))
        .unwrap();
    assert!(!prefixed.is_empty());
    assert!(prefixed.iter().all(|node| node.id.starts_with("np.s")));

    client.take_out_plugin(&plugin).unwrap();
    let gone = client
        .nodes(&NodeFilter::all().plugin(&plugin))
        .expect_err("a plugin taken out is not a plugin the host has");
    assert!(
        gone.to_string()
            .contains(&format!("no plugin named {plugin}; loaded: none")),
        "{gone}"
    );
    assert!(
        client.nodes(&NodeFilter::all()).unwrap().is_empty(),
        "nothing of it is left"
    );
}

#[test]
fn tap_plugin_inner_edge_decodes_json_and_untap_restores_zero_copy() {
    use daedalus_client::protocol::{StartConfig, StopMode, TapKind, TypedValue};
    use daedalus_client::{WireType, WireValue};
    use daedalus_graph::{
        EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
    };
    use daedalus_types::Scalar;

    let host = ServiceHost::builder(Registry::new())
        .plugins(Box::new(Plugins::default()))
        .codecs(daedalus_host::listen::WireCodecs::byte_form())
        .build();
    let (listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    let path = library();
    let _loaded = client.load_plugin(&path.to_string_lossy()).unwrap();

    let mut in_b = NodeDoc::new("in_b");
    in_b.kind = NodeKindDoc::HostBridge;
    in_b.port_types.insert("x".to_owned(), "u32".to_owned());

    let mut out_b = NodeDoc::new("out_b");
    out_b.kind = NodeKindDoc::HostBridge;
    out_b.port_types.insert("y".to_owned(), "u32".to_owned());
    out_b
        .port_types
        .insert("decodes".to_owned(), "u32".to_owned());
    out_b
        .port_types
        .insert("running".to_owned(), "u32".to_owned());

    let edge = |from_node, from_port: &str, to_node, to_port: &str| EdgeDoc {
        from: PortRefDoc {
            node: from_node,
            port: from_port.to_owned(),
        },
        to: PortRefDoc {
            node: to_node,
            port: to_port.to_owned(),
        },
        policy: EdgePolicyDoc::Fifo,
    };

    // Node 1 (`np.make_tags`) -> Node 2 (`np.tag_match`) is a `plugin.host` inner edge carrying an
    // 84-byte `np.tag_table` struct (> 64B inline cell, so untapped runs hand it over as a 0-byte
    // opaque pointer with zero wire serialization). Node 4 (`np.total`) is an unrelated stateful
    // node whose state must survive the tap-triggered reload.
    let doc = GraphDoc::new(GraphBody {
        nodes: vec![
            in_b,
            NodeDoc::new("np.make_tags"),
            NodeDoc::new("np.tag_match"),
            NodeDoc::new("np.tag_decodes"),
            NodeDoc::new("np.total"),
            out_b,
        ],
        edges: vec![
            edge(0, "x", 1, "x"),
            edge(0, "x", 2, "x"),
            edge(1, "table", 2, "table"),
            edge(2, "y", 5, "y"),
            edge(0, "x", 3, "x"),
            edge(3, "y", 5, "decodes"),
            edge(0, "x", 4, "x"),
            edge(4, "sum", 5, "running"),
        ],
        ..GraphBody::default()
    })
    .to_json()
    .unwrap();

    client.put_graph("plugin_tap", &doc).unwrap();
    let run = client.start("plugin_tap", StartConfig::default()).unwrap();
    let u32_val = |v: u32| TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(v));

    // 1. Untapped: zero wire decodes on the `plugin.host` inner edge, and no tap captures.
    client.feed(run, "x", u32_val(5)).unwrap();
    client.step(run, 1).unwrap();
    let expected_5 = 5u32 + (0u32..20).map(|i| 5 + i).sum::<u32>();
    assert_eq!(
        client.take(run, "y").unwrap().unwrap().value,
        WireValue::U32(expected_5)
    );
    let WireValue::U32(decodes_before) = client.take(run, "decodes").unwrap().unwrap().value else {
        panic!("expected u32 decodes");
    };
    assert_eq!(
        client.take(run, "running").unwrap().unwrap().value,
        WireValue::U32(5)
    );
    assert!(client.tap_read(run, 1, "table").unwrap().is_none());

    // Step again untapped: decode count must remain unchanged (zero-copy inner handover).
    client.feed(run, "x", u32_val(6)).unwrap();
    client.step(run, 1).unwrap();
    let _ = client.take(run, "y").unwrap();
    assert_eq!(
        client.take(run, "decodes").unwrap().unwrap().value,
        WireValue::U32(decodes_before),
        "untapped plugin inner edge must not serialize/deserialize on the wire"
    );
    assert_eq!(
        client.take(run, "running").unwrap().unwrap().value,
        WireValue::U32(11)
    );

    // 2. Tap node 1 ("table"): forces wire-form ONLY on that edge and decodes real JSON!
    client.tap(run, 1, "table").unwrap();
    client.feed(run, "x", u32_val(10)).unwrap();
    client.step(run, 1).unwrap();
    let expected_10 = 10u32 + (0u32..20).map(|i| 10 + i).sum::<u32>();
    assert_eq!(
        client.take(run, "y").unwrap().unwrap().value,
        WireValue::U32(expected_10)
    );
    // Unrelated stateful node `np.total` carried its state (11 + 10 = 21) across the tap reload!
    assert_eq!(
        client.take(run, "running").unwrap().unwrap().value,
        WireValue::U32(21),
        "unrelated stateful plugin node must carry its state across tap reload"
    );
    let WireValue::U32(decodes_while_tapped) = client.take(run, "decodes").unwrap().unwrap().value
    else {
        panic!("expected u32 decodes");
    };
    assert!(
        decodes_while_tapped > decodes_before,
        "tapped plugin inner edge should emit wire form for inspection"
    );

    let sample = client
        .tap_read(run, 1, "table")
        .unwrap()
        .expect("captured plugin inner-edge struct sample");
    assert_eq!(sample.kind, TapKind::Json);
    let json_text = sample.value_json.as_deref().expect("json payload");
    assert_ne!(json_text, "\"\"", "must not return empty string");
    assert_ne!(json_text, "null", "must not return null");
    assert!(
        json_text
            .contains("\"tags\":[10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29]"),
        "expected full decoded TagTable JSON, got: {json_text}"
    );

    // 3. Untap node 1 ("table"): restores zero-copy inner-edge execution and clears captures.
    client.untap(run, 1, "table").unwrap();
    assert!(client.tap_read(run, 1, "table").unwrap().is_none());
    client.feed(run, "x", u32_val(2)).unwrap();
    client.step(run, 1).unwrap();
    let _ = client.take(run, "y").unwrap();
    let WireValue::U32(decodes_after_untap_1) = client.take(run, "decodes").unwrap().unwrap().value
    else {
        panic!("expected u32 decodes");
    };
    assert_eq!(
        client.take(run, "running").unwrap().unwrap().value,
        WireValue::U32(23)
    );
    client.feed(run, "x", u32_val(3)).unwrap();
    client.step(run, 1).unwrap();
    let _ = client.take(run, "y").unwrap();
    assert_eq!(
        client.take(run, "decodes").unwrap().unwrap().value,
        WireValue::U32(decodes_after_untap_1),
        "untapping must restore zero-copy plugin inner-edge execution"
    );
    assert_eq!(
        client.take(run, "running").unwrap().unwrap().value,
        WireValue::U32(26)
    );
    assert!(client.tap_read(run, 1, "table").unwrap().is_none());

    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}
