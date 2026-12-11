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
