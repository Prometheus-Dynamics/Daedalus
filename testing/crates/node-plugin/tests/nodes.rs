//! A crate of `#[node]` functions loaded as a plugin gives what the same crate gives linked in:
//! every part of each node's declaration, the same outputs, state kept across a reload, a node's
//! own metrics, the constants and config a graph gives a node, a value with no crossing form
//! between two of its nodes, and a refusal in the plugin's own words.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use daedalus_cpu::CpuBackend;
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, Lit, LitField, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{Loader, Plugin, PluginBackend};
use daedalus_macros::node;
use daedalus_node_plugin::{Kept, NODES};
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::{FanInDecl, PortDecl, Registry};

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

fn edge(from: usize, from_port: &str, to: usize, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from as u32,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to as u32,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

/// `host.x -> each node in turn -> host.out`, each node given as its id, input and output.
fn chain(nodes: &[(&str, &str, &str)]) -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "out"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let mut docs = vec![bridge];
    let mut edges = Vec::new();
    let mut last = (0, "x");
    for (at, (id, input, output)) in nodes.iter().enumerate() {
        let mut doc = NodeDoc::new(*id);
        doc.label = Some((*id).to_string());
        docs.push(doc);
        edges.push(edge(last.0, last.1, at + 1, input));
        last = (at + 1, output);
    }
    edges.push(edge(last.0, last.1, 0, "out"));
    GraphBody {
        nodes: docs,
        edges,
        groups: Vec::new(),
    }
}

/// The graph planned with the nodes linked into this test.
fn linked(graph: &GraphBody) -> Planned {
    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("the nodes register");
    plan(graph, &registry, &[&CpuBackend], &Config::default()).expect("the linked graph plans")
}

/// The graph planned with the nodes from the loaded library, and nothing linked.
fn loaded(plugin: &Arc<Plugin>, graph: &GraphBody) -> Planned {
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    let backend = PluginBackend::new(Arc::clone(plugin), 0);
    plan(graph, &registry, &[&backend], &Config::default()).expect("the loaded graph plans")
}

fn through(host: &mut LoadedHost, x: u32) -> Option<u32> {
    let io = host.host();
    io.feed_inline("x", &x.to_le_bytes()).expect("a feed");
    io.step().expect("a tick");
    io.take_copy::<u32>("out").expect("a take")
}

fn host(planned: Planned) -> LoadedHost {
    LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads")
}

const WHOLE: [(&str, &str, &str); 7] = [
    ("np.triple", "x", "y"),
    ("np.total", "x", "sum"),
    ("np.counted", "x", "y"),
    ("np.split", "x", "pair"),
    ("np.join", "pair", "y"),
    ("np.fill", "x", "bytes"),
    ("np.first", "bytes", "y"),
];

#[test]
fn the_plugin_declares_the_crates_nodes_with_their_ports() {
    let _inside = inside();
    let plugin = Loader::new().open(library()).expect("the plugin loads");
    assert_eq!(plugin.name(), "node-plugin");
    let ids: Vec<&str> = plugin.nodes().iter().map(|node| node.id.as_str()).collect();
    let linked: Vec<&str> = NODES.iter().map(|record| record.decl.id).collect();
    assert_eq!(ids, linked);
    let split = &plugin.nodes()[3];
    let names = |ports: &[daedalus_registry::OwnedPort]| -> Vec<String> {
        ports.iter().map(|port| port.name.clone()).collect()
    };
    assert_eq!(
        (names(&split.inputs), names(&split.outputs)),
        (vec!["x".to_string()], vec!["pair".to_string()])
    );
}

#[test]
fn every_node_gives_what_it_gives_linked_and_state_goes_on() {
    let _inside = inside();
    let plugin = plugin_of();
    let graph = chain(&WHOLE);
    let mut from_file = host(loaded(&plugin, &graph));
    let mut built_in = host(linked(&graph));
    // The total in the middle is a running one, so each answer depends on the ones before.
    for x in [1u32, 2, 70_000, 3] {
        let got = through(&mut from_file, x);
        assert!(got.is_some(), "x = {x}");
        assert_eq!(got, through(&mut built_in, x), "x = {x}");
    }
}

#[test]
fn a_reload_keeps_the_state_of_a_plugins_node() {
    let _inside = inside();
    let plugin = plugin_of();
    let graph = chain(&[("np.total", "x", "sum")]);
    let mut host = host(loaded(&plugin, &graph));
    assert_eq!([5, 6].map(|x| through(&mut host, x)), [Some(5), Some(11)]);
    let report = host.reload(loaded(&plugin, &graph)).expect("reloads");
    assert_eq!(report.fresh.total(), 0);
    assert_eq!(through(&mut host, 1), Some(12));
}

#[test]
fn a_plugins_node_reports_its_metrics_as_it_does_linked() {
    let _inside = inside();
    let plugin = plugin_of();
    let graph = chain(&[("np.counted", "x", "y")]);
    let options = || LoadOptions {
        node_metrics: true,
        ..LoadOptions::default()
    };
    let mut from_file =
        LoadedHost::load(loaded(&plugin, &graph), options()).expect("the plan loads");
    let mut built_in = LoadedHost::load(linked(&graph), options()).expect("the plan loads");
    for x in [4u32, 6] {
        assert_eq!(through(&mut from_file, x), Some(x));
        assert_eq!(through(&mut built_in, x), Some(x));
    }
    // The entry carries the node's metrics, so the host lists them and gives the body its
    // cells, and the body's reports land as they do linked.
    assert_eq!(from_file.metrics(), built_in.metrics());
    let rows = from_file.metric_rows();
    assert_eq!(rows, built_in.metric_rows());
    let seen: Vec<(&str, u64, u64, u64)> = rows
        .iter()
        .map(|row| (row.name.as_str(), row.sum, row.count, row.max))
        .collect();
    assert_eq!(seen, [("seen", 10, 2, 6)]);
}

#[test]
fn a_fault_and_a_restart_go_as_they_go_linked() {
    let _inside = inside();
    let plugin = plugin_of();
    let mut graph = chain(&[("np.fragile", "x", "sum")]);
    graph.nodes[1].metadata.insert(
        "daedalus.node.recovery".to_string(),
        Lit::Str("restart".to_string()),
    );
    let mut from_file = host(loaded(&plugin, &graph));
    let mut built_in = host(linked(&graph));
    let run = |host: &mut LoadedHost, x: u32| {
        let io = host.host();
        io.feed_inline("x", &x.to_le_bytes()).expect("a feed");
        let ticked = io.step().is_ok();
        (ticked, io.take_copy::<u32>("out").expect("a take"))
    };
    let mut seen = Vec::new();
    for x in [5u32, 6, 13, 1, 1] {
        let got = run(&mut from_file, x);
        assert_eq!(got, run(&mut built_in, x), "x = {x}");
        seen.push(got.1);
    }
    // The total ran, the thirteenth failed and gave nothing.
    assert_eq!(seen[..3], [Some(5), Some(11), None]);
    let faults: Vec<(Vec<&str>, String)> = from_file
        .fault_reports()
        .map(|fault| (fault.covers.to_vec(), fault.reason().to_string()))
        .collect();
    assert_eq!(faults, [(vec!["np.fragile"], "thirteen".to_string())]);
    // The fault names the node that failed by the graph's number, as linked: a plugin numbers
    // its nodes by their place in its region, which is not the graph's.
    let named = |host: &mut LoadedHost| -> Vec<(Option<&str>, Option<&str>)> {
        host.fault_reports().map(|f| (f.at, f.node())).collect()
    };
    assert_eq!(
        named(&mut from_file),
        [(Some("np.fragile"), Some("np.fragile"))]
    );
    assert_eq!(named(&mut from_file), named(&mut built_in));
}

#[test]
fn a_constant_reaches_a_plugins_node_as_it_reaches_it_linked() {
    let _inside = inside();
    // `host.x -> np.scale (by 3) -> np.triple -> host.out`.
    let mut graph = chain(&[("np.scale", "x", "y"), ("np.triple", "x", "y")]);
    graph.nodes[1].consts.insert("by".to_string(), Lit::Int(3));
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    for x in [0u32, 1, 7] {
        let got = through(&mut from_file, x);
        assert_eq!(got, Some(x * 9), "x = {x}");
        assert_eq!(got, through(&mut built_in, x), "x = {x}");
    }
}

/// Taken by every test that opens the plugin. Each opens the same library, which the process maps
/// once, so its count of values held is one count for every test, and every graph of two of its
/// nodes hands a value from one to the other inside it: a test that counts them must be the only
/// one running the plugin.
static INSIDE: Mutex<()> = Mutex::new(());

fn inside() -> MutexGuard<'static, ()> {
    INSIDE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn plugin_of() -> Arc<Plugin> {
    Arc::new(Loader::new().open(library()).expect("the plugin loads"))
}

#[test]
fn a_config_reaches_a_plugins_node_as_it_reaches_it_linked() {
    let _inside = inside();
    let field = |name: &str, value| LitField {
        name: name.to_string(),
        value: Lit::Int(value),
    };
    let plugin = plugin_of();
    // The config whole, one field of it by its own name, and none: the declared defaults.
    let mut whole = chain(&[("np.shifted", "x", "y")]);
    let config = Lit::Struct(vec![field("add", 4), field("then_double", 1)]);
    whole.nodes[1].consts.insert("config".to_string(), config);
    let mut one = chain(&[("np.shifted", "x", "y")]);
    one.nodes[1]
        .consts
        .insert("then_double".to_string(), Lit::Int(1));
    let none = chain(&[("np.shifted", "x", "y")]);
    for (graph, at_one) in [(&whole, 10), (&one, 4), (&none, 2)] {
        let mut from_file = host(loaded(&plugin, graph));
        let mut built_in = host(linked(graph));
        assert_eq!(through(&mut from_file, 1), Some(at_one));
        for x in [0u32, 7, 1000] {
            assert_eq!(
                through(&mut from_file, x),
                through(&mut built_in, x),
                "x = {x}"
            );
        }
    }
}

/// The ports and fan-in as a declaration holds them, with each port's Rust-type rule set aside: a
/// plugin's declaration carries no Rust type or per-port copy rule, so the rule its type records
/// arrives in the entry's copy rules (`Registry::copy_rule`), not in `OwnedPort`.
fn strip_ports(ports: &[PortDecl]) -> Vec<PortDecl> {
    ports
        .iter()
        .map(|port| PortDecl {
            copy: daedalus_types::CopyRule::Allowed,
            typed: None,
            ..port.clone()
        })
        .collect()
}

fn strip_fanin(fanin: &[FanInDecl]) -> Vec<FanInDecl> {
    fanin
        .iter()
        .map(|f| FanInDecl {
            typed: None,
            ..f.clone()
        })
        .collect()
}

#[test]
fn every_declaration_arrives_from_the_plugin_as_it_is_linked() {
    let _inside = inside();
    let plugin = plugin_of();
    let mut from_file = Registry::new();
    plugin
        .join(&mut from_file)
        .expect("the plugin's nodes join");
    let mut built_in = Registry::new();
    built_in.register_all(&NODES).expect("the nodes register");
    for record in NODES {
        let id = record.decl.id;
        let linked = built_in.entry(id).expect("linked").decl;
        let entry = from_file.entry(id).expect("from the plugin");
        let loaded = entry.decl;
        assert_eq!(entry.ports_only(), None, "{id}");
        assert_eq!(loaded.id, linked.id);
        assert_eq!(loaded.summary, linked.summary, "{id}");
        assert_eq!(loaded.description, linked.description, "{id}");
        assert_eq!(
            strip_ports(loaded.inputs),
            strip_ports(linked.inputs),
            "{id}"
        );
        assert_eq!(
            strip_ports(loaded.outputs),
            strip_ports(linked.outputs),
            "{id}"
        );
        for port in linked.inputs.iter().chain(linked.outputs) {
            if let daedalus_registry::TypeRef::Key(key) = &port.ty {
                assert_eq!(
                    from_file.copy_rule(key),
                    built_in.copy_rule(key),
                    "{id}.{}: copy rule matches",
                    port.name
                );
            }
        }
        assert_eq!(loaded.config.len(), linked.config.len(), "{id}");
        for (a, b) in loaded.config.iter().zip(linked.config) {
            assert_eq!((a.name, &a.ty), (b.name, &b.ty), "{id}");
            assert_eq!(strip_ports(a.fields), strip_ports(b.fields), "{id}");
        }
        assert_eq!(strip_fanin(loaded.fanin), strip_fanin(linked.fanin), "{id}");
        assert_eq!(loaded.fire, linked.fire, "{id}");
        assert_eq!(loaded.reusable, linked.reusable, "{id}");
        assert_eq!(loaded.shareable, linked.shareable, "{id}");
        assert_eq!(loaded.conversion, linked.conversion, "{id}");
        assert_eq!(loaded.group, None, "{id}");
        assert_eq!(linked.group, None, "{id}");
        assert_eq!(loaded.metrics, linked.metrics, "{id}");
        // Where it is and who provides it are the plugin's: its name, with no version.
        assert_eq!(loaded.at.0, "node-plugin", "{id}");
        assert_eq!(
            (loaded.provider.name, loaded.provider.version),
            ("node-plugin", ""),
            "{id}"
        );
    }
    // Every part a declaration has is set on some node, so the pin covers each.
    let decls: Vec<_> = NODES.iter().map(|record| record.decl).collect();
    let ports = || {
        decls
            .iter()
            .flat_map(|decl| decl.inputs.iter().chain(decl.outputs))
            .chain(
                decls
                    .iter()
                    .flat_map(|decl| decl.config.iter().flat_map(|c| c.fields)),
            )
    };
    assert!(decls.iter().any(|decl| !decl.summary.is_empty()));
    assert!(decls.iter().any(|decl| !decl.description.is_empty()));
    assert!(
        decls
            .iter()
            .any(|decl| decl.fire == daedalus_registry::Fire::Any)
    );
    assert!(decls.iter().any(|decl| decl.reusable && decl.shareable));
    assert!(decls.iter().any(|decl| !decl.fanin.is_empty()));
    assert!(decls.iter().any(|decl| !decl.metrics.is_empty()));
    assert!(decls.iter().any(|decl| !decl.config.is_empty()));
    assert!(ports().any(|port| !port.label.is_empty()));
    assert!(ports().any(|port| !port.unit.is_empty()));
    assert!(ports().any(|port| !port.group.is_empty()));
    assert!(ports().any(|port| port.advanced));
    assert!(ports().any(|port| !port.description.is_empty()));
    assert!(ports().any(|port| port.default.is_some()));
    assert!(ports().any(|port| {
        let rule = &port.rule;
        rule.min.is_some()
            && rule.max.is_some()
            && rule.step.is_some()
            && rule.odd
            && !rule.policy.is_empty()
    }));
    assert!(ports().any(|port| !port.source.is_empty()));
    assert!(ports().any(|port| port.access != daedalus_value::Access::Read));
    assert!(ports().any(|port| port.conditional));
}

#[test]
fn a_plugins_refusal_reaches_the_host_in_its_own_words() {
    let _inside = inside();
    let plugin = plugin_of();
    let mut graph = chain(&[("np.triple", "x", "y")]);
    let mut sum = NodeDoc::new("np.sum");
    sum.label = Some("sum".to_string());
    graph.nodes.push(sum);
    graph.edges[1] = edge(2, "y", 0, "out");
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let error = plan(&graph, &registry, &[&backend], &Config::default())
        .expect_err("a node the plugin cannot build is refused");
    let words = format!("{error:?}");
    assert!(
        words.contains("np.sum takes a fan-in, which a plugin's node cannot yet"),
        "the plugin's words are lost: {words}"
    );
}

#[test]
fn a_value_with_no_crossing_form_goes_between_two_plugin_nodes_as_it_is() {
    let _inside = inside();
    let graph = chain(&[("np.keep", "x", "kept"), ("np.weigh", "kept", "y")]);
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    for x in [0u32, 1, 5, 63, 64, 100] {
        let got = through(&mut from_file, x);
        assert!(got.is_some(), "x = {x}");
        assert_eq!(got, through(&mut built_in, x), "x = {x}");
    }
}

/// How many values the plugin's build holds in boxes, asked of the plugin by a graph of one node.
fn held_in(host: &mut LoadedHost, plugin: &Arc<Plugin>) -> Option<u32> {
    let graph = chain(&[("np.held", "x", "y")]);
    host.reload(loaded(plugin, &graph)).expect("reloads");
    through(host, 0)
}

#[test]
fn every_value_inside_a_plugin_is_released_before_its_library_closes() {
    let _inside = inside();
    let plugin = plugin_of();
    let probe = plugin.generation_probe();

    // A reload: the old graph's cells give their values back.
    let graph = chain(&[("np.keep", "x", "kept"), ("np.weigh", "kept", "y")]);
    let mut host = host(loaded(&plugin, &graph));
    for x in [3u32, 4, 5] {
        assert!(through(&mut host, x).is_some());
    }
    assert_eq!(held_in(&mut host, &plugin), Some(0), "after a reload");

    // A fault with the value still in its reader's cell, and the restart after it.
    let mut graph = chain(&[("np.keep", "x", "kept"), ("np.weigh_or_fail", "kept", "y")]);
    graph.nodes[2].metadata.insert(
        "daedalus.node.recovery".to_string(),
        Lit::Str("restart".to_string()),
    );
    host.reload(loaded(&plugin, &graph)).expect("reloads");
    for x in [3u32, 6, 4] {
        let io = host.host();
        io.feed_inline("x", &x.to_le_bytes()).expect("a feed");
        io.step().expect("a tick: the node restarts");
        let out = io.take_copy::<u32>("out").expect("a take");
        assert_eq!(out.is_some(), x != 6, "x = {x}");
    }
    let faults: Vec<String> = host
        .fault_reports()
        .map(|fault| fault.reason().to_string())
        .collect();
    assert_eq!(faults, ["fifteen"]);
    assert_eq!(held_in(&mut host, &plugin), Some(0), "after a fault");

    // Taking the plugin out: the graph goes, then the plugin, and the library closes, which it
    // cannot while any value it made is held.
    host.reload(loaded(&plugin, &graph)).expect("reloads");
    assert!(through(&mut host, 3).is_some());
    drop(host);
    drop(plugin);
    assert!(
        probe.upgrade().is_none(),
        "the library closes once the graph and the plugin are gone"
    );
}

/// A node of this program that reads the plugin's value.
#[node(id = "t.weigh", inputs(kept), outputs(y))]
fn weigh_here(kept: &Kept) -> u32 {
    kept.items.len() as u32
}

#[test]
fn a_value_with_no_crossing_form_cannot_leave_the_plugin_and_is_refused_in_words() {
    let _inside = inside();
    let plugin = plugin_of();
    let graph = chain(&[("np.keep", "x", "kept"), ("t.weigh", "kept", "y")]);
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    registry.register(&WEIGH_HERE_NODE).expect("registers");
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let error = plan(
        &graph,
        &registry,
        &[&backend, &CpuBackend],
        &Config::default(),
    )
    .expect_err("a value with no crossing form cannot cross");
    let words = format!("{error:?}");
    assert!(
        words.contains(
            "output `kept` of np.keep is read by a node outside this plugin: the edge crosses the plugin's boundary"
        ),
        "{words}"
    );
    // The plugin knows its own nodes; the planner adds who reads the output.
    assert!(words.contains("; read by t.weigh.kept"), "{words}");
}

/// A graph from `host.x` through each node in turn, each given as its id, input and output, to
/// `host.out` of type `out`.
fn chain_to(out: &str, nodes: &[(&str, &str, &str)]) -> GraphBody {
    let mut graph = chain(nodes);
    graph.nodes[0]
        .port_types
        .insert("out".to_string(), out.to_string());
    graph
}

/// Nodes in turn, each given as its id, input and output.
type Chain<'a> = &'a [(&'a str, &'a str, &'a str)];

#[test]
fn the_host_frees_nothing_the_plugin_made_and_the_plugin_nothing_the_host_made() {
    let _inside = inside();
    let plugin = plugin_of();
    let before = daedalus_abi::counting::foreign_frees();
    let graphs: [(&str, Chain<'_>); 6] = [
        // A wire form of a megabyte, and bytes written in place, to the host.
        ("bytes", &[("np.fill", "x", "bytes")]),
        ("bytes", &[("np.ramp", "n", "out")]),
        // A wire form that fits a cell, and a number.
        (
            "u32",
            &[("np.split", "x", "pair"), ("np.join", "pair", "y")],
        ),
        ("u32", &[("np.triple", "x", "y")]),
        // Values that stay inside the plugin.
        (
            "u32",
            &[("np.keep", "x", "kept"), ("np.weigh", "kept", "y")],
        ),
        (
            "u32",
            &[("np.fill", "x", "bytes"), ("np.first", "bytes", "y")],
        ),
    ];
    for (out, nodes) in graphs {
        let mut host = host(loaded(&plugin, &chain_to(out, nodes)));
        // More values are held than a producer keeps, so the host holds the last count on some.
        let mut held = Vec::new();
        for x in 32..64u32 {
            let io = host.host();
            io.feed_inline("x", &x.to_le_bytes()).expect("a feed");
            io.step().expect("a tick");
            let value = io.take_value("out").expect("a take");
            held.push(value.unwrap_or_else(|| panic!("no value from {nodes:?} at {x}")));
        }
        drop(host);
        drop(held);
        assert_eq!(
            daedalus_abi::counting::foreign_frees() - before,
            0,
            "the host freed memory the plugin made, from {nodes:?}"
        );
    }
    // The plugin's own count, read where it runs.
    let mut host = host(loaded(&plugin, &chain(&[("np.heap", "x", "y")])));
    assert_eq!(
        through(&mut host, 0),
        Some(0),
        "the plugin freed memory the host made"
    );
}

/// `host.a` and `host.b`, pairs, into `np.pairs`, whose sum goes to `host.out`.
fn two_pairs() -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for (port, ty) in [("a", "np.pair"), ("b", "np.pair"), ("out", "u32")] {
        bridge.port_types.insert(port.to_string(), ty.to_string());
    }
    GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.pairs")],
        edges: vec![
            edge(0, "a", 1, "a"),
            edge(0, "b", 1, "b"),
            edge(1, "y", 0, "out"),
        ],
        groups: Vec::new(),
    }
}

/// The plan of [`two_pairs`] with the plugin's nodes, its backend given `room` for decodes when
/// `Some`.
fn explained(plugin: &Arc<Plugin>, room: Option<usize>) -> daedalus_planner::explain::Explain {
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    let mut backend = PluginBackend::new(Arc::clone(plugin), 0);
    if let Some(room) = room {
        backend = backend.with_decode_room(room);
    }
    let planned = plan(&two_pairs(), &registry, &[&backend], &Config::default()).expect("it plans");
    daedalus_planner::explain::explain_plan(&planned)
}

#[test]
fn a_plugins_node_says_what_it_decodes_and_how_many_did_not_fit() {
    let _inside = inside();
    let plugin = plugin_of();
    let whole = explained(&plugin, None);
    let ports: Vec<(u32, &str)> = whole
        .decodes
        .iter()
        .map(|decode| (decode.node, decode.port.as_str()))
        .collect();
    assert_eq!(ports, [(1, "a"), (1, "b")], "{:?}", whole.decodes);
    assert!(
        whole.decodes[0]
            .reason
            .contains("decoded from its wire form"),
        "the plugin's words: {:?}",
        whole.decodes
    );
    let unit = whole
        .units
        .iter()
        .find(|unit| unit.covers == [1])
        .expect("the node's unit");
    assert_eq!(unit.decodes_note, None, "the list is whole");
    // Room for one: the first is shown, and the plan says one more is not.
    let cut = explained(&plugin, Some(1));
    assert_eq!(cut.decodes.len(), 1, "{:?}", cut.decodes);
    assert_eq!(cut.decodes[0].port, "a");
    let unit = cut
        .units
        .iter()
        .find(|unit| unit.covers == [1])
        .expect("the node's unit");
    assert_eq!(unit.decodes_note.as_deref(), Some("1 more not shown"));
}

#[node(id = "t.listed", inputs(items), outputs(count))]
#[allow(clippy::ptr_arg)] // the port is a list, which is the point
fn listed(items: &Vec<u32>) -> u32 {
    items.len() as u32
}

#[node(id = "t.spread", inputs(n), outputs(items))]
fn spread(n: u32) -> Vec<u32> {
    (0..n).collect()
}

/// What `export_nodes!` checks as the plugin builds: a const, so a node whose port an entry
/// can't name fails the build.
const EVERY_PORT_KEYED: bool = daedalus_cpu_plugin::every_port_keyed(&NODES);
const LISTED_KEYED: bool = daedalus_cpu_plugin::every_port_keyed(&[&LISTED_NODE]);
const SPREAD_KEYED: bool = daedalus_cpu_plugin::every_port_keyed(&[&SPREAD_NODE]);

#[test]
fn a_port_whose_type_has_no_key_fails_the_build_and_is_refused_in_words() {
    const { assert!(EVERY_PORT_KEYED) };
    const { assert!(!LISTED_KEYED, "a list has no key of its own") };
    const { assert!(!SPREAD_KEYED, "on an output either") };
    static RECORDS: [&daedalus_registry::NodeRecord; 1] = [&LISTED_NODE];
    let refused = daedalus_cpu_plugin::definition("listed", &RECORDS)
        .err()
        .expect("a node whose port an entry can't name is refused");
    assert_eq!(
        refused,
        "node `t.listed` can't be exported: its input `items` has a type with no key of its own, \
         and a plugin's entry names a port's type by its key; give the port a keyed type"
    );
}

/// A type that refuses a copy, as a port's type: a plugin declares it refused in its entry.
#[derive(daedalus_derive::Type)]
#[type_key("acme:ticket")]
#[type_rules(copy = "refused")]
pub struct Ticket(pub u32);

#[node(id = "t.plain_in", inputs(n), outputs(m))]
fn plain_in(n: u32) -> u32 {
    n
}

#[node(id = "t.ticket_in", inputs(ticket), outputs(n))]
fn ticket_in(ticket: Ticket) -> u32 {
    ticket.0
}

#[test]
fn a_port_whose_type_refuses_a_copy_is_declared_refused_in_the_entry() {
    static RECORDS: [&daedalus_registry::NodeRecord; 1] = [&TICKET_IN_NODE];
    let def = daedalus_cpu_plugin::definition("ticketed", &RECORDS).expect("it exports");
    let node = &def.made[0];
    assert_eq!(node.id, "t.ticket_in");
    assert!(node.inputs[0].copy_refused, "the input refuses a copy");
    assert!(!node.outputs[0].copy_refused, "the output allows one");
    static PLAIN: [&daedalus_registry::NodeRecord; 1] = [&PLAIN_IN_NODE];
    let plain = daedalus_cpu_plugin::definition("plain", &PLAIN).expect("it exports");
    assert!(plain.made[0].inputs.iter().all(|port| !port.copy_refused));
}

/// A node whose port names the refused `Ticket` by its key alone: the entry declares the key
/// refused from the `Ticket` its Rust type records, though the port's attribute says nothing of it.
#[node(
    id = "t.ticket_keyed",
    inputs(port(name = "ticket", type_key = "acme:ticket")),
    outputs(n)
)]
fn ticket_keyed(ticket: &Ticket) -> u32 {
    ticket.0
}

/// A node whose port names another key than its Rust type's: a plugin built from it is refused.
#[node(
    id = "t.ticket_renamed",
    inputs(port(name = "ticket", type_key = "acme:other")),
    outputs(n)
)]
fn ticket_renamed(ticket: &Ticket) -> u32 {
    ticket.0
}

#[test]
fn a_port_named_by_key_alone_declares_its_types_refusal_in_the_entry() {
    static RECORDS: [&daedalus_registry::NodeRecord; 1] = [&TICKET_KEYED_NODE];
    let def = daedalus_cpu_plugin::definition("keyed", &RECORDS).expect("it exports");
    let node = &def.made[0];
    assert_eq!(node.id, "t.ticket_keyed");
    assert!(node.inputs[0].copy_refused, "the input refuses a copy");
    assert_eq!(node.inputs[0].key, "acme:ticket");
}

#[test]
fn a_plugin_port_naming_another_key_than_its_type_is_refused_at_export_in_words() {
    static RECORDS: [&daedalus_registry::NodeRecord; 1] = [&TICKET_RENAMED_NODE];
    let refused = daedalus_cpu_plugin::definition("renamed", &RECORDS)
        .err()
        .expect("a port naming a key its Rust type is not under is refused");
    assert!(
        refused.starts_with("node `t.ticket_renamed` at ") && refused.ends_with(
            "`ticket` names `acme:other` but its Rust type is `acme:ticket`; drop the `type_key`, \
             or give the type that key"
        ),
        "{refused}"
    );
}
