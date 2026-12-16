//! A conversion node exported by a plugin keeps its `conversion(cost = ...)` declaration across
//! `Plugin::join`, so the planner inserts it automatically without explicit wiring in the graph.

use std::path::PathBuf;
use std::sync::Arc;

use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{Loader, PluginBackend};
use daedalus_planner::solve::Inserted;
use daedalus_planner::{Config, plan};
use daedalus_registry::{Conversion, Registry};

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

#[test]
fn plugin_conversion_node_is_preserved_across_join_and_inserted_by_planner() {
    let plugin = Arc::new(Loader::new().open(library()).expect("the plugin loads"));
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin joins");

    let entry = registry.entry("np.wrap").expect("np.wrap is registered");
    assert_eq!(
        entry.decl.conversion,
        Some(Conversion {
            cost: 10,
            lossy: false,
        }),
        "conversion tag must survive Plugin::join"
    );
    assert!(
        registry
            .conversions()
            .iter()
            .any(|c| c.id == "np.wrap" && c.cost == 10 && !c.lossy),
        "registry.conversions() must list the plugin's conversion node"
    );

    // Wire `host.x (u32)` directly into `np.unwrap (np.wrapped)` without placing `np.wrap`.
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "out"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let graph = GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.unwrap")],
        edges: vec![edge(0, "x", 1, "wrapped"), edge(1, "y", 0, "out")],
        groups: Vec::new(),
    };

    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let planned = plan(&graph, &registry, &[&backend], &Config::default())
        .expect("planner inserts np.wrap automatically");

    assert!(
        planned
            .graph
            .nodes
            .iter()
            .any(|node| node.doc.id == "np.wrap" && node.inserted == Inserted::Conversion),
        "expected planner to insert `np.wrap` as Inserted::Conversion"
    );

    let mut host = LoadedHost::load(planned, LoadOptions::default()).expect("plan loads");
    let io = host.host();
    io.feed_inline("x", &7u32.to_le_bytes()).expect("feed x");
    io.step().expect("step");
    let out = io.take_copy::<u32>("out").expect("take out");
    assert_eq!(out, Some(70));
    drop(host);
    drop(plugin);
}
