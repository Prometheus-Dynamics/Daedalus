//! Taking this crate's plugin out of a host's registry and backend list (`PluginSet::take_out`):
//! its nodes go, a graph naming one is refused naming it, the library closes unless a value of it
//! is held, and it loads again as a new generation without promoting its declarations again.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use daedalus_backend::Backend;
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_loader::{Loader, PluginSet};
use daedalus_planner::{Config, plan};
use daedalus_registry::{Registry, promoted_declarations};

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

/// One test at a time: they count what one library holds.
static INSIDE: Mutex<()> = Mutex::new(());

fn inside() -> MutexGuard<'static, ()> {
    INSIDE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// `host.x -> np.triple -> host.out`.
fn triple() -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "out"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let edge = |from: u32, from_port: &str, to: u32, to_port: &str| EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    };
    GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.triple")],
        edges: vec![edge(0, "x", 1, "x"), edge(1, "y", 0, "out")],
        groups: Vec::new(),
    }
}

/// What a host holds: its registry and its backends.
#[derive(Default)]
struct Host {
    registry: Registry,
    backends: Vec<Arc<dyn Backend>>,
    set: PluginSet,
}

impl Host {
    fn plans(&self) -> Result<(), String> {
        let backends: Vec<&dyn Backend> = self.backends.iter().map(|b| &**b).collect();
        plan(&triple(), &self.registry, &backends, &Config::default())
            .map(drop)
            .map_err(|error| error.to_string())
    }
}

#[test]
fn a_plugin_taken_out_leaves_nothing_and_its_library_closes() {
    let _inside = inside();
    let mut host = Host::default();
    let plugin = Loader::new().open(library()).expect("the plugin loads");
    let ids: Vec<String> = plugin.nodes().iter().map(|node| node.id.clone()).collect();
    let added = host
        .set
        .add(plugin, &mut host.registry, &mut host.backends)
        .expect("joins");
    let probe = added.generation_probe();
    drop(added);
    host.plans().expect("the graph plans on the plugin");

    let taken = host
        .set
        .take_out("node-plugin", &mut host.registry, &mut host.backends)
        .expect("held");
    assert_eq!(taken.generation, 1);
    for id in &ids {
        assert!(taken.nodes.contains(id), "{id} is reported taken");
        assert!(host.registry.entry(id).is_none(), "{id} left the registry");
    }
    assert_eq!(host.registry.entries().count(), 0, "every node of it went");
    assert!(host.backends.is_empty());
    assert!(taken.library_closed);
    assert!(probe.upgrade().is_none(), "the library is closed");
    let refused = host.plans().expect_err("the node is gone");
    assert!(refused.contains("np.triple"), "{refused}");
    assert!(
        host.set
            .take_out("node-plugin", &mut host.registry, &mut host.backends)
            .is_none(),
        "a second take-out finds nothing"
    );
}

#[test]
fn a_plugin_loads_again_after_a_take_out_and_promotes_nothing_new() {
    let _inside = inside();
    let mut host = Host::default();
    let mut loader = Loader::new();
    let first = loader.open(library()).expect("the plugin loads");
    host.set
        .add(first, &mut host.registry, &mut host.backends)
        .expect("joins");
    host.set
        .take_out("node-plugin", &mut host.registry, &mut host.backends)
        .expect("held");
    let promoted = promoted_declarations();
    let again = loader.open(library()).expect("loads again");
    let again = host
        .set
        .add(again, &mut host.registry, &mut host.backends)
        .expect("joins again");
    assert_eq!(again.generation().number(), 2);
    assert_eq!(
        promoted_declarations(),
        promoted,
        "the same declarations, reused"
    );
    host.plans().expect("the graph plans on the new generation");
}

#[test]
fn a_held_value_of_the_plugin_keeps_its_library_open_after_the_take_out() {
    let _inside = inside();
    let mut host = Host::default();
    let plugin = Loader::new().open(library()).expect("the plugin loads");
    let added = host
        .set
        .add(plugin, &mut host.registry, &mut host.backends)
        .expect("joins");
    let probe = added.generation_probe();
    let held = added.share(b"held past the take-out");
    drop(added);

    let taken = host
        .set
        .take_out("node-plugin", &mut host.registry, &mut host.backends)
        .expect("held");
    assert!(!taken.library_closed, "a value of it is held");
    assert!(probe.upgrade().is_some());
    assert_eq!(held.bytes(), b"held past the take-out");
    drop(held);
    assert!(probe.upgrade().is_none(), "the last value closed it");
}
