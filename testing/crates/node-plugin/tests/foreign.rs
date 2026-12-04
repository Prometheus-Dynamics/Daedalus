//! A `#[node]` parameter or result of a type held by a foreign handle takes and gives the handle
//! as it is, linked into a host or loaded as a plugin: the host's value reaches a plugin's node by
//! reference and comes back without keeping the plugin, a value the plugin made keeps its library
//! until it is let go, and the value behind a handle is never copied.

use std::ffi::c_void;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use daedalus_abi::{ForeignHandle, provide_foreign};
use daedalus_cpu::CpuBackend;
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{Loader, Plugin, PluginBackend};
use daedalus_node_plugin::{MADE_TAG, NODES, ProbeFace, ProbeTable};
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::Registry;
use daedalus_types::TypeKey;

/// What the host owns behind its probes.
struct Thing;

const HOST_TAG: u32 = 77;

extern "C" fn host_tag(_: *const c_void) -> u32 {
    HOST_TAG
}

static HOST_TABLE: ProbeTable = ProbeTable { tag: host_tag };
provide_foreign!(Thing: ProbeFace = &HOST_TABLE);

const PROBE: &str = "np.probe";

/// The tests count references and generations, so they run one at a time.
static ONE: Mutex<()> = Mutex::new(());

fn one() -> MutexGuard<'static, ()> {
    ONE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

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

/// `host.x` (of type `input`) through each node in turn, each given as its id, input and output,
/// to `host.out` (of type `output`).
fn chain(input: &str, nodes: &[(&str, &str, &str)], output: &str) -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), input.to_string());
    bridge
        .port_types
        .insert("out".to_string(), output.to_string());
    let mut docs = vec![bridge];
    let mut edges = Vec::new();
    let mut last = (0, "x");
    for (at, (id, input, output)) in nodes.iter().enumerate() {
        docs.push(NodeDoc::new(*id));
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

fn plugin() -> Arc<Plugin> {
    Arc::new(Loader::new().open(library()).expect("the plugin loads"))
}

/// The graph planned with the loaded plugin's nodes, its backend listing the probe as foreign.
fn loaded(plugin: &Arc<Plugin>, graph: &GraphBody) -> LoadedHost {
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    let backend = PluginBackend::new(Arc::clone(plugin), 0).with_foreign(TypeKey::new(PROBE));
    let planned = plan(graph, &registry, &[&backend], &Config::default()).expect("it plans");
    host(planned)
}

/// The graph planned with the nodes linked into this test.
fn linked(graph: &GraphBody) -> LoadedHost {
    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("the nodes register");
    let planned = plan(graph, &registry, &[&CpuBackend], &Config::default()).expect("it plans");
    host(planned)
}

fn host(planned: Planned) -> LoadedHost {
    LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads")
}

fn feed(host: &mut LoadedHost, thing: &Arc<Thing>) {
    let handle = ForeignHandle::from_arc::<Thing, ProbeFace>(Arc::clone(thing));
    host.host().feed_foreign("x", handle).expect("a feed");
}

fn tag_of(value: &daedalus_value::Value) -> u32 {
    let view = value
        .foreign_handle()
        .expect("a foreign value")
        .view::<ProbeFace>()
        .expect("the probe's interface");
    (view.vtable().tag)(view.data())
}

/// A host's probe through `np.probe_pass` and back, in `host`: the same value, by reference.
fn passes_as_it_is(host: &mut LoadedHost) {
    let thing = Arc::new(Thing);
    for _ in 0..50 {
        feed(host, &thing);
        host.step().expect("a tick");
        let value = host
            .host()
            .take_value("out")
            .expect("a take")
            .expect("the node gave its probe on");
        assert_eq!(
            value.foreign_handle().map(|handle| handle.data()),
            Some(Arc::as_ptr(&thing).cast()),
            "the same value, in place"
        );
        assert_eq!(tag_of(&value), HOST_TAG);
        assert_eq!(
            Arc::strong_count(&thing),
            2,
            "one reference crossed, none was added"
        );
        drop(value);
        assert_eq!(Arc::strong_count(&thing), 1, "and it was let go once");
    }
}

#[test]
fn a_host_probe_crosses_a_plugins_node_and_back_as_it_is() {
    let _one = one();
    let plugin = plugin();
    let graph = chain(PROBE, &[("np.probe_pass", "probe", "probe")], PROBE);
    let mut host = loaded(&plugin, &graph);
    passes_as_it_is(&mut host);
    // The value is the host's, so holding it keeps nothing of the plugin's.
    let thing = Arc::new(Thing);
    feed(&mut host, &thing);
    host.step().expect("a tick");
    let value = host.host().take_value("out").expect("a take");
    let probe = plugin.generation_probe();
    drop(host);
    drop(plugin);
    assert!(
        probe.upgrade().is_none(),
        "a host's value handed on keeps no plugin loaded"
    );
    assert_eq!(value.as_ref().map(tag_of), Some(HOST_TAG));
}

#[test]
fn a_host_probe_crosses_a_linked_node_as_it_is() {
    let _one = one();
    let graph = chain(PROBE, &[("np.probe_pass", "probe", "probe")], PROBE);
    passes_as_it_is(&mut linked(&graph));
}

#[test]
fn a_plugins_node_reads_a_probe_where_it_is() {
    let _one = one();
    let plugin = plugin();
    let graph = chain(PROBE, &[("np.probe_tag", "probe", "y")], "u32");
    for mut host in [loaded(&plugin, &graph), linked(&graph)] {
        let thing = Arc::new(Thing);
        feed(&mut host, &thing);
        host.step().expect("a tick");
        assert_eq!(
            host.host().take_copy::<u32>("out").expect("a take"),
            Some(HOST_TAG)
        );
        assert_eq!(Arc::strong_count(&thing), 1, "read, and let go once");
    }
}

#[test]
fn a_probe_a_plugin_made_keeps_its_library_until_let_go() {
    let _one = one();
    let plugin = plugin();
    let graph = chain("u32", &[("np.probe_make", "x", "probe")], PROBE);
    let mut host = loaded(&plugin, &graph);
    host.host()
        .feed_inline("x", &3u32.to_le_bytes())
        .expect("a feed");
    host.step().expect("a tick");
    let value = host
        .host()
        .take_value("out")
        .expect("a take")
        .expect("the plugin made a probe");
    let probe = plugin.generation_probe();
    drop(host);
    drop(plugin);
    assert!(
        probe.upgrade().is_some(),
        "the probe's functions are the plugin's, so its library stays while it is held"
    );
    assert_eq!(tag_of(&value), MADE_TAG, "the plugin's own code answers");
    drop(value);
    assert!(probe.upgrade().is_none(), "let go, the library retires");
}

#[test]
fn a_probe_goes_from_node_to_node_loaded_or_linked() {
    let _one = one();
    let plugin = plugin();
    let graph = chain(
        "u32",
        &[
            ("np.probe_make", "x", "probe"),
            ("np.probe_pass", "probe", "probe"),
            ("np.probe_tag", "probe", "y"),
        ],
        "u32",
    );
    for mut host in [loaded(&plugin, &graph), linked(&graph)] {
        for x in 0..20u32 {
            host.host()
                .feed_inline("x", &x.to_le_bytes())
                .expect("a feed");
            host.step().expect("a tick");
            assert_eq!(
                host.host().take_copy::<u32>("out").expect("a take"),
                Some(MADE_TAG)
            );
        }
    }
}

#[test]
fn a_probe_two_nodes_read_is_taken_by_one_and_read_by_the_other() {
    let _one = one();
    let plugin = plugin();
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for (port, ty) in [("x", PROBE), ("out", PROBE), ("n", "u32")] {
        bridge.port_types.insert(port.to_string(), ty.to_string());
    }
    let graph = GraphBody {
        nodes: vec![
            bridge,
            NodeDoc::new("np.probe_pass"),
            NodeDoc::new("np.probe_tag"),
        ],
        edges: vec![
            edge(0, "x", 1, "probe"),
            edge(0, "x", 2, "probe"),
            edge(1, "probe", 0, "out"),
            edge(2, "y", 0, "n"),
        ],
        groups: Vec::new(),
    };
    for mut host in [loaded(&plugin, &graph), linked(&graph)] {
        let thing = Arc::new(Thing);
        let mut steady = None;
        for _ in 0..20 {
            feed(&mut host, &thing);
            host.step().expect("a tick");
            assert_eq!(
                host.host().take_copy::<u32>("n").expect("a take"),
                Some(HOST_TAG)
            );
            let value = host.host().take_value("out").expect("a take");
            assert_eq!(value.as_ref().map(tag_of), Some(HOST_TAG));
            drop(value);
            // The slot two nodes read keeps the latest value until the next replaces it.
            let held = Arc::strong_count(&thing);
            assert_eq!(
                *steady.get_or_insert(held),
                held,
                "no count is added or lost"
            );
        }
        drop(host);
        assert_eq!(Arc::strong_count(&thing), 1, "let go with the host, once");
    }
}

fn build_foreign_fixture(dir: &str, flags: Option<&str>) -> PathBuf {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/dylib-foreign/Cargo.toml");
    let target = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(dir);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let mut command = std::process::Command::new(cargo);
    command
        .args(["build", "-q", "--manifest-path"])
        .arg(manifest)
        .arg("--target-dir")
        .arg(&target);
    if let Some(flags) = flags {
        let mut all = std::env::var("RUSTFLAGS").unwrap_or_default();
        all.push(' ');
        all.push_str(flags);
        command.env("RUSTFLAGS", all.trim());
    }
    let status = command.status().expect("cargo runs");
    assert!(status.success(), "dylib-foreign builds");
    target.join("debug").join(format!(
        "{}daedalus_dylib_foreign_fixture{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ))
}

fn copy_lib(src: &std::path::Path, name: &str) -> PathBuf {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("node-plugin-foreign-copies");
    std::fs::create_dir_all(&dir).expect("tmp dir");
    let dest = dir.join(format!("{name}{}", std::env::consts::DLL_SUFFIX));
    let _ = std::fs::remove_file(&dest);
    std::fs::copy(src, &dest).expect("copy library");
    dest
}

#[test]
fn two_cdylib_plugins_in_plugin_set_exchange_refused_foreign_handle_zero_copy_zero_alloc() {
    let _one = one();
    let producer_path = copy_lib(
        &build_foreign_fixture("dylib-foreign-fixture", None),
        "producer-zero-alloc",
    );
    let consumer_path = copy_lib(&library(), "consumer-zero-alloc");

    let mut loader = Loader::new();
    let producer = loader.open(&producer_path).expect("producer loads");
    let consumer = loader.open(&consumer_path).expect("consumer loads");

    // `daedalus_cpu_plugin::export_nodes!` automatically discovers ForeignTyped ports and
    // CopyRule::Refused from `#[node]` signatures with zero manual annotations.
    assert!(
        consumer
            .foreign_types()
            .contains(&TypeKey::new("fixture.refused_handle")),
        "consumer auto-declared fixture.refused_handle: {:?}",
        consumer.foreign_types()
    );
    assert!(
        consumer.foreign_types().contains(&TypeKey::new(PROBE)),
        "consumer auto-declared np.probe: {:?}",
        consumer.foreign_types()
    );
    assert!(
        consumer
            .refused()
            .iter()
            .any(|key| key == "fixture.refused_handle"),
        "consumer auto-declared CopyRule::Refused for fixture.refused_handle: {:?}",
        consumer.refused()
    );

    let mut set = daedalus_loader::PluginSet::new();
    let mut registry = Registry::new();
    let mut backends: Vec<Arc<dyn daedalus_backend::Backend>> = Vec::new();
    set.add(producer, &mut registry, &mut backends)
        .expect("producer joins PluginSet");
    set.add(consumer, &mut registry, &mut backends)
        .expect("consumer joins PluginSet");

    assert_eq!(
        registry.copy_rule(&TypeKey::new("fixture.refused_handle")),
        daedalus_types::CopyRule::Refused,
        "PluginSet registered CopyRule::Refused"
    );
    let known = set.foreign_types();
    assert!(known.contains(&TypeKey::new("fixture.refused_handle")));
    assert!(known.contains(&TypeKey::new("fixture.handle")));
    assert!(known.contains(&TypeKey::new(PROBE)));

    let graph = chain(
        "u32",
        &[
            ("foreign.make_refused", "in", "out"),
            ("np.refused_tag", "handle", "y"),
        ],
        "u32",
    );
    let refs: Vec<&dyn daedalus_backend::Backend> = backends.iter().map(|b| b.as_ref()).collect();
    let planned = plan(&graph, &registry, &refs, &Config::default())
        .expect("two cdylib plugins exchange CopyRule::Refused foreign handle without copies");
    let explained = daedalus_planner::explain::explain_plan(&planned);
    let edge_between = explained
        .edges
        .iter()
        .find(|edge| edge.from_node == 1 && edge.to_node == 2)
        .expect("edge from producer to consumer");
    assert!(
        edge_between.transfer.is_empty()
            && edge_between.conversion.is_empty()
            && edge_between.in_place,
        "zero transfers and in-place read between cdylib plugins sharing plugin.host: {edge_between:?}"
    );

    let mut host = host(planned);
    // Warm up the foreign record pool and producer's OnceLock.
    let mut expected = None;
    for tick in 0..10u32 {
        host.host()
            .feed_inline("x", &tick.to_le_bytes())
            .expect("feed");
        host.step().expect("step");
        let got = host
            .host()
            .take_copy::<u32>("out")
            .expect("take")
            .expect("output");
        assert_eq!(got >> 24, 5, "fixture:probe tag is 5");
        let first = *expected.get_or_insert(got);
        assert_eq!(got, first, "same underlying data() pointer on every tick");
    }

    let expected = expected.expect("warmup output");
    let records_before = daedalus_value::foreign::foreign_records_made();
    let mut host_allocs = 0usize;
    let (_, counted) = daedalus_abi::counting::counted(|| {
        for tick in 10..110u32 {
            host.host()
                .feed_inline("x", &tick.to_le_bytes())
                .expect("feed");
            host.step().expect("step");
            let got = host
                .host()
                .take_copy::<u32>("out")
                .expect("take")
                .expect("output");
            assert_eq!(
                got, expected,
                "zero copies: exact same tag and data pointer"
            );
        }
    });
    host_allocs += counted;
    assert_eq!(
        daedalus_value::foreign::foreign_records_made(),
        records_before,
        "steady-state ticks reuse pooled ForeignRecord slots"
    );
    assert_eq!(
        host_allocs, 0,
        "steady-state ticks allocate nothing on the host heap"
    );

    drop(host);
    let taken_a = set
        .take_out("dylib-foreign-fixture", &mut registry, &mut backends)
        .expect("producer takes out");
    let taken_b = set
        .take_out("node-plugin", &mut registry, &mut backends)
        .expect("consumer takes out");
    assert!(taken_a.library_closed, "producer library closed cleanly");
    assert!(taken_b.library_closed, "consumer library closed cleanly");
}

#[test]
fn plugin_set_refuses_baseline_plugin_from_other_plugins_declared_foreign_type_in_either_order() {
    let _one = one();
    let baseline_src = build_foreign_fixture(
        "dylib-foreign-fixture-baseline",
        Some("--cfg daedalus_abi_baseline"),
    );
    let consumer_src = library();

    for baseline_first in [true, false] {
        let tag = if baseline_first {
            "baseline-first"
        } else {
            "modern-first"
        };
        let mut loader = Loader::new();
        let baseline = loader
            .open(copy_lib(&baseline_src, &format!("base-{tag}")))
            .expect("baseline loads");
        let consumer = loader
            .open(copy_lib(&consumer_src, &format!("cons-{tag}")))
            .expect("consumer loads");

        let mut set = daedalus_loader::PluginSet::new();
        let mut registry = Registry::new();
        let mut backends: Vec<Arc<dyn daedalus_backend::Backend>> = Vec::new();
        if baseline_first {
            set.add(baseline, &mut registry, &mut backends)
                .expect("baseline joins");
            set.add(consumer, &mut registry, &mut backends)
                .expect("consumer joins");
        } else {
            set.add(consumer, &mut registry, &mut backends)
                .expect("consumer joins");
            set.add(baseline, &mut registry, &mut backends)
                .expect("baseline joins");
        }

        let graph = chain(
            "fixture.refused_handle",
            &[("foreign.read_refused", "in", "out")],
            "fixture.refused_handle",
        );
        let refs: Vec<&dyn daedalus_backend::Backend> =
            backends.iter().map(|b| b.as_ref()).collect();
        let refused = plan(&graph, &registry, &refs, &Config::default())
            .expect_err("baseline plugin must be refused regardless of load order");
        let words = refused.to_string();
        assert!(
            words.contains("foreign.read_refused.in")
                && words.contains("`fixture.refused_handle`")
                && words.contains("built before foreign cells"),
            "baseline_first={baseline_first}: {words}"
        );
    }
}
