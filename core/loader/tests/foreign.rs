//! Values owned through a foreign handle cross a plugin's boundary as they are: the host's handle
//! reaches a plugin's node by reference and comes back, and a handle a plugin made keeps its
//! library until the last holder lets it go. A plugin built before foreign cells is never given
//! one, and a cell no host knows is a fault, named.

use crate::support;

use std::ffi::c_void;
use std::sync::{Arc, Mutex};

use daedalus_abi::testing::{release, run_once};
use daedalus_abi::{
    BoundaryPort, ForeignHandle, Slot, SlotState, Slots, StepCx, StepEnd, foreign_interface,
    provide_foreign,
};
use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{Loader, Plugin, PluginBackend, RegionIn};
use daedalus_planner::{Config, plan};
use daedalus_registry::Registry;
use daedalus_types::TypeKey;
use support::{copy_foreign_fixture, foreign_baseline_library};

// The same interface as the fixture's: the same key, version and field text.
foreign_interface! {
    pub interface Probe("fixture:probe", version = 1);
    pub struct ProbeTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

foreign_interface! {
    pub interface Other("fixture:other", version = 1);
    pub struct OtherTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

/// What the host owns behind its handles.
struct Thing;

extern "C" fn tag_77(_: *const c_void) -> u32 {
    77
}

static PROBE: ProbeTable = ProbeTable { tag: tag_77 };
static OTHER: OtherTable = OtherTable { tag: tag_77 };
provide_foreign!(Thing: Probe = &PROBE);
provide_foreign!(Thing: Other = &OTHER);

/// What the host owns behind a handle that offers both interfaces.
struct Both;

daedalus_abi::provide_foreign_set!(Both: [Other = &OTHER, Probe = &PROBE]);

/// The foreign tests count this build's records, so they run one at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

const HANDLE: &str = "fixture.handle";

fn edge(from: u32, from_port: &str, to: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: to_port.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

/// `host.x` (of type `input`) into `node`, whose output is `host.out` (a handle).
fn graph(node: &str, input: &str) -> GraphBody {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.label = Some("io".to_string());
    bridge.port_types.insert("x".to_string(), input.to_string());
    bridge
        .port_types
        .insert("out".to_string(), HANDLE.to_string());
    GraphBody {
        nodes: vec![bridge, NodeDoc::new(node)],
        edges: vec![edge(0, "x", 1, "in"), edge(1, "out", 0, "out")],
        groups: Vec::new(),
    }
}

fn open(plugin: std::path::PathBuf) -> (Arc<Plugin>, Registry) {
    let plugin = Arc::new(Loader::new().open(plugin).expect("the fixture loads"));
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    (plugin, registry)
}

fn host(plugin: &Arc<Plugin>, registry: &Registry, node: &str, input: &str) -> LoadedHost {
    let backend = PluginBackend::new(Arc::clone(plugin), 0).with_foreign(TypeKey::new(HANDLE));
    let planned = plan(
        &graph(node, input),
        registry,
        &[&backend],
        &Config::default(),
    )
    .expect("the graph plans");
    LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads")
}

#[test]
fn only_a_plugin_built_with_the_room_knows_foreign_cells() {
    let (now, _) = open(copy_foreign_fixture("knows"));
    assert!(now.backends()[0].knows_foreign());
    let (before, _) = open(foreign_baseline_library());
    assert!(!before.backends()[0].knows_foreign());
}

#[test]
fn a_host_handle_crosses_to_a_plugin_and_back_as_it_is() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (plugin, registry) = open(copy_foreign_fixture("crosses"));
    let mut host = host(&plugin, &registry, "foreign.read", HANDLE);
    let thing = Arc::new(Thing);
    let mut made_after_warmup = 0;
    for round in 0..200 {
        let handle = ForeignHandle::from_arc::<Thing, Probe>(Arc::clone(&thing));
        host.host().feed_foreign("x", handle).expect("a feed");
        host.step().expect("a tick");
        let value = host
            .host()
            .take_value("out")
            .expect("a take")
            .expect("the node handed its input on");
        let back = value.foreign_handle().expect("a foreign value");
        assert_eq!(
            back.data(),
            Arc::as_ptr(&thing).cast(),
            "the same value, in place"
        );
        assert_eq!(
            back.view::<Probe>().map(|v| (v.vtable().tag)(v.data())),
            Ok(77)
        );
        assert_eq!(
            Arc::strong_count(&thing),
            2,
            "one reference crossed, none was added"
        );
        drop(value);
        assert_eq!(Arc::strong_count(&thing), 1, "and it was let go once");
        if round == 10 {
            made_after_warmup = daedalus_value::foreign::foreign_records_made();
        }
    }
    assert_eq!(
        daedalus_value::foreign::foreign_records_made(),
        made_after_warmup,
        "a steady stream reuses its records"
    );
    // A value left in the host, never taken, is let go with the host, once.
    let handle = ForeignHandle::from_arc::<Thing, Probe>(Arc::clone(&thing));
    host.host().feed_foreign("x", handle).expect("a feed");
    host.step().expect("a tick");
    assert_eq!(Arc::strong_count(&thing), 2, "held in the output's queue");
    drop(host);
    assert_eq!(Arc::strong_count(&thing), 1, "let go with the host");
}

#[test]
fn a_handle_of_another_interface_is_refused_naming_both() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (plugin, registry) = open(copy_foreign_fixture("another"));
    let mut host = host(&plugin, &registry, "foreign.read", HANDLE);
    let handle = ForeignHandle::from_arc::<Thing, Other>(Arc::new(Thing));
    host.host().feed_foreign("x", handle).expect("a feed");
    let _ = host.step();
    let reasons: Vec<String> = host
        .fault_reports()
        .map(|report| report.reason().to_owned())
        .collect();
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("`fixture:probe` v1")
                && reason.contains("`fixture:other` v1")),
        "the plugin's refusal names both interfaces: {reasons:?}"
    );
}

#[test]
fn a_plugin_made_handle_keeps_its_library_until_let_go() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (plugin, registry) = open(copy_foreign_fixture("made"));
    let mut host = host(&plugin, &registry, "foreign.make", "u32");
    host.host()
        .feed_inline("x", &3u32.to_le_bytes())
        .expect("a feed");
    host.step().expect("a tick");
    let value = host
        .host()
        .take_value("out")
        .expect("a take")
        .expect("the plugin made a handle");
    let probe = plugin.generation_probe();
    drop(host);
    drop(registry);
    drop(plugin);
    assert!(
        probe.upgrade().is_some(),
        "the handle's functions are the plugin's, so its library stays while it is held"
    );
    let view = value
        .foreign_handle()
        .expect("a foreign value")
        .view::<Probe>()
        .expect("the plugin's interface");
    assert_eq!(
        (view.vtable().tag)(view.data()),
        5,
        "the plugin's own code answers"
    );
    drop(value);
    assert!(probe.upgrade().is_none(), "let go, the library retires");
}

#[test]
fn a_plugin_built_before_foreign_cells_is_never_given_one() {
    let (plugin, registry) = open(foreign_baseline_library());
    let backend = PluginBackend::new(Arc::clone(&plugin), 0).with_foreign(TypeKey::new(HANDLE));
    let refused = plan(
        &graph("foreign.read", HANDLE),
        &registry,
        &[&backend],
        &Config::default(),
    )
    .expect_err("no move hands a foreign value to an older plugin");
    let words = refused.to_string();
    assert!(
        words.contains("foreign.read.in")
            && words.contains("`fixture.handle`")
            && words.contains("built before foreign cells"),
        "the refusal names the node, the port and the type: {words}"
    );
}

fn port(node: u32) -> BoundaryPort {
    BoundaryPort {
        node,
        port: 0,
        reserved: 0,
        type_index: 0,
        slot: 0,
    }
}

/// Runs `node` once on `number`, and gives what it ended with, its reason and its output cell.
fn run_alone(node: &'static str, number: u32) -> (StepEnd, String, Slot) {
    // A copy of its own for each run, so two tests never open one file while it is written.
    let (plugin, _) = open(copy_foreign_fixture(&format!("{node}-{number}")));
    let backend = &plugin.backends()[0];
    let (nodes, inputs, outputs) = (vec![node], vec![port(0)], vec![port(0)]);
    let region = RegionIn {
        nodes: &nodes,
        inputs: &inputs,
        outputs: &outputs,
        consts: &[],
        inner: &[],
    };
    let mut step = backend
        .compile(&region)
        .expect("compiles")
        .pop()
        .expect("a unit")
        .step;
    let mut number = number.to_le_bytes();
    let mut cells = [
        Slot {
            state: SlotState::Full as u32,
            owner: 1,
            data: number.as_mut_ptr(),
            len: 4,
            cap: 4,
            ..Slot::EMPTY
        },
        Slot::EMPTY,
    ];
    let mut cx = StepCx::new();
    let end = run_once(&mut step, &mut Slots::of(&mut cells), &mut cx);
    let reason = cx.reason().to_owned();
    release(step);
    (end, reason, cells[1])
}

#[test]
fn an_owner_word_the_host_does_not_know_is_a_fault_named() {
    let (end, reason, out) = run_alone("foreign.bad_owner", 99);
    assert!(matches!(end, StepEnd::Fault), "{reason}");
    assert!(reason.contains("owner word 99"), "{reason}");
    assert_eq!(
        out.state,
        SlotState::Empty as u32,
        "nothing is read from it"
    );
}

#[test]
fn a_rust_value_in_the_plugins_own_layout_is_a_fault_named() {
    // Owner word 5 is a value held by an `Arc` of the writer's build: the host would rebuild it,
    // and drop it, as its own.
    let (end, reason, out) = run_alone("foreign.bad_owner", 5);
    assert!(matches!(end, StepEnd::Fault), "{reason}");
    assert!(reason.contains("owner word 5 on output 0"), "{reason}");
    assert!(reason.contains("only the plugin's build"), "{reason}");
    assert_eq!(
        out.state,
        SlotState::Empty as u32,
        "nothing is read from it"
    );
}

#[test]
fn a_foreign_mark_with_nothing_written_is_a_fault() {
    let (end, reason, out) = run_alone("foreign.unwritten", 3);
    assert!(matches!(end, StepEnd::Fault), "{reason}");
    assert!(reason.contains("never wrote"), "{reason}");
    assert_eq!(out.state, SlotState::Empty as u32);
}

/// Runs `foreign.read` of `library` once on a cell holding `handle`, and gives what it ended with
/// and its reason. Both cells' counts are let go after.
fn read_alone(library: std::path::PathBuf, handle: ForeignHandle) -> (StepEnd, String) {
    let (plugin, _) = open(library);
    let backend = &plugin.backends()[0];
    let (nodes, inputs, outputs) = (vec!["foreign.read"], vec![port(0)], vec![port(0)]);
    let region = RegionIn {
        nodes: &nodes,
        inputs: &inputs,
        outputs: &outputs,
        consts: &[],
        inner: &[],
    };
    let mut step = backend
        .compile(&region)
        .expect("compiles")
        .pop()
        .expect("a unit")
        .step;
    let shared = daedalus_abi::SharedForeign::new(handle);
    let data = shared.handle().data();
    let record = shared.into_record();
    let mut cells = [
        Slot {
            state: SlotState::Full as u32,
            owner: daedalus_abi::OWNER_FOREIGN,
            data: data.cast::<u8>().cast_mut(),
            cap: record.as_ptr().expose_provenance(),
            ..Slot::EMPTY
        },
        Slot::EMPTY,
    ];
    let mut cx = StepCx::new();
    let end = run_once(&mut step, &mut Slots::of(&mut cells), &mut cx);
    let reason = cx.reason().to_owned();
    release(step);
    for cell in &cells {
        if cell.state == SlotState::Full as u32 && cell.owner == daedalus_abi::OWNER_FOREIGN {
            let record = std::ptr::with_exposed_provenance_mut(cell.cap);
            // SAFETY: a full foreign cell holds one count on its record, let go here once.
            drop(unsafe {
                daedalus_abi::SharedForeign::from_record(std::ptr::NonNull::new(record).unwrap())
            });
        }
    }
    (end, reason)
}

#[test]
fn a_reader_built_before_interface_sets_names_the_set_it_was_given() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let both = Arc::new(Both);
    let handle = ForeignHandle::from_arc_set(Arc::clone(&both));
    let (end, reason) = read_alone(foreign_baseline_library(), handle);
    assert!(matches!(end, StepEnd::Fault), "{reason}");
    assert!(
        reason.contains("`fixture:probe` v1") && reason.contains("`daedalus:interfaces` v1"),
        "the older reader names what it wanted and the set it found: {reason}"
    );
    assert_eq!(Arc::strong_count(&both), 1, "let go once");
}

#[test]
fn a_reader_built_with_interface_sets_finds_its_interface_in_one() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let both = Arc::new(Both);
    let handle = ForeignHandle::from_arc_set(Arc::clone(&both));
    let (end, reason) = read_alone(copy_foreign_fixture("set"), handle);
    assert!(matches!(end, StepEnd::Done), "{reason}");
    assert_eq!(Arc::strong_count(&both), 1, "let go once");
}

/// The note `explain_plan` gives the unit of `foreign.bad_owner` (numbers in and out), planned
/// with the plugin at `library`.
fn decodes_note(library: std::path::PathBuf) -> Option<String> {
    let (plugin, registry) = open(library);
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "out"] {
        bridge
            .port_types
            .insert(port.to_string(), "u32".to_string());
    }
    let graph = GraphBody {
        nodes: vec![bridge, NodeDoc::new("foreign.bad_owner")],
        edges: vec![edge(0, "x", 1, "in"), edge(1, "out", 0, "out")],
        groups: Vec::new(),
    };
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let planned = plan(&graph, &registry, &[&backend], &Config::default()).expect("it plans");
    let explain = daedalus_planner::explain::explain_plan(&planned);
    let unit = explain
        .units
        .iter()
        .find(|unit| unit.covers == [1])
        .expect("the node's unit");
    unit.decodes_note.clone()
}

#[test]
fn a_plugin_built_before_decodes_were_reported_reads_as_none_reported() {
    assert_eq!(
        decodes_note(foreign_baseline_library()),
        Some("none reported".to_string()),
        "a plugin that can't say is not taken to decode nothing"
    );
    assert_eq!(
        decodes_note(copy_foreign_fixture("decodes")),
        None,
        "a plugin that says it decodes nothing, does"
    );
}

/// Run by [`a_plugin_that_cannot_declare_a_node_is_refused_in_words`] in a process of its own,
/// where the fixture refuses. Alone, it has nothing to do.
#[test]
fn a_refusing_plugin_loads_in_its_own_process() {
    if std::env::var_os("DAEDALUS_FIXTURE_REFUSES").is_none() {
        return;
    }
    let Err(refused) = Loader::new().open(copy_foreign_fixture("refuses")) else {
        panic!("a plugin that can't declare a node does not load");
    };
    assert!(
        matches!(refused, daedalus_loader::LoadError::Declined { .. }),
        "{refused}"
    );
    assert!(
        refused.to_string().ends_with(
            ": the plugin refused to load: node `foreign.keyless` can't be exported: its input \
             `a` has a type with no key of its own"
        ),
        "{refused}"
    );
}

#[test]
fn a_plugin_that_cannot_declare_a_node_is_refused_in_words() {
    // In a process of its own, so no other test's load of the fixture sees it refuse.
    let child = std::process::Command::new(std::env::current_exe().expect("the test's own path"))
        .args([
            "--exact",
            &own_test("a_refusing_plugin_loads_in_its_own_process"),
        ])
        .env("DAEDALUS_FIXTURE_REFUSES", "1")
        .output()
        .expect("the test runs itself");
    let said = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "{said}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    // The child ran the test, not none: a name that matched nothing passes too.
    assert!(said.contains("1 passed"), "{said}");
}

/// A test's name as its binary lists it: the module path within the crate, then the name.
fn own_test(name: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    }
}

#[test]
fn a_plugin_built_before_declarations_crossed_is_its_ports_and_refuses_a_config_in_words() {
    let words =
        "`dylib-foreign-fixture` was built before node declarations crossed; build it again";
    let (now, _) = open(copy_foreign_fixture("declares"));
    assert!(now.nodes().iter().all(|node| node.ports_only.is_none()));
    let (before, registry) = open(foreign_baseline_library());
    for node in before.nodes() {
        assert_eq!(node.ports_only.as_deref(), Some(words), "{}", node.id);
        assert!(node.config.is_empty() && node.summary.is_empty());
    }
    let make = registry.entry("foreign.make").expect("the node joined");
    assert_eq!(make.ports_only(), Some(words));
    assert_eq!(make.decl.inputs.len(), 1, "its ports arrive as they did");
    let mut config = graph("foreign.make", "u32");
    config.nodes[1].consts.insert(
        "config".to_string(),
        daedalus_graph::Lit::Struct(Vec::new()),
    );
    let backend = PluginBackend::new(Arc::clone(&before), 0).with_foreign(TypeKey::new(HANDLE));
    let error = plan(&config, &registry, &[&backend], &Config::default())
        .expect_err("a config on a node of its ports alone is refused");
    let said = format!("{error:?}");
    assert!(said.contains(words), "{said}");
    assert!(said.contains("PortsOnly"), "{said}");
}

/// A service host's node listing marks a node of a plugin that sent no declaration bytes as
/// its ports alone, and one of a plugin built now as not.
#[test]
fn a_plugin_built_before_declarations_crossed_lists_its_nodes_as_ports_only() {
    let listed = |library| {
        let (_plugin, registry) = open(library);
        let host = daedalus_host::listen::ServiceHost::builder(registry).build();
        let (nodes, next) = host.node_page(None, None, None, 0).expect("a page");
        assert_eq!(next, None);
        assert!(nodes.iter().any(|node| node.id == "foreign.make"));
        nodes
    };
    for node in listed(foreign_baseline_library()) {
        assert!(node.ports_only, "{}", node.id);
        assert!(
            !node.inputs.is_empty() || !node.outputs.is_empty(),
            "{}",
            node.id
        );
    }
    for node in listed(copy_foreign_fixture("lists")) {
        assert!(!node.ports_only, "{}", node.id);
    }
}

/// What a patch of the constant on `foreign.bad_owner`'s input says, with the plugin at
/// `library`: the node is given its input as a constant, and its output goes to the host.
fn patched(library: std::path::PathBuf) -> daedalus_host::PatchError {
    let (plugin, registry) = open(library);
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let mut node = NodeDoc::new("foreign.bad_owner");
    node.label = Some("bad".to_string());
    node.consts
        .insert("in".to_string(), daedalus_graph::Lit::Int(3));
    let graph = GraphBody {
        nodes: vec![bridge, node],
        edges: vec![edge(1, "out", 0, "out")],
        groups: Vec::new(),
    };
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let planned = plan(&graph, &registry, &[&backend], &Config::default()).expect("it plans");
    let mut host = LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads");
    host.patch_const("bad", "in", daedalus_graph::Lit::Int(4))
        .expect_err("no step of the fixture takes a later value")
}

#[test]
fn a_plugin_built_before_constants_could_be_patched_across_is_refused_in_words() {
    let before = patched(foreign_baseline_library());
    assert_eq!(
        before.to_string(),
        "const `bad.in` was refused: `dylib-foreign-fixture` was built before constants could be \
         patched across; build it again"
    );
    // Built now, its node says no step reads the constant: a plain node registers no reader.
    let now = patched(copy_foreign_fixture("patches"));
    assert!(
        matches!(now, daedalus_host::PatchError::NotRead { .. }),
        "{now}"
    );
}

#[test]
fn plugin_set_auto_discovers_foreign_types_and_copy_refusals() {
    let mut set = daedalus_loader::PluginSet::new();
    let mut registry = Registry::new();
    let mut backends: Vec<Arc<dyn daedalus_backend::Backend>> = Vec::new();

    let plugin = Loader::new()
        .open(copy_foreign_fixture("set-auto"))
        .expect("the fixture loads");
    assert_eq!(
        plugin.foreign_types(),
        [TypeKey::new(HANDLE), TypeKey::new("fixture.refused_handle")]
    );

    let added = set
        .add(plugin, &mut registry, &mut backends)
        .expect("plugin joins PluginSet");
    assert_eq!(
        set.foreign_types(),
        [TypeKey::new(HANDLE), TypeKey::new("fixture.refused_handle")]
    );
    assert_eq!(
        registry.copy_rule(&TypeKey::new("fixture.refused_handle")),
        daedalus_types::CopyRule::Refused,
        "PluginSet::add propagates CopyRule::Refused into the registry"
    );

    let refs: Vec<&dyn daedalus_backend::Backend> = backends.iter().map(|b| b.as_ref()).collect();
    let planned = plan(
        &graph("foreign.read", HANDLE),
        &registry,
        &refs,
        &Config::default(),
    )
    .expect("modern plugin in PluginSet plans without manual with_foreign");
    drop(planned);
    drop(added);

    let taken = set
        .take_out("dylib-foreign-fixture", &mut registry, &mut backends)
        .expect("plugin takes out");
    assert!(taken.library_closed);
    assert!(
        set.foreign_types().is_empty(),
        "taking out the plugin clears its foreign types from the set"
    );
}

#[test]
fn plugin_set_refuses_baseline_plugin_when_foreign_type_is_added_before_or_after() {
    for add_before in [true, false] {
        let mut set = if add_before {
            daedalus_loader::PluginSet::new().with_foreign(TypeKey::new(HANDLE))
        } else {
            daedalus_loader::PluginSet::new()
        };
        let mut registry = Registry::new();
        let mut backends: Vec<Arc<dyn daedalus_backend::Backend>> = Vec::new();
        let baseline = Loader::new()
            .open(foreign_baseline_library())
            .expect("the baseline fixture loads");
        assert!(
            baseline.foreign_types().is_empty(),
            "a baseline plugin carries no declaration foreign keys"
        );
        set.add(baseline, &mut registry, &mut backends)
            .expect("baseline joins PluginSet");
        if !add_before {
            set.add_foreign(TypeKey::new(HANDLE));
        }
        let refs: Vec<&dyn daedalus_backend::Backend> =
            backends.iter().map(|b| b.as_ref()).collect();
        let refused = plan(
            &graph("foreign.read", HANDLE),
            &registry,
            &refs,
            &Config::default(),
        )
        .expect_err("PluginSet refuses handing a foreign handle to a pre-foreign plugin");
        let words = refused.to_string();
        assert!(
            words.contains("foreign.read.in")
                && words.contains("`fixture.handle`")
                && words.contains("built before foreign cells"),
            "add_before={add_before}: {words}"
        );
    }
}
