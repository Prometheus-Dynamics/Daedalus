//! A constant patched while the graph runs reaches a plugin's node as it reaches the node linked:
//! the next tick sees it, the graph keeps its state, a value that doesn't fit is refused in the
//! node's own words, and a config is patched whole. The offer crosses the boundary: from any
//! thread while the step runs, a panic taking it comes back as words, and an offer once the step
//! is gone finds no reader. A config's own check runs where the plugin is built, and its faults
//! cross with the declaration.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use daedalus_abi::{CONSTS_MOVED, Slot, SlotState, Slots, StepCx};
use daedalus_backend::{Compiled, NotTaken, StepUnit};
use daedalus_cpu::CpuBackend;
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, Lit, LitField, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::{LoadOptions, LoadedHost, PatchError};
use daedalus_loader::{Loader, Plugin, PluginBackend};
use daedalus_node_plugin::{DEVIL, NODES};
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::Registry;
use daedalus_types::NodeIndex;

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

/// Taken by every test that opens the plugin, as in `nodes.rs`.
static INSIDE: Mutex<()> = Mutex::new(());

fn inside() -> MutexGuard<'static, ()> {
    INSIDE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn plugin_of() -> Arc<Plugin> {
    Arc::new(Loader::new().open(library()).expect("the plugin loads"))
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

fn linked(graph: &GraphBody) -> Planned {
    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("the nodes register");
    plan(graph, &registry, &[&CpuBackend], &Config::default()).expect("the linked graph plans")
}

fn loaded(plugin: &Arc<Plugin>, graph: &GraphBody) -> Planned {
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("the plugin's nodes join");
    let backend = PluginBackend::new(Arc::clone(plugin), 0);
    plan(graph, &registry, &[&backend], &Config::default()).expect("the loaded graph plans")
}

fn host(planned: Planned) -> LoadedHost {
    LoadedHost::load(planned, LoadOptions::default()).expect("the plan loads")
}

fn through(host: &mut LoadedHost, x: u32) -> Option<u32> {
    let io = host.host();
    io.feed_inline("x", &x.to_le_bytes()).expect("a feed");
    io.step().expect("a tick");
    io.take_copy::<u32>("out").expect("a take")
}

fn fields(values: &[(&str, i64)]) -> Lit {
    Lit::Struct(
        values
            .iter()
            .map(|(name, value)| LitField {
                name: (*name).to_string(),
                value: Lit::Int(*value),
            })
            .collect(),
    )
}

/// The twins' config of `a` and `b`, and `touchy`'s number.
fn twins(a: i64, b: i64, touchy: i64) -> Lit {
    fields(&[("a", a), ("b", b), ("touchy", touchy)])
}

/// `host.x -> np.twins (a = b = 1) -> host.out`.
fn twins_graph() -> GraphBody {
    let mut graph = chain(&[("np.twins", "x", "y")]);
    graph.nodes[1]
        .consts
        .insert("config".to_string(), twins(1, 1, 0));
    graph
}

#[test]
fn a_patched_constant_reaches_a_plugins_node_on_the_next_tick_as_it_does_linked() {
    let _inside = inside();
    // `host.x -> np.total -> np.scale (by 3) -> host.out`: the total runs on through each patch.
    let mut graph = chain(&[("np.total", "x", "sum"), ("np.scale", "x", "y")]);
    graph.nodes[2].consts.insert("by".to_string(), Lit::Int(3));
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    let mut seen = Vec::new();
    for (x, by) in [(1u32, None), (2, Some(5)), (3, None), (4, Some(1))] {
        if let Some(by) = by {
            for host in [&mut from_file, &mut built_in] {
                host.patch_const("np.scale", "by", Lit::Int(by))
                    .expect("the step takes it");
            }
        }
        let got = through(&mut from_file, x);
        assert_eq!(got, through(&mut built_in, x), "x = {x}");
        seen.push(got);
    }
    // Totals 1, 3, 6, 10, scaled by 3, 5, 5, 1.
    assert_eq!(seen, [Some(3), Some(15), Some(30), Some(10)]);
}

#[test]
fn a_value_that_does_not_fit_is_refused_in_the_nodes_own_words_and_the_old_one_stays() {
    let _inside = inside();
    let mut graph = chain(&[("np.scale", "x", "y")]);
    graph.nodes[1].consts.insert("by".to_string(), Lit::Int(3));
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    let words = Lit::Str("three".to_string());
    let refused = |host: &mut LoadedHost| {
        host.patch_const("np.scale", "by", words.clone())
            .expect_err("a word is no number")
    };
    let (theirs, ours) = (refused(&mut from_file), refused(&mut built_in));
    assert!(matches!(theirs, PatchError::Refused { .. }), "{theirs}");
    assert_eq!(
        theirs, ours,
        "the plugin refuses in the words the node does linked"
    );
    assert_eq!(through(&mut from_file, 2), Some(6));
    assert_eq!(through(&mut built_in, 2), Some(6));
}

#[test]
fn a_patch_that_breaks_a_plugins_port_rule_is_refused_in_the_words_it_is_linked_with() {
    let _inside = inside();
    // `np.scale`'s `by` must be at least 1: the plugin's own step refuses 0, as the linked node does.
    let mut graph = chain(&[("np.scale", "x", "y")]);
    graph.nodes[1].consts.insert("by".to_string(), Lit::Int(3));
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    let refused = |host: &mut LoadedHost| {
        host.patch_const("np.scale", "by", Lit::Int(0))
            .expect_err("0 is below the minimum 1")
    };
    let (theirs, ours) = (refused(&mut from_file), refused(&mut built_in));
    assert_eq!(
        theirs.to_string(),
        "const `np.scale.by` was refused: node `np.scale` port `by`: 0 breaks min 1"
    );
    assert_eq!(
        theirs, ours,
        "the plugin refuses in the words the node does linked"
    );
    // The old value stays in both: 2 * 3.
    assert_eq!(through(&mut from_file, 2), Some(6));
    assert_eq!(through(&mut built_in, 2), Some(6));
}

#[test]
fn a_config_is_patched_whole_as_it_is_linked() {
    let _inside = inside();
    let mut graph = chain(&[("np.shifted", "x", "y")]);
    let config = fields(&[("add", 4), ("then_double", 0)]);
    graph.nodes[1].consts.insert("config".to_string(), config);
    let mut from_file = host(loaded(&plugin_of(), &graph));
    let mut built_in = host(linked(&graph));
    assert_eq!(through(&mut from_file, 1), Some(5));
    for host in [&mut from_file, &mut built_in] {
        // Both fields move at once, so the node never sees one moved and the other not.
        let whole = fields(&[("add", 10), ("then_double", 1)]);
        host.patch_const("np.shifted", "config", whole)
            .expect("the config is taken whole");
    }
    for x in [1u32, 7] {
        let got = through(&mut from_file, x);
        assert_eq!(got, Some((x + 10) * 2), "x = {x}");
        assert_eq!(got, through(&mut built_in, x), "x = {x}");
    }
}

/// The units the plugin compiled for the graph's node 1, taken out of the plan.
fn units(planned: &mut Planned) -> Vec<StepUnit> {
    for region in &mut planned.regions.regions {
        if let Compiled::Steps(units) = &mut region.compiled
            && units.iter().any(|unit| unit.info.covers == [NodeIndex(1)])
        {
            return std::mem::take(units);
        }
    }
    panic!("no region compiled node 1");
}

#[test]
fn a_unit_dropped_then_patched_has_no_reader() {
    let _inside = inside();
    let mut planned = loaded(&plugin_of(), &twins_graph());
    let units = units(&mut planned);
    let patch = units[0].patch.clone().expect("the step reads its config");
    assert!(patch.reads());
    assert_eq!(
        patch.offer(NodeIndex(0), "config", &twins(2, 2, 0)),
        Err(NotTaken::NoReader),
        "node 0 is the host's, not the plugin's"
    );
    assert_eq!(patch.offer(NodeIndex(1), "config", &twins(2, 2, 0)), Ok(()));
    for unit in units {
        unit.step.discard();
    }
    assert!(!patch.reads(), "the step is gone");
    assert_eq!(
        patch.offer(NodeIndex(1), "config", &twins(3, 3, 0)),
        Err(NotTaken::NoReader)
    );
}

/// Runs `step` on `x` once, marked to take what arrived for it, and gives its output.
fn tick(step: &mut daedalus_abi::Step, x: u32) -> u32 {
    let mut x = x.to_le_bytes();
    let mut cells = [
        Slot {
            state: SlotState::Full as u32,
            owner: 1,
            data: x.as_mut_ptr(),
            len: 4,
            cap: 4,
            ..Slot::EMPTY
        },
        Slot::EMPTY,
    ];
    let mut cx = StepCx::new();
    cx.flags |= CONSTS_MOVED;
    let end = daedalus_loader::run_step(step, &mut Slots::of(&mut cells), &mut cx);
    assert!(
        matches!(end, daedalus_abi::StepEnd::Done),
        "{end:?}: {}",
        cx.reason()
    );
    let bytes = cells[1].bytes().expect("an output");
    u32::from_le_bytes(bytes.try_into().expect("four bytes"))
}

/// How many values the racing thread offers, each a config of two numbers that agree.
const OFFERS: i64 = 200;

#[test]
fn an_offer_racing_the_running_step_lands_whole_on_a_later_tick() {
    let _inside = inside();
    let mut planned = loaded(&plugin_of(), &twins_graph());
    let mut units = units(&mut planned);
    let patch = units[0].patch.clone().expect("the step reads its config");
    let step = &mut units[0].step;
    assert_eq!(tick(step, 0), 1);
    std::thread::scope(|scope| {
        let offering = scope.spawn(|| {
            for k in 1..=OFFERS {
                let taken = patch.offer(NodeIndex(1), "config", &twins(k, k, 0));
                assert_eq!(taken, Ok(()), "offer {k}");
            }
        });
        // Ticks while the offers arrive: each sees one whole value, never `a` of one offer and
        // `b` of another, and never an older one than the tick before.
        let mut last = 1;
        for _ in 0..OFFERS * 2 {
            let got = tick(step, 0);
            assert_ne!(got, u32::MAX, "a config read torn");
            assert!(got >= last, "{got} after {last}");
            last = got;
        }
        offering.join().expect("the offers went through");
    });
    assert_eq!(tick(step, 0), OFFERS as u32, "the last offer landed");
    for unit in units {
        unit.step.discard();
    }
}

/// Run by [`a_panic_taking_a_value_is_refused_in_words_and_the_step_goes_on`] in a process of
/// its own: a panic that crossed the boundary would abort it. Alone, it has nothing to do.
#[test]
fn a_panic_taking_a_value_in_its_own_process() {
    if std::env::var_os("DAEDALUS_PATCH_PANICS").is_none() {
        return;
    }
    let _inside = inside();
    let mut host = host(loaded(&plugin_of(), &twins_graph()));
    assert_eq!(through(&mut host, 1), Some(2));
    let refused = host
        .patch_const("np.twins", "config", twins(5, 5, DEVIL))
        .expect_err("the decode panics");
    let PatchError::Refused { why, .. } = &refused else {
        panic!("{refused}");
    };
    assert!(
        why.contains("the plugin panicked taking the value")
            && why.contains(&format!("touchy can't read {DEVIL}")),
        "{why}"
    );
    assert_eq!(through(&mut host, 1), Some(2), "the old value stays");
    host.patch_const("np.twins", "config", twins(5, 5, 1))
        .expect("the next value is taken");
    assert_eq!(through(&mut host, 1), Some(7));
}

#[test]
fn a_panic_taking_a_value_is_refused_in_words_and_the_step_goes_on() {
    let child = std::process::Command::new(std::env::current_exe().expect("the test's own path"))
        .args(["--exact", "a_panic_taking_a_value_in_its_own_process"])
        .env("DAEDALUS_PATCH_PANICS", "1")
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

#[test]
fn a_plugins_config_faults_are_the_ones_it_has_linked() {
    let _inside = inside();
    let plugin = plugin_of();
    let mut from_file = Registry::new();
    plugin
        .join(&mut from_file)
        .expect("the plugin's nodes join");
    let mut built_in = Registry::new();
    built_in.register_all(&NODES).expect("the nodes register");
    let faults = built_in.config_faults();
    assert_eq!(
        faults,
        [
            "node `np.drifted` config `config` field `level`: `Default` gives 7, which is above \
             its maximum 3",
            "node `np.drifted` config `config` field `level`: declares the default 2, but \
             `Default` gives 7",
            "node `np.shifted` config `config` field `add`: declares the default 1, but \
             `Default` gives 0",
        ]
    );
    assert_eq!(from_file.config_faults(), faults);
}
