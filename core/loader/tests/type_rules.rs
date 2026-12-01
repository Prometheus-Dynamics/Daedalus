//! A plugin declares the types it refuses a copy of, in its entry. A plugin built before the
//! declaration declares none, and loads as it did; its graph is refused at plan only where serving
//! its port would take a copy. The host learns the declared refusals at join, as a union.

use std::sync::Arc;

use daedalus_graph::{EdgeDoc, EdgePolicyDoc, GraphBody, NodeDoc, NodeKindDoc, PortRefDoc};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{LoadError, Loader, Plugin, PluginBackend};
use daedalus_planner::{Config, plan};
use daedalus_registry::Registry;
use daedalus_types::{CopyRule, TypeKey};
use support::{baseline_library, copy_fixture};

use crate::support;

const TICKET: &str = "fixture:ticket";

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

/// A host bridge with `x` of type `input` and `out` of type `output`.
fn bridge(input: &str, output: &str) -> NodeDoc {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.label = Some("io".to_string());
    bridge.port_types.insert("x".to_string(), input.to_string());
    bridge
        .port_types
        .insert("out".to_string(), output.to_string());
    bridge
}

/// `host.x -> fixture.ticket_handover -> fixture.ticket_pass -> host.out`: the second node takes
/// the ticket the first hands over, on the same backend, so the value never leaves it.
fn chain() -> GraphBody {
    GraphBody {
        nodes: vec![
            bridge("u32", TICKET),
            NodeDoc::new("fixture.ticket_handover"),
            NodeDoc::new("fixture.ticket_pass"),
        ],
        edges: vec![
            edge(0, "x", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 0, "out"),
        ],
        groups: Vec::new(),
    }
}

/// `host.x` (bytes) -> `fixture.number_pass`: the host's bytes reach a number port through its
/// wire form, which is a decode, a copy of the number.
fn decoded() -> GraphBody {
    GraphBody {
        nodes: vec![
            bridge("bytes", "bytes"),
            NodeDoc::new("fixture.number_pass"),
        ],
        edges: vec![edge(0, "x", 1, "in")],
        groups: Vec::new(),
    }
}

/// The number codec's key: the type of `fixture.number_pass`'s input.
const NUMBER: &str = "dylib.number";

fn open(path: std::path::PathBuf) -> Arc<Plugin> {
    Arc::new(Loader::new().open(path).expect("the fixture loads"))
}

#[test]
fn a_plugin_built_before_the_declaration_declares_nothing_and_loads() {
    let plugin = open(baseline_library());
    assert_eq!(plugin.name(), "dylib-fixture");
    assert!(plugin.refused().is_empty(), "it declares no refusal");
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("its nodes join");
    assert_eq!(
        registry.copy_rule(&TypeKey::new(TICKET)),
        CopyRule::Allowed,
        "a type it names is allowed by it"
    );
}

#[test]
fn a_plugin_declares_the_types_its_ports_refuse_and_the_host_learns_them_at_join() {
    let plugin = open(copy_fixture("declares-ticket"));
    assert_eq!(plugin.refused(), [TICKET]);
    let mut registry = Registry::new();
    assert_eq!(registry.copy_rule(&TypeKey::new(TICKET)), CopyRule::Allowed);
    plugin.join(&mut registry).expect("its nodes join");
    assert_eq!(registry.copy_rule(&TypeKey::new(TICKET)), CopyRule::Refused);
    assert_eq!(
        registry.copy_rule(&TypeKey::new(NUMBER)),
        CopyRule::Allowed,
        "the number it decodes is allowed by this plugin"
    );
    assert_eq!(
        registry.copy_rule(&TypeKey::new("u32")),
        CopyRule::Allowed,
        "only the refused key is refused"
    );
}

#[test]
fn a_refusal_the_host_made_stays_refused_when_a_plugin_joins() {
    let mut registry = Registry::new();
    registry
        .refuse_copy(TypeKey::new(TICKET))
        .expect("the host refuses it");
    let plugin = open(baseline_library());
    plugin.join(&mut registry).expect("its nodes join");
    assert_eq!(
        registry.copy_rule(&TypeKey::new(TICKET)),
        CopyRule::Refused,
        "a refusal is a union: a plugin that allows the type does not lift the host's"
    );
}

/// A plugin built before the declaration, whose port reads the type by handle on one backend,
/// plans and runs even though the host refuses the copy: no copy is needed.
#[test]
fn an_older_plugin_whose_port_takes_a_handle_plans_and_runs() {
    let plugin = open(baseline_library());
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("its nodes join");
    registry
        .refuse_copy(TypeKey::new(TICKET))
        .expect("the host refuses it");
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    let planned = plan(&chain(), &registry, &[&backend], &Config::default())
        .expect("the handoff between its nodes is not a copy");
    let mut host = LoadedHost::load(planned, LoadOptions::default()).expect("loads");
    host.host()
        .feed_inline("x", &1u32.to_le_bytes())
        .expect("a feed");
    let report = host.step().expect("a tick");
    assert_eq!(report.faults, 0, "it runs");
    let value = host
        .host()
        .take_value("out")
        .expect("a take")
        .expect("a value");
    assert_eq!(value.bytes().map(<[u8]>::len), Some(1 << 20));
}

/// The same older plugin, whose port needs a copy of the refused type: the plan is refused, naming
/// the node, the port and the type, in the planner's words. With the type allowed, it plans.
#[test]
fn an_older_plugin_whose_port_needs_a_copy_is_refused_at_plan_naming_it() {
    let plugin = open(baseline_library());
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("its nodes join");
    let backend = PluginBackend::new(Arc::clone(&plugin), 0);
    plan(&decoded(), &registry, &[&backend], &Config::default())
        .expect("the same graph plans while the type is allowed");
    registry
        .refuse_copy(TypeKey::new(NUMBER))
        .expect("the host refuses it");
    let error = plan(&decoded(), &registry, &[&backend], &Config::default())
        .expect_err("the decode of the refused type is a copy");
    let words = error.to_string();
    assert!(
        words.contains("refuses a copy")
            && words.contains("fixture.number_pass")
            && words.contains(NUMBER),
        "the refusal names the node, the port and the type: {words}"
    );
}

/// An entry with one more field than this host's is refused by name: a plugin built against a newer
/// host could rely on a refusal this one would not enforce. An entry that ends before the
/// declaration is the baseline library the other tests load, which declares nothing.
#[test]
fn a_newer_entry_is_refused_by_name_and_an_older_one_fits() {
    use daedalus_abi::{DESCRIPTORS, Mismatch, SHAPES, ShapeDesc, fits};
    let ours = SHAPES
        .iter()
        .find(|shape| shape.name == "PluginEntry")
        .expect("the shape");
    let here = ours.fields.len() as u16;
    let at = |theirs: &[ShapeDesc]| {
        theirs
            .iter()
            .position(|shape| shape.id == ours.id)
            .expect("described")
    };

    let mut newer = DESCRIPTORS.to_vec();
    let index = at(&newer);
    newer[index].fields += 1;
    newer[index].extent += 8;
    let why = fits(SHAPES, &newer).expect_err("newer than the host");
    assert_eq!(
        why,
        Mismatch::Newer {
            shape: "PluginEntry",
            here,
            there: here + 1
        }
    );
    let error = LoadError::Shapes {
        path: "newer.so".into(),
        why,
    };
    assert_eq!(
        error.to_string(),
        format!(
            "newer.so: this plugin needs a newer host: PluginEntry has {here} fields here, {} there",
            here + 1
        )
    );
}
