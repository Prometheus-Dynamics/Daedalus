//! A port's rule and a config field's rule are checked where a constant is decoded: a planned
//! value is refused at the load, and a patched one is refused at the patch with the old value
//! kept. A config's own checks run at the same places. A step is a hint: an off-step value is
//! accepted everywhere.

use std::sync::Arc;

use daedalus_cpu::CpuBackend;
use daedalus_derive::{NodeConfig, Type};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, Lit, LitField, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::{LoadOptions, LoadedHost, PatchError};
use daedalus_macros::node;
use daedalus_planner::{Config, PlanError, Planned, plan};
use daedalus_registry::{NodeRecord, Registry};

/// `x` times a gain the port keeps between 1 and 9, in steps of 2.
#[node(
    id = "r.gain",
    inputs(port(name = "gain", min = 1, max = 9, step = 2), x),
    outputs(y)
)]
fn scaled(gain: i64, x: i64) -> i64 {
    gain * x
}

/// `x` with an odd count of taps.
#[node(id = "r.taps", inputs(port(name = "taps", odd), x), outputs(y))]
fn counted(taps: i64, x: i64) -> i64 {
    taps * x
}

#[derive(Clone, Type, NodeConfig)]
#[type_key("r:tune")]
struct Tune {
    #[port(default = 1, min = 1, max = 9)]
    level: i64,
    #[port(default = 0.5, step = 0.25)]
    rate: f64,
}

impl Default for Tune {
    fn default() -> Tune {
        Tune {
            level: 1,
            rate: 0.5,
        }
    }
}

/// `x` scaled by its config.
#[node(id = "r.tune", inputs(config = Tune, x), outputs(y))]
fn tune(config: &Tune, x: i64) -> i64 {
    config.level * x
}

fn no_threes(config: &Picky) -> Result<(), &'static str> {
    if config.n == 3 {
        Err("three is refused")
    } else {
        Ok(())
    }
}

#[derive(Clone, Type, NodeConfig)]
#[type_key("r:picky")]
#[validate(fn = no_threes)]
struct Picky {
    #[port(default = 1)]
    n: i64,
}

impl Default for Picky {
    fn default() -> Picky {
        Picky { n: 1 }
    }
}

#[node(id = "r.picky", inputs(config = Picky, x), outputs(y))]
fn picky(config: &Picky, x: i64) -> i64 {
    config.n * x
}

const NODES: [&NodeRecord; 4] = [&SCALED_NODE, &COUNTED_NODE, &TUNE_NODE, &PICKY_NODE];

fn edge(from: (u32, &str), to: (u32, &str)) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from.0,
            port: from.1.to_string(),
        },
        to: PortRefDoc {
            node: to.0,
            port: to.1.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

/// `host.x -> node.x`, and `node.y -> host.y`, with the node's constants given.
fn planned(id: &str, consts: Vec<(&str, Lit)>) -> Planned {
    try_planned(id, consts).unwrap()
}

fn try_planned(id: &str, consts: Vec<(&str, Lit)>) -> Result<Planned, PlanError> {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "y"] {
        bridge
            .port_types
            .insert(port.to_string(), "i64".to_string());
    }
    let mut node = NodeDoc::new(id);
    node.label = Some(String::from("node"));
    for (port, value) in consts {
        node.consts.insert(port.to_string(), value);
    }
    let graph = GraphBody {
        nodes: vec![bridge, node],
        edges: vec![edge((0, "x"), (1, "x")), edge((1, "y"), (0, "y"))],
        groups: Vec::new(),
    };
    let mut registry = Registry::new();
    registry.register_all(&NODES).unwrap();
    plan(&graph, &registry, &[&CpuBackend], &Config::default())
}

fn loaded(id: &str, consts: Vec<(&str, Lit)>) -> LoadedHost {
    LoadedHost::load(planned(id, consts), LoadOptions::default()).unwrap()
}

fn through(host: &mut LoadedHost, x: i64) -> i64 {
    host.host().feed_typed("x", Arc::new(x)).unwrap();
    host.step().unwrap();
    host.host().take_copy::<i64>("y").unwrap().unwrap()
}

fn field(name: &str, value: Lit) -> LitField {
    LitField {
        name: name.to_string(),
        value,
    }
}

#[test]
fn a_patch_that_breaks_a_ports_min_is_refused_and_the_old_value_stays() {
    let mut host = loaded("r.gain", vec![("gain", Lit::Int(3))]);
    assert_eq!(through(&mut host, 2), 6);
    let error = host.patch_const("node", "gain", Lit::Int(0)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "const `node.gain` was refused: node `r.gain` port `gain`: 0 breaks min 1"
    );
    assert!(matches!(error, PatchError::Refused { .. }));
    // Nothing moved: the table and the step still hold 3.
    assert_eq!(
        *host.consts().get("node", "gain").unwrap().value,
        Lit::Int(3)
    );
    assert_eq!(through(&mut host, 2), 6);
}

#[test]
fn a_patch_that_breaks_a_ports_max_is_refused_with_words() {
    let mut host = loaded("r.gain", vec![("gain", Lit::Int(3))]);
    let error = host.patch_const("node", "gain", Lit::Int(11)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "const `node.gain` was refused: node `r.gain` port `gain`: 11 breaks max 9"
    );
    assert_eq!(through(&mut host, 2), 6);
}

#[test]
fn a_patch_that_breaks_odd_is_refused_with_words() {
    let mut host = loaded("r.taps", vec![("taps", Lit::Int(3))]);
    assert_eq!(through(&mut host, 2), 6);
    let error = host.patch_const("node", "taps", Lit::Int(4)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "const `node.taps` was refused: node `r.taps` port `taps`: 4 breaks odd"
    );
    assert_eq!(through(&mut host, 2), 6);
}

#[test]
fn a_config_field_patched_past_its_rule_is_refused_and_the_old_config_stays() {
    let config = |level: i64| {
        Lit::Struct(vec![
            field("level", Lit::Int(level)),
            field("rate", Lit::Float(0.5)),
        ])
    };
    let mut host = loaded("r.tune", vec![("config", config(2))]);
    assert_eq!(through(&mut host, 1), 2);
    let error = host.patch_const("node", "config", config(0)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "const `node.config` was refused: node `r.tune` port `config.level`: 0 breaks min 1"
    );
    assert_eq!(through(&mut host, 1), 2);
}

#[test]
fn a_config_whose_own_check_refuses_is_refused_at_the_load_and_at_a_patch() {
    let config = |n: i64| Lit::Struct(vec![field("n", Lit::Int(n))]);
    // At the plan: the step reads its config when the plan makes it, so the plan refuses it.
    let error = try_planned("r.picky", vec![("config", config(3))]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("node `r.picky`: three is refused"),
        "{error}"
    );

    // At a patch: the old config stays.
    let mut host = loaded("r.picky", vec![("config", config(2))]);
    assert_eq!(through(&mut host, 1), 2);
    let error = host.patch_const("node", "config", config(3)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "const `node.config` was refused: node `r.picky`: three is refused"
    );
    assert_eq!(through(&mut host, 1), 2);
}

#[test]
fn an_off_step_value_is_accepted_at_plan_read_config_and_patch() {
    // A step of 2 says nothing about 3: the gain is 3 at the plan and at a patch, and the
    // config's rate, step 0.25, is 0.1 at the plan and 0.3 at a patch.
    let mut host = loaded("r.gain", vec![("gain", Lit::Int(3))]);
    assert_eq!(through(&mut host, 2), 6);
    host.patch_const("node", "gain", Lit::Int(5)).unwrap();
    assert_eq!(through(&mut host, 2), 10);

    let config = |rate: f64| {
        Lit::Struct(vec![
            field("level", Lit::Int(2)),
            field("rate", Lit::Float(rate)),
        ])
    };
    let mut host = loaded("r.tune", vec![("config", config(0.1))]);
    assert_eq!(through(&mut host, 1), 2);
    host.patch_const("node", "config", config(0.3)).unwrap();
    assert_eq!(through(&mut host, 1), 2);
}

/// Three `r.gain` nodes in a chain, the middle one labelled, the last given `last` as its gain.
fn three_gains(last: i64) -> Result<Planned, PlanError> {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "y"] {
        bridge
            .port_types
            .insert(port.to_string(), "i64".to_string());
    }
    let gain = |label: Option<&str>, value: i64| {
        let mut node = NodeDoc::new("r.gain");
        node.label = label.map(str::to_string);
        node.consts.insert("gain".to_string(), Lit::Int(value));
        node
    };
    let graph = GraphBody {
        nodes: vec![
            bridge,
            gain(None, 3),
            gain(Some("named"), 3),
            gain(None, last),
        ],
        edges: vec![
            edge((0, "x"), (1, "x")),
            edge((1, "y"), (2, "x")),
            edge((2, "y"), (3, "x")),
            edge((3, "y"), (0, "y")),
        ],
        groups: Vec::new(),
    };
    let mut registry = Registry::new();
    registry.register_all(&NODES).unwrap();
    plan(&graph, &registry, &[&CpuBackend], &Config::default())
}

#[test]
fn the_planner_and_the_host_name_a_repeated_unlabelled_node_alike() {
    let words = "const `r.gain#1.gain` was refused: node `r.gain` port `gain`: 0 breaks min 1";
    let Err(planned) = three_gains(0) else {
        panic!("a gain of 0 was planned");
    };
    assert!(planned.to_string().contains(words), "{planned}");

    let mut host = LoadedHost::load(three_gains(3).unwrap(), LoadOptions::default()).unwrap();
    let keys: Vec<&str> = host.node_keys().collect();
    for key in ["r.gain#0", "named", "r.gain#1"] {
        assert!(keys.contains(&key), "{key} in {keys:?}");
    }
    assert_eq!(through(&mut host, 1), 27);
    let patched = host
        .patch_const("r.gain#1", "gain", Lit::Int(0))
        .unwrap_err();
    assert_eq!(patched.to_string(), words);
    assert_eq!(through(&mut host, 1), 27);
}
