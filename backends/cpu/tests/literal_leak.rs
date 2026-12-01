//! Constants of every shape, patched a thousand times: each decodes as itself, and the heap
//! this build holds is no bigger at the end than after the first patch. The counter that
//! `literal_bytes_kept()` reads is always 0, so the heap is what would show a leak: a decode that
//! kept its bytes would leave blocks this build made and never freed. Its own process: it
//! installs its own global allocator.

use std::sync::Arc;

use daedalus_abi::counting::{OwnHeap, blocks_out};
use daedalus_cpu::CpuBackend;
use daedalus_derive::{FromLiteral, NodeConfig, Type};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, Lit, LitField, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_macros::node;
use daedalus_planner::{Config, plan};
use daedalus_registry::{NodeRecord, Registry};

#[global_allocator]
static HEAP: OwnHeap = OwnHeap;

fn labelled(id: &str, label: &str) -> NodeDoc {
    let mut doc = NodeDoc::new(id);
    doc.label = Some(label.to_string());
    doc
}

fn edge(from: u32, to: u32) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from,
            port: if from == 0 { "x" } else { "y" }.to_string(),
        },
        to: PortRefDoc {
            node: to,
            port: if to == 0 { "y" } else { "x" }.to_string(),
        },
        policy: EdgePolicyDoc::default(),
    }
}

fn through(host: &mut LoadedHost, x: i64) -> i64 {
    host.host().feed_typed("x", Arc::new(x)).unwrap();
    host.step().unwrap();
    host.host().take_copy::<i64>("y").unwrap().unwrap()
}

/// A host of one node fed by `host.x` and feeding `host.y`, its constants as the plan gives them.
fn host_of(node: &[&'static NodeRecord], id: &str, consts: Vec<(&str, Lit)>) -> LoadedHost {
    let mut bridge = labelled("host", "io");
    bridge.kind = NodeKindDoc::HostBridge;
    for port in ["x", "y"] {
        bridge
            .port_types
            .insert(port.to_string(), "i64".to_string());
    }
    let mut one = labelled(id, id);
    for (port, value) in consts {
        one.consts.insert(port.to_string(), value);
    }
    let graph = GraphBody {
        nodes: vec![bridge, one],
        edges: vec![edge(0, 1), edge(1, 0)],
        groups: Vec::new(),
    };
    let mut registry = Registry::new();
    registry.register_all(node).unwrap();
    let planned = plan(&graph, &registry, &[&CpuBackend], &Config::default()).unwrap();
    LoadedHost::load(planned, LoadOptions::default()).unwrap()
}

/// Eight integers, one a field: the struct constant of the first flat-count test.
#[derive(Type, FromLiteral, Clone)]
#[type_key("p:eight")]
struct Eight {
    a: i64,
    b: i64,
    c: i64,
    d: i64,
    e: i64,
    f: i64,
    g: i64,
    h: i64,
}

/// `x` plus the eight fields: each patch's value shows in the sum.
#[node(id = "p.eight", inputs(x, eight), outputs(y))]
fn eight_sum(x: i64, eight: &Eight) -> i64 {
    x + eight.a + eight.b + eight.c + eight.d + eight.e + eight.f + eight.g + eight.h
}

/// The length of a text config field, plus `x`.
#[derive(Clone, Default, Type, NodeConfig)]
#[type_key("p:label")]
struct Label {
    #[port(default = "")]
    text: String,
}

#[node(id = "p.label", inputs(x, config = Label), outputs(y))]
fn label_len(x: i64, config: &Label) -> i64 {
    x + config.text.len() as i64
}

/// A list constant: `x` plus its items.
#[node(id = "p.list", inputs(x, values), outputs(y))]
fn list_sum(x: i64, values: &[i64]) -> i64 {
    x + values.iter().sum::<i64>()
}

/// An enum with a payload: `Off` keeps `x`, `Scale(k)` multiplies it by `k`.
#[derive(Type, Clone, Copy, Debug, PartialEq)]
#[type_key("p:mode")]
enum Mode {
    Off,
    Scale(i64),
}

impl daedalus_types::FromLiteral for Mode {
    fn from_literal(value: &daedalus_types::Literal<'_>) -> Result<Self, daedalus_types::Error> {
        use daedalus_types::Literal;
        match value {
            Literal::Enum("off", None) => Ok(Mode::Off),
            Literal::Enum("scale", Some(payload)) => Ok(Mode::Scale(
                <i64 as daedalus_types::FromLiteral>::from_literal(payload)?,
            )),
            _ => Err(daedalus_types::Error::new(
                daedalus_types::Code::InvalidLiteral,
                "expected off or scale",
            )),
        }
    }
}

#[node(id = "p.mode", inputs(x, mode), outputs(y))]
fn mode_value(x: i64, mode: &Mode) -> i64 {
    match mode {
        Mode::Off => x,
        Mode::Scale(by) => x * by,
    }
}

fn eight(v: i64) -> Lit {
    let field = |name: &str, value| LitField {
        name: name.to_string(),
        value: Lit::Int(value),
    };
    Lit::Struct(vec![
        field("a", v),
        field("b", v + 1),
        field("c", v + 2),
        field("d", v + 3),
        field("e", v + 4),
        field("f", v + 5),
        field("g", v + 6),
        field("h", v + 7),
    ])
}

fn text_config(text: &str) -> Lit {
    Lit::Struct(vec![LitField {
        name: "text".to_string(),
        value: Lit::Str(text.to_string()),
    }])
}

fn int_list(n: usize, v: i64) -> Lit {
    Lit::List((0..n).map(|at| Lit::Int(v + at as i64)).collect())
}

fn mode(scale: Option<i64>) -> Lit {
    match scale {
        None => Lit::Enum {
            name: "off".to_string(),
            payload: None,
        },
        Some(by) => Lit::Enum {
            name: "scale".to_string(),
            payload: Some(Box::new(Lit::Int(by))),
        },
    }
}

/// Patches every shape of constant a thousand times, alternating values of each: each decodes as
/// itself, the bytes kept stay at 0, and the blocks this build holds after the first patch are
/// the blocks it holds after the last. A decode that leaked its bytes would add one a patch.
/// One test: [`blocks_out`] counts every thread of the process, so two tests running side by side
/// would count each other's blocks.
/// The blocks out now are no more than `held`, give or take [`SLACK`]. The count is of the whole
/// process, so the test harness moves it by a few blocks either way while the patches run (CI saw
/// 122 then 118, a gate 118 then 122). A leak grows it by one a patch at least: a hundred over the
/// shortest run here, a thousand over the others, far past the slack.
const SLACK: usize = 16;

fn no_more_than(held: usize, what: &str) {
    let now = blocks_out();
    assert!(
        now <= held + SLACK,
        "{what}: {now} blocks out after the patches, {held} before"
    );
}

#[test]
fn constants_patched_many_times_leave_no_block_behind() {
    every_shape_a_thousand_times();
    a_large_list_a_hundred_times();
}

fn every_shape_a_thousand_times() {
    let flat = daedalus_cpu::literal_bytes_kept();

    let mut host = host_of(&[&EIGHT_SUM_NODE], "p.eight", vec![("eight", eight(0))]);
    host.patch_const("p.eight", "eight", eight(1)).unwrap();
    // The first tick after a patch is taken before the count: a tick may keep what it needs.
    through(&mut host, 1);
    let held = blocks_out();
    for round in 0..1_000 {
        let v = if round % 2 == 0 { 3 } else { 100 + round };
        host.patch_const("p.eight", "eight", eight(v)).unwrap();
        assert_eq!(through(&mut host, 1), 1 + 8 * v + 28, "round {round}");
    }
    no_more_than(held, "a struct constant");
    assert_eq!(daedalus_cpu::literal_bytes_kept(), flat);

    let mut host = host_of(
        &[&LABEL_LEN_NODE],
        "p.label",
        vec![("config", text_config("ab"))],
    );
    host.patch_const("p.label", "config", text_config("ab"))
        .unwrap();
    // The first tick after a patch is taken before the count: a tick may keep what it needs.
    through(&mut host, 0);
    let held = blocks_out();
    for round in 0..1_000 {
        let text = if round % 2 == 0 {
            "ab"
        } else {
            "a much longer text"
        };
        host.patch_const("p.label", "config", text_config(text))
            .unwrap();
        assert_eq!(through(&mut host, 0), text.len() as i64, "round {round}");
    }
    no_more_than(held, "a text config field");
    assert_eq!(daedalus_cpu::literal_bytes_kept(), flat);

    let mut host = host_of(
        &[&LIST_SUM_NODE],
        "p.list",
        vec![("values", int_list(4, 0))],
    );
    host.patch_const("p.list", "values", int_list(4, 1))
        .unwrap();
    // The first tick after a patch is taken before the count: a tick may keep what it needs.
    through(&mut host, 0);
    let held = blocks_out();
    for round in 0..1_000 {
        let v = if round % 2 == 0 { 1 } else { 50 };
        host.patch_const("p.list", "values", int_list(4, v))
            .unwrap();
        assert_eq!(through(&mut host, 0), 4 * v + 6, "round {round}");
    }
    no_more_than(held, "a list constant");
    assert_eq!(daedalus_cpu::literal_bytes_kept(), flat);

    let mut host = host_of(&[&MODE_VALUE_NODE], "p.mode", vec![("mode", mode(None))]);
    // Both values are taken before the count, and the loop ends on the one it began with: a
    // payload is held while it is the value and freed when it is not.
    host.patch_const("p.mode", "mode", mode(Some(3))).unwrap();
    through(&mut host, 2);
    host.patch_const("p.mode", "mode", mode(None)).unwrap();
    through(&mut host, 2);
    let held = blocks_out();
    for round in 0..1_000 {
        // Scale(3) multiplies the 2 by 3; Off keeps it.
        let (value, expect) = if round % 2 == 0 {
            (mode(Some(3)), 6)
        } else {
            (mode(None), 2)
        };
        host.patch_const("p.mode", "mode", value).unwrap();
        assert_eq!(through(&mut host, 2), expect, "round {round}");
    }
    no_more_than(held, "an enum constant with a payload");
    assert_eq!(daedalus_cpu::literal_bytes_kept(), flat);
}

/// A list of ten thousand items, patched a hundred times: the arena each decode uses is freed
/// when the decode returns, so the list leaves no block behind, and each patch is read as itself.
fn a_large_list_a_hundred_times() {
    let flat = daedalus_cpu::literal_bytes_kept();
    let mut host = host_of(
        &[&LIST_SUM_NODE],
        "p.list",
        vec![("values", int_list(10_000, 0))],
    );
    host.patch_const("p.list", "values", int_list(10_000, 0))
        .unwrap();
    // The first tick after a patch is taken before the count: a tick may keep what it needs.
    through(&mut host, 0);
    let held = blocks_out();
    for round in 0..100 {
        let v = round as i64;
        host.patch_const("p.list", "values", int_list(10_000, v))
            .unwrap();
        // The items are v, v+1, ... v+9999.
        assert_eq!(
            through(&mut host, 0),
            10_000 * v + 49_995_000,
            "round {round}"
        );
    }
    no_more_than(held, "a large list constant");
    assert_eq!(daedalus_cpu::literal_bytes_kept(), flat);
}
