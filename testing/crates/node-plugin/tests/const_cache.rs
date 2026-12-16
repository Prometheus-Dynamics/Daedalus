//! Regression tests and benchmark proving:
//! 1. Unwired `NodeDoc.consts` on a plugin node do not emit false `Decode` / `BoundaryCopy`
//!    concerns in `explain_plan`.
//! 2. A held / unchanged `cpu.wire` input read by a plugin node caches its decoded value across
//!    ticks keyed on `(Slot::version, data, len)` and re-decodes immediately when updated.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, HostInputPolicy, Lit, LitField, NodeDoc, NodeKindDoc,
    PortRefDoc,
};
use daedalus_host::{LoadOptions, LoadedHost};
use daedalus_loader::{Loader, Plugin, PluginBackend};
use daedalus_node_plugin::TagTable;
use daedalus_planner::explain::{ConcernRule, explain_plan};
use daedalus_planner::{Config, Planned, plan};
use daedalus_registry::Registry;
use daedalus_types::WireForm;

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

fn plugin_of() -> Arc<Plugin> {
    let mut loader = Loader::new();
    Arc::new(loader.open(library()).expect("the plugin opens"))
}

fn edge(from: usize, from_port: &str, to: usize, to_port: &str, policy: EdgePolicyDoc) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from as u32,
            port: from_port.to_string(),
        },
        to: PortRefDoc {
            node: to as u32,
            port: to_port.to_string(),
        },
        policy,
    }
}

fn plan_plugin(plugin: &Arc<Plugin>, body: &GraphBody) -> Planned {
    let mut registry = Registry::new();
    plugin.join(&mut registry).expect("plugin joins");
    let backend = PluginBackend::new(Arc::clone(plugin), 0);
    plan(body, &registry, &[&backend], &Config::default()).expect("graph plans")
}

fn wire_bytes(table: &TagTable) -> Vec<u8> {
    let mut out = vec![0u8; table.wire_len()];
    let written = table.write_wire(&mut out);
    out.truncate(written);
    out
}

fn read_decode_count(plugin: &Arc<Plugin>) -> u32 {
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), "u32".to_string());
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.tag_decodes")],
        edges: vec![
            edge(0, "x", 1, "x", EdgePolicyDoc::default()),
            edge(1, "y", 0, "out", EdgePolicyDoc::default()),
        ],
        groups: Vec::new(),
    };
    let mut host = LoadedHost::load(plan_plugin(plugin, &body), LoadOptions::default()).unwrap();
    host.host().feed_inline("x", &0u32.to_le_bytes()).unwrap();
    host.step().unwrap();
    let val = host.host().take_value("out").unwrap().unwrap();
    u32::from_le_bytes(val.bytes().unwrap().try_into().unwrap())
}

#[test]
fn unwired_const_input_reports_no_boundary_copy_or_decode() {
    let _guard = serial();
    let plugin = plugin_of();

    // 1. np.pairs with `a` wired and `b` supplied as an unwired NodeDoc.consts struct.
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge
        .port_types
        .insert("a".to_string(), "np.pair".to_string());
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let mut pairs = NodeDoc::new("np.pairs");
    pairs.consts.insert(
        "b".to_string(),
        Lit::Struct(vec![
            LitField {
                name: "low".to_string(),
                value: Lit::Int(10),
            },
            LitField {
                name: "high".to_string(),
                value: Lit::Int(20),
            },
        ]),
    );
    let body = GraphBody {
        nodes: vec![bridge, pairs],
        edges: vec![
            edge(0, "a", 1, "a", EdgePolicyDoc::default()),
            edge(1, "y", 0, "out", EdgePolicyDoc::default()),
        ],
        groups: Vec::new(),
    };
    let planned = plan_plugin(&plugin, &body);
    let explained = explain_plan(&planned);
    let decode_ports: Vec<(u32, &str)> = explained
        .decodes
        .iter()
        .map(|d| (d.node, d.port.as_str()))
        .collect();
    assert_eq!(
        decode_ports,
        [(1, "a")],
        "unwired const port `b` must not report a wire decode: {:?}",
        explained.decodes
    );
    let b_concerns: Vec<_> = explained
        .concerns
        .iter()
        .filter(|c| c.rule == ConcernRule::BoundaryCopy && c.why.contains("`b`"))
        .collect();
    assert!(
        b_concerns.is_empty(),
        "unwired const port `b` must not emit a boundary_copy concern: {b_concerns:?}"
    );

    // 2. np.tag_match with `table` (16 tags) as NodeDoc.consts: zero boundary_copy concerns,
    // zero wire decodes, and exact runtime result.
    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), "u32".to_string());
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let mut matcher = NodeDoc::new("np.tag_match");
    matcher.consts.insert(
        "table".to_string(),
        Lit::Struct(vec![LitField {
            name: "tags".to_string(),
            value: Lit::List((1..=16).map(Lit::Int).collect()),
        }]),
    );
    let body = GraphBody {
        nodes: vec![bridge, matcher],
        edges: vec![
            edge(0, "x", 1, "x", EdgePolicyDoc::default()),
            edge(1, "y", 0, "out", EdgePolicyDoc::default()),
        ],
        groups: Vec::new(),
    };
    let planned = plan_plugin(&plugin, &body);
    let explained = explain_plan(&planned);
    assert!(
        !explained.decodes.iter().any(|d| d.port == "table"),
        "const table must not report a wire decode: {:?}",
        explained.decodes
    );
    assert!(
        !explained
            .concerns
            .iter()
            .any(|c| c.rule == ConcernRule::BoundaryCopy && c.why.contains("`table`")),
        "const table must not emit a boundary_copy concern: {:?}",
        explained.concerns
    );
    let before = read_decode_count(&plugin);
    let mut host = LoadedHost::load(planned, LoadOptions::default()).unwrap();
    for x in 0..10u32 {
        host.host().feed_inline("x", &x.to_le_bytes()).unwrap();
        host.step().unwrap();
        let val = host.host().take_value("out").unwrap().unwrap();
        let got = u32::from_le_bytes(val.bytes().unwrap().try_into().unwrap());
        assert_eq!(got, x + 136);
    }
    assert_eq!(
        read_decode_count(&plugin) - before,
        0,
        "const table must never invoke WireForm::from_wire"
    );
}

#[test]
fn held_cpu_wire_input_decodes_once_and_re_decodes_on_update() {
    let _guard = serial();
    let plugin = plugin_of();

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), "u32".to_string());
    bridge
        .port_types
        .insert("table".to_string(), "np.tag_table".to_string());
    bridge
        .host_inputs
        .insert("table".to_string(), HostInputPolicy::Held);
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.tag_match")],
        edges: vec![
            edge(0, "x", 1, "x", EdgePolicyDoc::default()),
            edge(0, "table", 1, "table", EdgePolicyDoc::default()),
            edge(1, "y", 0, "out", EdgePolicyDoc::default()),
        ],
        groups: Vec::new(),
    };
    let mut host = LoadedHost::load(plan_plugin(&plugin, &body), LoadOptions::default()).unwrap();

    let before = read_decode_count(&plugin);
    let table1 = TagTable {
        tags: (1..=16).collect(), // sum = 136
    };
    host.host()
        .feed_shared("table", Arc::from(wire_bytes(&table1)))
        .unwrap();

    for x in 0..100u32 {
        host.host().feed_inline("x", &x.to_le_bytes()).unwrap();
        host.step().unwrap();
        let val = host.host().take_value("out").unwrap().unwrap();
        let got = u32::from_le_bytes(val.bytes().unwrap().try_into().unwrap());
        assert_eq!(got, x + 136);
    }
    let after_first_100 = read_decode_count(&plugin) - before;
    assert!(
        after_first_100 <= 2,
        "held wire input should decode at most twice on warm-up, got {after_first_100} decodes over 100 ticks"
    );

    // Update the held table: must re-decode immediately on the new version and stay cached after.
    let table2 = TagTable {
        tags: vec![100; 16], // sum = 1600
    };
    host.host()
        .feed_shared("table", Arc::from(wire_bytes(&table2)))
        .unwrap();
    for x in 0..50u32 {
        host.host().feed_inline("x", &x.to_le_bytes()).unwrap();
        host.step().unwrap();
        let val = host.host().take_value("out").unwrap().unwrap();
        let got = u32::from_le_bytes(val.bytes().unwrap().try_into().unwrap());
        assert_eq!(got, x + 1600);
    }
    let delta_after_update = read_decode_count(&plugin) - before - after_first_100;
    assert_eq!(
        delta_after_update, 1,
        "updating a cached held wire input must decode exactly once across 50 ticks, got {delta_after_update}"
    );
}

#[test]
#[ignore = "held cpu.wire decode benchmark; run with --release -- --ignored --nocapture"]
#[allow(clippy::print_stderr)]
fn bench_held_wire_table_throughput() {
    let plugin = plugin_of();

    let mut bridge = NodeDoc::new("host");
    bridge.kind = NodeKindDoc::HostBridge;
    bridge.port_types.insert("x".to_string(), "u32".to_string());
    bridge
        .port_types
        .insert("table".to_string(), "np.tag_table".to_string());
    bridge
        .host_inputs
        .insert("table".to_string(), HostInputPolicy::Held);
    bridge
        .port_types
        .insert("out".to_string(), "u32".to_string());
    let body = GraphBody {
        nodes: vec![bridge, NodeDoc::new("np.tag_match")],
        edges: vec![
            edge(0, "x", 1, "x", EdgePolicyDoc::default()),
            edge(0, "table", 1, "table", EdgePolicyDoc::default()),
            edge(1, "y", 0, "out", EdgePolicyDoc::default()),
        ],
        groups: Vec::new(),
    };
    let mut host = LoadedHost::load(plan_plugin(&plugin, &body), LoadOptions::default()).unwrap();
    let table = TagTable {
        tags: (1..=32).collect(), // sum = 528
    };
    host.host()
        .feed_shared("table", Arc::from(wire_bytes(&table)))
        .unwrap();

    for x in 0..50u32 {
        host.host().feed_inline("x", &x.to_le_bytes()).unwrap();
        host.step().unwrap();
        let _ = host.host().take_value("out").unwrap();
    }

    const TICKS: usize = 10_000;
    let mut samples_ns = Vec::with_capacity(TICKS);
    let decodes_before = read_decode_count(&plugin);
    let wall_start = Instant::now();
    for x in 0..TICKS as u32 {
        let t0 = Instant::now();
        host.host().feed_inline("x", &x.to_le_bytes()).unwrap();
        host.step().unwrap();
        let val = host.host().take_value("out").unwrap().unwrap();
        let got = u32::from_le_bytes(val.bytes().unwrap().try_into().unwrap());
        assert_eq!(got, x + 528);
        samples_ns.push(t0.elapsed().as_nanos() as u64);
    }
    let wall_s = wall_start.elapsed().as_secs_f64();
    let decodes = read_decode_count(&plugin) - decodes_before;
    samples_ns.sort_unstable();
    let avg_us = samples_ns.iter().sum::<u64>() as f64 / (TICKS as f64 * 1_000.0);
    let pct = |p: f64| -> f64 {
        let idx = ((p * (TICKS - 1) as f64).round() as usize).min(TICKS - 1);
        samples_ns[idx] as f64 / 1_000.0
    };
    let fps = TICKS as f64 / wall_s;
    eprintln!(
        "BENCH_HELD_WIRE_32TAGS ticks={TICKS} decodes={decodes} wall_ms={:.3} fps={fps:.1} avg_us={avg_us:.3} p50_us={:.3} p90_us={:.3} p99_us={:.3} max_us={:.3}",
        wall_s * 1_000.0,
        pct(0.50),
        pct(0.90),
        pct(0.99),
        samples_ns[TICKS - 1] as f64 / 1_000.0,
    );
}
