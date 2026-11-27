//! Rewrites `generated/tilt.rs` from `graph.json` using `Form::Source`.

use daedalus_chip_tilt::nodes::NODES;
use daedalus_cpu::source::SourceBackend;
use daedalus_graph::{GraphBody, GraphDoc, Lit, LitField};
use daedalus_planner::{Config, Form, plan};
use daedalus_registry::Registry;

fn field(name: &str, value: Lit) -> LitField {
    LitField {
        name: name.to_string(),
        value,
    }
}

fn int_range(low: i64, high: i64) -> Lit {
    Lit::List(vec![Lit::Int(low), Lit::Int(high)])
}

fn float_range(low: f64, high: f64) -> Lit {
    Lit::List(vec![Lit::Float(low), Lit::Float(high)])
}

/// Plans `graph.json` with its four tunable parameters marked.
pub fn generate_source() -> String {
    let mut graph: GraphBody = GraphDoc::parse(include_str!("../graph.json"))
        .expect("graph.json parses")
        .graph;
    for node in &mut graph.nodes {
        let marks = match node.id.as_str() {
            "tilt.smooth" => vec![field("alpha", float_range(0.0, 1.0))],
            "tilt.threshold" => vec![
                field("base", int_range(0, 255)),
                field("span", int_range(0, 127)),
            ],
            "tilt.mode" => vec![field("override_mode", int_range(0, 4))],
            _ => continue,
        };
        node.metadata
            .insert("daedalus.chip.params".to_string(), Lit::Struct(marks));
    }

    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("nodes register");

    let backend = SourceBackend {
        name: "Graph",
        root: Some("crate"),
    };
    let config = Config {
        form: Form::Source,
        ..Config::default()
    };
    plan(&graph, &registry, &[&backend], &config)
        .and_then(|planned| planned.source())
        .expect("graph plans to source")
}

fn main() {
    let out = concat!(env!("CARGO_MANIFEST_DIR"), "/generated/tilt.rs");
    std::fs::write(out, generate_source()).expect("write generated/tilt.rs");
}
