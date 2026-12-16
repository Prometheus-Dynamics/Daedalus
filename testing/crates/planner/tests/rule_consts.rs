//! A constant is checked against its port's rule at the plan: a number below its minimum, above
//! its maximum, or not odd is refused in the words a patch uses. A step is a hint: an off-step
//! number is accepted.

use daedalus_graph::{GraphBody, Lit, LitField, NodeDoc};
use daedalus_planner::solve::Graph;
use daedalus_planner::solve::consts::ConstError;
use daedalus_planner::{Config, SolveError, solve};
use daedalus_planner_tests::{decl, key, node, u8_ty};
use daedalus_registry::{PortRule, Registry};
use daedalus_types::Literal;

fn gain_rule() -> PortRule {
    PortRule {
        min: Some(Literal::Int(1)),
        max: Some(Literal::Int(9)),
        step: Some(Literal::Int(2)),
        odd: false,
        policy: "",
        options: &[],
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    decl("t.ruled")
        .ruled("gain", u8_ty(), gain_rule())
        .input("x", u8_ty())
        .body("sim")
        .add(&mut registry);
    decl("t.odd")
        .ruled(
            "taps",
            u8_ty(),
            PortRule {
                odd: true,
                ..PortRule::NONE
            },
        )
        .body("sim")
        .add(&mut registry);
    decl("t.cfg")
        .config_ruled(
            "config",
            key("t.settings"),
            &[
                (
                    "level",
                    u8_ty(),
                    PortRule {
                        min: Some(Literal::Int(1)),
                        ..PortRule::NONE
                    },
                ),
                ("rate", u8_ty(), PortRule::NONE),
            ],
        )
        .body("sim")
        .add(&mut registry);
    registry
}

fn run(doc: NodeDoc) -> Result<Graph, Vec<SolveError>> {
    let body = GraphBody {
        nodes: vec![doc],
        ..GraphBody::default()
    };
    solve(&body, &registry(), &Config::default())
}

fn with(id: &str, port: &str, value: Lit) -> NodeDoc {
    let mut doc = node(id);
    doc.consts.insert(port.to_string(), value);
    doc
}

/// The refusal as `(the const's name, the breach, the words)`.
fn refused(doc: NodeDoc) -> (String, String, String) {
    let errors = run(doc).unwrap_err();
    let [SolveError::Consts(ConstError::RuleBroken { name, breach, .. })] = &errors[..] else {
        panic!("{errors:?}");
    };
    (name.clone(), breach.clone(), errors[0].to_string())
}

#[test]
fn a_number_below_a_minimum_is_refused_at_the_plan() {
    // A node with no label is named as the host names it: its id and a count, `t.ruled#0`.
    let (name, breach, words) = refused(with("t.ruled", "gain", Lit::Int(0)));
    assert_eq!(
        (name.as_str(), breach.as_str()),
        ("t.ruled#0.gain", "0 breaks min 1")
    );
    assert_eq!(
        words,
        "const `t.ruled#0.gain` was refused: node `t.ruled` port `gain`: 0 breaks min 1"
    );
}

#[test]
fn a_number_above_a_maximum_is_refused_at_the_plan() {
    assert_eq!(
        refused(with("t.ruled", "gain", Lit::Int(11))).2,
        "const `t.ruled#0.gain` was refused: node `t.ruled` port `gain`: 11 breaks max 9"
    );
}

#[test]
fn a_number_that_must_be_odd_is_refused_at_the_plan() {
    assert_eq!(
        refused(with("t.odd", "taps", Lit::Int(4))).2,
        "const `t.odd#0.taps` was refused: node `t.odd` port `taps`: 4 breaks odd"
    );
    assert!(run(with("t.odd", "taps", Lit::Int(5))).is_ok());
}

#[test]
fn an_off_step_number_is_accepted_at_the_plan() {
    // The step is 2 and 3 is not a multiple of it: a hint breaks nothing.
    assert!(run(with("t.ruled", "gain", Lit::Int(3))).is_ok());
    assert!(run(with("t.ruled", "gain", Lit::Int(9))).is_ok());
}

#[test]
fn a_config_field_below_its_minimum_is_refused_and_named() {
    let config = Lit::Struct(vec![
        LitField {
            name: "level".to_string(),
            value: Lit::Int(0),
        },
        LitField {
            name: "rate".to_string(),
            value: Lit::Int(7),
        },
    ]);
    assert_eq!(
        refused(with("t.cfg", "config", config)),
        (
            "t.cfg#0.config".to_string(),
            "0 breaks min 1".to_string(),
            "const `t.cfg#0.config` was refused: node `t.cfg` port `config.level`: 0 breaks min 1"
                .to_string(),
        )
    );
}

#[test]
fn a_labelled_node_is_named_by_its_label_as_a_patch_names_it() {
    let mut doc = with("t.ruled", "gain", Lit::Int(0));
    doc.label = Some("tuned".to_string());
    assert_eq!(refused(doc).0, "tuned.gain");
}
