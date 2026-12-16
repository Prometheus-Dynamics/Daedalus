#![allow(dead_code)]

use daedalus_author_fixture::sample::Sample;
use daedalus_derive::{NodeConfig, Type};
use daedalus_registry::{PortRule, TypeRef};
use daedalus_types::{Code, Field, Literal, Scalar, TypeExpr, TypeKey, Typed, Variant};

fn positive(config: &Blur) -> Result<(), &'static str> {
    if config.radius > 0 {
        Ok(())
    } else {
        Err("radius must be positive")
    }
}

#[derive(Clone, Default, NodeConfig)]
#[validate(fn = positive)]
struct Blur {
    #[port(
        default = 3,
        min = 1,
        max = 99,
        odd,
        label = "Radius",
        unit = "px",
        group = "g"
    )]
    radius: u32,
    #[port(
        name = "strength",
        default = 0.5,
        min = 0.0,
        step = 0.0001,
        advanced,
        description = "How much"
    )]
    amount: f64,
    plain: bool,
}

fn lookup<'a, 'b>(rows: &'a [(&'b str, Literal<'b>)]) -> impl Fn(&str) -> Option<&'a Literal<'b>> {
    move |name| {
        rows.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value)
    }
}

#[test]
fn fields_carry_the_attributes() {
    let radius = &Blur::FIELDS[0];
    assert_eq!(radius.name, "radius");
    assert_eq!(radius.ty, TypeRef::Key(Scalar::U32.key()));
    assert_eq!(radius.default, Some(Literal::Int(3)));
    assert_eq!(
        (radius.label, radius.unit, radius.group),
        ("Radius", "px", "g")
    );
    let amount = &Blur::FIELDS[1];
    assert_eq!(
        (amount.name, amount.advanced, amount.description),
        ("strength", true, "How much")
    );
    assert_eq!(Blur::FIELDS.len(), 3);
}

#[test]
fn a_fields_limits_and_step_are_its_ports_rule() {
    assert_eq!(
        Blur::FIELDS[0].rule,
        PortRule {
            min: Some(Literal::Int(1)),
            max: Some(Literal::Int(99)),
            step: None,
            odd: true,
            policy: "",
            options: &[],
        }
    );
    // A step with no maximum: each part stands alone.
    assert_eq!(
        Blur::FIELDS[1].rule,
        PortRule {
            min: Some(Literal::Float(0.0)),
            step: Some(Literal::Float(0.0001)),
            ..PortRule::NONE
        }
    );
    // A field that declares none has none.
    assert!(Blur::FIELDS[2].rule.is_none());
    let bad = Blur {
        radius: 0,
        ..Blur::default()
    };
    assert_eq!(Blur::CHECKERS[0](&bad), Err("radius must be positive"));
}

#[test]
fn values_come_from_literals_and_then_defaults() {
    let rows = [("radius", Literal::Int(7))];
    let built = Blur::from_literals(lookup(&rows)).unwrap();
    assert_eq!((built.radius, built.amount, built.plain), (7, 0.5, false));
    let wrong = [("radius", Literal::Bool(true))];
    assert_eq!(
        Blur::from_literals(lookup(&wrong)).err().unwrap().code,
        Code::InvalidLiteral
    );
}

#[derive(Type)]
#[type_key("acme:point")]
struct Point {
    x: u32,
    y: u8,
}

#[derive(Type)]
#[type_key("acme:shape")]
enum Shape {
    Empty,
    Radius(u32),
    Corners { a: Point2, b: Point2 },
}

#[derive(Type)]
struct Point2(u8, u8);

#[test]
fn a_struct_describes_its_fields() {
    assert_eq!(Point::KEY, TypeKey::new("acme:point"));
    assert_eq!(
        Point::EXPR,
        TypeExpr::Struct(&[
            Field {
                name: "x",
                ty: TypeExpr::Scalar(Scalar::U32)
            },
            Field {
                name: "y",
                ty: TypeExpr::Scalar(Scalar::U8)
            },
        ])
    );
}

#[test]
fn an_enum_describes_its_variants() {
    let TypeExpr::Enum(variants) = Shape::EXPR else {
        panic!()
    };
    assert_eq!(
        variants[0],
        Variant {
            name: "Empty",
            payload: None
        }
    );
    assert_eq!(variants[1].payload, Some(TypeExpr::Scalar(Scalar::U32)));
    assert!(matches!(variants[2].payload, Some(TypeExpr::Struct(fields)) if fields.len() == 2));
}

#[test]
fn the_default_key_is_the_lowercased_path() {
    // The key is the lowercased module path, which starts at this test binary's root.
    assert_eq!(
        Point2::KEY.as_str(),
        format!("rust:{}::point2", module_path!())
    );
    assert_eq!(
        Sample::KEY.as_str(),
        "rust:daedalus_author_fixture::sample::sample"
    );
    assert!(matches!(Sample::EXPR, TypeExpr::Struct(fields) if fields.len() == 2));
}

/// A config whose `Default` agrees with what it declares.
#[derive(Clone, NodeConfig)]
#[validate(fn = side_fits)]
struct Square {
    #[port(default = 0.05, min = 0.000001, max = 1000.0, step = 0.0001)]
    side: f64,
    #[port(default = 3, min = 1, odd)]
    taps: u32,
    name: String,
}

impl Default for Square {
    fn default() -> Square {
        Square {
            side: 0.05,
            taps: 3,
            name: String::new(),
        }
    }
}

fn side_fits(config: &Square) -> Result<(), &'static str> {
    if config.side > 0.0 {
        Ok(())
    } else {
        Err("side must be positive")
    }
}

/// A config with no `Default` at all.
#[derive(Clone, NodeConfig)]
struct Bare {
    #[port(default = 1)]
    _level: u32,
}

fn faults(check: fn(daedalus_registry::self_check::Report<'_>)) -> Vec<String> {
    let mut found = Vec::new();
    check(&mut |field, what| found.push(format!("{field}: {what}")));
    found
}

#[test]
fn a_config_whose_default_agrees_with_its_declaration_has_no_fault() {
    assert_eq!(faults(Square::self_check), Vec::<String>::new());
}

#[test]
fn a_default_that_breaks_a_limit_drifts_from_the_declared_one_or_fails_the_check_is_reported() {
    // `Blur` derives `Default`, so every field is zero, whatever `#[port(default = ..)]` says.
    assert_eq!(
        faults(Blur::self_check),
        [
            "radius: `Default` gives 0, which is below its minimum 1",
            "radius: declares the default 3, but `Default` gives 0",
            "strength: declares the default 0.5, but `Default` gives 0.0",
            ": `Default` is refused by its own check: radius must be positive",
        ]
    );
}

#[test]
fn a_config_with_no_default_says_so() {
    assert_eq!(faults(Bare::self_check), [": has no `Default` to check"]);
}

#[test]
fn a_value_inside_its_rules_passes_the_check_and_a_field_outside_names_its_limit() {
    let mut blur = Blur {
        radius: 3,
        amount: 0.25,
        plain: false,
    };
    assert_eq!(blur.check_config(), Ok(()));
    blur.radius = 0;
    let fault = blur.check_config().unwrap_err();
    assert_eq!(
        fault,
        daedalus_registry::self_check::ConfigFault::Field {
            field: "radius",
            breach: daedalus_registry::self_check::Breach {
                value: 0.0,
                limit: daedalus_registry::self_check::Limit::Min(1.0),
            },
        }
    );
    assert_eq!(fault.to_string(), "radius: 0 breaks min 1");
    blur.radius = 100;
    assert_eq!(
        blur.check_config().unwrap_err().to_string(),
        "radius: 100 breaks max 99"
    );
    blur.radius = 4;
    assert_eq!(
        blur.check_config().unwrap_err().to_string(),
        "radius: 4 breaks odd"
    );
}

fn not_three(config: &Trio) -> Result<(), &'static str> {
    if config.n == 3 {
        Err("three is refused")
    } else {
        Ok(())
    }
}

/// A config whose own check refuses a value its rules allow.
#[derive(Clone, Default, NodeConfig)]
#[validate(fn = not_three)]
struct Trio {
    #[port(default = 1, min = 1)]
    n: i64,
}

#[test]
fn a_config_whose_own_check_refuses_fails_the_check_in_the_checks_words() {
    assert_eq!(Trio { n: 2 }.check_config(), Ok(()));
    let fault = Trio { n: 3 }.check_config().unwrap_err();
    assert_eq!(
        fault,
        daedalus_registry::self_check::ConfigFault::Check("three is refused")
    );
    assert_eq!(fault.to_string(), "three is refused");
}

#[test]
fn a_step_is_a_hint_and_breaks_no_value() {
    // `strength` has `min = 0.0` and `step = 0.0001`: a value between two steps is still in range.
    let blur = Blur {
        radius: 3,
        amount: 0.00005,
        plain: false,
    };
    assert_eq!(blur.check_config(), Ok(()));
}

/// `#[type_rules(copy = "refused")]` makes the type refuse a copy; a type without it allows one, and a
/// type made of a refused one refuses too.
#[derive(Type)]
#[type_key("acme:ticket")]
#[type_rules(copy = "refused")]
pub struct RefusedTicket(pub u32);

#[derive(Type)]
#[type_key("acme:plain")]
pub struct PlainTicket(pub u32);

#[derive(Type)]
#[type_key("acme:holder")]
pub struct HoldsTicket {
    pub ticket: RefusedTicket,
}

#[test]
fn the_type_attribute_round_trips_into_the_copy_rule() {
    use daedalus_types::CopyRule;
    assert_eq!(<RefusedTicket as Typed>::COPY, CopyRule::Refused);
    assert_eq!(<PlainTicket as Typed>::COPY, CopyRule::Allowed);
    assert_eq!(<Vec<RefusedTicket> as Typed>::COPY, CopyRule::Refused);
    assert_eq!(<Option<PlainTicket> as Typed>::COPY, CopyRule::Allowed);
    assert_eq!(
        <(PlainTicket, RefusedTicket) as Typed>::COPY,
        CopyRule::Refused
    );
    assert_eq!(<HoldsTicket as Typed>::COPY, CopyRule::Refused);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Type, daedalus_derive::FromLiteral)]
#[type_key("acme:stereo_algo")]
enum StereoAlgo {
    #[default]
    Sgbm,
    Bm,
}

#[derive(Clone, Default, NodeConfig)]
struct StereoConfig {
    #[port(default = "sgbm", options = ["sgbm", "bm"], label = "Algorithm")]
    algorithm: String,
    mode: StereoAlgo,
}

#[test]
fn config_options_and_unit_enum_from_literal_round_trip() {
    use daedalus_types::FromLiteral;
    assert_eq!(StereoConfig::FIELDS[0].rule.options, &["sgbm", "bm"]);
    let mode_field = &StereoConfig::FIELDS[1];
    assert_eq!(
        mode_field.typed.and_then(|typed| typed.expr()),
        Some((StereoAlgo::KEY, StereoAlgo::EXPR))
    );
    assert_eq!(
        StereoAlgo::from_literal(&Literal::Enum("Sgbm", None)).unwrap(),
        StereoAlgo::Sgbm
    );
    assert_eq!(
        StereoAlgo::from_literal(&Literal::Str("Bm")).unwrap(),
        StereoAlgo::Bm
    );
    assert_eq!(
        StereoAlgo::from_literal(&Literal::Str("other"))
            .unwrap_err()
            .code,
        Code::InvalidLiteral
    );
    assert_eq!(
        StereoAlgo::from_literal(&Literal::Enum("Sgbm", Some(&Literal::Int(1))))
            .unwrap_err()
            .code,
        Code::InvalidLiteral
    );
}
