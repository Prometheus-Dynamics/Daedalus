//! A node's declaration crosses as tagged bytes, and the host reads bytes from a library it did
//! not build: what it writes reads back whole, a tag it does not know is skipped, and anything
//! malformed is refused in words naming the field, never a panic.

use daedalus_loader::decl::{self, DeclError, FORMAT, MAGIC, MAX_LEN, read_decl, write_decl};
use daedalus_registry::{
    ConfigDecl, Conversion, FanInDecl, Fire, MetricDecl, MetricUnit, NodeDecl, OwnedBody,
    OwnedDecl, OwnedPort, PortDecl, PortRule, Provider, Registry, SourceAt, TypeRef,
};
use daedalus_types::{Literal, TypeKey};
use daedalus_value::Access;

const U32: TypeRef = TypeRef::Key(TypeKey::new("u32"));

static INPUTS: [PortDecl; 2] = [
    PortDecl {
        copy: daedalus_types::CopyRule::Allowed,
        typed: None,
        name: "x",
        ty: U32,
        access: Access::Move,
        optional: true,
        default: Some(Literal::Int(3)),
        label: "X",
        unit: "px",
        group: "in",
        advanced: true,
        description: "The number",
        rule: PortRule {
            min: Some(Literal::Int(1)),
            max: Some(Literal::Float(9.5)),
            step: Some(Literal::Int(2)),
            odd: true,
            policy: "clamp",
            options: &["sgbm", "bm"],
        },
        conditional: false,
        source: "",
    },
    PortDecl {
        copy: daedalus_types::CopyRule::Allowed,
        typed: None,
        name: "mode",
        ty: TypeRef::Key(TypeKey::new("t.mode")),
        default: Some(Literal::Struct(&[
            ("words", Literal::Str("b")),
            ("more", Literal::List(&[Literal::Bool(true), Literal::Unit])),
            (
                "which",
                Literal::Enum("one", Some(&Literal::Bytes(&[1, 2]))),
            ),
        ])),
        access: Access::Read,
        optional: false,
        conditional: false,
        label: "",
        unit: "",
        group: "",
        advanced: false,
        description: "",
        source: "",
        rule: PortRule::NONE,
    },
];

static OUTPUTS: [PortDecl; 1] = [PortDecl {
    name: "y",
    ty: U32,
    access: Access::View,
    optional: false,
    conditional: true,
    default: None,
    label: "",
    unit: "",
    group: "",
    advanced: false,
    description: "Nothing for a zero",
    source: "",
    rule: PortRule::NONE,
    copy: daedalus_types::CopyRule::Allowed,
    typed: None,
}];

static FIELDS: [PortDecl; 2] = [
    PortDecl {
        copy: daedalus_types::CopyRule::Allowed,
        typed: None,
        name: "add",
        ty: U32,
        access: Access::Read,
        optional: false,
        conditional: false,
        default: Some(Literal::Int(1)),
        label: "Add",
        unit: "",
        group: "",
        advanced: false,
        description: "",
        source: "shift.add",
        rule: PortRule {
            min: Some(Literal::Int(0)),
            ..PortRule::NONE
        },
    },
    PortDecl {
        copy: daedalus_types::CopyRule::Allowed,
        typed: None,
        name: "then",
        ty: TypeRef::Key(TypeKey::new("bool")),
        access: Access::Read,
        optional: true,
        conditional: false,
        default: None,
        label: "",
        unit: "",
        group: "",
        advanced: false,
        description: "",
        source: "",
        rule: PortRule::NONE,
    },
];

static CONFIG: [ConfigDecl; 1] = [ConfigDecl {
    name: "config",
    ty: TypeRef::Key(TypeKey::new("t.shift")),
    fields: &FIELDS,
    self_check: daedalus_registry::self_check::nothing,
}];

static FANIN: [FanInDecl; 1] = [FanInDecl {
    prefix: "items",
    start: 1,
    ty: U32,
    copy: daedalus_types::CopyRule::Allowed,
    typed: None,
}];

static METRICS: [MetricDecl; 2] = [
    MetricDecl {
        name: "seen",
        unit: MetricUnit::Count,
    },
    MetricDecl {
        name: "took",
        unit: MetricUnit::Ns,
    },
];

/// A declaration with every part a declaration has.
static FULL: NodeDecl = NodeDecl {
    id: "t.full",
    at: SourceAt("here"),
    label: "Full",
    summary: "s",
    description: "d",
    inputs: &INPUTS,
    outputs: &OUTPUTS,
    config: &CONFIG,
    fanin: &FANIN,
    fire: Fire::Any,
    reusable: true,
    shareable: true,
    conversion: Some(Conversion {
        cost: 12,
        lossy: true,
    }),
    group: None,
    metrics: &METRICS,
    provider: Provider::NONE,
};

/// What a `NodeC` gives of `decl`: its id and its ports' names, keys and optionality.
fn from_entry(decl: &NodeDecl, id: &str) -> OwnedDecl {
    let ports = |ports: &[PortDecl]| -> Vec<OwnedPort> {
        ports
            .iter()
            .map(|port| {
                let mut owned = OwnedPort::new(port.name, port.ty.clone());
                owned.optional = port.optional;
                owned
            })
            .collect()
    };
    OwnedDecl::new(
        id,
        "here",
        ports(decl.inputs),
        ports(decl.outputs),
        OwnedBody::text("t", ""),
    )
}

fn read(bytes: &[u8]) -> Result<OwnedDecl, DeclError> {
    let mut decl = from_entry(&FULL, "t.read");
    read_decl(bytes, &mut decl).map(|()| decl)
}

fn refused(bytes: &[u8]) -> String {
    match read(bytes) {
        Ok(decl) => panic!("read as {decl:?}"),
        Err(DeclError(words)) => words,
    }
}

fn header() -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&FORMAT.to_le_bytes());
    out
}

fn record(tag: u16, value: &[u8]) -> Vec<u8> {
    let mut out = tag.to_le_bytes().to_vec();
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value);
    out
}

fn with(records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = header();
    for one in records {
        out.extend_from_slice(one);
    }
    out
}

#[test]
fn a_declaration_reads_back_as_it_was_written() {
    let bytes = write_decl(&FULL).expect("it writes");
    let mut owned = from_entry(&FULL, "t.whole");
    read_decl(&bytes, &mut owned).expect("it reads");
    assert_eq!(owned.ports_only, None);
    let mut registry = Registry::new();
    registry.register_owned(owned).expect("it joins");
    let entry = registry.entry("t.whole").expect("the entry");
    let got = entry.decl;
    assert_eq!(entry.ports_only(), None);
    assert_eq!(
        (got.label, got.summary, got.description),
        (FULL.label, FULL.summary, FULL.description)
    );
    assert_eq!(got.inputs, FULL.inputs);
    assert_eq!(got.outputs, FULL.outputs);
    assert_eq!(got.config, FULL.config);
    assert_eq!(got.fanin, FULL.fanin);
    assert_eq!(got.metrics, FULL.metrics);
    assert_eq!(
        (got.fire, got.reusable, got.shareable, got.conversion),
        (FULL.fire, FULL.reusable, FULL.shareable, FULL.conversion)
    );
    assert!(
        registry.config_faults().is_empty(),
        "a promoted config checks nothing"
    );
}

#[test]
fn a_ports_only_declaration_reads_as_its_ports() {
    let mut owned = from_entry(&FULL, "t.bare");
    read_decl(&decl::ports_only_decl(), &mut owned).expect("it reads");
    assert_eq!(owned.inputs, from_entry(&FULL, "t.bare").inputs);
    assert!(owned.config.is_empty() && owned.summary.is_empty());
}

#[test]
fn a_tag_the_host_does_not_know_is_skipped() {
    let port = [record(4000, b"later"), record(decl::port::LABEL, b"X")].concat();
    let bytes = with(&[
        record(999, b"a field added later"),
        record(decl::node::SUMMARY, b"s"),
        record(decl::node::INPUT, &port),
        record(u16::MAX, &[]),
    ]);
    let decl = read(&bytes).expect("unknown tags are skipped");
    assert_eq!(decl.summary, "s");
    assert_eq!(decl.inputs[0].label, "X");
}

#[test]
fn bytes_cut_short_are_refused_in_words() {
    let whole = write_decl(&FULL).expect("it writes");
    assert!(refused(&whole[..3]).contains("shorter than its magic and format"));
    let words = refused(&with(&[vec![1, 0, 5]]));
    assert!(
        words.contains("ends inside a record's tag and length"),
        "{words}"
    );
    // Cut inside its last record.
    let words = refused(&whole[..whole.len() - 1]);
    assert!(words.contains("past its end"), "{words}");
}

#[test]
fn a_length_past_the_end_is_refused_in_words() {
    let mut bytes = with(&[record(decl::node::SUMMARY, b"s")]);
    bytes[8] = 2; // the summary's length, now 2: one byte past the end
    let words = refused(&bytes);
    assert!(words.contains("past its end"), "{words}");
}

#[test]
fn a_field_given_twice_is_refused_in_words() {
    let words = refused(&with(&[
        record(decl::node::SUMMARY, b"a"),
        record(decl::node::SUMMARY, b"b"),
    ]));
    assert_eq!(words, "the declaration gives its summary twice");
    let port = [
        record(decl::port::UNIT, b"m"),
        record(decl::port::UNIT, b"s"),
    ]
    .concat();
    let words = refused(&with(&[record(decl::node::INPUT, &port)]));
    assert_eq!(words, "input `x` gives its unit twice");
}

#[test]
fn a_constant_nested_past_the_cap_is_refused_in_words() {
    // A list in a list, forty deep: past what a constant may nest.
    let mut lit = Vec::new();
    for _ in 0..40 {
        lit.push(6);
        lit.extend_from_slice(&1u32.to_le_bytes());
    }
    lit.push(0);
    let port = record(decl::port::DEFAULT, &lit);
    let words = refused(&with(&[record(decl::node::INPUT, &port)]));
    assert!(
        words.starts_with("the default of input `x` can't be read"),
        "{words}"
    );
}

#[test]
fn a_declaration_past_the_length_cap_is_refused_in_words() {
    let mut bytes = header();
    bytes.resize(MAX_LEN + 1, 0);
    let words = refused(&bytes);
    assert!(
        words.contains("more than the 1048576 a host reads"),
        "{words}"
    );
}

#[test]
fn text_that_is_not_utf8_is_refused_in_words() {
    let words = refused(&with(&[record(decl::node::SUMMARY, &[0xff, 0xfe])]));
    assert_eq!(words, "the summary of the node is not valid UTF-8");
    let config = record(decl::config::NAME, &[0xc3]);
    let words = refused(&with(&[record(decl::node::CONFIG, &config)]));
    assert_eq!(words, "the name of config 0 is not valid UTF-8");
}

#[test]
fn a_wrong_magic_format_or_port_is_refused_in_words() {
    assert!(refused(b"DDCX\x01\x00").contains("does not start with `DDCL`"));
    assert!(refused(b"DDCL\x02\x00").contains("format 2"));
    let port = record(decl::port::NAME, b"z");
    let words = refused(&with(&[record(decl::node::INPUT, &port)]));
    assert!(
        words.contains("named `z` in the declaration and `x`"),
        "{words}"
    );
    let three: Vec<Vec<u8>> = (0..3).map(|_| record(decl::node::INPUT, &[])).collect();
    assert!(refused(&with(&three)).contains("more inputs than the entry's 2"));
}

/// A small, fixed PRNG: the same cases every run, and no dependency.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Reads `bytes`, which must give a declaration or words, and never panic.
fn survives(bytes: &[u8]) {
    let outcome = std::panic::catch_unwind(|| read(bytes));
    match outcome {
        Ok(Ok(_)) => {}
        Ok(Err(DeclError(words))) => assert!(!words.is_empty(), "no words for {bytes:?}"),
        Err(_) => panic!("reading panicked on {bytes:?}"),
    }
}

#[test]
fn random_and_mutated_bytes_never_panic() {
    let valid = write_decl(&FULL).expect("it writes");
    for seed in [0x9e37_79b9_7f4a_7c15u64, 0xdead_beef_cafe_f00d, 7] {
        let mut rng = XorShift(seed);
        // Random bytes, half of them after a good header.
        for _ in 0..300 {
            let len = rng.below(96);
            let mut bytes: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            if rng.below(2) == 0 {
                bytes.splice(0..0, header());
            }
            survives(&bytes);
        }
        // A good declaration, mutated: a bit flipped, cut, a piece of itself spliced in, a run
        // repeated.
        for _ in 0..600 {
            let mut bytes = valid.clone();
            for _ in 0..=rng.below(3) {
                match rng.below(4) {
                    0 => {
                        let at = rng.below(bytes.len());
                        bytes[at] ^= 1 << rng.below(8);
                    }
                    1 => bytes.truncate(rng.below(bytes.len())),
                    2 => {
                        let (from, to) = (rng.below(valid.len()), rng.below(bytes.len()));
                        let len = rng.below(valid.len() - from);
                        bytes.splice(to..to, valid[from..from + len].iter().copied());
                    }
                    _ => {
                        let from = rng.below(bytes.len());
                        let len = rng.below(16).min(bytes.len() - from);
                        let run = bytes[from..from + len].to_vec();
                        for _ in 0..rng.below(4) {
                            bytes.splice(from..from, run.iter().copied());
                        }
                    }
                }
                if bytes.is_empty() {
                    break;
                }
            }
            survives(&bytes);
        }
    }
    // A record that claims more than is left can't make the reader take it.
    let mut claim = header();
    claim.extend_from_slice(&decl::node::SUMMARY.to_le_bytes());
    claim.extend_from_slice(&u32::MAX.to_le_bytes());
    survives(&claim);
}

/// A config's own check that finds two faults: one in a field, one in the config as a whole.
fn two_faults(report: daedalus_registry::self_check::Report<'_>) {
    report(
        "add",
        format_args!("`Default` gives 9, which is above its maximum 3"),
    );
    report(
        "",
        format_args!("`Default` is refused by its own check: odd"),
    );
}

static CHECKED_CONFIG: [ConfigDecl; 1] = [ConfigDecl {
    name: "config",
    ty: TypeRef::Key(TypeKey::new("t.shift")),
    fields: &FIELDS,
    self_check: two_faults,
}];

static CHECKED: NodeDecl = NodeDecl {
    id: "t.checked",
    at: SourceAt("here"),
    label: "",
    summary: "",
    description: "",
    inputs: &INPUTS,
    outputs: &OUTPUTS,
    config: &CHECKED_CONFIG,
    fanin: &[],
    fire: Fire::All,
    reusable: false,
    shareable: false,
    conversion: None,
    group: None,
    metrics: &[],
    provider: Provider::NONE,
};

#[test]
fn a_configs_own_faults_cross_with_it_and_are_reported_in_the_linked_words() {
    let bytes = write_decl(&CHECKED).expect("it writes");
    let mut owned = from_entry(&CHECKED, "t.checked");
    read_decl(&bytes, &mut owned).expect("it reads");
    let faults = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(field, what)| (field.to_string(), what.to_string()))
            .collect()
    };
    assert_eq!(
        owned.config[0].faults,
        faults(&[
            ("add", "`Default` gives 9, which is above its maximum 3"),
            ("", "`Default` is refused by its own check: odd"),
        ])
    );
    let mut registry = Registry::new();
    registry.register_owned(owned).expect("it joins");
    assert_eq!(
        registry.config_faults(),
        [
            "node `t.checked` config `config` field `add`: `Default` gives 9, which is above its \
             maximum 3",
            "node `t.checked` config `config`: `Default` is refused by its own check: odd",
        ]
    );
}

/// A declaration of one config record holding `inner`, after its name and key.
fn config_with(inner: &[Vec<u8>]) -> Vec<u8> {
    let mut config = [
        record(decl::config::NAME, b"config"),
        record(decl::config::KEY, b"t.shift"),
    ]
    .concat();
    for one in inner {
        config.extend_from_slice(one);
    }
    with(&[record(decl::node::CONFIG, &config)])
}

#[test]
fn a_fault_repeats_and_its_own_fields_do_not() {
    let fault = |field: &[u8], what: &[u8]| {
        let inner = [
            record(decl::fault::FIELD, field),
            record(decl::fault::WHAT, what),
        ]
        .concat();
        record(decl::config::FAULT, &inner)
    };
    let decl = read(&config_with(&[fault(b"a", b"one"), fault(b"a", b"two")]))
        .expect("a fault may repeat");
    assert_eq!(decl.config[0].faults.len(), 2);
    let twice = [
        record(decl::fault::WHAT, b"one"),
        record(decl::fault::WHAT, b"two"),
    ]
    .concat();
    assert_eq!(
        refused(&config_with(&[record(decl::config::FAULT, &twice)])),
        "fault 0 of config 0 gives its words twice"
    );
    let silent = record(decl::fault::FIELD, b"a");
    assert_eq!(
        refused(&config_with(&[record(decl::config::FAULT, &silent)])),
        "fault 0 of config 0 says nothing of what is wrong"
    );
    // A plugin built before faults crossed sends none: no check ran, and none is reported.
    let none = read(&config_with(&[])).expect("it reads");
    assert!(none.config[0].faults.is_empty());
}

#[test]
fn conversion_round_trips_and_malformed_records_are_refused() {
    let mut zero = FULL.clone();
    zero.conversion = Some(Conversion {
        cost: 0,
        lossy: false,
    });
    let bytes = write_decl(&zero).expect("it writes");
    let got = read(&bytes).expect("it reads");
    assert_eq!(
        got.conversion,
        Some(Conversion {
            cost: 0,
            lossy: false,
        })
    );

    // An unknown tag inside a conversion record is skipped, while known fields are kept.
    let with_extra = [
        record(decl::conversion::COST, &7u32.to_le_bytes()),
        record(99, b"future"),
    ]
    .concat();
    let got = read(&with(&[record(decl::node::CONVERSION, &with_extra)])).expect("skips unknown");
    assert_eq!(
        got.conversion,
        Some(Conversion {
            cost: 7,
            lossy: false,
        })
    );

    // Duplicate conversion, duplicate cost/lossy, wrong cost width, and invalid lossy byte fail.
    let dup = with(&[
        record(decl::node::CONVERSION, &[]),
        record(decl::node::CONVERSION, &[]),
    ]);
    assert_eq!(refused(&dup), "the declaration gives its conversion twice");

    let dup_cost = [
        record(decl::conversion::COST, &1u32.to_le_bytes()),
        record(decl::conversion::COST, &2u32.to_le_bytes()),
    ]
    .concat();
    assert_eq!(
        refused(&with(&[record(decl::node::CONVERSION, &dup_cost)])),
        "the conversion gives its cost twice"
    );

    let short_cost = record(decl::conversion::COST, &[1, 2]);
    assert_eq!(
        refused(&with(&[record(decl::node::CONVERSION, &short_cost)])),
        "the cost of the conversion is 2 bytes, not 4"
    );

    let bad_lossy = record(decl::conversion::LOSSY, &[2]);
    assert_eq!(
        refused(&with(&[record(decl::node::CONVERSION, &bad_lossy)])),
        "the lossy of the conversion is not one byte of 0 or 1: [2]"
    );
}

#[test]
fn foreign_type_keys_cross_in_declarations() {
    let bytes = decl::write_decl_with_foreign(&FULL, &["acme.frame", "acme.frame", "acme.mesh"])
        .expect("writes with foreign keys");
    let mut owned = from_entry(&FULL, "t.foreign");
    let mut foreign = Vec::new();
    decl::read_decl_with_foreign(&bytes, &mut owned, &mut foreign).expect("reads with foreign");
    assert_eq!(
        foreign,
        [TypeKey::new("acme.frame"), TypeKey::new("acme.mesh")]
    );
    // Old readers calling `read_decl` ignore the foreign list without error.
    let mut plain = from_entry(&FULL, "t.foreign");
    read_decl(&bytes, &mut plain).expect("read_decl still succeeds");
    assert_eq!(plain.summary, owned.summary);

    // Ports-only declarations carry foreign keys too.
    let bare = decl::ports_only_decl_with_foreign(&["acme.handle"]).expect("writes bare foreign");
    let mut bare_owned = from_entry(&FULL, "t.bare");
    let mut bare_foreign = Vec::new();
    decl::read_decl_with_foreign(&bare, &mut bare_owned, &mut bare_foreign)
        .expect("reads bare foreign");
    assert_eq!(bare_foreign, [TypeKey::new("acme.handle")]);

    // Invalid foreign type keys are refused on write and on read.
    let err = decl::write_decl_with_foreign(&FULL, &["bad key!"]).expect_err("invalid key");
    assert!(err.contains("bad key!"), "{err}");
    let bad = with(&[record(decl::node::FOREIGN, b"bad key!")]);
    let words = refused(&bad);
    assert!(words.contains("not a valid key"), "{words}");
}
