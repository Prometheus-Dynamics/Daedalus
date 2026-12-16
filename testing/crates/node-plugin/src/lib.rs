//! A crate of `#[node]` functions, as any crate of nodes is written, and the one line that
//! ships it as a plugin. Linked into a host its nodes register from [`NODES`]; built as a
//! library a host loads, the same nodes arrive through the plugin entry.

#![forbid(unsafe_code)]

use daedalus_cpu::{Ctx, Fault};
use daedalus_cpu_author::{FanIn, OutView, Refused};
use daedalus_derive::{FromLiteral, NodeConfig, Type, WireForm};
use daedalus_macros::node;
use daedalus_registry::NodeRecord;

use std::ffi::c_void;
use std::sync::Arc;

use daedalus_abi::{
    ForeignHandle, ForeignTyped, SharedForeign, foreign_interface, provide_foreign,
};
use daedalus_types::{CopyRule, TypeExpr, TypeKey, Typed};

/// Each build of this crate frees through a heap of its own, so memory one build made and another
/// freed is counted (`np.heap` reads the count where it runs).
#[global_allocator]
static HEAP: daedalus_abi::counting::OwnHeap = daedalus_abi::counting::OwnHeap;

/// A node with nothing but its arguments.
#[node(id = "np.triple", inputs(x), outputs(y))]
fn triple(x: u32) -> u32 {
    x.wrapping_mul(3)
}

#[derive(Default)]
struct Total(u32);

/// A node that keeps state between ticks.
#[node(id = "np.total", inputs(x), outputs(sum), state(Total))]
fn total(x: u32, state: &mut Total) -> u32 {
    state.0 = state.0.wrapping_add(x);
    state.0
}

/// A node that fails on one input, and keeps a total otherwise: what a restart starts again.
#[node(id = "np.fragile", inputs(x), outputs(sum), state(Total))]
fn fragile(x: u32, state: &mut Total) -> Result<u32, Fault> {
    if x == 13 {
        return Err(Fault {
            code: 13,
            reason: "thirteen",
        });
    }
    state.0 = state.0.wrapping_add(x);
    Ok(state.0)
}

/// A node that reports on its own work.
#[node(id = "np.counted", inputs(x), outputs(y), metrics(seen = "count"))]
fn counted(x: u32, ctx: &Ctx) -> u32 {
    ctx.metric(CountedMetric::Seen, u64::from(x));
    x
}

/// A value of the crate's own, with a crossing form.
#[derive(Clone, Debug, PartialEq, Type, FromLiteral, WireForm)]
#[type_key("np.pair")]
pub struct Pair {
    pub low: u32,
    pub high: u32,
}

#[node(id = "np.split", inputs(x), outputs(pair))]
fn split(x: u32) -> Pair {
    Pair {
        low: x & 0xffff,
        high: x >> 16,
    }
}

#[node(id = "np.join", inputs(pair), outputs(y))]
fn join(pair: &Pair) -> u32 {
    pair.low + pair.high
}

/// Two pairs, each decoded from its crossing form as it is read.
#[node(id = "np.pairs", inputs(a, b), outputs(y))]
fn pairs(a: &Pair, b: &Pair) -> u32 {
    a.low + b.high
}

/// A megabyte made from a number, and read back: bytes pass by handle.
#[node(id = "np.fill", inputs(x), outputs(bytes))]
fn fill(x: u32) -> Vec<u8> {
    vec![x as u8; 1 << 20]
}

#[node(id = "np.first", inputs(bytes), outputs(y))]
fn first(bytes: &[u8]) -> u32 {
    u32::from(bytes[0]) + bytes.len() as u32
}

/// A node with an input a graph gives as a constant, which must be at least 1.
#[node(id = "np.scale", inputs(x, port(name = "by", min = 1)), outputs(y))]
fn scale(x: u32, by: u32) -> u32 {
    x.wrapping_mul(by)
}

/// A node's config.
#[derive(Clone, Default, Type, NodeConfig)]
#[type_key("np.shift")]
pub struct Shift {
    #[port(
        default = 1,
        min = 0,
        max = 1000,
        step = 1,
        label = "Add",
        unit = "steps",
        group = "move",
        description = "How far to move",
        source = "shift.add"
    )]
    pub add: u32,
    #[port(default = 0)]
    pub then_double: u32,
}

/// A node with a config.
#[node(
    id = "np.shifted",
    label = "Shift",
    inputs(x, config = Shift),
    outputs(y)
)]
fn shifted(x: u32, config: &Shift) -> u32 {
    let moved = x.wrapping_add(config.add);
    if config.then_double != 0 {
        moved.wrapping_mul(2)
    } else {
        moved
    }
}

/// A node that takes a fan-in, which a plugin's node cannot yet: the plugin refuses it when a
/// graph uses it, and says why.
#[node(id = "np.sum", inputs(items), outputs(y))]
fn sum(items: FanIn<'_, u32>) -> u32 {
    items.iter().fold(0, |sum, item| sum.wrapping_add(*item))
}

/// A value of the crate's own with no crossing form: it goes between two of the plugin's nodes as
/// it is, and cannot leave the plugin.
#[derive(Clone, Debug, PartialEq, Type)]
#[type_key("np.kept")]
pub struct Kept {
    pub items: Vec<u32>,
}

#[node(id = "np.keep", inputs(x), outputs(kept))]
fn keep(x: u32) -> Kept {
    Kept {
        items: (0..x % 64).collect(),
    }
}

#[node(id = "np.weigh", inputs(kept), outputs(y))]
fn weigh(kept: &Kept) -> u32 {
    kept.items.iter().sum::<u32>() + kept.items.len() as u32
}

/// Reads the value where it is, and fails on a weight of 15: the value is still in its cell when
/// the step fails.
#[node(id = "np.weigh_or_fail", inputs(kept), outputs(y))]
fn weigh_or_fail(kept: &Kept) -> Result<u32, Fault> {
    let weight = kept.items.iter().sum::<u32>();
    if weight == 15 {
        return Err(Fault {
            code: 15,
            reason: "fifteen",
        });
    }
    Ok(weight)
}

/// How many values this build handed from one of its nodes to another and the host has not yet
/// released: zero when no cell holds one.
#[node(id = "np.held", inputs(x), outputs(y))]
fn held(x: u32) -> u32 {
    let _ = x;
    daedalus_cpu::values_held() as u32
}

/// Where the bytes it was given are, the low 32 bits of their address: to tell bytes read where
/// another node made them from a copy.
#[node(id = "np.at", inputs(bytes), outputs(y))]
fn at(bytes: &[u8]) -> u32 {
    bytes.as_ptr() as usize as u32
}

foreign_interface! {
    /// What a [`Probe`]'s handle answers: a tag.
    pub interface ProbeFace("np:probe", version = 1);
    pub struct ProbeTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

/// A value held by a foreign handle, as a frame from a camera is: its nodes take and give the
/// handle, never a copy of what is behind it.
#[derive(Clone, Debug)]
pub struct Probe(pub SharedForeign);

impl Typed for Probe {
    const KEY: TypeKey = TypeKey::new("np.probe");
    const EXPR: TypeExpr = TypeExpr::Opaque(Self::KEY);
}

impl ForeignTyped for Probe {
    fn from_shared(shared: SharedForeign) -> Probe {
        Probe(shared)
    }
    fn shared(&self) -> &SharedForeign {
        &self.0
    }
    fn into_shared(self) -> SharedForeign {
        self.0
    }
}

/// The tag the probes this plugin makes answer with.
pub const MADE_TAG: u32 = 5;

/// What the plugin owns behind a probe it made.
struct Made;

extern "C" fn made_tag(_: *const c_void) -> u32 {
    MADE_TAG
}

static MADE_TABLE: ProbeTable = ProbeTable { tag: made_tag };
provide_foreign!(Made: ProbeFace = &MADE_TABLE);

/// Reads a probe where it is: its tag, or 0 for a handle of another interface.
#[node(id = "np.probe_tag", inputs(probe), outputs(y))]
fn probe_tag(probe: &Probe) -> u32 {
    match probe.0.view::<ProbeFace>() {
        Ok(view) => (view.vtable().tag)(view.data()),
        Err(_) => 0,
    }
}

/// Takes a probe and gives it on, as it is.
#[node(id = "np.probe_pass", inputs(probe), outputs(probe))]
fn probe_pass(probe: Probe) -> Probe {
    probe
}

/// Makes a probe the plugin owns.
#[node(id = "np.probe_make", inputs(x), outputs(probe))]
fn probe_make(x: u32) -> Probe {
    let _ = x;
    Probe(SharedForeign::new(
        ForeignHandle::from_arc::<Made, ProbeFace>(Arc::new(Made)),
    ))
}

foreign_interface! {
    /// Matches the `fixture:probe` v1 interface exported by `dylib-foreign-fixture`, with zero
    /// Rust crate dependency between the two `cdylib` plugins.
    pub interface FixtureProbeFace("fixture:probe", version = 1);
    pub struct FixtureProbeTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

/// A `CopyRule::Refused` foreign handle shared across separate `cdylib` plugins.
#[derive(Clone, Debug)]
pub struct RefusedFixtureHandle(pub SharedForeign);

impl Typed for RefusedFixtureHandle {
    const KEY: TypeKey = TypeKey::new("fixture.refused_handle");
    const EXPR: TypeExpr = TypeExpr::Opaque(Self::KEY);
    const COPY: CopyRule = CopyRule::Refused;
}

impl ForeignTyped for RefusedFixtureHandle {
    fn from_shared(shared: SharedForeign) -> RefusedFixtureHandle {
        RefusedFixtureHandle(shared)
    }
    fn shared(&self) -> &SharedForeign {
        &self.0
    }
    fn into_shared(self) -> SharedForeign {
        self.0
    }
}

/// Reads a `CopyRule::Refused` foreign handle produced by another `cdylib` plugin in place:
/// returns its tag XOR the low 24 bits of its `data()` pointer, with zero copies and zero heap
/// allocations.
#[node(id = "np.refused_tag", inputs(handle), outputs(y))]
fn refused_tag(handle: &RefusedFixtureHandle) -> Result<u32, Fault> {
    let view = handle.0.view::<FixtureProbeFace>().map_err(|_| Fault {
        code: 1,
        reason: "unexpected foreign interface",
    })?;
    let tag = (view.vtable().tag)(view.data());
    let ptr_lo = (view.data() as usize as u32) & 0x00ff_ffff;
    Ok((tag << 24) | ptr_lo)
}

/// The blocks of another build the build this node runs in has freed, plus `x`.
#[node(id = "np.heap", inputs(x), outputs(y))]
fn heap(x: u32) -> u32 {
    x + daedalus_abi::counting::foreign_frees() as u32
}

/// `n` bytes counting up, written in place.
#[node(id = "np.ramp", inputs(port(name = "n")))]
fn ramp(n: u32, mut out: OutView<'_, u8>) -> Result<(), Refused> {
    out.reserve(n as usize)?;
    out.extend((0..n).map(|at| at as u8))
}

/// A node in every part a declaration has, so the pin that a plugin's declaration arrives whole
/// covers each: its words, when it fires, a port's label, unit, group, description, default and
/// rule, one taken by value and one marked advanced, and an output that may give nothing.
#[node(
    id = "np.dressed",
    summary = "Scales a number, or gives nothing",
    description = "Every part of a declaration, for the pin that each crosses whole.",
    inputs(
        port(
            name = "x",
            label = "X",
            unit = "px",
            group = "in",
            description = "The number",
            default = 3,
            min = 1,
            max = 99,
            step = 2,
            odd,
            policy = "clamp",
            options = ["sgbm", "bm"]
        ),
        port(name = "gain", default = 1.5, advanced),
        pair
    ),
    outputs(port(name = "y", description = "Nothing for a zero gain")),
    fire = "any",
    reusable,
    shareable
)]
fn dressed(x: u32, gain: f64, pair: Pair) -> Option<u32> {
    (gain != 0.0).then(|| ((f64::from(x) * gain) as u32).wrapping_add(pair.low))
}

/// A config field that reads a number, and panics on 666 as it is read: what a step whose
/// decode panics on one value does to a patch of it.
#[derive(Clone, Debug, Default, PartialEq, Type)]
#[type_key("np.touchy")]
pub struct Touchy {
    pub n: u32,
}

/// The value [`Touchy`] panics on.
pub const DEVIL: i64 = 666;

impl daedalus_types::FromLiteral for Touchy {
    fn from_literal(value: &daedalus_types::Literal) -> Result<Touchy, daedalus_types::Error> {
        match value {
            daedalus_types::Literal::Int(DEVIL) => panic!("touchy can't read {DEVIL}"),
            other => Ok(Touchy {
                n: <u32 as daedalus_types::FromLiteral>::from_literal(other)?,
            }),
        }
    }
}

/// Two numbers a patch gives together, and a field that panics on one value as it is read.
#[derive(Clone, Default, Type, NodeConfig)]
#[type_key("np.twins")]
pub struct Twins {
    pub a: u32,
    pub b: u32,
    pub touchy: Touchy,
}

/// `x + a` while the config's two numbers agree, and `u32::MAX` when they don't: a config read
/// half from one value and half from another shows.
#[node(id = "np.twins", inputs(x, config = Twins), outputs(y))]
fn twins(x: u32, config: &Twins) -> u32 {
    if config.a == config.b {
        x.wrapping_add(config.a).wrapping_add(config.touchy.n)
    } else {
        u32::MAX
    }
}

/// A config whose `Default` breaks its own declaration: its declared default is 2 and its
/// maximum 3, and `Default` gives 7. Its check finds both where the plugin is built.
#[derive(Clone, Type, NodeConfig)]
#[type_key("np.drifted")]
pub struct Drifted {
    #[port(default = 2, max = 3)]
    pub level: u32,
}

impl Default for Drifted {
    fn default() -> Drifted {
        Drifted { level: 7 }
    }
}

#[node(id = "np.drifted", inputs(x, config = Drifted), outputs(y))]
fn drifted(x: u32, config: &Drifted) -> u32 {
    x.wrapping_add(config.level)
}

/// A wrapped number made by conversion, for the pin that a plugin's conversion crosses whole.
#[derive(Clone, Debug, PartialEq, Type, WireForm)]
#[type_key("np.wrapped")]
pub struct Wrapped {
    pub value: u32,
}

/// Converts a `u32` into a [`Wrapped`], scaling by 10.
#[node(id = "np.wrap", inputs(x), outputs(wrapped), conversion(cost = 10))]
fn wrap(x: u32) -> Wrapped {
    Wrapped {
        value: x.wrapping_mul(10),
    }
}

/// Reads a [`Wrapped`] back as its `u32` value.
#[node(id = "np.unwrap", inputs(wrapped), outputs(y))]
fn unwrap(wrapped: &Wrapped) -> u32 {
    wrapped.value
}

/// Multi-output node returning `(x / 10, x % 10)`, for verifying a `cdylib` plugin node when one
/// of its outputs is left unwired.
#[node(id = "np.divmod", inputs(x), outputs(quot, rem))]
fn divmod(x: u32) -> (u32, u32) {
    (x / 10, x % 10)
}

static TAG_TABLE_DECODES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A variable-size wire-crossed lookup table (e.g. calibration or known markers) whose `WireForm`
/// counts how many times it was decoded from `cpu.wire`.
#[derive(Clone, Debug, PartialEq, Type, FromLiteral)]
#[type_key("np.tag_table")]
pub struct TagTable {
    pub tags: Vec<u32>,
}

impl daedalus_types::WireForm for TagTable {
    fn wire_len(&self) -> usize {
        <Vec<u32> as daedalus_types::WireForm>::wire_len(&self.tags)
    }

    fn write_wire(&self, out: &mut [u8]) -> usize {
        <Vec<u32> as daedalus_types::WireForm>::write_wire(&self.tags, out)
    }

    fn read_wire(bytes: &[u8]) -> Option<(Self, usize)> {
        TAG_TABLE_DECODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tags, read) = <Vec<u32> as daedalus_types::WireForm>::read_wire(bytes)?;
        Some((TagTable { tags }, read))
    }
}

/// Produces a 20-element `TagTable` (84 wire bytes, larger than an inline cell so untapped
/// plugin-internal edges use `hand_inside` opaque handover).
#[node(id = "np.make_tags", inputs(x), outputs(table))]
fn make_tags(x: u32) -> TagTable {
    TagTable {
        tags: (0..20).map(|i| x.wrapping_add(i)).collect(),
    }
}

/// Combines a per-tick `x` with a constant or held `TagTable`.
#[node(id = "np.tag_match", inputs(x, table), outputs(y))]
fn tag_match(x: u32, table: &TagTable) -> u32 {
    let sum: u32 = table.tags.iter().copied().fold(0u32, u32::wrapping_add);
    x.wrapping_add(sum)
}

/// Returns how many times `TagTable::from_wire` ran inside this plugin.
#[node(id = "np.tag_decodes", inputs(x), outputs(y))]
fn tag_decodes(x: u32) -> u32 {
    let _ = x;
    TAG_TABLE_DECODES.load(std::sync::atomic::Ordering::Relaxed) as u32
}

/// Every node of this crate: what a host that links it registers.
pub const NODES: [&NodeRecord; 32] = [
    &TRIPLE_NODE,
    &TOTAL_NODE,
    &COUNTED_NODE,
    &SPLIT_NODE,
    &JOIN_NODE,
    &FILL_NODE,
    &FIRST_NODE,
    &FRAGILE_NODE,
    &SCALE_NODE,
    &SHIFTED_NODE,
    &SUM_NODE,
    &KEEP_NODE,
    &WEIGH_NODE,
    &WEIGH_OR_FAIL_NODE,
    &HELD_NODE,
    &AT_NODE,
    &PROBE_TAG_NODE,
    &PROBE_PASS_NODE,
    &PROBE_MAKE_NODE,
    &REFUSED_TAG_NODE,
    &HEAP_NODE,
    &RAMP_NODE,
    &PAIRS_NODE,
    &DRESSED_NODE,
    &TWINS_NODE,
    &DRIFTED_NODE,
    &WRAP_NODE,
    &UNWRAP_NODE,
    &DIVMOD_NODE,
    &MAKE_TAGS_NODE,
    &TAG_MATCH_NODE,
    &TAG_DECODES_NODE,
];

daedalus_cpu_plugin::export_nodes!("node-plugin", NODES);
