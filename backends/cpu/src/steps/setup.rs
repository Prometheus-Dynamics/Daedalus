//! What a body needs to be built from a plan. Only with an allocator.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use bumpalo::Bump;
use daedalus_backend::ConstOf;
use daedalus_registry::self_check::{ConfigFault, breach, float_number, int_number};
use daedalus_registry::{NodeDecl, PortRule, TransferRecord};
use daedalus_runner::Held;

use daedalus_types::{FromLiteral, Literal, NodeIndex};

pub use alloc::string::String as StepString;
pub use daedalus_graph::Lit;

use super::live::{Arrived, Live, Readers};
use super::{ConstTable, ConstView, Keep, Kind, LitOf, WireCache, ports};
use daedalus_abi::Slot;

/// What one node in one graph needs from the plan.
pub struct Setup<'a> {
    pub node: NodeIndex,
    pub inputs: u16,
    pub consts: &'a [ConstOf<'a>],
    /// What each output of the node keeps between ticks, by output index. An output not listed
    /// is `Fresh`.
    pub keep: &'a [super::Keep],
    /// Which inputs read a value in `cpu.wire`, whose cells hold their type's wire form: a bit
    /// for each fixed input ([`ports::wire_bit`]), and [`ports::FAN_IN_WIRE`] for the fan-in.
    /// Each is read through its type's `WireForm`.
    pub wire_inputs: u32,
    /// The node's id, for a refusal to name.
    pub id: &'a str,
    /// Room lent for the node's outputs placed in memory another backend offers: see
    /// [`super::OutView`].
    pub lent: &'a [daedalus_backend::LentRoom],
    /// Where the step registers how its constants are decoded, so a host can change one while
    /// the graph runs. `None` fixes them as the step is built.
    pub readers: Option<&'a Readers>,
    /// The step is a plugin's node, built by the plugin: a value placed in its crossing form
    /// crosses the plugin's boundary, rather than leaving the program for a worker.
    pub plugin: bool,
}

impl<'a> Setup<'a> {
    fn value(&self, port: &str) -> Option<&'a Lit> {
        self.consts
            .iter()
            .find(|one| one.node == self.node && one.port == port)
            .map(|one| one.value)
    }

    /// The field `name` of the node's config as the plan gives it, borrowed from the plan: the
    /// planner folds a field set by a const of its own into the config struct, so this is the
    /// one place a field is. `None` when the node has no config or the config no such field.
    /// Nothing is copied or kept; decode the value with the node's own reader, or use
    /// [`read_config`] to decode the whole config and take later values too.
    pub fn config_field(&self, name: &str) -> Option<&'a Lit> {
        let Lit::Struct(fields) = self.value("config")? else {
            return None;
        };
        fields
            .iter()
            .find(|field| field.name == name)
            .map(|field| &field.value)
    }
}

/// The rule a node's port declares, by its name. A transfer's ports declare none.
pub trait PortRules {
    fn rule_of(&self, port: &str) -> PortRule;
}

impl PortRules for NodeDecl {
    fn rule_of(&self, port: &str) -> PortRule {
        self.inputs
            .iter()
            .find(|one| one.name == port)
            .map_or(PortRule::NONE, |one| one.rule)
    }
}

/// A transfer's ports declare no rule.
impl PortRules for TransferRecord {
    fn rule_of(&self, _: &str) -> PortRule {
        PortRule::NONE
    }
}

/// A refusal of a config, in the words a plan and a patch both give: the field and the limit it
/// breaks, or the config's own check's words.
pub fn config_refusal(id: &str, fault: ConfigFault) -> String {
    match fault {
        ConfigFault::Field { field, breach } => {
            format!("node `{id}` port `config.{field}`: {breach}")
        }
        ConfigFault::Check(why) => format!("node `{id}`: {why}"),
    }
}

/// Builds a node's config from the plan with `decode`, and registers `decode` for a value that
/// comes later: one decoder, so a patched config is refused in the words a planned one is.
/// `decode` is the whole check: the fields fit their type, each field is within its rule, and
/// the config's own checks pass. A value that fails any of them is refused, and a patch keeps
/// the old one.
pub fn read_config<C: Send + 'static>(
    setup: &Setup<'_>,
    consts: &mut Consts,
    decode: impl Fn(&[(&str, Literal<'_>)]) -> Result<C, String> + Send + Sync + 'static,
) -> Result<C, String> {
    let config = match setup.value("config") {
        Some(value) => fields_of(value, &decode).unwrap_or_else(|| decode(&[]))?,
        None => decode(&[])?,
    };
    consts
        .live
        .read(setup.readers, setup.node, "config", move |value| {
            let config = fields_of(value, &decode)
                .ok_or_else(|| String::from("the config doesn't fit its type"))??;
            let config: Box<dyn core::any::Any + Send> = Box::new(config);
            Ok(Arrived::Config(config))
        });
    Ok(config)
}

/// Finds a field in a config's fields, as [`read_config`] passes them.
pub fn field<'a, 'b>(fields: &'a [(&'b str, Literal<'b>)], name: &str) -> Option<&'a Literal<'b>> {
    fields
        .iter()
        .find(|(field, _)| *field == name)
        .map(|(_, value)| value)
}

/// Runs `decode` on a config struct's fields, each borrowed from `value` for the call. `None`
/// when `value` is no struct.
fn fields_of<C>(
    value: &Lit,
    decode: &impl Fn(&[(&str, Literal<'_>)]) -> Result<C, String>,
) -> Option<Result<C, String>> {
    let Lit::Struct(all) = value else {
        return None;
    };
    let arena = Bump::new();
    let fields = arena.alloc_slice_fill_iter(
        all.iter()
            .map(|field| (field.name.as_str(), borrow(&field.value, &arena))),
    );
    Some(decode(fields))
}

/// A constant's number, as a rule reads it: a whole number or a float. `None` for anything else.
fn number_of(value: &Lit) -> Option<(f64, bool)> {
    match value {
        Lit::Int(value) => Some(int_number(*value)),
        Lit::Float(value) => Some(float_number(*value)),
        _ => None,
    }
}

/// Decodes a plan value as a [`Literal`] that borrows from `value`, and calls `f` with it. Text,
/// bytes and names are borrowed; a list's or a struct's slices live in an arena that is freed
/// when this returns, so a decode keeps nothing: its output owns its own data.
fn with_literal<R>(value: &Lit, f: impl FnOnce(&Literal<'_>) -> R) -> R {
    let arena = Bump::new();
    let literal = borrow(value, &arena);
    f(&literal)
}

/// A plan value as a [`Literal`] borrowed from `value`, with any slices in `arena`.
fn borrow<'a>(value: &'a Lit, arena: &'a Bump) -> Literal<'a> {
    match value {
        Lit::Unit => Literal::Unit,
        Lit::Bool(value) => Literal::Bool(*value),
        Lit::Int(value) => Literal::Int(*value),
        Lit::Float(value) => Literal::Float(*value),
        Lit::Str(value) => Literal::Str(value.as_str()),
        Lit::Bytes(value) => Literal::Bytes(value.as_slice()),
        Lit::List(values) => {
            Literal::List(arena.alloc_slice_fill_iter(values.iter().map(|one| borrow(one, arena))))
        }
        Lit::Struct(fields) => Literal::Struct(
            arena.alloc_slice_fill_iter(
                fields
                    .iter()
                    .map(|field| (field.name.as_str(), borrow(&field.value, arena))),
            ),
        ),
        Lit::Enum { name, payload } => Literal::Enum(
            name.as_str(),
            payload
                .as_deref()
                .map(|value| &*arena.alloc(borrow(value, arena))),
        ),
    }
}

impl<T: FromLiteral + 'static> LitOf<T> {
    pub const DECODE: Option<fn(&Lit) -> Option<T>> =
        Some(|value| with_literal(value, |literal| T::from_literal(literal).ok()));
}

/// One constant per fixed input that has one, per-input wire decode cache (when any input reads
/// `cpu.wire`), and where a later value for one arrives. Empty when the node has none.
#[derive(Default)]
pub struct Consts {
    held: Vec<Option<Held>>,
    wire_cache: Vec<WireCache>,
    live: Live,
}

impl ConstTable for Consts {
    #[inline]
    fn slot(&self, at: usize) -> Option<&Slot> {
        self.held.get(at)?.as_ref().map(Held::slot)
    }

    #[inline]
    fn split(&mut self) -> (ConstView<'_>, &mut [WireCache]) {
        (ConstView { held: &self.held }, &mut self.wire_cache)
    }

    #[cold]
    #[inline(never)]
    fn refresh<C: 'static>(&mut self, config: &mut C) {
        for arrived in self.live.take() {
            match arrived {
                Arrived::Input(at, held) => {
                    if let Some(slot) = self.held.get_mut(at) {
                        *slot = Some(held);
                    }
                }
                Arrived::Config(new) => {
                    if let Ok(new) = new.downcast::<C>() {
                        *config = *new;
                    }
                }
            }
        }
    }
}

/// What a body's declaration calls its outputs, for a refusal to name one.
pub trait OutputNames {
    fn output_name(&self, at: usize) -> &'static str;
}

impl OutputNames for daedalus_registry::NodeDecl {
    fn output_name(&self, at: usize) -> &'static str {
        self.outputs.get(at).map_or("out", |port| port.name)
    }
}

/// A transfer has one output, the value it moved.
impl OutputNames for daedalus_registry::TransferRecord {
    fn output_name(&self, _: usize) -> &'static str {
        "value"
    }
}

/// Refuses an output placed in `cpu.wire` whose type has no wire form, which is the only form a
/// value leaves this program in: a Rust value in the host's memory never reaches a worker or a
/// plugin. A value held by a foreign handle crosses a plugin's boundary as the handle. `outputs`
/// are each output's name, whether its type has a wire form or is held by a foreign handle, and
/// the type's name.
pub fn check_wire(setup: &Setup<'_>, outputs: &[(&str, bool, bool, &str)]) -> Result<(), String> {
    for (at, (name, has, foreign, ty)) in outputs.iter().enumerate() {
        if setup.keep.get(at).is_some_and(|keep| keep.wire()) && !has && !foreign {
            let by = match setup.plugin {
                true => "by a node outside this plugin: the edge crosses the plugin's boundary",
                false => "outside this program (by a worker or a plugin)",
            };
            return Err(format!(
                "output `{name}` of {} is read {by}, but {ty} has no crossing form: add #[derive(WireForm)] to {ty}",
                setup.id
            ));
        }
    }
    Ok(())
}

/// The empty table for `fixed` inputs. It only takes room for constants when the node has one,
/// and for wire decode caches when at least one fixed input reads `cpu.wire`.
pub fn consts_for(setup: &Setup<'_>, fixed: usize) -> Consts {
    let any = setup.consts.iter().any(|one| one.node == setup.node);
    let mut consts = Consts::default();
    if any {
        consts.held.resize_with(fixed, || None);
    }
    if setup.wire_inputs & !ports::FAN_IN_WIRE != 0 {
        consts.wire_cache.resize_with(fixed, WireCache::default);
    }
    consts
}

/// A constant for port `port` of node `id`, of kind `kind`, decoded from `value`. A number
/// that breaks the port's `rule` is refused in the planner's words.
fn held<T: Send + Sync + 'static>(
    value: &Lit,
    id: &str,
    port: &str,
    kind: Kind<T>,
    rule: &PortRule,
) -> Result<Held, String> {
    let decode = kind
        .decode
        .ok_or_else(|| format!("port `{port}` can't be set from a constant"))?;
    let decoded =
        decode(value).ok_or_else(|| format!("the constant for port `{port}` doesn't fit"))?;
    if let Some(breached) = number_of(value).and_then(|number| breach(rule, number)) {
        return Err(format!("node `{id}` port `{port}`: {breached}"));
    }
    Ok(Held::new(|buf, slot| {
        ports::encode(
            decoded,
            kind,
            Keep::Fresh,
            &mut (),
            buf,
            slot,
            &mut daedalus_abi::StepCx::new(),
            0,
        );
    }))
}

/// Fixes input `at`'s constant, if the graph gave one, and registers how a later value for it
/// is decoded: the same way, so it is refused in the same words. `rule` is the port's own.
pub fn store_const<T: Send + Sync + 'static>(
    setup: &Setup<'_>,
    port: &str,
    at: usize,
    kind: Kind<T>,
    rule: PortRule,
    consts: &mut Consts,
) -> Result<(), String> {
    let Some(value) = setup.value(port) else {
        return Ok(());
    };
    consts.held[at] = Some(held(value, setup.id, port, kind, &rule)?);
    let name = String::from(port);
    let id = String::from(setup.id);
    consts
        .live
        .read(setup.readers, setup.node, port, move |value| {
            held(value, &id, &name, kind, &rule).map(|held| Arrived::Input(at, held))
        });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::size_of;

    /// A list of `n` integers, as a plan gives a large list constant.
    fn list(n: usize) -> Lit {
        Lit::List((0..n).map(|at| Lit::Int(at as i64)).collect())
    }

    /// A decode's arena is the same size on every patch of one constant, so it is bounded by
    /// the value and not by the number of patches. [`with_literal`] frees its arena when it
    /// returns, so nothing a decode allocates outlives the decode; the arena's allocated bytes
    /// are what can be read here.
    #[test]
    fn the_decode_arena_is_the_same_size_on_every_patch() {
        let value = list(10_000);
        let arena = Bump::new();
        let _ = borrow(&value, &arena);
        let first = arena.allocated_bytes();
        assert!(first >= 10_000 * size_of::<Literal<'_>>());
        for _ in 0..1_000 {
            let arena = Bump::new();
            let decoded = borrow(&value, &arena);
            assert_eq!(arena.allocated_bytes(), first);
            assert!(matches!(decoded, Literal::List(items) if items.len() == 10_000));
        }
    }
}
