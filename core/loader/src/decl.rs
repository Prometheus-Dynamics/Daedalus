//! A node's whole declaration as it crosses the plugin boundary: tagged bytes, written by the
//! plugin's entry and read by the host, both with this module, so the two sides agree by
//! construction and no compiler has to match.
//!
//! The bytes are the magic `DDCL`, a format `u16`, then records, each a tag `u16`, a length
//! `u32` and that many bytes of value, little-endian. A record that holds others (a port, a
//! config, a fan-in, a metric, a rule) holds records of its own the same way. A tag a reader
//! does not know is skipped by its length, so a newer plugin's additions load in an older host.
//! A tag absent reads as that field's empty value. A constant (a default, a limit, a step) is in
//! the form a stored plan keeps it, [`daedalus_made::lit_bytes`].
//!
//! The host reads bytes from a library it did not build, so the reader trusts nothing: lengths
//! are checked against what is left before anything is taken, nesting and the whole length are
//! capped, a field given twice is refused rather than the last one winning, and every fault is
//! words naming the field, never a panic.
//!
//! | record | tag | value |
//! |---|---|---|
//! | node | 1 summary, 2 description | UTF-8 |
//! | node | 3 fire | `u8`: 0 any, 1 all |
//! | node | 4 reusable, 5 shareable | `u8` 1 |
//! | node | 6 input, 7 output | a port record, one per port in order |
//! | node | 8 fan-in, 9 metric, 10 config | a record of each, one per entry |
//! | node | 11 conversion | a conversion record |
//! | node | 12 foreign | UTF-8 type key held by foreign handles, one per entry |
//! | node | 13 label | UTF-8: the node's short title |
//! | conversion | 1 cost | `u32` |
//! | conversion | 2 lossy | `u8` 1 |
//! | port | 1 name, 2 type key | UTF-8 |
//! | port | 3 optional, 7 advanced, 13 conditional | `u8` 1 |
//! | port | 4 label, 5 unit, 6 group, 8 description, 11 source | UTF-8 |
//! | port | 9 default | a constant |
//! | port | 10 rule | a rule record |
//! | port | 12 access | `u8`: 0 read, 1 move, 2 modify, 3 view |
//! | port | 14 structure | the canonical bytes of its keyed type's expression |
//! | rule | 1 min, 2 max, 3 step | a constant |
//! | rule | 4 odd | `u8` 1 |
//! | rule | 5 policy | UTF-8 |
//! | rule | 6 option | UTF-8, one per allowed choice in order |
//! | fan-in | 1 prefix, 3 type key | UTF-8 |
//! | fan-in | 2 start | `u32` |
//! | metric | 1 name, 2 unit word | UTF-8 |
//! | config | 1 name, 2 type key | UTF-8 |
//! | config | 3 field | a port record, one per field in order |
//! | config | 4 fault | a fault record, one per fault its own check found |
//! | fault | 1 field, 2 what | UTF-8; no field is the config as a whole |
//!
//! A config's faults are what its `self_check` reported where the plugin was built, run as the
//! entry is written. A plugin built before they crossed writes no fault record: that reads as no
//! fault, and means no check ran, not that one passed.

use daedalus_graph::Lit;
use daedalus_registry::{
    Conversion, Fire, MetricUnit, OwnedConfig, OwnedDecl, OwnedFanIn, OwnedMetric, OwnedPort,
    OwnedRule, TypeRef,
};
use daedalus_types::TypeKey;
use daedalus_value::Access;

/// The first bytes of a declaration.
pub const MAGIC: [u8; 4] = *b"DDCL";
/// The format this build writes and reads. A record added later is a new tag, not a new format.
pub const FORMAT: u16 = 1;
/// The longest declaration a host reads.
pub const MAX_LEN: usize = 1 << 20;
/// How deep records may nest in one another.
pub const MAX_DEPTH: u32 = 8;

/// The tags of a node record.
pub mod node {
    pub const SUMMARY: u16 = 1;
    pub const DESCRIPTION: u16 = 2;
    pub const FIRE: u16 = 3;
    pub const REUSABLE: u16 = 4;
    pub const SHAREABLE: u16 = 5;
    pub const INPUT: u16 = 6;
    pub const OUTPUT: u16 = 7;
    pub const FANIN: u16 = 8;
    pub const METRIC: u16 = 9;
    pub const CONFIG: u16 = 10;
    pub const CONVERSION: u16 = 11;
    /// A type key whose values cross this node as foreign handles (`OWNER_FOREIGN`). Repeats, one
    /// per key. Absent in plugins built before foreign keys were declared in declarations.
    pub const FOREIGN: u16 = 12;
    /// The node's short title. Absent in plugins built before titles crossed: it reads as none.
    pub const LABEL: u16 = 13;
}

/// The tags of a conversion record.
pub mod conversion {
    pub const COST: u16 = 1;
    pub const LOSSY: u16 = 2;
}

/// The tags of a port record, a node's port or a config's field.
pub mod port {
    pub const NAME: u16 = 1;
    pub const KEY: u16 = 2;
    pub const OPTIONAL: u16 = 3;
    pub const LABEL: u16 = 4;
    pub const UNIT: u16 = 5;
    pub const GROUP: u16 = 6;
    pub const ADVANCED: u16 = 7;
    pub const DESCRIPTION: u16 = 8;
    pub const DEFAULT: u16 = 9;
    pub const RULE: u16 = 10;
    pub const SOURCE: u16 = 11;
    pub const ACCESS: u16 = 12;
    pub const CONDITIONAL: u16 = 13;
    /// What the port's keyed type is made of: its expression's canonical bytes
    /// (`TypeExpr::encode`). Written for a port whose Rust type is `Typed` and not structural;
    /// absent in plugins built before structures crossed.
    pub const STRUCTURE: u16 = 14;
}

/// The tags of a rule record.
pub mod rule {
    pub const MIN: u16 = 1;
    pub const MAX: u16 = 2;
    pub const STEP: u16 = 3;
    pub const ODD: u16 = 4;
    pub const POLICY: u16 = 5;
    /// One allowed choice for a discrete/enum parameter. Repeats, in declared order. Absent in
    /// plugins built before choices crossed: it reads as none.
    pub const OPTION: u16 = 6;
}

/// The tags of a fan-in record.
pub mod fanin {
    pub const PREFIX: u16 = 1;
    pub const START: u16 = 2;
    pub const KEY: u16 = 3;
}

/// The tags of a metric record.
pub mod metric {
    pub const NAME: u16 = 1;
    pub const UNIT: u16 = 2;
}

/// The tags of a config record.
pub mod config {
    pub const NAME: u16 = 1;
    pub const KEY: u16 = 2;
    pub const FIELD: u16 = 3;
    /// A fault the config's own check found where the plugin was built: a fault record, one per
    /// fault. The one tag that repeats by meaning; none means the plugin ran no check.
    pub const FAULT: u16 = 4;
}

/// The tags of a fault record.
pub mod fault {
    pub const FIELD: u16 = 1;
    pub const WHAT: u16 = 2;
}

mod write;

pub(crate) use write::write_decls;
pub use write::{
    ports_only_decl, ports_only_decl_with_foreign, write_decl, write_decl_with_foreign,
};

// ---- reading -----------------------------------------------------------------------------------

/// Why a declaration's bytes could not be read: the field, and what is wrong with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclError(pub String);

impl std::fmt::Display for DeclError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DeclError {}

fn refuse<T>(words: impl Into<String>) -> Result<T, DeclError> {
    Err(DeclError(words.into()))
}

/// The records of one record's value, read one at a time.
struct Records<'a> {
    bytes: &'a [u8],
    /// The tags seen so far that may be given once, by bit.
    seen: u64,
    depth: u32,
    /// What the record is, for the words of a fault.
    what: &'a str,
}

impl<'a> Records<'a> {
    fn new(bytes: &'a [u8], depth: u32, what: &'a str) -> Result<Records<'a>, DeclError> {
        if depth > MAX_DEPTH {
            return refuse(format!(
                "{what} nests deeper than the {MAX_DEPTH} records a declaration may"
            ));
        }
        Ok(Records {
            bytes,
            seen: 0,
            depth,
            what,
        })
    }

    /// The next record's tag and value, or `None` at the end.
    fn next(&mut self) -> Result<Option<(u16, &'a [u8])>, DeclError> {
        if self.bytes.is_empty() {
            return Ok(None);
        }
        let Some((head, rest)) = self.bytes.split_first_chunk::<6>() else {
            return refuse(format!(
                "{} ends inside a record's tag and length: {} bytes left of 6",
                self.what,
                self.bytes.len()
            ));
        };
        let tag = u16::from_le_bytes([head[0], head[1]]);
        let len = u32::from_le_bytes([head[2], head[3], head[4], head[5]]) as usize;
        if len > rest.len() {
            return refuse(format!(
                "record {tag} of {} is {len} bytes long, past its end: {} bytes are left",
                self.what,
                rest.len()
            ));
        }
        let (value, rest) = rest.split_at(len);
        self.bytes = rest;
        Ok(Some((tag, value)))
    }

    /// Refuses a tag that may be given once and is given again.
    fn once(&mut self, tag: u16, name: &str) -> Result<(), DeclError> {
        let bit = 1u64 << (tag % 64);
        if self.seen & bit != 0 {
            return refuse(format!("{} gives its {name} twice", self.what));
        }
        self.seen |= bit;
        Ok(())
    }
}

fn text(value: &[u8], what: &str, name: &str) -> Result<String, DeclError> {
    match std::str::from_utf8(value) {
        Ok(text) => Ok(text.to_owned()),
        Err(_) => refuse(format!("the {name} of {what} is not valid UTF-8")),
    }
}

fn flag(value: &[u8], what: &str, name: &str) -> Result<bool, DeclError> {
    match value {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => refuse(format!(
            "the {name} of {what} is not one byte of 0 or 1: {value:?}"
        )),
    }
}

fn byte(value: &[u8], what: &str, name: &str) -> Result<u8, DeclError> {
    match value {
        [one] => Ok(*one),
        _ => refuse(format!(
            "the {name} of {what} is {} bytes, not one",
            value.len()
        )),
    }
}

fn lit(value: &[u8], what: &str, name: &str) -> Result<Lit, DeclError> {
    daedalus_made::lit_from_bytes(value)
        .map_err(|error| DeclError(format!("the {name} of {what} can't be read: {error}")))
}

fn key(value: &[u8], what: &str) -> Result<TypeKey, DeclError> {
    let key = text(value, what, "type key")?;
    TypeKey::shared(&key)
        .map_err(|_| DeclError(format!("the type key `{key}` of {what} is not a valid key")))
}

/// A port record as read: what a `PortC` also says, when the record says it, and the rest.
struct PortRead {
    name: Option<String>,
    key: Option<TypeKey>,
    optional: Option<bool>,
    port: OwnedPort,
}

fn read_port(value: &[u8], depth: u32, what: &str) -> Result<PortRead, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let mut read = PortRead {
        name: None,
        key: None,
        optional: None,
        port: OwnedPort::new(String::new(), TypeRef::Body),
    };
    while let Some((tag, value)) = records.next()? {
        let one = &mut read.port;
        match tag {
            port::NAME => {
                records.once(tag, "name")?;
                read.name = Some(text(value, what, "name")?);
            }
            port::KEY => {
                records.once(tag, "type key")?;
                read.key = Some(key(value, what)?);
            }
            port::OPTIONAL => {
                records.once(tag, "optional")?;
                read.optional = Some(flag(value, what, "optional")?);
            }
            port::LABEL => {
                records.once(tag, "label")?;
                one.label = text(value, what, "label")?;
            }
            port::UNIT => {
                records.once(tag, "unit")?;
                one.unit = text(value, what, "unit")?;
            }
            port::GROUP => {
                records.once(tag, "group")?;
                one.group = text(value, what, "group")?;
            }
            port::ADVANCED => {
                records.once(tag, "advanced")?;
                one.advanced = flag(value, what, "advanced")?;
            }
            port::DESCRIPTION => {
                records.once(tag, "description")?;
                one.description = text(value, what, "description")?;
            }
            port::DEFAULT => {
                records.once(tag, "default")?;
                one.default = Some(lit(value, what, "default")?);
            }
            port::RULE => {
                records.once(tag, "rule")?;
                let rule_of = format!("the rule of {what}");
                one.rule = read_rule(value, records.depth + 1, &rule_of)?;
            }
            port::SOURCE => {
                records.once(tag, "source")?;
                one.source = text(value, what, "source")?;
            }
            port::ACCESS => {
                records.once(tag, "access")?;
                one.access = match byte(value, what, "access")? {
                    0 => Access::Read,
                    1 => Access::Move,
                    2 => Access::Modify,
                    3 => Access::View,
                    other => return refuse(format!("the access of {what} is {other}, not 0 to 3")),
                };
            }
            port::CONDITIONAL => {
                records.once(tag, "conditional")?;
                one.conditional = flag(value, what, "conditional")?;
            }
            port::STRUCTURE => {
                records.once(tag, "structure")?;
                one.expr = Some(daedalus_registry::expr_from_bytes(value).ok_or_else(|| {
                    DeclError(format!(
                        "the structure of {what} is not one whole type expression"
                    ))
                })?);
            }
            _ => {}
        }
    }
    Ok(read)
}

fn read_rule(value: &[u8], depth: u32, what: &str) -> Result<OwnedRule, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let mut read = OwnedRule::default();
    while let Some((tag, value)) = records.next()? {
        match tag {
            rule::MIN => {
                records.once(tag, "min")?;
                read.min = Some(lit(value, what, "min")?);
            }
            rule::MAX => {
                records.once(tag, "max")?;
                read.max = Some(lit(value, what, "max")?);
            }
            rule::STEP => {
                records.once(tag, "step")?;
                read.step = Some(lit(value, what, "step")?);
            }
            rule::ODD => {
                records.once(tag, "odd")?;
                read.odd = flag(value, what, "odd")?;
            }
            rule::POLICY => {
                records.once(tag, "policy")?;
                read.policy = text(value, what, "policy")?;
            }
            rule::OPTION => {
                read.options.push(text(value, what, "option")?);
            }
            _ => {}
        }
    }
    Ok(read)
}

/// Lays a port record over the port its `PortC` declared. Whatever both say must agree.
fn over(port: &mut OwnedPort, read: PortRead, what: &str) -> Result<(), DeclError> {
    if read.name.as_ref().is_some_and(|name| *name != port.name) {
        return refuse(format!(
            "{what} is named `{}` in the declaration and `{}` in the entry",
            read.name.unwrap_or_default(),
            port.name
        ));
    }
    if read
        .key
        .as_ref()
        .is_some_and(|key| port.ty != TypeRef::Key(key.clone()))
    {
        return refuse(format!(
            "{what} has another type in the declaration than in the entry"
        ));
    }
    if read
        .optional
        .is_some_and(|optional| optional != port.optional)
    {
        return refuse(format!(
            "{what} is optional in one of the declaration and the entry and not the other"
        ));
    }
    let (name, ty, optional) = (
        std::mem::take(&mut port.name),
        port.ty.clone(),
        port.optional,
    );
    let mut kept = read.port;
    kept.name = name;
    kept.ty = ty;
    kept.optional = optional;
    *port = kept;
    Ok(())
}

fn read_fanin(value: &[u8], depth: u32, what: &str) -> Result<OwnedFanIn, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let (mut prefix, mut start, mut ty) = (String::new(), 0, None);
    while let Some((tag, value)) = records.next()? {
        match tag {
            fanin::PREFIX => {
                records.once(tag, "prefix")?;
                prefix = text(value, what, "prefix")?;
            }
            fanin::START => {
                records.once(tag, "start")?;
                let Ok(bytes) = <[u8; 4]>::try_from(value) else {
                    return refuse(format!(
                        "the start of {what} is {} bytes, not 4",
                        value.len()
                    ));
                };
                start = u32::from_le_bytes(bytes);
            }
            fanin::KEY => {
                records.once(tag, "type key")?;
                ty = Some(key(value, what)?);
            }
            _ => {}
        }
    }
    let Some(ty) = ty else {
        return refuse(format!("{what} has no type key"));
    };
    Ok(OwnedFanIn {
        prefix,
        start,
        ty: TypeRef::Key(ty),
    })
}

fn read_metric(value: &[u8], depth: u32, what: &str) -> Result<OwnedMetric, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let (mut name, mut unit) = (String::new(), None);
    while let Some((tag, value)) = records.next()? {
        match tag {
            metric::NAME => {
                records.once(tag, "name")?;
                name = text(value, what, "name")?;
            }
            metric::UNIT => {
                records.once(tag, "unit")?;
                let word = text(value, what, "unit")?;
                let Some(known) = MetricUnit::parse(&word) else {
                    return refuse(format!(
                        "the unit of {what} is `{word}`, not `ns` or `count`"
                    ));
                };
                unit = Some(known);
            }
            _ => {}
        }
    }
    let Some(unit) = unit else {
        return refuse(format!("{what} has no unit"));
    };
    Ok(OwnedMetric { name, unit })
}

fn read_config(value: &[u8], depth: u32, what: &str) -> Result<OwnedConfig, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let (mut name, mut ty, mut fields) = (String::new(), None, Vec::new());
    let mut faults = Vec::new();
    while let Some((tag, value)) = records.next()? {
        match tag {
            config::NAME => {
                records.once(tag, "name")?;
                name = text(value, what, "name")?;
            }
            config::KEY => {
                records.once(tag, "type key")?;
                ty = Some(key(value, what)?);
            }
            config::FAULT => {
                let fault = format!("fault {} of {what}", faults.len());
                faults.push(read_fault(value, records.depth + 1, &fault)?);
            }
            config::FIELD => {
                let field = format!("field {} of {what}", fields.len());
                let read = read_port(value, records.depth + 1, &field)?;
                let (Some(name), Some(key)) = (read.name, read.key) else {
                    return refuse(format!("{field} has no name or no type key"));
                };
                let mut kept = read.port;
                kept.name = name;
                kept.ty = TypeRef::Key(key);
                kept.optional = read.optional.unwrap_or(false);
                fields.push(kept);
            }
            _ => {}
        }
    }
    let Some(ty) = ty else {
        return refuse(format!("{what} has no type key"));
    };
    let mut config = OwnedConfig::new(name, TypeRef::Key(ty), fields);
    config.faults = faults;
    Ok(config)
}

/// One fault of a config's own check: the field (empty for the config as a whole), and what.
fn read_fault(value: &[u8], depth: u32, what: &str) -> Result<(String, String), DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let (mut field, mut said) = (String::new(), None);
    while let Some((tag, value)) = records.next()? {
        match tag {
            fault::FIELD => {
                records.once(tag, "field")?;
                field = text(value, what, "field")?;
            }
            fault::WHAT => {
                records.once(tag, "words")?;
                said = Some(text(value, what, "words")?);
            }
            _ => {}
        }
    }
    let Some(said) = said else {
        return refuse(format!("{what} says nothing of what is wrong"));
    };
    Ok((field, said))
}

fn read_conversion(value: &[u8], depth: u32, what: &str) -> Result<Conversion, DeclError> {
    let mut records = Records::new(value, depth, what)?;
    let (mut cost, mut lossy) = (0, false);
    while let Some((tag, value)) = records.next()? {
        match tag {
            conversion::COST => {
                records.once(tag, "cost")?;
                let Ok(bytes) = <[u8; 4]>::try_from(value) else {
                    return refuse(format!(
                        "the cost of {what} is {} bytes, not 4",
                        value.len()
                    ));
                };
                cost = u32::from_le_bytes(bytes);
            }
            conversion::LOSSY => {
                records.once(tag, "lossy")?;
                lossy = flag(value, what, "lossy")?;
            }
            _ => {}
        }
    }
    Ok(Conversion { cost, lossy })
}

/// Reads a node's declaration into `decl`, whose id, ports and body its `NodeC` gave. Every
/// field a tag gives is set; a tag absent leaves the field as it is, empty.
pub fn read_decl(bytes: &[u8], decl: &mut OwnedDecl) -> Result<(), DeclError> {
    read_decl_with_foreign(bytes, decl, &mut Vec::new())
}

/// Reads a node's declaration into `decl` and appends any declared foreign-handle type keys to
/// `foreign` (without duplicates).
pub fn read_decl_with_foreign(
    bytes: &[u8],
    decl: &mut OwnedDecl,
    foreign: &mut Vec<TypeKey>,
) -> Result<(), DeclError> {
    if bytes.len() > MAX_LEN {
        return refuse(format!(
            "the declaration is {} bytes, more than the {MAX_LEN} a host reads",
            bytes.len()
        ));
    }
    let Some((head, body)) = bytes.split_first_chunk::<6>() else {
        return refuse(format!(
            "the declaration is {} bytes, shorter than its magic and format",
            bytes.len()
        ));
    };
    if head[..4] != MAGIC {
        return refuse("the declaration does not start with `DDCL`");
    }
    let format = u16::from_le_bytes([head[4], head[5]]);
    if format != FORMAT {
        return refuse(format!(
            "the declaration is in format {format}, and this host reads format {FORMAT}"
        ));
    }
    let mut records = Records::new(body, 0, "the declaration")?;
    let (mut inputs, mut outputs) = (0, 0);
    while let Some((tag, value)) = records.next()? {
        match tag {
            node::LABEL => {
                records.once(tag, "label")?;
                decl.label = text(value, "the node", "label")?;
            }
            node::SUMMARY => {
                records.once(tag, "summary")?;
                decl.summary = text(value, "the node", "summary")?;
            }
            node::DESCRIPTION => {
                records.once(tag, "description")?;
                decl.description = text(value, "the node", "description")?;
            }
            node::FIRE => {
                records.once(tag, "fire")?;
                decl.fire = match byte(value, "the node", "fire")? {
                    0 => Fire::Any,
                    1 => Fire::All,
                    other => return refuse(format!("the fire of the node is {other}, not 0 or 1")),
                };
            }
            node::REUSABLE => {
                records.once(tag, "reusable")?;
                decl.reusable = flag(value, "the node", "reusable")?;
            }
            node::SHAREABLE => {
                records.once(tag, "shareable")?;
                decl.shareable = flag(value, "the node", "shareable")?;
            }
            node::INPUT | node::OUTPUT => {
                let (side, ports, at) = match tag {
                    node::INPUT => ("input", &mut decl.inputs, &mut inputs),
                    _ => ("output", &mut decl.outputs, &mut outputs),
                };
                let Some(port) = ports.get_mut(*at) else {
                    return refuse(format!(
                        "the declaration gives more {side}s than the entry's {}",
                        ports.len()
                    ));
                };
                let what = format!("{side} `{}`", port.name);
                let read = read_port(value, records.depth + 1, &what)?;
                over(port, read, &what)?;
                *at += 1;
            }
            node::FANIN => {
                let what = format!("fan-in {}", decl.fanin.len());
                decl.fanin
                    .push(read_fanin(value, records.depth + 1, &what)?);
            }
            node::METRIC => {
                let what = format!("metric {}", decl.metrics.len());
                decl.metrics
                    .push(read_metric(value, records.depth + 1, &what)?);
            }
            node::CONFIG => {
                let what = format!("config {}", decl.config.len());
                decl.config
                    .push(read_config(value, records.depth + 1, &what)?);
            }
            node::CONVERSION => {
                records.once(tag, "conversion")?;
                decl.conversion =
                    Some(read_conversion(value, records.depth + 1, "the conversion")?);
            }
            node::FOREIGN => {
                let parsed = key(value, "the node")?;
                if !foreign.contains(&parsed) {
                    foreign.push(parsed);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No record this format knows nests past four, so bytes alone can't reach the cap; a record
    /// added later that nests deeper meets it here.
    #[test]
    fn records_nested_past_the_cap_are_refused_in_words() {
        assert!(Records::new(&[], MAX_DEPTH, "a record").is_ok());
        let Err(DeclError(words)) = Records::new(&[], MAX_DEPTH + 1, "a record") else {
            panic!("a record past the cap reads");
        };
        assert_eq!(
            words,
            "a record nests deeper than the 8 records a declaration may"
        );
    }
}
