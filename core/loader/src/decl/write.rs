//! Writing a declaration: what a plugin's entry does with each node it declares.

use daedalus_graph::{Lit, LitField};
use daedalus_registry::{Fire, NodeDecl, PortDecl, PortRule, TypeRef, TypedRule};
use daedalus_types::Literal;
use daedalus_value::Access;

use super::{FORMAT, MAGIC, MAX_LEN, config, conversion, fanin, fault, metric, node, port, rule};

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn put(&mut self, tag: u16, value: &[u8]) -> Result<(), String> {
        let len = u32::try_from(value.len()).map_err(|_| "a record is too long".to_string())?;
        self.buf.extend_from_slice(&tag.to_le_bytes());
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(value);
        Ok(())
    }

    fn text(&mut self, tag: u16, text: &str) -> Result<(), String> {
        if text.is_empty() {
            return Ok(());
        }
        self.put(tag, text.as_bytes())
    }

    fn flag(&mut self, tag: u16, on: bool) -> Result<(), String> {
        if on { self.put(tag, &[1]) } else { Ok(()) }
    }

    fn lit(&mut self, tag: u16, value: Option<&Literal>) -> Result<(), String> {
        let Some(value) = value else {
            return Ok(());
        };
        let bytes = daedalus_made::lit_bytes(&lit_of(value)).map_err(|error| error.to_string())?;
        self.put(tag, &bytes)
    }

    fn nest(
        &mut self,
        tag: u16,
        write: impl FnOnce(&mut Writer) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut inner = Writer { buf: Vec::new() };
        write(&mut inner)?;
        self.put(tag, &inner.buf)
    }
}

/// A declaration's constant in the form a stored plan keeps it.
fn lit_of(value: &Literal) -> Lit {
    match value {
        Literal::Unit => Lit::Unit,
        Literal::Bool(value) => Lit::Bool(*value),
        Literal::Int(value) => Lit::Int(*value),
        Literal::Float(value) => Lit::Float(*value),
        Literal::Str(value) => Lit::Str((*value).to_string()),
        Literal::Bytes(value) => Lit::Bytes(value.to_vec()),
        Literal::List(items) => Lit::List(items.iter().map(lit_of).collect()),
        Literal::Struct(fields) => Lit::Struct(
            fields
                .iter()
                .map(|(name, value)| LitField {
                    name: (*name).to_string(),
                    value: lit_of(value),
                })
                .collect(),
        ),
        Literal::Enum(name, payload) => Lit::Enum {
            name: (*name).to_string(),
            payload: payload.map(|value| Box::new(lit_of(value))),
        },
    }
}

fn key_of<'a>(ty: &'a TypeRef, what: &str) -> Result<&'a str, String> {
    match ty {
        TypeRef::Key(key) => Ok(key.as_str()),
        _ => Err(format!(
            "{what} has a type with no key of its own, and a plugin's entry names a type by its key"
        )),
    }
}

/// A port's record. A node's port is named, and its type and whether it may stay unwired are
/// in its `PortC`; a config's field carries those too.
fn write_port(w: &mut Writer, port: &PortDecl, field: bool, what: &str) -> Result<(), String> {
    w.text(port::NAME, port.name)?;
    if field {
        w.text(port::KEY, key_of(&port.ty, what)?)?;
        w.flag(port::OPTIONAL, port.optional)?;
    }
    w.text(port::LABEL, port.label)?;
    w.text(port::UNIT, port.unit)?;
    w.text(port::GROUP, port.group)?;
    w.flag(port::ADVANCED, port.advanced)?;
    w.text(port::DESCRIPTION, port.description)?;
    w.lit(port::DEFAULT, port.default.as_ref())?;
    if !port.rule.is_none() {
        w.nest(port::RULE, |w| write_rule(w, &port.rule))?;
    }
    w.text(port::SOURCE, port.source)?;
    if port.access != Access::Read {
        w.put(port::ACCESS, &[access_byte(port.access)])?;
    }
    w.flag(port::CONDITIONAL, port.conditional)?;
    // What the port's keyed type is made of, so a host can write and read its value as bytes. A
    // structural type is its own expression already, and a key the Rust type does not give is
    // not the port's.
    if let Some((key, expr)) = port.typed.and_then(TypedRule::expr)
        && port.ty == TypeRef::Key(key)
    {
        let mut bytes = Vec::new();
        expr.encode(&mut |part| bytes.extend_from_slice(part));
        w.put(port::STRUCTURE, &bytes)?;
    }
    Ok(())
}

fn write_rule(w: &mut Writer, given: &PortRule) -> Result<(), String> {
    w.lit(rule::MIN, given.min.as_ref())?;
    w.lit(rule::MAX, given.max.as_ref())?;
    w.lit(rule::STEP, given.step.as_ref())?;
    w.flag(rule::ODD, given.odd)?;
    w.text(rule::POLICY, given.policy)?;
    for option in given.options {
        w.put(rule::OPTION, option.as_bytes())?;
    }
    Ok(())
}

fn access_byte(access: Access) -> u8 {
    match access {
        Access::Read => 0,
        Access::Move => 1,
        Access::Modify => 2,
        Access::View => 3,
    }
}

/// Writes a node's whole declaration, everything a host reads but its id, source, body and the
/// names, type keys and optionality of its ports, which its `NodeC` carries. Refused in words
/// when a part has a type with no key of its own, which an entry cannot name.
pub fn write_decl(decl: &NodeDecl) -> Result<Vec<u8>, String> {
    write_decl_with_foreign(decl, &[])
}

/// As [`write_decl`], plus foreign-handle type keys declared for this node.
pub fn write_decl_with_foreign(decl: &NodeDecl, foreign: &[&str]) -> Result<Vec<u8>, String> {
    let mut w = header();
    w.text(node::SUMMARY, decl.summary)?;
    w.text(node::LABEL, decl.label)?;
    w.text(node::DESCRIPTION, decl.description)?;
    if decl.fire != Fire::default() {
        w.put(
            node::FIRE,
            &[match decl.fire {
                Fire::Any => 0,
                Fire::All => 1,
            }],
        )?;
    }
    w.flag(node::REUSABLE, decl.reusable)?;
    w.flag(node::SHAREABLE, decl.shareable)?;
    if let Some(conv) = decl.conversion {
        w.nest(node::CONVERSION, |w| {
            if conv.cost != 0 {
                w.put(conversion::COST, &conv.cost.to_le_bytes())?;
            }
            w.flag(conversion::LOSSY, conv.lossy)
        })?;
    }
    for (tag, side, ports) in [
        (node::INPUT, "input", decl.inputs),
        (node::OUTPUT, "output", decl.outputs),
    ] {
        for one in ports {
            let what = format!("its {side} `{}`", one.name);
            w.nest(tag, |w| write_port(w, one, false, &what))?;
        }
    }
    for one in decl.fanin {
        w.nest(node::FANIN, |w| {
            w.text(fanin::PREFIX, one.prefix)?;
            if one.start != 0 {
                w.put(fanin::START, &one.start.to_le_bytes())?;
            }
            let what = format!("its fan-in `{}`", one.prefix);
            w.text(fanin::KEY, key_of(&one.ty, &what)?)
        })?;
    }
    for one in decl.metrics {
        w.nest(node::METRIC, |w| {
            w.text(metric::NAME, one.name)?;
            w.text(metric::UNIT, one.unit.word())
        })?;
    }
    for one in decl.config {
        w.nest(node::CONFIG, |w| {
            w.text(config::NAME, one.name)?;
            w.text(
                config::KEY,
                key_of(&one.ty, &format!("its config `{}`", one.name))?,
            )?;
            for field in one.fields {
                let what = format!("field `{}` of its config `{}`", field.name, one.name);
                w.nest(config::FIELD, |w| write_port(w, field, true, &what))?;
            }
            // The config's own check runs here, where its code is, and what it finds crosses.
            let mut found = Vec::new();
            (one.self_check)(&mut |field, what| found.push((field, what.to_string())));
            for (field, what) in found {
                w.nest(config::FAULT, |w| {
                    w.text(fault::FIELD, field)?;
                    w.text(fault::WHAT, &what)
                })?;
            }
            Ok(())
        })?;
    }
    write_foreign(&mut w, foreign)?;
    finish(w)
}

/// The declaration of a node that says nothing beyond its ports: the magic and format alone.
pub fn ports_only_decl() -> Vec<u8> {
    header().buf
}

/// As [`ports_only_decl`], plus foreign-handle type keys declared for this node.
pub fn ports_only_decl_with_foreign(foreign: &[&str]) -> Result<Vec<u8>, String> {
    let mut w = header();
    write_foreign(&mut w, foreign)?;
    finish(w)
}

/// Writes the `DDCL` bytes for every node in `def` (`def.nodes` followed by `def.made`), attaching
/// each node's foreign-handle port keys and any plugin-level foreign keys not on a port to the
/// first node so the host always discovers the plugin's full foreign-type set.
pub(crate) fn write_decls(def: &crate::export::PluginDef) -> Result<Vec<Vec<u8>>, String> {
    let mut declared: Vec<&str> = Vec::new();
    for key in def.foreign_types {
        daedalus_types::TypeKey::shared(key)
            .map_err(|_| format!("foreign type key `{key}` is not a valid key"))?;
        if !declared.contains(key) {
            declared.push(key);
        }
    }
    let mut unattached: Vec<&str> = declared
        .iter()
        .copied()
        .filter(|key| {
            let on_plain = def.nodes.iter().any(|n| {
                n.inputs
                    .iter()
                    .chain(n.outputs)
                    .any(|port| port.key == *key)
            });
            let on_made = def.made.iter().any(|n| {
                n.inputs
                    .iter()
                    .chain(n.outputs)
                    .any(|port| port.key == *key)
            });
            !on_plain && !on_made
        })
        .collect();
    let mut decls = Vec::with_capacity(def.nodes.len() + def.made.len());
    let mut for_node = |inputs: &[crate::export::PortDef], outputs: &[crate::export::PortDef]| {
        let mut keys: Vec<&str> = Vec::new();
        for port in inputs.iter().chain(outputs) {
            if declared.contains(&port.key) && !keys.contains(&port.key) {
                keys.push(port.key);
            }
        }
        if !unattached.is_empty() {
            for key in unattached.drain(..) {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        keys
    };
    for node in def.nodes {
        let keys = for_node(node.inputs, node.outputs);
        let bytes = ports_only_decl_with_foreign(&keys)
            .map_err(|why| format!("node `{}` can't be exported: {why}", node.id))?;
        decls.push(bytes);
    }
    for made in def.made {
        let keys = for_node(made.inputs, made.outputs);
        let bytes = match made.decl {
            Some(decl) => write_decl_with_foreign(decl, &keys),
            None => ports_only_decl_with_foreign(&keys),
        }
        .map_err(|why| format!("node `{}` can't be exported: {why}", made.id))?;
        decls.push(bytes);
    }
    Ok(decls)
}

fn write_foreign(w: &mut Writer, foreign: &[&str]) -> Result<(), String> {
    let mut seen: Vec<&str> = Vec::new();
    for key in foreign {
        daedalus_types::TypeKey::shared(key)
            .map_err(|_| format!("foreign type key `{key}` is not a valid key"))?;
        if !seen.contains(key) {
            seen.push(key);
            w.text(node::FOREIGN, key)?;
        }
    }
    Ok(())
}

fn finish(w: Writer) -> Result<Vec<u8>, String> {
    if w.buf.len() > MAX_LEN {
        return Err(format!(
            "its declaration is {} bytes, more than the {MAX_LEN} a host reads",
            w.buf.len()
        ));
    }
    Ok(w.buf)
}

fn header() -> Writer {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&MAGIC);
    buf.extend_from_slice(&FORMAT.to_le_bytes());
    Writer { buf }
}
