//! Ships a crate of `#[node]` functions as a plugin. The crate keeps its nodes as they are, is
//! built as a `cdylib`, and adds one line:
//!
//! ```ignore
//! daedalus_cpu_plugin::export_nodes!("acme-nodes", NODES);
//! ```
//!
//! `NODES` is the array of node records the crate registers when it is linked into a host
//! (`[&NodeRecord; N]`), a `const`: every port's type must have a key of its own, which the
//! build checks. A list, an option, a tuple or a map has none, so it is a build error on a port
//! of an exported node. The plugin carries the CPU backend with it, as its own backend under the
//! plugin's name, and builds each node's step itself: nothing about the compiler that built the
//! host has to match, only the shapes every plugin is checked for.
//!
//! What a node of such a plugin reads and writes is its type's crossing form, on every port: a
//! number or other plain data of 16 bytes or less in place, bytes by handle, anything else as
//! its wire form (`#[derive(WireForm)]`). A node with a port of a type that has none cannot be
//! built into a step, and the graph that uses it is refused.

#![forbid(unsafe_code)]

use std::any::Any;

use daedalus_abi::Step;
use daedalus_loader::export::{Ask, MadeNode, PluginDef, PortDef};
use daedalus_registry::__private::CopyRule;
use daedalus_registry::{KeyMismatch, NodeRecord, PortDecl, RegError, SourceAt, TypeRef};

#[doc(hidden)]
pub use daedalus_loader as __loader;

/// Keeps a value for the life of the process: a plugin's definition is made once.
fn kept<T>(value: T) -> &'static T {
    Box::leak(Box::new(value))
}

/// Keeps a refusal's words for the life of the process, which the host reads after the call.
#[doc(hidden)]
pub fn kept_words(words: String) -> &'static str {
    kept(words).as_str()
}

/// A port as a plugin's entry says it: its name, its type's key, and whether it may stay unwired.
/// A port whose type has no key of its own can't be named in an entry, and is refused in words.
fn port(node: &str, side: &str, decl: &PortDecl, at: SourceAt) -> Result<PortDef, String> {
    let TypeRef::Key(key) = &decl.ty else {
        return Err(format!(
            "node `{node}` can't be exported: its {side} `{}` has a type with no key of its own, \
             and a plugin's entry names a port's type by its key; give the port a keyed type",
            decl.name
        ));
    };
    // The key the port's Rust type is `Typed` under must be the key the attribute names: the same
    // check the host makes when it registers the node.
    let typed = decl.typed_rule();
    if let Some((typed_key, _)) = &typed
        && typed_key != key
    {
        return Err(RegError::PortKeyMismatch(Box::new(KeyMismatch::new(
            node.to_string(),
            decl.name.to_string(),
            key.clone(),
            typed_key.clone(),
            at,
        )))
        .to_string());
    }
    let refused = |rule: CopyRule| rule == CopyRule::Refused;
    Ok(PortDef {
        name: decl.name,
        key: kept(key.as_str().to_owned()),
        optional: decl.optional,
        copy_refused: refused(decl.copy) || typed.is_some_and(|(_, rule)| refused(rule)),
    })
}

fn ports(
    node: &str,
    side: &str,
    decls: &[PortDecl],
    at: SourceAt,
) -> Result<&'static [PortDef], String> {
    let ports = decls
        .iter()
        .map(|decl| port(node, side, decl, at))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(kept(ports).as_slice())
}

/// Whether every port of every record, every field of its config and its fan-in, has a type
/// with a key of its own, which an entry can name. [`export_nodes!`] checks it as the plugin builds, so a node an entry can't declare is a
/// build error, not a plugin a host refuses.
pub const fn every_port_keyed(records: &[&NodeRecord]) -> bool {
    let mut at = 0;
    while at < records.len() {
        let decl = records[at].decl;
        if !keyed(decl.inputs) || !keyed(decl.outputs) {
            return false;
        }
        let mut config = 0;
        while config < decl.config.len() {
            if !matches!(decl.config[config].ty, TypeRef::Key(_))
                || !keyed(decl.config[config].fields)
            {
                return false;
            }
            config += 1;
        }
        let mut fanin = 0;
        while fanin < decl.fanin.len() {
            if !matches!(decl.fanin[fanin].ty, TypeRef::Key(_)) {
                return false;
            }
            fanin += 1;
        }
        at += 1;
    }
    true
}

const fn keyed(ports: &[PortDecl]) -> bool {
    let mut at = 0;
    while at < ports.len() {
        if !matches!(ports[at].ty, TypeRef::Key(_)) {
            return false;
        }
        at += 1;
    }
    true
}

/// Builds the step of the node record `data` is, for its place in a region and the constants
/// the graph gives it.
fn make(data: &'static (dyn Any + Send + Sync), ask: &Ask<'_>) -> Result<Step, String> {
    let record = data
        .downcast_ref::<&'static NodeRecord>()
        .ok_or("this node is not a node record")?;
    let mut consts = Vec::with_capacity(ask.consts.len());
    for (port, bytes) in ask.consts {
        let value = daedalus_made::lit_from_bytes(bytes).map_err(|error| {
            format!(
                "the constant for port `{port}` of {} can't be read: {error}",
                record.decl.id
            )
        })?;
        consts.push((*port, value));
    }
    let place = daedalus_cpu::plugin::Place {
        consts: &consts,
        inner_inputs: ask.inner_inputs,
        inner_outputs: ask.inner_outputs,
    };
    let readers = daedalus_cpu::steps::live::Readers::default();
    let (step, decodes) =
        daedalus_cpu::plugin::boundary_step(record, ask.position, &place, &readers)?;
    for decode in decodes {
        ask.decodes(decode.input.port.0, &decode.ty, &decode.reason);
    }
    // The step reads its constants and config as a linked one does, so a host's patch reaches it.
    if let Some(patch) = readers.into_patch() {
        ask.patch(patch);
    }
    Ok(step)
}

/// What a plugin named `name` declares for `records`: one backend, named as the plugin is, and
/// each record as a node whose step the plugin builds. Refused in words when a node has a port
/// whose type an entry cannot name.
pub fn definition(
    name: &'static str,
    records: &'static [&'static NodeRecord],
) -> Result<&'static PluginDef, String> {
    let mut made = Vec::with_capacity(records.len());
    let mut foreign_types: Vec<&'static str> = Vec::new();
    for record in records {
        // The entry writes each declaration as the host asks for it; one that can't be written
        // is refused here, in words, before the plugin is ever described.
        daedalus_loader::decl::write_decl(record.decl)
            .map_err(|why| format!("node `{}` can't be exported: {why}", record.decl.id))?;
        for key in daedalus_cpu::plugin::foreign_keys(record) {
            if !foreign_types.iter().any(|seen| *seen == key.as_str()) {
                foreign_types.push(kept(key.as_str().to_owned()).as_str());
            }
        }
        made.push(MadeNode {
            id: record.decl.id,
            source: name,
            backend: name,
            inputs: ports(record.decl.id, "input", record.decl.inputs, record.decl.at)?,
            outputs: ports(
                record.decl.id,
                "output",
                record.decl.outputs,
                record.decl.at,
            )?,
            make,
            data: kept(*record),
            decl: Some(record.decl),
        });
    }
    let backends: &'static [&'static str] = kept([name]);
    Ok(kept(PluginDef {
        name,
        backends,
        nodes: &[],
        made: kept(made).as_slice(),
        codecs: &[],
        produce: None,
        foreign_types: kept(foreign_types).as_slice(),
    }))
}

/// Declares this crate a plugin named `$name` that carries the `#[node]` records `$nodes`.
#[macro_export]
macro_rules! export_nodes {
    ($name:expr, $nodes:expr) => {
        struct __DaedalusNodes;

        const _: () = ::core::assert!(
            $crate::every_port_keyed(&$nodes),
            "a node given to export_nodes! has a port whose type has no key of its own (a list, \
             an option, a tuple or a map, or a type its body supplies), which a plugin's entry \
             can't name: give the port a keyed type. To see which node and port, call \
             daedalus_cpu_plugin::definition with the same records: its error names them"
        );

        impl $crate::__loader::export::PluginSpec for __DaedalusNodes {
            fn def() -> ::core::result::Result<
                &'static $crate::__loader::export::PluginDef,
                &'static str,
            > {
                static DEF: ::std::sync::OnceLock<
                    ::core::result::Result<&'static $crate::__loader::export::PluginDef, &'static str>,
                > = ::std::sync::OnceLock::new();
                *DEF.get_or_init(|| $crate::definition($name, &$nodes).map_err($crate::kept_words))
            }
        }

        $crate::__loader::export_plugin_spec!(__DaedalusNodes);
    };
}
