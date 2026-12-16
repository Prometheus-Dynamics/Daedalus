//! The copy rules a plugin's entry declares, as the loader reads them, and the outputs of its
//! nodes that refuse a copy, which a hand-over with the pool spent is refused for.

use std::collections::BTreeMap;
use std::path::Path;

use daedalus_registry::{OwnedDecl, TypeRef};

#[cfg(not(daedalus_abi_baseline))]
use crate::entry::knows_field;
#[cfg(not(daedalus_abi_baseline))]
use crate::export::PluginDef;
use crate::open::LoadError;

#[cfg(not(daedalus_abi_baseline))]
use daedalus_abi::{RULE_REFUSED, Text, TypeRuleC};

/// A plugin built before the rules declares none, so there is nothing to read.
///
/// # Safety
/// Nothing is read.
#[cfg(daedalus_abi_baseline)]
pub(crate) unsafe fn read_type_rules(
    _entry: &daedalus_abi::PluginEntry,
    _shapes: &[daedalus_abi::ShapeDesc],
    _path: &Path,
) -> Result<Vec<String>, LoadError> {
    Ok(Vec::new())
}

#[cfg(not(daedalus_abi_baseline))]
/// The type keys a plugin's entry declares refused, copied out. A rule the loader doesn't know
/// reads as refused, the stricter one. A plugin that declares none, one built before the rule
/// existed, reads as none.
///
/// # Safety
/// The entry's `type_rules`, when set, must be `type_rule_count` rules in a library that is still
/// loaded, and `shapes` the descriptors that plugin gave, which fit this host's.
pub(crate) unsafe fn read_type_rules(
    entry: &daedalus_abi::PluginEntry,
    shapes: &[daedalus_abi::ShapeDesc],
    path: &Path,
) -> Result<Vec<String>, LoadError> {
    if !knows_field(shapes, "PluginEntry", "type_rules")
        || entry.type_rules.is_null()
        || entry.type_rule_count == 0
    {
        return Ok(Vec::new());
    }
    // SAFETY: the entry declares `type_rule_count` rules at `type_rules`, valid while the library
    // is loaded, and the shape check made a rule the size of this host's.
    let rules = unsafe { std::slice::from_raw_parts(entry.type_rules, entry.type_rule_count) };
    let mut keys = Vec::new();
    for rule in rules {
        if !refuses(rule.rule) {
            continue;
        }
        // SAFETY: the key is the plugin's text, valid while its library is loaded.
        let key = unsafe { crate::records::copy_text(rule.key, path, "type rule key")? };
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    Ok(keys)
}

/// Whether a rule value refuses a copy. Only the allowing rule allows one: a value this build
/// doesn't know is refused, the stricter rule.
fn refuses(rule: u32) -> bool {
    rule != daedalus_abi::RULE_ALLOWED
}

/// The output ports of a plugin's nodes whose type refuses a copy, by node id: what a step of the
/// plugin hands over when its hand-over pool is spent is refused, named, rather than copied.
#[cfg_attr(daedalus_abi_baseline, allow(dead_code))]
pub(crate) struct RefusedOutputs {
    by_node: BTreeMap<String, Vec<Option<String>>>,
}

impl RefusedOutputs {
    pub(crate) fn new(nodes: &[OwnedDecl], refused: &[String]) -> RefusedOutputs {
        let mut by_node = BTreeMap::new();
        for node in nodes {
            let outputs: Vec<Option<String>> = node
                .outputs
                .iter()
                .map(|port| match &port.ty {
                    TypeRef::Key(key) if refused.iter().any(|one| one == key.as_str()) => {
                        Some(key.as_str().to_owned())
                    }
                    _ => None,
                })
                .collect();
            if outputs.iter().any(Option::is_some) {
                by_node.insert(node.id.clone(), outputs);
            }
        }
        RefusedOutputs { by_node }
    }

    /// The key of output `port` of node `node`, when its type refuses a copy.
    #[cfg_attr(daedalus_abi_baseline, allow(dead_code))]
    pub(crate) fn output(&self, node: &str, port: u16) -> Option<&str> {
        self.by_node.get(node)?.get(port as usize)?.as_deref()
    }
}

/// The copy rules of a plugin's ports: one refused key for each distinct type a port of the plugin
/// refuses a copy of, in the order the ports name them. Only refused keys are listed, since a key
/// the entry doesn't name is allowed. The keys are the plugin's own static text.
#[cfg(not(daedalus_abi_baseline))]
pub(crate) fn type_rules(def: &PluginDef) -> Vec<TypeRuleC> {
    let ports = def
        .nodes
        .iter()
        .flat_map(|node| node.inputs.iter().chain(node.outputs))
        .chain(
            def.made
                .iter()
                .flat_map(|node| node.inputs.iter().chain(node.outputs)),
        );
    let mut keys: Vec<&'static str> = Vec::new();
    for port in ports.filter(|port| port.copy_refused) {
        if !keys.contains(&port.key) {
            keys.push(port.key);
        }
    }
    keys.into_iter()
        .map(|key| TypeRuleC {
            key: Text::of(key),
            rule: RULE_REFUSED,
            reserved: 0,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_rule_value_is_read_as_refused() {
        assert!(!refuses(daedalus_abi::RULE_ALLOWED));
        assert!(refuses(daedalus_abi::RULE_REFUSED));
        assert!(
            refuses(2),
            "a rule this build doesn't know is the stricter one"
        );
        assert!(refuses(u32::MAX));
    }
}
