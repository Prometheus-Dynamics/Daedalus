//! Joining records by id.

#![cfg(feature = "std")]

use std::collections::{BTreeMap, BTreeSet};

use daedalus_types::{CopyRule, TypeExpr, TypeKey, Typed};

use crate::types::{TypeRecord, TypeTable};
use crate::{
    BodyRecord, KeyMismatch, NodeDecl, NodeRecord, PortDecl, RegError, SourceAt, TransferRecord,
    TypeRef, TypedRule,
};

/// One node: its declaration and every body registered for it.
#[derive(Clone, Debug)]
pub struct Entry {
    pub decl: &'static NodeDecl,
    /// Sorted by backend name.
    pub bodies: Vec<&'static BodyRecord>,
    /// Input and output port types, once known. A `TypeRef::Body` port fills in on first join.
    resolved: BTreeMap<&'static str, TypeRef>,
    /// Why the declaration is its ports alone, for one that arrived so.
    ports_only: Option<String>,
    /// What a config's own check found where the declaration was made, for one that arrived at
    /// run time: the config, the field and what is wrong.
    config_faults: Vec<(String, String, String)>,
}

impl Entry {
    /// The port's type, which is `TypeRef::Body` only if no body has supplied it yet.
    pub fn port_type(&self, port: &PortDecl) -> TypeRef {
        self.resolved
            .get(port.name)
            .cloned()
            .unwrap_or_else(|| port.ty.clone())
    }

    /// For a declaration that arrived as its ports alone, the words a graph that gives it anything
    /// else is refused with. Set for a node whose plugin sent no declaration bytes: a plugin built
    /// before declarations crossed.
    pub fn ports_only(&self) -> Option<&str> {
        self.ports_only.as_deref()
    }

    pub fn body(&self, backend: &str) -> Option<&'static BodyRecord> {
        self.bodies
            .iter()
            .copied()
            .find(|body| body.backend == backend)
    }
}

/// A conversion, read from a one-in, one-out node marked as one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversionEntry {
    pub id: &'static str,
    pub from: TypeKey,
    pub to: TypeKey,
    pub cost: u32,
    pub lossy: bool,
}

/// What [`Registry::take_out`] took: each body on the backends named, and each node that was left
/// with no body and so left the registry. Built only by the registry; read by its fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TakenOut {
    /// The nodes gone from the registry, conversions among them, sorted by id.
    pub nodes: Vec<&'static str>,
    /// Each body taken, as its node's id and its backend, sorted by id and then backend.
    pub bodies: Vec<(&'static str, &'static str)>,
}

#[derive(Clone, Debug, Default)]
pub struct Registry {
    entries: BTreeMap<&'static str, Entry>,
    transfers: BTreeMap<(TypeKey, &'static str, &'static str), &'static TransferRecord>,
    /// Keys whose values refuse a copy. Refusal is a union: one declaration anywhere refuses the
    /// key for the whole registry, and nothing ever un-refuses it.
    refused: BTreeSet<TypeKey>,
    /// The named types registered by [`Registry::register_type`].
    types: TypeTable,
}

/// Every key a type names, for a port of it to refuse: the key itself, or each named type a
/// structural type is made of.
fn keys_of(ty: &TypeRef, out: &mut Vec<TypeKey>) {
    match ty {
        TypeRef::Key(key) => out.push(key.clone()),
        TypeRef::Expr(expr) => opaque_keys(expr, out),
        TypeRef::Body => {}
    }
}

fn opaque_keys(expr: &TypeExpr, out: &mut Vec<TypeKey>) {
    match expr {
        TypeExpr::Scalar(_) => {}
        TypeExpr::Opaque(key) => out.push(key.clone()),
        TypeExpr::Optional(inner) | TypeExpr::List(inner) => opaque_keys(inner, out),
        TypeExpr::Map(key, value) => {
            opaque_keys(key, out);
            opaque_keys(value, out);
        }
        TypeExpr::Tuple(items) => items.iter().for_each(|item| opaque_keys(item, out)),
        TypeExpr::Struct(fields) => fields.iter().for_each(|field| opaque_keys(&field.ty, out)),
        TypeExpr::Enum(variants) => variants
            .iter()
            .filter_map(|variant| variant.payload.as_ref())
            .for_each(|payload| opaque_keys(payload, out)),
    }
}

/// The key a conversion moves a value of, from its input type to its output type, when both are
/// the same named type. `updates` holds the port types a record resolves.
fn self_conversion(
    decl: &NodeDecl,
    port_type: impl Fn(&PortDecl) -> Option<TypeRef>,
) -> Option<TypeKey> {
    decl.conversion.as_ref()?;
    let ([input], [output]) = (decl.inputs, decl.outputs) else {
        return None;
    };
    match (port_type(input)?, port_type(output)?) {
        (TypeRef::Key(from), TypeRef::Key(to)) if from == to => Some(from),
        _ => None,
    }
}

/// Compares what every body shares, everything but the source location. Port types are compared separately, because a port's type
/// can arrive from a body.
fn first_difference(a: &NodeDecl, b: &NodeDecl) -> Option<Option<&'static str>> {
    fn ports(a: &[PortDecl], b: &[PortDecl]) -> Option<Option<&'static str>> {
        for (x, y) in a.iter().zip(b) {
            let same = x.name == y.name
                && x.access == y.access
                && x.optional == y.optional
                && x.conditional == y.conditional
                && x.default == y.default
                && x.label == y.label
                && x.unit == y.unit
                && x.group == y.group
                && x.advanced == y.advanced
                && x.description == y.description
                && x.source == y.source;
            if !same {
                return Some(Some(x.name));
            }
        }
        match a.len().cmp(&b.len()) {
            std::cmp::Ordering::Equal => None,
            std::cmp::Ordering::Greater => Some(Some(a[b.len()].name)),
            std::cmp::Ordering::Less => Some(Some(b[a.len()].name)),
        }
    }
    fn configs(a: &[crate::ConfigDecl], b: &[crate::ConfigDecl]) -> Option<Option<&'static str>> {
        if a.len() != b.len() {
            return Some(None);
        }
        for (x, y) in a.iter().zip(b) {
            if x.name != y.name || x.ty != y.ty {
                return Some(None);
            }
            if let Some(diff) = ports(x.fields, y.fields) {
                return Some(diff);
            }
        }
        None
    }
    ports(a.inputs, b.inputs)
        .or_else(|| ports(a.outputs, b.outputs))
        .or_else(|| configs(a.config, b.config))
        .or_else(|| (a.fanin != b.fanin).then_some(None))
        .or_else(|| (a.fire != b.fire || a.reusable != b.reusable).then_some(None))
        .or_else(|| (a.shareable != b.shareable || a.conversion != b.conversion).then_some(None))
        .or_else(|| {
            (a.summary != b.summary || a.description != b.description || a.group != b.group)
                .then_some(None)
        })
}

/// Reads each port's Rust type's rule: the keys whose copies the ports refuse go to `refusals`. A
/// port named by its attribute with another key than its Rust type's is refused: the graph would
/// say the body reads a type it doesn't. A port with no key of its own is not checked.
fn typed_rules(decl: &NodeDecl, refusals: &mut Vec<TypeKey>) -> Result<(), RegError> {
    let ports = decl
        .inputs
        .iter()
        .chain(decl.outputs)
        .map(|port| (port.name, &port.ty, port.typed_rule()))
        .chain(
            decl.fanin
                .iter()
                .map(|fan| (fan.prefix, &fan.ty, fan.typed_rule())),
        );
    for (name, ty, rule) in ports {
        let Some((typed, copy)) = rule else { continue };
        if let TypeRef::Key(named) = ty
            && *named != typed
        {
            return Err(RegError::PortKeyMismatch(Box::new(KeyMismatch::new(
                decl.id.to_string(),
                name.to_string(),
                named.clone(),
                typed,
                decl.at,
            ))));
        }
        if copy == CopyRule::Refused {
            refusals.push(typed);
        }
    }
    Ok(())
}

/// A type a declaration names: its key, its structure, and its held form when it has one.
pub(crate) type Typing = (TypeKey, TypeExpr, Option<crate::HeldForm>);

/// The keyed types a declaration's Rust types say the structure of: its ports', fan-ins' and
/// config fields'.
fn typed_exprs(decl: &NodeDecl) -> Vec<Typing> {
    let fields = decl.config.iter().flat_map(|config| config.fields);
    let ports = decl.inputs.iter().chain(decl.outputs).chain(fields);
    ports
        .filter_map(|port| port.typed.and_then(TypedRule::typing))
        .chain(
            decl.fanin
                .iter()
                .filter_map(|fan| fan.typed.and_then(TypedRule::typing)),
        )
        .collect()
}

fn effective(port: &PortDecl, body: &BodyRecord) -> Option<TypeRef> {
    match &port.ty {
        TypeRef::Body => body
            .ports
            .iter()
            .find(|(name, _)| *name == port.name)
            .map(|(_, ty)| ty.clone()),
        known => Some(known.clone()),
    }
}

fn valid_id(id: &str) -> bool {
    TypeKey::shared(id).is_ok()
}

impl Registry {
    pub fn new() -> Registry {
        Registry::default()
    }

    /// Joins one record. A rejected record changes nothing.
    pub fn register(&mut self, record: &'static NodeRecord) -> Result<(), RegError> {
        let (decl, body) = (record.decl, &record.body);
        let mut refusals = Vec::new();
        let conflict = |first: SourceAt, port| RegError::DeclConflict {
            id: decl.id.to_string(),
            first,
            second: decl.at,
            port,
        };
        if !valid_id(decl.id) {
            return Err(RegError::InvalidId {
                id: decl.id.to_string(),
                at: decl.at,
            });
        }
        if body.backend.is_empty() {
            return Err(RegError::UnknownBackend {
                id: decl.id.to_string(),
                at: body.at,
            });
        }
        typed_rules(decl, &mut refusals)?;
        let types = typed_exprs(decl);
        self.check_types(&types, decl.at)?;
        let mut updates = Vec::new();
        for port in decl.inputs.iter().chain(decl.outputs) {
            if let Some(ty) = effective(port, body) {
                if port.copy == CopyRule::Refused {
                    keys_of(&ty, &mut refusals);
                }
                updates.push((port.name, ty));
            }
        }
        let refuses = |key: &TypeKey| self.refused.contains(key) || refusals.contains(key);
        let conversion = self_conversion(decl, |port| {
            updates
                .iter()
                .find(|(name, _)| *name == port.name)
                .map(|(_, ty)| ty.clone())
        });
        if let Some(key) = conversion.filter(refuses) {
            return Err(RegError::CopyOfRefused { key, at: decl.at });
        }
        let Some(entry) = self.entries.get_mut(decl.id) else {
            self.entries.insert(
                decl.id,
                Entry {
                    decl,
                    bodies: vec![body],
                    resolved: updates.into_iter().collect(),
                    ports_only: None,
                    config_faults: Vec::new(),
                },
            );
            self.refused.extend(refusals);
            self.record_types(types, decl.at);
            return Ok(());
        };
        if let Some(port) = first_difference(entry.decl, decl) {
            return Err(conflict(entry.decl.at, port));
        }
        if let Some(known) = entry.body(body.backend) {
            return Err(RegError::DuplicateBody {
                id: decl.id.to_string(),
                backend: body.backend,
                first: known.at,
                second: body.at,
            });
        }
        for (name, ty) in &updates {
            if entry.resolved.get(name).is_some_and(|known| known != ty) {
                return Err(conflict(entry.decl.at, Some(name)));
            }
        }
        entry.resolved.extend(updates);
        let at = entry
            .bodies
            .partition_point(|known| known.backend < body.backend);
        entry.bodies.insert(at, body);
        self.refused.extend(refusals);
        self.record_types(types, decl.at);
        Ok(())
    }

    /// Whether the planner refuses every copy of values of `key`.
    pub fn copy_rule(&self, key: &TypeKey) -> CopyRule {
        if self.refused.contains(key) {
            CopyRule::Refused
        } else {
            CopyRule::Allowed
        }
    }

    /// Refuses every copy of values of `key`: what a host does for a type it names by key alone,
    /// with no `Typed` to read the rule from. A conversion from the type to itself is registered
    /// already, or is later, is [`RegError::CopyOfRefused`]: a copy both declared and refused.
    pub fn refuse_copy(&mut self, key: TypeKey) -> Result<(), RegError> {
        if let Some(at) = self.self_conversion_at(&key) {
            return Err(RegError::CopyOfRefused { key, at });
        }
        self.refused.insert(key);
        Ok(())
    }

    /// Registers the named type `T`, and its copy rule. A type that refuses a copy is refused
    /// for the whole registry, as [`Registry::refuse_copy`] does.
    pub fn register_type<T: Typed>(&mut self, at: SourceAt) -> Result<(), RegError> {
        let key = T::KEY;
        if T::COPY == CopyRule::Refused
            && let Some(at) = self.self_conversion_at(&key)
        {
            return Err(RegError::CopyOfRefused { key, at });
        }
        self.types.register(TypeRecord {
            key: key.clone(),
            expr: T::EXPR,
            at,
            held: None,
        })?;
        if T::COPY == CopyRule::Refused {
            self.refused.insert(key);
        }
        Ok(())
    }

    /// The named types the registry knows the structure of: those [`Registry::register_type`]
    /// registered, and each keyed type a joined declaration's ports said the structure of.
    pub fn types(&self) -> &TypeTable {
        &self.types
    }

    /// Refuses structures `found` that differ from the one the registry knows for the same key,
    /// or from each other.
    pub(crate) fn check_types(&self, found: &[Typing], at: SourceAt) -> Result<(), RegError> {
        for (index, (key, expr, _)) in found.iter().enumerate() {
            let known = self.types.get(key).map(|known| (&known.expr, known.at));
            let earlier = found[..index]
                .iter()
                .find(|(other, _, _)| other == key)
                .map(|(_, other, _)| (other, at));
            if let Some((first, first_at)) = known.or(earlier)
                && first != expr
            {
                return Err(RegError::TypeConflict {
                    key: key.clone(),
                    first: first_at,
                    second: at,
                });
            }
        }
        Ok(())
    }

    /// Records structures [`Registry::check_types`] passed.
    pub(crate) fn record_types(&mut self, found: Vec<Typing>, at: SourceAt) {
        for (key, expr, held) in found {
            // Checked already: a key known before has this same structure, so this adds or keeps.
            let _ = self.types.register(TypeRecord {
                key,
                expr,
                at,
                held,
            });
        }
    }

    /// Where a conversion from `key` to itself is registered, if one is.
    fn self_conversion_at(&self, key: &TypeKey) -> Option<SourceAt> {
        self.entries().find_map(|entry| {
            let found = self_conversion(entry.decl, |port| Some(entry.port_type(port)))?;
            (found == *key).then_some(entry.decl.at)
        })
    }

    /// Joins every record, and reports every error rather than the first.
    pub fn register_all(&mut self, records: &[&'static NodeRecord]) -> Result<(), Vec<RegError>> {
        let errors: Vec<RegError> = records
            .iter()
            .filter_map(|record| self.register(record).err())
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Marks the entry of `record`, when its declaration is that record's, as one that arrived
    /// as its ports alone, with the words a graph that gives it more is refused with.
    pub(crate) fn mark_ports_only(&mut self, record: &'static NodeRecord, words: String) {
        if let Some(entry) = self.entries.get_mut(record.decl.id)
            && core::ptr::eq(entry.decl, record.decl)
        {
            entry.ports_only = Some(words);
        }
    }

    /// Keeps on the entry of `record`, when its declaration is that record's, the faults its
    /// configs' own checks found where it was declared.
    pub(crate) fn mark_config_faults(
        &mut self,
        record: &'static NodeRecord,
        faults: Vec<(String, String, String)>,
    ) {
        if let Some(entry) = self.entries.get_mut(record.decl.id)
            && core::ptr::eq(entry.decl, record.decl)
        {
            entry.config_faults = faults;
        }
    }

    /// Takes out every body on one of `backends`, and every node that leaves with no body:
    /// what a plugin that is taken out brought. A node that keeps a body of another backend stays,
    /// with the port types its other bodies give. Nothing else changes: a declaration that
    /// arrived at run time stays promoted for the life of the process (see
    /// [`promoted_declarations`](crate::promoted_declarations)), keyed by its content, so the same
    /// plugin loaded again reuses it and the promoted set does not grow.
    pub fn take_out(&mut self, backends: &[&str]) -> TakenOut {
        let mut taken = TakenOut::default();
        self.entries.retain(|id, entry| {
            let before = entry.bodies.len();
            entry.bodies.retain(|body| {
                let out = backends.contains(&body.backend);
                if out {
                    taken.bodies.push((id, body.backend));
                }
                !out
            });
            if entry.bodies.is_empty() {
                taken.nodes.push(id);
                return false;
            }
            if entry.bodies.len() != before {
                // A port type a taken body gave is known now only if a body left gives it.
                let decl = entry.decl;
                entry.resolved = decl
                    .inputs
                    .iter()
                    .chain(decl.outputs)
                    .filter_map(|port| {
                        let ty = entry.bodies.iter().find_map(|body| effective(port, body))?;
                        Some((port.name, ty))
                    })
                    .collect();
            }
            true
        });
        taken
    }

    pub fn entry(&self, id: &str) -> Option<&Entry> {
        self.entries.get(id)
    }

    /// Checks every config of every node here against itself: that the value its Rust `Default`
    /// makes is inside each field's limits and passes the config's own checks, and that a field's
    /// declared default is the value `Default` gives it. Returns one line for each fault, naming
    /// the node, the config and the field. Empty when every config is consistent: a consumer
    /// asserts that in one test.
    ///
    /// A declaration that arrived at run time, from a plugin, has no check here to run: the
    /// faults its maker's check found where it was built arrived with it, and are reported in
    /// the same words. A maker built before those crossed sent none, so its configs read as
    /// having none: no check ran, which is not that one passed.
    pub fn config_faults(&self) -> Vec<String> {
        let mut faults = Vec::new();
        for entry in self.entries() {
            let mut fault = |config: &str, field: &str, what: &dyn core::fmt::Display| {
                let place = match field {
                    "" => String::new(),
                    field => format!(" field `{field}`"),
                };
                faults.push(format!(
                    "node `{}` config `{config}`{place}: {what}",
                    entry.decl.id
                ));
            };
            for config in entry.decl.config {
                (config.self_check)(&mut |field, what| fault(config.name, field, &what));
            }
            for (config, field, what) in &entry.config_faults {
                fault(config, field, what);
            }
        }
        faults
    }

    /// Sorted by id.
    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values()
    }

    /// The entries whose id sorts after `after`, sorted by id: where a listing in pages goes on.
    pub fn entries_after(&self, after: &str) -> impl Iterator<Item = &Entry> {
        use core::ops::Bound;
        self.entries
            .range::<str, _>((Bound::Excluded(after), Bound::Unbounded))
            .map(|(_, entry)| entry)
    }

    /// Adds a memory handler. One type has one handler between a pair of spaces.
    pub fn register_transfer(&mut self, record: &'static TransferRecord) -> Result<(), RegError> {
        let slot = (record.key.clone(), record.from, record.to);
        if let Some(known) = self.transfers.get(&slot) {
            return Err(RegError::DuplicateTransfer {
                key: record.key.clone(),
                from: record.from,
                to: record.to,
                first: known.at,
                second: record.at,
            });
        }
        self.transfers.insert(slot, record);
        Ok(())
    }

    /// The handler for a type between two spaces.
    pub fn transfer(
        &self,
        key: &TypeKey,
        from: &'static str,
        to: &'static str,
    ) -> Option<&'static TransferRecord> {
        self.transfers.get(&(key.clone(), from, to)).copied()
    }

    /// Sorted by type, then source, then destination.
    pub fn transfers(&self) -> impl Iterator<Item = &'static TransferRecord> + '_ {
        self.transfers.values().copied()
    }

    /// Every node marked as a conversion whose two types are known.
    pub fn conversions(&self) -> Vec<ConversionEntry> {
        let key = |entry: &Entry, port: &PortDecl| match entry.port_type(port) {
            TypeRef::Key(key) => Some(key),
            _ => None,
        };
        self.entries()
            .filter_map(|entry| {
                let meta = entry.decl.conversion?;
                let ([input], [output]) = (entry.decl.inputs, entry.decl.outputs) else {
                    return None;
                };
                Some(ConversionEntry {
                    id: entry.decl.id,
                    from: key(entry, input)?,
                    to: key(entry, output)?,
                    cost: meta.cost,
                    lossy: meta.lossy,
                })
            })
            .collect()
    }
}
