//! `inspect nodes`: the nodes the host can run, from its registry, one page at a time. A page is
//! built under the engine lock, so it is consistent on its own; the pages of one listing are
//! not a snapshot together, since paging goes on by id: see [`InspectTarget::Nodes`].
//!
//! [`InspectTarget::Nodes`]: daedalus_wire::service::InspectTarget::Nodes

use std::string::{String, ToString};
use std::vec::Vec;

use daedalus_registry::{Entry, PortDecl, TypeRef, TypeTable};
use daedalus_types::{Literal, TypeExpr};
use daedalus_wire::service::{
    ConfigInfo, ErrorCode, Lit, MetricInfo, NodeInfo, ServiceError, nodes, nodes_answer_len,
};

use super::{Engine, ServiceHost, lock};

/// Most bytes a page of nodes takes as a packet, unless the host is built with another bound. A
/// page is also kept under the packet cap of the client that asks.
pub const NODE_PAGE_BYTES: usize = 1024 * 1024;

/// What a page asks for: the target's fields.
pub(crate) struct NodeQuery<'a> {
    pub(crate) plugin: Option<&'a str>,
    pub(crate) prefix: Option<&'a str>,
    pub(crate) after: Option<&'a str>,
    pub(crate) limit: u32,
}

fn type_text(ty: &TypeRef) -> String {
    match ty {
        TypeRef::Key(key) => key.as_str().to_string(),
        TypeRef::Expr(expr) => crate::load::type_text(expr),
        TypeRef::Body => String::new(),
    }
}

fn lit(value: &Literal) -> Lit {
    match value {
        Literal::Unit => Lit::Unit,
        Literal::Bool(value) => Lit::Bool(*value),
        Literal::Int(value) => Lit::Int(*value),
        Literal::Float(value) => Lit::Float(*value),
        Literal::Str(text) => Lit::Str((*text).to_string()),
        Literal::Bytes(bytes) => Lit::Bytes(bytes.to_vec()),
        Literal::List(items) => Lit::List(items.iter().map(lit).collect()),
        Literal::Struct(fields) => Lit::Struct(
            fields
                .iter()
                .map(|(name, value)| ((*name).to_string(), lit(value)))
                .collect(),
        ),
        Literal::Enum(name, payload) => Lit::Enum(
            (*name).to_string(),
            payload.map(|payload| std::boxed::Box::new(lit(payload))),
        ),
    }
}

/// Variant names of a unit-variant enum type, in declared order. Empty for any other type or an
/// enum with payload-carrying variants.
fn enum_options(ty: &TypeRef, types: &TypeTable) -> Vec<String> {
    let expr = match ty {
        TypeRef::Expr(expr) => Some(expr),
        TypeRef::Key(key) => types.get(key).map(|record| &record.expr),
        TypeRef::Body => None,
    };
    let Some(expr) = expr else {
        return Vec::new();
    };
    let inner = match expr {
        TypeExpr::Optional(inner) => inner,
        other => other,
    };
    let TypeExpr::Enum(variants) = inner else {
        return Vec::new();
    };
    if variants.is_empty() || variants.iter().any(|variant| variant.payload.is_some()) {
        return Vec::new();
    }
    variants
        .iter()
        .map(|variant| variant.name.to_string())
        .collect()
}

fn port(decl: &PortDecl, ty: &TypeRef, types: &TypeTable) -> nodes::PortInfo {
    let mut info = nodes::PortInfo::new(decl.name, type_text(ty));
    info.optional = decl.optional || decl.conditional;
    info.label = decl.label.to_string();
    info.unit = decl.unit.to_string();
    info.description = decl.description.to_string();
    info.default = decl.default.as_ref().map(lit);
    info.min = decl.rule.min.as_ref().map(lit);
    info.max = decl.rule.max.as_ref().map(lit);
    info.step = decl.rule.step.as_ref().map(lit);
    info.odd = decl.rule.odd;
    info.options = if !decl.rule.options.is_empty() {
        decl.rule
            .options
            .iter()
            .map(|option| (*option).to_string())
            .collect()
    } else {
        enum_options(ty, types)
    };
    info
}

/// The node as a listing shows it. `plugin` is the loaded plugin whose backends run it.
pub(crate) fn node_info(entry: &Entry, plugin: Option<&str>, types: &TypeTable) -> NodeInfo {
    let decl = entry.decl;
    let mut info = NodeInfo::new(decl.id);
    info.label = decl.label.to_string();
    info.summary = decl.summary.to_string();
    info.description = decl.description.to_string();
    info.provider = decl.provider.name.to_string();
    info.version = decl.provider.version.to_string();
    info.plugin = plugin.map(str::to_string);
    info.backends = entry
        .bodies
        .iter()
        .map(|body| body.backend.to_string())
        .collect();
    info.inputs = decl
        .inputs
        .iter()
        .map(|decl| port(decl, &entry.port_type(decl), types))
        .collect();
    info.outputs = decl
        .outputs
        .iter()
        .map(|decl| port(decl, &entry.port_type(decl), types))
        .collect();
    info.config = decl
        .config
        .iter()
        .map(|config| {
            let fields = config
                .fields
                .iter()
                .map(|field| port(field, &field.ty, types))
                .collect();
            ConfigInfo::new(config.name, type_text(&config.ty), fields)
        })
        .collect();
    info.metrics = decl
        .metrics
        .iter()
        .map(|metric| MetricInfo::new(metric.name, metric.unit.word()))
        .collect();
    info.ports_only = entry.ports_only().is_some();
    info
}

impl Engine {
    /// Each loaded plugin the loader knows the backends of, in load order, with them.
    fn plugin_backends(&self) -> Vec<(String, Vec<String>)> {
        let Some(loader) = self.plugins.as_ref() else {
            return Vec::new();
        };
        self.loaded
            .iter()
            .filter_map(|name| Some((name.clone(), loader.plugin_backends(name)?)))
            .collect()
    }

    /// One page: the matching nodes after `query.after`, in id order, as many as `query.limit`
    /// allows and `budget` bytes hold as one answer. A page holds at least one node: one that
    /// alone is over the budget is refused, named, with its size, and never cut short.
    pub(crate) fn node_page(
        &self,
        query: &NodeQuery<'_>,
        budget: usize,
    ) -> Result<(Vec<NodeInfo>, Option<String>), ServiceError> {
        let owners = self.plugin_backends();
        let owner = |entry: &Entry| {
            owners
                .iter()
                .find(|(_, backends)| {
                    entry
                        .bodies
                        .iter()
                        .any(|body| backends.iter().any(|known| known == body.backend))
                })
                .map(|(name, _)| name.as_str())
        };
        // A plugin the host doesn't hold, named on the first page, is a bad argument: refused, with
        // what is loaded. A later page is not: the plugin may have been taken out between pages,
        // so that page is empty, with no next page.
        let unknown = query.plugin.filter(|name| {
            query.after.is_none() && !self.loaded.iter().any(|loaded| loaded == name)
        });
        if let Some(name) = unknown {
            let loaded = match self.loaded.is_empty() {
                true => "none".to_owned(),
                false => self.loaded.join(", "),
            };
            return Err(ServiceError::new(
                ErrorCode::InvalidRequest,
                std::format!("no plugin named {name}; loaded: {loaded}"),
            ));
        }
        let wanted = query.plugin.map(|name| {
            owners
                .iter()
                .find(|(owner, _)| owner == name)
                .map(|(_, backends)| backends.as_slice())
        });
        let entries: std::boxed::Box<dyn Iterator<Item = &Entry>> = match query.after {
            Some(after) => std::boxed::Box::new(self.registry.entries_after(after)),
            None => std::boxed::Box::new(self.registry.entries()),
        };
        let matching = entries.filter(|entry| {
            let prefixed = query
                .prefix
                .is_none_or(|prefix| entry.decl.id.starts_with(prefix));
            let owned = match wanted {
                None => true,
                // A plugin the host doesn't hold has no nodes.
                Some(None) => false,
                Some(Some(backends)) => entry
                    .bodies
                    .iter()
                    .any(|body| backends.iter().any(|known| known == body.backend)),
            };
            prefixed && owned
        });
        let limit = match query.limit {
            0 => usize::MAX,
            limit => limit as usize,
        };
        let (mut page, mut bytes, mut more) = (Vec::new(), 0usize, false);
        for entry in matching {
            if page.len() == limit {
                more = true;
                break;
            }
            let info = node_info(entry, owner(entry), self.registry.types());
            let len = info
                .wire_len()
                .map_err(|error| ServiceError::from_wire(&error))?;
            let whole = nodes_answer_len(bytes.saturating_add(len), Some(&info.id));
            if whole > budget {
                if page.is_empty() {
                    return Err(ServiceError::new(
                        ErrorCode::FrameTooLarge,
                        std::format!(
                            "node `{}` takes {whole} bytes as an answer of its own, over the \
                             {budget} a page of nodes may take",
                            info.id
                        ),
                    ));
                }
                more = true;
                break;
            }
            bytes += len;
            page.push(info);
        }
        let next = match more {
            true => page.last().map(|last: &NodeInfo| last.id.clone()),
            false => None,
        };
        Ok((page, next))
    }
}

impl ServiceHost {
    /// One page of the nodes this host can run, as `inspect nodes` answers it, without a
    /// connection: the nodes after `after` in id order, of the plugin `plugin` and with ids that
    /// start with `prefix` when those are given, at most `limit` of them (zero is as many as fit)
    /// and at most the host's page size in bytes. The second value is the last id on the page
    /// when more follow, to pass as the next page's `after`.
    pub fn node_page(
        &self,
        plugin: Option<&str>,
        prefix: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<NodeInfo>, Option<String>), ServiceError> {
        let query = NodeQuery {
            plugin,
            prefix,
            after,
            limit,
        };
        lock(&self.engine).node_page(&query, self.node_page_bytes)
    }
}
