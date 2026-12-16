//! The registry, as a planning run sees it: lookups and nothing else.

use daedalus_registry::{ConversionEntry, Entry, NodeDecl, Registry, TypeRef};
use daedalus_types::TypeKey;

#[derive(Clone, Copy)]
pub struct Catalog<'a> {
    registry: &'a Registry,
}

impl<'a> Catalog<'a> {
    pub fn new(registry: &'a Registry) -> Catalog<'a> {
        Catalog { registry }
    }

    pub fn entry(&self, id: &str) -> Option<&'a Entry> {
        self.registry.entry(id)
    }

    pub fn decl(&self, id: &str) -> Option<&'static NodeDecl> {
        self.entry(id).map(|entry| entry.decl)
    }

    pub fn conversions(&self) -> Vec<ConversionEntry> {
        self.registry.conversions()
    }

    /// The first key of `ty` whose values refuse a copy, if any.
    pub fn refused_key(&self, ty: &TypeRef) -> Option<TypeKey> {
        crate::copy::refused_key(self.registry, ty)
    }

    /// Sorted.
    pub fn ids(&self) -> impl Iterator<Item = &'static str> + 'a {
        self.registry.entries().map(|entry| entry.decl.id)
    }
}
