//! Named types. One key has one structure.

#![cfg(feature = "std")]

use std::collections::BTreeMap;

use daedalus_types::{TypeExpr, TypeKey};

use crate::{HeldForm, RegError, SourceAt};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeRecord {
    pub key: TypeKey,
    pub expr: TypeExpr,
    pub at: SourceAt,
    /// How a linked node's value of the type and its wire form turn into each other, when a
    /// linked `#[node]` port of the type said so. A plugin's declaration says none.
    pub held: Option<HeldForm>,
}

#[derive(Clone, Debug, Default)]
pub struct TypeTable {
    types: BTreeMap<TypeKey, TypeRecord>,
}

impl TypeTable {
    pub fn new() -> TypeTable {
        TypeTable::default()
    }

    pub fn register(&mut self, record: TypeRecord) -> Result<(), RegError> {
        if let Some(known) = self.types.get_mut(&record.key) {
            if known.expr == record.expr {
                // The first linked type to say how its values are held says it for the key.
                known.held = known.held.or(record.held);
                return Ok(());
            }
            return Err(RegError::TypeConflict {
                key: record.key,
                first: known.at,
                second: record.at,
            });
        }
        self.types.insert(record.key.clone(), record);
        Ok(())
    }

    pub fn get(&self, key: &TypeKey) -> Option<&TypeRecord> {
        self.types.get(key)
    }

    /// Sorted by key.
    pub fn records(&self) -> impl Iterator<Item = &TypeRecord> {
        self.types.values()
    }
}
