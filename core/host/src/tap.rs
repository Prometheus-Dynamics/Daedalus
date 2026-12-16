//! Stage tap metadata and attach/detach operations on [`LoadedHost`].

#![cfg(feature = "std")]

use std::collections::BTreeMap;
use std::string::String;
use std::sync::Arc;

use daedalus_runner::TapTable;
use daedalus_types::TypeExpr;

use crate::load::LoadedHost;

/// Metadata for one tappable `(node, port)` output on a loaded run.
#[derive(Clone, Debug)]
pub struct TapPortMeta {
    /// Flat output index inside [`TapTable`].
    pub tap_index: usize,
    /// Declared output port ordinal on `node`.
    pub port_index: u16,
    /// Underlying slot number (`NO_SLOT` when the output is unwired).
    pub slot: u32,
    /// True when this output currently travels as a plugin-internal edge in `plugin.host`.
    pub plugin_inner: bool,
    /// Readable type key of this output port.
    pub type_key: String,
    /// Resolved type expression of this output port.
    pub type_expr: TypeExpr,
}

impl LoadedHost {
    /// All tappable `(node_index, port_name)` outputs of this loaded graph.
    pub fn tap_ports(&self) -> &BTreeMap<(u32, String), TapPortMeta> {
        &self.tap_ports
    }

    /// Looks up tap metadata for `(node, port)`.
    pub fn tap_port_meta(&self, node: u32, port: &str) -> Option<&TapPortMeta> {
        self.tap_ports.get(&(node, String::from(port)))
    }

    /// Attaches a stage tap to `(node, port)`, lazily creating and attaching the runner's
    /// [`TapTable`] on the first tap so untapped runs incur zero overhead.
    pub fn tap(&mut self, node: u32, port: &str) -> Option<(TapPortMeta, Arc<TapTable>)> {
        let meta = self.tap_ports.get(&(node, String::from(port)))?.clone();
        let table = self
            .tap_table
            .get_or_insert_with(|| {
                let created = TapTable::new(&self.step_out_counts);
                self.host.runner.set_taps(Some(Arc::clone(&created)));
                created
            })
            .clone();
        if self.host.runner.taps().is_none() {
            self.host.runner.set_taps(Some(Arc::clone(&table)));
        }
        table.enable(meta.tap_index);
        Some((meta, table))
    }

    /// Detaches a stage tap from `(node, port)`. When the last tap on the run is removed, detaches
    /// the runner's tap table to restore zero-overhead execution.
    pub fn untap(&mut self, node: u32, port: &str) -> bool {
        let Some(meta) = self.tap_ports.get(&(node, String::from(port))) else {
            return false;
        };
        if let Some(table) = &self.tap_table {
            table.disable(meta.tap_index);
            if table.active_count() == 0 {
                self.host.runner.set_taps(None);
                self.tap_table = None;
            }
        }
        true
    }
}
