//! The key a host knows a node by: in a patch, a reload, a report. The planner names a constant
//! in a refusal by the same key, so both go through [`NodeKeys`] and cannot count differently.

use std::collections::BTreeMap;
use std::string::{String, ToString};

/// Gives each node of a plan its key, in the plan's node order: its label, or else its id with
/// a count of the unlabelled nodes before it that share the id (`id#0`, `id#1`, ...). A labelled
/// node does not advance the count.
#[derive(Debug, Default)]
pub struct NodeKeys {
    seen: BTreeMap<String, u32>,
}

impl NodeKeys {
    /// Keys from the plan's first node.
    pub fn new() -> NodeKeys {
        NodeKeys::default()
    }

    /// The key of the next node in plan order.
    pub fn next(&mut self, label: Option<&str>, id: &str) -> String {
        if let Some(label) = label {
            return label.to_string();
        }
        let count = self.seen.entry(id.to_string()).or_insert(0);
        let key = std::format!("{id}#{count}");
        *count += 1;
        key
    }
}

#[cfg(test)]
mod tests {
    use super::NodeKeys;

    #[test]
    fn unlabelled_nodes_count_per_id_and_labels_do_not_count() {
        let mut keys = NodeKeys::new();
        let got: std::vec::Vec<_> = [
            (None, "a"),
            (Some("named"), "a"),
            (None, "b"),
            (None, "a"),
            (None, "b"),
        ]
        .into_iter()
        .map(|(label, id)| keys.next(label, id))
        .collect();
        assert_eq!(got, ["a#0", "named", "b#0", "a#1", "b#1"]);
    }
}
