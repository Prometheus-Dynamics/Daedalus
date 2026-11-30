use daedalus_macros::node;
use daedalus_registry::NodeRecord;

#[node(id = "t.listed", inputs(items), outputs(count))]
fn listed(items: &Vec<u32>) -> u32 {
    items.len() as u32
}

const NODES: [&NodeRecord; 1] = [&LISTED_NODE];

daedalus_cpu_plugin::export_nodes!("keyless", NODES);

fn main() {}
