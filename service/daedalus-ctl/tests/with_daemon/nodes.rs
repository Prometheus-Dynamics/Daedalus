//! `nodes`: the daemon's nodes with their ports, as text and as JSON, filtered by plugin and by
//! prefix. A module of `with_daemon`, for its daemon.

use super::*;

#[test]
fn nodes_lists_the_daemons_nodes_as_text_and_json() {
    let mut daemon = Daemon::start("nodes");
    let text = daemon.ok(&["nodes"]);
    assert!(text.starts_with("nodes:\n  - "), "{text}");
    assert!(text.contains("  - backends: fixture.cpu\n"), "{text}");
    assert!(text.contains("    id: fixture.pass\n"), "{text}");
    assert!(text.contains("    plugin: dylib-fixture\n"), "{text}");
    assert_eq!(daemon.ok(&["nodes", "--prefix", "zz."]), "nodes: []\n");
    let absent = daemon.run(&["nodes", "--plugin", "absent"]);
    assert_eq!(absent.status.code(), Some(1), "{absent:?}");
    assert!(
        stderr(&absent).contains("no plugin named absent; loaded: dylib-fixture"),
        "a plugin the daemon doesn't hold is refused by name: {absent:?}"
    );
    let usage = daemon.run(&["nodes", "extra"]);
    assert_eq!(usage.status.code(), Some(2), "{usage:?}");

    daemon.json = true;
    let listed = daemon.result(&["nodes", "--plugin", "dylib-fixture", "--prefix", "fixture."]);
    assert_eq!(keys(&listed), ["nodes"]);
    let nodes = listed["nodes"].as_array().expect("a list");
    assert!(!nodes.is_empty());
    let ids: Vec<&str> = nodes
        .iter()
        .map(|node| node["id"].as_str().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted, "sorted by id");
    assert!(ids.iter().all(|id| id.starts_with("fixture.")), "{ids:?}");
    let pass = nodes
        .iter()
        .find(|node| node["id"] == "fixture.pass")
        .expect("fixture.pass is listed");
    assert_eq!(
        keys(pass),
        [
            "backends",
            "config",
            "description",
            "id",
            "inputs",
            "label",
            "metrics",
            "outputs",
            "plugin",
            "ports_only",
            "provider",
            "summary",
            "version"
        ]
    );
    assert_eq!(pass["plugin"], "dylib-fixture");
    assert_eq!(pass["backends"], serde_json::json!(["fixture.cpu"]));
    assert_eq!(
        keys(&pass["inputs"][0]),
        [
            "default",
            "description",
            "label",
            "max",
            "min",
            "name",
            "odd",
            "optional",
            "options",
            "step",
            "type",
            "unit"
        ]
    );
    assert_eq!(pass["inputs"][0]["name"], "in");
    assert_eq!(pass["inputs"][0]["type"], "u32");
    assert_eq!(pass["outputs"][0]["name"], "out");
}
