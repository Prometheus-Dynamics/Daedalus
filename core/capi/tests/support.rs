//! Shared by the surface's tests: the plugin fixture, built once, and a graph over it.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// The fixture plugin, built by cargo into the test target directory. Its node
/// `fixture.pass` forwards a `u32`, and `fixture.boom` panics.
pub fn fixture_library() -> PathBuf {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT
        .get_or_init(|| {
            let source = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testing/fixtures/dylib/Cargo.toml");
            let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("dylib-fixture");
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
            let status = Command::new(cargo)
                .args(["build", "-q", "--manifest-path"])
                .arg(source)
                .arg("--target-dir")
                .arg(&target)
                .status()
                .expect("cargo runs");
            assert!(status.success(), "the dylib fixture builds");
            target.join("debug").join(format!(
                "{}daedalus_dylib_fixture{}",
                std::env::consts::DLL_PREFIX,
                std::env::consts::DLL_SUFFIX
            ))
        })
        .clone()
}

/// A host port `in` into `node`, and its output to the host port `out`, all `u32`.
pub fn graph_json(node: &str) -> String {
    format!(
        r#"{{
  "format": "daedalus.graph",
  "schema_version": 1,
  "graph": {{
    "nodes": [
      {{"id": "host", "kind": "host_bridge", "port_types": {{"in": "u32", "out": "u32"}}}},
      {{"id": "{node}"}}
    ],
    "edges": [
      {{"from": {{"node": 0, "port": "in"}}, "to": {{"node": 1, "port": "in"}}}},
      {{"from": {{"node": 1, "port": "out"}}, "to": {{"node": 0, "port": "out"}}}}
    ]
  }}
}}"#
    )
}

/// The surface as a shared library, which cargo builds with the tests.
pub fn surface_library() -> PathBuf {
    let exe = std::env::current_exe().expect("the test's own path");
    let name = format!(
        "{}daedalus_capi{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    );
    let direct = exe.parent().expect("the deps directory").join(&name);
    if direct.is_file() {
        return direct;
    }
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for dir in exe.ancestors() {
        if dir.file_name().and_then(|n| n.to_str()) == Some("build") {
            if let Ok(entries) = std::fs::read_dir(dir.join("daedalus-capi")) {
                for entry in entries.flatten() {
                    let candidate = entry.path().join("out").join(&name);
                    if candidate.is_file() {
                        let mtime = std::fs::metadata(&candidate)
                            .and_then(|m| m.modified())
                            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                        if best.as_ref().is_none_or(|(t, _)| mtime > *t) {
                            best = Some((mtime, candidate));
                        }
                    }
                }
            }
            if let Some((_, path)) = best {
                return path;
            }
            if let Some(profile) = dir.parent() {
                for candidate in [profile.join(&name), profile.join("deps").join(&name)] {
                    if candidate.is_file() {
                        return candidate;
                    }
                }
            }
            break;
        }
    }
    panic!(
        "{} isn't there: the crate builds as a cdylib",
        direct.display()
    );
}
