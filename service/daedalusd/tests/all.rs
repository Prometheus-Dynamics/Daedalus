//! This crate's integration tests that need no process of their own, as one test binary:
//! one link instead of one per file. A file that needs a process to itself is a
//! `[[test]]` of its own in Cargo.toml, with the reason beside it. A new file goes in one
//! or the other; the boundary check refuses a test file in neither.

#[path = "daemon.rs"]
mod daemon;
#[cfg(unix)]
#[path = "made.rs"]
mod made;
#[cfg(all(unix, feature = "planner"))]
#[path = "orion_bus.rs"]
mod orion_bus;
#[cfg(all(unix, feature = "planner"))]
#[path = "two_plugins.rs"]
mod two_plugins;
#[path = "workers.rs"]
mod workers;
