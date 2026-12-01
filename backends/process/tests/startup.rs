//! A worker's hello is waited for on the worker: until it comes, or until the worker exits, with
//! a backstop far past a cold start. A tight wall-clock window failed slow starts (an
//! interpreter's, cold, beside others starting) though nothing was wrong.

use std::time::{Duration, Instant};

use daedalus_backend_process::{ProcessBackend, WorkerSpec};
use daedalus_worker_conformance::runner::registry;

use crate::support::worker_binary;

/// The worker, started through a shell that waits `before` first.
fn late(before: &str) -> WorkerSpec {
    let mut spec = WorkerSpec::new("/bin/sh");
    spec.args = vec![
        "-c".into(),
        format!("sleep {before}; exec \"$0\""),
        worker_binary().display().to_string(),
    ];
    spec
}

#[test]
fn a_worker_whose_hello_comes_late_still_starts() {
    // Six seconds: past the five-second window the hello once had.
    let mut backend = ProcessBackend::new();
    backend
        .add_worker(late("6"), &registry())
        .expect("a slow start is not a failed one");
    assert!(backend.worker_pid("fixture.scalar_add").is_some());
}

#[test]
fn a_worker_that_exits_before_its_hello_is_reported_when_it_exits() {
    let mut spec = WorkerSpec::new("/bin/sh");
    spec.args = vec!["-c".into(), "exit 3".into()];
    let started = Instant::now();
    let refused = ProcessBackend::new()
        .add_worker(spec, &registry())
        .expect_err("a program that exits is no worker");
    // Not after the backstop: the wait ends with the process.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}: {refused}",
        started.elapsed()
    );
    assert!(
        refused.to_string().contains("closed before its hello"),
        "{refused}"
    );
}
