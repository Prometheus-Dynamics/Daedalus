//! The time limit on a draining stop. A tick can block for as long as a node's body does: a source
//! waiting on a peer that went away never returns by itself. Past the limit the run is cancelled,
//! as an immediate stop does, so the tick ends at its next step boundary and a body that checks
//! for a cancel ends sooner.

use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::lock;
use super::runs::RunEntry;

#[derive(Default)]
struct Shared {
    /// Set by [`Limit::disarm`]: the drain ended in time.
    done: Mutex<bool>,
    wake: Condvar,
}

/// A thread that cancels one run when the limit runs out, unless the drain is over first.
pub(crate) struct Limit {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<bool>>,
}

impl Limit {
    /// Starts the clock. A host that can start no thread drains with no time limit, as before.
    pub(crate) fn arm(entry: &Arc<RunEntry>, limit: Duration) -> Limit {
        let shared = Arc::new(Shared::default());
        let watch = Arc::clone(&shared);
        let run = Arc::clone(entry);
        let name = std::format!("daedalus-drain-{}", entry.id);
        let thread = std::thread::Builder::new()
            .name(name)
            .spawn(move || {
                let deadline = Instant::now() + limit;
                let mut done = lock(&watch.done);
                loop {
                    if *done {
                        return false;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    done = watch
                        .wake
                        .wait_timeout(done, deadline - now)
                        .unwrap_or_else(|poison| poison.into_inner())
                        .0;
                }
                drop(done);
                run.cancel();
                true
            })
            .ok();
        Limit { shared, thread }
    }

    /// Ends the clock. True when the limit ran out and the run was cancelled.
    pub(crate) fn disarm(mut self) -> bool {
        *lock(&self.shared.done) = true;
        self.shared.wake.notify_one();
        self.thread
            .take()
            .is_some_and(|thread| thread.join().unwrap_or(false))
    }
}

impl RunEntry {
    /// Whether a drain has finished what was waiting: no input holds a value that is work, no
    /// step is woken by a value, and none is held on a fence. A step that runs every tick, as a
    /// source does, leaves nothing waiting. An input with values still queued has its readers
    /// woken for the next tick.
    pub(crate) fn drained(&self) -> bool {
        let mut run = self.lock_run();
        let host = run.host.host();
        !host.wake_queued_inputs() && host.is_settled()
    }
}
