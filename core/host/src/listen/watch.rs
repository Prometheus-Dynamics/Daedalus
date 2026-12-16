//! Who is watching what. An event goes into the queue of each watch it matches and never waits:
//! a queue that is full drops its oldest event and counts it.

use core::mem::DropGuard;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::vec::Vec;

use daedalus_wire::service::{
    EndReason, EventBody, EventKinds, OutputEvent, RunId, SubId, WatchTarget,
};

use super::session::Session;

type CounterGuard = DropGuard<Arc<AtomicUsize>, fn(Arc<AtomicUsize>)>;

fn decrement_counter(counter: Arc<AtomicUsize>) {
    counter.fetch_sub(1, Ordering::Release);
}

struct Watcher {
    session: Weak<Session>,
    session_id: u64,
    target: WatchTarget,
    kinds: EventKinds,
    /// Decrements a per-run output watcher counter automatically whenever this watcher is removed.
    _run_output_guard: Option<CounterGuard>,
}

/// Every watch on a host.
#[derive(Default)]
pub(crate) struct Watchers {
    next: SubId,
    subs: BTreeMap<SubId, Watcher>,
    /// Mirror of `subs.len()` for a lock-free fast path when no client is watching.
    total_count: Arc<AtomicUsize>,
    /// Mirror of how many `WatchTarget::All` entries ask for `EventKinds::OUTPUT`, for a
    /// lock-free per-run fast path in auto-step drivers.
    all_output_count: Arc<AtomicUsize>,
}

impl Watchers {
    pub(crate) fn with_counters(
        total_count: Arc<AtomicUsize>,
        all_output_count: Arc<AtomicUsize>,
    ) -> Watchers {
        Watchers {
            next: 0,
            subs: BTreeMap::new(),
            total_count,
            all_output_count,
        }
    }

    fn sync_counts(&self) {
        self.total_count.store(self.subs.len(), Ordering::Release);
        let all_outputs = self
            .subs
            .values()
            .filter(|w| matches!(w.target, WatchTarget::All) && w.kinds.has(EventKinds::OUTPUT))
            .count();
        self.all_output_count.store(all_outputs, Ordering::Release);
    }

    /// Subscribes `session`. Its queue exists before this returns, so no event is lost between
    /// the answer and the first event.
    pub(crate) fn add(
        &mut self,
        session: &Arc<Session>,
        target: WatchTarget,
        kinds: EventKinds,
        run_output_counter: Option<Arc<AtomicUsize>>,
    ) -> SubId {
        self.next += 1;
        let sub = self.next;
        session.add_watch(sub);
        let run_output_guard = if kinds.has(EventKinds::OUTPUT) {
            run_output_counter.map(|counter| {
                counter.fetch_add(1, Ordering::Release);
                DropGuard::new(counter, decrement_counter as fn(Arc<AtomicUsize>))
            })
        } else {
            None
        };
        self.subs.insert(
            sub,
            Watcher {
                session: Arc::downgrade(session),
                session_id: session.id,
                target,
                kinds,
                _run_output_guard: run_output_guard,
            },
        );
        self.sync_counts();
        sub
    }

    /// Ends one watch of `session`, by request. False when the session has no such watch.
    pub(crate) fn remove(&mut self, session: &Session, sub: SubId) -> bool {
        match self.subs.get(&sub) {
            Some(watcher) if watcher.session_id == session.id => {}
            _ => return false,
        }
        self.subs.remove(&sub);
        self.sync_counts();
        let reason = EndReason::Unwatched;
        session.end_watch(sub, EventBody::Ended { run: 0, reason });
        true
    }

    /// Forgets the watches of a session that is gone.
    pub(crate) fn drop_session(&mut self, session_id: u64) {
        let before = self.subs.len();
        self.subs
            .retain(|_, watcher| watcher.session_id != session_id);
        if self.subs.len() != before {
            self.sync_counts();
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.subs.len()
    }

    /// Collects every live watcher on `run` that asked for `kind` into `targets`, pruning dead
    /// sessions so callers can release the global `Watchers` lock before pushing into individual
    /// session queues.
    pub(crate) fn collect_targets(
        &mut self,
        run: RunId,
        kind: EventKinds,
        targets: &mut Vec<(SubId, Arc<Session>)>,
    ) {
        let before = self.subs.len();
        targets.clear();
        self.subs.retain(|sub, watcher| {
            let follows = match watcher.target {
                WatchTarget::All => true,
                WatchTarget::Run(target) => target == run,
            };
            if !follows || !watcher.kinds.has(kind) {
                return true;
            }
            match watcher.session.upgrade() {
                Some(session) => {
                    targets.push((*sub, session));
                    true
                }
                None => false,
            }
        });
        if self.subs.len() != before {
            self.sync_counts();
        }
    }

    /// Pushes one `body` into `targets` outside the `Watchers` lock, moving into the final target
    /// without cloning.
    pub(crate) fn dispatch_one(targets: &mut Vec<(SubId, Arc<Session>)>, body: EventBody) {
        let mut remaining = targets.len();
        if remaining == 0 {
            return;
        }
        let mut owned = Some(body);
        for (sub, session) in targets.drain(..) {
            remaining -= 1;
            if remaining == 0 {
                if let Some(b) = owned.take() {
                    session.push_event(sub, b);
                }
            } else if let Some(b) = owned.as_ref() {
                session.push_event(sub, b.clone());
            }
        }
    }

    /// Queues `body` for every watch on `run` that asked for `kind`.
    pub(crate) fn emit(&mut self, run: RunId, kind: EventKinds, body: &EventBody) {
        let mut targets = Vec::new();
        self.collect_targets(run, kind, &mut targets);
        Self::dispatch_one(&mut targets, body.clone());
    }

    /// Collects every live watcher on `run` that asked for `EventKinds::OUTPUT` into `targets`,
    /// pruning dead sessions so callers can release the global `Watchers` lock before pushing into
    /// individual session queues.
    pub(crate) fn collect_output_targets(
        &mut self,
        run: RunId,
        targets: &mut Vec<(SubId, Arc<Session>)>,
    ) {
        let before = self.subs.len();
        targets.clear();
        self.subs.retain(|sub, watcher| {
            let follows = match watcher.target {
                WatchTarget::All => true,
                WatchTarget::Run(target) => target == run,
            };
            if !follows || !watcher.kinds.has(EventKinds::OUTPUT) {
                return true;
            }
            match watcher.session.upgrade() {
                Some(session) => {
                    targets.push((*sub, session));
                    true
                }
                None => false,
            }
        });
        if self.subs.len() != before {
            self.sync_counts();
        }
    }

    /// Pushes a tick's output events into the collected watcher targets outside the `Watchers`
    /// lock, moving the events into the last (or sole) watcher without cloning.
    pub(crate) fn dispatch_outputs(
        targets: &mut Vec<(SubId, Arc<Session>)>,
        outputs: &mut Vec<OutputEvent>,
    ) {
        let mut remaining = targets.len();
        if remaining == 0 {
            outputs.clear();
            return;
        }
        for (sub, session) in targets.drain(..) {
            remaining -= 1;
            if remaining == 0 {
                session.push_events(sub, outputs.drain(..).map(EventBody::Output));
            } else {
                session.push_events(sub, outputs.iter().cloned().map(EventBody::Output));
            }
        }
    }

    /// Tells every watch on `run` that it ended. A watch on that one run is over.
    pub(crate) fn end_run(&mut self, run: RunId, reason: EndReason) {
        let before = self.subs.len();
        let body = EventBody::Ended { run, reason };
        self.subs.retain(|sub, watcher| {
            let Some(session) = watcher.session.upgrade() else {
                return false;
            };
            match watcher.target {
                WatchTarget::All => {
                    session.push_event(*sub, body.clone());
                    true
                }
                WatchTarget::Run(target) if target == run => {
                    session.end_watch(*sub, body.clone());
                    false
                }
                WatchTarget::Run(_) => true,
            }
        });
        if self.subs.len() != before {
            self.sync_counts();
        }
    }

    /// Ends every watch: the host is shutting down.
    pub(crate) fn end_all(&mut self, reason: EndReason) {
        for (sub, watcher) in std::mem::take(&mut self.subs) {
            if let Some(session) = watcher.session.upgrade() {
                session.end_watch(sub, EventBody::Ended { run: 0, reason });
            }
        }
        self.sync_counts();
    }
}
