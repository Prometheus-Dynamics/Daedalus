//! Who is watching what. An event goes into the queue of each watch it matches and never waits:
//! a queue that is full drops its oldest event and counts it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::vec::Vec;

use daedalus_wire::service::{
    EndReason, EventBody, EventKinds, OutputEvent, RunId, SubId, WatchTarget,
};

use super::session::Session;

struct Watcher {
    session: Weak<Session>,
    session_id: u64,
    target: WatchTarget,
    kinds: EventKinds,
}

/// Every watch on a host.
#[derive(Default)]
pub(crate) struct Watchers {
    next: SubId,
    subs: BTreeMap<SubId, Watcher>,
    /// Mirror of `subs.len()` for a lock-free fast path when no client is watching.
    total_count: Arc<AtomicUsize>,
    /// Mirror of how many entries ask for `EventKinds::OUTPUT`, for a lock-free fast path in the
    /// auto-step driver.
    output_count: Arc<AtomicUsize>,
    /// Scratch list of matching output watchers reused across ticks (always empty between calls).
    targets: Vec<(SubId, Arc<Session>)>,
}

impl Watchers {
    pub(crate) fn with_counters(
        total_count: Arc<AtomicUsize>,
        output_count: Arc<AtomicUsize>,
    ) -> Watchers {
        Watchers {
            next: 0,
            subs: BTreeMap::new(),
            total_count,
            output_count,
            targets: Vec::new(),
        }
    }

    fn sync_counts(&self) {
        self.total_count.store(self.subs.len(), Ordering::Release);
        let outputs = self
            .subs
            .values()
            .filter(|w| w.kinds.has(EventKinds::OUTPUT))
            .count();
        self.output_count.store(outputs, Ordering::Release);
    }

    /// Subscribes `session`. Its queue exists before this returns, so no event is lost between
    /// the answer and the first event.
    pub(crate) fn add(
        &mut self,
        session: &Arc<Session>,
        target: WatchTarget,
        kinds: EventKinds,
    ) -> SubId {
        self.next += 1;
        let sub = self.next;
        session.add_watch(sub);
        self.subs.insert(
            sub,
            Watcher {
                session: Arc::downgrade(session),
                session_id: session.id,
                target,
                kinds,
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

    /// Whether any watch on `run` asked for `kind`: a run reads what only a watch would get
    /// once someone asks for it.
    pub(crate) fn wants(&self, run: RunId, kind: EventKinds) -> bool {
        self.subs.values().any(|watcher| {
            let follows = match watcher.target {
                WatchTarget::All => true,
                WatchTarget::Run(target) => target == run,
            };
            follows && watcher.kinds.has(kind)
        })
    }

    /// Queues `body` for every watch on `run` that asked for `kind`.
    pub(crate) fn emit(&mut self, run: RunId, kind: EventKinds, body: &EventBody) {
        let before = self.subs.len();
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
                    session.push_event(*sub, body.clone());
                    true
                }
                None => false,
            }
        });
        if self.subs.len() != before {
            self.sync_counts();
        }
    }

    /// Queues a tick's output events for every watch on `run` that asked for `EventKinds::OUTPUT`.
    /// Moves the events into the last (or sole) matching watcher without cloning, and pushes each
    /// watcher's batch under one lock and one wakeup.
    pub(crate) fn emit_outputs(&mut self, run: RunId, outputs: &mut Vec<OutputEvent>) {
        if outputs.is_empty() {
            return;
        }
        let before = self.subs.len();
        self.targets.clear();
        let targets = &mut self.targets;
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
        let mut remaining = self.targets.len();
        if remaining == 0 {
            outputs.clear();
            return;
        }
        for (sub, session) in self.targets.drain(..) {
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
