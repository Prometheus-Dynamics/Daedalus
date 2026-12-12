//! What a failure looks like from the host: the step's nodes, the one at fault when known, and a
//! fixed ring of the most recent reports. A report is plain data, so recording one never allocates.

#![cfg(feature = "std")]

use std::vec::Vec;

use daedalus_abi::REASON_CAPACITY;
use daedalus_runner::StepFault;

use crate::load::LoadedHost;

/// Where a failed step is: what it covers, the node it named, and the transfer it makes.
#[derive(Clone, Copy)]
pub(crate) struct Site {
    pub(crate) covers: &'static [&'static str],
    pub(crate) at: Option<&'static str>,
    pub(crate) transfer: Option<&'static str>,
}

/// One failure of one step. A merged region is reported as a whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultReport {
    pub step: u32,
    /// Every node the step runs, from the plan.
    pub covers: &'static [&'static str],
    /// The transfer the step makes, when it is a move. A move runs no node, so `covers` is empty.
    pub transfer: Option<&'static str>,
    /// The node the body said failed, if it said and it is one the step runs.
    pub at: Option<&'static str>,
    /// Failures in a row.
    pub consecutive: u32,
    /// When the backoff ends. Zero when none is running.
    pub until_ns: u64,
    pub tick: u32,
    reason_len: u32,
    reason: [u8; REASON_CAPACITY],
    /// The reason the body gave was longer than 120 bytes, and [`FaultReport::reason`] is only
    /// its start.
    pub reason_cut: bool,
    /// The code of the failure, for a caller that acts on which failure it was without reading
    /// the words. It is the node's own, as it returned it in `Fault { code, .. }`, unless
    /// `own_code` says otherwise: the node owns its numbers, and Daedalus passes them through
    /// untouched. Read it with [`FaultReport::node`], so two plugins that use the same number
    /// are told apart. Zero is a node that gave none.
    pub code: u32,
    /// The code is one of Daedalus's own, from `daedalus_abi::own`: the body panicked, a move
    /// between memory spaces failed, a worker went or was stopped.
    pub own_code: bool,
    /// The step gave more than a reason: [`LoadedHost::fault_detail`] has it, until the step
    /// fails again.
    pub detail: bool,
}

impl FaultReport {
    fn new(step: u32, site: Site, fault: &StepFault) -> FaultReport {
        let text = fault.reason().as_bytes();
        let mut reason = [0; REASON_CAPACITY];
        reason[..text.len()].copy_from_slice(text);
        FaultReport {
            step,
            covers: site.covers,
            transfer: site.transfer,
            at: site.at,
            consecutive: fault.consecutive,
            until_ns: fault.until_ns,
            tick: fault.tick,
            reason_len: text.len() as u32,
            reason,
            reason_cut: fault.reason_cut,
            // A move runs no node, so a failure of one that gave no code is Daedalus's own.
            code: match (site.transfer, fault.code) {
                (Some(_), 0) => daedalus_abi::own::TRANSFER,
                (_, code) => code,
            },
            own_code: fault.own_code || (site.transfer.is_some() && fault.code == 0),
            detail: false,
        }
    }

    /// The reason the body gave, cut to 120 bytes. [`FaultReport::reason_cut`] says when it was.
    pub fn reason(&self) -> &str {
        core::str::from_utf8(&self.reason[..self.reason_len as usize]).unwrap_or("")
    }

    /// The node at fault: the one the body named, or the only one the step runs.
    pub fn node(&self) -> Option<&'static str> {
        match (self.at, self.covers) {
            (Some(node), _) => Some(node),
            (None, [only]) => Some(only),
            _ => None,
        }
    }
}

/// The last `capacity` reports, oldest first.
#[derive(Debug)]
pub(crate) struct FaultRing {
    items: Vec<FaultReport>,
    capacity: usize,
    next: usize,
}

impl FaultRing {
    pub(crate) fn new(capacity: usize) -> FaultRing {
        FaultRing {
            items: Vec::with_capacity(capacity),
            capacity,
            next: 0,
        }
    }

    fn push(&mut self, report: FaultReport) {
        if self.capacity == 0 {
            return;
        }
        if self.items.len() < self.capacity {
            self.items.push(report);
        } else {
            self.items[self.next] = report;
            self.next = (self.next + 1) % self.capacity;
        }
    }

    fn iter(&self) -> impl Iterator<Item = &FaultReport> {
        let (newer, older) = self.items.split_at(self.next);
        older.iter().chain(newer)
    }
}

impl LoadedHost {
    /// Moves new failures from the runner's table into the ring. Runs after every tick.
    pub(crate) fn collect_faults(&mut self) {
        let written = self.details_written();
        for step in 0..self.fault_seen.len() {
            let Some(fault) = self.host.runner.step_fault(step as u32) else {
                continue;
            };
            if fault.seq == self.fault_seen[step] {
                continue;
            }
            self.fault_seen[step] = fault.seq;
            // A body names a node of its own step. One that names another, by a number of its
            // own, names none: the report falls back to the step's only node.
            let at = fault
                .at()
                .and_then(|node| self.node_names.get(node as usize).copied())
                .filter(|name| self.covers[step].contains(name));
            let site = Site {
                covers: self.covers[step],
                at,
                transfer: self.moves[step],
            };
            let mut report = FaultReport::new(step as u32, site, &fault);
            report.detail = self.keep_detail(step, fault.tick, written);
            self.faults.push(report);
        }
        if written {
            self.drop_details();
        }
    }

    /// The most recent failures, oldest first. The ring holds [`LoadOptions::fault_reports`].
    ///
    /// [`LoadOptions::fault_reports`]: crate::LoadOptions::fault_reports
    pub fn fault_reports(&mut self) -> impl Iterator<Item = &FaultReport> {
        self.collect_faults();
        self.faults.iter()
    }
}
