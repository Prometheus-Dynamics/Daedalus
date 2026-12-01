//! The metric trace: what each tick added to each metric a node's body reported, in a bounded
//! ring. It is host side only, and it is off until a host turns it on.

#[cfg(feature = "std")]
use std::{collections::VecDeque, vec::Vec};

/// What one tick added to one metric: the sum and the count of the values the body reported in
/// that tick. The maximum is not here: a cell's maximum is cumulative, and cannot be split into
/// ticks. [`LoadedHost::metric_rows`](crate::LoadedHost::metric_rows) has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricEvent {
    /// The tick, counted from the plan's load: the first tick is 1. A `u64`, so it does not wrap.
    pub tick: u64,
    /// The index of the metric in [`LoadedHost::metrics`](crate::LoadedHost::metrics).
    pub metric: u32,
    /// The values added in this tick. Saturates at `u64::MAX` and never wraps.
    pub sum_added: u64,
    /// The values reported in this tick.
    pub count_added: u64,
}

/// The ring of recent records, with the last reading of each metric to take deltas from.
#[cfg(feature = "std")]
#[derive(Debug, Default)]
pub(crate) struct MetricLog {
    on: bool,
    limit: usize,
    records: VecDeque<MetricEvent>,
    /// For each metric, the sum and the count at the last reading.
    seen: Vec<(u64, u64)>,
    dropped: u64,
}

#[cfg(feature = "std")]
impl MetricLog {
    /// An off log that keeps at most `limit` records once it is on.
    pub(crate) fn new(limit: usize) -> MetricLog {
        MetricLog {
            limit,
            ..MetricLog::default()
        }
    }

    /// Turns the log on. `readings` is each metric's sum and count now, which the first record
    /// is a delta from. The ring is reserved once, here, and kept after it is turned off.
    pub(crate) fn start(&mut self, readings: impl Iterator<Item = (u64, u64)>) {
        self.seen.clear();
        self.seen.extend(readings);
        self.records.clear();
        if self.records.capacity() < self.limit {
            self.records.reserve_exact(self.limit);
        }
        self.dropped = 0;
        self.on = true;
    }

    /// Turns the log off and clears the ring. Its memory is kept.
    pub(crate) fn stop(&mut self) {
        self.on = false;
        self.records.clear();
    }

    /// Takes one metric's reading after a tick. When its count moved, the change since the last
    /// reading is one record. The oldest record goes first when the ring is full.
    pub(crate) fn observe(&mut self, tick: u64, metric: usize, sum: u64, count: u64) {
        if self.limit == 0 {
            return;
        }
        let Some(seen) = self.seen.get_mut(metric) else {
            return;
        };
        if count == seen.1 {
            return;
        }
        let record = MetricEvent {
            tick,
            metric: metric as u32,
            sum_added: sum.saturating_sub(seen.0),
            count_added: count.saturating_sub(seen.1),
        };
        *seen = (sum, count);
        if self.records.len() == self.limit {
            self.records.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        self.records.push_back(record);
    }

    pub(crate) fn is_on(&self) -> bool {
        self.on
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = &MetricEvent> + '_ {
        self.records.iter()
    }
}
