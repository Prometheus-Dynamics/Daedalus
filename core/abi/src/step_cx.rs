//! What a running step can see and report, with no allocation anywhere.

use core::ffi::c_void;

use crate::Word;

/// `at` when the failing node isn't known.
pub const NO_NODE: u32 = u32::MAX;
/// Longest fault reason, in bytes.
pub const REASON_CAPACITY: usize = 120;
/// In [`StepCx::flags`]: the body should reset its own state before running.
pub const RESTART: u32 = 1;
/// In [`StepCx::flags`], set by a step that faults: the reason it gave didn't fit, and was cut.
pub const REASON_CUT: u32 = 2;
/// In [`StepCx::flags`], set with a fault's code: the code is one of Daedalus's own, from
/// [`own`], and not the node's.
pub const OWN_CODE: u32 = 4;
/// In [`StepCx::flags`]: a later value for one of the body's constants is waiting for it, to be
/// taken before it runs. A body that takes none ignores it.
pub const CONSTS_MOVED: u32 = 8;

/// The codes of the faults Daedalus raises itself. A fault's code is otherwise the node's: the
/// node that failed owns its numbers, they mean what its author says, and Daedalus passes them
/// through untouched, all 32 bits. So that the two can't be confused, a code from here comes
/// with [`OWN_CODE`] set, and a node's never does. A code is read with the node's id, so two
/// plugins that use the same number are still told apart.
pub mod own {
    /// The body panicked. The reason is what the panic said.
    pub const PANIC: u32 = 1;
    /// A move between two memory spaces failed: an import was refused, a copy didn't fit.
    pub const TRANSFER: u32 = 2;
    /// The worker exited, hung up or sent something unreadable, a mismatched hello included.
    pub const WORKER_GONE: u32 = 3;
    /// The host stopped the worker: its run passed its deadline, or didn't answer a cancel.
    pub const WORKER_STOPPED: u32 = 4;
    /// The worker wasn't asked: it is down and backing off, or the run's inputs didn't fit.
    pub const WORKER_NOT_RUN: u32 = 5;
    /// The run was cancelled.
    pub const CANCELLED: u32 = 6;
}

/// A step's `(done, total)` pair, in cells the host sized when it loaded the graph.
#[repr(C)]
pub struct Progress {
    pub done: Word,
    pub total: Word,
}

impl Progress {
    pub const fn new() -> Progress {
        Progress {
            done: Word::new(0),
            total: Word::new(0),
        }
    }
}

impl Default for Progress {
    fn default() -> Self {
        Progress::new()
    }
}

/// A body's error: a code and a short reason, with nothing formatted or allocated.
pub trait FixedError {
    fn code(&self) -> u32;
    fn reason(&self) -> &str;
}

impl FixedError for &'static str {
    fn code(&self) -> u32 {
        1
    }

    fn reason(&self) -> &str {
        self
    }
}

/// The plain [`FixedError`]: a code and a fixed message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fault {
    pub code: u32,
    pub reason: &'static str,
}

impl FixedError for Fault {
    fn code(&self) -> u32 {
        self.code
    }

    fn reason(&self) -> &str {
        self.reason
    }
}

impl core::fmt::Display for Fault {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{} ({})", self.reason, self.code)
    }
}

/// Where a step's longer account of a failure goes: the host's, when it set one. A fault's
/// reason is a headline in a fixed place. What doesn't fit there is written here, in as many
/// pieces as the step likes, and the host keeps it with the step's fault.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DetailSink {
    pub context: *mut c_void,
    /// Takes one more piece of text from the step `step`. Called on whatever thread runs the
    /// step, so `context` is something every thread may use at once.
    pub write: Option<extern "C" fn(context: *mut c_void, step: u32, text: *const u8, len: usize)>,
}

impl DetailSink {
    pub const NONE: DetailSink = DetailSink {
        context: core::ptr::null_mut(),
        write: None,
    };
}

/// One metric of one node: what its body reported since the plan was loaded. A step is the only
/// writer of its cells, during its own call, and the host reads them between ticks.
///
/// The three figures are `u64`: the sum of the values, how many there were, and the largest. The
/// sum and the count saturate at `u64::MAX` and never wrap, so at the top they read as the top
/// and not as a small figure; the maximum is exact.
#[repr(C)]
pub struct MetricCell {
    pub(crate) sum: core::cell::UnsafeCell<u64>,
    pub(crate) count: core::cell::UnsafeCell<u64>,
    pub(crate) max: core::cell::UnsafeCell<u64>,
}

// SAFETY: a cell is written only by the step it belongs to, while that step runs, and a step
// runs on one thread at a time. It is read only when no tick is running. So no two threads touch
// a cell at once, on any target, with or without atomics.
unsafe impl Sync for MetricCell {}

impl MetricCell {
    pub const fn new() -> MetricCell {
        MetricCell {
            sum: core::cell::UnsafeCell::new(0),
            count: core::cell::UnsafeCell::new(0),
            max: core::cell::UnsafeCell::new(0),
        }
    }

    /// Adds one reported value: to the sum and the count, and to the maximum if it is the largest.
    /// The sum and the count saturate at `u64::MAX` and never wrap, so a figure that is that
    /// large reads as the top, not as a small number. The maximum needs no add, so it is exact.
    #[inline]
    pub fn record(&self, value: u64) {
        // SAFETY: only the step these cells belong to calls this, during its own call.
        unsafe {
            *self.sum.get() = (*self.sum.get()).saturating_add(value);
            *self.count.get() = (*self.count.get()).saturating_add(1);
            if value > *self.max.get() {
                *self.max.get() = value;
            }
        }
    }

    /// The sum of the values reported, how many there were, and the largest.
    pub fn read(&self) -> (u64, u64, u64) {
        // SAFETY: read between ticks, when no step is writing.
        unsafe { (*self.sum.get(), *self.count.get(), *self.max.get()) }
    }
}

impl Default for MetricCell {
    fn default() -> MetricCell {
        MetricCell::new()
    }
}

/// Which of a node's metrics a value is for: the place of the metric in the node's declaration.
/// `#[node(metrics(..))]` makes an enum of the node's metrics that is one.
pub trait MetricId {
    fn index(self) -> u16;
}

impl MetricId for u16 {
    fn index(self) -> u16 {
        self
    }
}

#[repr(C)]
pub struct StepCx {
    pub at: u32,
    pub reason_len: u32,
    pub reason: [u8; REASON_CAPACITY],
    /// The host's cancel word. Non-zero asks the step to stop. Null means nobody can cancel.
    pub cancel: *const Word,
    /// This step's progress cells. Null means nobody is reading.
    pub progress: *const Progress,
    pub flags: u32,
    /// The code of the error that caused the fault, zero when there was none.
    pub code: u32,
    /// The host's clock, in nanoseconds. The runner never reads a clock itself.
    pub now_ns: u64,
    /// The bytes a step hands over, for output cells marked `HANDOVER_PENDING`: cell `k` of the
    /// outputs reads `handover[k]`. The loader turns each into a record right after the step returns.
    pub handover: [crate::BytesC; 2],
    /// Where a longer account of a failure goes. Empty means nobody is keeping one.
    #[cfg(not(daedalus_abi_baseline))]
    pub detail: DetailSink,
    /// Which step of the plan this call is, set by the runner. The detail is kept under it.
    #[cfg(not(daedalus_abi_baseline))]
    pub step: u32,
    /// How many cells `metrics` points at.
    #[cfg(not(daedalus_abi_baseline))]
    pub metrics_len: u32,
    /// The cells of the node being run, one for each metric it declares. Null means nobody is
    /// reading.
    #[cfg(not(daedalus_abi_baseline))]
    pub metrics: *const MetricCell,
    /// Room for the hand-overs of outputs past the first two: output `k` reads
    /// `handover_more[k - 2]`. Null, with a length of zero, when the host gives none.
    #[cfg(not(daedalus_abi_baseline))]
    pub handover_more: *mut crate::BytesC,
    #[cfg(not(daedalus_abi_baseline))]
    pub handover_more_len: usize,
    /// Room for the foreign handles of outputs (`crate::output_foreign`): output `k` writes
    /// `foreign_more[k]`. Null, with a length of zero, when the host gives none. A plugin built
    /// with this field knows foreign cells (`crate::OWNER_FOREIGN`).
    #[cfg(not(daedalus_abi_baseline))]
    pub foreign_more: *mut crate::ForeignRoom,
    #[cfg(not(daedalus_abi_baseline))]
    pub foreign_more_len: usize,
}

// SAFETY: `cancel` and `progress` point at `Word`s, which are `Sync`, and are only ever read
// through shared references. `detail` is a function and a context every thread may use at once,
// which is what setting one promises. The rest of the struct is plain data.
unsafe impl Send for StepCx {}

impl StepCx {
    pub const fn new() -> StepCx {
        StepCx {
            at: NO_NODE,
            reason_len: 0,
            reason: [0; REASON_CAPACITY],
            cancel: core::ptr::null(),
            progress: core::ptr::null(),
            flags: 0,
            code: 0,
            now_ns: 0,
            handover: [crate::NO_BYTES; 2],
            #[cfg(not(daedalus_abi_baseline))]
            detail: DetailSink::NONE,
            #[cfg(not(daedalus_abi_baseline))]
            step: 0,
            #[cfg(not(daedalus_abi_baseline))]
            metrics_len: 0,
            #[cfg(not(daedalus_abi_baseline))]
            metrics: core::ptr::null(),
            #[cfg(not(daedalus_abi_baseline))]
            handover_more: core::ptr::null_mut(),
            #[cfg(not(daedalus_abi_baseline))]
            handover_more_len: 0,
            #[cfg(not(daedalus_abi_baseline))]
            foreign_more: core::ptr::null_mut(),
            #[cfg(not(daedalus_abi_baseline))]
            foreign_more_len: 0,
        }
    }

    /// Where output `k` writes the bytes it hands over: `handover[k]`, or past the first two the
    /// room the host gave. `None` when there is no room for output `k`.
    pub fn handover_slot(&mut self, k: usize) -> Option<&mut crate::BytesC> {
        if k < self.handover.len() {
            return self.handover.get_mut(k);
        }
        #[cfg(not(daedalus_abi_baseline))]
        if !self.handover_more.is_null() && k - 2 < self.handover_more_len {
            // SAFETY: the host gives `handover_more_len` writable entries for this call, and the
            // step's context is borrowed for as long as the entry is.
            return Some(unsafe { &mut *self.handover_more.add(k - 2) });
        }
        None
    }

    /// Lends `room` for the hand-overs of outputs past the first two, for one call of a step: the
    /// host lends it before the call and ends the loan with [`StepCx::end_handover_room`] after
    /// it, before `room` is used again. A context built before the room has nowhere to put it.
    #[inline]
    pub fn lend_handover_room(&mut self, room: &mut [crate::BytesC]) {
        #[cfg(not(daedalus_abi_baseline))]
        {
            self.handover_more = room.as_mut_ptr();
            self.handover_more_len = room.len();
        }
        #[cfg(daedalus_abi_baseline)]
        let _ = room;
    }

    /// Ends the loan [`StepCx::lend_handover_room`] made.
    #[inline]
    pub fn end_handover_room(&mut self) {
        #[cfg(not(daedalus_abi_baseline))]
        {
            self.handover_more = core::ptr::null_mut();
            self.handover_more_len = 0;
        }
    }

    /// Where output `k` writes a foreign handle: the room the host lent for this call. `None`
    /// when there is none for output `k`.
    pub fn foreign_room(&mut self, k: usize) -> Option<&mut crate::ForeignRoom> {
        #[cfg(not(daedalus_abi_baseline))]
        if !self.foreign_more.is_null() && k < self.foreign_more_len {
            // SAFETY: the host gives `foreign_more_len` writable entries for this call, and the
            // step's context is borrowed for as long as the entry is.
            return Some(unsafe { &mut *self.foreign_more.add(k) });
        }
        let _ = k;
        None
    }

    /// Lends `room` for the foreign handles of a step's outputs, for one call, as
    /// [`StepCx::lend_handover_room`] does for bytes; [`StepCx::end_foreign_room`] ends it.
    #[inline]
    pub fn lend_foreign_room(&mut self, room: &mut [crate::ForeignRoom]) {
        #[cfg(not(daedalus_abi_baseline))]
        {
            self.foreign_more = room.as_mut_ptr();
            self.foreign_more_len = room.len();
        }
        #[cfg(daedalus_abi_baseline)]
        let _ = room;
    }

    /// Ends the loan [`StepCx::lend_foreign_room`] made.
    #[inline]
    pub fn end_foreign_room(&mut self) {
        #[cfg(not(daedalus_abi_baseline))]
        {
            self.foreign_more = core::ptr::null_mut();
            self.foreign_more_len = 0;
        }
    }

    /// What output `k` handed over: as [`StepCx::handover_slot`], read.
    pub fn handed(&self, k: usize) -> Option<crate::BytesC> {
        if k < self.handover.len() {
            return self.handover.get(k).copied();
        }
        #[cfg(not(daedalus_abi_baseline))]
        if !self.handover_more.is_null() && k - 2 < self.handover_more_len {
            // SAFETY: as in `handover_slot`.
            return Some(unsafe { *self.handover_more.add(k - 2) });
        }
        None
    }

    /// Whether anybody keeps what [`StepCx::detail`] is given. A body asks before it formats
    /// something long.
    #[cfg(not(daedalus_abi_baseline))]
    #[inline]
    pub fn wants_detail(&self) -> bool {
        self.detail.write.is_some()
    }

    /// Gives the host more to keep with this step's failure than the reason holds: the lines a
    /// check found, a tool's output, a whole error chain. It may be called any number of times
    /// before the step returns its fault, and the pieces are kept in order. It allocates nothing
    /// here, and does nothing when the host keeps no detail. What a step writes and then doesn't
    /// fault is dropped.
    #[cfg(not(daedalus_abi_baseline))]
    pub fn detail(&self, text: &str) {
        if let Some(write) = self.detail.write {
            write(self.detail.context, self.step, text.as_ptr(), text.len());
        }
    }

    /// [`StepCx::detail`] for formatted text: `cx.detail_fmt(format_args!("{error:#}"))`. The
    /// pieces go straight to the host, so nothing is allocated for the whole.
    #[cfg(not(daedalus_abi_baseline))]
    pub fn detail_fmt(&self, args: core::fmt::Arguments<'_>) {
        struct Pieces<'a>(&'a StepCx);
        impl core::fmt::Write for Pieces<'_> {
            fn write_str(&mut self, text: &str) -> core::fmt::Result {
                self.0.detail(text);
                Ok(())
            }
        }
        if self.wants_detail() {
            // The writer never fails, so neither does this.
            let _ = core::fmt::write(&mut Pieces(self), args);
        }
    }

    /// Whether anybody reads this node's metrics. A body asks before it measures something only
    /// a metric is for.
    #[cfg(not(daedalus_abi_baseline))]
    #[inline]
    pub fn wants_metrics(&self) -> bool {
        !self.metrics.is_null()
    }

    /// Reports one value of the node's metric `id`: a duration in nanoseconds or a count, as the
    /// metric was declared. It allocates nothing, and does nothing when the host reads no metrics.
    #[cfg(not(daedalus_abi_baseline))]
    #[inline]
    pub fn metric(&self, id: impl MetricId, value: u64) {
        let at = id.index();
        if self.metrics.is_null() || u32::from(at) >= self.metrics_len {
            return;
        }
        // SAFETY: the runner sets `metrics` to null or to `metrics_len` cells that outlive this
        // call, and `at` is inside them.
        unsafe { (*self.metrics.add(usize::from(at))).record(value) };
    }

    /// A build from before a step could report a metric: nobody reads one.
    #[cfg(daedalus_abi_baseline)]
    pub fn wants_metrics(&self) -> bool {
        false
    }

    /// A build from before a step could report a metric: there is nowhere to write it.
    #[cfg(daedalus_abi_baseline)]
    pub fn metric(&self, _: impl MetricId, _: u64) {}

    /// A build from before a step could give a detail: nobody keeps one.
    #[cfg(daedalus_abi_baseline)]
    pub fn wants_detail(&self) -> bool {
        false
    }

    /// A build from before a step could give a detail: there is nowhere to write it.
    #[cfg(daedalus_abi_baseline)]
    pub fn detail(&self, _: &str) {}

    /// A build from before a step could give a detail: there is nowhere to write it.
    #[cfg(daedalus_abi_baseline)]
    pub fn detail_fmt(&self, _: core::fmt::Arguments<'_>) {}

    /// Records a failure. `reason` is cut to [`REASON_CAPACITY`] bytes, on a char boundary, and
    /// [`StepCx::reason_cut`] says when it was: the reason is a headline, held in a fixed place
    /// so that reporting a failure allocates nothing. A body with more to say than fits gives
    /// the rest to [`StepCx::detail`].
    pub fn fault(&mut self, at: Option<u32>, reason: &str) {
        self.at = at.unwrap_or(NO_NODE);
        let mut end = reason.len().min(REASON_CAPACITY);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        self.note_cut(end < reason.len());
        self.reason[..end].copy_from_slice(&reason.as_bytes()[..end]);
        self.reason_len = end as u32;
    }

    /// Records a panic: the reason is `panicked: ` and then what the panic said, cut to
    /// [`REASON_CAPACITY`] bytes on a char boundary. The node a body named before it panicked
    /// is kept.
    pub fn fault_panic(&mut self, message: &str) {
        const PREFIX: &str = "panicked: ";
        let room = REASON_CAPACITY - PREFIX.len();
        let mut end = message.len().min(room);
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        self.note_cut(end < message.len());
        self.reason[..PREFIX.len()].copy_from_slice(PREFIX.as_bytes());
        self.reason[PREFIX.len()..PREFIX.len() + end].copy_from_slice(&message.as_bytes()[..end]);
        self.reason_len = (PREFIX.len() + end) as u32;
        self.own_code(own::PANIC);
    }

    /// Records a body's error: its code, and its reason as [`StepCx::fault`] keeps it.
    pub fn fail(&mut self, at: u32, error: &impl FixedError) {
        self.fault(Some(at), error.reason());
        self.code = error.code();
        self.flags &= !OWN_CODE;
    }

    /// Gives the fault one of Daedalus's own codes, from [`own`]. A backend calls it for a
    /// failure that is its own and not a node's.
    pub fn own_code(&mut self, code: u32) {
        self.code = code;
        self.flags |= OWN_CODE;
    }

    /// Whether the fault's code is one of Daedalus's own, and not the node's.
    pub fn code_is_own(&self) -> bool {
        self.flags & OWN_CODE != 0
    }

    fn note_cut(&mut self, cut: bool) {
        if cut {
            self.flags |= REASON_CUT;
        } else {
            self.flags &= !REASON_CUT;
        }
    }

    /// Whether the reason the step gave was longer than fits, so that [`StepCx::reason`] is only
    /// its start.
    pub fn reason_cut(&self) -> bool {
        self.flags & REASON_CUT != 0
    }

    pub fn reason(&self) -> &str {
        let len = (self.reason_len as usize).min(REASON_CAPACITY);
        core::str::from_utf8(&self.reason[..len]).unwrap_or("")
    }

    /// Whether the host has asked this run to stop.
    #[inline]
    pub fn cancelled(&self) -> bool {
        // SAFETY: the runner sets `cancel` to null or to a `Word` that outlives this call.
        unsafe { self.cancel.as_ref() }.is_some_and(|word| word.get() != 0)
    }

    /// Reports how far the step has got.
    #[inline]
    pub fn progress(&self, done: u32, total: u32) {
        // SAFETY: the runner sets `progress` to null or to cells that outlive this call.
        if let Some(cells) = unsafe { self.progress.as_ref() } {
            cells.done.set(done);
            cells.total.set(total);
        }
    }

    /// Whether the body should reset its own state before running.
    #[inline]
    pub fn restarting(&self) -> bool {
        self.flags & RESTART != 0
    }

    /// Whether a later value for one of the body's constants is waiting for it.
    #[inline]
    pub fn consts_moved(&self) -> bool {
        self.flags & CONSTS_MOVED != 0
    }

    /// Whether the runner marked this call at all: a restart, or constants to take. One test
    /// for a body to make before it looks at which.
    #[inline]
    pub fn marked(&self) -> bool {
        self.flags & (RESTART | CONSTS_MOVED) != 0
    }
}

impl Default for StepCx {
    fn default() -> Self {
        StepCx::new()
    }
}

#[cfg(test)]
mod metric_tests {
    use super::MetricCell;

    /// At the edge the sum and the count stop at `u64::MAX` and never wrap: a value that would
    /// pass it leaves the sum at the top, and the max still holds the largest value.
    #[test]
    fn a_metric_sum_and_count_saturate_at_the_top_and_never_wrap() {
        let cell = MetricCell::new();
        cell.record(u64::MAX - 1);
        cell.record(5);
        assert_eq!(cell.read(), (u64::MAX, 2, u64::MAX - 1));
        cell.record(u64::MAX);
        assert_eq!(cell.read(), (u64::MAX, 3, u64::MAX));
    }

    #[test]
    fn a_metric_count_saturates_too() {
        let mut cell = MetricCell::new();
        // Set just short of the top: `get_mut` is safe, and takes no reference that is shared.
        *cell.count.get_mut() = u64::MAX;
        cell.record(7);
        assert_eq!(cell.read(), (7, u64::MAX, 7));
    }
}
