use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use daedalus_abi::*;

struct Counting;
thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: forwards every call to `System` unchanged and only adds a counter.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        // SAFETY: the caller's contract is passed straight through.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract is passed straight through.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

#[test]
fn status_errno_round_trip() {
    let s = Status::from_errno(22);
    assert_eq!(s.errno(), Some(22));
    assert!(!s.is_ok());
    assert_eq!(Status::OK.into_result(), Ok(0));
    assert_eq!(Status(7).into_result(), Ok(7));
    assert_eq!(s.into_result(), Err(s));
    assert_eq!(Status::STALE_HANDLE.errno(), None);
    assert_eq!(Status::BUFFER_TOO_SMALL.0, -4098);
}

#[test]
fn handle_index_generation_round_trip() {
    let h = Handle::new(7, 9);
    assert_eq!((h.index(), h.generation()), (7, 9));
    assert!(!h.is_null());
}

#[test]
fn handle_generation_zero_is_null() {
    assert!(Handle::NULL.is_null());
    assert!(Handle::new(3, 0).is_null());
}

#[test]
fn abi_version_accepts_rules() {
    let host = AbiVersion::new(1, 2, 99);
    assert_eq!(host.accepts(&AbiVersion::new(1, 2, 99)), Status::OK);
    assert_eq!(host.accepts(&AbiVersion::new(1, 1, 99)), Status::OK);
    assert_eq!(
        host.accepts(&AbiVersion::new(1, 3, 99)),
        Status::VERSION_MISMATCH
    );
    assert_eq!(
        host.accepts(&AbiVersion::new(2, 2, 99)),
        Status::VERSION_MISMATCH
    );
    assert_eq!(
        host.accepts(&AbiVersion::new(1, 2, 98)),
        Status::VERSION_MISMATCH
    );
    let mut short = AbiVersion::new(1, 2, 99);
    short.struct_size = 8;
    assert_eq!(host.accepts(&short), Status::VERSION_MISMATCH);
}

/// What can't change without breaking a build made before, a shape at a time: every frozen
/// shape, and the fields of every growable shape that every build has. A line that changes here
/// is a breaking change to that shape, and says so in the diff. A field added to the end of a
/// growable shape changes nothing here.
#[cfg(target_pointer_width = "64")]
const PINNED: &[(&str, u64)] = &[
    ("Status", 878450758530639632),
    ("Handle", 3742926882159516831),
    ("FencePoll", 16747952526431540454),
    ("Fence", 15919636088983359678),
    ("Slot", 1242622562187749460),
    ("Slots", 14305358172392511137),
    ("DetailSink", 12528339230287768560),
    ("StepCx", 5369776580947826768),
    ("StepEnd", 18445014617549159612),
    ("Step", 2467323789546901247),
    ("AbiVersion", 2760751401334524203),
    ("ForeignInterfaceInfo", 16490866880039719409),
    ("ForeignOwner", 7081520690724563922),
    ("ForeignHandle", 18240404336579184831),
    ("Text", 484671319292895083),
    ("PortC", 4520694601396836666),
    ("NodeC", 1165742644899226453),
    ("BoundaryPort", 569452308779623841),
    ("RegionView", 10616889418081526393),
    ("UnitOut", 2673029358757628531),
    ("BackendTable", 5143414052223629972),
    ("CodecC", 10369263571959783176),
    ("BytesC", 5624236956122646482),
    ("HandedRecord", 1607830633409766744),
    ("PluginEntry", 15898856098309440575),
    ("ShapeDesc", 8567712297236987577),
    ("AbiDesc", 7959716542126075825),
    ("MetricCell", 7410279485729470277),
    ("ConstC", 5450046140306820685),
    ("InnerEdgeC", 2589439798391290213),
    ("ForeignRecord", 11385974478615425164),
    ("ForeignEntry", 884246115859002995),
    ("DecodeC", 7256227578468563872),
    ("PatchC", 13155624005890863951),
    ("TypeRuleC", 3650918535010662335),
];

#[cfg(target_pointer_width = "64")]
#[test]
fn what_cant_change_is_pinned_a_shape_at_a_time() {
    let now: Vec<(&str, u64)> = daedalus_abi::SHAPES
        .iter()
        .map(|shape| (shape.name, shape.hash_of(shape.required as usize)))
        .collect();
    let text: String = now
        .iter()
        .map(|(name, hash)| format!("    ({name:?}, {hash}),\n"))
        .collect();
    assert_eq!(
        now, PINNED,
        "a frozen shape, or a field every build has, changed. That breaks every plugin built \
         before. If it is meant, the table is now:\n{text}"
    );
}

#[test]
fn ids_are_each_shapes_own() {
    let mut ids: Vec<u32> = daedalus_abi::SHAPES.iter().map(|shape| shape.id).collect();
    ids.sort_unstable();
    let before = ids.len();
    ids.dedup();
    assert_eq!(ids.len(), before, "two shapes share an id");
    assert!(!ids.contains(&0), "0 is no shape");
}

#[test]
fn write_out_is_all_or_nothing() {
    let mut buf = [9u8; 3];
    let w = write_out(b"abcd", Some(&mut buf));
    assert_eq!((w.status, w.needed), (Status::BUFFER_TOO_SMALL, 4));
    assert_eq!(buf, [9; 3]);
    let w = write_out(b"abc", Some(&mut buf));
    assert_eq!((w.status, w.needed), (Status::OK, 3));
    assert_eq!(&buf, b"abc");
    assert_eq!(write_out(b"abcd", None).needed, 4);

    let w = write_text("abc", Some(&mut buf));
    assert_eq!((w.status, w.needed), (Status::BUFFER_TOO_SMALL, 4));
    let mut room = [9u8; 4];
    assert_eq!(write_text("abc", Some(&mut room)).status, Status::OK);
    assert_eq!(&room, b"abc\0");
}

#[test]
fn stepcx_fault_truncates_on_char_boundary() {
    let long = "é".repeat(100);
    let before = ALLOCATIONS.with(Cell::get);
    let mut cx = StepCx::new();
    cx.fault(Some(4), &long);
    let after = ALLOCATIONS.with(Cell::get);
    assert_eq!(cx.at, 4);
    assert_eq!(cx.reason().len(), 120);
    assert!(cx.reason().chars().all(|c| c == 'é'));
    assert_eq!(after, before, "writing a fault must not allocate");

    let mut odd = StepCx::new();
    odd.fault(None, &format!("a{long}"));
    assert_eq!(odd.at, NO_NODE);
    assert_eq!(odd.reason().len(), 119);
}

#[test]
fn step_is_three_words() {
    assert_eq!(size_of::<Step>(), 3 * size_of::<usize>());
}

#[test]
fn guard_turns_panic_into_status() {
    assert_eq!(guard(|| Status::OK), Status::OK);
    assert_eq!(guard(|| panic!("boom")), Status::PANIC);
}

struct AddWord;
impl StepWord for AddWord {
    fn run(word: usize, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        slots.reserved += word as u32;
        cx.progress(1, 2);
        if word == 99 {
            panic!("a body panicked");
        }
        StepEnd::Done
    }
}

fn call(step: &Step, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    // SAFETY: both pointers come from live exclusive references.
    unsafe { (step.run)(step.data, slots, cx) }
}

fn no_slots() -> Slots {
    Slots::of(&mut [])
}

#[test]
fn step_of_carries_its_word_and_turns_a_panic_into_a_fault() {
    let mut slots = no_slots();
    let cells = Progress::new();
    let mut cx = StepCx::new();
    cx.progress = &cells;
    let step = Step::of::<AddWord>(5);
    assert!(step.release.is_none());
    assert!(matches!(call(&step, &mut slots, &mut cx), StepEnd::Done));
    assert_eq!(slots.reserved, 5);
    assert_eq!((cells.done.get(), cells.total.get()), (1, 2));
    assert!(matches!(
        call(&Step::of::<AddWord>(99), &mut slots, &mut cx),
        StepEnd::Fault
    ));
    assert_eq!(
        cx.reason(),
        "panicked: a body panicked",
        "what the panic said"
    );
}

struct Says(&'static str);
impl OwnedStep for Says {
    fn run(&mut self, _: &mut Slots, cx: &mut StepCx) -> StepEnd {
        // A body that names its node before it fails keeps that name.
        cx.at = 7;
        match self.0 {
            "formatted" => panic!("value {} is out of range", 300),
            "payload" => std::panic::panic_any(42_u32),
            long => panic!("{}", long.repeat(200)),
        }
    }
}

#[test]
fn a_panics_message_is_the_faults_reason() {
    let reason_of = |what: &'static str| {
        let mut cx = StepCx::new();
        let step = Step::boxed(Says(what));
        assert!(matches!(
            call(&step, &mut no_slots(), &mut cx),
            StepEnd::Fault
        ));
        step.discard();
        (cx.at, cx.reason().to_string())
    };
    assert_eq!(
        reason_of("formatted"),
        (7, "panicked: value 300 is out of range".into())
    );
    assert_eq!(
        reason_of("payload"),
        (7, "panicked: a panic with no message".into())
    );
    // A long message is cut to the room there is, on a char boundary.
    let (_, long) = reason_of("é");
    assert!(long.starts_with("panicked: ééé"), "{long}");
    assert!(
        long.len() <= daedalus_abi::REASON_CAPACITY,
        "{}",
        long.len()
    );
    assert!(
        long.len() >= daedalus_abi::REASON_CAPACITY - 1,
        "cut, not dropped: {}",
        long.len()
    );
}

struct Owned(u32, std::sync::Arc<AtomicUsize>);
impl OwnedStep for Owned {
    fn run(&mut self, slots: &mut Slots, _: &mut StepCx) -> StepEnd {
        self.0 += 1;
        slots.reserved = self.0;
        StepEnd::Skipped
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        self.1.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn boxed_step_keeps_state_and_releases_once() {
    let dropped = std::sync::Arc::new(AtomicUsize::new(0));
    let step = Step::boxed(Owned(0, dropped.clone()));
    let (mut slots, mut cx) = (no_slots(), StepCx::new());
    call(&step, &mut slots, &mut cx);
    assert!(matches!(call(&step, &mut slots, &mut cx), StepEnd::Skipped));
    assert_eq!(slots.reserved, 2);
    // SAFETY: released once, and the step isn't used again.
    unsafe { step.release.expect("boxed steps release")(step.data) };
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
}

#[test]
fn cancel_word_and_restart_flag_read_back() {
    let word = Word::new(0);
    let mut cx = StepCx::new();
    assert!(!cx.cancelled());
    cx.cancel = &word;
    assert!(!cx.cancelled());
    word.set(1);
    assert!(cx.cancelled());
    assert!(!cx.restarting());
    cx.flags |= RESTART;
    assert!(cx.restarting());
}

struct ReadyAt;
impl FenceWord for ReadyAt {
    fn poll(word: usize) -> FencePoll {
        if word == 1 {
            FencePoll::Ready
        } else {
            FencePoll::Pending
        }
    }
}

#[test]
fn fences_poll() {
    // SAFETY: these fences carry only a word.
    unsafe {
        assert_eq!(Fence::NONE.poll(), FencePoll::Ready);
        assert_eq!(Fence::of::<ReadyAt>(1).poll(), FencePoll::Ready);
        assert_eq!(Fence::of::<ReadyAt>(2).poll(), FencePoll::Pending);
    }
}

#[test]
fn features_keep_unknown_bits() {
    let f = Features::NONE.with(1).with(1 << 40);
    assert!(f.contains(Features(1 << 40)));
    assert_eq!(f.require(Features(2)), Status::NOT_SUPPORTED);
    assert_eq!(f.require(Features(1)), Status::OK);
}

extern "C" fn count_bytes(context: *mut core::ffi::c_void, _: *const u8, len: usize) {
    // SAFETY: the test passes a live `usize` as the context.
    unsafe { *context.cast::<usize>() += len };
}

#[test]
fn message_sink_writes_in_pieces() {
    let mut total = 0usize;
    let sink = MessageSink {
        context: (&raw mut total).cast(),
        write: Some(count_bytes),
    };
    sink.write("abc");
    sink.write_fmt(format_args!("{}-{}", 12, "x"));
    assert_eq!(total, 7);
    MessageSink::NONE.write("nothing happens");
}

#[test]
fn a_reason_that_doesnt_fit_is_cut_and_the_fault_says_so() {
    let mut cx = StepCx::new();
    // One that fits is kept whole, and nothing says it was cut.
    let fits = "x".repeat(daedalus_abi::REASON_CAPACITY);
    cx.fault(Some(3), &fits);
    assert_eq!(cx.reason(), fits);
    assert!(!cx.reason_cut());
    // An error a body returns has the same room as any other reason.
    cx.fail(
        3,
        &daedalus_abi::Fault {
            code: 9,
            reason: "a reason of more than sixty four bytes and fewer than a hundred and twenty",
        },
    );
    assert_eq!(
        cx.reason(),
        "a reason of more than sixty four bytes and fewer than a hundred and twenty"
    );
    assert!(!cx.reason_cut());
    // One byte more than fits is cut, and the fault says so.
    let long = "y".repeat(daedalus_abi::REASON_CAPACITY + 1);
    cx.fault(None, &long);
    assert_eq!(cx.reason().len(), daedalus_abi::REASON_CAPACITY);
    assert!(cx.reason_cut());
    // The next fault that fits clears it.
    cx.fault(None, "short");
    assert!(!cx.reason_cut());
}
