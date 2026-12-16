//! A value held by a foreign handle that lends a dma-buf (`daedalus:dmabuf`, here beside a
//! frame interface of its producer's, in one handle) reaches a device as a typed dma-buf value
//! does: imported in place where the device takes it, copied where it doesn't, with the import
//! holding a count on the value. A value whose descriptor only allows reading is imported as
//! read-only, or copied, whatever its type promised: nothing writes through it. A value in host
//! memory lends its bytes (`daedalus:bytes`), and is copied to the device from them.
#![cfg(target_os = "linux")]
#![allow(clippy::print_stderr)] // what each adapter did is this test's record

use std::ffi::c_void;
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use daedalus_abi::testing::{release, run_once};
use daedalus_abi::{
    ForeignHandle, SharedForeign, Slot, Slots, StepCx, StepEnd, foreign_interface, provide_foreign,
    provide_foreign_set,
};
use daedalus_backend::{Backend, CompileCx};
use daedalus_dma_sys::{
    Access, BytesInterface, BytesTable, DmaBufInterface, DmaBufTable, DmaHeap, NO_DMABUF, bytes_ptr,
};
use daedalus_runner::{put_foreign, take_foreign, take_typed};
use daedalus_types::{SpaceIndex, TypeIndex, TypeKey};
use daedalus_wgpu::{Options, Storage, WgpuBackend};

const BYTES: usize = 4096;
const KEY: &str = "t:foreign_frame";

foreign_interface! {
    /// What a frame producer's own interface would be.
    pub interface FrameFace("t:frame", version = 1);
    pub struct FrameTable {
        pub width: extern "C" fn(*const c_void) -> u32,
    }
}

/// What the tables lend: one value at a time, so statics (a test may not read through the
/// value's pointer, which takes `unsafe`).
static FD: AtomicI32 = AtomicI32::new(-1);
static READ_ONLY: AtomicBool = AtomicBool::new(false);
static ONE: Mutex<()> = Mutex::new(());

fn one() -> MutexGuard<'static, ()> {
    ONE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

extern "C" fn width(_: *const c_void) -> u32 {
    640
}
extern "C" fn fd(_: *const c_void) -> i32 {
    FD.load(Ordering::SeqCst)
}
extern "C" fn offset(_: *const c_void) -> u64 {
    0
}
extern "C" fn len(_: *const c_void) -> u64 {
    BYTES as u64
}
extern "C" fn read_only(_: *const c_void) -> bool {
    READ_ONLY.load(Ordering::SeqCst)
}

static FRAME: FrameTable = FrameTable { width };
static DMABUF: DmaBufTable = DmaBufTable {
    fd,
    offset,
    len,
    read_only,
};

/// A frame: its own interface and its dma-buf, in one handle.
struct Frame {
    _fd: OwnedFd,
}
provide_foreign_set!(Frame: [FrameFace = &FRAME, DmaBufInterface = &DMABUF]);

/// A frame that lends no dma-buf.
struct Bare;
provide_foreign!(Bare: FrameFace = &FRAME);

/// A frame in host memory: its type offers a dma-buf, and it lends its bytes.
struct Hosted(Vec<u8>);
bytes_ptr!(hosted_bytes: Hosted => |hosted: &Hosted| hosted.0.as_slice());
static HOSTED: BytesTable = BytesTable { ptr: hosted_bytes };
provide_foreign_set!(Hosted: [FrameFace = &FRAME, DmaBufInterface = &DMABUF, BytesInterface = &HOSTED]);

/// A frame whose handle lends its bytes and offers no dma-buf.
struct OnlyBytes(Vec<u8>);
bytes_ptr!(only_bytes: OnlyBytes => |only: &OnlyBytes| only.0.as_slice());
static ONLY: BytesTable = BytesTable { ptr: only_bytes };
provide_foreign_set!(OnlyBytes: [FrameFace = &FRAME, BytesInterface = &ONLY]);

fn pattern() -> Vec<u8> {
    (0..BYTES).map(|at| (at * 5 + 1) as u8).collect()
}

/// A frame in a fresh dma-heap buffer, with room for any device's padding: filled with the
/// pattern, or read-only (and so zero) when `only_read`.
fn frame(heap: &DmaHeap, only_read: bool) -> Arc<Frame> {
    let size = (BYTES + 8192) as u64;
    let fd = if only_read {
        heap.allocate_read_only(size).expect("a buffer").into_fd()
    } else {
        let buf = heap.allocate(size).expect("a buffer");
        let map = buf.as_ref().map().expect("a mapping");
        buf.as_ref().begin_cpu_access(Access::Write).expect("begin");
        map.write(0, &pattern()).expect("in range");
        buf.as_ref().end_cpu_access(Access::Write).expect("end");
        buf.into_fd()
    };
    FD.store(fd.as_raw_fd(), Ordering::SeqCst);
    READ_ONLY.store(only_read, Ordering::SeqCst);
    Arc::new(Frame { _fd: fd })
}

fn cx() -> CompileCx<'static> {
    CompileCx {
        types: &[],
        consts: &[],
        spaces: &[],
        bodies: &[],
        edges: &[],
        host_inputs: &[],
        host_outputs: &[],
        fifo_capacity: 64,
        merge_allowed: true,
        freeze_params: false,
        sharing: &[],
        lent: &[],
        offered: &[],
        wire_outputs: &[],
    }
}

/// Runs the planned import on `handle`: how it ended, its reason, and the device buffer.
fn through_the_import(
    backend: &WgpuBackend,
    handle: ForeignHandle,
) -> (StepEnd, String, Option<Arc<Storage>>) {
    let id = format!("wgpu.import:{KEY}");
    let transfers = backend.transfers();
    let transfer = transfers
        .iter()
        .find(|transfer| transfer.id == id)
        .expect("the import is planned");
    let mut step = (transfer.make)(&cx()).expect("a step");
    let mut cells = [Slot::EMPTY, Slot::EMPTY];
    put_foreign(
        &mut cells[0],
        TypeIndex(0),
        SpaceIndex(0),
        SharedForeign::new(handle),
    );
    let mut context = StepCx::new();
    let end = run_once(&mut step, &mut Slots::of(&mut cells), &mut context);
    let storage = take_typed::<Storage>(&mut cells[1]);
    drop(take_foreign(&mut cells[0]));
    release(step);
    (end, context.reason().to_owned(), storage)
}

fn read(storage: &Storage) -> Vec<u8> {
    let mut bytes = vec![1; BYTES];
    storage.read_into(0, &mut bytes).expect("a readback");
    bytes
}

/// Each device in turn, with the foreign type listed: `read_only` is the type's promise.
fn devices(no_heap_access: bool, read_only: bool) -> impl Iterator<Item = WgpuBackend> {
    (0..8)
        .map(move |index| {
            WgpuBackend::open(Options {
                index: Some(index),
                no_heap_access,
                ..Options::default()
            })
            .with_dmabuf_foreign(TypeKey::new(KEY), read_only)
        })
        .take_while(|backend| backend.start().is_ok())
}

fn heap() -> Option<DmaHeap> {
    let heap = DmaHeap::open("system").ok();
    assert!(
        heap.is_some() || std::env::var_os("DAEDALUS_DMA_HEAP_REQUIRED").is_none(),
        "this lane needs /dev/dma_heap/system, to stand in for the producer"
    );
    heap
}

#[test]
fn a_foreign_frame_reaches_the_device_and_the_import_holds_it() {
    let _one = one();
    let Some(heap) = heap() else { return };
    for backend in devices(false, false) {
        let name = backend.caps().expect("open").adapter.name.clone();
        let frame = frame(&heap, false);
        let (end, reason, storage) =
            through_the_import(&backend, ForeignHandle::from_arc_set(Arc::clone(&frame)));
        assert!(matches!(end, StepEnd::Done), "{name}: {reason}");
        let storage = storage.expect("a device buffer");
        assert_eq!(read(&storage), pattern(), "{name}: the frame's bytes");
        let imported = backend.dmabuf_import(false) == Some(true);
        assert_eq!(
            Arc::strong_count(&frame),
            1 + usize::from(imported),
            "{name}: an import in place holds a count on the value, a copy none"
        );
        drop(storage);
        assert_eq!(Arc::strong_count(&frame), 1, "{name}: let go once");
        eprintln!(
            "foreign frame on {name}: {}",
            if imported { "imported" } else { "copied" }
        );
    }
}

#[test]
fn a_read_only_frame_of_a_writable_type_is_never_imported_for_writing() {
    let _one = one();
    let Some(heap) = heap() else { return };
    // No trial at open: the first value decides, and which kind it decides says how the value
    // was taken.
    for backend in devices(true, false) {
        let name = backend.caps().expect("open").adapter.name.clone();
        if backend.dmabuf_import(true) == Some(false) && backend.dmabuf_import(false) == Some(false)
        {
            continue;
        }
        let frame = frame(&heap, true);
        let (end, reason, storage) =
            through_the_import(&backend, ForeignHandle::from_arc_set(Arc::clone(&frame)));
        assert!(
            matches!(end, StepEnd::Done),
            "{name}: copied, never faulted: {reason}"
        );
        assert_eq!(
            read(&storage.expect("a device buffer")),
            vec![0; BYTES],
            "{name}: its bytes"
        );
        assert_eq!(
            backend.dmabuf_import(false),
            None,
            "{name}: nothing was tried for writing"
        );
        assert!(
            backend.dmabuf_import(true).is_some(),
            "{name}: it was taken as read-only"
        );
        assert_eq!(Arc::strong_count(&frame), 1, "{name}: let go once");
    }
}

#[test]
fn a_foreign_value_that_lends_neither_is_refused_naming_both_and_its_own() {
    let _one = one();
    let Some(backend) = devices(true, false).next() else {
        return;
    };
    let bare = Arc::new(Bare);
    let handle = ForeignHandle::from_arc::<Bare, FrameFace>(Arc::clone(&bare));
    let (end, reason, storage) = through_the_import(&backend, handle);
    assert!(matches!(end, StepEnd::Fault), "{reason}");
    assert!(storage.is_none());
    assert!(
        reason.contains("daedalus:dmabuf")
            && reason.contains("daedalus:bytes")
            && reason.contains("`t:frame` v1"),
        "{reason}"
    );
    assert_eq!(Arc::strong_count(&bare), 1, "let go once");
}

#[test]
fn a_foreign_value_in_host_memory_reaches_the_device_by_copy() {
    let _one = one();
    FD.store(NO_DMABUF, Ordering::SeqCst);
    for no_heap_access in [true, false] {
        for backend in devices(no_heap_access, false) {
            let name = backend.caps().expect("open").adapter.name.clone();
            let hosted = Arc::new(Hosted(pattern()));
            let only = Arc::new(OnlyBytes(pattern()));
            for (handle, what) in [
                (
                    ForeignHandle::from_arc_set(Arc::clone(&hosted)),
                    "fd -1 and bytes",
                ),
                (
                    ForeignHandle::from_arc_set(Arc::clone(&only)),
                    "bytes alone",
                ),
            ] {
                let tried = [backend.dmabuf_import(false), backend.dmabuf_import(true)];
                let uploads = backend.transfer_stats().expect("open").uploads;
                let (end, reason, storage) = through_the_import(&backend, handle);
                assert!(matches!(end, StepEnd::Done), "{name}, {what}: {reason}");
                assert_eq!(
                    read(&storage.expect("a device buffer")),
                    pattern(),
                    "{name}, {what}: its bytes"
                );
                assert_eq!(
                    backend.transfer_stats().expect("open").uploads - uploads,
                    1,
                    "{name}, {what}: copied once"
                );
                assert_eq!(
                    [backend.dmabuf_import(false), backend.dmabuf_import(true)],
                    tried,
                    "{name}, {what}: no import was tried"
                );
            }
            assert_eq!(
                Arc::strong_count(&hosted),
                1,
                "{name}: a copy holds nothing"
            );
            assert_eq!(Arc::strong_count(&only), 1, "{name}: a copy holds nothing");
        }
    }
}
