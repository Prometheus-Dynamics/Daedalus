//! The dma-buf space lists its moves per type, and hands a value on with no copy.
#![cfg(target_os = "linux")]

use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;

use daedalus_abi::testing::run_once;
use daedalus_abi::{Slot, SlotState, Slots, StepCx, StepEnd};
use daedalus_backend::{Backend, CompileCx, TransferCost};
use daedalus_dmabuf::{DmaBufBacked, DmaBufMemory, HOST_SPACE, SPACE, from_host_id, to_host_id};
use daedalus_runner::{put_typed, typed_view};
use daedalus_types::{SpaceIndex, TypeExpr, TypeIndex, TypeKey, Typed};

/// A value that may have a file behind it. Any fd will do: the space never reads it.
struct Block {
    fd: Option<OwnedFd>,
    len: u64,
}

impl Typed for Block {
    const KEY: TypeKey = TypeKey::new("t:block");
    const EXPR: TypeExpr = TypeExpr::Opaque(TypeKey::new("t:block"));
}

impl DmaBufBacked for Block {
    fn dmabuf(&self) -> Option<(BorrowedFd<'_>, u64)> {
        self.fd.as_ref().map(|fd| (fd.as_fd(), self.len))
    }
}

fn block(with_fd: bool) -> Arc<Block> {
    let fd = with_fd.then(|| OwnedFd::from(std::fs::File::open("/dev/null").expect("opens")));
    Arc::new(Block { fd, len: 64 })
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
    }
}

/// Runs the move `id` on `value`, and gives how it ended with the two cells.
fn moved(id: &str, value: Arc<Block>) -> (StepEnd, [Slot; 2], String) {
    let memory = DmaBufMemory::new().with::<Block>();
    let transfers = memory.transfers();
    let transfer = transfers.iter().find(|one| one.id == id).expect("listed");
    let mut step = (transfer.make)(&cx()).expect("a step");
    let mut cells = [Slot::EMPTY, Slot::EMPTY];
    put_typed(&mut cells[0], TypeIndex(0), SpaceIndex(0), value);
    let mut context = StepCx::new();
    let end = {
        let mut slots = Slots::of(&mut cells);
        run_once(&mut step, &mut slots, &mut context)
    };
    let reason = context.reason().to_string();
    (end, cells, reason)
}

#[test]
fn the_space_and_a_types_two_moves_are_listed_once() {
    let memory = DmaBufMemory::new().with::<Block>().with::<Block>();
    let spaces = memory.memory();
    assert_eq!(spaces.len(), 1);
    assert_eq!(spaces[0].id, SPACE);
    assert!(!spaces[0].readable, "the space runs no nodes");
    let transfers = memory.transfers();
    assert_eq!(transfers.len(), 2, "listing a type twice adds nothing");
    let out = transfers
        .iter()
        .find(|one| one.id == to_host_id::<Block>())
        .unwrap();
    assert_eq!((&*out.from, &*out.to), (SPACE, HOST_SPACE));
    let back = transfers
        .iter()
        .find(|one| one.id == from_host_id::<Block>())
        .unwrap();
    assert_eq!((&*back.from, &*back.to), (HOST_SPACE, SPACE));
    for transfer in &transfers {
        assert_eq!(transfer.key, Some(Block::KEY));
        assert_eq!(transfer.cost, TransferCost::Handoff);
    }
    assert!(
        DmaBufMemory::new().transfers().is_empty(),
        "no type, no moves"
    );
}

#[test]
fn a_value_is_handed_on_as_it_is() {
    for id in [to_host_id::<Block>(), from_host_id::<Block>()] {
        let value = block(true);
        let same = Arc::as_ptr(&value);
        let (end, cells, reason) = moved(id, value);
        assert!(matches!(end, StepEnd::Done), "{id}: {reason}");
        assert_eq!(
            cells[0].state,
            SlotState::Moved as u32,
            "{id}: the input's reference moved to the output"
        );
        let out = typed_view::<Block>(&cells[1]).expect("a block");
        assert!(std::ptr::eq(out, same), "{id}: the same value, not a copy");
        daedalus_runner::drop_owned(cells[1]);
    }
}

#[test]
fn a_value_with_no_dmabuf_leaves_the_space_and_is_refused_on_the_way_in() {
    let (end, cells, reason) = moved(to_host_id::<Block>(), block(false));
    assert!(matches!(end, StepEnd::Done), "{reason}");
    daedalus_runner::drop_owned(cells[1]);
    daedalus_runner::drop_owned(cells[0]);

    let (end, cells, reason) = moved(from_host_id::<Block>(), block(false));
    assert!(matches!(end, StepEnd::Fault));
    assert!(reason.contains("no dma-buf"), "{reason}");
    assert_eq!(
        cells[1].state,
        SlotState::Empty as u32,
        "nothing was written"
    );
    daedalus_runner::drop_owned(cells[0]);
}

mod foreign {
    //! A type held by a foreign handle, listed by its key: its values move as the handle, read
    //! through `daedalus:dmabuf`.

    use std::ffi::c_void;
    use std::os::fd::{AsRawFd, OwnedFd};
    use std::sync::atomic::{AtomicI32, Ordering};
    use std::sync::{Arc, Mutex, MutexGuard};

    use daedalus_abi::testing::run_once;
    use daedalus_abi::{ForeignHandle, SharedForeign, Slot, SlotState, Slots, StepCx, StepEnd};
    use daedalus_abi::{foreign_interface, provide_foreign, provide_foreign_set};
    use daedalus_backend::Backend;
    use daedalus_dmabuf::{DmaBufInterface, DmaBufMemory, DmaBufTable};
    use daedalus_types::{SpaceIndex, TypeIndex, TypeKey};

    foreign_interface! {
        /// What a frame producer's own interface would be.
        pub interface FrameFace("test:frame", version = 1);
        pub struct FrameTable {
            pub width: extern "C" fn(*const c_void) -> u32,
        }
    }

    const KEY: &str = "test.frame";

    /// The descriptor the tables lend: one value at a time, so a static (the tests may not read
    /// through the value's pointer, which takes `unsafe`).
    static FD: AtomicI32 = AtomicI32::new(-1);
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
        64
    }
    extern "C" fn writable(_: *const c_void) -> bool {
        false
    }

    static FRAME: FrameTable = FrameTable { width };
    static DMABUF: DmaBufTable = DmaBufTable {
        fd,
        offset,
        len,
        read_only: writable,
    };

    /// A frame whose handle offers its own interface and a dma-buf.
    struct Frame(#[allow(dead_code)] OwnedFd);
    provide_foreign_set!(Frame: [FrameFace = &FRAME, DmaBufInterface = &DMABUF]);

    /// A frame whose handle offers its own interface only.
    struct Bare;
    provide_foreign!(Bare: FrameFace = &FRAME);

    fn frame() -> Arc<Frame> {
        let fd = OwnedFd::from(std::fs::File::open("/dev/null").expect("opens"));
        FD.store(fd.as_raw_fd(), Ordering::SeqCst);
        Arc::new(Frame(fd))
    }

    /// Runs move `id` of the foreign type on `handle`, and gives how it ended, its reason, and
    /// the two cells' records (0 for none).
    fn moved(id: &str, handle: ForeignHandle) -> (StepEnd, String, [usize; 2], u32) {
        let memory = DmaBufMemory::new().with_foreign(TypeKey::new(KEY));
        let transfers = memory.transfers();
        let transfer = transfers.iter().find(|one| one.id == id).expect("listed");
        let mut step = (transfer.make)(&super::cx()).expect("a step");
        let mut cells = [Slot::EMPTY, Slot::EMPTY];
        daedalus_runner::put_foreign(
            &mut cells[0],
            TypeIndex(0),
            SpaceIndex(0),
            SharedForeign::new(handle),
        );
        let mut cx = StepCx::new();
        let end = run_once(&mut step, &mut Slots::of(&mut cells), &mut cx);
        let reason = cx.reason().to_owned();
        let records = [
            match cells[0].state == SlotState::Full as u32 {
                true => cells[0].cap,
                false => 0,
            },
            match cells[1].state == SlotState::Full as u32 {
                true => cells[1].cap,
                false => 0,
            },
        ];
        let owner = cells[1].owner;
        for cell in &mut cells {
            drop(daedalus_runner::take_foreign(cell));
        }
        daedalus_abi::testing::release(step);
        (end, reason, records, owner)
    }

    #[test]
    fn a_foreign_types_moves_are_listed_by_its_key() {
        let memory = DmaBufMemory::new()
            .with_foreign(TypeKey::new(KEY))
            .with_foreign(TypeKey::new(KEY));
        let ids: Vec<&str> = memory.transfers().iter().map(|one| one.id).collect();
        assert_eq!(
            ids,
            ["dmabuf.to_host:test.frame", "dmabuf.from_host:test.frame"]
        );
    }

    #[test]
    fn a_foreign_value_moves_into_the_space_and_out_as_it_is() {
        let _one = one();
        let frame = frame();
        for id in ["dmabuf.from_host:test.frame", "dmabuf.to_host:test.frame"] {
            let handle = ForeignHandle::from_arc_set(Arc::clone(&frame));
            let (end, reason, [input, output], owner) = moved(id, handle);
            assert!(matches!(end, StepEnd::Done), "{id}: {reason}");
            assert_eq!(input, 0, "{id}: the input's count moved");
            assert_ne!(output, 0, "{id}: the output holds it");
            assert_eq!(owner, daedalus_abi::OWNER_FOREIGN, "{id}: as the handle");
            assert_eq!(Arc::strong_count(&frame), 1, "{id}: let go once");
        }
    }

    #[test]
    fn a_foreign_value_that_lends_no_dmabuf_leaves_the_space_and_is_refused_on_the_way_in() {
        let _one = one();
        let bare = Arc::new(Bare);
        let handle = ForeignHandle::from_arc::<Bare, FrameFace>(Arc::clone(&bare));
        let (end, reason, ..) = moved("dmabuf.from_host:test.frame", handle);
        assert!(matches!(end, StepEnd::Fault), "{reason}");
        assert!(
            reason.contains("daedalus:dmabuf") && reason.contains("`test:frame` v1"),
            "named: {reason}"
        );
        let handle = ForeignHandle::from_arc::<Bare, FrameFace>(Arc::clone(&bare));
        let (end, reason, ..) = moved("dmabuf.to_host:test.frame", handle);
        assert!(
            matches!(end, StepEnd::Done),
            "out of the space needs none: {reason}"
        );
        assert_eq!(Arc::strong_count(&bare), 1, "let go once");
    }

    #[test]
    fn a_handle_whose_descriptor_is_negative_lends_no_dmabuf() {
        let _one = one();
        let frame = frame();
        let handle = ForeignHandle::from_arc_set(Arc::clone(&frame));
        FD.store(-1, Ordering::SeqCst);
        assert!(
            daedalus_dmabuf::lent_dmabuf(&handle).is_none(),
            "no descriptor, no dma-buf"
        );
        let (end, reason, ..) = moved("dmabuf.from_host:test.frame", handle);
        assert!(
            matches!(end, StepEnd::Fault),
            "refused on the way in: {reason}"
        );
        assert_eq!(Arc::strong_count(&frame), 1, "let go once");
    }
}
