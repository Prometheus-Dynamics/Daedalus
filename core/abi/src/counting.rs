//! A counting allocator for tests that prove a path allocates nothing. It lives here because
//! other crates forbid `unsafe`, and a global allocator can't be written without it.

#![cfg(feature = "count-alloc")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// Install with `#[global_allocator]`. Counts per thread, so parallel tests don't disturb it.
pub struct CountingAlloc;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn count() {
    // During thread teardown the counter may be gone, and nothing is counting then.
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

// SAFETY: forwards every call to `System` unchanged and only adds a counter.
unsafe impl GlobalAlloc for CountingAlloc {
    // SAFETY: the caller's contract is passed straight through.
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the caller's contract is passed straight through.
        unsafe { System.alloc(layout) }
    }

    // SAFETY: the caller's contract is passed straight through.
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract is passed straight through.
        unsafe { System.dealloc(ptr, layout) }
    }

    // SAFETY: the caller's contract is passed straight through.
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        // SAFETY: the caller's contract is passed straight through.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Runs `body` and returns its result with how many allocations this thread made.
pub fn counted<R>(body: impl FnOnce() -> R) -> (R, usize) {
    let before = ALLOCATIONS.with(Cell::get);
    let out = body();
    (out, ALLOCATIONS.with(Cell::get) - before)
}

/// A heap of this build's own, for tests that prove memory goes back to the build that made it.
///
/// Every block carries this build's mark just before it. A block freed here with another build's
/// mark is counted as a foreign free, and still freed: both builds lay a block out the same way
/// over `System`. A plugin and its host each install one, as two builds each have their own
/// statics, so a free across the boundary shows in the freeing build's [`foreign_frees`], and in
/// the making build's [`blocks_out`], which never comes back down.
pub struct OwnHeap;

/// What this build's blocks are marked with: the address of a static only this build has.
static MARK: u8 = 0;
/// Blocks of another build freed here.
static FOREIGN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Blocks this build made that no build has freed yet.
static OUT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Room before a block for its mark and its offset, and the least alignment a block gets.
const HEAD: usize = 16;

fn mark() -> usize {
    core::ptr::addr_of!(MARK).addr()
}

/// The `System` layout of a block of `layout`, and how far into it the block starts.
fn outer(layout: Layout) -> Option<(Layout, usize)> {
    let align = layout.align().max(HEAD);
    let pad = HEAD.max(align);
    let size = layout.size().checked_add(pad)?;
    Some((Layout::from_size_align(size, align).ok()?, pad))
}

/// How many blocks of another build this build has freed.
pub fn foreign_frees() -> usize {
    FOREIGN.load(std::sync::atomic::Ordering::SeqCst)
}

/// How many blocks this build made that no build has freed here.
pub fn blocks_out() -> usize {
    OUT.load(std::sync::atomic::Ordering::SeqCst)
}

// SAFETY: every block is a `System` block of a larger layout, with the mark and the offset in the
// `HEAD` bytes before the pointer handed out, which stays aligned to the caller's alignment.
unsafe impl GlobalAlloc for OwnHeap {
    // SAFETY: the caller's contract is passed through, with the room the head needs added.
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let Some((outer, pad)) = outer(layout) else {
            return core::ptr::null_mut();
        };
        // SAFETY: `outer` has a non-zero size: it holds at least the head.
        let base = unsafe { System.alloc(outer) };
        if base.is_null() {
            return base;
        }
        // SAFETY: `pad` is within the block, and the head's two words are the `HEAD` bytes before
        // it, aligned to 16, which is at least a word's alignment.
        unsafe {
            let block = base.add(pad);
            let head = block.sub(HEAD).cast::<usize>();
            head.write(mark());
            head.add(1).write(pad);
            OUT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            block
        }
    }

    // SAFETY: `ptr` came from `alloc` of an `OwnHeap` in this build or another, with `layout`.
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: as the caller promises, the head is the `HEAD` bytes before `ptr`.
        let (made_by, pad) = unsafe {
            let head = ptr.sub(HEAD).cast::<usize>();
            (head.read(), head.add(1).read())
        };
        if made_by == mark() {
            OUT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        } else {
            FOREIGN.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let Some((outer, _)) = outer(layout) else {
            return;
        };
        // SAFETY: the block starts `pad` bytes before `ptr`, and was made with `outer`.
        unsafe { System.dealloc(ptr.sub(pad), outer) }
    }

    // SAFETY: the caller's contract is passed through: a new block, the bytes copied, the old freed.
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let Ok(new) = Layout::from_size_align(new_size, layout.align()) else {
            return core::ptr::null_mut();
        };
        // SAFETY: as the caller promises, `new` has a non-zero size.
        let moved = unsafe { self.alloc(new) };
        if !moved.is_null() {
            // SAFETY: both blocks hold at least the smaller size, and they are distinct.
            unsafe {
                core::ptr::copy_nonoverlapping(ptr, moved, layout.size().min(new_size));
                self.dealloc(ptr, layout);
            }
        }
        moved
    }
}
