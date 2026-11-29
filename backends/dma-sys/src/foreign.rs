//! A dma-buf a value held by a foreign handle offers: the `daedalus:dmabuf` interface.
//!
//! The interface's contract, which every table for it promises: for a live value, `fd` gives a
//! descriptor of the value's dma-buf that stays open for as long as the value does, and the same
//! descriptor every time. The descriptor is lent, never given: no reader closes it, and offering
//! it makes no `dup`. A reader that keeps it past the value dups it itself. `offset` and `len`
//! say where the value's bytes are in the buffer, and `read_only` whether the descriptor allows
//! only reading, so that no reader writes through it.

use std::ffi::c_void;
use std::os::fd::BorrowedFd;

use daedalus_abi::ForeignHandle;

daedalus_abi::foreign_interface! {
    /// A value's dma-buf, lent by its handle. See the module for the contract.
    pub interface DmaBufInterface("daedalus:dmabuf", version = 1);
    pub struct DmaBufTable {
        pub fd: extern "C" fn(*const c_void) -> i32,
        pub offset: extern "C" fn(*const c_void) -> u64,
        pub len: extern "C" fn(*const c_void) -> u64,
        pub read_only: extern "C" fn(*const c_void) -> bool,
    }
}

/// The dma-buf a foreign value lends, for as long as the handle it was read from is borrowed.
#[derive(Clone, Copy, Debug)]
pub struct LentDmaBuf<'a> {
    pub fd: BorrowedFd<'a>,
    /// Where the value's bytes start in the buffer.
    pub offset: u64,
    /// How many bytes the value has there.
    pub len: u64,
    /// The descriptor allows only reading: nothing may write through it.
    pub read_only: bool,
}

/// The dma-buf `handle`'s value lends, when the handle offers `daedalus:dmabuf` (as its own
/// interface or in a set). `None` for one that doesn't, or whose descriptor is negative.
pub fn lent_dmabuf(handle: &ForeignHandle) -> Option<LentDmaBuf<'_>> {
    let view = handle.view::<DmaBufInterface>().ok()?;
    let table = view.vtable();
    let raw = (table.fd)(view.data());
    if raw < 0 {
        return None;
    }
    // SAFETY: the `daedalus:dmabuf` contract (above): a table's `fd` gives a descriptor that stays
    // open for as long as the value does, and the handle borrowed for `'_` holds a reference to
    // the value, so the descriptor is open for the borrow.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) };
    Some(LentDmaBuf {
        fd,
        offset: (table.offset)(view.data()),
        len: (table.len)(view.data()),
        read_only: (table.read_only)(view.data()),
    })
}
