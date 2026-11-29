//! The memory a value held by a foreign handle lends: a dma-buf (`daedalus:dmabuf`) or host bytes
//! (`daedalus:bytes`). Each has one safe reader here, and [`lent_memory`] picks between them.
//!
//! The contract of `daedalus:dmabuf`, which every table for it promises: for a live value, `fd`
//! gives a descriptor of the value's dma-buf that stays open for as long as the value does, and
//! the same descriptor every time. The descriptor is lent, never given: no reader closes it, and
//! offering it makes no `dup`. A reader that keeps it past the value dups it itself. `offset` and
//! `len` say where the value's bytes are in the buffer, and `read_only` whether the descriptor
//! allows only reading, so that no reader writes through it. A handle's interfaces are its
//! type's, so a value that is not in a dma-buf can still offer the interface: its `fd` gives -1,
//! which says it lends none. Any other negative descriptor is a broken table.
//!
//! The contract of `daedalus:bytes`: for a live value, `ptr` gives where the value's bytes are
//! and writes how many there are to its second argument. They stay there, unchanged, for as long
//! as the value does: they are lent to read, and nothing writes them while it lives. A null
//! pointer says the value lends none.

use std::ffi::c_void;
use std::fmt;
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

daedalus_abi::foreign_interface! {
    /// A value's bytes in host memory, lent to read by its handle. See the module for the
    /// contract.
    pub interface BytesInterface("daedalus:bytes", version = 1);
    pub struct BytesTable {
        pub ptr: extern "C" fn(*const c_void, *mut usize) -> *const u8,
    }
}

/// The descriptor a table gives for a value that is in no dma-buf.
pub const NO_DMABUF: i32 = -1;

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

/// A `daedalus:dmabuf` table gave a negative descriptor other than [`NO_DMABUF`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BadDescriptor(pub i32);

impl fmt::Display for BadDescriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "`daedalus:dmabuf` gave descriptor {} (only -1, which says no dma-buf, may be negative)",
            self.0
        )
    }
}

/// The dma-buf `handle`'s value lends: `None` when the handle doesn't offer `daedalus:dmabuf`
/// (as its own interface or in a set) or its descriptor is [`NO_DMABUF`].
pub fn lent_dmabuf(handle: &ForeignHandle) -> Result<Option<LentDmaBuf<'_>>, BadDescriptor> {
    let Ok(view) = handle.view::<DmaBufInterface>() else {
        return Ok(None);
    };
    let table = view.vtable();
    let raw = (table.fd)(view.data());
    if raw == NO_DMABUF {
        return Ok(None);
    }
    if raw < 0 {
        return Err(BadDescriptor(raw));
    }
    // SAFETY: the `daedalus:dmabuf` contract (above): a table's `fd` gives a descriptor that stays
    // open for as long as the value does, and the handle borrowed for `'_` holds a reference to
    // the value, so the descriptor is open for the borrow.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) };
    Ok(Some(LentDmaBuf {
        fd,
        offset: (table.offset)(view.data()),
        len: (table.len)(view.data()),
        read_only: (table.read_only)(view.data()),
    }))
}

/// The bytes `handle`'s value lends to read: `None` when the handle doesn't offer
/// `daedalus:bytes`, or its value lends none.
pub fn lent_bytes(handle: &ForeignHandle) -> Option<&[u8]> {
    let view = handle.view::<BytesInterface>().ok()?;
    let mut len = 0usize;
    let ptr = (view.vtable().ptr)(view.data(), &raw mut len);
    if ptr.is_null() || len > isize::MAX as usize {
        return None;
    }
    // SAFETY: the `daedalus:bytes` contract (above): `ptr` gives `len` bytes that stay there,
    // unchanged, for as long as the value does, and the handle borrowed for `'_` holds a
    // reference to the value.
    Some(unsafe { std::slice::from_raw_parts(ptr, len) })
}

/// What a foreign value lends: its dma-buf where it is in one, else its bytes.
#[derive(Clone, Copy, Debug)]
pub enum LentMemory<'a> {
    DmaBuf(LentDmaBuf<'a>),
    Bytes(&'a [u8]),
}

/// Why a foreign value lends no memory to read. Its words fit a step's fault reason, with room for
/// what the step was doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotLent {
    /// Its `daedalus:dmabuf` gave a broken descriptor.
    Bad(BadDescriptor),
    /// It lends neither: the handle's own interface, by key and version.
    Neither { key: String, version: u32 },
}

impl fmt::Display for NotLent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotLent::Bad(bad) => bad.fmt(f),
            NotLent::Neither { key, version } => write!(
                f,
                "`{key}` v{version} lends neither `daedalus:dmabuf` nor `daedalus:bytes`"
            ),
        }
    }
}

/// The memory `handle`'s value lends: its dma-buf, or, where it lends none, its bytes. A broken
/// descriptor is refused whatever else the handle offers.
pub fn lent_memory(handle: &ForeignHandle) -> Result<LentMemory<'_>, NotLent> {
    if let Some(dmabuf) = lent_dmabuf(handle).map_err(NotLent::Bad)? {
        return Ok(LentMemory::DmaBuf(dmabuf));
    }
    lent_bytes(handle)
        .map(LentMemory::Bytes)
        .ok_or_else(|| NotLent::Neither {
            key: handle.interface().key().to_owned(),
            version: handle.interface().version,
        })
}

/// Writes a `daedalus:bytes` table's `ptr` function for a value of type `$owner`, from a function
/// of a `&$owner` that gives its bytes: `bytes_ptr!(frame_bytes: Frame => |frame: &Frame|
/// frame.bytes())`. The function is for a table of `$owner`'s handles only.
#[macro_export]
macro_rules! bytes_ptr {
    ($name:ident : $owner:ty => $bytes:expr) => {
        extern "C" fn $name(data: *const ::core::ffi::c_void, len: *mut usize) -> *const u8 {
            // SAFETY: a table of `$owner`'s handles is called with its live value, and with
            // somewhere to write the length (`lent_bytes` gives its own).
            let value: &$owner = unsafe { &*data.cast::<$owner>() };
            // The function's signature, for the closure's lifetimes to be inferred from.
            fn lend<'a>(value: &'a $owner, bytes: impl FnOnce(&'a $owner) -> &'a [u8]) -> &'a [u8] {
                bytes(value)
            }
            let bytes = lend(value, $bytes);
            if !len.is_null() {
                // SAFETY: as above.
                unsafe { len.write(bytes.len()) };
            }
            bytes.as_ptr()
        }
    };
}
