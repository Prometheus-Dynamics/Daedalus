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

/// Planes a `styx:frame` v2 entry carries at most.
pub const STYX_MAX_PLANES: usize = 3;

/// One plane of a `styx:frame` v2 foreign handle.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FramePlaneC {
    pub offset: u64,
    pub stride: u64,
    pub len: u64,
}

/// Header of a `styx:frame` v2 foreign handle: dimensions, little-endian FourCC, and planes.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameEntryC {
    pub id: u64,
    pub timestamp_ns: u64,
    pub generation: u64,
    pub fourcc: u32,
    pub width: u32,
    pub height: u32,
    pub planes: u32,
    pub plane: [FramePlaneC; STYX_MAX_PLANES],
}

/// Buffer descriptor of a `styx:frame` v2 foreign handle.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameBufferC {
    pub fd: i32,
    pub kind: u32,
    pub read_only: u32,
    pub reserved: u32,
    pub offset: u64,
    pub len: u64,
    pub import_len: u64,
}

daedalus_abi::foreign_interface! {
    /// Foreign interface `styx:frame` v2 (exact ABI signature for cross-build reads).
    pub interface StyxFrameInterface("styx:frame", version = 2);
    pub struct StyxFrameTable {
        pub entry: unsafe extern "C" fn(*const c_void, *mut FrameEntryC),
        pub buffer: unsafe extern "C" fn(*const c_void, *mut FrameBufferC),
        pub bytes: unsafe extern "C" fn(*const c_void, *mut u64) -> *const u8,
        pub meta: unsafe extern "C" fn(*const c_void, *mut u8, u64) -> u64,
    }
}

/// A borrowed read view of a `styx:frame` v2 foreign handle's header and mapped CPU bytes.
#[derive(Clone, Copy, Debug)]
pub struct StyxFrameView<'a> {
    pub entry: FrameEntryC,
    pub bytes: &'a [u8],
}

/// Reads a `styx:frame` v2 foreign handle's header and CPU-mapped bytes, when available.
pub fn read_styx_frame(handle: &ForeignHandle) -> Option<StyxFrameView<'_>> {
    let view = handle.view::<StyxFrameInterface>().ok()?;
    let table = view.vtable();
    let mut entry = FrameEntryC::default();
    // SAFETY: `view` verified the handle offers `styx:frame` v2 and keeps the value alive for
    // `'_`; `entry` is a valid aligned `FrameEntryC` writable for the duration of the call.
    unsafe { (table.entry)(view.data(), &raw mut entry) };
    let mut len = 0u64;
    // SAFETY: `view.data()` is the handle's live value and `len` is a valid writable `u64`.
    let ptr = unsafe { (table.bytes)(view.data(), &raw mut len) };
    let bytes = if !ptr.is_null() {
        let byte_len = usize::try_from(len).ok()?;
        if byte_len > isize::MAX as usize {
            return None;
        }
        // SAFETY: the `styx:frame` v2 contract guarantees `ptr` points to `byte_len` immutable
        // mapped bytes valid for the lifetime of the borrowed handle `'_`.
        unsafe { std::slice::from_raw_parts(ptr, byte_len) }
    } else {
        lent_bytes(handle)?
    };
    Some(StyxFrameView { entry, bytes })
}

#[cfg(test)]
mod styx_frame_tests {
    use super::*;
    use std::mem::{align_of, offset_of, size_of};
    use std::sync::Arc;

    #[test]
    fn styx_frame_c_layout_is_pinned() {
        assert_eq!(size_of::<FramePlaneC>(), 24);
        assert_eq!(align_of::<FramePlaneC>(), 8);
        assert_eq!(size_of::<FrameEntryC>(), 112);
        assert_eq!(align_of::<FrameEntryC>(), 8);
        assert_eq!(offset_of!(FrameEntryC, fourcc), 24);
        assert_eq!(offset_of!(FrameEntryC, width), 28);
        assert_eq!(offset_of!(FrameEntryC, height), 32);
        assert_eq!(offset_of!(FrameEntryC, planes), 36);
        assert_eq!(offset_of!(FrameEntryC, plane), 40);
        assert_eq!(size_of::<FrameBufferC>(), 40);
        assert_eq!(align_of::<FrameBufferC>(), 8);
    }

    struct MockFrame {
        entry: FrameEntryC,
        data: Vec<u8>,
    }

    // SAFETY: vtable entry for `MockFrame` handles; called with a live `MockFrame` and valid `out`.
    unsafe extern "C" fn mock_entry(data: *const c_void, out: *mut FrameEntryC) {
        // SAFETY: called only by `MockFrame` handles with a valid `out`.
        let frame = unsafe { &*data.cast::<MockFrame>() };
        // SAFETY: `out` is non-null and writable per `styx:frame` v2 contract.
        unsafe { out.write(frame.entry) };
    }

    // SAFETY: vtable entry for `MockFrame` handles; writes a default host buffer descriptor.
    unsafe extern "C" fn mock_buffer(_: *const c_void, out: *mut FrameBufferC) {
        // SAFETY: `out` is non-null and writable per `styx:frame` v2 contract.
        unsafe {
            out.write(FrameBufferC {
                fd: -1,
                ..FrameBufferC::default()
            });
        }
    }

    // SAFETY: vtable entry for `MockFrame` handles; returns a pointer to the owned bytes.
    unsafe extern "C" fn mock_bytes(data: *const c_void, len: *mut u64) -> *const u8 {
        // SAFETY: called only by `MockFrame` handles with a valid `len`.
        let frame = unsafe { &*data.cast::<MockFrame>() };
        if !len.is_null() {
            // SAFETY: `len` is non-null and writable.
            unsafe { len.write(frame.data.len() as u64) };
        }
        frame.data.as_ptr()
    }

    // SAFETY: vtable entry for `MockFrame` handles; reports no metadata bytes.
    unsafe extern "C" fn mock_meta(_: *const c_void, _: *mut u8, _: u64) -> u64 {
        0
    }

    static MOCK_TABLE: StyxFrameTable = StyxFrameTable {
        entry: mock_entry,
        buffer: mock_buffer,
        bytes: mock_bytes,
        meta: mock_meta,
    };

    daedalus_abi::provide_foreign!(MockFrame: StyxFrameInterface = &MOCK_TABLE);

    #[test]
    fn reads_styx_frame_v2_handle() {
        let mut entry = FrameEntryC {
            id: 7,
            timestamp_ns: 1234,
            generation: 1,
            fourcc: u32::from_le_bytes(*b"RG24"),
            width: 2,
            height: 2,
            planes: 1,
            plane: [FramePlaneC::default(); STYX_MAX_PLANES],
        };
        entry.plane[0] = FramePlaneC {
            offset: 0,
            stride: 6,
            len: 12,
        };
        let frame = Arc::new(MockFrame {
            entry,
            data: vec![255, 0, 0, 0, 255, 0, 0, 0, 255, 255, 255, 255],
        });
        let handle = ForeignHandle::from_arc::<MockFrame, StyxFrameInterface>(frame);
        let view = read_styx_frame(&handle).expect("reads styx:frame v2");
        assert_eq!(view.entry.width, 2);
        assert_eq!(view.entry.height, 2);
        assert_eq!(view.entry.fourcc, u32::from_le_bytes(*b"RG24"));
        assert_eq!(view.bytes.len(), 12);
    }
}
