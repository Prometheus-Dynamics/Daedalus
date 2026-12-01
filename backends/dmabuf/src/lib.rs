//! The dma-buf memory space: a place a value can be.
//!
//! A value here is bytes in a dma-buf. This crate knows where they are and how many there are,
//! and nothing else: not what they mean, how they are laid out or who made them. Whoever makes a
//! value answers for its contents being readable by whatever is given it.
//!
//! The space is only a location. A type's owner says its values are dma-bufs by implementing
//! [`DmaBufBacked`], and registers the type with [`DmaBufMemory::with`], which lists the moves
//! between this space and the host for that type. Neither move copies or touches the bytes. A
//! backend that can take a dma-buf in place lists its own move out of this space: the wgpu
//! backend's `with_dmabuf::<T>()` imports one into a device buffer.
//!
//! A type held by a foreign handle is listed by its key instead ([`DmaBufMemory::with_foreign`]),
//! and its values are read through the memory its handle lends ([`lent_memory`]): a dma-buf
//! (`daedalus:dmabuf`), or host bytes (`daedalus:bytes`) for a value in no dma-buf. The handle
//! crosses as it is: one count moves, nothing is copied.

#![forbid(unsafe_code)]

/// The id of the dma-buf memory space.
pub const SPACE: &str = "dmabuf";

/// The id of the host's memory space, where a CPU node's values are.
pub const HOST_SPACE: &str = "cpu.host";

#[cfg(target_os = "linux")]
mod space;

/// The memory a value held by a foreign handle lends: the `daedalus:dmabuf` and `daedalus:bytes`
/// interfaces, and their one reader each. Declared in `daedalus-dma-sys`, which holds the borrows.
#[cfg(target_os = "linux")]
pub use daedalus_dma_sys::{
    BadDescriptor, BytesInterface, BytesTable, DmaBufInterface, DmaBufTable, LentDmaBuf,
    LentMemory, NO_DMABUF, NotLent, bytes_ptr, lent_bytes, lent_dmabuf, lent_memory,
};
#[cfg(target_os = "linux")]
pub use space::{DmaBufBacked, DmaBufMemory, from_host_id, to_host_id};
