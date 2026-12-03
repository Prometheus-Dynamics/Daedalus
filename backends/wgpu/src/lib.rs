//! The wgpu backend. See the README for the rules it keeps.

#![forbid(unsafe_code)]

mod adapter;
mod backend;
mod buffer;
mod caps;
mod context;
mod copy_limiter;
pub mod devices;
#[cfg(target_os = "linux")]
mod dmabuf_value;
mod driver;
#[cfg(target_os = "linux")]
mod explicit_sync;
#[cfg(all(test, target_os = "linux"))]
mod explicit_sync_tests;
mod fence;
#[cfg(test)]
mod fence_tests;
pub mod fragment;
pub mod handoff;
mod host_bytes;
mod import_state;
mod inflight;
mod lease;
mod loss;
mod mapped;
mod memory;
pub mod merge;
#[cfg(test)]
mod policy_tests;
mod pool;
mod profile;
#[cfg(target_os = "linux")]
mod raw;
mod readback;
#[cfg(all(test, target_os = "linux"))]
mod readonly_tests;
pub mod record;
mod region;
pub mod shader;
mod staging;
mod storage_pool;
mod texture;
mod timer;
mod transfer;
mod upload;
mod wait;
mod write_flush;

pub use adapter::{
    AdapterInfo, Api, Apis, Candidate, DEFAULT_KEPT_IMPORTS, DeviceKind, Options, is_software, rank,
};
pub use backend::{Handle, WgpuBackend};
pub use buffer::{Storage, StorageError};
pub use caps::{CapsRecord, ComputeCaps, ComputeFeatures, Need};
pub use context::OpenError;
#[cfg(target_os = "linux")]
pub use dmabuf_value::{DmaBufBacked, dma_heap_fd};
pub use driver::{DriverGuard, devices_created, driver_lock, driver_losses, with_driver_lock};
#[cfg(target_os = "linux")]
pub use explicit_sync::SyncStats;
pub use fence::Ticket;
pub use host_bytes::HostBytes;
pub use import_state::{DmaBufStatus, NoTrial, WhyCopied};
pub use lease::GpuLease;
pub use loss::{RETRY_CAP, RETRY_FIRST, retry_delay};
pub use mapped::MappedBytes;
pub use memory::{
    MemoryHints, SPACE_DEVICE, SPACE_DMA_HEAP, SPACE_HOST_CACHED, SPACE_HOST_MAPPED, SPACE_TEXTURE,
};
pub use pool::TempPoolLimits;
pub use profile::{DeviceProfile, Family, vendor_ids};
#[cfg(target_os = "linux")]
pub use raw::{
    Arg, Chain, RawBlock, RawError, RawGate, RawPlacement, RawSemaphore, raw_copy, raw_copy_after,
};
pub use staging::{StagingConfig, StagingStats};
pub use storage_pool::{StoragePool, StoragePoolStats};
pub use texture::{Format, Texture, TextureDesc, TextureError};
pub use timer::TimeSource;
pub use transfer::{
    HOST_SPACE, MAP, MAP_CACHED, MAP_HEAP, READBACK, READBACK_HEAP, TransferStats, UPLOAD,
    UPLOAD_MAPPED,
};
pub use wait::{DEFAULT_WAIT_TIMEOUT, WaitError};

#[cfg(test)]
#[global_allocator]
static ALLOC: daedalus_abi::counting::CountingAlloc = daedalus_abi::counting::CountingAlloc;
