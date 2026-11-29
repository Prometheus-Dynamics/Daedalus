//! A type whose values are a dma-buf, as far as a device is concerned.
//!
//! A dma-buf the device can import is used in place: nothing is copied, and the device reads the
//! memory the exporter wrote. [`DmaBufBacked`] says that a type's values are one, once, and
//! [`WgpuBackend::with_dmabuf`] lists the type's move onto the device. On a device that imports
//! that kind of dma-buf the move is an import; on one that refuses it, it is costed as the copy
//! its step then makes, from the dma-buf through a read-only mapping, unless the type has a byte
//! upload of its own ([`HostBytes`](crate::HostBytes)), which then copies it. So a dma-buf type
//! needs nothing else to reach any device. Whoever hands a dma-buf over answers for its contents
//! being readable by a device.
//!
//! The value comes from the host's memory, or from the dma-buf space of `daedalus-dmabuf`, which
//! is where a node that declares its output a dma-buf puts it.

use std::marker::PhantomData;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;

use daedalus_abi::{OwnedStep, Slots, Step, StepCx, StepEnd};
use daedalus_backend::{CompileCx, Refusal, Transfer, TransferCost};
pub use daedalus_dmabuf::DmaBufBacked;
use daedalus_runner::{UNSTAMPED, put_typed, share_typed, typed_view};

use crate::backend::WgpuBackend;
use crate::buffer::Storage;
use crate::context::Context;
use crate::handoff::on_device;
use crate::memory::SPACE_DEVICE;
use crate::transfer::{HOST_SPACE, intern};

/// One import: the dma-buf, where the bytes start in it, how many there are, and the buffer.
type Kept = (daedalus_dma_sys::Identity, u64, u64, Arc<Storage>);

fn fault(cx: &mut StepCx, reason: &str) -> StepEnd {
    cx.fault(None, reason);
    StepEnd::Fault
}

/// Imports the dma-buf of the `T` in its input cell into device memory, and hands the device
/// buffer on. Nothing is copied: the buffer is the dma-buf.
struct ImportStep<T> {
    /// The device, by its slot: 0 for the default, or a named device's place.
    slot: usize,
    /// The buffers this step has imported, by which dma-buf they are and where in it. A producer
    /// cycles through a few buffers, so the next time one comes round it is found here and
    /// nothing is imported again: the device buffer is the same memory, with whatever the
    /// producer has written since. Past the device's
    /// [`kept_imports`](crate::Options::kept_imports) the one imported longest ago is let go:
    /// whoever still holds its buffer keeps it, and its value is imported again when it next
    /// comes, beside the first import. A device counts the imports of one dma-buf, so two of
    /// the same memory are sound.
    kept: Vec<Kept>,
    of: PhantomData<fn() -> T>,
}

impl<T: DmaBufBacked> OwnedStep for ImportStep<T> {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        let Some(input) = slots.cell(0) else {
            return fault(cx, "an import has no input");
        };
        let Some(value) = typed_view::<T>(input) else {
            return fault(cx, "an import was given a value that is not a dma-buf");
        };
        let Ok(context) = crate::devices::context(self.slot) else {
            return fault(cx, "an import has no device to go to");
        };
        let Some((dmabuf, want)) = value.dmabuf() else {
            // Nothing to import: a value made where no dma-heap opens is bytes only. It is
            // copied from them, as the upload planned for a device that can't import would.
            let Some(bytes) = value.bytes() else {
                return fault(
                    cx,
                    "an import was given a value with no dma-buf and no bytes",
                );
            };
            let storage = match upload_bytes(&context, bytes) {
                Ok(storage) => storage,
                Err(error) => return fault(cx, &format!("a value couldn't be copied: {error}")),
            };
            let Some(out) = slots.cell(1) else {
                return fault(cx, "an import has no output");
            };
            put_typed(out, UNSTAMPED.0, UNSTAMPED.1, storage);
            return StepEnd::Done;
        };
        let lent = Lent {
            fd: dmabuf,
            offset: value.offset(),
            want,
            read_only: T::READ_ONLY,
            owner: share_typed(input),
        };
        let storage = match import_lent(&mut self.kept, &context, lent) {
            Ok(storage) => storage,
            Err(reason) => return fault(cx, &reason),
        };
        let Some(out) = slots.cell(1) else {
            return fault(cx, "an import has no output");
        };
        put_typed(out, UNSTAMPED.0, UNSTAMPED.1, storage);
        StepEnd::Done
    }
}

/// One value's dma-buf, as an import takes it: where the bytes are, whether its descriptor only
/// allows reading, and what keeps the value alive while the device uses its memory.
struct Lent<'a> {
    fd: BorrowedFd<'a>,
    offset: u64,
    want: u64,
    read_only: bool,
    owner: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

/// The device buffer for a value's dma-buf: imported in place where the device takes this kind
/// of descriptor (or nothing has tried yet), found again when this step imported it before, and
/// copied otherwise. The descriptor is the value's, lent: the import dups its own, since the
/// device takes over the one it imports.
fn import_lent(
    kept: &mut Vec<Kept>,
    context: &Arc<Context>,
    lent: Lent<'_>,
) -> Result<Arc<Storage>, String> {
    let Lent {
        fd: dmabuf,
        offset,
        want,
        read_only,
        owner,
    } = lent;
    let (Ok(fd), Ok(own)) = (dmabuf.try_clone_to_owned(), dmabuf.try_clone_to_owned()) else {
        return Err("an import couldn't take the value's dma-buf".to_string());
    };
    // In place where the device takes this kind of fd, or where nothing has tried yet: then
    // this value is the trial. A value the device refuses is copied, not faulted, and a refusal
    // that is the device's is remembered, so the next plan takes the copy.
    let mut storage = None;
    // A buffer this step imported before is the same memory now: nothing to do again. One from
    // a device that has since been lost is no use, and is forgotten.
    let which = daedalus_dma_sys::DmaBufRef::from_fd(dmabuf).identity().ok();
    kept.retain(|(_, _, _, held)| Arc::ptr_eq(&held.context, context));
    if let Some(which) = which
        && let Some((_, _, _, held)) = kept
            .iter()
            .find(|(id, at, len, _)| (*id, *at, *len) == (which, offset, want))
    {
        storage = Some(Arc::clone(held));
    }
    if storage.is_none() && context.imports.may(read_only) {
        match import_bytes(context, fd, offset, want) {
            Ok(imported) => {
                context.imports.set(read_only, true);
                if let Some(which) = which
                    && context.kept_imports > 0
                {
                    while kept.len() >= context.kept_imports {
                        kept.remove(0);
                    }
                    kept.push((which, offset, want, Arc::clone(&imported)));
                }
                storage = Some(imported);
            }
            Err(Refused::Value(_)) => {}
            Err(Refused::Device(_)) => context.imports.set(read_only, false),
        }
    }
    match storage {
        // In place: this value's own buffer over the import, which carries the dma-buf and the
        // value's owner, so each submit that uses it attaches its fence and keeps the owner
        // until it is done. What the producer still has pending is waited for first.
        Some(imported) => {
            let own = daedalus_dma_sys::DmaBuf::from_fd(own);
            crate::explicit_sync::before_first_use(context, &own);
            let external = crate::explicit_sync::External::new(own, read_only, owner, context);
            Ok(Arc::new(Storage::of_value(&imported, external)))
        }
        None => copy_bytes(context, dmabuf, offset, want)
            .map_err(|error| format!("a dma-buf couldn't be copied: {error}")),
    }
}

/// Imports the dma-buf a value held by a foreign handle lends (`daedalus:dmabuf`), as
/// [`ImportStep`] does a typed one's, and copies the bytes of one in no dma-buf
/// (`daedalus:bytes`). The import holds a count on the value for as long as the
/// device uses its memory. `READ_ONLY` is the type's promise; a value whose descriptor only
/// allows reading is imported as one, whatever its type says.
struct ForeignImportStep<const READ_ONLY: bool> {
    slot: usize,
    kept: Vec<Kept>,
}

impl<const READ_ONLY: bool> OwnedStep for ForeignImportStep<READ_ONLY> {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        let Some(input) = slots.cell(0) else {
            return fault(cx, "an import has no input");
        };
        let Some(handle) = daedalus_abi::input_foreign(input) else {
            return fault(cx, "an import was given a value with no foreign handle");
        };
        let lent = match daedalus_dmabuf::lent_memory(handle) {
            Ok(lent) => lent,
            Err(not) => return fault(cx, &format!("can't import: {not}")),
        };
        let Ok(context) = crate::devices::context(self.slot) else {
            return fault(cx, "an import has no device to go to");
        };
        let lent = match lent {
            daedalus_dmabuf::LentMemory::DmaBuf(lent) => lent,
            // In no dma-buf: copied from its bytes, as a typed value with none is.
            daedalus_dmabuf::LentMemory::Bytes(bytes) => {
                let storage = match upload_bytes(&context, bytes) {
                    Ok(storage) => storage,
                    Err(error) => {
                        return fault(cx, &format!("a value couldn't be copied: {error}"));
                    }
                };
                let Some(out) = slots.cell(1) else {
                    return fault(cx, "an import has no output");
                };
                put_typed(out, UNSTAMPED.0, UNSTAMPED.1, storage);
                return StepEnd::Done;
            }
        };
        let owner = daedalus_abi::retain_foreign(input)
            .map(|shared| Arc::new(shared) as Arc<dyn std::any::Any + Send + Sync>);
        let lent = Lent {
            fd: lent.fd,
            offset: lent.offset,
            want: lent.len,
            read_only: READ_ONLY || lent.read_only,
            owner,
        };
        let storage = match import_lent(&mut self.kept, &context, lent) {
            Ok(storage) => storage,
            Err(reason) => return fault(cx, &reason),
        };
        let Some(out) = slots.cell(1) else {
            return fault(cx, "an import has no output");
        };
        put_typed(out, UNSTAMPED.0, UNSTAMPED.1, storage);
        StepEnd::Done
    }
}

/// The first `want` bytes of the dma-buf `fd` as a device buffer, with nothing copied. Refused when
/// the device can't import a dma-buf, or needs more memory behind a buffer of `want` bytes than the
/// dma-buf has.
pub(crate) fn import_bytes(
    context: &Arc<Context>,
    fd: OwnedFd,
    offset: u64,
    want: u64,
) -> Result<Arc<Storage>, Refused> {
    use daedalus_vk_sys::Error;
    use daedalus_vk_sys::memory::{dma_buf_bytes_needed, import_dma_buf_at};
    let device = |error: Error| match error {
        Error::NoDmaBufImport | Error::NotVulkan => {
            Refused::Device("this device can't import a dma-buf".to_string())
        }
        // The size asked for is the value's, not the device's fault.
        Error::Range | Error::TooSmall { .. } | Error::Offset { .. } => {
            Refused::Value(error.to_string())
        }
        other => Refused::Device(other.to_string()),
    };
    let len = daedalus_dma_sys::DmaBufRef::from_fd(fd.as_fd())
        .len()
        .map_err(|error| Refused::Value(format!("the dma-buf's size: {error}")))?;
    let need = offset.saturating_add(dma_buf_bytes_needed(&context.device, want).map_err(device)?);
    if need > len {
        return Err(Refused::Value(
            Error::TooSmall { have: len, need }.to_string(),
        ));
    }
    let imported =
        import_dma_buf_at(&context.device, fd, offset, want, len, None).map_err(device)?;
    context.moved.import();
    Ok(Arc::new(Storage::imported(
        Arc::clone(context),
        imported,
        want,
    )))
}

/// Why a dma-buf wasn't imported.
#[derive(Debug)]
pub(crate) enum Refused {
    /// The device or its driver doesn't take this kind of dma-buf: no other one will do better.
    Device(String),
    /// This value can't be imported as it is, as one with less memory behind it than the device
    /// needs. Another value may be.
    Value(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Device(why) | Refused::Value(why) => f.write_str(why),
        }
    }
}

/// The first `want` bytes of the dma-buf `fd` copied into a device buffer: what a value gets on
/// a device that doesn't import it. The host reads them through a read-only mapping, under a
/// read sync, so this works on an fd that only allows reading.
fn copy_bytes(
    context: &Arc<Context>,
    fd: BorrowedFd<'_>,
    offset: u64,
    want: u64,
) -> Result<Arc<Storage>, String> {
    use daedalus_dma_sys::{Access, DmaBufRef};
    let view = DmaBufRef::from_fd(fd);
    let map = view.map_read_only().map_err(|error| error.to_string())?;
    let mut bytes = vec![0; usize::try_from(want).map_err(|_| "too long".to_string())?];
    view.begin_cpu_access(Access::Read)
        .map_err(|error| error.to_string())?;
    let read = map.read(offset, &mut bytes);
    view.end_cpu_access(Access::Read)
        .map_err(|error| error.to_string())?;
    read.map_err(|error| error.to_string())?;
    upload_bytes(context, &bytes)
}

/// `bytes` in a new device buffer, counted as the upload it is. A buffer is a whole number of
/// words, so a length that isn't is padded with zeroes.
fn upload_bytes(context: &Arc<Context>, bytes: &[u8]) -> Result<Arc<Storage>, String> {
    let size = (bytes.len() as u64).next_multiple_of(4).max(4);
    let storage = Storage::zeroed(Arc::clone(context), size).map_err(|error| error.to_string())?;
    let whole = bytes.len() - bytes.len() % 4;
    storage
        .write(0, &bytes[..whole])
        .map_err(|error| error.to_string())?;
    if whole < bytes.len() {
        let mut last = [0; 4];
        last[..bytes.len() - whole].copy_from_slice(&bytes[whole..]);
        storage
            .write(whole as u64, &last)
            .map_err(|error| error.to_string())?;
    }
    context.moved.upload(bytes.len() as u64);
    Ok(Arc::new(storage))
}

/// Whether the device imports the dma-buf `fd`, found by importing as much of it as fits and
/// letting it go.
pub(crate) fn trial(context: &Arc<Context>, fd: OwnedFd) -> bool {
    use daedalus_vk_sys::memory::{dma_buf_size_that_fits, import_dma_buf};
    let Ok(len) = daedalus_dma_sys::DmaBufRef::from_fd(fd.as_fd()).len() else {
        return false;
    };
    let Ok(size) = dma_buf_size_that_fits(&context.device, len) else {
        return false;
    };
    import_dma_buf(&context.device, fd, size, len, None).is_ok()
}

type Make = fn(&CompileCx<'_>) -> Result<Step, Refusal>;

fn import<T: DmaBufBacked, const SLOT: usize>(_: &CompileCx<'_>) -> Result<Step, Refusal> {
    Ok(Step::boxed(ImportStep::<T> {
        slot: SLOT,
        kept: Vec::new(),
        of: PhantomData,
    }))
}

/// The maker of the import of `T`'s dma-buf, for the device in `slot`.
fn make_import<T: DmaBufBacked>(slot: usize) -> Make {
    match slot {
        1 => import::<T, 1>,
        2 => import::<T, 2>,
        3 => import::<T, 3>,
        _ => import::<T, 0>,
    }
}

fn import_foreign<const SLOT: usize, const READ_ONLY: bool>(
    _: &CompileCx<'_>,
) -> Result<Step, Refusal> {
    Ok(Step::boxed(ForeignImportStep::<READ_ONLY> {
        slot: SLOT,
        kept: Vec::new(),
    }))
}

/// The maker of the import of a foreign type's dma-buf, for the device in `slot`.
fn make_import_foreign(slot: usize, read_only: bool) -> Make {
    match (slot, read_only) {
        (1, false) => import_foreign::<1, false>,
        (2, false) => import_foreign::<2, false>,
        (3, false) => import_foreign::<3, false>,
        (_, false) => import_foreign::<0, false>,
        (1, true) => import_foreign::<1, true>,
        (2, true) => import_foreign::<2, true>,
        (3, true) => import_foreign::<3, true>,
        (_, true) => import_foreign::<0, true>,
    }
}

impl WgpuBackend {
    /// This backend, also importing the dma-buf of a value of type `key`, held by a foreign
    /// handle that offers `daedalus:dmabuf` (as its own interface or in a set), as
    /// [`with_dmabuf`](Self::with_dmabuf) does a typed one's. `read_only` is the type's promise,
    /// which the plan costs by: whether its values' descriptors only allow reading. A value whose
    /// descriptor says so is imported as read-only whatever the type promised, or copied: nothing
    /// writes through it. The import holds a count on the value while the device uses its memory.
    #[must_use]
    pub fn with_dmabuf_foreign(self, key: daedalus_types::TypeKey, read_only: bool) -> WgpuBackend {
        let device = self.device_name();
        let slot = self.link().named_as().map_or(0, |named| named.slot);
        let base = match device {
            Some(device) => format!("wgpu.{device}.import"),
            None => "wgpu.import".to_string(),
        };
        let from = |tag: &str, space: &'static str| Transfer {
            id: intern(format!("{base}{tag}:{}", key.as_str())),
            key: Some(key.clone()),
            from: std::borrow::Cow::Borrowed(space),
            to: on_device(device, SPACE_DEVICE),
            cost: TransferCost::Import,
            make: make_import_foreign(slot, read_only),
        };
        let transfers = [
            from("", HOST_SPACE),
            from(".dmabuf", daedalus_dmabuf::SPACE),
        ];
        self.link().offer_dma(transfers, read_only);
        self
    }

    /// This backend, also importing a `T`'s dma-buf in place when a CPU node or the host hands a
    /// shader a `T`. On a device that refuses `T`'s kind of dma-buf (a software renderer maps a
    /// buffer for writing, so it refuses one whose fd only allows reading) the same move copies
    /// the value's bytes, and is costed as a copy; a `T` that is also
    /// [`HostBytes`](crate::HostBytes) is copied by that upload instead. A `T` needs nothing else
    /// to reach the device.
    #[must_use]
    pub fn with_dmabuf<T: DmaBufBacked>(self) -> WgpuBackend {
        let device = self.device_name();
        let slot = self.link().named_as().map_or(0, |named| named.slot);
        let base = match device {
            Some(device) => format!("wgpu.{device}.import"),
            None => "wgpu.import".to_string(),
        };
        // From the host, where a CPU node's value is, and from the dma-buf space, where a node
        // that says its output is a dma-buf puts it. Both import the same dma-buf in place.
        let from = |tag: &str, space: &'static str| Transfer {
            id: intern(format!("{base}{tag}:{}", T::KEY.as_str())),
            key: Some(T::KEY),
            from: std::borrow::Cow::Borrowed(space),
            to: on_device(device, SPACE_DEVICE),
            cost: TransferCost::Import,
            make: make_import::<T>(slot),
        };
        let transfers = [
            from("", HOST_SPACE),
            from(".dmabuf", daedalus_dmabuf::SPACE),
        ];
        self.link().offer_dma(transfers, T::READ_ONLY);
        self
    }
}

/// A dma-heap buffer holding `bytes`, with `room` bytes past them for the device's padding, as
/// the fd of its dma-buf. The CPU writes it under a write sync, so a device that imports it reads
/// what was written. The buffer's length is the bytes' own: `room` is only the allocation.
pub fn dma_heap_fd(bytes: &[u8], room: u64) -> Result<std::os::fd::OwnedFd, String> {
    use daedalus_dma_sys::{Access, DmaHeap};
    let heap = DmaHeap::open("system").map_err(|error| error.to_string())?;
    let buf = heap
        .allocate(bytes.len() as u64 + room)
        .map_err(|error| error.to_string())?;
    buf.as_ref()
        .begin_cpu_access(Access::Write)
        .map_err(|error| error.to_string())?;
    let written = buf
        .as_ref()
        .map()
        .and_then(|map| map.write(0, bytes))
        .map_err(|error| error.to_string());
    buf.as_ref()
        .end_cpu_access(Access::Write)
        .map_err(|error| error.to_string())?;
    written?;
    Ok(buf.into_fd())
}
