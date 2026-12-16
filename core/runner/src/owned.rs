//! Owned values in raw slots: encoding a `Value` into a `Slot`, decoding it back, and releasing
//! what a slot owns.
//!
//! A queue entry owns its payload. A `Full` cell of kind Shared or Typed owns one reference. A
//! step's view of an input is a copy that owns nothing; the queue still owns the entry until the
//! step consumes it. Bytes of an inline value live in the runner's inline buffer for that entry.

use core::ptr::{self, NonNull};

use daedalus_abi::{
    ForeignRecord, HandedRecord, Handle, SharedBytes, SharedForeign, Slot, SlotState,
    foreign_release, foreign_retain, handed_release, handed_retain,
};
use daedalus_types::{SlotIndex, SpaceIndex, TypeIndex};
use daedalus_value::{InlineBytes, Owner, OwnerKind, Value};

/// Bytes an inline value can hold, and so the size of one inline buffer.
pub const INLINE_BYTES: usize = 16;

/// The bytes of one inline value, one per queue entry.
pub type InlineCell = [u8; INLINE_BYTES];

/// A typed payload that cannot be encoded from a `Value`: its concrete type is erased there, and
/// the raw form needs it. Typed payloads enter through the typed feed instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Untyped;

fn kind_word(kind: OwnerKind) -> u32 {
    kind as u32
}

/// Encodes `value` as a raw slot. An inline value's bytes are copied into `buf`, and the slot points
/// there.
pub fn encode(value: Value, buf: &mut InlineCell) -> Result<Slot, Untyped> {
    let Value { ty, space, owner } = value;
    let kind = owner.kind();
    let (data, len, cap) = match owner {
        Owner::Static(bytes) => (bytes.as_ptr().cast_mut(), bytes.len(), bytes.len()),
        Owner::Inline(inline) => {
            let bytes = inline.as_slice();
            buf[..bytes.len()].copy_from_slice(bytes);
            (buf.as_mut_ptr(), bytes.len(), bytes.len())
        }
        Owner::Slot(index) => (ptr::null_mut(), index.0 as usize, 0),
        Owner::Handed(bytes) => {
            // The count moves into the cell. The cell's `data` and `len` are the bytes, and `cap`
            // is the record that holds the count.
            let record = bytes.into_record();
            // SAFETY: the count just moved here keeps the record live, so its bytes are valid.
            let fields = unsafe { record.as_ref() };
            (
                fields.bytes.ptr.cast_mut(),
                fields.bytes.len,
                record.as_ptr().expose_provenance(),
            )
        }
        Owner::Foreign(shared) => {
            // The count moves into the cell: `data` is the handle's data, and `cap` the record.
            let record = shared.into_record();
            // SAFETY: the count just moved here keeps the record live.
            let data = unsafe { record.as_ref() }.handle.data();
            (
                data.cast::<u8>().cast_mut(),
                0,
                record.as_ptr().expose_provenance(),
            )
        }
        Owner::Host(handle) => (
            ptr::without_provenance_mut(handle.index() as usize),
            handle.generation() as usize,
            0,
        ),
        #[cfg(feature = "alloc")]
        Owner::Shared(bytes) => {
            let raw = alloc::sync::Arc::into_raw(bytes);
            (raw.cast::<u8>().cast_mut(), raw.len(), raw.len())
        }
        #[cfg(feature = "alloc")]
        Owner::Typed(_) => return Err(Untyped),
    };
    Ok(Slot {
        state: SlotState::Full as u32,
        space: u32::from(space.0),
        type_index: ty.0,
        owner: kind_word(kind),
        version: 0,
        reserved: 0,
        data,
        len,
        cap,
    })
}

/// Copies an inline value's bytes into `buf` and points the slot at them. Other kinds pass through.
/// Used when a body's output moves into a queue, so the bytes outlive the step's own buffer.
#[inline]
pub fn place(mut slot: Slot, buf: &mut InlineCell) -> Slot {
    if slot.owner == kind_word(OwnerKind::Inline) {
        let len = slot.len.min(INLINE_BYTES);
        // SAFETY: a body writes an inline value's `data` pointer to bytes valid for `len` bytes until
        // the step returns, and this runs before the step's bytes can go away. `buf` is exclusive
        // and holds `INLINE_BYTES` bytes, so `len` fits in it.
        unsafe { ptr::copy(slot.data, buf.as_mut_ptr(), len) };
        slot.data = buf.as_mut_ptr();
        slot.len = len;
        slot.cap = len;
    }
    slot
}

/// Takes what a raw slot owns as a `Value`.
///
/// # Safety
///
/// `slot` must be a `Full` queue entry or a cell the caller owns, and this call takes over its
/// reference, so the caller must not release it again.
// SAFETY: the caller upholds the `# Safety` contract documented above.
pub unsafe fn decode(slot: &Slot) -> Value {
    let owner = match slot.owner {
        x if x == kind_word(OwnerKind::Static) => {
            // SAFETY: a static payload's bytes live forever, and the slot names them by `data` and `len`.
            Owner::Static(unsafe { core::slice::from_raw_parts(slot.data, slot.len) })
        }
        x if x == kind_word(OwnerKind::Inline) => {
            // SAFETY: an inline payload's bytes are valid for `len` bytes, as `encode` or `place` left them.
            let bytes = unsafe { core::slice::from_raw_parts(slot.data.cast_const(), slot.len) };
            Owner::Inline(InlineBytes::from_slice(bytes).unwrap_or_default())
        }
        x if x == kind_word(OwnerKind::Slot) => Owner::Slot(SlotIndex(slot.len as u32)),
        x if x == kind_word(OwnerKind::Handed) => {
            // SAFETY: a handed cell's `cap` is the record it holds one count on, so it is
            // non-null, and the cell's count moves into the returned value.
            let record = unsafe {
                NonNull::new_unchecked(ptr::with_exposed_provenance_mut::<HandedRecord>(slot.cap))
            };
            // SAFETY: the count `record` names moves from the cell into the value.
            Owner::Handed(unsafe { SharedBytes::from_record(record) })
        }
        x if x == kind_word(OwnerKind::Foreign) => {
            // SAFETY: a foreign cell's `cap` is the record it holds one count on, so it is
            // non-null, and the cell's count moves into the returned value.
            let record = unsafe {
                NonNull::new_unchecked(ptr::with_exposed_provenance_mut::<ForeignRecord>(slot.cap))
            };
            // SAFETY: the count `record` names moves from the cell into the value.
            Owner::Foreign(unsafe { SharedForeign::from_record(record) })
        }
        x if x == kind_word(OwnerKind::Host) => {
            Owner::Host(Handle::new(slot.data.addr() as u32, slot.len as u32))
        }
        #[cfg(feature = "alloc")]
        x if x == kind_word(OwnerKind::Shared) => {
            // SAFETY: a shared payload came from `Arc::into_raw` on an `Arc<[u8]>` of `len` bytes, and
            // the caller's reference moves into the returned value.
            let bytes = unsafe {
                alloc::sync::Arc::from_raw(ptr::slice_from_raw_parts(
                    slot.data.cast_const(),
                    slot.len,
                ))
            };
            Owner::Shared(bytes)
        }
        #[cfg(feature = "alloc")]
        x if x == kind_word(OwnerKind::Typed) => {
            // SAFETY: a typed payload's table was written with the payload, so it matches the type.
            let ops = unsafe { typed_ops(slot.cap) };
            // SAFETY: the caller's reference moves into the rebuilt `Arc`.
            Owner::Typed(unsafe { (ops.rebuild)(slot.data) })
        }
        // Every cell that reaches here was written by this build, or checked where it crossed in
        // (a plugin's outputs are, by the loader). An owner word this build doesn't know would be
        // read as nothing, so it stops here, named, instead.
        word => unknown_owner(word),
    };
    Value {
        ty: TypeIndex(slot.type_index),
        space: SpaceIndex(slot.space as u16),
        owner,
    }
}

#[cold]
#[inline(never)]
fn unknown_owner(word: u32) -> ! {
    panic!("a cell has owner word {word}, which this build does not know")
}

/// The owner word of a value behind an `Arc` of the build that wrote the cell: only that build
/// can rebuild it, or drop it.
pub const OWNER_TYPED: u32 = OwnerKind::Typed as u32;

/// Whether an owner word is one this build knows.
pub fn known_owner(word: u32) -> bool {
    word <= OwnerKind::Foreign as u32
}

/// Whether a raw slot holds a typed payload.
#[cfg(feature = "alloc")]
pub(crate) fn is_typed(slot: &Slot) -> bool {
    slot.owner == kind_word(OwnerKind::Typed)
}

/// Releases what a raw slot owns, if it owns anything. Once per reference.
///
/// # Safety
///
/// `slot` must be a `Full` entry that owns its reference, and nothing else may release it.
// SAFETY: the caller upholds the `# Safety` contract documented above.
pub unsafe fn release(slot: &Slot) {
    if slot.owner == kind_word(OwnerKind::Foreign) {
        // SAFETY: the slot owns the count on its record, and the caller releases it only once.
        unsafe { foreign_release(ptr::with_exposed_provenance_mut::<ForeignRecord>(slot.cap)) };
        return;
    }
    if slot.owner == kind_word(OwnerKind::Handed) {
        // SAFETY: the slot owns the count on its record, and the caller releases it only once.
        unsafe { handed_release(ptr::with_exposed_provenance_mut::<HandedRecord>(slot.cap)) };
        return;
    }
    #[cfg(feature = "alloc")]
    {
        if slot.owner == kind_word(OwnerKind::Shared) {
            // SAFETY: the slot owns the reference, and the caller releases it only once.
            drop(unsafe {
                alloc::sync::Arc::from_raw(ptr::slice_from_raw_parts(
                    slot.data.cast_const(),
                    slot.len,
                ))
            });
        } else if slot.owner == kind_word(OwnerKind::Typed) {
            // SAFETY: the table was written with the payload, and the slot owns the reference.
            let ops = unsafe { typed_ops(slot.cap) };
            // SAFETY: as above, the reference is released once.
            unsafe { (ops.release)(slot.data) };
        }
    }
    #[cfg(not(feature = "alloc"))]
    let _ = slot;
}

#[cfg(feature = "alloc")]
pub use typed::{TypedOps, erased_raw, ops_of, typed_ops, typed_raw};

#[cfg(feature = "alloc")]
mod typed {
    use alloc::sync::Arc;
    use core::any::Any;
    use core::marker::PhantomData;
    use core::ptr;

    use daedalus_abi::{Slot, SlotState};
    use daedalus_types::{SpaceIndex, TypeIndex};

    use super::kind_word;
    use daedalus_value::OwnerKind;

    /// The two functions a typed payload needs, monomorphised for its concrete type `T`. A slot's
    /// `cap` holds the address of one of these.
    pub struct TypedOps {
        /// Which `T` this table is for.
        pub(crate) type_id: core::any::TypeId,
        /// Drops the reference, and nothing else.
        pub(super) release: unsafe fn(*mut u8),
        /// Takes another reference, and nothing else.
        pub(crate) retain: unsafe fn(*mut u8),
        /// Turns the reference into an `Arc<dyn Any>` for a `Value`.
        pub(crate) rebuild: unsafe fn(*mut u8) -> Arc<dyn Any + Send + Sync>,
    }

    struct Ops<T>(PhantomData<fn() -> T>);

    impl<T: Send + Sync + 'static> Ops<T> {
        const OPS: TypedOps = TypedOps {
            type_id: core::any::TypeId::of::<T>(),
            release: release_typed::<T>,
            retain: retain_typed::<T>,
            rebuild: rebuild_typed::<T>,
        };
    }

    /// # Safety
    ///
    /// `data` must come from `Arc::<T>::into_raw`, and be released once.
    // SAFETY: the caller upholds the `# Safety` contract documented above.
    unsafe fn release_typed<T>(data: *mut u8) {
        // SAFETY: as the caller promises, `data` is one reference's worth from `Arc::into_raw`.
        drop(unsafe { Arc::from_raw(data.cast::<T>().cast_const()) });
    }

    /// # Safety
    ///
    /// `data` must come from `Arc::<T>::into_raw` and still be live.
    // SAFETY: the caller upholds the `# Safety` contract documented above.
    unsafe fn retain_typed<T>(data: *mut u8) {
        // SAFETY: as the function's contract says, `data` is a live `Arc<T>` pointer.
        unsafe { Arc::increment_strong_count(data.cast_const().cast::<T>()) };
    }

    /// # Safety
    ///
    /// As `release_typed`, and the reference moves into the returned `Arc`.
    // SAFETY: the caller upholds the `# Safety` contract documented above.
    unsafe fn rebuild_typed<T: Send + Sync + 'static>(data: *mut u8) -> Arc<dyn Any + Send + Sync> {
        // SAFETY: as the caller promises.
        unsafe { Arc::from_raw(data.cast::<T>().cast_const()) }
    }

    /// The table for `T`, read back from a slot's `cap`.
    ///
    /// # Safety
    ///
    /// `cap` must have been written by [`typed_raw`] for a payload whose table this is.
    // SAFETY: the caller upholds the `# Safety` contract documented above.
    #[inline]
    pub unsafe fn typed_ops(cap: usize) -> &'static TypedOps {
        // SAFETY: `typed_raw` wrote the address of a `'static` table, exposed with `as usize`.
        unsafe { &*ptr::with_exposed_provenance::<TypedOps>(cap) }
    }

    /// The raw form of `value` for a slot of type `ty` in `space`. The reference moves into the
    /// slot, and the slot releases it.
    #[inline]
    pub fn typed_raw<T: Send + Sync + 'static>(
        ty: TypeIndex,
        space: SpaceIndex,
        value: Arc<T>,
    ) -> Slot {
        let table: &'static TypedOps = &Ops::<T>::OPS;
        Slot {
            state: SlotState::Full as u32,
            space: u32::from(space.0),
            type_index: ty.0,
            owner: kind_word(OwnerKind::Typed),
            version: 0,
            reserved: 0,
            data: Arc::into_raw(value).cast::<u8>().cast_mut(),
            len: 0,
            cap: (table as *const TypedOps).expose_provenance(),
        }
    }

    /// The table for `T`, for [`erased_raw`]: what code that names `T` hands to code that holds
    /// a `T` without naming it.
    pub fn ops_of<T: Send + Sync + 'static>() -> &'static TypedOps {
        &Ops::<T>::OPS
    }

    /// As [`typed_raw`], for a value whose concrete type the caller doesn't name, by `ops`, the
    /// table of that type. The value back, unmoved, when `ops` is another type's table.
    pub fn erased_raw(
        ty: TypeIndex,
        space: SpaceIndex,
        value: Arc<dyn Any + Send + Sync>,
        ops: &'static TypedOps,
    ) -> Result<Slot, Arc<dyn Any + Send + Sync>> {
        if ops.type_id != Any::type_id(&*value) {
            return Err(value);
        }
        Ok(Slot {
            state: SlotState::Full as u32,
            space: u32::from(space.0),
            type_index: ty.0,
            owner: kind_word(OwnerKind::Typed),
            version: 0,
            reserved: 0,
            // The value is the table's type, checked above: the table releases it as that type.
            data: Arc::into_raw(value).cast::<u8>().cast_mut(),
            len: 0,
            cap: (ops as *const TypedOps).expose_provenance(),
        })
    }
}

/// Takes a new reference to what `slot` owns, so a second holder can release it independently.
///
/// # Safety
///
/// `slot` must be a `Full` queue entry or a cell the caller owns.
pub unsafe fn retain(slot: &Slot) {
    if slot.owner == kind_word(OwnerKind::Foreign) {
        // SAFETY: the slot owns a count on a live record, and `retain` takes another.
        unsafe { foreign_retain(ptr::with_exposed_provenance::<ForeignRecord>(slot.cap)) };
        return;
    }
    if slot.owner == kind_word(OwnerKind::Handed) {
        // SAFETY: the slot owns a count on a live record, and `retain` takes another.
        unsafe { handed_retain(ptr::with_exposed_provenance::<HandedRecord>(slot.cap)) };
        return;
    }
    #[cfg(feature = "alloc")]
    {
        if slot.owner == kind_word(OwnerKind::Shared) {
            let raw = ptr::slice_from_raw_parts(slot.data.cast_const(), slot.len);
            // SAFETY: the slot owns a reference to a live `Arc<[u8]>`.
            unsafe { alloc::sync::Arc::increment_strong_count(raw) };
        } else if slot.owner == kind_word(OwnerKind::Typed) {
            // SAFETY: the table was written with the payload.
            let ops = unsafe { typed_ops(slot.cap) };
            // SAFETY: the slot owns a reference, and `retain` takes another.
            unsafe { (ops.retain)(slot.data) };
        }
    }
    #[cfg(not(feature = "alloc"))]
    let _ = slot;
}
