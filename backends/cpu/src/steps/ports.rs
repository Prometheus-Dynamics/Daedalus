//! Reading a parameter out of its cell and writing a result into one.

use core::ops::Deref;

#[cfg(feature = "alloc")]
use alloc::sync::Arc;
use daedalus_abi::{Slot, SlotState};
use daedalus_runner::InlineCell;
#[cfg(feature = "alloc")]
use daedalus_runner::{UNSTAMPED, put_typed, take_typed, typed_view};

use daedalus_value::OwnerKind;

#[cfg(feature = "alloc")]
use super::Wire;
use super::keep::{Keep, Keeper, take_carried};
use super::{ConstTable, ConstView, ItemsView, Kind, Listed, WireCache};

/// Whether the wire mask says fixed input `at` reads `cpu.wire`. Never, in a build with no
/// allocator: it has no `cpu.wire`, and the check folds away.
#[inline]
fn wired(wire: u32, at: usize) -> bool {
    cfg!(feature = "alloc") && wire & wire_bit(at) != 0
}

/// The bit of a step's wire mask for its fan-in ports, all of which read `cpu.wire` or none.
pub const FAN_IN_WIRE: u32 = 1 << 31;

/// The bit of a step's wire mask for fixed input `at`: set when the plan has the input read a
/// value in `cpu.wire`, whose cells hold their type's wire form. Decided at compile time, so a
/// cell's stamp is never consulted.
#[inline]
pub const fn wire_bit(at: usize) -> u32 {
    match at {
        0..31 => 1 << at,
        _ => 0,
    }
}

/// A value read from a `cpu.wire` cell by its type's `WireForm`. `None` for a type with no wire
/// form, or bytes that aren't one.
#[inline]
fn read_wire<T>(slot: &Slot, kind: Kind<T>) -> Option<T> {
    let wire = kind.wire?;
    (wire.read)(slot.bytes()?)
}

/// Reads a `cpu.wire` cell, caching its decoded value in `cache` once the same
/// `(version, data, len)` repeats across ticks so held and multi-rate inputs decode once per
/// update with zero steady-state allocations.
#[cfg(feature = "alloc")]
#[inline]
fn read_wire_cached<'a, T: Send + 'static>(
    slot: &Slot,
    kind: Kind<T>,
    hold: &'a mut Option<T>,
    cache: Option<&'a mut WireCache>,
) -> Option<&'a T> {
    let Some(cache) = cache else {
        *hold = read_wire(slot, kind);
        return hold.as_ref();
    };
    let version = slot.version;
    if version == 0 {
        *hold = read_wire(slot, kind);
        return hold.as_ref();
    }
    let ptr = slot.data as usize;
    let len = slot.len;
    if cache.value.is_some() {
        if cache.cached_version == version && cache.cached_ptr == ptr && cache.cached_len == len {
            return cache.value.as_deref().and_then(|v| v.downcast_ref::<T>());
        }
        let decoded = read_wire(slot, kind)?;
        if let Some(entry) = cache
            .value
            .as_deref_mut()
            .and_then(|v| v.downcast_mut::<T>())
        {
            *entry = decoded;
        } else {
            cache.value = Some(alloc::boxed::Box::new(decoded));
        }
        cache.cached_version = version;
        cache.cached_ptr = ptr;
        cache.cached_len = len;
        return cache.value.as_deref().and_then(|v| v.downcast_ref::<T>());
    }
    let decoded = read_wire(slot, kind)?;
    if cache.last_version == version && cache.last_ptr == ptr && cache.last_len == len {
        cache.value = Some(alloc::boxed::Box::new(decoded));
        cache.cached_version = version;
        cache.cached_ptr = ptr;
        cache.cached_len = len;
        return cache.value.as_deref().and_then(|v| v.downcast_ref::<T>());
    }
    cache.last_version = version;
    cache.last_ptr = ptr;
    cache.last_len = len;
    *hold = Some(decoded);
    hold.as_ref()
}

#[cfg(not(feature = "alloc"))]
#[inline]
fn read_wire_cached<'a, T: Send + 'static>(
    slot: &Slot,
    kind: Kind<T>,
    hold: &'a mut Option<T>,
    _cache: Option<&'a mut WireCache>,
) -> Option<&'a T> {
    *hold = read_wire(slot, kind);
    hold.as_ref()
}

const INLINE: u32 = OwnerKind::Inline as u32;

/// The value a cell holds in place: in the type's own in-place form, or, for a type that has
/// none, its wire form, which a node of the same plugin writes in place when it fits.
#[inline]
fn inline_value<T>(slot: &Slot, kind: Kind<T>) -> Option<T> {
    match kind.read {
        Some(read) => read(slot),
        None => read_wire(slot, kind),
    }
}

/// A value held behind a reference. There are none without an allocator.
#[cfg(not(feature = "alloc"))]
fn typed_view<T: 'static>(_: &Slot) -> Option<&T> {
    None
}

#[inline]
fn is_full(slot: &Slot) -> bool {
    slot.state == SlotState::Full as u32
}

/// Whether input `at` has a value, from its edge or a constant.
#[inline]
pub fn present<C: ConstTable>(cell: &Slot, consts: &C, at: usize) -> bool {
    is_full(cell) || consts.slot(at).is_some()
}

/// Borrows input `at`. A small value is copied to `hold`, since its bytes may not be aligned.
#[inline]
pub fn read<'a, T: Send + 'static>(
    cell: &'a Slot,
    consts: ConstView<'a>,
    at: usize,
    kind: Kind<T>,
    hold: &'a mut Option<T>,
    cache: Option<&'a mut WireCache>,
    wire: u32,
) -> Option<&'a T> {
    let slot = if is_full(cell) {
        cell
    } else {
        consts.slot(at)?
    };
    // A value held by a foreign handle is read as another count on it, kept for the call, wherever
    // it came from: it has no wire form, and crosses a plugin's boundary as it is.
    if let Some(foreign) = kind.foreign {
        *hold = daedalus_runner::share_foreign(slot).map(foreign.from_shared);
        return hold.as_ref();
    }
    // A constant is never a wire form.
    if wired(wire, at) && is_full(cell) {
        return read_wire_cached(slot, kind, hold, cache);
    }
    if slot.owner == INLINE {
        *hold = inline_value(slot, kind);
        return hold.as_ref();
    }
    // A value another node of this plugin handed over as it is, a handle among them.
    #[cfg(feature = "alloc")]
    if daedalus_runner::is_inside(slot) {
        return daedalus_runner::inside_view::<T>(slot);
    }
    // A handle is read as another handle to the same value, kept for the call.
    if let Some(handle) = kind.handle {
        *hold = (handle.share)(slot);
        return hold.as_ref();
    }
    if slot.owner == daedalus_abi::OWNER_HANDED {
        *hold = (kind.from_bytes?)(slot.bytes()?);
        return hold.as_ref();
    }
    typed_view::<T>(slot)
}

/// Borrows input `at`, a list, as a slice of its items. A list in `cpu.wire` whose items are
/// numbers is viewed where its bytes are, when they are aligned on this machine: `view` says how.
/// Any other is read as [`read`] reads it.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn read_items<'a, L: Listed + Send + 'static>(
    cell: &'a Slot,
    consts: ConstView<'a>,
    at: usize,
    kind: Kind<L>,
    view: ItemsView<L::Item>,
    hold: &'a mut Option<L>,
    cache: Option<&'a mut WireCache>,
    wire: u32,
) -> Option<&'a [L::Item]> {
    let slot = if is_full(cell) {
        cell
    } else {
        consts.slot(at)?
    };
    if wired(wire, at)
        && is_full(cell)
        && let Some(view) = view
        && let Some(items) = slot.bytes().and_then(view)
    {
        return Some(items);
    }
    read(cell, consts, at, kind, hold, cache, wire).map(Listed::items)
}

/// Reads input `at`, a list, as a [`ListView`](super::ListView): item by item from its wire form
/// where it is, when it is in `cpu.wire` and its items have a fixed size. Any other is read as
/// [`read`] reads it, and the view borrows the list.
#[cfg(feature = "alloc")]
#[inline]
pub fn read_list<'a, T: daedalus_types::WireForm + Clone + Send + 'static>(
    cell: &'a Slot,
    consts: ConstView<'a>,
    at: usize,
    kind: Kind<alloc::vec::Vec<T>>,
    hold: &'a mut Option<alloc::vec::Vec<T>>,
    cache: Option<&'a mut WireCache>,
    wire: u32,
) -> Option<super::ListView<'a, T>> {
    if wired(wire, at)
        && is_full(cell)
        && let Some(view) = cell.bytes().and_then(super::ListView::wire)
    {
        return Some(view);
    }
    read(cell, consts, at, kind, hold, cache, wire).map(|list| super::ListView::of(list))
}

/// Takes the handed bytes a full cell holds, by move.
pub(crate) fn take_handed_bytes(cell: &mut Slot) -> Option<daedalus_abi::SharedBytes> {
    daedalus_runner::take_handed(cell)
}

/// Another handle on the handed bytes a full cell holds. The cell keeps its own.
pub(crate) fn share_handed_bytes(cell: &Slot) -> Option<daedalus_abi::SharedBytes> {
    daedalus_runner::share_handed(cell)
}

/// Puts handed bytes in a cell as they are: the handle's count moves into it.
pub(crate) fn put_handed_bytes(value: daedalus_abi::SharedBytes, slot: &mut Slot) {
    // The unstamped indexes: a handed value keeps the type and space its producer gave it.
    daedalus_runner::put_handed(
        slot,
        daedalus_types::TypeIndex(0),
        daedalus_types::SpaceIndex(0),
        value,
    );
}

/// The bytes of a handed cell, for a parameter that is copied out of them.
fn handed_bytes(slot: &Slot) -> Option<&[u8]> {
    if slot.owner != daedalus_abi::OWNER_HANDED {
        return None;
    }
    slot.bytes()
}

/// Takes input `at` by value. A constant is copied, since it stays for the next tick.
#[inline]
pub fn take<T: Send + 'static>(
    cell: &mut Slot,
    consts: ConstView<'_>,
    at: usize,
    kind: Kind<T>,
    cache: Option<&mut WireCache>,
    wire: u32,
) -> Option<T> {
    // A foreign handle's count is taken as it is, or shared from a cell that keeps it.
    if let Some(foreign) = kind.foreign {
        let shared = match is_full(cell) {
            true => daedalus_runner::take_foreign(cell),
            false => daedalus_runner::share_foreign(consts.slot(at)?),
        };
        return shared.map(foreign.from_shared);
    }
    if is_full(cell) && wired(wire, at) {
        if let (Some(clone), Some(cache)) = (kind.clone, cache) {
            let mut hold = None;
            return read_wire_cached(cell, kind, &mut hold, Some(cache)).map(clone);
        }
        return read_wire(cell, kind);
    }
    // A value another node of this plugin handed over as it is, a handle among them.
    #[cfg(feature = "alloc")]
    if is_full(cell) && daedalus_runner::is_inside(cell) {
        return daedalus_runner::inside_take::<T>(cell, kind.clone);
    }
    if let Some(handle) = kind.handle {
        // A constant stays for the next tick, so it is shared. An edge's handle is taken as it
        // is: nothing is unwrapped and nothing is made.
        return match is_full(cell) {
            true => (handle.take)(cell),
            false => (handle.share)(consts.slot(at)?),
        };
    }
    if !is_full(cell) {
        let slot = consts.slot(at)?;
        if slot.owner == INLINE {
            return (kind.read?)(slot);
        }
        if let Some(bytes) = handed_bytes(slot) {
            return (kind.from_bytes?)(bytes);
        }
        return typed_view::<T>(slot).and_then(|value| kind.clone.map(|clone| clone(value)));
    }
    if cell.owner == daedalus_abi::OWNER_HANDED {
        // A by-value parameter that is not a handle copies the bytes out: the one copy a handed
        // value makes.
        return (kind.from_bytes?)(cell.bytes()?);
    }
    if cell.owner == INLINE {
        return inline_value(cell, kind);
    }
    // A value the planner kept in a carrier is moved out of it, whatever its type's `Clone`.
    if let Some(taken) = take_carried::<T>(cell) {
        return taken;
    }
    if kind.copy {
        return typed_view::<T>(cell).and_then(|value| kind.clone.map(|clone| clone(value)));
    }
    take_shared(cell, kind)
}

#[cfg(feature = "alloc")]
#[inline]
fn take_shared<T: 'static>(cell: &mut Slot, kind: Kind<T>) -> Option<T> {
    match Arc::try_unwrap(take_typed::<T>(cell)?) {
        Ok(value) => Some(value),
        Err(shared) => kind.clone.map(|clone| clone(&shared)),
    }
}

#[cfg(not(feature = "alloc"))]
fn take_shared<T: 'static>(_: &mut Slot, _: Kind<T>) -> Option<T> {
    None
}

/// Stores `value` in `slot`, output `at` of the step: in `buf` if it's small, otherwise behind a
/// reference that `held` keeps as `keep` says.
#[inline]
#[allow(clippy::too_many_arguments)] // what the expansion has at hand for one output
pub fn encode<T: Send + Sync + 'static, S: Keeper<T>>(
    value: T,
    kind: Kind<T>,
    keep: Keep,
    held: &mut S,
    buf: &mut InlineCell,
    slot: &mut Slot,
    cx: &mut daedalus_abi::StepCx,
    at: usize,
) {
    // A value held by a foreign handle goes out as the handle, whoever reads it.
    if let Some(foreign) = kind.foreign {
        return put_foreign((foreign.into_shared)(value), slot, cx, at);
    }
    #[cfg(feature = "alloc")]
    if keep.wire()
        && let Some(wire) = kind.wire
    {
        let crossing = (keep == Keep::Crossing).then_some((cx, at));
        return write_wire(&value, wire, held.wire_buffers(), buf, slot, crossing);
    }
    // A value written in its cell is the same in any build. Anything else a node of this plugin
    // reads goes in a box of this build's, a handle too: the host releases the box through the
    // plugin while the plugin is loaded, and never runs this build's code on a cell itself.
    #[cfg(feature = "alloc")]
    let value = if keep == Keep::Carried && kind.write.is_none() {
        // A wire form that fits in the cell is written there: less work than a box, and the
        // reader reads it as it reads any value in place.
        if let Some(wire) = kind.wire
            && (wire.len)(&value) <= buf.len()
        {
            return write_wire(&value, wire, None, buf, slot, None);
        }
        match daedalus_runner::hand_inside(value, held.inside_shelf(), cx, at, slot) {
            Ok(()) => return,
            Err(value) => value,
        }
    } else {
        value
    };
    #[cfg(not(feature = "alloc"))]
    let _ = (cx, at);
    if let Some(handle) = kind.handle {
        return (handle.put)(value, slot);
    }
    match kind.write {
        Some(write) => write(&value, buf, slot),
        None => held.publish(value, keep, slot),
    }
}

/// Writes a foreign value as output `at`. One whose record this build made goes through the room
/// its host lent, when there is one: so a plugin's value reaches its host as a handle, and the host
/// keeps the plugin loaded while it holds it. Any other moves its count into the cell: in a host,
/// or in a plugin handing on a value its host gave it.
fn put_foreign(
    shared: daedalus_abi::SharedForeign,
    slot: &mut Slot,
    cx: &mut daedalus_abi::StepCx,
    at: usize,
) {
    if daedalus_abi::foreign_made_here(&shared) && cx.foreign_room(at).is_some() {
        let handle = shared.handle().clone();
        drop(shared);
        daedalus_runner::put(slot, Slot::EMPTY);
        // The room was there a moment ago, and nothing took it.
        let _ = daedalus_abi::output_foreign(cx, slot, at, handle);
        return;
    }
    // The unstamped indexes, as for handed bytes: the value keeps the type and space its producer
    // gave it.
    daedalus_runner::put_foreign(
        slot,
        daedalus_types::TypeIndex(0),
        daedalus_types::SpaceIndex(0),
        shared,
    );
}

/// Writes `value`'s wire form, for an output placed in `cpu.wire`: in the cell's own bytes when it
/// fits, and otherwise in bytes kept in `buffers`, reused once no one reads them, so a stream of
/// values of one size allocates nothing once warm. Bytes read in this build go in the cell as
/// shared bytes. Bytes read past this plugin's boundary, output `at` of the step `crossing` names,
/// are handed over, so the host lets go of them through this build's code.
#[cfg(feature = "alloc")]
fn write_wire<T>(
    value: &T,
    wire: Wire<T>,
    mut buffers: Option<&mut super::keep::WireBuffers>,
    buf: &mut InlineCell,
    slot: &mut Slot,
    crossing: Option<(&mut daedalus_abi::StepCx, usize)>,
) {
    let len = (wire.len)(value);
    if let Some(room) = buf.get_mut(..len) {
        let written = (wire.write)(value, room);
        let _ = daedalus_runner::put_inline(slot, UNSTAMPED.0, UNSTAMPED.1, &buf[..written]);
        return;
    }
    if let Some((cx, at)) = crossing {
        let pool = buffers.map(|buffers| &mut buffers.handed);
        return hand_wire(pool, len, |room| (wire.write)(value, room), cx, at, slot);
    }
    let free = buffers.as_deref_mut().and_then(|buffers| {
        let at = buffers
            .shared
            .iter()
            .position(|held| held.len() == len && Arc::strong_count(held) == 1)?;
        Some(buffers.shared.swap_remove(at))
    });
    let mut bytes: Arc<[u8]> = free.unwrap_or_else(|| core::iter::repeat_n(0, len).collect());
    let Some(room) = Arc::get_mut(&mut bytes) else {
        return;
    };
    let written = (wire.write)(value, room);
    // A wire form is as long as its type said it would be. One that isn't is kept to its length.
    if written != len {
        bytes = Arc::from(&room[..written]);
    }
    if let Some(buffers) = buffers {
        buffers.shared.push(bytes.clone());
        if buffers.shared.len() > super::keep::POOL_LIMIT {
            buffers.shared.swap_remove(0);
        }
    }
    daedalus_runner::put_shared(slot, UNSTAMPED.0, UNSTAMPED.1, bytes);
}

/// Hands `len` bytes `write` fills over as output `at`, for a reader past this plugin's boundary,
/// in a buffer from `pool` no one reads any more, or one made now and kept there. A host that lent
/// no room for output `at`, one built before the room, is given them as shared bytes.
#[cfg(feature = "alloc")]
pub(crate) fn hand_wire(
    mut pool: Option<&mut alloc::vec::Vec<Arc<alloc::vec::Vec<u8>>>>,
    len: usize,
    write: impl FnOnce(&mut [u8]) -> usize,
    cx: &mut daedalus_abi::StepCx,
    at: usize,
    slot: &mut Slot,
) {
    let free = pool.as_deref_mut().and_then(|pool| {
        let at = pool
            .iter()
            .position(|held| held.len() == len && Arc::strong_count(held) == 1)?;
        Some(pool.swap_remove(at))
    });
    let mut bytes = free.unwrap_or_else(|| Arc::new(alloc::vec![0; len]));
    let Some(room) = Arc::get_mut(&mut bytes) else {
        return;
    };
    room.resize(len, 0);
    let written = write(room);
    room.truncate(written);
    if let Some(pool) = pool {
        pool.push(bytes.clone());
        if pool.len() > super::keep::POOL_LIMIT {
            pool.swap_remove(0);
        }
    }
    if let Err(bytes) = daedalus_runner::hand_bytes(bytes, cx, at, slot) {
        daedalus_runner::put_shared(slot, UNSTAMPED.0, UNSTAMPED.1, Arc::from(bytes.as_slice()));
    }
}

/// Takes the handle a cell holds. A value kept in a carrier is moved into a new handle.
#[cfg(feature = "alloc")]
pub(crate) fn take_handle<U: Send + Sync + 'static>(cell: &mut Slot) -> Option<Arc<U>> {
    if let Some(handle) = take_typed::<U>(cell) {
        return Some(handle);
    }
    take_carried::<U>(cell)?.map(Arc::new)
}

/// Another handle to what a cell holds, leaving the cell's own where it is.
#[cfg(feature = "alloc")]
pub(crate) fn share_handle<U: Send + Sync + 'static>(cell: &Slot) -> Option<Arc<U>> {
    daedalus_runner::share_typed(cell)?.downcast::<U>().ok()
}

/// Puts a handle in a cell as it is: the value isn't moved and no handle is made.
#[cfg(feature = "alloc")]
pub(crate) fn put_handle<U: Send + Sync + 'static>(value: Arc<U>, slot: &mut Slot) {
    put_typed(slot, UNSTAMPED.0, UNSTAMPED.1, value);
}

/// Records why a step's input was there but unusable.
#[cold]
pub fn unusable(cx: &mut daedalus_abi::StepCx, node: u32) -> daedalus_abi::StepEnd {
    cx.fault(Some(node), "an input held a value of another form");
    daedalus_abi::StepEnd::Fault
}

/// The values on a fan-in input, in port number order.
pub struct FanIn<'a, T: 'static> {
    from: Fan<'a, T>,
}

enum Fan<'a, T: 'static> {
    /// The cells, how their type is held, and whether they are in `cpu.wire`.
    Cells(&'a [Slot], Kind<T>, bool),
    Values(&'a [Option<T>]),
}

/// One value of a fan-in.
pub enum FanItem<'a, T> {
    Copied(T),
    Borrowed(&'a T),
}

impl<T> Deref for FanItem<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        match self {
            FanItem::Copied(value) => value,
            FanItem::Borrowed(value) => value,
        }
    }
}

impl<'a, T: 'static> FanIn<'a, T> {
    #[doc(hidden)]
    pub fn new(cells: &'a [Slot], kind: Kind<T>, wire: u32) -> FanIn<'a, T> {
        FanIn {
            from: Fan::Cells(
                cells,
                kind,
                cfg!(feature = "alloc") && wire & FAN_IN_WIRE != 0,
            ),
        }
    }

    /// A fan-in over values already at hand, for generated code.
    pub fn values(values: &'a [Option<T>]) -> FanIn<'a, T> {
        FanIn {
            from: Fan::Values(values),
        }
    }

    /// How many ports this fan-in has in this graph, with or without a value this tick.
    pub fn len(&self) -> usize {
        match self.from {
            Fan::Cells(cells, ..) => cells.len(),
            Fan::Values(values) => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The value on port `index`, if there is one.
    pub fn get(&self, index: usize) -> Option<FanItem<'a, T>> {
        match self.from {
            Fan::Cells(cells, kind, wire) => item(cells.get(index)?, kind, wire),
            Fan::Values(values) => values.get(index)?.as_ref().map(FanItem::Borrowed),
        }
    }

    /// Every value present, in port number order.
    pub fn iter(&self) -> impl Iterator<Item = FanItem<'a, T>> + use<'a, '_, T> {
        (0..self.len()).filter_map(|index| self.get(index))
    }
}

fn item<'a, T: 'static>(cell: &'a Slot, kind: Kind<T>, wire: bool) -> Option<FanItem<'a, T>> {
    if !is_full(cell) {
        return None;
    }
    if wire {
        return read_wire(cell, kind).map(FanItem::Copied);
    }
    if cell.owner == INLINE {
        return (kind.read?)(cell).map(FanItem::Copied);
    }
    typed_view::<T>(cell).map(FanItem::Borrowed)
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use super::*;
    use crate::steps::WireOf;

    #[test]
    fn a_wire_buffer_is_written_over_once_nobody_reads_it() {
        let wire = WireOf::<Vec<f32>>::WIRE.expect("a list has a wire form");
        let value = alloc::vec![1.5f32; 64];
        let (mut buffers, mut buf) = (
            super::super::keep::WireBuffers::default(),
            [0u8; daedalus_runner::INLINE_BYTES],
        );
        let mut first = Slot::EMPTY;
        write_wire(&value, wire, Some(&mut buffers), &mut buf, &mut first, None);
        assert_eq!(first.bytes().map(<[u8]>::len), Some(4 + 64 * 4));
        // Still read: the next value gets a buffer of its own.
        let mut second = Slot::EMPTY;
        write_wire(
            &value,
            wire,
            Some(&mut buffers),
            &mut buf,
            &mut second,
            None,
        );
        assert_ne!(first.data, second.data);
        // Let go of: the next value is written over it.
        let at = first.data;
        daedalus_runner::drop_owned(first);
        let mut third = Slot::EMPTY;
        write_wire(&value, wire, Some(&mut buffers), &mut buf, &mut third, None);
        assert_eq!(third.data, at);
        assert_eq!(third.bytes(), second.bytes());
        // A value of another length gets a buffer of its own.
        let mut other = Slot::EMPTY;
        write_wire(
            &alloc::vec![2.0f32; 65],
            wire,
            Some(&mut buffers),
            &mut buf,
            &mut other,
            None,
        );
        assert_eq!(other.bytes().map(<[u8]>::len), Some(4 + 65 * 4));
        for slot in [second, third, other] {
            daedalus_runner::drop_owned(slot);
        }
    }
}
