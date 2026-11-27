//! Constants that can change while a graph runs, by the application or by a message from a host.

use super::scalar::{Scalar, ScalarType};
use super::wire::{
    Reader, SliceWriter, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, WIRE_VERSION, WireError, Write,
};
use crate::scalar_kind::ScalarKind;

/// Fixed byte length of a framed parameter header (`[tag, version, count_lo, count_hi]`).
pub const PARAM_FRAME_HEADER_LEN: usize = 4;

/// Worst-case byte length of one fixed-width little-endian parameter entry (`u16` id + `u8` kind +
/// 8-byte scalar).
pub const PARAM_ENTRY_MAX_LEN: usize = 11;

/// Kind of framed little-endian parameter payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ParamFrameKind {
    /// Complete table snapshot (`tag = 0x03`).
    Snapshot,
    /// Partial or full live parameter patch (`tag = 0x04`).
    Patch,
}

impl ParamFrameKind {
    pub const fn tag(self) -> u8 {
        match self {
            ParamFrameKind::Snapshot => TAG_PARAM_SNAPSHOT,
            ParamFrameKind::Patch => TAG_PARAM_PATCH,
        }
    }

    pub const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            TAG_PARAM_SNAPSHOT => Some(ParamFrameKind::Snapshot),
            TAG_PARAM_PATCH => Some(ParamFrameKind::Patch),
            _ => None,
        }
    }
}

/// Encodes `updates` into a deterministic little-endian framed payload (`[tag, version, count LE,
/// entries...]`) without heap allocation.
pub fn encode_param_frame(
    kind: ParamFrameKind,
    updates: &[ParamUpdate],
    buf: &mut [u8],
) -> Result<usize, WireError> {
    let count = u16::try_from(updates.len()).map_err(|_| WireError)?;
    let mut out = SliceWriter::new(buf);
    out.put(&[kind.tag(), WIRE_VERSION]);
    out.u16_le(count);
    for update in updates {
        update.encode_le(&mut out);
    }
    out.finish()
}

fn decode_param_frame_header(reader: &mut Reader<'_>) -> Result<(ParamFrameKind, u16), ParamError> {
    let kind = ParamFrameKind::from_tag(reader.u8()?).ok_or(ParamError::Malformed)?;
    let version = reader.u8()?;
    if version != WIRE_VERSION {
        return Err(ParamError::Malformed);
    }
    let count = reader.u16_le()?;
    Ok((kind, count))
}

/// Why a parameter wasn't changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[non_exhaustive]
pub enum ParamError {
    /// The value doesn't convert to the parameter's type.
    Type,
    /// The value is outside the parameter's range, or NaN.
    Range,
    /// There's no parameter with this id.
    Id,
    /// A message didn't decode.
    Malformed,
}

impl From<WireError> for ParamError {
    fn from(_: WireError) -> Self {
        ParamError::Malformed
    }
}

/// A parameter's type and inclusive range.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ParamSpec {
    pub kind: ScalarKind,
    pub min: Scalar,
    pub max: Scalar,
}

impl ParamSpec {
    /// A parameter that can take any value of `kind`.
    pub const fn full(kind: ScalarKind) -> ParamSpec {
        let (min, max) = Scalar::bounds(kind);
        ParamSpec { kind, min, max }
    }

    /// Converts `value` to the parameter's type and checks its range.
    pub fn check(&self, value: Scalar) -> Result<Scalar, ParamError> {
        let value = value.coerce(self.kind).ok_or(ParamError::Type)?;
        if self.min.le(value) && value.le(self.max) {
            Ok(value)
        } else {
            Err(ParamError::Range)
        }
    }
}

/// [`ParamSpec::check`], into the parameter's Rust type.
pub fn checked<T: ScalarType>(spec: &ParamSpec, value: Scalar) -> Result<T, ParamError> {
    T::from_scalar(spec.check(value)?).ok_or(ParamError::Type)
}

/// A graph with parameters. A setter takes `&mut self`, so it can't run inside a tick, and a new
/// value is used from the next tick on.
pub trait Tunable {
    fn set_param(&mut self, id: u16, value: Scalar) -> Result<(), ParamError>;

    /// The current value.
    fn param(&self, id: u16) -> Option<Scalar>;

    /// Decodes a [`ParamUpdate`] and applies it.
    fn apply_update(&mut self, message: &[u8]) -> Result<(), ParamError> {
        let update = ParamUpdate::decode(message)?;
        self.set_param(update.id, update.value)
    }

    /// Decodes zero or more concatenated [`ParamUpdate`] messages from one byte payload and
    /// applies them in order, returning how many updates were applied.
    ///
    /// Wire framing is checked across the whole payload before any parameter changes, so a
    /// truncated or malformed frame leaves every parameter untouched. A single message from
    /// [`ParamUpdate::to_slice`] or `param_host::encode_update` is also accepted.
    fn apply_updates(&mut self, message: &[u8]) -> Result<usize, ParamError> {
        let mut scan = Reader::new(message);
        let mut count = 0usize;
        while !scan.rest().is_empty() {
            ParamUpdate::decode_from(&mut scan)?;
            count += 1;
        }
        let mut reader = Reader::new(message);
        while !reader.rest().is_empty() {
            let update = ParamUpdate::decode_from(&mut reader)?;
            self.set_param(update.id, update.value)?;
        }
        Ok(count)
    }

    /// Writes every parameter (`0..` until [`Self::param`] returns `None`) as concatenated
    /// [`ParamUpdate`] messages into `buf` and returns the encoded length.
    fn encode_snapshot(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        for id in 0..=u16::MAX {
            let Some(value) = self.param(id) else {
                break;
            };
            ParamUpdate { id, value }.encode(&mut out);
        }
        out.finish()
    }

    /// Writes every parameter (`0..` until [`Self::param`] returns `None`) as a deterministic
    /// little-endian framed snapshot (`tag = 0x03`, `version = 1`, `count: u16 LE`, entries).
    fn encode_snapshot_frame(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut count = 0u16;
        for id in 0..=u16::MAX {
            if self.param(id).is_none() {
                break;
            }
            count = count.checked_add(1).ok_or(WireError)?;
        }
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_PARAM_SNAPSHOT, WIRE_VERSION]);
        out.u16_le(count);
        for id in 0..count {
            let value = self.param(id).ok_or(WireError)?;
            ParamUpdate { id, value }.encode_le(&mut out);
        }
        out.finish()
    }

    /// Decodes a deterministic little-endian framed parameter patch (`0x04`) or snapshot (`0x03`)
    /// and applies all entries in order, returning `(kind, count)`.
    ///
    /// Wire framing is verified across the entire payload before any parameter changes.
    fn apply_param_frame(&mut self, frame: &[u8]) -> Result<(ParamFrameKind, usize), ParamError> {
        let mut scan = Reader::new(frame);
        let (kind, count) = decode_param_frame_header(&mut scan)?;
        for _ in 0..count {
            ParamUpdate::decode_from_le(&mut scan)?;
        }
        scan.finish()?;

        let mut reader = Reader::new(frame);
        let _ = decode_param_frame_header(&mut reader)?;
        for _ in 0..count {
            let update = ParamUpdate::decode_from_le(&mut reader)?;
            self.set_param(update.id, update.value)?;
        }
        Ok((kind, usize::from(count)))
    }
}

/// The message that sets one parameter: the id, then the [`ScalarKind`] tag, then the value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ParamUpdate {
    pub id: u16,
    pub value: Scalar,
}

impl ParamUpdate {
    /// The longest encoding.
    pub const MAX_LEN: usize = 14;

    /// Decodes one update from `reader`, leaving any following bytes unread.
    pub fn decode_from(reader: &mut Reader<'_>) -> Result<ParamUpdate, ParamError> {
        Ok(ParamUpdate {
            id: reader.u16()?,
            value: reader.scalar()?,
        })
    }

    /// Decodes one fixed-width little-endian update (`id: u16 LE`, `kind: u8`, value LE).
    pub fn decode_from_le(reader: &mut Reader<'_>) -> Result<ParamUpdate, ParamError> {
        Ok(ParamUpdate {
            id: reader.u16_le()?,
            value: reader.scalar_le()?,
        })
    }

    pub fn decode(message: &[u8]) -> Result<ParamUpdate, ParamError> {
        let mut reader = Reader::new(message);
        let update = Self::decode_from(&mut reader)?;
        reader.finish()?;
        Ok(update)
    }

    pub fn encode(&self, out: &mut impl Write) {
        out.varint(self.id.into());
        out.scalar(self.value);
    }

    /// Encodes this update in fixed-width little-endian form (`id: u16 LE`, `kind: u8`, value LE).
    pub fn encode_le(&self, out: &mut impl Write) {
        out.u16_le(self.id);
        out.scalar_le(self.value);
    }

    /// Writes the message into `buf` and says how long it is.
    pub fn to_slice(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        self.encode(&mut out);
        out.finish()
    }
}

/// A fixed-size, heap-free [`Tunable`] backed by a static `[ParamSpec; N]` schema.
///
/// Gives bare-metal firmware drop-in parameter storage without generated code or proc macros:
/// construct with [`Self::new`] in a `const`/`static` or on the stack, read typed values via
/// [`Self::get`], apply single or batched host updates via [`Tunable::apply_update`] /
/// [`Tunable::apply_updates`], publish full snapshots with [`Tunable::encode_snapshot_frame`], or
/// emit minimal dirty-only `0x04` patches with [`Self::encode_dirty_patch_frame`].
#[derive(Clone, Copy, Debug)]
pub struct ParamTable<const N: usize> {
    specs: &'static [ParamSpec; N],
    values: [Scalar; N],
    dirty_mask: u64,
    dirty_overflow: bool,
}

impl<const N: usize> PartialEq for ParamTable<N> {
    fn eq(&self, other: &Self) -> bool {
        self.specs == other.specs && self.values == other.values
    }
}

impl<const N: usize> ParamTable<N> {
    /// Worst-case byte length of [`Tunable::encode_snapshot`] for `N` parameters.
    pub const MAX_SNAPSHOT_LEN: usize = N * ParamUpdate::MAX_LEN;
    /// Worst-case byte length of a framed LE snapshot/patch ([`Tunable::encode_snapshot_frame`]).
    pub const WIRE_FRAME_MAX_LEN: usize = PARAM_FRAME_HEADER_LEN + N * PARAM_ENTRY_MAX_LEN;

    /// Builds a table with `defaults` (all dirty bits cleared). `const fn` so a table can sit in a
    /// `static` with no setup.
    ///
    /// Use [`Self::try_new`] when `defaults` should be checked and coerced against `specs`.
    pub const fn new(specs: &'static [ParamSpec; N], defaults: [Scalar; N]) -> Self {
        Self {
            specs,
            values: defaults,
            dirty_mask: 0,
            dirty_overflow: false,
        }
    }

    /// Builds a table after checking and coercing every default against its [`ParamSpec`].
    pub fn try_new(
        specs: &'static [ParamSpec; N],
        mut defaults: [Scalar; N],
    ) -> Result<Self, ParamError> {
        for (spec, value) in specs.iter().zip(defaults.iter_mut()) {
            *value = spec.check(*value)?;
        }
        Ok(Self {
            specs,
            values: defaults,
            dirty_mask: 0,
            dirty_overflow: false,
        })
    }

    pub const fn specs(&self) -> &'static [ParamSpec; N] {
        self.specs
    }

    pub const fn values(&self) -> &[Scalar; N] {
        &self.values
    }

    pub const fn len(&self) -> usize {
        N
    }

    pub const fn is_empty(&self) -> bool {
        N == 0
    }

    /// Bitmask of slots `0..64` modified since creation or the last [`Self::clear_dirty`].
    #[inline]
    pub const fn dirty_mask(&self) -> u64 {
        self.dirty_mask
    }

    /// Returns `true` if any slot has changed since creation or the last [`Self::clear_dirty`].
    #[inline]
    pub const fn has_dirty(&self) -> bool {
        self.dirty_mask != 0 || self.dirty_overflow
    }

    /// Marks slot `id` dirty (`id >= N` is ignored).
    #[inline]
    pub fn mark_dirty(&mut self, id: usize) {
        if id >= N {
            return;
        }
        if id < 64 {
            self.dirty_mask |= 1u64 << id;
        } else {
            self.dirty_overflow = true;
        }
    }

    /// Marks every slot (`0..N`) dirty.
    pub fn mark_all_dirty(&mut self) {
        if N == 0 {
            return;
        }
        if N >= 64 {
            self.dirty_mask = u64::MAX;
            self.dirty_overflow = N > 64;
        } else {
            self.dirty_mask = (1u64 << N) - 1;
            self.dirty_overflow = false;
        }
    }

    /// Clears all dirty bits.
    #[inline]
    pub fn clear_dirty(&mut self) {
        self.dirty_mask = 0;
        self.dirty_overflow = false;
    }

    #[inline]
    fn is_slot_dirty(&self, id: usize) -> bool {
        if id < 64 {
            (self.dirty_mask & (1u64 << id)) != 0
        } else {
            self.dirty_overflow
        }
    }

    /// Encodes only the currently dirty slots into a deterministic little-endian `0x04` patch
    /// frame (`Ok(None)` when no slots are dirty).
    ///
    /// Leaves dirty bits intact so the caller can call [`Self::clear_dirty`] once transmission
    /// succeeds (or use [`Self::take_dirty_patch_frame`] to encode and clear atomically).
    pub fn encode_dirty_patch_frame(&self, buf: &mut [u8]) -> Result<Option<usize>, WireError> {
        if !self.has_dirty() {
            return Ok(None);
        }
        let mut count = 0u16;
        for id in 0..N {
            if self.is_slot_dirty(id) {
                count = count.checked_add(1).ok_or(WireError)?;
            }
        }
        if count == 0 {
            return Ok(None);
        }
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_PARAM_PATCH, WIRE_VERSION]);
        out.u16_le(count);
        for (id, &value) in self.values.iter().enumerate() {
            if self.is_slot_dirty(id) {
                let id = u16::try_from(id).map_err(|_| WireError)?;
                ParamUpdate { id, value }.encode_le(&mut out);
            }
        }
        out.finish().map(Some)
    }

    /// Encodes dirty slots via [`Self::encode_dirty_patch_frame`] and clears dirty bits on
    /// success. If encoding fails (for example `buf` is too small), dirty bits remain set.
    pub fn take_dirty_patch_frame(&mut self, buf: &mut [u8]) -> Result<Option<usize>, WireError> {
        let len = self.encode_dirty_patch_frame(buf)?;
        if len.is_some() {
            self.clear_dirty();
        }
        Ok(len)
    }

    /// Reads parameter `id` as `T`, returning `None` if `id` is out of range or has another type.
    pub fn get<T: ScalarType>(&self, id: usize) -> Option<T> {
        self.values.get(id).copied().and_then(T::from_scalar)
    }

    /// Validates `value` against `specs[id]` and updates parameter `id`.
    pub fn set<T: ScalarType>(&mut self, id: usize, value: T) -> Result<(), ParamError> {
        let id = u16::try_from(id).map_err(|_| ParamError::Id)?;
        self.set_param(id, value.into_scalar())
    }
}

impl<const N: usize> Tunable for ParamTable<N> {
    fn set_param(&mut self, id: u16, value: Scalar) -> Result<(), ParamError> {
        let at = usize::from(id);
        let spec = self.specs.get(at).ok_or(ParamError::Id)?;
        let next = spec.check(value)?;
        let prev = self.values[at];
        self.values[at] = next;
        if prev.kind() != next.kind() || prev.bits() != next.bits() {
            self.mark_dirty(at);
        }
        Ok(())
    }

    fn param(&self, id: u16) -> Option<Scalar> {
        self.values.get(usize::from(id)).copied()
    }

    /// Validates framing, ids, types, and ranges across every update in `message` before mutating
    /// any parameter, so a bad batch leaves the whole table unchanged.
    fn apply_updates(&mut self, message: &[u8]) -> Result<usize, ParamError> {
        let mut scan = Reader::new(message);
        let mut count = 0usize;
        while !scan.rest().is_empty() {
            let update = ParamUpdate::decode_from(&mut scan)?;
            let spec = self
                .specs
                .get(usize::from(update.id))
                .ok_or(ParamError::Id)?;
            spec.check(update.value)?;
            count += 1;
        }
        let mut reader = Reader::new(message);
        while !reader.rest().is_empty() {
            let update = ParamUpdate::decode_from(&mut reader)?;
            self.set_param(update.id, update.value)?;
        }
        Ok(count)
    }

    /// Atomically validates framing, ids, types, and ranges across every entry in a framed
    /// little-endian patch (`0x04`) or snapshot (`0x03`) before mutating any parameter.
    fn apply_param_frame(&mut self, frame: &[u8]) -> Result<(ParamFrameKind, usize), ParamError> {
        let mut scan = Reader::new(frame);
        let (kind, count) = decode_param_frame_header(&mut scan)?;
        for _ in 0..count {
            let update = ParamUpdate::decode_from_le(&mut scan)?;
            let spec = self
                .specs
                .get(usize::from(update.id))
                .ok_or(ParamError::Id)?;
            spec.check(update.value)?;
        }
        scan.finish()?;

        let mut reader = Reader::new(frame);
        let _ = decode_param_frame_header(&mut reader)?;
        for _ in 0..count {
            let update = ParamUpdate::decode_from_le(&mut reader)?;
            self.set_param(update.id, update.value)?;
        }
        Ok((kind, usize::from(count)))
    }
}
