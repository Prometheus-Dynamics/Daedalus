//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` CRC-32C-authenticated
//! circular crash/event/telemetry ring buffer ([`McuNvramRingLog`]) for RTC retention RAM or
//! NVS flash blobs surviving warm resets.
//!
//! Each slot is an exact `32`-byte `#[repr(C)]` [`NvramEventRecord`] (little-endian wire layout,
//! zero padding, Castagnoli CRC-32C over bytes `0..28`). On boot, [`McuNvramRingLog::recover_from_bytes`]
//! scans the raw byte image, discards torn or corrupted slots (counting `corrupt_discarded`),
//! restores exact head/tail/next-sequence order across wraparound, and exposes chronological
//! iteration ([`McuNvramRingLog::iter_recent`]), [`NvramRingSnapshot`], and zero-`core::fmt`
//! compact JSON via [`write_nvram_ring_json`].

use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default ring capacity (`32` slots = `1024` bytes of retention RAM / NVS).
pub const DEFAULT_NVRAM_RING_SLOTS: usize = 32;
/// 2-byte magic prefix for [`NvramEventRecord`] (`"DR"`).
pub const NVRAM_RECORD_MAGIC: [u8; 2] = *b"DR";
/// Current wire format version for [`NvramEventRecord`].
pub const NVRAM_RECORD_VERSION: u8 = 1;
/// Exact binary and struct size of [`NvramEventRecord`] in bytes (`32`).
pub const NVRAM_RECORD_LEN: usize = 32;
/// Number of variants in [`NvramEventKind`].
pub const NVRAM_EVENT_KIND_COUNT: usize = 9;

/// Persistent event classification stored inside each `32`-byte [`NvramEventRecord`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum NvramEventKind {
    #[default]
    Boot = 0,
    WdtStarve = 1,
    CameraFault = 2,
    ThermalCritical = 3,
    OtaConfirm = 4,
    OtaRollback = 5,
    LinkFailover = 6,
    CalibSaved = 7,
    Custom = 8,
}

impl NvramEventKind {
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Boot),
            1 => Some(Self::WdtStarve),
            2 => Some(Self::CameraFault),
            3 => Some(Self::ThermalCritical),
            4 => Some(Self::OtaConfirm),
            5 => Some(Self::OtaRollback),
            6 => Some(Self::LinkFailover),
            7 => Some(Self::CalibSaved),
            8 => Some(Self::Custom),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Boot => "boot",
            Self::WdtStarve => "wdt_starve",
            Self::CameraFault => "camera_fault",
            Self::ThermalCritical => "thermal_critical",
            Self::OtaConfirm => "ota_confirm",
            Self::OtaRollback => "ota_rollback",
            Self::LinkFailover => "link_failover",
            Self::CalibSaved => "calib_saved",
            Self::Custom => "custom",
        }
    }
}

/// Failure returned when encoding or decoding a `32`-byte [`NvramEventRecord`] or ring image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum NvramRecordError {
    BufferTooSmall,
    InvalidLength,
    ErasedSlot,
    BadMagic,
    UnsupportedVersion,
    InvalidKind,
    BadCrc,
}

/// Fixed `32`-byte `#[repr(C)]` CRC-32C-authenticated NVRAM event record (zero padding).
///
/// Little-endian wire layout (`32` bytes):
/// - `0..2`: `magic = b"DR"`
/// - `2`: `version = 1`
/// - `3`: `event_kind` (`NvramEventKind as u8`)
/// - `4..6`: `code` (`u16` LE)
/// - `6..8`: `flags` (`u16` LE)
/// - `8..12`: `seq` (`u32` LE, monotonic wrapping sequence number)
/// - `12..16`: `uptime_ms` (`u32` LE)
/// - `16..20`: `arg0` (`u32` LE)
/// - `20..24`: `arg1` (`u32` LE)
/// - `24..28`: `reserved` (`u32` LE, `0`)
/// - `28..32`: `crc32c` (`u32` LE, Castagnoli CRC-32C over bytes `0..28`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(C)]
pub struct NvramEventRecord {
    pub magic: [u8; 2],
    pub version: u8,
    pub event_kind: u8,
    pub code: u16,
    pub flags: u16,
    pub seq: u32,
    pub uptime_ms: u32,
    pub arg0: u32,
    pub arg1: u32,
    pub reserved: u32,
    pub crc32c: u32,
}

const _: () = assert!(core::mem::size_of::<NvramEventRecord>() == NVRAM_RECORD_LEN);

impl Default for NvramEventRecord {
    fn default() -> Self {
        Self::EMPTY
    }
}

#[inline]
const fn put_u16_le(buf: &mut [u8], offset: usize, val: u16) {
    let b = val.to_le_bytes();
    buf[offset] = b[0];
    buf[offset + 1] = b[1];
}

#[inline]
const fn put_u32_le(buf: &mut [u8], offset: usize, val: u32) {
    let b = val.to_le_bytes();
    buf[offset] = b[0];
    buf[offset + 1] = b[1];
    buf[offset + 2] = b[2];
    buf[offset + 3] = b[3];
}

#[inline]
const fn get_u16_le(buf: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
const fn get_u32_le(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
    ])
}

#[inline]
const fn is_erased_slot(b: &[u8; NVRAM_RECORD_LEN]) -> bool {
    let first = b[0];
    if first != 0x00 && first != 0xFF {
        return false;
    }
    let mut i = 1;
    while i < NVRAM_RECORD_LEN {
        if b[i] != first {
            return false;
        }
        i += 1;
    }
    true
}

impl NvramEventRecord {
    /// Zeroed empty slot placeholder (`is_valid() == false`).
    pub const EMPTY: Self = Self {
        magic: [0, 0],
        version: 0,
        event_kind: 0,
        code: 0,
        flags: 0,
        seq: 0,
        uptime_ms: 0,
        arg0: 0,
        arg1: 0,
        reserved: 0,
        crc32c: 0,
    };

    /// Constructs a CRC-32C-authenticated `32`-byte [`NvramEventRecord`] (`const fn`).
    pub const fn new(
        kind: NvramEventKind,
        code: u16,
        flags: u16,
        seq: u32,
        uptime_ms: u32,
        arg0: u32,
        arg1: u32,
    ) -> Self {
        let mut rec = Self {
            magic: NVRAM_RECORD_MAGIC,
            version: NVRAM_RECORD_VERSION,
            event_kind: kind.as_u8(),
            code,
            flags,
            seq,
            uptime_ms,
            arg0,
            arg1,
            reserved: 0,
            crc32c: 0,
        };
        let payload = rec.payload_bytes();
        rec.crc32c = crc32c(&payload);
        rec
    }

    #[inline]
    pub const fn kind(&self) -> Option<NvramEventKind> {
        NvramEventKind::from_u8(self.event_kind)
    }

    #[inline]
    const fn payload_bytes(&self) -> [u8; 28] {
        let mut b = [0u8; 28];
        b[0] = self.magic[0];
        b[1] = self.magic[1];
        b[2] = self.version;
        b[3] = self.event_kind;
        put_u16_le(&mut b, 4, self.code);
        put_u16_le(&mut b, 6, self.flags);
        put_u32_le(&mut b, 8, self.seq);
        put_u32_le(&mut b, 12, self.uptime_ms);
        put_u32_le(&mut b, 16, self.arg0);
        put_u32_le(&mut b, 20, self.arg1);
        put_u32_le(&mut b, 24, self.reserved);
        b
    }

    /// Verifies magic, version, event kind, and trailing Castagnoli CRC-32C (`const fn`).
    #[inline]
    pub const fn is_valid(&self) -> bool {
        if self.magic[0] != NVRAM_RECORD_MAGIC[0]
            || self.magic[1] != NVRAM_RECORD_MAGIC[1]
            || self.version != NVRAM_RECORD_VERSION
            || NvramEventKind::from_u8(self.event_kind).is_none()
        {
            return false;
        }
        let payload = self.payload_bytes();
        self.crc32c == crc32c(&payload)
    }

    /// Serializes this record to a `32`-byte little-endian array (`const fn`).
    pub const fn to_le_bytes(self) -> [u8; NVRAM_RECORD_LEN] {
        let payload = self.payload_bytes();
        let mut out = [0u8; NVRAM_RECORD_LEN];
        let mut i = 0;
        while i < 28 {
            out[i] = payload[i];
            i += 1;
        }
        put_u32_le(&mut out, 28, self.crc32c);
        out
    }

    /// Writes this record's `32`-byte LE wire encoding into `out`.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, NvramRecordError> {
        if out.len() < NVRAM_RECORD_LEN {
            return Err(NvramRecordError::BufferTooSmall);
        }
        let raw = self.to_le_bytes();
        let (dst, _) = out.split_at_mut(NVRAM_RECORD_LEN);
        dst.copy_from_slice(&raw);
        Ok(NVRAM_RECORD_LEN)
    }

    /// Decodes and validates a `32`-byte LE slot array (`const fn`).
    pub const fn from_le_bytes(b: &[u8; NVRAM_RECORD_LEN]) -> Result<Self, NvramRecordError> {
        if is_erased_slot(b) {
            return Err(NvramRecordError::ErasedSlot);
        }
        if b[0] != NVRAM_RECORD_MAGIC[0] || b[1] != NVRAM_RECORD_MAGIC[1] {
            return Err(NvramRecordError::BadMagic);
        }
        if b[2] != NVRAM_RECORD_VERSION {
            return Err(NvramRecordError::UnsupportedVersion);
        }
        if NvramEventKind::from_u8(b[3]).is_none() {
            return Err(NvramRecordError::InvalidKind);
        }
        let mut payload = [0u8; 28];
        let mut i = 0;
        while i < 28 {
            payload[i] = b[i];
            i += 1;
        }
        let crc = get_u32_le(b, 28);
        if crc != crc32c(&payload) {
            return Err(NvramRecordError::BadCrc);
        }
        Ok(Self {
            magic: [b[0], b[1]],
            version: b[2],
            event_kind: b[3],
            code: get_u16_le(b, 4),
            flags: get_u16_le(b, 6),
            seq: get_u32_le(b, 8),
            uptime_ms: get_u32_le(b, 12),
            arg0: get_u32_le(b, 16),
            arg1: get_u32_le(b, 20),
            reserved: get_u32_le(b, 24),
            crc32c: crc,
        })
    }

    /// Decodes and validates a `32`-byte LE slice.
    pub fn decode(bytes: &[u8]) -> Result<Self, NvramRecordError> {
        if bytes.len() != NVRAM_RECORD_LEN {
            return Err(NvramRecordError::InvalidLength);
        }
        let mut raw = [0u8; NVRAM_RECORD_LEN];
        raw.copy_from_slice(bytes);
        Self::from_le_bytes(&raw)
    }
}

/// Summary snapshot of [`McuNvramRingLog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NvramRingSnapshot {
    pub capacity: u16,
    pub valid_count: u16,
    pub corrupt_discarded: u32,
    pub next_seq: u32,
    pub head_slot: u16,
    pub has_records: bool,
    pub oldest_seq: u32,
    pub newest_seq: u32,
    pub total_pushed: u32,
    pub wrap_count: u32,
    pub kind_counts: [u32; NVRAM_EVENT_KIND_COUNT],
}

/// Zero-alloc chronological iterator returned by [`McuNvramRingLog::iter_recent`].
#[derive(Clone, Copy, Debug)]
pub struct NvramRingIter<'a, const SLOTS: usize> {
    log: &'a McuNvramRingLog<SLOTS>,
    step: usize,
    reverse: bool,
}

impl<'a, const SLOTS: usize> Iterator for NvramRingIter<'a, SLOTS> {
    type Item = NvramEventRecord;

    fn next(&mut self) -> Option<Self::Item> {
        if SLOTS == 0 {
            return None;
        }
        while self.step < SLOTS {
            let idx = if self.reverse {
                (self.log.write_cursor + SLOTS - 1 - self.step) % SLOTS
            } else {
                (self.log.write_cursor + self.step) % SLOTS
            };
            self.step += 1;
            if self.log.occupied[idx] {
                return Some(self.log.records[idx]);
            }
        }
        None
    }
}

/// Zero-alloc `#![no_std]` CRC-32C-authenticated circular NVRAM event ring log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuNvramRingLog<const SLOTS: usize = DEFAULT_NVRAM_RING_SLOTS> {
    records: [NvramEventRecord; SLOTS],
    occupied: [bool; SLOTS],
    write_cursor: usize,
    valid_count: usize,
    next_seq: u32,
    corrupt_discarded: u32,
    total_pushed: u32,
    wrap_count: u32,
}

impl<const SLOTS: usize> Default for McuNvramRingLog<SLOTS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const SLOTS: usize> McuNvramRingLog<SLOTS> {
    /// Creates an empty NVRAM ring log starting at sequence `1` (`const fn`).
    pub const fn new() -> Self {
        Self {
            records: [NvramEventRecord::EMPTY; SLOTS],
            occupied: [false; SLOTS],
            write_cursor: 0,
            valid_count: 0,
            next_seq: 1,
            corrupt_discarded: 0,
            total_pushed: 0,
            wrap_count: 0,
        }
    }

    /// Required raw byte length (`SLOTS * 32`) to hold the complete ring image.
    #[inline]
    pub const fn image_byte_len() -> usize {
        SLOTS * NVRAM_RECORD_LEN
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        SLOTS
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.valid_count
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.valid_count == 0
    }

    #[inline]
    pub const fn head_slot(&self) -> usize {
        self.write_cursor
    }

    #[inline]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    #[inline]
    pub const fn corrupt_discarded(&self) -> u32 {
        self.corrupt_discarded
    }

    /// Clears all in-memory records and counters (restarts at sequence `1`).
    pub fn clear(&mut self) {
        *self = Self::new();
    }

    /// Appends one authenticated event into the next circular slot, advancing monotonic `seq`
    /// (wrap-safe) and returning `(slot_index, record)`.
    ///
    /// Call `record.to_le_bytes()` to persist the `32`-byte LE slot into retention RAM or NVS,
    /// or use [`Self::write_slot_bytes`] to write directly into a flat byte image.
    pub fn push(
        &mut self,
        kind: NvramEventKind,
        code: u16,
        flags: u16,
        uptime_ms: u32,
        arg0: u32,
        arg1: u32,
    ) -> (usize, NvramEventRecord) {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        let rec = NvramEventRecord::new(kind, code, flags, seq, uptime_ms, arg0, arg1);
        self.total_pushed = self.total_pushed.saturating_add(1);

        if SLOTS == 0 {
            return (0, rec);
        }

        let slot = self.write_cursor;
        if self.occupied[slot] {
            self.wrap_count = self.wrap_count.saturating_add(1);
        } else {
            self.occupied[slot] = true;
            self.valid_count += 1;
        }
        self.records[slot] = rec;
        self.write_cursor = (slot + 1) % SLOTS;
        (slot, rec)
    }

    /// Atomically writes one `32`-byte LE record into `raw_image` at `slot * 32` without
    /// allocation (pair directly with the `(slot, rec)` returned by [`Self::push`]).
    pub fn write_slot_bytes(
        slot: usize,
        rec: &NvramEventRecord,
        raw_image: &mut [u8],
    ) -> Result<(), NvramRecordError> {
        if slot >= SLOTS || raw_image.len() < Self::image_byte_len() {
            return Err(NvramRecordError::BufferTooSmall);
        }
        let encoded = rec.to_le_bytes();
        let (_, tail) = raw_image.split_at_mut(slot * NVRAM_RECORD_LEN);
        let (dst, _) = tail.split_at_mut(NVRAM_RECORD_LEN);
        dst.copy_from_slice(&encoded);
        Ok(())
    }

    /// Encodes the full `SLOTS * 32`-byte LE ring image into `out` (zero-filled for empty slots).
    pub fn write_image(&self, out: &mut [u8]) -> Result<usize, NvramRecordError> {
        let need = Self::image_byte_len();
        if out.len() < need {
            return Err(NvramRecordError::BufferTooSmall);
        }
        let (mut rest, _) = out.split_at_mut(need);
        let mut i = 0;
        while i < SLOTS {
            let (slot_dst, next) = rest.split_at_mut(NVRAM_RECORD_LEN);
            if self.occupied[i] {
                slot_dst.copy_from_slice(&self.records[i].to_le_bytes());
            } else {
                slot_dst.fill(0);
            }
            rest = next;
            i += 1;
        }
        Ok(need)
    }

    /// Scans a retention-RAM or NVS image on boot, validates every `32`-byte slot via magic,
    /// version, event kind, and Castagnoli CRC-32C, silently discards torn/corrupt slots
    /// (incrementing `corrupt_discarded`), and restores exact circular head/tail/next-seq order
    /// across wraparound.
    pub fn recover_from_bytes(raw: &[u8]) -> Self {
        let mut log = Self::new();
        if SLOTS == 0 {
            return log;
        }

        let mut has_newest = false;
        let mut newest_slot = 0usize;
        let mut newest_seq = 0u32;

        let mut rest = raw;
        let mut i = 0;
        while i < SLOTS && rest.len() >= NVRAM_RECORD_LEN {
            let (chunk, next) = rest.split_at(NVRAM_RECORD_LEN);
            rest = next;
            let mut slot_bytes = [0u8; NVRAM_RECORD_LEN];
            slot_bytes.copy_from_slice(chunk);
            match NvramEventRecord::from_le_bytes(&slot_bytes) {
                Ok(rec) => {
                    log.records[i] = rec;
                    log.occupied[i] = true;
                    log.valid_count += 1;
                    if !has_newest || (rec.seq.wrapping_sub(newest_seq) as i32) > 0 {
                        has_newest = true;
                        newest_slot = i;
                        newest_seq = rec.seq;
                    }
                }
                Err(NvramRecordError::ErasedSlot) => {}
                Err(_) => {
                    log.corrupt_discarded = log.corrupt_discarded.saturating_add(1);
                }
            }
            i += 1;
        }

        if has_newest {
            log.write_cursor = (newest_slot + 1) % SLOTS;
            log.next_seq = newest_seq.wrapping_add(1);
        }
        log
    }

    /// Iterates valid retained events in chronological (oldest-to-newest) order with zero alloc.
    #[inline]
    pub fn iter_recent(&self) -> NvramRingIter<'_, SLOTS> {
        NvramRingIter {
            log: self,
            step: 0,
            reverse: false,
        }
    }

    /// Iterates valid retained events in reverse chronological (newest-to-oldest) order.
    #[inline]
    pub fn iter_newest_first(&self) -> NvramRingIter<'_, SLOTS> {
        NvramRingIter {
            log: self,
            step: 0,
            reverse: true,
        }
    }

    /// Returns the most recently pushed valid event, if any.
    #[inline]
    pub fn latest(&self) -> Option<NvramEventRecord> {
        self.iter_newest_first().next()
    }

    /// Returns a point-in-time summary snapshot of the ring buffer.
    pub fn snapshot(&self) -> NvramRingSnapshot {
        let mut kind_counts = [0u32; NVRAM_EVENT_KIND_COUNT];
        let mut oldest_seq = 0u32;
        let mut newest_seq = 0u32;
        let mut has_records = false;

        for rec in self.iter_recent() {
            if !has_records {
                oldest_seq = rec.seq;
                has_records = true;
            }
            newest_seq = rec.seq;
            if let Some(k) = rec.kind() {
                let idx = k.as_u8() as usize;
                kind_counts[idx] = kind_counts[idx].saturating_add(1);
            }
        }

        NvramRingSnapshot {
            capacity: SLOTS as u16,
            valid_count: self.valid_count as u16,
            corrupt_discarded: self.corrupt_discarded,
            next_seq: self.next_seq,
            head_slot: self.write_cursor as u16,
            has_records,
            oldest_seq,
            newest_seq,
            total_pushed: self.total_pushed,
            wrap_count: self.wrap_count,
            kind_counts,
        }
    }
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

/// Serializes [`McuNvramRingLog`] summary and up to `max_events` most-recent events in
/// chronological order (strictly omitting any `min` keys) with zero `core::fmt`, zero floats,
/// zero `div64`, and zero heap allocations.
pub fn write_nvram_ring_recent_json<const SLOTS: usize>(
    log: &McuNvramRingLog<SLOTS>,
    max_events: usize,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = log.snapshot();
    let mut w = ByteWriter::new(out);

    kv_u32(&mut w, b"{\"capacity\":", snap.capacity as u32)?;
    kv_u32(&mut w, b",\"valid\":", snap.valid_count as u32)?;
    kv_u32(&mut w, b",\"corrupt_discarded\":", snap.corrupt_discarded)?;
    kv_u32(&mut w, b",\"next_seq\":", snap.next_seq)?;
    kv_u32(&mut w, b",\"head_slot\":", snap.head_slot as u32)?;
    kv_u32(&mut w, b",\"oldest_seq\":", snap.oldest_seq)?;
    kv_u32(&mut w, b",\"newest_seq\":", snap.newest_seq)?;
    kv_u32(&mut w, b",\"total_pushed\":", snap.total_pushed)?;
    kv_u32(&mut w, b",\"wrap_count\":", snap.wrap_count)?;
    w.bytes(b",\"events\":[")?;

    let skip = log.len().saturating_sub(max_events);
    let mut emitted = 0usize;
    let mut seen = 0usize;
    for rec in log.iter_recent() {
        if seen < skip {
            seen += 1;
            continue;
        }
        seen += 1;
        if emitted > 0 {
            w.byte(b',')?;
        }
        let kind_str = rec.kind().unwrap_or(NvramEventKind::Custom).as_str();
        kv_u32(&mut w, b"{\"seq\":", rec.seq)?;
        w.bytes(b",\"kind\":\"")?;
        w.bytes(kind_str.as_bytes())?;
        kv_u32(&mut w, b"\",\"code\":", rec.code as u32)?;
        kv_u32(&mut w, b",\"flags\":", rec.flags as u32)?;
        kv_u32(&mut w, b",\"uptime_ms\":", rec.uptime_ms)?;
        kv_u32(&mut w, b",\"arg0\":", rec.arg0)?;
        kv_u32(&mut w, b",\"arg1\":", rec.arg1)?;
        w.byte(b'}')?;
        emitted += 1;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}

/// Serializes the full [`McuNvramRingLog`] summary and all retained chronological events as
/// compact single-line JSON (strictly omitting any `min` keys) with zero `core::fmt`, zero
/// floats, zero `div64`, and zero heap allocations.
pub fn write_nvram_ring_json<const SLOTS: usize>(
    log: &McuNvramRingLog<SLOTS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    write_nvram_ring_recent_json(log, SLOTS, out)
}
