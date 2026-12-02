//! Zero-alloc Castagnoli CRC-32C checksum and schema-checked non-volatile parameter persistence
//! blobs (`DLNV`, version `1`) for bare-metal flash / NVS / EEPROM storage.
//!
//! Layout (`12`-byte header + framed `0x03` LE parameter payload + `4`-byte trailing CRC-32C):
//! - `0..4`: magic `b"DLNV"`
//! - `4`: format version (`1`)
//! - `5`: reserved (`0`)
//! - `6..8`: `payload_len` (`u16` LE)
//! - `8..12`: `schema_hash` (`u32` LE CRC-32C over `ParamSpec` count, ids, kinds, min/max ranges)
//! - `12..12 + payload_len`: framed `0x03` LE parameter snapshot
//! - `12 + payload_len..16 + payload_len`: Castagnoli CRC-32C (`u32` LE) over all preceding bytes

#[cfg(feature = "chip-params")]
use super::param::{ParamError, ParamSpec, ParamTable, Tunable};
#[cfg(feature = "chip-params")]
use super::wire::TAG_PARAM_SNAPSHOT;

/// Reflected Castagnoli CRC-32C polynomial (`x^32 + x^28 + x^27 + x^26 + x^25 + x^23 + x^22 +
/// x^20 + x^19 + x^18 + x^14 + x^13 + x^11 + x^10 + x^9 + x^8 + x^6 + 1`).
const CRC32C_POLY_REFLECTED: u32 = 0x82F6_3B78;

/// Four-byte magic prefix for Daedalus non-volatile parameter blobs.
pub const NV_BLOB_MAGIC: [u8; 4] = *b"DLNV";
/// Current non-volatile parameter blob format version.
pub const NV_BLOB_VERSION: u8 = 1;
/// Header length in bytes (`magic(4) + version(1) + reserved(1) + payload_len(2) + schema_hash(4)`).
pub const NV_BLOB_HEADER_LEN: usize = 12;
/// Trailing CRC-32C checksum length in bytes.
pub const NV_BLOB_TRAILER_LEN: usize = 4;
/// Total fixed framing overhead in bytes (`header + trailer = 16`).
pub const NV_BLOB_OVERHEAD: usize = NV_BLOB_HEADER_LEN + NV_BLOB_TRAILER_LEN;

/// 16-entry nibble lookup table (`64` bytes `.rodata`, 1 cache line, zero RAM) for Castagnoli
/// CRC-32C (`0x82F6_3B78`), used on flash-constrained `#![no_std]` builds.
#[cfg(not(feature = "std"))]
const CRC32C_NIBBLE_LUT: [u32; 16] = {
    let mut table = [0u32; 16];
    let mut idx = 0usize;
    while idx < 16 {
        let mut c = idx as u32;
        let mut bit = 0;
        while bit < 4 {
            let mask = (c & 1).wrapping_neg();
            c = (c >> 1) ^ (CRC32C_POLY_REFLECTED & mask);
            bit += 1;
        }
        table[idx] = c;
        idx += 1;
    }
    table
};

/// 4-way slice-by-4 lookup tables (`4` KiB `.rodata`, zero RAM, `const fn`) for host builds.
#[cfg(feature = "std")]
const CRC32C_SLICE4: [[u32; 256]; 4] = {
    let mut t = [[0u32; 256]; 4];
    let mut i = 0usize;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            let mask = (c & 1).wrapping_neg();
            c = (c >> 1) ^ (CRC32C_POLY_REFLECTED & mask);
            bit += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut s = 1usize;
    while s < 4 {
        let mut i = 0usize;
        while i < 256 {
            let prev = t[s - 1][i];
            t[s][i] = (prev >> 8) ^ t[0][(prev & 0xff) as usize];
            i += 1;
        }
        s += 1;
    }
    t
};

/// Updates a running Castagnoli CRC-32C state (`init = 0xFFFF_FFFF`) with `bytes`.
///
/// Uses a `64`-byte nibble table on `#![no_std]` MCU builds and a branchless `const fn`
/// slice-by-4 table on host (`std`) builds. Zero RAM, zero `unsafe`.
#[cfg(not(feature = "std"))]
#[inline]
pub const fn crc32c_update(mut crc: u32, bytes: &[u8]) -> u32 {
    let mut i = 0;
    while i < bytes.len() {
        crc ^= bytes[i] as u32;
        crc = (crc >> 4) ^ CRC32C_NIBBLE_LUT[(crc & 0x0f) as usize];
        crc = (crc >> 4) ^ CRC32C_NIBBLE_LUT[(crc & 0x0f) as usize];
        i += 1;
    }
    crc
}

/// Updates a running Castagnoli CRC-32C state (`init = 0xFFFF_FFFF`) with `bytes`.
///
/// Uses a `64`-byte nibble table on `#![no_std]` MCU builds and a branchless `const fn`
/// slice-by-4 table on host (`std`) builds. Zero RAM, zero `unsafe`.
#[cfg(feature = "std")]
#[inline]
pub const fn crc32c_update(mut crc: u32, bytes: &[u8]) -> u32 {
    let mut i = 0;
    while i + 4 <= bytes.len() {
        let word = u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]);
        crc ^= word;
        crc = CRC32C_SLICE4[3][(crc & 0xff) as usize]
            ^ CRC32C_SLICE4[2][((crc >> 8) & 0xff) as usize]
            ^ CRC32C_SLICE4[1][((crc >> 16) & 0xff) as usize]
            ^ CRC32C_SLICE4[0][(crc >> 24) as usize];
        i += 4;
    }
    while i < bytes.len() {
        crc = (crc >> 8) ^ CRC32C_SLICE4[0][((crc ^ (bytes[i] as u32)) & 0xff) as usize];
        i += 1;
    }
    crc
}

/// Computes the standard Castagnoli CRC-32C checksum over `bytes` (RFC 3720 check value for
/// `b"123456789"` is `0xE306_9283`). Zero RAM; `const fn`.
#[inline]
pub const fn crc32c(bytes: &[u8]) -> u32 {
    !crc32c_update(0xFFFF_FFFF, bytes)
}

/// Error returned when encoding or restoring a non-volatile parameter blob (`DLNV`).
#[cfg(feature = "chip-params")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum NvBlobError {
    /// Caller buffer is too small to hold the serialized blob.
    BufferTooSmall,
    /// Input bytes are truncated, carry wrong magic/version/length, or have an invalid payload.
    Malformed,
    /// Trailing Castagnoli CRC-32C checksum did not match (corrupt storage bytes).
    BadCrc,
    /// Stored `schema_hash` does not match this firmware's `ParamSpec` definitions.
    SchemaMismatch { expected: u32, found: u32 },
    /// A parameter value failed type or range validation.
    Param(ParamError),
}

#[cfg(feature = "chip-params")]
impl From<ParamError> for NvBlobError {
    fn from(err: ParamError) -> Self {
        Self::Param(err)
    }
}

/// Computes a deterministic 32-bit schema hash (Castagnoli CRC-32C) over a slice of [`ParamSpec`]
/// entries covering parameter count, each parameter's id (`0..specs.len()`), [`super::ScalarKind`],
/// and exact `min`/`max` bit representations.
///
/// Any change to parameter count, order, type, or range produces a different schema hash so stale
/// blobs persisted by an earlier firmware build are rejected safely on boot.
#[cfg(feature = "chip-params")]
pub const fn param_schema_hash(specs: &[ParamSpec]) -> u32 {
    let mut crc = 0xFFFF_FFFF;
    crc = crc32c_update(crc, &(specs.len() as u16).to_le_bytes());
    let mut i = 0;
    while i < specs.len() {
        let spec = specs[i];
        crc = crc32c_update(crc, &(i as u16).to_le_bytes());
        crc = crc32c_update(crc, &[spec.kind as u8]);
        crc = crc32c_update(crc, &spec.min.bits().to_le_bytes());
        crc = crc32c_update(crc, &spec.max.bits().to_le_bytes());
        i += 1;
    }
    !crc
}

#[cfg(feature = "chip-params")]
impl<const N: usize> ParamTable<N> {
    /// Maximum encoded byte length of a `DLNV` persistence blob for this table (`16` B framing
    /// overhead + [`Self::WIRE_FRAME_MAX_LEN`]).
    pub const NV_BLOB_MAX_LEN: usize = NV_BLOB_OVERHEAD + Self::WIRE_FRAME_MAX_LEN;

    /// Deterministic 32-bit schema hash over this table's [`ParamSpec`] ids, kinds, and ranges.
    #[inline]
    pub const fn schema_hash(&self) -> u32 {
        param_schema_hash(self.specs())
    }

    /// Encodes all parameter values into a CRC-32C-protected, schema-tagged `DLNV` non-volatile
    /// persistence blob inside `out` and returns the exact byte length written.
    pub fn encode_nv_blob(&self, out: &mut [u8]) -> Result<usize, NvBlobError> {
        if out.len() < NV_BLOB_OVERHEAD {
            return Err(NvBlobError::BufferTooSmall);
        }
        let payload_cap = out.len() - NV_BLOB_OVERHEAD;
        let payload_len = self
            .encode_snapshot_frame(&mut out[NV_BLOB_HEADER_LEN..NV_BLOB_HEADER_LEN + payload_cap])
            .map_err(|_| NvBlobError::BufferTooSmall)?;
        let payload_len_u16 =
            u16::try_from(payload_len).map_err(|_| NvBlobError::BufferTooSmall)?;

        out[0..4].copy_from_slice(&NV_BLOB_MAGIC);
        out[4] = NV_BLOB_VERSION;
        out[5] = 0;
        out[6..8].copy_from_slice(&payload_len_u16.to_le_bytes());
        out[8..12].copy_from_slice(&self.schema_hash().to_le_bytes());

        let body_end = NV_BLOB_HEADER_LEN + payload_len;
        let checksum = crc32c(&out[..body_end]);
        out[body_end..body_end + NV_BLOB_TRAILER_LEN].copy_from_slice(&checksum.to_le_bytes());
        Ok(body_end + NV_BLOB_TRAILER_LEN)
    }

    /// Validates and atomically restores a `DLNV` persistence blob whose exact length matches
    /// `blob.len()`. Returns the number of restored parameters and clears dirty bits on success.
    ///
    /// On any error (corrupt magic/length, CRC mismatch, schema mismatch, or out-of-range value),
    /// existing parameter values remain untouched.
    pub fn apply_nv_blob(&mut self, blob: &[u8]) -> Result<usize, NvBlobError> {
        let (applied, total) = self.apply_nv_blob_inner(blob, true)?;
        debug_assert_eq!(total, blob.len());
        Ok(applied)
    }

    /// Validates and atomically restores a self-delimited `DLNV` blob from the prefix of a larger
    /// fixed-size flash/EEPROM buffer (e.g. a sector padded with erased `0xFF` bytes).
    ///
    /// Returns `Ok((applied_count, blob_len_bytes))` and clears dirty bits on success.
    pub fn apply_nv_blob_prefix(&mut self, storage: &[u8]) -> Result<(usize, usize), NvBlobError> {
        self.apply_nv_blob_inner(storage, false)
    }

    fn apply_nv_blob_inner(
        &mut self,
        blob: &[u8],
        exact_len: bool,
    ) -> Result<(usize, usize), NvBlobError> {
        if blob.len() < NV_BLOB_OVERHEAD {
            return Err(NvBlobError::Malformed);
        }
        if blob[0..4] != NV_BLOB_MAGIC || blob[4] != NV_BLOB_VERSION || blob[5] != 0 {
            return Err(NvBlobError::Malformed);
        }
        let payload_len = usize::from(u16::from_le_bytes([blob[6], blob[7]]));
        let body_end = NV_BLOB_HEADER_LEN
            .checked_add(payload_len)
            .ok_or(NvBlobError::Malformed)?;
        let total_len = body_end
            .checked_add(NV_BLOB_TRAILER_LEN)
            .ok_or(NvBlobError::Malformed)?;
        if exact_len {
            if blob.len() != total_len {
                return Err(NvBlobError::Malformed);
            }
        } else if blob.len() < total_len {
            return Err(NvBlobError::Malformed);
        }

        let stored_crc = u32::from_le_bytes([
            blob[body_end],
            blob[body_end + 1],
            blob[body_end + 2],
            blob[body_end + 3],
        ]);
        let computed_crc = crc32c(&blob[..body_end]);
        if stored_crc != computed_crc {
            return Err(NvBlobError::BadCrc);
        }

        let found_hash = u32::from_le_bytes([blob[8], blob[9], blob[10], blob[11]]);
        let expected_hash = self.schema_hash();
        if found_hash != expected_hash {
            return Err(NvBlobError::SchemaMismatch {
                expected: expected_hash,
                found: found_hash,
            });
        }

        let payload = &blob[NV_BLOB_HEADER_LEN..body_end];
        if payload.first().copied() != Some(TAG_PARAM_SNAPSHOT) {
            return Err(NvBlobError::Malformed);
        }
        let (_, applied) = self.apply_param_frame(payload)?;
        self.clear_dirty();
        Ok((applied, total_len))
    }
}
