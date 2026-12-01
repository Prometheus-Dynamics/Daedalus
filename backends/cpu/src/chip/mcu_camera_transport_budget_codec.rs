//! Lossless 56-byte `"DCT1"` Castagnoli CRC-32C binary wire codec and zero-`core::fmt`
//! `/v1/bench/camera-transport` JSON serializer for [`super::mcu_camera_transport_budget_monitor`]
//! (strictly omitting `min` fields/keys).

use super::mcu_camera_transport_budget_monitor::{
    CameraPixelEncoding, CameraTransportBudgetSnapshot, CameraTransportBudgetSummary,
    CameraTransportKind, CameraTransportLimiter,
};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Camera Transport Budget Summary frames (`"DCT1"`).
pub const DCT1_MAGIC: [u8; 4] = *b"DCT1";
/// Wire format version (`1`).
pub const DCT1_VERSION: u8 = 1;
/// Exact wire length in bytes (`52 B` payload + `4 B` Castagnoli CRC-32C = `56 B`).
pub const DCT1_WIRE_LEN: usize = 56;

/// Fail-closed validation error returned by [`encode_dct1`] and [`decode_dct1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dct1Error {
    /// Input or output slice has fewer than [`DCT1_WIRE_LEN`] (`56`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DCT1_MAGIC`] (`"DCT1"`).
    BadMagic,
    /// Version byte did not match [`DCT1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..52]`.
    BadCrc,
    /// Reserved flag bit or reserved header/tail bytes were non-zero.
    InvalidReserved,
    /// Unknown `CameraTransportKind` discriminant (`> 4`).
    InvalidTransport,
    /// `headroom_pct` fell outside `-100..=999`.
    InvalidHeadroom,
    /// `width == 0` or `height == 0`.
    InvalidGeometry,
    /// Detector timing stats violated `avg <= max` or `p99 <= max`.
    InvalidTimings,
    /// `effective_fps_x10` exceeded one of the active ceiling FPS values.
    InvalidCeilings,
}

/// Encodes `s` into a lossless 56-byte little-endian `"DCT1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_dct1(s: &CameraTransportBudgetSummary, out: &mut [u8]) -> Result<usize, Dct1Error> {
    if out.len() < DCT1_WIRE_LEN {
        return Err(Dct1Error::BufferTooShort);
    }
    validate_summary(s)?;

    let packed_enums = ((s.transport as u8) & 0x07)
        | (((s.encoding as u8) & 0x03) << 3)
        | (((s.limiting_factor as u8) & 0x03) << 5);

    let mut f = [0u8; DCT1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DCT1_MAGIC[i];
        i += 1;
    }
    f[4] = DCT1_VERSION;
    f[5] = packed_enums;
    // Bytes [6..8] remain 0 (reserved).

    let u16s = [
        s.width,
        s.height,
        s.target_fps_x10,
        s.transport_fps_x10,
        s.memory_fps_x10,
        s.compute_fps_x10,
        s.effective_fps_x10,
        s.headroom_pct as u16,
    ];
    i = 0;
    while i < u16s.len() {
        put_u16_le(&mut f, 8 + i * 2, u16s[i]);
        i += 1;
    }

    let u32s = [
        s.transport_bandwidth_kbps,
        s.net_memory_bandwidth_kbps,
        s.effective_frame_bytes,
        s.detector_avg_us,
        s.detector_p99_us,
        s.detector_max_us,
    ];
    i = 0;
    while i < u32s.len() {
        put_u32_le(&mut f, 24 + i * 4, u32s[i]);
        i += 1;
    }
    // Bytes [48..52] remain 0 (reserved).
    let crc = crc32c(&f[..52]);
    put_u32_le(&mut f, 52, crc);

    i = 0;
    while i < DCT1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DCT1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 56-byte `"DCT1"` Castagnoli CRC-32C frame into an exact
/// [`CameraTransportBudgetSummary`].
pub fn decode_dct1(wire: &[u8]) -> Result<CameraTransportBudgetSummary, Dct1Error> {
    if wire.len() < DCT1_WIRE_LEN {
        return Err(Dct1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DCT1_MAGIC[i] {
            return Err(Dct1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DCT1_VERSION {
        return Err(Dct1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..52]) != get_u32_le(wire, 52) {
        return Err(Dct1Error::BadCrc);
    }

    let packed = wire[5];
    if (packed & 0x80) != 0 || (wire[6] | wire[7] | wire[48] | wire[49] | wire[50] | wire[51]) != 0
    {
        return Err(Dct1Error::InvalidReserved);
    }

    let transport =
        CameraTransportKind::from_u8(packed & 0x07).ok_or(Dct1Error::InvalidTransport)?;
    let encoding = CameraPixelEncoding::from_u8((packed >> 3) & 0x03).unwrap_or_default();
    let limiting_factor = CameraTransportLimiter::from_u8((packed >> 5) & 0x03).unwrap_or_default();

    let s = CameraTransportBudgetSummary {
        transport,
        encoding,
        limiting_factor,
        width: get_u16_le(wire, 8),
        height: get_u16_le(wire, 10),
        target_fps_x10: get_u16_le(wire, 12),
        transport_fps_x10: get_u16_le(wire, 14),
        memory_fps_x10: get_u16_le(wire, 16),
        compute_fps_x10: get_u16_le(wire, 18),
        effective_fps_x10: get_u16_le(wire, 20),
        headroom_pct: get_u16_le(wire, 22) as i16,
        transport_bandwidth_kbps: get_u32_le(wire, 24),
        net_memory_bandwidth_kbps: get_u32_le(wire, 28),
        effective_frame_bytes: get_u32_le(wire, 32),
        detector_avg_us: get_u32_le(wire, 36),
        detector_p99_us: get_u32_le(wire, 40),
        detector_max_us: get_u32_le(wire, 44),
    };
    validate_summary(&s)?;
    Ok(s)
}

fn validate_summary(s: &CameraTransportBudgetSummary) -> Result<(), Dct1Error> {
    if s.width == 0 || s.height == 0 {
        return Err(Dct1Error::InvalidGeometry);
    }
    if s.headroom_pct < -100 || s.headroom_pct > 999 {
        return Err(Dct1Error::InvalidHeadroom);
    }
    if s.detector_avg_us > s.detector_max_us || s.detector_p99_us > s.detector_max_us {
        return Err(Dct1Error::InvalidTimings);
    }
    if s.effective_fps_x10 > s.transport_fps_x10
        || s.effective_fps_x10 > s.memory_fps_x10
        || (s.compute_fps_x10 > 0 && s.effective_fps_x10 > s.compute_fps_x10)
    {
        return Err(Dct1Error::InvalidCeilings);
    }
    Ok(())
}

const SNAP_U32_KEYS: [&[u8]; 12] = [
    b",\"width\":",
    b",\"height\":",
    b",\"target_fps_x10\":",
    b",\"transport_fps_x10\":",
    b",\"memory_fps_x10\":",
    b",\"compute_fps_x10\":",
    b",\"effective_fps_x10\":",
    b",\"transport_bandwidth_kbps\":",
    b",\"net_memory_bandwidth_kbps\":",
    b",\"display_scanout_kbps\":",
    b",\"effective_frame_bytes\":",
    b",\"peak_frame_bytes\":",
];

const DET_DIST_KEYS: [&[u8]; 7] = [
    b"{\"samples\":",
    b",\"avg\":",
    b",\"p50\":",
    b",\"p90\":",
    b",\"p99\":",
    b",\"max\":",
    b",\"lifetime_max\":",
];

/// Serializes [`CameraTransportBudgetSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/bench/camera-transport` (strictly omitting `min` keys).
pub fn write_camera_transport_budget_json(
    out: &mut [u8],
    snap: &CameraTransportBudgetSnapshot,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/bench/camera-transport\",\"transport\":\"")?;
    w.bytes(snap.transport.as_str().as_bytes())?;
    w.bytes(b"\",\"encoding\":\"")?;
    w.bytes(snap.encoding.as_str().as_bytes())?;
    w.bytes(b"\",\"limiting_factor\":\"")?;
    w.bytes(snap.limiting_factor.as_str().as_bytes())?;
    w.bytes(b"\",\"headroom_pct\":")?;
    w.i32(snap.headroom_pct as i32)?;
    write_kv_arrays(
        &mut w,
        &SNAP_U32_KEYS,
        &[
            snap.width as u32,
            snap.height as u32,
            snap.target_fps_x10 as u32,
            snap.transport_fps_x10 as u32,
            snap.memory_fps_x10 as u32,
            snap.compute_fps_x10 as u32,
            snap.effective_fps_x10 as u32,
            snap.transport_bandwidth_kbps,
            snap.net_memory_bandwidth_kbps,
            snap.display_scanout_kbps,
            snap.effective_frame_bytes,
            snap.peak_frame_bytes,
        ],
    )?;
    w.bytes(b",\"detector_us\":")?;
    let d = &snap.detector_us;
    write_kv_arrays(
        &mut w,
        &DET_DIST_KEYS,
        &[d.samples, d.avg, d.p50, d.p90, d.p99, d.max, d.lifetime_max],
    )?;
    w.bytes(b"}}")?;
    Ok(w.len())
}

fn write_kv_arrays<const N: usize>(
    w: &mut ByteWriter<'_>,
    keys: &[&[u8]; N],
    vals: &[u32; N],
) -> Result<(), WebFrameError> {
    let mut i = 0usize;
    while i < N {
        w.bytes(keys[i])?;
        w.u32(vals[i])?;
        i += 1;
    }
    Ok(())
}

#[inline]
fn put_u16_le(dst: &mut [u8], off: usize, v: u16) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
}

#[inline]
fn put_u32_le(dst: &mut [u8], off: usize, v: u32) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
    dst[off + 2] = b[2];
    dst[off + 3] = b[3];
}

#[inline]
fn get_u16_le(src: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([src[off], src[off + 1]])
}

#[inline]
fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}
