//! Lossless 56-byte `"DRS1"` Castagnoli CRC-32C binary wire codec and zero-`core::fmt`
//! `/v1/bench/resolution-scaling` JSON serializer for [`super::mcu_resolution_scaling_monitor`]
//! (strictly omitting `min` fields/keys).

use super::mcu_resolution_scaling_monitor::{
    ResScalingDistStats, ResolutionBottleneck, ResolutionScalingSnapshot, ResolutionScalingSummary,
};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Resolution Scaling Summary frames (`"DRS1"`).
pub const DRS1_MAGIC: [u8; 4] = *b"DRS1";
/// Wire format version (`1`).
pub const DRS1_VERSION: u8 = 1;
/// Exact wire length in bytes (`52 B` payload + `4 B` Castagnoli CRC-32C = `56 B`).
pub const DRS1_WIRE_LEN: usize = 56;

/// Fail-closed validation error returned by [`encode_drs1`] and [`decode_drs1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Drs1Error {
    /// Input or output slice has fewer than [`DRS1_WIRE_LEN`] (`56`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DRS1_MAGIC`] (`"DRS1"`).
    BadMagic,
    /// Version byte did not match [`DRS1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..52]`.
    BadCrc,
    /// Reserved header or tail bytes were non-zero.
    InvalidReserved,
    /// Unknown `ResolutionBottleneck` discriminant (`> 4`).
    InvalidBottleneck,
    /// One or more utilization permille fields exceeded `1_000`.
    InvalidPermille,
    /// Tier geometry contradicted `tier_count` or violated `lowest_pixels <= highest_pixels`.
    InvalidGeometry,
}

/// Encodes `s` into a lossless 56-byte little-endian `"DRS1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_drs1(s: &ResolutionScalingSummary, out: &mut [u8]) -> Result<usize, Drs1Error> {
    if out.len() < DRS1_WIRE_LEN {
        return Err(Drs1Error::BufferTooShort);
    }
    validate_summary(s)?;

    let mut f = [0u8; DRS1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DRS1_MAGIC[i];
        i += 1;
    }
    f[4] = DRS1_VERSION;
    f[5] = s.bottleneck as u8;
    f[6] = s.tier_count;
    f[7] = 0;

    let u16s = [
        s.scaling_ratio_x100,
        s.lowest_width,
        s.lowest_height,
        s.highest_width,
        s.highest_height,
        s.lowest_fps_x10,
        s.highest_fps_x10,
        s.highest_cpu_util_permille,
        s.highest_xip_stall_permille,
        s.highest_bus_util_permille,
    ];
    i = 0;
    while i < u16s.len() {
        put_u16_le(&mut f, 8 + i * 2, u16s[i]);
        i += 1;
    }

    let u32s = [
        s.lowest_us_per_kpix,
        s.highest_us_per_kpix,
        s.highest_tracking_p99_us,
        s.highest_full_search_p99_us,
        s.highest_external_ram_bytes,
    ];
    i = 0;
    while i < u32s.len() {
        put_u32_le(&mut f, 28 + i * 4, u32s[i]);
        i += 1;
    }
    // Bytes [48..52] remain 0 (reserved).
    let crc = crc32c(&f[..52]);
    put_u32_le(&mut f, 52, crc);

    i = 0;
    while i < DRS1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DRS1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 56-byte `"DRS1"` Castagnoli CRC-32C frame into an exact
/// [`ResolutionScalingSummary`].
pub fn decode_drs1(wire: &[u8]) -> Result<ResolutionScalingSummary, Drs1Error> {
    if wire.len() < DRS1_WIRE_LEN {
        return Err(Drs1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DRS1_MAGIC[i] {
            return Err(Drs1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DRS1_VERSION {
        return Err(Drs1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..52]) != get_u32_le(wire, 52) {
        return Err(Drs1Error::BadCrc);
    }
    if wire[7] != 0 || (wire[48] | wire[49] | wire[50] | wire[51]) != 0 {
        return Err(Drs1Error::InvalidReserved);
    }

    let s = ResolutionScalingSummary {
        bottleneck: ResolutionBottleneck::from_u8(wire[5]).ok_or(Drs1Error::InvalidBottleneck)?,
        tier_count: wire[6],
        scaling_ratio_x100: get_u16_le(wire, 8),
        lowest_width: get_u16_le(wire, 10),
        lowest_height: get_u16_le(wire, 12),
        highest_width: get_u16_le(wire, 14),
        highest_height: get_u16_le(wire, 16),
        lowest_fps_x10: get_u16_le(wire, 18),
        highest_fps_x10: get_u16_le(wire, 20),
        highest_cpu_util_permille: get_u16_le(wire, 22),
        highest_xip_stall_permille: get_u16_le(wire, 24),
        highest_bus_util_permille: get_u16_le(wire, 26),
        lowest_us_per_kpix: get_u32_le(wire, 28),
        highest_us_per_kpix: get_u32_le(wire, 32),
        highest_tracking_p99_us: get_u32_le(wire, 36),
        highest_full_search_p99_us: get_u32_le(wire, 40),
        highest_external_ram_bytes: get_u32_le(wire, 44),
    };
    validate_summary(&s)?;
    Ok(s)
}

fn validate_summary(s: &ResolutionScalingSummary) -> Result<(), Drs1Error> {
    if s.highest_cpu_util_permille > 1_000
        || s.highest_xip_stall_permille > 1_000
        || s.highest_bus_util_permille > 1_000
    {
        return Err(Drs1Error::InvalidPermille);
    }
    let lo_pix = (s.lowest_width as u32).saturating_mul(s.lowest_height as u32);
    let hi_pix = (s.highest_width as u32).saturating_mul(s.highest_height as u32);
    if s.tier_count == 0 {
        if lo_pix != 0
            || hi_pix != 0
            || s.scaling_ratio_x100 != 0
            || s.bottleneck != ResolutionBottleneck::Balanced
        {
            return Err(Drs1Error::InvalidGeometry);
        }
    } else if lo_pix == 0 || hi_pix == 0 || lo_pix > hi_pix {
        return Err(Drs1Error::InvalidGeometry);
    }
    Ok(())
}

const SUMMARY_JSON_KEYS: [&[u8]; 16] = [
    b",\"tier_count\":",
    b",\"scaling_ratio_x100\":",
    b",\"lowest_width\":",
    b",\"lowest_height\":",
    b",\"lowest_fps_x10\":",
    b",\"lowest_us_per_kpix\":",
    b",\"highest_width\":",
    b",\"highest_height\":",
    b",\"highest_fps_x10\":",
    b",\"highest_us_per_kpix\":",
    b",\"highest_tracking_p99_us\":",
    b",\"highest_full_search_p99_us\":",
    b",\"highest_external_ram_bytes\":",
    b",\"highest_cpu_util_permille\":",
    b",\"highest_xip_stall_permille\":",
    b",\"highest_bus_util_permille\":",
];

const TIER_JSON_KEYS: [&[u8]; 10] = [
    b"{\"width\":",
    b",\"height\":",
    b",\"pixels\":",
    b",\"fps_x10\":",
    b",\"us_per_kpix\":",
    b",\"peak_internal_ram_bytes\":",
    b",\"peak_external_ram_bytes\":",
    b",\"cpu_util_permille\":",
    b",\"xip_stall_permille\":",
    b",\"bus_util_permille\":",
];

const DIST_JSON_KEYS: [&[u8]; 7] = [
    b"{\"samples\":",
    b",\"avg\":",
    b",\"p50\":",
    b",\"p90\":",
    b",\"p99\":",
    b",\"max\":",
    b",\"lifetime_max\":",
];

/// Serializes [`ResolutionScalingSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/bench/resolution-scaling` (strictly omitting `min` keys).
pub fn write_resolution_scaling_json<const MAX_TIERS: usize>(
    out: &mut [u8],
    snap: &ResolutionScalingSnapshot<MAX_TIERS>,
) -> Result<usize, WebFrameError> {
    let s = &snap.summary;
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/bench/resolution-scaling\",\"bottleneck\":\"")?;
    w.bytes(s.bottleneck.as_str().as_bytes())?;
    w.byte(b'"')?;
    write_kv_arrays(
        &mut w,
        &SUMMARY_JSON_KEYS,
        &[
            s.tier_count as u32,
            s.scaling_ratio_x100 as u32,
            s.lowest_width as u32,
            s.lowest_height as u32,
            s.lowest_fps_x10 as u32,
            s.lowest_us_per_kpix,
            s.highest_width as u32,
            s.highest_height as u32,
            s.highest_fps_x10 as u32,
            s.highest_us_per_kpix,
            s.highest_tracking_p99_us,
            s.highest_full_search_p99_us,
            s.highest_external_ram_bytes,
            s.highest_cpu_util_permille as u32,
            s.highest_xip_stall_permille as u32,
            s.highest_bus_util_permille as u32,
        ],
    )?;
    w.bytes(b",\"tiers\":[")?;
    let mut i = 0usize;
    while i < snap.tier_count {
        if i > 0 {
            w.byte(b',')?;
        }
        let t = &snap.tiers[i];
        write_kv_arrays(
            &mut w,
            &TIER_JSON_KEYS,
            &[
                t.width as u32,
                t.height as u32,
                t.pixels,
                t.fps_x10 as u32,
                t.us_per_kpix,
                t.peak_internal_ram_bytes,
                t.peak_external_ram_bytes,
                t.cpu_util_permille as u32,
                t.xip_stall_permille as u32,
                t.bus_util_permille as u32,
            ],
        )?;
        w.bytes(b",\"tracking_us\":")?;
        write_dist_json(&mut w, &t.tracking_us)?;
        w.bytes(b",\"full_search_us\":")?;
        write_dist_json(&mut w, &t.full_search_us)?;
        w.byte(b'}')?;
        i += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}

fn write_dist_json(w: &mut ByteWriter<'_>, d: &ResScalingDistStats) -> Result<(), WebFrameError> {
    write_kv_arrays(
        w,
        &DIST_JSON_KEYS,
        &[d.samples, d.avg, d.p50, d.p90, d.p99, d.max, d.lifetime_max],
    )?;
    w.byte(b'}')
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
