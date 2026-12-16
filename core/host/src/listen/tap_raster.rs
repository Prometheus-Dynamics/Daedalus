//! Pure-Rust raster buffer preview encoder for stage taps.
//!
//! Converts raw 2D buffers (grayscale, depth, RGB, BGR, RGBA, BGRA, YUV 4:2:2, NV12/NV21,
//! I420/YV12, arbitrary row strides) into valid PNG bytes, and recognizes pre-encoded PNG/JPEG
//! payloads directly.

use std::vec::Vec;

use daedalus_wire::{WireType, WireValue};

use super::tap::TapRasterPlane;
use super::tap_png::{PNG_SIG, encode_png};

const MAX_DIM: u32 = 16_384;

/// Result of encoding or recognizing a raster preview payload.
pub(crate) struct EncodedPreview {
    pub(crate) mime: &'static str,
    pub(crate) width: u32,
    pub(crate) height: u32,
    pub(crate) bytes: Vec<u8>,
}

/// Metadata detected from already-encoded PNG or JPEG bytes.
pub(crate) struct DetectedEncoded {
    pub(crate) mime: &'static str,
    pub(crate) width: u32,
    pub(crate) height: u32,
}

pub(crate) fn detect_encoded_raster(bytes: &[u8]) -> Option<DetectedEncoded> {
    if bytes.len() >= 24 && bytes[..8] == PNG_SIG && &bytes[12..16] == b"IHDR" {
        let width = u32::from_be_bytes(bytes[16..20].try_into().ok()?);
        let height = u32::from_be_bytes(bytes[20..24].try_into().ok()?);
        return Some(DetectedEncoded {
            mime: "image/png",
            width,
            height,
        });
    }
    if bytes.len() >= 4 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        let (width, height) = jpeg_dimensions(bytes).unwrap_or((0, 0));
        return Some(DetectedEncoded {
            mime: "image/jpeg",
            width,
            height,
        });
    }
    None
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    let mut i = 2usize;
    while i + 4 < bytes.len() {
        if bytes[i] != 0xFF {
            return None;
        }
        let marker = bytes[i + 1];
        if marker == 0xC0 || marker == 0xC2 {
            if i + 9 <= bytes.len() {
                let h = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]);
                let w = u16::from_be_bytes([bytes[i + 7], bytes[i + 8]]);
                return Some((u32::from(w), u32::from(h)));
            }
            return None;
        }
        let seg_len = usize::from(u16::from_be_bytes([bytes[i + 2], bytes[i + 3]]));
        if seg_len < 2 {
            return None;
        }
        i += 2 + seg_len;
    }
    None
}

/// Encodes a raw raster described by `(width, height, fourcc, planes, bytes)` into a preview.
pub(crate) fn encode_fourcc_raster(
    width: u32,
    height: u32,
    fourcc: u32,
    planes: &[TapRasterPlane],
    bytes: &[u8],
) -> Option<EncodedPreview> {
    if width == 0 || height == 0 || width > MAX_DIM || height > MAX_DIM {
        return None;
    }
    let code = fourcc.to_le_bytes();
    let p0 = planes.first().copied().unwrap_or(TapRasterPlane {
        offset: 0,
        stride: 0,
        len: bytes.len(),
    });
    let p0_end = p0.offset.checked_add(p0.len)?.min(bytes.len());
    let p0_data = bytes.get(p0.offset..p0_end)?;

    // Pre-encoded JPEG / PNG inside a FourCC wrapper.
    if matches!(&code, b"MJPG" | b"JPEG" | b"PNG ")
        && let Some(det) = detect_encoded_raster(p0_data)
    {
        return Some(EncodedPreview {
            mime: det.mime,
            width: if det.width > 0 { det.width } else { width },
            height: if det.height > 0 { det.height } else { height },
            bytes: p0_data.to_vec(),
        });
    }

    let w = width as usize;
    let h = height as usize;
    let stride0 = if p0.stride > 0 { p0.stride } else { 0 };

    match &code {
        // 8-bit grayscale and 8-bit single-channel raw Bayer (rendered as luma preview).
        b"GREY" | b"R8  " | b"Y8  " | b"Y800" | b"RGGB" | b"GRBG" | b"GBRG" | b"BGGR" | b"BA81" => {
            let stride = if stride0 >= w { stride0 } else { w };
            let tight = copy_strided(p0_data, h, w, stride)?;
            Some(png_preview(width, height, 0, 1, &tight))
        }
        // 16-bit depth / grayscale / unpacked 10..14-bit raw -> 8-bit grayscale preview.
        b"Y16 " | b"R16 " | b"Y10 " | b"Y12 " | b"Y14 " | b"RG10" | b"BA10" | b"GR10" | b"GB10"
        | b"BG10" => {
            let row_bytes = w.checked_mul(2)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let luma = decode_u16_to_luma(p0_data, w, h, stride, &code)?;
            Some(png_preview(width, height, 0, 1, &luma))
        }
        // 32-bit float depth -> normalized 8-bit grayscale preview.
        b"D32F" => {
            let row_bytes = w.checked_mul(4)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let luma = decode_f32_to_luma(p0_data, w, h, stride)?;
            Some(png_preview(width, height, 0, 1, &luma))
        }
        // 24-bit RGB.
        b"RG24" | b"RGB3" | b"RGB " => {
            let row_bytes = w.checked_mul(3)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let tight = copy_strided(p0_data, h, row_bytes, stride)?;
            Some(png_preview(width, height, 2, 3, &tight))
        }
        // 24-bit BGR -> swap R/B into RGB.
        b"BG24" | b"BGR3" | b"BGR " => {
            let row_bytes = w.checked_mul(3)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let mut tight = copy_strided(p0_data, h, row_bytes, stride)?;
            for chunk in tight.as_chunks_mut::<3>().0 {
                chunk.swap(0, 2);
            }
            Some(png_preview(width, height, 2, 3, &tight))
        }
        // 32-bit RGBA / RGBX.
        b"RGBA" | b"AB24" | b"XB24" => {
            let row_bytes = w.checked_mul(4)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let mut tight = copy_strided(p0_data, h, row_bytes, stride)?;
            if &code == b"XB24" {
                for chunk in tight.as_chunks_mut::<4>().0 {
                    chunk[3] = 255;
                }
            }
            Some(png_preview(width, height, 6, 4, &tight))
        }
        // 32-bit BGRA / BGRX -> swap B/R into RGBA.
        b"BGRA" | b"AR24" | b"XR24" => {
            let row_bytes = w.checked_mul(4)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let mut tight = copy_strided(p0_data, h, row_bytes, stride)?;
            let force_opaque = &code == b"XR24";
            for chunk in tight.as_chunks_mut::<4>().0 {
                chunk.swap(0, 2);
                if force_opaque {
                    chunk[3] = 255;
                }
            }
            Some(png_preview(width, height, 6, 4, &tight))
        }
        // Packed YUV 4:2:2.
        b"YUYV" | b"UYVY" | b"YVYU" | b"VYUY" => {
            let row_bytes = w.checked_mul(2)?;
            let stride = if stride0 >= row_bytes {
                stride0
            } else {
                row_bytes
            };
            let rgb = decode_yuv422_to_rgb(p0_data, w, h, stride, &code)?;
            Some(png_preview(width, height, 2, 3, &rgb))
        }
        // Semi-planar YUV 4:2:0 (NV12 / NV21).
        b"NV12" | b"NV21" => {
            let y_stride = if stride0 >= w { stride0 } else { w };
            let (uv_data, uv_stride) = if let Some(p1) = planes.get(1) {
                let end = p1.offset.checked_add(p1.len)?.min(bytes.len());
                let slice = bytes.get(p1.offset..end)?;
                let st = if p1.stride >= w { p1.stride } else { w };
                (slice, st)
            } else {
                let y_size = y_stride.checked_mul(h)?;
                let uv_off = p0.offset.checked_add(y_size)?;
                (bytes.get(uv_off..)?, y_stride)
            };
            let swap_uv = &code == b"NV21";
            let rgb = decode_nv12_to_rgb(p0_data, y_stride, uv_data, uv_stride, w, h, swap_uv)?;
            Some(png_preview(width, height, 2, 3, &rgb))
        }
        // Planar YUV 4:2:0 (I420 / YU12 / YV12).
        b"I420" | b"YU12" | b"YV12" => {
            let y_stride = if stride0 >= w { stride0 } else { w };
            let cw = w.div_ceil(2);
            let ch = h.div_ceil(2);
            let (u_data, u_stride, v_data, v_stride) =
                if let (Some(p1), Some(p2)) = (planes.get(1), planes.get(2)) {
                    let e1 = p1.offset.checked_add(p1.len)?.min(bytes.len());
                    let e2 = p2.offset.checked_add(p2.len)?.min(bytes.len());
                    let s1 = bytes.get(p1.offset..e1)?;
                    let s2 = bytes.get(p2.offset..e2)?;
                    let st1 = if p1.stride >= cw { p1.stride } else { cw };
                    let st2 = if p2.stride >= cw { p2.stride } else { cw };
                    if &code == b"YV12" {
                        (s2, st2, s1, st1)
                    } else {
                        (s1, st1, s2, st2)
                    }
                } else {
                    let y_size = y_stride.checked_mul(h)?;
                    let c_size = cw.checked_mul(ch)?;
                    let o1 = p0.offset.checked_add(y_size)?;
                    let o2 = o1.checked_add(c_size)?;
                    let s1 = bytes.get(o1..o2)?;
                    let s2 = bytes.get(o2..o2.checked_add(c_size)?)?;
                    if &code == b"YV12" {
                        (s2, cw, s1, cw)
                    } else {
                        (s1, cw, s2, cw)
                    }
                };
            let rgb =
                decode_i420_to_rgb(p0_data, y_stride, u_data, u_stride, v_data, v_stride, w, h)?;
            Some(png_preview(width, height, 2, 3, &rgb))
        }
        _ => {
            // Fallback by byte count if FourCC is unknown/zero.
            encode_by_byte_count(width, height, stride0, p0_data)
        }
    }
}

/// Attempts to decode a structured wire value (`{ width, height, [stride], [format/fourcc], data }`)
/// into a raster preview.
pub(crate) fn try_encode_struct_raster(ty: &WireType, val: &WireValue) -> Option<EncodedPreview> {
    let (WireType::Struct(fields), WireValue::Struct(items)) = (ty, val) else {
        return None;
    };
    let mut width = None;
    let mut height = None;
    let mut stride = 0usize;
    let mut fourcc: Option<u32> = None;
    let mut channels: Option<u32> = None;
    let mut raw: Option<&[u8]> = None;

    for ((name, _), item) in fields.iter().zip(items) {
        match name.as_str() {
            "width" | "w" => width = wire_u32(item),
            "height" | "h" => height = wire_u32(item),
            "stride" | "bytes_per_line" | "pitch" | "row_stride" => {
                if let Some(s) = wire_u32(item) {
                    stride = s as usize;
                }
            }
            "channels" | "bpp" => channels = wire_u32(item),
            "fourcc" | "format" | "encoding" => {
                if let Some(code) = parse_format_fourcc(item) {
                    fourcc = Some(code);
                }
            }
            "data" | "bytes" | "pixels" | "buf" | "buffer" | "payload" => {
                if let WireValue::Bytes(b) | WireValue::Opaque(b) = item {
                    raw = Some(b.as_slice());
                }
            }
            _ => {}
        }
    }

    let data = raw?;
    if let Some(det) = detect_encoded_raster(data) {
        let w = width.unwrap_or(det.width);
        let h = height.unwrap_or(det.height);
        return Some(EncodedPreview {
            mime: det.mime,
            width: if w > 0 { w } else { det.width },
            height: if h > 0 { h } else { det.height },
            bytes: data.to_vec(),
        });
    }

    let (w, h) = (width?, height?);
    if w == 0 || h == 0 || w > MAX_DIM || h > MAX_DIM {
        return None;
    }

    if let Some(code) = fourcc {
        let plane = TapRasterPlane {
            offset: 0,
            stride,
            len: data.len(),
        };
        if let Some(preview) = encode_fourcc_raster(w, h, code, &[plane], data) {
            return Some(preview);
        }
    }

    if let Some(ch) = channels {
        let code = match ch {
            1 => u32::from_le_bytes(*b"GREY"),
            2 => u32::from_le_bytes(*b"Y16 "),
            3 => u32::from_le_bytes(*b"RG24"),
            4 => u32::from_le_bytes(*b"RGBA"),
            _ => 0,
        };
        if code != 0 {
            let plane = TapRasterPlane {
                offset: 0,
                stride,
                len: data.len(),
            };
            if let Some(preview) = encode_fourcc_raster(w, h, code, &[plane], data) {
                return Some(preview);
            }
        }
    }

    encode_by_byte_count(w, h, stride, data)
}

fn encode_by_byte_count(
    width: u32,
    height: u32,
    stride: usize,
    data: &[u8],
) -> Option<EncodedPreview> {
    let w = usize::try_from(width).ok()?;
    let h = usize::try_from(height).ok()?;
    let count = w.checked_mul(h)?;

    if stride > 0 {
        let needed = stride.checked_mul(h)?;
        if data.len() >= needed {
            if stride >= w.checked_mul(4)? && stride < w.checked_mul(5)? {
                let tight = copy_strided(data, h, w * 4, stride)?;
                return Some(png_preview(width, height, 6, 4, &tight));
            }
            if stride >= w.checked_mul(3)? && stride < w.checked_mul(4)? {
                let tight = copy_strided(data, h, w * 3, stride)?;
                return Some(png_preview(width, height, 2, 3, &tight));
            }
            if stride >= w.checked_mul(2)? && stride < w.checked_mul(3)? {
                let luma = decode_u16_to_luma(data, w, h, stride, b"Y16 ")?;
                return Some(png_preview(width, height, 0, 1, &luma));
            }
            if stride >= w {
                let tight = copy_strided(data, h, w, stride)?;
                return Some(png_preview(width, height, 0, 1, &tight));
            }
        }
    }

    if data.len() == count {
        Some(png_preview(width, height, 0, 1, data))
    } else if data.len() == count.checked_mul(3)? {
        Some(png_preview(width, height, 2, 3, data))
    } else if data.len() == count.checked_mul(4)? {
        Some(png_preview(width, height, 6, 4, data))
    } else if data.len() == count.checked_mul(2)? {
        let luma = decode_u16_to_luma(data, w, h, w * 2, b"Y16 ")?;
        Some(png_preview(width, height, 0, 1, &luma))
    } else {
        None
    }
}

fn parse_format_fourcc(val: &WireValue) -> Option<u32> {
    match val {
        WireValue::U32(v) if *v != 0 => Some(*v),
        WireValue::I32(v) if *v > 0 => Some(*v as u32),
        WireValue::String(s) => fourcc_from_name(s),
        WireValue::Bytes(b) if b.len() == 4 => Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]])),
        _ => None,
    }
}

fn fourcc_from_name(name: &str) -> Option<u32> {
    let trimmed = name.trim();
    let upper = trimmed.to_ascii_uppercase();
    let code: [u8; 4] = match upper.as_str() {
        "GRAY" | "GRAY8" | "GREY" | "MONO8" | "R8" | "Y8" | "L8" => *b"GREY",
        "GRAY16" | "MONO16" | "Y16" | "R16" | "DEPTH16" | "Z16" => *b"Y16 ",
        "DEPTH32F" | "D32F" | "F32" => *b"D32F",
        "RGB" | "RGB8" | "RGB24" | "RG24" | "RGB3" => *b"RG24",
        "BGR" | "BGR8" | "BGR24" | "BG24" | "BGR3" => *b"BG24",
        "RGBA" | "RGBA8" | "RGBA32" | "AB24" => *b"RGBA",
        "BGRA" | "BGRA8" | "BGRA32" | "AR24" => *b"BGRA",
        "RGBX" | "XB24" => *b"XB24",
        "BGRX" | "XR24" => *b"XR24",
        "YUYV" | "YUY2" => *b"YUYV",
        "UYVY" => *b"UYVY",
        "YVYU" => *b"YVYU",
        "VYUY" => *b"VYUY",
        "NV12" => *b"NV12",
        "NV21" => *b"NV21",
        "I420" | "YU12" | "YUV420" => *b"I420",
        "YV12" => *b"YV12",
        "MJPG" | "MJPEG" | "JPEG" | "JPG" => *b"MJPG",
        "PNG" => *b"PNG ",
        _ if trimmed.len() == 4 => {
            let b = trimmed.as_bytes();
            [b[0], b[1], b[2], b[3]]
        }
        _ => return None,
    };
    Some(u32::from_le_bytes(code))
}

fn wire_u32(val: &WireValue) -> Option<u32> {
    match val {
        WireValue::U8(v) => Some(u32::from(*v)),
        WireValue::U16(v) => Some(u32::from(*v)),
        WireValue::U32(v) => Some(*v),
        WireValue::U64(v) | WireValue::USize(v) => u32::try_from(*v).ok(),
        WireValue::I32(v) => u32::try_from(*v).ok(),
        WireValue::I64(v) | WireValue::ISize(v) => u32::try_from(*v).ok(),
        _ => None,
    }
}

fn copy_strided(data: &[u8], height: usize, row_bytes: usize, stride: usize) -> Option<Vec<u8>> {
    if stride < row_bytes {
        return None;
    }
    let last_start = height.checked_sub(1)?.checked_mul(stride)?;
    let last_end = last_start.checked_add(row_bytes)?;
    if data.len() < last_end {
        return None;
    }
    let mut out = Vec::with_capacity(height.checked_mul(row_bytes)?);
    for y in 0..height {
        let start = y * stride;
        out.extend_from_slice(&data[start..start + row_bytes]);
    }
    Some(out)
}

fn decode_u16_to_luma(
    data: &[u8],
    width: usize,
    height: usize,
    stride: usize,
    code: &[u8; 4],
) -> Option<Vec<u8>> {
    let row_bytes = width.checked_mul(2)?;
    if stride < row_bytes {
        return None;
    }
    let last_end = height
        .checked_sub(1)?
        .checked_mul(stride)?
        .checked_add(row_bytes)?;
    if data.len() < last_end {
        return None;
    }
    let shift: u32 = match code {
        b"Y10 " | b"RG10" | b"BA10" | b"GR10" | b"GB10" | b"BG10" => 2,
        b"Y12 " => 4,
        b"Y14 " => 6,
        _ => 8,
    };
    let mut out = Vec::with_capacity(width.checked_mul(height)?);
    for y in 0..height {
        let row = &data[y * stride..y * stride + row_bytes];
        for &chunk in row.as_chunks::<2>().0 {
            let v = u16::from_le_bytes(chunk);
            out.push((v >> shift).min(255) as u8);
        }
    }
    Some(out)
}

fn decode_f32_to_luma(data: &[u8], width: usize, height: usize, stride: usize) -> Option<Vec<u8>> {
    let row_bytes = width.checked_mul(4)?;
    if stride < row_bytes {
        return None;
    }
    let last_end = height
        .checked_sub(1)?
        .checked_mul(stride)?
        .checked_add(row_bytes)?;
    if data.len() < last_end {
        return None;
    }
    let mut min_v = f32::INFINITY;
    let mut max_v = f32::NEG_INFINITY;
    for y in 0..height {
        let row = &data[y * stride..y * stride + row_bytes];
        for &chunk in row.as_chunks::<4>().0 {
            let v = f32::from_le_bytes(chunk);
            if v.is_finite() {
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
        }
    }
    let span = if max_v > min_v { max_v - min_v } else { 1.0 };
    let mut out = Vec::with_capacity(width.checked_mul(height)?);
    for y in 0..height {
        let row = &data[y * stride..y * stride + row_bytes];
        for &chunk in row.as_chunks::<4>().0 {
            let v = f32::from_le_bytes(chunk);
            if v.is_finite() && max_v > min_v {
                let norm = ((v - min_v) / span).clamp(0.0, 1.0);
                out.push((norm * 255.0) as u8);
            } else {
                out.push(0);
            }
        }
    }
    Some(out)
}

#[inline]
fn yuv_to_rgb(y: u8, u: u8, v: u8) -> [u8; 3] {
    let c = i32::from(y) - 16;
    let d = i32::from(u) - 128;
    let e = i32::from(v) - 128;
    let r = (298 * c + 409 * e + 128) >> 8;
    let g = (298 * c - 100 * d - 208 * e + 128) >> 8;
    let b = (298 * c + 516 * d + 128) >> 8;
    [
        r.clamp(0, 255) as u8,
        g.clamp(0, 255) as u8,
        b.clamp(0, 255) as u8,
    ]
}

fn decode_yuv422_to_rgb(
    data: &[u8],
    width: usize,
    height: usize,
    stride: usize,
    code: &[u8; 4],
) -> Option<Vec<u8>> {
    let row_bytes = width.checked_mul(2)?;
    if stride < row_bytes {
        return None;
    }
    let last_end = height
        .checked_sub(1)?
        .checked_mul(stride)?
        .checked_add(row_bytes)?;
    if data.len() < last_end {
        return None;
    }
    let mut out = Vec::with_capacity(width.checked_mul(height)?.checked_mul(3)?);
    for y in 0..height {
        let row = &data[y * stride..y * stride + row_bytes];
        let mut x = 0usize;
        while x + 1 < width {
            let o = x * 2;
            let (y0, u, y1, v) = match code {
                b"YUYV" => (row[o], row[o + 1], row[o + 2], row[o + 3]),
                b"UYVY" => (row[o + 1], row[o], row[o + 3], row[o + 2]),
                b"YVYU" => (row[o], row[o + 3], row[o + 2], row[o + 1]),
                _ => (row[o + 1], row[o + 2], row[o + 3], row[o]),
            };
            out.extend_from_slice(&yuv_to_rgb(y0, u, v));
            out.extend_from_slice(&yuv_to_rgb(y1, u, v));
            x += 2;
        }
        if x < width {
            let o = x * 2;
            let luma = match code {
                b"YUYV" | b"YVYU" => row[o],
                _ => row[o + 1],
            };
            out.extend_from_slice(&[luma, luma, luma]);
        }
    }
    Some(out)
}

fn decode_nv12_to_rgb(
    y_data: &[u8],
    y_stride: usize,
    uv_data: &[u8],
    uv_stride: usize,
    width: usize,
    height: usize,
    swap_uv: bool,
) -> Option<Vec<u8>> {
    let y_end = height
        .checked_sub(1)?
        .checked_mul(y_stride)?
        .checked_add(width)?;
    if y_data.len() < y_end {
        return None;
    }
    let ch = height.div_ceil(2);
    let uv_row_bytes = width.div_ceil(2).checked_mul(2)?;
    let uv_end = ch
        .checked_sub(1)?
        .checked_mul(uv_stride)?
        .checked_add(uv_row_bytes)?;
    if uv_data.len() < uv_end {
        return None;
    }
    let mut out = Vec::with_capacity(width.checked_mul(height)?.checked_mul(3)?);
    for y in 0..height {
        let y_row = &y_data[y * y_stride..y * y_stride + width];
        let uv_row = &uv_data[(y / 2) * uv_stride..(y / 2) * uv_stride + uv_row_bytes];
        for (x, &luma) in y_row.iter().enumerate() {
            let uv_idx = (x / 2) * 2;
            let (u, v) = if swap_uv {
                (uv_row[uv_idx + 1], uv_row[uv_idx])
            } else {
                (uv_row[uv_idx], uv_row[uv_idx + 1])
            };
            out.extend_from_slice(&yuv_to_rgb(luma, u, v));
        }
    }
    Some(out)
}

#[allow(clippy::too_many_arguments)]
fn decode_i420_to_rgb(
    y_data: &[u8],
    y_stride: usize,
    u_data: &[u8],
    u_stride: usize,
    v_data: &[u8],
    v_stride: usize,
    width: usize,
    height: usize,
) -> Option<Vec<u8>> {
    let y_end = height
        .checked_sub(1)?
        .checked_mul(y_stride)?
        .checked_add(width)?;
    let cw = width.div_ceil(2);
    let ch = height.div_ceil(2);
    let u_end = ch.checked_sub(1)?.checked_mul(u_stride)?.checked_add(cw)?;
    let v_end = ch.checked_sub(1)?.checked_mul(v_stride)?.checked_add(cw)?;
    if y_data.len() < y_end || u_data.len() < u_end || v_data.len() < v_end {
        return None;
    }
    let mut out = Vec::with_capacity(width.checked_mul(height)?.checked_mul(3)?);
    for y in 0..height {
        let y_row = &y_data[y * y_stride..y * y_stride + width];
        let u_row = &u_data[(y / 2) * u_stride..(y / 2) * u_stride + cw];
        let v_row = &v_data[(y / 2) * v_stride..(y / 2) * v_stride + cw];
        for (x, &luma) in y_row.iter().enumerate() {
            out.extend_from_slice(&yuv_to_rgb(luma, u_row[x / 2], v_row[x / 2]));
        }
    }
    Some(out)
}

fn png_preview(width: u32, height: u32, color_type: u8, bpp: usize, data: &[u8]) -> EncodedPreview {
    EncodedPreview {
        mime: "image/png",
        width,
        height,
        bytes: encode_png(width, height, color_type, bpp, data),
    }
}
