//! Minimal pure-Rust PNG encoder (uncompressed zlib stored blocks, RFC 1950 + PNG spec) and
//! base64 helper for stage tap previews.

use std::string::String;
use std::vec;
use std::vec::Vec;

pub(crate) const PNG_SIG: [u8; 8] = [137, 80, 78, 71, 13, 10, 26, 10];

/// Encodes tight scanline bytes (`width * height * bpp`) into a valid PNG buffer.
pub(crate) fn encode_png(
    width: u32,
    height: u32,
    color_type: u8,
    bpp: usize,
    data: &[u8],
) -> Vec<u8> {
    let row_bytes = width as usize * bpp;
    let mut raw = Vec::with_capacity(height as usize * (1 + row_bytes));
    for y in 0..height as usize {
        raw.push(0u8); // filter type 0 (None)
        let start = y * row_bytes;
        raw.extend_from_slice(&data[start..start + row_bytes]);
    }
    let zlib = zlib_stored(&raw);
    let mut out = Vec::with_capacity(64 + zlib.len());
    out.extend_from_slice(&PNG_SIG);
    let mut ihdr = [0u8; 13];
    ihdr[0..4].copy_from_slice(&width.to_be_bytes());
    ihdr[4..8].copy_from_slice(&height.to_be_bytes());
    ihdr[8] = 8; // bit depth
    ihdr[9] = color_type;
    ihdr[10] = 0; // compression
    ihdr[11] = 0; // filter
    ihdr[12] = 0; // interlace
    write_png_chunk(&mut out, b"IHDR", &ihdr);
    write_png_chunk(&mut out, b"IDAT", &zlib);
    write_png_chunk(&mut out, b"IEND", &[]);
    out
}

fn write_png_chunk(out: &mut Vec<u8>, tag: &[u8; 4], body: &[u8]) {
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(tag);
    out.extend_from_slice(body);
    let crc = crc32(tag, body);
    out.extend_from_slice(&crc.to_be_bytes());
}

fn zlib_stored(raw: &[u8]) -> Vec<u8> {
    const BLOCK_MAX: usize = 65_535;
    let blocks = raw.len().div_ceil(BLOCK_MAX).max(1);
    let mut out = Vec::with_capacity(2 + raw.len() + blocks * 5 + 4);
    out.push(0x78); // CMF: deflate, 32K window
    out.push(0x01); // FLG: no dict, check bits (0x7801 % 31 == 0)
    if raw.is_empty() {
        out.extend_from_slice(&[0x01, 0x00, 0x00, 0xFF, 0xFF]);
    } else {
        let mut pos = 0usize;
        while pos < raw.len() {
            let len = (raw.len() - pos).min(BLOCK_MAX);
            let final_flag = u8::from(pos + len == raw.len());
            out.push(final_flag);
            let len16 = len as u16;
            out.extend_from_slice(&len16.to_le_bytes());
            out.extend_from_slice(&(!len16).to_le_bytes());
            out.extend_from_slice(&raw[pos..pos + len]);
            pos += len;
        }
    }
    out.extend_from_slice(&adler32(raw).to_be_bytes());
    out
}

fn adler32(data: &[u8]) -> u32 {
    const MOD: u32 = 65_521;
    let mut s1 = 1u32;
    let mut s2 = 0u32;
    for &b in data {
        s1 = (s1 + u32::from(b)) % MOD;
        s2 = (s2 + s1) % MOD;
    }
    (s2 << 16) | s1
}

fn crc32(tag: &[u8; 4], body: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in tag.iter().chain(body.iter()) {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

pub(crate) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = vec![0u8; input.len().div_ceil(3) * 4];
    let mut i = 0usize;
    let mut o = 0usize;
    while i + 3 <= input.len() {
        let n =
            (u32::from(input[i]) << 16) | (u32::from(input[i + 1]) << 8) | u32::from(input[i + 2]);
        out[o] = TABLE[((n >> 18) & 0x3F) as usize];
        out[o + 1] = TABLE[((n >> 12) & 0x3F) as usize];
        out[o + 2] = TABLE[((n >> 6) & 0x3F) as usize];
        out[o + 3] = TABLE[(n & 0x3F) as usize];
        i += 3;
        o += 4;
    }
    let rem = input.len() - i;
    if rem == 1 {
        let n = u32::from(input[i]) << 16;
        out[o] = TABLE[((n >> 18) & 0x3F) as usize];
        out[o + 1] = TABLE[((n >> 12) & 0x3F) as usize];
        out[o + 2] = b'=';
        out[o + 3] = b'=';
    } else if rem == 2 {
        let n = (u32::from(input[i]) << 16) | (u32::from(input[i + 1]) << 8);
        out[o] = TABLE[((n >> 18) & 0x3F) as usize];
        out[o + 1] = TABLE[((n >> 12) & 0x3F) as usize];
        out[o + 2] = TABLE[((n >> 6) & 0x3F) as usize];
        out[o + 3] = b'=';
    }
    String::from_utf8(out).unwrap_or_default()
}
