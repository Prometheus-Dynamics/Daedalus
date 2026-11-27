//! Zero-alloc, zero-`unsafe`, zero-`core::fmt` fixed-capacity integer text formatter for
//! bare-metal HUDs and serial status lines (e.g. `"23.0 FPS 43.4ms P95:46ms HEAP:264K"`).
//!
//! Avoids pulling `core::fmt` formatting tables or soft-float helpers into flash: every helper
//! uses pure 32-bit integer arithmetic and maintains valid UTF-8 on every write (including
//! truncation at capacity `N`).

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// Fixed-capacity stack/static UTF-8 text buffer (`N` bytes) with zero-`core::fmt` integer
/// formatting helpers.
///
/// All `push_*` methods return `true` if the full text fit, or `false` if truncated (setting
/// [`Self::is_truncated`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StrBuf<const N: usize> {
    buf: [u8; N],
    len: usize,
    truncated: bool,
}

impl<const N: usize> Default for StrBuf<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> StrBuf<N> {
    /// Creates an empty buffer. `const fn` for `static` or stack placement.
    pub const fn new() -> Self {
        Self {
            buf: [0; N],
            len: 0,
            truncated: false,
        }
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        N
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns `true` if any `push_*` call was truncated since creation or [`Self::clear`].
    #[inline]
    pub const fn is_truncated(&self) -> bool {
        self.truncated
    }

    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
        self.truncated = false;
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    /// Returns the formatted UTF-8 text (zero `unsafe`).
    #[inline]
    pub fn as_str(&self) -> &str {
        core::str::from_utf8(&self.buf[..self.len]).unwrap_or("")
    }

    /// Appends one ASCII byte (`0x00..=0x7f`). Non-ASCII bytes are rejected with `false`.
    #[inline]
    pub fn push_byte(&mut self, ascii: u8) -> bool {
        if !ascii.is_ascii() {
            return false;
        }
        if self.len < N {
            self.buf[self.len] = ascii;
            self.len += 1;
            true
        } else {
            self.truncated = true;
            false
        }
    }

    fn push_ascii_slice(&mut self, bytes: &[u8]) -> bool {
        let avail = N.saturating_sub(self.len);
        let take = bytes.len().min(avail);
        self.buf[self.len..self.len + take].copy_from_slice(&bytes[..take]);
        self.len += take;
        if take < bytes.len() {
            self.truncated = true;
            false
        } else {
            true
        }
    }

    /// Appends a UTF-8 string slice, truncating cleanly at a UTF-8 character boundary if full.
    #[inline]
    pub fn push_str(&mut self, s: &str) -> bool {
        let avail = N.saturating_sub(self.len);
        if s.len() <= avail {
            self.buf[self.len..self.len + s.len()].copy_from_slice(s.as_bytes());
            self.len += s.len();
            return true;
        }
        let mut cut = avail;
        while cut > 0 && !s.is_char_boundary(cut) {
            cut -= 1;
        }
        self.buf[self.len..self.len + cut].copy_from_slice(&s.as_bytes()[..cut]);
        self.len += cut;
        self.truncated = true;
        false
    }

    /// Appends an unsigned decimal integer (`0..=4294967295`).
    #[inline]
    pub fn push_u32(&mut self, mut value: u32) -> bool {
        let mut tmp = [0u8; 10];
        let mut pos = tmp.len();
        if value == 0 {
            return self.push_byte(b'0');
        }
        while value > 0 {
            pos -= 1;
            tmp[pos] = b'0' + (value % 10) as u8;
            value /= 10;
        }
        self.push_ascii_slice(&tmp[pos..])
    }

    /// Appends a signed decimal integer (handles `i32::MIN` cleanly).
    #[inline]
    pub fn push_i32(&mut self, value: i32) -> bool {
        if value < 0 {
            let a = self.push_byte(b'-');
            let b = self.push_u32(value.unsigned_abs());
            a && b
        } else {
            self.push_u32(value as u32)
        }
    }

    /// Appends an unsigned tenths fixed-point value (`230` -> `"23.0"`, `5` -> `"0.5"`).
    #[inline]
    pub fn push_tenths(&mut self, value_x10: u32) -> bool {
        let whole = value_x10 / 10;
        let frac = (value_x10 % 10) as u8;
        let a = self.push_u32(whole);
        let b = self.push_byte(b'.');
        let c = self.push_byte(b'0' + frac);
        a && b && c
    }

    /// Appends a signed tenths fixed-point value (`-45` -> `"-4.5"`, `415` -> `"41.5"`).
    #[inline]
    pub fn push_signed_tenths(&mut self, value_x10: i32) -> bool {
        if value_x10 < 0 {
            let a = self.push_byte(b'-');
            let b = self.push_tenths(value_x10.unsigned_abs());
            a && b
        } else {
            self.push_tenths(value_x10 as u32)
        }
    }

    /// Appends microseconds formatted as rounded tenths of milliseconds (`43_400` -> `"43.4"`).
    #[inline]
    pub fn push_ms_tenths(&mut self, us: u32) -> bool {
        let tenths_ms = us.saturating_add(50) / 100;
        self.push_tenths(tenths_ms)
    }

    /// Appends microseconds formatted as rounded whole milliseconds (`46_100` -> `"46"`).
    #[inline]
    pub fn push_ms(&mut self, us: u32) -> bool {
        let ms = us.saturating_add(500) / 1_000;
        self.push_u32(ms)
    }

    /// Appends a byte count formatted as rounded KiB with `"K"` suffix (`270_336` -> `"264K"`).
    #[inline]
    pub fn push_kib(&mut self, bytes: u32) -> bool {
        let kib = bytes.saturating_add(512) >> 10;
        let a = self.push_u32(kib);
        let b = self.push_byte(b'K');
        a && b
    }

    /// Appends a 4-digit uppercase hexadecimal `u16` (`0x04af` -> `"04AF"`).
    #[inline]
    pub fn push_hex_u16(&mut self, value: u16) -> bool {
        let digits = [
            HEX_UPPER[((value >> 12) & 0xf) as usize],
            HEX_UPPER[((value >> 8) & 0xf) as usize],
            HEX_UPPER[((value >> 4) & 0xf) as usize],
            HEX_UPPER[(value & 0xf) as usize],
        ];
        self.push_ascii_slice(&digits)
    }
}

impl<const N: usize> AsRef<str> for StrBuf<N> {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl<const N: usize> AsRef<[u8]> for StrBuf<N> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}
