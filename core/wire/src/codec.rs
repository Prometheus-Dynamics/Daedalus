//! Little-endian fields, length-prefixed strings and bytes, and a cursor that refuses to read
//! past the end of its input.

use crate::WireError;

/// Builds one message body.
#[derive(Default)]
pub struct Writer {
    pub buf: Vec<u8>,
    /// Bytes of filler put at the end of every record, as fields from a later version would be.
    /// Zero outside the tests that check a reader skips them.
    pad: usize,
}

impl Writer {
    pub fn new() -> Writer {
        Writer::default()
    }

    /// A writer into `buf`, emptied first: a buffer kept from an earlier message is written over
    /// and grows only past its capacity.
    pub fn reusing(mut buf: Vec<u8>) -> Writer {
        buf.clear();
        Writer { buf, pad: 0 }
    }

    /// A writer into `buf` with four leading header bytes reserved for
    /// [`crate::write_framed_packet`], avoiding a stack copy when writing the packet.
    pub fn reusing_framed(mut buf: Vec<u8>) -> Writer {
        buf.clear();
        buf.extend_from_slice(&[0u8; 4]);
        Writer { buf, pad: 0 }
    }

    /// A writer that ends every record with `pad` bytes a reader of this version doesn't know:
    /// what a message from a later version looks like to it.
    #[doc(hidden)]
    pub fn padded(pad: usize) -> Writer {
        Writer {
            buf: Vec::new(),
            pad,
        }
    }

    /// Writes a record with its length first: the length, then what `body` writes. A reader takes the
    /// fields it knows and skips the rest of the record, so a record can gain fields at its end
    /// and still be read by a side built before them.
    pub fn record(
        &mut self,
        body: impl FnOnce(&mut Writer) -> Result<(), WireError>,
    ) -> Result<(), WireError> {
        let at = self.buf.len();
        self.u32(0);
        body(self)?;
        self.buf.extend(std::iter::repeat_n(0xA5, self.pad));
        let len = self.buf.len() - at - 4;
        let len32 = u32::try_from(len).map_err(|_| WireError::TooLong(len))?;
        let slot = self
            .buf
            .get_mut(at..)
            .and_then(|record| record.get_mut(..4))
            .ok_or(WireError::TooLong(len))?;
        slot.copy_from_slice(&len32.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub fn u8(&mut self, value: u8) {
        self.buf.push(value);
    }

    #[inline]
    pub fn bool(&mut self, value: bool) {
        self.u8(u8::from(value));
    }

    #[inline]
    pub fn u16(&mut self, value: u16) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    #[inline]
    pub fn u32(&mut self, value: u32) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    #[inline]
    pub fn u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    #[inline]
    pub fn i8(&mut self, value: i8) {
        self.u8(value as u8);
    }

    #[inline]
    pub fn i16(&mut self, value: i16) {
        self.u16(value as u16);
    }

    #[inline]
    pub fn i32(&mut self, value: i32) {
        self.u32(value as u32);
    }

    #[inline]
    pub fn i64(&mut self, value: i64) {
        self.u64(value as u64);
    }

    #[inline]
    pub fn f32(&mut self, value: f32) {
        self.u32(value.to_bits());
    }

    #[inline]
    pub fn f64(&mut self, value: f64) {
        self.u64(value.to_bits());
    }

    /// A count or length, as a u32.
    #[inline]
    pub fn len(&mut self, len: usize) -> Result<(), WireError> {
        let Ok(len32) = u32::try_from(len) else {
            core::hint::cold_path();
            return Err(WireError::TooLong(len));
        };
        self.u32(len32);
        Ok(())
    }

    pub fn bytes(&mut self, bytes: &[u8]) -> Result<(), WireError> {
        self.len(bytes.len())?;
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    pub fn str(&mut self, text: &str) -> Result<(), WireError> {
        self.bytes(text.as_bytes())
    }
}

/// Reads one message body, front to back.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Reader<'a> {
        Reader { buf, pos: 0 }
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    /// Whether anything is left. A field added to the end of a record is read only when this is
    /// true: a side built before the field didn't send it.
    #[inline]
    pub fn more(&self) -> bool {
        self.remaining() > 0
    }

    /// Reads a record written with [`Writer::record`]: `body` reads the fields this version
    /// knows, and whatever else the record holds is skipped.
    pub fn record<T>(
        &mut self,
        body: impl FnOnce(&mut Reader<'a>) -> Result<T, WireError>,
    ) -> Result<T, WireError> {
        let len = self.count()?;
        let mut inner = Reader::new(self.take_as(len, "record")?);
        body(&mut inner)
    }

    /// The next `count` bytes. A count past the end is a [`WireError::Truncated`]: the read
    /// position moves only when the bytes are there.
    #[inline]
    pub fn take(&mut self, count: usize) -> Result<&'a [u8], WireError> {
        self.take_as(count, "bytes")
    }

    /// [`Reader::take`], naming the field in the error when the bytes run short.
    #[inline]
    fn take_as(&mut self, count: usize, what: &'static str) -> Result<&'a [u8], WireError> {
        let rest = self.buf.get(self.pos..).unwrap_or_default();
        let Some(out) = rest.get(..count) else {
            core::hint::cold_path();
            return Err(WireError::Truncated {
                what,
                at: self.pos,
                needed: count,
                remaining: rest.len(),
            });
        };
        // `count` is at most what is left, so the position stays within the input.
        self.pos += count;
        Ok(out)
    }

    #[inline]
    fn array<const N: usize>(&mut self, what: &'static str) -> Result<[u8; N], WireError> {
        let rest = self.buf.get(self.pos..).unwrap_or_default();
        let Some((head, _)) = rest.split_first_chunk::<N>() else {
            core::hint::cold_path();
            return Err(WireError::Truncated {
                what,
                at: self.pos,
                needed: N,
                remaining: rest.len(),
            });
        };
        // `N` is at most what is left, so the position stays within the input.
        self.pos += N;
        Ok(*head)
    }

    #[inline]
    pub fn u8(&mut self) -> Result<u8, WireError> {
        let [byte] = self.array::<1>("u8")?;
        Ok(byte)
    }

    #[inline]
    pub fn bool(&mut self) -> Result<bool, WireError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => {
                core::hint::cold_path();
                Err(WireError::BadTag {
                    what: "bool",
                    tag: u32::from(tag),
                })
            }
        }
    }

    #[inline]
    pub fn u16(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.array("u16")?))
    }

    #[inline]
    pub fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.array("u32")?))
    }

    #[inline]
    pub fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.array("u64")?))
    }

    #[inline]
    pub fn i8(&mut self) -> Result<i8, WireError> {
        Ok(self.u8()? as i8)
    }

    #[inline]
    pub fn i16(&mut self) -> Result<i16, WireError> {
        Ok(self.u16()? as i16)
    }

    #[inline]
    pub fn i32(&mut self) -> Result<i32, WireError> {
        Ok(self.u32()? as i32)
    }

    #[inline]
    pub fn i64(&mut self) -> Result<i64, WireError> {
        Ok(self.u64()? as i64)
    }

    #[inline]
    pub fn f32(&mut self) -> Result<f32, WireError> {
        Ok(f32::from_bits(self.u32()?))
    }

    #[inline]
    pub fn f64(&mut self) -> Result<f64, WireError> {
        Ok(f64::from_bits(self.u64()?))
    }

    /// A length prefix, checked against the bytes left: a count of items that each take at least
    /// one byte cannot be larger than that.
    #[inline]
    pub fn count(&mut self) -> Result<usize, WireError> {
        let count = self.u32()?;
        if count as usize > self.remaining() {
            core::hint::cold_path();
            return Err(WireError::CountTooLarge {
                count,
                remaining: self.remaining(),
            });
        }
        Ok(count as usize)
    }

    pub fn bytes(&mut self) -> Result<Vec<u8>, WireError> {
        let len = self.count()?;
        Ok(self.take_as(len, "bytes")?.to_vec())
    }

    /// A string read in place: a slice of the input, copied nowhere.
    pub fn str_ref(&mut self) -> Result<&'a str, WireError> {
        let len = self.count()?;
        let raw = self.take_as(len, "string")?;
        core::str::from_utf8(raw).map_err(|_| WireError::InvalidUtf8)
    }

    /// The next byte, left unread.
    pub fn peek_u8(&self) -> Result<u8, WireError> {
        self.buf.get(self.pos).copied().ok_or(WireError::Truncated {
            what: "u8",
            at: self.pos,
            needed: 1,
            remaining: 0,
        })
    }

    pub fn str(&mut self) -> Result<String, WireError> {
        let len = self.count()?;
        let raw = self.take_as(len, "string")?;
        core::str::from_utf8(raw)
            .map(str::to_owned)
            .map_err(|_| WireError::InvalidUtf8)
    }

    /// The read position, from the start of the input.
    pub fn pos(&self) -> usize {
        self.pos
    }

    /// The bytes read since `from`, a position from [`Reader::pos`].
    pub fn span(&self, from: usize) -> &'a [u8] {
        self.buf.get(from..self.pos).unwrap_or_default()
    }

    /// A string field, borrowed from the input: no allocation.
    pub fn text(&mut self) -> Result<&'a str, WireError> {
        let len = self.count()?;
        let raw = self.take_as(len, "string")?;
        core::str::from_utf8(raw).map_err(|_| WireError::InvalidUtf8)
    }

    /// Refuses bytes left after a complete message.
    pub fn finish(&self) -> Result<(), WireError> {
        match self.remaining() {
            0 => Ok(()),
            left => Err(WireError::TrailingBytes(left)),
        }
    }
}
