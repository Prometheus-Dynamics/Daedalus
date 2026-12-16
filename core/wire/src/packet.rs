//! Framing: a u32 little-endian length, then the body. The reader checks the length against the
//! cap before it allocates anything for the body.

use std::io::{ErrorKind, IoSlice, Read, Write};

use crate::PacketError;

/// The default cap: 16 MiB.
pub const DEFAULT_CAP: u32 = 16 * 1024 * 1024;

/// Tiered stack coalescing sizes so small packets do not zero a full 4 KiB buffer.
const SMALL_COALESCE: usize = 256;
const MEDIUM_COALESCE: usize = 1024;
/// Maximum body size coalesced with its 4-byte length header onto the stack in one `write_all`.
const STACK_COALESCE: usize = 4096;

#[inline]
fn write_coalesced<const N: usize>(
    out: &mut impl Write,
    header: [u8; 4],
    body: &[u8],
) -> Result<(), PacketError> {
    let mut buf = [0u8; N];
    buf[..4].copy_from_slice(&header);
    buf[4..4 + body.len()].copy_from_slice(body);
    out.write_all(&buf[..4 + body.len()])
        .map_err(PacketError::Io)
}

/// Writes one packet in a single syscall where the underlying writer supports it. A body over the
/// cap is refused before anything is written.
pub fn write_packet(out: &mut impl Write, body: &[u8], cap: u32) -> Result<(), PacketError> {
    let len =
        u32::try_from(body.len()).map_err(|_| PacketError::TooLarge { len: u32::MAX, cap })?;
    if len > cap {
        return Err(PacketError::TooLarge { len, cap });
    }
    let header = len.to_le_bytes();
    if body.len() <= SMALL_COALESCE {
        write_coalesced::<{ 4 + SMALL_COALESCE }>(out, header, body)?;
    } else if body.len() <= MEDIUM_COALESCE {
        write_coalesced::<{ 4 + MEDIUM_COALESCE }>(out, header, body)?;
    } else if body.len() <= STACK_COALESCE {
        write_coalesced::<{ 4 + STACK_COALESCE }>(out, header, body)?;
    } else {
        let mut slices = [IoSlice::new(&header), IoSlice::new(body)];
        let mut active = &mut slices[..];
        while !active.is_empty() {
            match out.write_vectored(active) {
                Ok(0) => {
                    return Err(PacketError::Io(std::io::Error::new(
                        ErrorKind::WriteZero,
                        "failed to write whole packet",
                    )));
                }
                Ok(n) => IoSlice::advance_slices(&mut active, n),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(PacketError::Io(error)),
            }
        }
    }
    out.flush().map_err(PacketError::Io)
}

/// Writes a packet whose first 4 bytes are reserved for its length header (for example built with
/// [`crate::codec::Writer::reusing_framed`]), patching the length in place so nothing is copied.
pub fn write_framed_packet(
    out: &mut impl Write,
    framed: &mut [u8],
    cap: u32,
) -> Result<(), PacketError> {
    let Some(body_len) = framed.len().checked_sub(4) else {
        return Err(PacketError::Io(std::io::Error::new(
            ErrorKind::InvalidInput,
            "framed packet missing 4-byte length prefix",
        )));
    };
    let len = u32::try_from(body_len).map_err(|_| PacketError::TooLarge { len: u32::MAX, cap })?;
    if len > cap {
        return Err(PacketError::TooLarge { len, cap });
    }
    framed[..4].copy_from_slice(&len.to_le_bytes());
    out.write_all(framed).map_err(PacketError::Io)?;
    out.flush().map_err(PacketError::Io)
}

/// Reads one packet into `buf`, which keeps its capacity between packets.
pub fn read_packet(input: &mut impl Read, cap: u32, buf: &mut Vec<u8>) -> Result<(), PacketError> {
    let mut header = [0u8; 4];
    let mut got = 0;
    while got < header.len() {
        let rest = header
            .get_mut(got..)
            .ok_or_else(|| PacketError::Io(std::io::Error::from(ErrorKind::InvalidData)))?;
        match input.read(rest) {
            Ok(0) if got == 0 => return Err(PacketError::Closed),
            Ok(0) => return Err(PacketError::Truncated),
            Ok(count) => got += count,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(PacketError::Io(error)),
        }
    }
    let len = u32::from_le_bytes(header);
    if len > cap {
        return Err(PacketError::TooLarge { len, cap });
    }
    // Not cleared first: a buffer that already has this many bytes is read over as it is, and
    // only the part a longer packet adds is zeroed.
    buf.resize(len as usize, 0);
    input.read_exact(buf).map_err(|error| match error.kind() {
        ErrorKind::UnexpectedEof => PacketError::Truncated,
        _ => PacketError::Io(error),
    })
}
