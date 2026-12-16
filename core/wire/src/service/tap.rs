//! Stage tap / probe payload types on the service wire.

use super::fields::{bad, get_opt_str, put_opt_str};
use crate::WireError;
use crate::codec::{Reader, Writer};

/// Kind of payload returned by `run.tap_read`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum TapKind {
    /// Structured JSON payload (`value_json` is populated).
    #[default]
    Json = 0,
    /// Encoded raster preview payload (`mime`, `width`, `height`, `data_b64` are populated).
    Preview = 1,
}

impl TapKind {
    /// Wire JSON tag string (`"json"` or `"image"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            TapKind::Json => "json",
            TapKind::Preview => "image",
        }
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<TapKind, WireError> {
        match input.u8()? {
            0 => Ok(TapKind::Json),
            1 => Ok(TapKind::Preview),
            tag => Err(bad("tap kind", u32::from(tag))),
        }
    }
}

/// One captured stage tap sample returned by `run.tap_read`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TapSample {
    pub kind: TapKind,
    pub seq: u64,
    pub timestamp_ns: u64,
    /// Serialized JSON value when `kind == TapKind::Json`.
    pub value_json: Option<String>,
    /// Media type (e.g. `"image/png"`) when `kind == TapKind::Preview`.
    pub mime: Option<String>,
    /// Raster width when `kind == TapKind::Preview`.
    pub width: u32,
    /// Raster height when `kind == TapKind::Preview`.
    pub height: u32,
    /// Base64-encoded preview bytes when `kind == TapKind::Preview`.
    pub data_b64: Option<String>,
}

impl TapSample {
    pub(crate) fn encode(&self, out: &mut Writer) -> Result<(), WireError> {
        out.record(|out| {
            out.u8(self.kind as u8);
            out.u64(self.seq);
            out.u64(self.timestamp_ns);
            put_opt_str(out, &self.value_json)?;
            put_opt_str(out, &self.mime)?;
            out.u32(self.width);
            out.u32(self.height);
            put_opt_str(out, &self.data_b64)?;
            Ok(())
        })
    }

    pub(crate) fn decode(input: &mut Reader<'_>) -> Result<TapSample, WireError> {
        input.record(|input| {
            Ok(TapSample {
                kind: TapKind::decode(input)?,
                seq: input.u64()?,
                timestamp_ns: input.u64()?,
                value_json: get_opt_str(input)?,
                mime: get_opt_str(input)?,
                width: input.u32()?,
                height: input.u32()?,
                data_b64: get_opt_str(input)?,
            })
        })
    }
}
