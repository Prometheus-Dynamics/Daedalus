//! Encodes captured stage tap samples into service wire [`TapSample`] payloads.
//!
//! Scalar and structured values serialize to `kind = "json"`. Raster/bitmap buffers (raw gray,
//! RGB, BGR, RGBA, BGRA, YUV, NV12, I420, 16-bit/float depth, pre-encoded PNG/JPEG bytes, or
//! foreign handles decoded by registered [`TapForeignDecoder`] hooks) serialize to
//! `kind = "preview"` (`"image/png"` or `"image/jpeg"`) with base64-encoded bytes.

use std::collections::{BTreeMap, BTreeSet};
use std::string::String;
use std::sync::Arc;
use std::vec::Vec;

use daedalus_abi::SharedForeign;
use daedalus_backend::PortRef;
use daedalus_runner::{TapCapture, TapTable};
use daedalus_value::Owner;
use daedalus_wire::service::{TapKind, TapSample};

use super::WireCodecs;
use super::tap_png::base64_encode;
use super::tap_raster::{detect_encoded_raster, encode_fourcc_raster, try_encode_struct_raster};
use crate::LoadedHost;
use crate::builtins::json::{decode_value, value_to_json};
use crate::tap::TapPortMeta;

/// One plane of a raw raster buffer returned by a [`TapForeignDecoder`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TapRasterPlane {
    pub offset: usize,
    pub stride: usize,
    pub len: usize,
}

/// Decoded tap representation returned by a [`TapForeignDecoder`] for an opaque foreign handle.
#[derive(Clone, Debug)]
pub enum TapDecoded {
    /// Pre-encoded preview bytes (e.g. `"image/png"` or `"image/jpeg"`).
    Encoded {
        mime: &'static str,
        width: u32,
        height: u32,
        bytes: Vec<u8>,
    },
    /// Raw raster bytes described by a little-endian V4L2/DRM FourCC and plane geometry, to be
    /// PNG-encoded by the host.
    Raster {
        width: u32,
        height: u32,
        fourcc: u32,
        planes: Vec<TapRasterPlane>,
        bytes: Vec<u8>,
    },
    /// Structured JSON value for non-raster foreign handles.
    Json(serde_json::Value),
}

/// Callback invoked only on `run.tap_read` (never on the hot tick path) to decode a foreign
/// handle whose type key is passed as the second argument.
pub type TapForeignDecoder = Arc<dyn Fn(&SharedForeign, &str) -> Option<TapDecoded> + Send + Sync>;

/// Per-run tap port metadata, active tapped ports, cached encoded samples, and [`TapTable`]
/// handle, kept outside `Mutex<Run>` so `run.tap_read` never stalls a ticking run.
pub(crate) struct TapRunState {
    pub(crate) ports: BTreeMap<(u32, String), TapPortMeta>,
    pub(crate) table: Option<Arc<TapTable>>,
    pub(crate) active: BTreeSet<(u32, String)>,
    pub(crate) wire_ports: BTreeSet<PortRef>,
    /// Last encoded `(seq, TapSample)` per `tap_index` so repeated `tap_read` polls for an
    /// unchanged sequence number skip PNG/YUV/base64/JSON re-encoding completely.
    pub(crate) cached: BTreeMap<usize, (u64, TapSample)>,
}

impl TapRunState {
    pub(crate) fn from_host(host: &LoadedHost) -> TapRunState {
        TapRunState {
            ports: host.tap_ports().clone(),
            table: None,
            active: BTreeSet::new(),
            wire_ports: BTreeSet::new(),
            cached: BTreeMap::new(),
        }
    }

    pub(crate) fn reset(&mut self, host: &LoadedHost) {
        if let Some(table) = self.table.take() {
            table.clear_all();
        }
        self.ports = host.tap_ports().clone();
        self.active.clear();
        self.wire_ports.clear();
        self.cached.clear();
    }

    pub(crate) fn clear(&mut self) {
        if let Some(table) = self.table.take() {
            table.clear_all();
        }
        self.active.clear();
        self.wire_ports.clear();
        self.cached.clear();
    }
}

/// Converts one [`TapCapture`] into a wire [`TapSample`].
pub(crate) fn encode_tap_sample(
    capture: &TapCapture,
    meta: &TapPortMeta,
    codecs: &WireCodecs,
    foreign_decoders: &[TapForeignDecoder],
) -> TapSample {
    let Some(value) = capture.value.to_value() else {
        return json_sample(capture, String::from("null"));
    };

    // 1. Foreign-handle payload (e.g. zero-copy media buffers): invoke registered foreign decoders
    //    only here on tap_read, with zero hot-path overhead.
    if let Owner::Foreign(shared) = &value.owner {
        for decoder in foreign_decoders {
            if let Some(decoded) = decoder(shared, &meta.type_key) {
                match decoded {
                    TapDecoded::Encoded {
                        mime,
                        width,
                        height,
                        bytes,
                    } => {
                        return preview_sample(capture, mime, width, height, &bytes);
                    }
                    TapDecoded::Raster {
                        width,
                        height,
                        fourcc,
                        planes,
                        bytes,
                    } => {
                        if let Some(preview) =
                            encode_fourcc_raster(width, height, fourcc, &planes, &bytes)
                        {
                            return preview_sample(
                                capture,
                                preview.mime,
                                preview.width,
                                preview.height,
                                &preview.bytes,
                            );
                        }
                    }
                    TapDecoded::Json(json_val) => {
                        let text = serde_json::to_string(&json_val)
                            .unwrap_or_else(|_| String::from("null"));
                        return json_sample(capture, text);
                    }
                }
            }
        }
    }

    // 2. Pre-encoded PNG or JPEG byte payload.
    if let Some(raw) = value.bytes()
        && let Some(preview) = detect_encoded_raster(raw)
    {
        return preview_sample(capture, preview.mime, preview.width, preview.height, raw);
    }

    // 3. Structured raster buffer ({ width, height, [stride], [format/fourcc], data/bytes/... }).
    if let Some((wire_ty, wire_val)) = decode_value(&value, Some(&meta.type_expr), codecs)
        && let Some(preview) = try_encode_struct_raster(&wire_ty, &wire_val)
    {
        return preview_sample(
            capture,
            preview.mime,
            preview.width,
            preview.height,
            &preview.bytes,
        );
    }

    // 4. Structured JSON payload for all other scalar/struct/list/enum/map/detection types.
    let json_val = value_to_json(&value, Some(&meta.type_expr), codecs);
    let text = serde_json::to_string(&json_val).unwrap_or_else(|_| String::from("null"));
    json_sample(capture, text)
}

fn preview_sample(
    capture: &TapCapture,
    mime: &str,
    width: u32,
    height: u32,
    bytes: &[u8],
) -> TapSample {
    TapSample {
        kind: TapKind::Preview,
        seq: capture.seq,
        timestamp_ns: capture.timestamp_ns,
        value_json: None,
        mime: Some(String::from(mime)),
        width,
        height,
        data_b64: Some(base64_encode(bytes)),
    }
}

fn json_sample(capture: &TapCapture, text: String) -> TapSample {
    TapSample {
        kind: TapKind::Json,
        seq: capture.seq,
        timestamp_ns: capture.timestamp_ns,
        value_json: Some(text),
        mime: None,
        width: 0,
        height: 0,
        data_b64: None,
    }
}
