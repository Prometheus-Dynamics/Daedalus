//! Integration tests for stage tap raster/preview decoding, foreign-handle preview hooks,
//! nested registered struct decoding, and zero overhead when untapped.

#![cfg(all(feature = "listen", feature = "planner"))]

use std::ffi::c_void;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use daedalus_abi::{
    ForeignHandle, OwnedStep, SharedForeign, SlotState, Slots, Step, StepCx, StepEnd,
    foreign_interface, provide_foreign,
};
use daedalus_backend::{
    Backend, CompileCx, Compiled, MemorySpace, NodeRef, Offer, PortRef, Refusal, Region, SpaceKind,
    StepUnit, Transfer, UnitInfo,
};
use daedalus_client::protocol::{StartConfig, StopMode, TapKind, TypedValue};
use daedalus_client::{Client, Endpoint, Options};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_host::listen::{Listener, ServiceHost, TapDecoded, TapRasterPlane, WireCodecs};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_runner::{INLINE_BYTES, put_foreign, put_shared, read_inline, write_inline};
use daedalus_types::{Field, PortIndex, Scalar, SpaceIndex, TypeExpr, TypeIndex, TypeKey};
use daedalus_wire::codec::Writer;
use daedalus_wire::{Schema, WireType, WireValue, encode_bare};

const U32_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::U32);
const F32_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::F32);
const STR_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::String);
const BYTES_EXPR: TypeExpr = TypeExpr::Scalar(Scalar::Bytes);

const STRIDED_RASTER_FIELDS: &[Field] = &[
    Field {
        name: "width",
        ty: U32_EXPR,
    },
    Field {
        name: "height",
        ty: U32_EXPR,
    },
    Field {
        name: "stride",
        ty: U32_EXPR,
    },
    Field {
        name: "format",
        ty: STR_EXPR,
    },
    Field {
        name: "data",
        ty: BYTES_EXPR,
    },
];
const STRIDED_RASTER_EXPR: TypeExpr = TypeExpr::Struct(STRIDED_RASTER_FIELDS);

const ITEM_FIELDS: &[Field] = &[
    Field {
        name: "id",
        ty: U32_EXPR,
    },
    Field {
        name: "score",
        ty: F32_EXPR,
    },
];
const ITEM_EXPR: TypeExpr = TypeExpr::Struct(ITEM_FIELDS);
const ITEM_REF_EXPR: TypeExpr = TypeExpr::Opaque(TypeKey::new("tap.item"));
const BATCH_FIELDS: &[Field] = &[
    Field {
        name: "count",
        ty: U32_EXPR,
    },
    Field {
        name: "items",
        ty: TypeExpr::List(&ITEM_REF_EXPR),
    },
];
const BATCH_EXPR: TypeExpr = TypeExpr::Struct(BATCH_FIELDS);
const MEDIA_OPAQUE_EXPR: TypeExpr = TypeExpr::Opaque(TypeKey::new("tap.foreign_raster"));

foreign_interface! {
    pub interface TestRasterFace("tap:test_raster", version = 1);
    pub struct TestRasterTable {
        pub width: extern "C" fn(*const c_void) -> u32,
        pub height: extern "C" fn(*const c_void) -> u32,
        pub fourcc: extern "C" fn(*const c_void) -> u32,
        pub data_len: extern "C" fn(*const c_void) -> usize,
        pub data_byte: extern "C" fn(*const c_void, usize) -> u8,
    }
}

struct ForeignRaster {
    width: u32,
    height: u32,
    fourcc: u32,
    bytes: Vec<u8>,
}

// Build a zero-unsafe foreign handle for testing: use a static table backed by a mutex so
// `core/host/tests/` stays 100% `#![forbid(unsafe_code)]` compliant.
static FOREIGN_RASTERS: std::sync::Mutex<Vec<ForeignRaster>> = std::sync::Mutex::new(Vec::new());

extern "C" fn fixed_width(_: *const c_void) -> u32 {
    FOREIGN_RASTERS
        .lock()
        .unwrap()
        .last()
        .map_or(0, |r| r.width)
}

extern "C" fn fixed_height(_: *const c_void) -> u32 {
    FOREIGN_RASTERS
        .lock()
        .unwrap()
        .last()
        .map_or(0, |r| r.height)
}

extern "C" fn fixed_fourcc(_: *const c_void) -> u32 {
    FOREIGN_RASTERS
        .lock()
        .unwrap()
        .last()
        .map_or(0, |r| r.fourcc)
}

extern "C" fn fixed_len(_: *const c_void) -> usize {
    FOREIGN_RASTERS
        .lock()
        .unwrap()
        .last()
        .map_or(0, |r| r.bytes.len())
}

extern "C" fn fixed_byte(_: *const c_void, at: usize) -> u8 {
    FOREIGN_RASTERS
        .lock()
        .unwrap()
        .last()
        .and_then(|r| r.bytes.get(at).copied())
        .unwrap_or(0)
}

struct ForeignMarker;

static TEST_RASTER_TABLE: TestRasterTable = TestRasterTable {
    width: fixed_width,
    height: fixed_height,
    fourcc: fixed_fourcc,
    data_len: fixed_len,
    data_byte: fixed_byte,
};

provide_foreign!(ForeignMarker: TestRasterFace = &TEST_RASTER_TABLE);

struct EmitStrided;
impl OwnedStep for EmitStrided {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(mode) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        let (w, h, stride, fmt, bytes): (u32, u32, u32, &str, Vec<u8>) = match mode {
            // 0: BGR24 2x2 with padded stride = 8 (row_bytes = 6, 2 padding bytes per row)
            0 => (
                2,
                2,
                8,
                "BGR24",
                vec![
                    0, 0, 255, 0, 255, 0, 99, 99, // row 0 + pad
                    255, 0, 0, 255, 255, 255, 88, 88, // row 1 + pad
                ],
            ),
            // 1: YUYV 4x2 packed 4:2:2
            1 => (4, 2, 8, "YUYV", vec![128u8; 16]),
            // 2: NV12 4x2 (Y: 8 bytes, UV: 4 bytes)
            2 => (
                4,
                2,
                4,
                "NV12",
                vec![180, 180, 180, 180, 90, 90, 90, 90, 128, 128, 128, 128],
            ),
            // 3: D32F 2x2 float depth
            3 => {
                let mut b = Vec::new();
                for v in [1.0f32, 2.0, 3.0, 5.0] {
                    b.extend_from_slice(&v.to_le_bytes());
                }
                (2, 2, 8, "D32F", b)
            }
            // 4: Pre-encoded JPEG inside struct payload (SOI + SOF0 4x2 + EOI)
            _ => (
                0,
                0,
                0,
                "MJPG",
                vec![
                    0xFF, 0xD8, 0xFF, 0xC0, 0x00, 0x0B, 0x08, 0x00, 0x02, 0x00, 0x04, 0x01, 0x01,
                    0x11, 0x00, 0xFF, 0xD9,
                ],
            ),
        };
        let wire_ty = WireType::from_expr(&STRIDED_RASTER_EXPR);
        let wire_val = WireValue::Struct(vec![
            WireValue::U32(w),
            WireValue::U32(h),
            WireValue::U32(stride),
            WireValue::String(fmt.to_owned()),
            WireValue::Bytes(bytes),
        ]);
        let mut writer = Writer::new();
        encode_bare(&wire_ty, &wire_val, &Schema::new(), &mut writer).unwrap();
        if let Some(cell) = slots.cell(1) {
            put_shared(cell, TypeIndex(0), SpaceIndex(0), Arc::from(writer.buf));
        }
        StepEnd::Done
    }
}

struct PassThrough;
impl OwnedStep for PassThrough {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let slice = slots.as_mut_slice();
        if slice.len() < 2 || slice[0].state != SlotState::Full as u32 {
            return StepEnd::Skipped;
        }
        let (inputs, outputs) = slice.split_at_mut(1);
        daedalus_runner::hand_on(&mut inputs[0], &mut outputs[0]);
        StepEnd::Done
    }
}

struct EmitForeign;
impl OwnedStep for EmitForeign {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(seed) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        let luma = (seed & 0xFF) as u8;
        FOREIGN_RASTERS.lock().unwrap().push(ForeignRaster {
            width: 4,
            height: 2,
            fourcc: u32::from_le_bytes(*b"NV12"),
            bytes: vec![
                luma, luma, luma, luma, luma, luma, luma, luma, 128, 128, 128, 128,
            ],
        });
        let handle = SharedForeign::new(ForeignHandle::from_arc::<ForeignMarker, TestRasterFace>(
            Arc::new(ForeignMarker),
        ));
        if let Some(out) = slots.cell(1) {
            put_foreign(out, TypeIndex(0), SpaceIndex(0), handle);
        }
        StepEnd::Done
    }
}

struct ConsumeForeign {
    out: [u8; INLINE_BYTES],
}
impl OwnedStep for ConsumeForeign {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let ready = slots
            .cell(0)
            .is_some_and(|c| c.state == SlotState::Full as u32);
        if !ready {
            return StepEnd::Skipped;
        }
        if let Some(out) = slots.cell(1) {
            write_inline(&1u32, &mut self.out, out);
        }
        StepEnd::Done
    }
}

struct EmitNested;
impl OwnedStep for EmitNested {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(base) = slots.cell(0).and_then(|c| read_inline::<u32>(c)) else {
            return StepEnd::Skipped;
        };
        let item_ty = WireType::from_expr(&ITEM_EXPR);
        let batch_ty = WireType::Struct(vec![
            ("count".to_owned(), WireType::Scalar(Scalar::U32)),
            ("items".to_owned(), WireType::List(Box::new(item_ty))),
        ]);
        let batch_val = WireValue::Struct(vec![
            WireValue::U32(2),
            WireValue::List(vec![
                WireValue::Struct(vec![WireValue::U32(base), WireValue::F32(0.5)]),
                WireValue::Struct(vec![WireValue::U32(base + 2), WireValue::F32(1.25)]),
            ]),
        ]);
        let mut writer = Writer::new();
        encode_bare(&batch_ty, &batch_val, &Schema::new(), &mut writer).unwrap();
        if let Some(cell) = slots.cell(1) {
            put_shared(cell, TypeIndex(0), SpaceIndex(0), Arc::from(writer.buf));
        }
        StepEnd::Done
    }
}

struct TapTestBackend;

impl Backend for TapTestBackend {
    fn id(&self) -> &str {
        "tap.test"
    }

    fn memory(&self) -> Vec<MemorySpace> {
        vec![MemorySpace {
            id: "host".into(),
            kind: SpaceKind::Host,
            readable: true,
        }]
    }

    fn transfers(&self) -> Vec<Transfer> {
        Vec::new()
    }

    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        offer
            .nodes
            .iter()
            .map(|n| NodeRef {
                node: n.node,
                body: n.body,
            })
            .collect()
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let mut units = Vec::new();
        for &node in region.nodes {
            let body = cx
                .bodies
                .iter()
                .find(|b| b.node == node)
                .ok_or_else(|| Refusal::whole_region("missing body"))?;
            let step = match body.id {
                "tap.emit_strided" => Step::boxed(EmitStrided),
                "tap.pass_strided" | "tap.pass_nested" | "tap.pass_item" => {
                    Step::boxed(PassThrough)
                }
                "tap.emit_foreign" => Step::boxed(EmitForeign),
                "tap.consume_foreign" => Step::boxed(ConsumeForeign {
                    out: [0u8; INLINE_BYTES],
                }),
                "tap.emit_nested" => Step::boxed(EmitNested),
                other => return Err(Refusal::whole_region(other)),
            };
            units.push(StepUnit {
                step,
                info: UnitInfo {
                    covers: vec![node],
                    reads: vec![PortRef {
                        node,
                        port: PortIndex(0),
                    }],
                    writes: vec![PortRef {
                        node,
                        port: PortIndex(0),
                    }],
                    ..Default::default()
                },
                patch: None,
            });
        }
        Ok(Compiled::Steps(units))
    }
}

fn start_tap_host() -> (Arc<ServiceHost>, Arc<AtomicUsize>, Listener, Client) {
    let mut reg = Registry::new();
    let mut add = |id: &str,
                   in_ty: TypeRef,
                   in_expr: Option<TypeExpr>,
                   out_ty: TypeRef,
                   out_expr: Option<TypeExpr>| {
        let mut p_in = OwnedPort::new("in", in_ty);
        p_in.expr = in_expr;
        let mut p_out = OwnedPort::new("out", out_ty);
        p_out.expr = out_expr;
        let decl = OwnedDecl::new(
            id,
            "tap.test",
            vec![p_in],
            vec![p_out],
            OwnedBody::text("tap.test", ""),
        );
        reg.register_owned(decl).expect("register decl");
    };
    add(
        "tap.emit_strided",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(TypeKey::new("tap.strided")),
        Some(STRIDED_RASTER_EXPR),
    );
    add(
        "tap.pass_strided",
        TypeRef::Key(TypeKey::new("tap.strided")),
        Some(STRIDED_RASTER_EXPR),
        TypeRef::Key(TypeKey::new("tap.strided")),
        Some(STRIDED_RASTER_EXPR),
    );
    add(
        "tap.emit_foreign",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(TypeKey::new("tap.foreign_raster")),
        Some(MEDIA_OPAQUE_EXPR),
    );
    add(
        "tap.consume_foreign",
        TypeRef::Key(TypeKey::new("tap.foreign_raster")),
        Some(MEDIA_OPAQUE_EXPR),
        TypeRef::Key(Scalar::U32.key()),
        None,
    );
    // Register `tap.item` via a node port so `tap.batch` (which references `TypeExpr::Opaque("tap.item")`)
    // tests recursive nested type resolution in `WireCodecs::learn_key`.
    add(
        "tap.pass_item",
        TypeRef::Key(TypeKey::new("tap.item")),
        Some(ITEM_EXPR),
        TypeRef::Key(TypeKey::new("tap.item")),
        Some(ITEM_EXPR),
    );
    add(
        "tap.emit_nested",
        TypeRef::Key(Scalar::U32.key()),
        None,
        TypeRef::Key(TypeKey::new("tap.batch")),
        Some(BATCH_EXPR),
    );
    add(
        "tap.pass_nested",
        TypeRef::Key(TypeKey::new("tap.batch")),
        Some(BATCH_EXPR),
        TypeRef::Key(TypeKey::new("tap.batch")),
        Some(BATCH_EXPR),
    );

    let decoder_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&decoder_calls);
    let foreign_decoder: daedalus_host::listen::TapForeignDecoder =
        Arc::new(move |shared, _type_key| {
            calls_ref.fetch_add(1, Ordering::Relaxed);
            let view = shared.view::<TestRasterFace>().ok()?;
            let vtable = view.vtable();
            let width = (vtable.width)(view.data());
            let height = (vtable.height)(view.data());
            let fourcc = (vtable.fourcc)(view.data());
            let len = (vtable.data_len)(view.data());
            let mut bytes = Vec::with_capacity(len);
            for i in 0..len {
                bytes.push((vtable.data_byte)(view.data(), i));
            }
            Some(TapDecoded::Raster {
                width,
                height,
                fourcc,
                planes: vec![TapRasterPlane {
                    offset: 0,
                    stride: width as usize,
                    len: (width * height) as usize,
                }],
                bytes,
            })
        });

    let host = ServiceHost::builder(reg)
        .with_builtins()
        .with_tap_foreign_decoder(foreign_decoder)
        .backend(Arc::new(TapTestBackend))
        .codecs(WireCodecs::byte_form())
        .build();
    let (listener, addr): (_, SocketAddr) =
        host.listen_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).unwrap();
    (host, decoder_calls, listener, client)
}

fn bridge(id: &str, ports: &[(&str, &str)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    node.kind = NodeKindDoc::HostBridge;
    for (name, ty) in ports {
        node.port_types.insert((*name).to_owned(), (*ty).to_owned());
    }
    node
}

fn edge(from_node: u32, from_port: &str, to_node: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from_node,
            port: from_port.to_owned(),
        },
        to: PortRefDoc {
            node: to_node,
            port: to_port.to_owned(),
        },
        policy: EdgePolicyDoc::Fifo,
    }
}

fn doc_json(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> String {
    GraphDoc::new(GraphBody {
        nodes,
        edges,
        ..GraphBody::default()
    })
    .to_json()
    .unwrap()
}

fn u32_val(v: u32) -> TypedValue {
    TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(v))
}

#[test]
fn tap_decodes_strided_bgr_yuyv_nv12_depth_and_mjpeg_to_previews() {
    let (host, _calls, listener, client) = start_tap_host();
    let g = doc_json(
        vec![
            bridge("in_b", &[("mode", "u32")]),
            NodeDoc::new("tap.emit_strided"),
            NodeDoc::new("tap.pass_strided"),
            bridge("out_b", &[("out", "tap.strided")]),
        ],
        vec![
            edge(0, "mode", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "out"),
        ],
    );
    client.put_graph("strided_g", &g).unwrap();
    let run = client.start("strided_g", StartConfig::default()).unwrap();
    client.tap(run, 1, "out").unwrap();

    for (mode, expected_mime, expected_prefix, w, h) in [
        (0u32, "image/png", "iVBORw0KGgo", 2u32, 2u32),
        (1, "image/png", "iVBORw0KGgo", 4, 2),
        (2, "image/png", "iVBORw0KGgo", 4, 2),
        (3, "image/png", "iVBORw0KGgo", 2, 2),
        (4, "image/jpeg", "/9j/", 4, 2),
    ] {
        client.feed(run, "mode", u32_val(mode)).unwrap();
        client.step(run, 1).unwrap();
        let _ = client.take(run, "out").unwrap();
        let sample = client
            .tap_read(run, 1, "out")
            .unwrap()
            .expect("captured preview");
        assert_eq!(sample.kind, TapKind::Preview, "mode={mode}");
        assert_eq!(sample.mime.as_deref(), Some(expected_mime), "mode={mode}");
        assert_eq!((sample.width, sample.height), (w, h), "mode={mode}");
        let b64 = sample.data_b64.as_deref().expect("base64 preview");
        assert!(
            b64.starts_with(expected_prefix),
            "mode={mode} unexpected header: {b64}"
        );
    }

    client.untap(run, 1, "out").unwrap();
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn tap_decodes_foreign_handle_raster_with_zero_untapped_overhead() {
    let (host, decoder_calls, listener, client) = start_tap_host();
    let g = doc_json(
        vec![
            bridge("in_b", &[("seed", "u32")]),
            NodeDoc::new("tap.emit_foreign"),
            NodeDoc::new("tap.consume_foreign"),
            bridge("out_b", &[("ok", "u32")]),
        ],
        vec![
            edge(0, "seed", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "ok"),
        ],
    );
    client.put_graph("foreign_g", &g).unwrap();
    let run = client.start("foreign_g", StartConfig::default()).unwrap();

    // Untapped: stepping invokes foreign decoder 0 times.
    client.feed(run, "seed", u32_val(100)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(
        client.take(run, "ok").unwrap().unwrap().value,
        WireValue::U32(1)
    );
    assert_eq!(decoder_calls.load(Ordering::Relaxed), 0);
    assert!(client.tap_read(run, 1, "out").unwrap().is_none());

    // Tapped: foreign NV12 handle decodes to real PNG preview on tap_read!
    client.tap(run, 1, "out").unwrap();
    client.feed(run, "seed", u32_val(200)).unwrap();
    client.step(run, 1).unwrap();
    assert_eq!(
        client.take(run, "ok").unwrap().unwrap().value,
        WireValue::U32(1)
    );
    // Hot tick path still did NOT invoke the foreign decoder until tap_read!
    assert_eq!(decoder_calls.load(Ordering::Relaxed), 0);

    let sample = client
        .tap_read(run, 1, "out")
        .unwrap()
        .expect("foreign raster preview");
    assert_eq!(decoder_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sample.kind, TapKind::Preview);
    assert_eq!(sample.mime.as_deref(), Some("image/png"));
    assert_eq!((sample.width, sample.height), (4, 2));
    let b64 = sample.data_b64.as_deref().expect("base64 png");
    assert!(b64.starts_with("iVBORw0KGgo"), "got {b64}");

    // Repeated tap_read for the same seq must hit the per-seq cache with ZERO re-decode!
    let cached = client
        .tap_read(run, 1, "out")
        .unwrap()
        .expect("cached foreign raster preview");
    assert_eq!(
        decoder_calls.load(Ordering::Relaxed),
        1,
        "repeated tap_read for unchanged seq must hit cache without invoking foreign decoder"
    );
    assert_eq!(cached.seq, sample.seq);
    assert_eq!(cached.data_b64, sample.data_b64);

    // Next tick produces a new seq -> cache invalidates and decodes the fresh sample!
    client.feed(run, "seed", u32_val(50)).unwrap();
    client.step(run, 1).unwrap();
    let _ = client.take(run, "ok").unwrap();
    let fresh = client
        .tap_read(run, 1, "out")
        .unwrap()
        .expect("fresh foreign raster preview");
    assert_eq!(decoder_calls.load(Ordering::Relaxed), 2);
    assert!(fresh.seq > sample.seq);
    assert_ne!(fresh.data_b64, sample.data_b64);

    client.untap(run, 1, "out").unwrap();
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}

#[test]
fn tap_decodes_nested_registered_struct_to_real_json() {
    let (host, _calls, listener, client) = start_tap_host();
    let g = doc_json(
        vec![
            bridge("in_b", &[("base", "u32")]),
            NodeDoc::new("tap.emit_nested"),
            NodeDoc::new("tap.pass_nested"),
            bridge("out_b", &[("out", "tap.batch")]),
        ],
        vec![
            edge(0, "base", 1, "in"),
            edge(1, "out", 2, "in"),
            edge(2, "out", 3, "out"),
        ],
    );
    client.put_graph("nested_g", &g).unwrap();
    let run = client.start("nested_g", StartConfig::default()).unwrap();
    client.tap(run, 1, "out").unwrap();

    client.feed(run, "base", u32_val(7)).unwrap();
    client.step(run, 1).unwrap();
    let _ = client.take(run, "out").unwrap();

    let sample = client
        .tap_read(run, 1, "out")
        .unwrap()
        .expect("nested struct tap");
    assert_eq!(sample.kind, TapKind::Json);
    let parsed: serde_json::Value =
        serde_json::from_str(sample.value_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        parsed,
        serde_json::json!({
            "count": 2,
            "items": [
                {"id": 7, "score": 0.5},
                {"id": 9, "score": 1.25}
            ]
        })
    );

    client.untap(run, 1, "out").unwrap();
    client.stop(run, StopMode::Immediate).unwrap();
    host.shutdown();
    listener.join();
}
