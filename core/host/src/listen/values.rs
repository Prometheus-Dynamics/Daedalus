//! Wire codecs: how a value of one type key crosses the service wire. A port whose type has no
//! entry here cannot be fed or taken through the service, and a request that tries is refused as
//! unsupported.
//!
//! Besides the codecs a host is built with, a keyed type whose structure the registry knows (a
//! loaded plugin's declaration said it, or a linked `Typed` type's did) gets one when a run with a
//! port of it starts: the client sends the value as that structure, and the port gets the type's
//! wire form, the bytes its own `WireForm` reads. An output goes back the same way.

use std::boxed::Box;
use std::collections::BTreeMap;
use std::format;
use std::string::String;
use std::sync::{Arc, RwLock};
use std::vec::Vec;

use daedalus_registry::{HeldForm, Registry};
use daedalus_types::{Scalar, TypeKey};
use daedalus_value::{InlineBytes, Owner, Value};
use daedalus_wire::codec::Writer;
use daedalus_wire::{Schema, WireType, WireValue, decode_placed, encode_bare};

use crate::{FeedOutcome, Host, HostError};

/// Why a codec did not feed a value.
#[derive(Debug)]
pub enum FeedRefusal {
    /// The wire value is not one this type is built from.
    Shape,
    /// The value's wire form is not one the Rust type the port's nodes hold reads.
    Unread,
    /// The host refused the payload.
    Host(HostError),
}

/// Why an output's value crosses no wire: its key's codec read nothing of it.
pub(crate) fn unread(port: &str, key: &str) -> String {
    format!("the value in `{port}` is not held as a `{key}`: its codec read nothing of it")
}

type FeedFn = Box<
    dyn Fn(&mut Host<'static>, &str, &WireValue) -> Result<FeedOutcome, FeedRefusal> + Send + Sync,
>;
type ReadFn = Box<dyn Fn(&Value) -> Option<WireValue> + Send + Sync>;

/// One type's codec: the wire type its values travel as, and both directions.
pub struct WireCodec {
    pub(crate) ty: WireType,
    pub(crate) feed: FeedFn,
    pub(crate) read: ReadFn,
    /// The held form a learned codec was made with: a key learned again with one it lacked gets
    /// a new codec.
    held: Option<HeldForm>,
}

impl WireCodec {
    /// A codec for a type the graph passes as an `Arc<T>`.
    pub fn typed<T: daedalus_types::Typed + Send + Sync + 'static>(
        ty: WireType,
        to_wire: impl Fn(&T) -> WireValue + Send + Sync + 'static,
        from_wire: impl Fn(&WireValue) -> Option<T> + Send + Sync + 'static,
    ) -> WireCodec {
        WireCodec {
            held: None,
            ty,
            feed: Box::new(move |host, port, value| {
                let payload = from_wire(value).ok_or(FeedRefusal::Shape)?;
                host.feed_typed(port, Arc::new(payload))
                    .map_err(FeedRefusal::Host)
            }),
            read: Box::new(move |value| value.read::<T, _>(&to_wire)),
        }
    }

    /// A codec for a type whose values are at most 16 bytes and travel in place, as plain data
    /// does: a number is its little-endian bytes. `to_wire` reads those bytes back.
    pub fn inline(
        ty: WireType,
        to_wire: impl Fn(&[u8]) -> Option<WireValue> + Send + Sync + 'static,
        from_wire: impl Fn(&WireValue) -> Option<InlineBytes<16>> + Send + Sync + 'static,
    ) -> WireCodec {
        WireCodec {
            held: None,
            ty,
            feed: Box::new(move |host, port, value| {
                let bytes = from_wire(value).ok_or(FeedRefusal::Shape)?;
                feed_owner(host, port, Owner::Inline(bytes))
            }),
            read: Box::new(move |value| to_wire(value.bytes()?)),
        }
    }

    /// A codec for a type whose values are a run of bytes that is shared, not copied, as a
    /// backend that reads a cell's bytes expects: a plugin, or a worker.
    pub fn shared(
        ty: WireType,
        to_wire: impl Fn(&[u8]) -> Option<WireValue> + Send + Sync + 'static,
        from_wire: impl Fn(&WireValue) -> Option<Arc<[u8]>> + Send + Sync + 'static,
    ) -> WireCodec {
        WireCodec {
            held: None,
            ty,
            feed: Box::new(move |host, port, value| {
                let bytes = from_wire(value).ok_or(FeedRefusal::Shape)?;
                feed_owner(host, port, Owner::Shared(bytes))
            }),
            read: Box::new(move |value| to_wire(value.bytes()?)),
        }
    }

    /// A codec for a keyed type made of `ty`: the client sends the value as `ty`, and the port gets
    /// the type's wire form, which a backend that reads a cell's bytes takes and a node's own
    /// `WireForm` reads. With `held`, the form of a linked type whose nodes hold its values as Rust
    /// values, the port gets that Rust value, read from the wire form by the type's own
    /// `WireForm`, and an output a node holds so is written as its wire form to be read back.
    pub fn structured(ty: WireType, held: Option<HeldForm>) -> WireCodec {
        let reads = ty.clone();
        WireCodec {
            held,
            ty: ty.clone(),
            feed: Box::new(move |host, port, value| {
                let mut out = Writer::new();
                // The service read the value as the type it came with, which the feed checked is
                // `ty`: it has the structure, so this refuses only what no packet carries.
                encode_bare(&ty, value, &Schema::new(), &mut out)
                    .map_err(|_| FeedRefusal::Shape)?;
                let Some(held) = held else {
                    return feed_owner(host, port, Owner::Shared(Arc::from(out.buf)));
                };
                let (value, ops) = (held.read)(&out.buf).ok_or(FeedRefusal::Unread)?;
                host.feed_erased(port, value, ops)
                    .map_err(FeedRefusal::Host)
            }),
            read: Box::new(move |value| {
                let held_bytes;
                let bytes = match value.bytes() {
                    Some(bytes) => bytes,
                    None => {
                        held_bytes = held?.bytes(value)?;
                        &held_bytes[..]
                    }
                };
                decode_placed(&reads, bytes, &Schema::new()).ok()
            }),
        }
    }

    /// Also reads a value held the other way: `other` is tried when this codec's own reading
    /// finds nothing. A graph's nodes decide how they hold an output, and a take accepts both.
    fn or_read(
        mut self,
        other: impl Fn(&Value) -> Option<WireValue> + Send + Sync + 'static,
    ) -> WireCodec {
        let own = self.read;
        self.read = Box::new(move |value| own(value).or_else(|| other(value)));
        self
    }

    /// The wire type this codec's values travel as.
    pub fn wire_type(&self) -> &WireType {
        &self.ty
    }
}

/// Feeds a value made of bytes into `port`, with the port's own type and memory space.
fn feed_owner(
    host: &mut Host<'static>,
    port: &str,
    owner: Owner,
) -> Result<FeedOutcome, FeedRefusal> {
    let spec = host.input(port).map_err(FeedRefusal::Host)?;
    let value = Value {
        ty: spec.ty,
        space: spec.space,
        owner,
    };
    host.feed(port, value).map_err(FeedRefusal::Host)
}

macro_rules! number {
    ($codecs:ident, $($scalar:ident, $ty:ty, $wire:ident, $back:ty);* $(;)?) => {$(
        $codecs.insert(
            &Scalar::$scalar.key(),
            WireCodec::inline(
                WireType::Scalar(Scalar::$scalar),
                |bytes| {
                    let value = <$ty>::from_le_bytes(bytes.try_into().ok()?);
                    Some(WireValue::$wire(value as $back))
                },
                |value| match value {
                    WireValue::$wire(value) => {
                        let value = <$ty>::try_from(*value).ok()?;
                        InlineBytes::from_slice(&value.to_le_bytes())
                    }
                    _ => None,
                },
            )
            // A node may also hand a number out as a typed payload.
            .or_read(|value| value.read::<$ty, _>(|value| WireValue::$wire(*value as $back))),
        );
    )*};
}

fn text(bytes: &[u8]) -> Option<WireValue> {
    core::str::from_utf8(bytes)
        .ok()
        .map(|text| WireValue::String(String::from(text)))
}

/// The codecs of one host, by type key: those it was built with, and those learned for keyed
/// types the registry knows the structure of.
#[derive(Default)]
pub struct WireCodecs {
    by_key: BTreeMap<String, Arc<WireCodec>>,
    learned: RwLock<BTreeMap<String, Arc<WireCodec>>>,
}

impl WireCodecs {
    /// No codecs at all.
    pub fn new() -> WireCodecs {
        WireCodecs::default()
    }

    /// The codecs of every scalar. Numbers, bool and unit travel in place, as their bytes, which
    /// every backend reads. Text and bytes are fed as the typed payloads (`String`, `Vec<u8>`)
    /// that nodes written as Rust functions take. A take reads either form.
    pub fn scalars() -> WireCodecs {
        let mut codecs = WireCodecs::plain();
        codecs.insert(
            &Scalar::String.key(),
            WireCodec::typed::<String>(
                WireType::Scalar(Scalar::String),
                |text| WireValue::String(text.clone()),
                |value| match value {
                    WireValue::String(text) => Some(text.clone()),
                    _ => None,
                },
            )
            .or_read(|value| text(value.bytes()?)),
        );
        codecs.insert(
            &Scalar::Bytes.key(),
            WireCodec::typed::<Vec<u8>>(
                WireType::Scalar(Scalar::Bytes),
                |bytes| WireValue::Bytes(bytes.clone()),
                |value| match value {
                    WireValue::Bytes(bytes) => Some(bytes.clone()),
                    _ => None,
                },
            )
            .or_read(|value| Some(WireValue::Bytes(value.bytes()?.to_vec()))),
        );
        codecs
    }

    /// As [`scalars`](WireCodecs::scalars), with text and bytes fed as shared bytes: the form a
    /// backend that reads a cell's bytes takes, as a plugin's and a worker's do.
    pub fn byte_form() -> WireCodecs {
        let mut codecs = WireCodecs::plain();
        codecs.insert(
            &Scalar::String.key(),
            WireCodec::shared(
                WireType::Scalar(Scalar::String),
                text,
                |value| match value {
                    WireValue::String(text) => Some(Arc::from(text.as_bytes())),
                    _ => None,
                },
            )
            .or_read(|value| value.read::<String, _>(|text| WireValue::String(text.clone()))),
        );
        codecs.insert(
            &Scalar::Bytes.key(),
            WireCodec::shared(
                WireType::Scalar(Scalar::Bytes),
                |bytes| Some(WireValue::Bytes(bytes.to_vec())),
                |value| match value {
                    WireValue::Bytes(bytes) => Some(Arc::from(bytes.as_slice())),
                    _ => None,
                },
            )
            .or_read(|value| value.read::<Vec<u8>, _>(|bytes| WireValue::Bytes(bytes.clone()))),
        );
        codecs
    }

    /// The scalars that are plain data: the numbers, bool and unit.
    fn plain() -> WireCodecs {
        let mut codecs = WireCodecs::new();
        number!(codecs,
            I8, i8, I8, i8; I16, i16, I16, i16; I32, i32, I32, i32; Int, i64, I64, i64;
            ISize, isize, ISize, i64; U8, u8, U8, u8; U16, u16, U16, u16; U32, u32, U32, u32;
            U64, u64, U64, u64; USize, usize, USize, u64; F32, f32, F32, f32;
            Float, f64, F64, f64;
        );
        codecs.insert(
            &Scalar::Bool.key(),
            WireCodec::inline(
                WireType::Scalar(Scalar::Bool),
                // Not every byte is a bool, so the byte is read as a number.
                |bytes| match bytes {
                    [byte] => Some(WireValue::Bool(*byte != 0)),
                    _ => None,
                },
                |value| match value {
                    WireValue::Bool(value) => InlineBytes::from_slice(&[u8::from(*value)]),
                    _ => None,
                },
            )
            .or_read(|value| value.read::<bool, _>(|value| WireValue::Bool(*value))),
        );
        codecs.insert(
            &Scalar::Unit.key(),
            WireCodec::inline(
                WireType::Scalar(Scalar::Unit),
                |_| Some(WireValue::Unit),
                |value| matches!(value, WireValue::Unit).then(InlineBytes::new),
            )
            .or_read(|_| Some(WireValue::Unit)),
        );
        codecs
    }

    /// Registers the codec for `key`. A later entry for the same key replaces it.
    pub fn insert(&mut self, key: &TypeKey, codec: WireCodec) {
        self.by_key
            .insert(String::from(key.as_str()), Arc::new(codec));
    }

    /// The codec for `key`: one the host was built with, or one learned for its structure.
    pub fn get(&self, key: &str) -> Option<Arc<WireCodec>> {
        if let Some(codec) = self.by_key.get(key) {
            return Some(Arc::clone(codec));
        }
        let learned = self
            .learned
            .read()
            .unwrap_or_else(|error| error.into_inner());
        learned.get(key).cloned()
    }

    /// Learns a codec for a single type key if `registry` knows its structure. Nested named types
    /// registered in `registry` are recursively expanded so composite plugin structs learn full
    /// codecs too.
    pub(crate) fn learn_key(&self, registry: &Registry, type_key: &str) {
        if self.by_key.contains_key(type_key) {
            return;
        }
        let Ok(key) = TypeKey::shared(type_key) else {
            return;
        };
        let Some(record) = registry.types().get(&key) else {
            return;
        };
        let ty = resolve_wire_type(&record.expr, registry, 0);
        let mut opaque = Vec::new();
        collect_opaque(&ty, &mut opaque);
        if !opaque.is_empty() {
            return;
        }
        let mut learned = self
            .learned
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if learned
            .get(type_key)
            .is_none_or(|known| known.ty != ty || known.held != record.held)
        {
            learned.insert(
                String::from(type_key),
                Arc::new(WireCodec::structured(ty, record.held)),
            );
        }
    }

    /// Learns a codec for each port of `host` whose type has none it was built with and is a key
    /// `registry` knows the structure of. A structure that holds an opaque type is left out: its
    /// bytes are that type's own codec's. A key whose structure changed, as a plugin loaded again
    /// may have, gets the new one.
    pub(crate) fn learn(&self, registry: &Registry, host: &Host<'static>) {
        for info in host.port_infos() {
            self.learn_key(registry, info.type_key);
        }
    }

    /// Learns codecs for all intermediate tappable ports and all registered structured types so
    /// `data.to_json` and `run.tap_read` decode intermediate stages cleanly.
    pub(crate) fn learn_loaded(&self, registry: &Registry, loaded: &crate::LoadedHost) {
        self.learn(registry, loaded.host_ref());
        for meta in loaded.tap_ports().values() {
            self.learn_key(registry, &meta.type_key);
        }
        for record in registry.types().records() {
            self.learn_key(registry, record.key.as_str());
        }
    }

    /// The type keys that travel as opaque bytes. A hello lists them, so a client knows which
    /// opaque values this host reads.
    pub fn opaque_keys(&self) -> Vec<String> {
        let mut keys = Vec::new();
        for codec in self.by_key.values() {
            collect_opaque(&codec.ty, &mut keys);
        }
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

fn resolve_wire_type(expr: &daedalus_types::TypeExpr, registry: &Registry, depth: u8) -> WireType {
    const MAX_DEPTH: u8 = 16;
    use daedalus_types::TypeExpr;
    match expr {
        TypeExpr::Scalar(scalar) => WireType::Scalar(*scalar),
        TypeExpr::Opaque(key) => {
            if depth < MAX_DEPTH
                && let Some(record) = registry.types().get(key)
                && !matches!(&record.expr, TypeExpr::Opaque(inner) if inner == key)
            {
                return resolve_wire_type(&record.expr, registry, depth + 1);
            }
            WireType::Opaque(String::from(key.as_str()))
        }
        TypeExpr::Optional(inner) => {
            WireType::Optional(Box::new(resolve_wire_type(inner, registry, depth + 1)))
        }
        TypeExpr::List(inner) => {
            WireType::List(Box::new(resolve_wire_type(inner, registry, depth + 1)))
        }
        TypeExpr::Map(k, v) => WireType::Map(
            Box::new(resolve_wire_type(k, registry, depth + 1)),
            Box::new(resolve_wire_type(v, registry, depth + 1)),
        ),
        TypeExpr::Tuple(items) => WireType::Tuple(
            items
                .iter()
                .map(|i| resolve_wire_type(i, registry, depth + 1))
                .collect(),
        ),
        TypeExpr::Struct(fields) => WireType::Struct(
            fields
                .iter()
                .map(|f| {
                    (
                        String::from(f.name),
                        resolve_wire_type(&f.ty, registry, depth + 1),
                    )
                })
                .collect(),
        ),
        TypeExpr::Enum(variants) => WireType::Enum(
            variants
                .iter()
                .map(|v| {
                    (
                        String::from(v.name),
                        v.payload
                            .as_ref()
                            .map(|p| resolve_wire_type(p, registry, depth + 1)),
                    )
                })
                .collect(),
        ),
    }
}

fn collect_opaque(ty: &WireType, keys: &mut Vec<String>) {
    match ty {
        WireType::Scalar(_) => {}
        WireType::Opaque(key) => keys.push(key.clone()),
        WireType::Optional(inner) | WireType::List(inner) => collect_opaque(inner, keys),
        WireType::Map(key, value) => {
            collect_opaque(key, keys);
            collect_opaque(value, keys);
        }
        WireType::Tuple(items) => items.iter().for_each(|item| collect_opaque(item, keys)),
        WireType::Struct(fields) => fields.iter().for_each(|(_, ty)| collect_opaque(ty, keys)),
        WireType::Enum(variants) => variants
            .iter()
            .filter_map(|(_, payload)| payload.as_ref())
            .for_each(|ty| collect_opaque(ty, keys)),
    }
}

/// A wire type in words, for a refusal: `{views: list<i64>}`.
pub(crate) fn shape_text(ty: &WireType) -> String {
    let list = |items: &[WireType]| -> String {
        let words: Vec<String> = items.iter().map(shape_text).collect();
        words.join(", ")
    };
    match ty {
        WireType::Scalar(scalar) => String::from(scalar.key().as_str()),
        WireType::Opaque(key) => key.clone(),
        WireType::Optional(inner) => format!("optional<{}>", shape_text(inner)),
        WireType::List(inner) => format!("list<{}>", shape_text(inner)),
        WireType::Map(key, value) => format!("map<{}, {}>", shape_text(key), shape_text(value)),
        WireType::Tuple(items) => format!("({})", list(items)),
        WireType::Struct(fields) => {
            let words: Vec<String> = fields
                .iter()
                .map(|(name, ty)| format!("{name}: {}", shape_text(ty)))
                .collect();
            format!("{{{}}}", words.join(", "))
        }
        WireType::Enum(variants) => {
            let words: Vec<String> = variants
                .iter()
                .map(|(name, payload)| match payload {
                    Some(ty) => format!("{name}({})", shape_text(ty)),
                    None => name.clone(),
                })
                .collect();
            format!("enum {{{}}}", words.join(" | "))
        }
    }
}
