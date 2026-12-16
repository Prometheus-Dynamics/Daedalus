//! Generic runtime value decoding, JSON serialization, and comparison helpers for built-in nodes
//! and stage taps.

use std::cmp::Ordering;
use std::string::String;
use std::sync::Arc;
use std::vec::Vec;

use daedalus_abi::{Slot, SlotState};
use daedalus_graph::Lit;
use daedalus_runner::{Forward, read_inline};
use daedalus_types::{Scalar, SpaceIndex, TypeExpr, TypeIndex};
use daedalus_value::{InlineBytes, Owner, Value};
use daedalus_wire::codec::Writer;
use daedalus_wire::service::TypedValue;
use daedalus_wire::{Schema, WireType, WireValue, decode_placed, encode_bare};
use serde_json::{Value as JsonValue, json};

use crate::listen::WireCodecs;

/// Reads a boolean from a `Slot` (inline byte or typed `bool`).
pub(crate) fn read_bool_slot(cell: &Slot) -> Option<bool> {
    if cell.state != SlotState::Full as u32 {
        return None;
    }
    if let Some(byte) = read_inline::<u8>(cell) {
        return Some(byte != 0);
    }
    if let Some(bytes) = cell.bytes()
        && bytes.len() == 1
    {
        return Some(bytes[0] != 0);
    }
    None
}

/// Converts a `WireValue` into `serde_json::Value` using its `WireType` schema.
pub(crate) fn wire_value_to_json(ty: &WireType, value: &WireValue) -> JsonValue {
    match (ty, value) {
        (_, WireValue::Unit) => JsonValue::Null,
        (_, WireValue::Bool(v)) => json!(v),
        (_, WireValue::I8(v)) => json!(v),
        (_, WireValue::I16(v)) => json!(v),
        (_, WireValue::I32(v)) => json!(v),
        (_, WireValue::I64(v) | WireValue::ISize(v)) => json!(v),
        (_, WireValue::U8(v)) => json!(v),
        (_, WireValue::U16(v)) => json!(v),
        (_, WireValue::U32(v)) => json!(v),
        (_, WireValue::U64(v) | WireValue::USize(v)) => json!(v),
        (_, WireValue::F32(v)) => json!(v),
        (_, WireValue::F64(v)) => json!(v),
        (_, WireValue::String(v)) => json!(v),
        (_, WireValue::Bytes(v) | WireValue::Opaque(v)) => json!(hex_bytes(v)),
        (WireType::Optional(_), WireValue::Optional(None)) => JsonValue::Null,
        (WireType::Optional(inner), WireValue::Optional(Some(item))) => {
            wire_value_to_json(inner, item)
        }
        (WireType::List(inner), WireValue::List(items)) => {
            JsonValue::Array(items.iter().map(|i| wire_value_to_json(inner, i)).collect())
        }
        (WireType::Map(k_ty, v_ty), WireValue::Map(pairs)) => JsonValue::Array(
            pairs
                .iter()
                .map(|(k, v)| json!([wire_value_to_json(k_ty, k), wire_value_to_json(v_ty, v)]))
                .collect(),
        ),
        (WireType::Tuple(types), WireValue::Tuple(items)) => JsonValue::Array(
            types
                .iter()
                .zip(items)
                .map(|(t, i)| wire_value_to_json(t, i))
                .collect(),
        ),
        (WireType::Struct(fields), WireValue::Struct(items)) => JsonValue::Object(
            fields
                .iter()
                .zip(items)
                .map(|((name, t), i)| (name.clone(), wire_value_to_json(t, i)))
                .collect(),
        ),
        (WireType::Enum(variants), WireValue::Enum { variant, payload }) => {
            let (name, payload_ty) = variants
                .get(*variant as usize)
                .map_or(("?", None), |(n, t)| (n.as_str(), t.as_ref()));
            match (payload_ty, payload) {
                (Some(t), Some(item)) => {
                    json!({ "variant": name, "payload": wire_value_to_json(t, item) })
                }
                _ => json!({ "variant": name }),
            }
        }
        _ => JsonValue::Null,
    }
}

/// Decodes a runtime `Value` into `(WireType, WireValue)` using its `TypeExpr` and `WireCodecs`.
pub(crate) fn decode_value(
    value: &Value,
    type_expr: Option<&TypeExpr>,
    codecs: &WireCodecs,
) -> Option<(WireType, WireValue)> {
    let expr = type_expr?;
    match expr {
        TypeExpr::Scalar(scalar) => {
            let key = scalar.key();
            if let Some(codec) = codecs.get(key.as_str())
                && let Some(wire) = (codec.read)(value)
            {
                return Some((codec.wire_type().clone(), wire));
            }
            decode_scalar_fallback(*scalar, value).map(|w| (WireType::Scalar(*scalar), w))
        }
        TypeExpr::Opaque(key) => {
            if let Some(codec) = codecs.get(key.as_str())
                && let Some(wire) = (codec.read)(value)
            {
                return Some((codec.wire_type().clone(), wire));
            }
            let bytes = value.bytes()?;
            if bytes.is_empty() {
                return None;
            }
            Some((
                WireType::Opaque(String::from(key.as_str())),
                WireValue::Opaque(bytes.to_vec()),
            ))
        }
        other => {
            let wire_ty = WireType::from_expr(other);
            let bytes = value.bytes()?;
            let wire_val = decode_placed(&wire_ty, bytes, &Schema::new()).ok()?;
            Some((wire_ty, wire_val))
        }
    }
}

/// Converts any runtime `Value` into `serde_json::Value`.
pub(crate) fn value_to_json(
    value: &Value,
    type_expr: Option<&TypeExpr>,
    codecs: &WireCodecs,
) -> JsonValue {
    if let Some((ty, wire)) = decode_value(value, type_expr, codecs) {
        return wire_value_to_json(&ty, &wire);
    }
    if let Some(bytes) = value.bytes() {
        if bytes.is_empty() && matches!(type_expr, Some(TypeExpr::Opaque(_))) {
            return JsonValue::Null;
        }
        if let Ok(text) = core::str::from_utf8(bytes) {
            return JsonValue::String(String::from(text));
        }
        return JsonValue::String(hex_bytes(bytes));
    }
    JsonValue::Null
}

/// Checks whether a value represents an empty `Optional(None)` payload.
pub(crate) fn is_wire_none(
    value: &Value,
    type_expr: Option<&TypeExpr>,
    codecs: &WireCodecs,
) -> bool {
    matches!(
        decode_value(value, type_expr, codecs),
        Some((_, WireValue::Optional(None)))
    )
}

fn decode_scalar_fallback(scalar: Scalar, value: &Value) -> Option<WireValue> {
    let bytes = value.bytes();
    match scalar {
        Scalar::Unit => Some(WireValue::Unit),
        Scalar::Bool => {
            if let Some(b) = value.read::<bool, _>(|v| *v) {
                return Some(WireValue::Bool(b));
            }
            bytes
                .and_then(|b| (b.len() == 1).then_some(b[0] != 0))
                .map(WireValue::Bool)
        }
        Scalar::I8 => value
            .read::<i8, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(i8::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::I8),
        Scalar::I16 => value
            .read::<i16, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(i16::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::I16),
        Scalar::I32 => value
            .read::<i32, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(i32::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::I32),
        Scalar::Int => value
            .read::<i64, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(i64::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::I64),
        Scalar::ISize => value
            .read::<isize, _>(|v| *v as i64)
            .or_else(|| bytes.and_then(|b| Some(isize::from_le_bytes(b.try_into().ok()?) as i64)))
            .map(WireValue::ISize),
        Scalar::U8 => value
            .read::<u8, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(u8::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::U8),
        Scalar::U16 => value
            .read::<u16, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(u16::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::U16),
        Scalar::U32 => value
            .read::<u32, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(u32::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::U32),
        Scalar::U64 => value
            .read::<u64, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(u64::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::U64),
        Scalar::USize => value
            .read::<usize, _>(|v| *v as u64)
            .or_else(|| bytes.and_then(|b| Some(usize::from_le_bytes(b.try_into().ok()?) as u64)))
            .map(WireValue::USize),
        Scalar::F32 => value
            .read::<f32, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(f32::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::F32),
        Scalar::Float => value
            .read::<f64, _>(|v| *v)
            .or_else(|| bytes.and_then(|b| Some(f64::from_le_bytes(b.try_into().ok()?))))
            .map(WireValue::F64),
        Scalar::String => value
            .read::<String, _>(Clone::clone)
            .or_else(|| bytes.and_then(|b| core::str::from_utf8(b).ok().map(String::from)))
            .map(WireValue::String),
        Scalar::Bytes => value
            .read::<Vec<u8>, _>(Clone::clone)
            .or_else(|| bytes.map(<[u8]>::to_vec))
            .map(WireValue::Bytes),
    }
}

fn is_generic_expr(expr: Option<&TypeExpr>) -> bool {
    match expr {
        None => true,
        Some(TypeExpr::Opaque(key)) => key.as_str().starts_with("generic"),
        _ => false,
    }
}

fn infer_lit_expr(lit: &Lit) -> Option<TypeExpr> {
    match lit {
        Lit::Bool(_) => Some(TypeExpr::Scalar(Scalar::Bool)),
        Lit::Int(_) => Some(TypeExpr::Scalar(Scalar::Int)),
        Lit::Float(_) => Some(TypeExpr::Scalar(Scalar::Float)),
        Lit::Str(_) => Some(TypeExpr::Scalar(Scalar::String)),
        Lit::Bytes(_) => Some(TypeExpr::Scalar(Scalar::Bytes)),
        _ => None,
    }
}

/// Compares two runtime values (each optionally supplied via a constant literal) using `op`.
pub(crate) fn compare_values(
    a: Option<&Value>,
    a_lit: Option<&Lit>,
    b: Option<&Value>,
    b_lit: Option<&Lit>,
    type_expr: Option<&TypeExpr>,
    codecs: &WireCodecs,
    op: CompareOp,
) -> Option<bool> {
    let inferred = if is_generic_expr(type_expr) {
        a_lit.or(b_lit).and_then(infer_lit_expr)
    } else {
        None
    };
    let effective_expr = inferred.as_ref().or(type_expr);
    let va = match a {
        Some(v) => decode_value(v, effective_expr, codecs).map(|(_, w)| w),
        None => a_lit.and_then(|lit| lit_to_wire(lit, effective_expr)),
    };
    let vb = match b {
        Some(v) => decode_value(v, effective_expr, codecs).map(|(_, w)| w),
        None => b_lit.and_then(|lit| lit_to_wire(lit, effective_expr)),
    };
    if let (Some(va), Some(vb)) = (va, vb) {
        return Some(match op {
            CompareOp::Eq => va == vb,
            CompareOp::Ne => va != vb,
            _ => wire_cmp(&va, &vb).is_some_and(|ord| op.matches(ord)),
        });
    }
    match (a.and_then(Value::bytes), b.and_then(Value::bytes)) {
        (Some(ba), Some(bb)) => Some(op.matches(ba.cmp(bb))),
        _ => None,
    }
}

fn lit_to_wire(lit: &Lit, type_expr: Option<&TypeExpr>) -> Option<WireValue> {
    if let Some(TypeExpr::Scalar(scalar)) = type_expr {
        match (scalar, lit) {
            (Scalar::Bool, Lit::Bool(v)) => return Some(WireValue::Bool(*v)),
            (Scalar::I8, Lit::Int(v)) => return i8::try_from(*v).ok().map(WireValue::I8),
            (Scalar::I16, Lit::Int(v)) => return i16::try_from(*v).ok().map(WireValue::I16),
            (Scalar::I32, Lit::Int(v)) => return i32::try_from(*v).ok().map(WireValue::I32),
            (Scalar::Int, Lit::Int(v)) => return Some(WireValue::I64(*v)),
            (Scalar::U8, Lit::Int(v)) => return u8::try_from(*v).ok().map(WireValue::U8),
            (Scalar::U16, Lit::Int(v)) => return u16::try_from(*v).ok().map(WireValue::U16),
            (Scalar::U32, Lit::Int(v)) => return u32::try_from(*v).ok().map(WireValue::U32),
            (Scalar::U64, Lit::Int(v)) => return u64::try_from(*v).ok().map(WireValue::U64),
            (Scalar::F32, Lit::Float(v)) => return Some(WireValue::F32(*v as f32)),
            (Scalar::F32, Lit::Int(v)) => return Some(WireValue::F32(*v as f32)),
            (Scalar::Float, Lit::Float(v)) => return Some(WireValue::F64(*v)),
            (Scalar::Float, Lit::Int(v)) => return Some(WireValue::F64(*v as f64)),
            (Scalar::String, Lit::Str(s)) => return Some(WireValue::String(s.clone())),
            (Scalar::Bytes, Lit::Bytes(b)) => return Some(WireValue::Bytes(b.clone())),
            _ => {}
        }
    }
    match lit {
        Lit::Unit => Some(WireValue::Unit),
        Lit::Bool(v) => Some(WireValue::Bool(*v)),
        Lit::Int(v) => Some(WireValue::I64(*v)),
        Lit::Float(v) => Some(WireValue::F64(*v)),
        Lit::Str(s) => Some(WireValue::String(s.clone())),
        Lit::Bytes(b) => Some(WireValue::Bytes(b.clone())),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompareOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl CompareOp {
    pub(crate) fn parse(s: &str) -> Option<CompareOp> {
        match s {
            "eq" => Some(CompareOp::Eq),
            "ne" => Some(CompareOp::Ne),
            "gt" => Some(CompareOp::Gt),
            "ge" => Some(CompareOp::Ge),
            "lt" => Some(CompareOp::Lt),
            "le" => Some(CompareOp::Le),
            _ => None,
        }
    }

    fn matches(self, ord: Ordering) -> bool {
        match self {
            CompareOp::Eq => ord == Ordering::Equal,
            CompareOp::Ne => ord != Ordering::Equal,
            CompareOp::Gt => ord == Ordering::Greater,
            CompareOp::Ge => ord != Ordering::Less,
            CompareOp::Lt => ord == Ordering::Less,
            CompareOp::Le => ord != Ordering::Greater,
        }
    }
}

fn wire_cmp(a: &WireValue, b: &WireValue) -> Option<Ordering> {
    match (a, b) {
        (WireValue::Bool(x), WireValue::Bool(y)) => Some(x.cmp(y)),
        (WireValue::I8(x), WireValue::I8(y)) => Some(x.cmp(y)),
        (WireValue::I16(x), WireValue::I16(y)) => Some(x.cmp(y)),
        (WireValue::I32(x), WireValue::I32(y)) => Some(x.cmp(y)),
        (WireValue::I64(x), WireValue::I64(y)) | (WireValue::ISize(x), WireValue::ISize(y)) => {
            Some(x.cmp(y))
        }
        (WireValue::U8(x), WireValue::U8(y)) => Some(x.cmp(y)),
        (WireValue::U16(x), WireValue::U16(y)) => Some(x.cmp(y)),
        (WireValue::U32(x), WireValue::U32(y)) => Some(x.cmp(y)),
        (WireValue::U64(x), WireValue::U64(y)) | (WireValue::USize(x), WireValue::USize(y)) => {
            Some(x.cmp(y))
        }
        (WireValue::F32(x), WireValue::F32(y)) => x.partial_cmp(y),
        (WireValue::F64(x), WireValue::F64(y)) => x.partial_cmp(y),
        (WireValue::String(x), WireValue::String(y)) => Some(x.cmp(y)),
        (WireValue::Bytes(x), WireValue::Bytes(y))
        | (WireValue::Opaque(x), WireValue::Opaque(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

pub(crate) fn hex_bytes(bytes: &[u8]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(LUT[(byte >> 4) as usize] as char);
        out.push(LUT[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Decodes a runtime `Value` into JSON using a known [`WireType`] (used for lazy JSON rendering
/// of externally pushed `ChannelBus` values without eagerly serializing JSON on `push_channel`).
pub(crate) fn value_with_wire_type_to_json(value: &Value, wire_ty: &WireType) -> Option<JsonValue> {
    match wire_ty {
        WireType::Scalar(scalar) => {
            decode_scalar_fallback(*scalar, value).map(|w| wire_value_to_json(wire_ty, &w))
        }
        other => {
            let bytes = value.bytes()?;
            let wire_val = decode_placed(other, bytes, &Schema::new()).ok()?;
            Some(wire_value_to_json(other, &wire_val))
        }
    }
}

/// Converts a wire [`TypedValue`] into a runtime [`Forward`] without eagerly building JSON so
/// external bus bridges (`push_channel`) pay zero JSON cost when values are only consumed by
/// in-process subscribe nodes.
pub(crate) fn typed_value_to_forward(typed: &TypedValue) -> Option<Forward> {
    let owner = match &typed.value {
        WireValue::Unit => Owner::Inline(InlineBytes::new()),
        WireValue::Bool(v) => Owner::Inline(InlineBytes::from_slice(&[u8::from(*v)])?),
        WireValue::I8(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::I16(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::I32(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::I64(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::ISize(v) => {
            let v = isize::try_from(*v).ok()?;
            Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?)
        }
        WireValue::U8(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::U16(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::U32(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::U64(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::USize(v) => {
            let v = usize::try_from(*v).ok()?;
            Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?)
        }
        WireValue::F32(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::F64(v) => Owner::Inline(InlineBytes::from_slice(&v.to_le_bytes())?),
        WireValue::String(s) => Owner::Shared(Arc::from(s.as_bytes())),
        WireValue::Bytes(b) | WireValue::Opaque(b) => Owner::Shared(Arc::from(b.as_slice())),
        _ => {
            let mut out = Writer::new();
            encode_bare(&typed.ty, &typed.value, &Schema::new(), &mut out).ok()?;
            Owner::Shared(Arc::from(out.buf))
        }
    };
    let forward = Forward::from_value(Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner,
    })?;
    Some(forward)
}
