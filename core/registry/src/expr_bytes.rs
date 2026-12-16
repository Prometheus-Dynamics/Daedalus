//! A type expression read back from its canonical bytes ([`TypeExpr::encode`]): how a declaration
//! that crosses a plugin's boundary says what a keyed type is made of.
//!
//! The bytes come from a library the host did not build, so nothing in them is trusted: a tag,
//! a count and a length are checked against what is left, nesting is capped, and bytes left over
//! are refused. A whole expression is read into owned parts first and promoted only once it has
//! all been read, so bytes that are refused keep nothing. A promoted expression lives for the
//! process, once for each distinct expression: reading the same bytes again reuses it.

#![cfg(feature = "std")]

use std::boxed::Box;
use std::collections::BTreeMap;
use std::string::String;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::vec::Vec;

use daedalus_types::{Field, Scalar, TypeExpr, TypeKey, Variant};

use crate::owned::{leak, leak_slice};

/// How deep an expression may nest.
const MAX_DEPTH: u32 = 32;

/// Every scalar. A scalar's tag in the bytes is its discriminant.
const SCALARS: [Scalar; 16] = [
    Scalar::Unit,
    Scalar::Bool,
    Scalar::I8,
    Scalar::I16,
    Scalar::I32,
    Scalar::Int,
    Scalar::ISize,
    Scalar::U8,
    Scalar::U16,
    Scalar::U32,
    Scalar::U64,
    Scalar::USize,
    Scalar::F32,
    Scalar::Float,
    Scalar::String,
    Scalar::Bytes,
];

/// The expression `bytes` encode, or `None` for bytes that are not one whole expression.
pub fn expr_from_bytes(bytes: &[u8]) -> Option<TypeExpr> {
    static PROMOTED: OnceLock<Mutex<BTreeMap<Vec<u8>, TypeExpr>>> = OnceLock::new();
    let promoted = PROMOTED.get_or_init(|| Mutex::new(BTreeMap::new()));
    if let Some(known) = promoted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(bytes)
    {
        return Some(known.clone());
    }
    let mut input = Input { rest: bytes };
    let tree = read(&mut input, 0)?;
    if !input.rest.is_empty() {
        return None;
    }
    let mut promoted = promoted.lock().unwrap_or_else(PoisonError::into_inner);
    let expr = promoted
        .entry(bytes.to_vec())
        .or_insert_with(|| promote(tree));
    Some(expr.clone())
}

/// An expression as read, owned, before it is promoted.
enum Tree {
    Scalar(Scalar),
    Opaque(TypeKey),
    Optional(Box<Tree>),
    List(Box<Tree>),
    Map(Box<Tree>, Box<Tree>),
    Tuple(Vec<Tree>),
    Struct(Vec<(String, Tree)>),
    Enum(Vec<(String, Option<Tree>)>),
}

struct Input<'a> {
    rest: &'a [u8],
}

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.rest.split_at_checked(len)?;
        self.rest = rest;
        Some(taken)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|byte| byte[0])
    }

    /// A `u32` count, no larger than the bytes left: every item takes at least one byte.
    fn count(&mut self) -> Option<usize> {
        let count = u32::from_le_bytes(self.take(4)?.try_into().ok()?) as usize;
        (count <= self.rest.len()).then_some(count)
    }

    fn text(&mut self) -> Option<String> {
        let len = self.count()?;
        core::str::from_utf8(self.take(len)?).ok().map(String::from)
    }
}

fn read(input: &mut Input<'_>, depth: u32) -> Option<Tree> {
    if depth > MAX_DEPTH {
        return None;
    }
    let deeper = depth + 1;
    Some(match input.u8()? {
        0 => {
            let tag = input.u8()?;
            Tree::Scalar(*SCALARS.iter().find(|scalar| **scalar as u8 == tag)?)
        }
        1 => Tree::Opaque(TypeKey::shared(&input.text()?).ok()?),
        2 => Tree::Optional(Box::new(read(input, deeper)?)),
        3 => Tree::List(Box::new(read(input, deeper)?)),
        4 => {
            let key = read(input, deeper)?;
            Tree::Map(Box::new(key), Box::new(read(input, deeper)?))
        }
        5 => {
            let count = input.count()?;
            let items = (0..count).map(|_| read(input, deeper));
            Tree::Tuple(items.collect::<Option<_>>()?)
        }
        6 => {
            let count = input.count()?;
            let fields = (0..count).map(|_| Some((input.text()?, read(input, deeper)?)));
            Tree::Struct(fields.collect::<Option<_>>()?)
        }
        7 => {
            let count = input.count()?;
            let variants = (0..count).map(|_| {
                let name = input.text()?;
                let payload = match input.u8()? {
                    0 => None,
                    1 => Some(read(input, deeper)?),
                    _ => return None,
                };
                Some((name, payload))
            });
            Tree::Enum(variants.collect::<Option<_>>()?)
        }
        _ => return None,
    })
}

fn promote(tree: Tree) -> TypeExpr {
    let inner = |tree: Box<Tree>| -> &'static TypeExpr { Box::leak(Box::new(promote(*tree))) };
    match tree {
        Tree::Scalar(scalar) => TypeExpr::Scalar(scalar),
        Tree::Opaque(key) => TypeExpr::Opaque(key),
        Tree::Optional(item) => TypeExpr::Optional(inner(item)),
        Tree::List(item) => TypeExpr::List(inner(item)),
        Tree::Map(key, value) => TypeExpr::Map(inner(key), inner(value)),
        Tree::Tuple(items) => TypeExpr::Tuple(leak_slice(items.into_iter().map(promote).collect())),
        Tree::Struct(fields) => TypeExpr::Struct(leak_slice(
            fields
                .into_iter()
                .map(|(name, ty)| Field {
                    name: leak(name),
                    ty: promote(ty),
                })
                .collect(),
        )),
        Tree::Enum(variants) => TypeExpr::Enum(leak_slice(
            variants
                .into_iter()
                .map(|(name, payload)| Variant {
                    name: leak(name),
                    payload: payload.map(promote),
                })
                .collect(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(expr: &TypeExpr) -> Vec<u8> {
        let mut out = Vec::new();
        expr.encode(&mut |part| out.extend_from_slice(part));
        out
    }

    const INT: TypeExpr = TypeExpr::Scalar(Scalar::Int);
    const NESTED: TypeExpr = TypeExpr::Struct(&[
        Field {
            name: "views",
            ty: TypeExpr::List(&INT),
        },
        Field {
            name: "pick",
            ty: TypeExpr::Enum(&[
                Variant {
                    name: "none",
                    payload: None,
                },
                Variant {
                    name: "some",
                    payload: Some(TypeExpr::Tuple(&[
                        TypeExpr::Optional(&TypeExpr::Scalar(Scalar::String)),
                        TypeExpr::Map(&INT, &TypeExpr::Scalar(Scalar::Bytes)),
                    ])),
                },
            ]),
        },
        Field {
            name: "kept",
            ty: TypeExpr::Opaque(TypeKey::new("t:kept")),
        },
    ]);

    #[test]
    fn an_expression_reads_back_as_it_was_written() {
        for scalar in SCALARS {
            let expr = TypeExpr::Scalar(scalar);
            assert_eq!(expr_from_bytes(&bytes(&expr)), Some(expr));
        }
        assert_eq!(expr_from_bytes(&bytes(&NESTED)), Some(NESTED));
    }

    #[test]
    fn bytes_that_are_not_one_whole_expression_are_refused() {
        let whole = bytes(&NESTED);
        for len in 0..whole.len() {
            assert_eq!(expr_from_bytes(&whole[..len]), None, "{len} bytes");
        }
        let mut longer = whole.clone();
        longer.push(0);
        assert_eq!(expr_from_bytes(&longer), None);
        assert_eq!(expr_from_bytes(&[0, 16]), None, "no scalar 16");
        assert_eq!(expr_from_bytes(&[8]), None, "no tag 8");
        // A count larger than the bytes left is refused before anything is read for it.
        assert_eq!(expr_from_bytes(&[5, 0xff, 0xff, 0xff, 0xff]), None);
        let mut deep = vec![3; 40];
        deep.extend_from_slice(&[0, 5]);
        assert_eq!(expr_from_bytes(&deep), None, "nested past the cap");
    }
}
