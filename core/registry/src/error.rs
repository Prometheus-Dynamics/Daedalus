//! What can go wrong joining records. Every error names the id and both places.

#![cfg(feature = "std")]

use std::fmt;

use daedalus_types::TypeKey;

use crate::SourceAt;

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RegError {
    /// Two records for one id disagree. `port` is the first that differs, if a port does.
    DeclConflict {
        id: String,
        first: SourceAt,
        second: SourceAt,
        port: Option<&'static str>,
    },
    DuplicateBody {
        id: String,
        backend: &'static str,
        first: SourceAt,
        second: SourceAt,
    },
    /// Two handlers for one type between one pair of spaces.
    DuplicateTransfer {
        key: TypeKey,
        from: &'static str,
        to: &'static str,
        first: SourceAt,
        second: SourceAt,
    },
    /// A body names no backend.
    UnknownBackend {
        id: String,
        at: SourceAt,
    },
    TypeConflict {
        key: TypeKey,
        first: SourceAt,
        second: SourceAt,
    },
    InvalidId {
        id: String,
        at: SourceAt,
    },
    /// A conversion from a type to itself is registered for a type that refuses a copy. A copy
    /// that is declared and also refused is a contradiction. `at` is the conversion's place.
    CopyOfRefused {
        key: TypeKey,
        at: SourceAt,
    },
    /// A port names a key by its attribute, and its Rust type is `Typed` under another key. The
    /// graph would say the body reads `named` where it reads `typed`. `at` is the node's place.
    /// Boxed so the common `Result<_, RegError>` stays small.
    PortKeyMismatch(Box<KeyMismatch>),
}

/// The detail of [`RegError::PortKeyMismatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyMismatch {
    pub node: String,
    pub port: String,
    pub named: TypeKey,
    pub typed: TypeKey,
    pub at: SourceAt,
}

impl KeyMismatch {
    /// A port of `node` that names `named` while its Rust type is `Typed` under `typed`.
    pub fn new(node: String, port: String, named: TypeKey, typed: TypeKey, at: SourceAt) -> Self {
        Self {
            node,
            port,
            named,
            typed,
            at,
        }
    }
}

impl fmt::Display for RegError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RegError::DeclConflict {
                id,
                first,
                second,
                port,
            } => {
                write!(
                    f,
                    "node `{id}` is declared differently at {} and {}",
                    first.0, second.0
                )?;
                match port {
                    Some(port) => write!(f, ": port `{port}` differs"),
                    None => Ok(()),
                }
            }
            RegError::DuplicateBody {
                id,
                backend,
                first,
                second,
            } => write!(
                f,
                "node `{id}` has two `{backend}` bodies, at {} and {}",
                first.0, second.0
            ),
            RegError::DuplicateTransfer {
                key,
                from,
                to,
                first,
                second,
            } => write!(
                f,
                "two handlers move `{}` from `{from}` to `{to}`, at {} and {}",
                key.as_str(),
                first.0,
                second.0
            ),
            RegError::UnknownBackend { id, at } => {
                write!(f, "node `{id}` at {} names no backend", at.0)
            }
            RegError::TypeConflict { key, first, second } => write!(
                f,
                "type `{}` is defined differently at {} and {}",
                key.as_str(),
                first.0,
                second.0
            ),
            RegError::InvalidId { id, at } => write!(f, "invalid node id `{id}` at {}", at.0),
            RegError::CopyOfRefused { key, at } => write!(
                f,
                "a conversion of `{}` to itself at {} copies a type that refuses a copy",
                key.as_str(),
                at.0
            ),
            RegError::PortKeyMismatch(mismatch) => {
                let KeyMismatch {
                    node,
                    port,
                    named,
                    typed,
                    at,
                } = &**mismatch;
                write!(
                    f,
                    "node `{node}` at {}: `{port}` names `{}` but its Rust type is `{}`; drop the \
                 `type_key`, or give the type that key",
                    at.0,
                    named.as_str(),
                    typed.as_str()
                )
            }
        }
    }
}

impl std::error::Error for RegError {}
