//! Plugin nodes as the host keeps them: owned declarations, copied out of the entry at load and
//! joined into a registry through `register_owned`.

use std::path::Path;

use daedalus_abi::{NodeC, PortC, Text};
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, Registry, TypeRef};
use daedalus_types::TypeKey;

use crate::LoadError;

/// Copies one piece of text out of the plugin.
///
/// # Safety
/// The text must be valid UTF-8 while the library it came from is loaded, which the caller holds.
pub(crate) unsafe fn copy_text(
    text: Text,
    path: &Path,
    what: &'static str,
) -> Result<String, LoadError> {
    // SAFETY: the caller holds the library the text came from, and the plugin keeps its text
    // valid for as long as that library is loaded.
    let text = unsafe { text.as_str() };
    if text.is_empty() && what == "node id" {
        return Err(LoadError::BadText {
            path: path.to_path_buf(),
            what,
        });
    }
    Ok(text.to_owned())
}

/// Copies the ports of a node.
///
/// # Safety
/// `ports` must point at `count` valid `PortC`s, and the library they came from must be loaded.
unsafe fn copy_ports(
    ports: *const PortC,
    count: usize,
    path: &Path,
) -> Result<Vec<OwnedPort>, LoadError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if ports.is_null() {
        return Err(LoadError::BadText {
            path: path.to_path_buf(),
            what: "port list",
        });
    }
    // SAFETY: the entry declares `count` ports at `ports`, valid while the library is loaded.
    let ports = unsafe { std::slice::from_raw_parts(ports, count) };
    ports
        .iter()
        .map(|port| {
            // SAFETY: each port's text belongs to the same loaded library.
            let name = unsafe { copy_text(port.name, path, "port name")? };
            // SAFETY: as above.
            let key = unsafe { copy_text(port.key, path, "port type key")? };
            let key = TypeKey::shared(&key).map_err(|_| LoadError::BadText {
                path: path.to_path_buf(),
                what: "port type key",
            })?;
            let mut owned = OwnedPort::new(name, TypeRef::Key(key));
            owned.optional = port.optional;
            Ok(owned)
        })
        .collect()
}

/// The words a graph that gives a node of a plugin built before declarations crossed anything
/// beyond its ports is refused with.
pub(crate) fn built_before(plugin: &str) -> String {
    format!("`{plugin}` was built before node declarations crossed; build it again")
}

/// The bytes of a node's declaration, or `None` for a node with none: from a plugin built before
/// declarations crossed, whose room for them reads as zero.
///
/// # Safety
/// `node` must come from an entry whose library is loaded, and stay loaded for `'a`.
#[cfg(not(daedalus_abi_baseline))]
unsafe fn decl_bytes<'a>(
    node: &NodeC,
    path: &Path,
    id: &str,
) -> Result<Option<&'a [u8]>, LoadError> {
    let bad = |why: String| LoadError::BadDecl {
        path: path.to_path_buf(),
        node: id.to_owned(),
        why: crate::decl::DeclError(why),
    };
    if node.decl_len == 0 {
        return Ok(None);
    }
    if node.decl_len > crate::decl::MAX_LEN {
        return Err(bad(format!(
            "the declaration is {} bytes, more than the {} a host reads",
            node.decl_len,
            crate::decl::MAX_LEN
        )));
    }
    if node.decl.is_null() {
        return Err(bad("the declaration has a length and no address".to_owned()));
    }
    // SAFETY: the entry declares `decl_len` bytes at `decl`, valid while the library is loaded,
    // as this function's contract says; the length is capped above.
    Ok(Some(unsafe {
        std::slice::from_raw_parts(node.decl, node.decl_len)
    }))
}

/// Copies one node of the entry into an owned declaration. A node with a declaration has every
/// part of it; a node of a plugin built before declarations crossed has its ports alone.
///
/// # Safety
/// `node` must come from an entry whose library is loaded, and stay loaded during this call.
pub(crate) unsafe fn read_node(
    node: &NodeC,
    path: &Path,
    plugin: &str,
    foreign: &mut Vec<TypeKey>,
) -> Result<OwnedDecl, LoadError> {
    // SAFETY: as this function's contract says.
    let id = unsafe { copy_text(node.id, path, "node id")? };
    // SAFETY: as above.
    let source = unsafe { copy_text(node.source, path, "node source")? };
    // SAFETY: as above.
    let backend = unsafe { copy_text(node.backend, path, "node backend")? };
    // SAFETY: as above.
    let text = unsafe { copy_text(node.text, path, "node body")? };
    // SAFETY: as above.
    let inputs = unsafe { copy_ports(node.inputs, node.input_count, path)? };
    // SAFETY: as above.
    let outputs = unsafe { copy_ports(node.outputs, node.output_count, path)? };
    #[cfg(not(daedalus_abi_baseline))]
    // SAFETY: as above.
    let bytes = unsafe { decl_bytes(node, path, &id)? };
    #[cfg(daedalus_abi_baseline)]
    let bytes: Option<&[u8]> = None;
    let mut decl = OwnedDecl::new(id, source, inputs, outputs, OwnedBody::text(backend, text));
    match bytes {
        Some(bytes) => {
            crate::decl::read_decl_with_foreign(bytes, &mut decl, foreign).map_err(|why| {
                LoadError::BadDecl {
                    path: path.to_path_buf(),
                    node: decl.id.clone(),
                    why,
                }
            })?
        }
        None => decl.ports_only = Some(built_before(plugin)),
    }
    Ok(decl)
}

/// Joins a plugin's declarations into a registry. A record with an id already present must
/// declare the same node; a new body for a known id joins it.
pub(crate) fn join(
    decls: &[OwnedDecl],
    path: &Path,
    registry: &mut Registry,
) -> Result<(), LoadError> {
    for decl in decls {
        registry
            .register_owned(decl.clone())
            .map_err(|error| LoadError::Register {
                path: path.to_path_buf(),
                error,
            })?;
    }
    Ok(())
}
