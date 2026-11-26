//! Writing and reading parameter update frames on a host, with the checks the chip will apply.

use alloc::vec;
use alloc::vec::Vec;

use crate::chip::wire::Reader;
use crate::chip::{ParamError, ParamSpec, ParamUpdate, Scalar};

fn checked_update(
    names: &[&str],
    specs: &[ParamSpec],
    name: &str,
    value: Scalar,
) -> Result<ParamUpdate, ParamError> {
    let at = names
        .iter()
        .position(|known| *known == name)
        .ok_or(ParamError::Id)?;
    let spec = specs.get(at).ok_or(ParamError::Id)?;
    Ok(ParamUpdate {
        id: u16::try_from(at).map_err(|_| ParamError::Id)?,
        value: spec.check(value)?,
    })
}

/// The message that sets parameter `name` to `value`. `names` and `specs` are the generated
/// module's `PARAM_NAMES` and `PARAMS`.
pub fn encode_update(
    names: &[&str],
    specs: &[ParamSpec],
    name: &str,
    value: Scalar,
) -> Result<Vec<u8>, ParamError> {
    let update = checked_update(names, specs, name, value)?;
    let mut buf = vec![0; ParamUpdate::MAX_LEN];
    let len = update.to_slice(&mut buf)?;
    buf.truncate(len);
    Ok(buf)
}

/// Validates and concatenates several parameter updates into one byte payload, ready for
/// [`crate::chip::Tunable::apply_updates`].
pub fn encode_updates(
    names: &[&str],
    specs: &[ParamSpec],
    updates: &[(&str, Scalar)],
) -> Result<Vec<u8>, ParamError> {
    let mut out = Vec::with_capacity(updates.len() * ParamUpdate::MAX_LEN);
    let mut scratch = [0u8; ParamUpdate::MAX_LEN];
    for &(name, value) in updates {
        let update = checked_update(names, specs, name, value)?;
        let len = update.to_slice(&mut scratch)?;
        out.extend_from_slice(&scratch[..len]);
    }
    Ok(out)
}

/// Decodes one or more concatenated [`ParamUpdate`] messages (such as an update batch or a device
/// [`crate::chip::Tunable::encode_snapshot`] payload) into named `(name, value)` pairs.
pub fn decode_updates<'a>(
    names: &'a [&str],
    message: &[u8],
) -> Result<Vec<(&'a str, Scalar)>, ParamError> {
    let mut reader = Reader::new(message);
    let mut decoded = Vec::new();
    while !reader.rest().is_empty() {
        let update = ParamUpdate::decode_from(&mut reader)?;
        let name = *names.get(usize::from(update.id)).ok_or(ParamError::Id)?;
        decoded.push((name, update.value));
    }
    Ok(decoded)
}
