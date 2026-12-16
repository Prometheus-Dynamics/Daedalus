//! A later value for a constant, offered across the boundary to the steps a plugin compiled.
//!
//! A plugin's compile writes one [`PatchC`] into the room its host's [`crate::RegionView`] lends
//! (`patch`) when a step it built reads a constant that may change while the graph runs, and
//! leaves the room as it was (`data` null) when none does. The host offers values through it
//! between ticks and releases it once, when it is done with it.

use crate::{Status, Text};

/// Offers `len` bytes at `value`, a constant in the form a stored plan keeps it
/// (`daedalus_made::lit_bytes`), for input `port` of the region's node `node`. The status is
/// [`Status::OK`] when a step took it, [`Status::NOT_SUPPORTED`] when no step reads that constant
/// through here, and any other when the step that reads it refused it: the plugin then writes
/// why into `reason`, up to `reason_cap` bytes cut at a character, and how many it wrote to
/// `reason_len`.
pub type PatchOfferFn = unsafe extern "C" fn(
    data: *mut (),
    node: u32,
    port: Text,
    value: *const u8,
    len: usize,
    reason: *mut u8,
    reason_cap: usize,
    reason_len: *mut usize,
) -> Status;

/// Whether any step that reads through `data` is still alive.
pub type PatchReadsFn = unsafe extern "C" fn(data: *mut ()) -> bool;

/// Frees what `data` holds. Called once; `data` is not used again.
pub type PatchReleaseFn = unsafe extern "C" fn(data: *mut ());

/// How a host offers later values for the constants of one compile's steps: the plugin's `data`
/// and its three functions. `data` null means nothing was written: no step reads a constant
/// that may change.
///
/// What a plugin promises for it, and a host relies on:
/// - Threads: `offer` and `reads` may be called from any host thread while a step of the
///   compile runs on its own. A value offered lands whole on a later call of the step that reads
///   it, never part of one value and part of another.
/// - Panics: a panic in `offer` or `reads` is caught on the plugin's side. `offer` then returns a
///   status with words in the reason room, and nothing unwinds across the call.
/// - Lifetime: `data` lives until `release`, whether or not the steps are still alive, and the
///   host calls nothing on it after `release`. A host that holds a `PatchC` after its steps are
///   dropped gets [`Status::NOT_SUPPORTED`] from `offer`: no step reads the constant.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PatchC {
    pub data: *mut (),
    pub offer: PatchOfferFn,
    pub reads: PatchReadsFn,
    pub release: Option<PatchReleaseFn>,
}

impl PatchC {
    /// Nothing written: `data` null, and functions that answer as nothing would.
    pub const EMPTY: PatchC = PatchC {
        data: core::ptr::null_mut(),
        offer: offer_none,
        reads: reads_none,
        release: None,
    };

    /// Whether a plugin wrote this.
    pub fn is_written(&self) -> bool {
        !self.data.is_null()
    }
}

// SAFETY: this function reads none of its arguments, and returns a constant.
unsafe extern "C" fn offer_none(
    _: *mut (),
    _: u32,
    _: Text,
    _: *const u8,
    _: usize,
    _: *mut u8,
    _: usize,
    _: *mut usize,
) -> Status {
    Status::NOT_SUPPORTED
}

// SAFETY: this function reads nothing, and returns a constant.
unsafe extern "C" fn reads_none(_: *mut ()) -> bool {
    false
}
