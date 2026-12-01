//! A later value for a constant of a plugin's step, offered across the boundary (`PatchC`). The
//! plugin's side wraps what its compile registered to read constants; the host's side offers
//! through it and releases it once.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use daedalus_abi::{PatchC, RegionView, Status, Text};
use daedalus_backend::{NotTaken, Repatch};
use daedalus_graph::Lit;
use daedalus_types::NodeIndex;

/// How many bytes of a refusal's words the host gives the plugin room for.
const REASON_ROOM: usize = 256;

// ---- the plugin's side ---------------------------------------------------------------------------

/// What one compile's steps read constants through, behind a `PatchC`'s `data`.
struct Patches(Vec<Arc<dyn Repatch>>);

impl Patches {
    /// The first answer that is not "no reader": one step reads a constant.
    fn offer(&self, node: NodeIndex, port: &str, value: &Lit) -> Result<(), NotTaken> {
        for patch in &self.0 {
            match patch.offer(node, port, value) {
                Err(NotTaken::NoReader) => {}
                taken => return taken,
            }
        }
        Err(NotTaken::NoReader)
    }
}

/// Hands the host how later values reach the constants of the steps a compile built, when any
/// step registered a reader. A view with no room for it, from a host built before, gets nothing,
/// and the readers are dropped here: that host takes no later value.
///
/// # Safety
/// The view's `patch` must be null or writable for one `PatchC`.
pub(crate) unsafe fn hand_over(view: &RegionView, patches: Vec<Arc<dyn Repatch>>) {
    if patches.is_empty() {
        return;
    }
    let patch = patch_of(patches);
    // SAFETY: as this function's contract says.
    if !unsafe { view.hand_patch(patch) } {
        // SAFETY: the host never saw `patch`, so this is its one release.
        unsafe { release(patch.data) };
    }
}

/// A `PatchC` over `patches`, which its `release` frees.
pub(crate) fn patch_of(patches: Vec<Arc<dyn Repatch>>) -> PatchC {
    PatchC {
        data: Box::into_raw(Box::new(Patches(patches))).cast(),
        offer,
        reads,
        release: Some(release),
    }
}

/// Writes `why` into the host's room, cut at a character.
///
/// # Safety
/// `reason` must be null or writable for `cap` bytes, and `len` null or writable.
unsafe fn say(why: &str, reason: *mut u8, cap: usize, len: *mut usize) {
    if reason.is_null() || len.is_null() {
        return;
    }
    let mut end = why.len().min(cap);
    while !why.is_char_boundary(end) {
        end -= 1;
    }
    // SAFETY: the caller promises `cap` writable bytes at `reason`, `end` is no more than that,
    // and `len` is writable.
    unsafe {
        core::ptr::copy_nonoverlapping(why.as_ptr(), reason, end);
        len.write(end);
    }
}

#[allow(clippy::too_many_arguments)] // the frozen shape of the call
/// # Safety
/// As [`daedalus_abi::PatchOfferFn`]: `data` is a live `Patches` from [`patch_of`], `port` valid
/// UTF-8 and `value` valid for `len` bytes for the call, and the reason room as it says.
unsafe extern "C" fn offer(
    data: *mut (),
    node: u32,
    port: Text,
    value: *const u8,
    len: usize,
    reason: *mut u8,
    reason_cap: usize,
    reason_len: *mut usize,
) -> Status {
    // A panic in a step's decode is caught here: nothing unwinds across the call.
    let taken = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `data` is a live `Patches`, as this function's contract says.
        let patches = unsafe { &*data.cast::<Patches>() };
        // SAFETY: the host's port name is valid UTF-8 for the call.
        let port = unsafe { port.as_str() };
        let bytes: &[u8] = if value.is_null() || len == 0 {
            &[]
        } else {
            // SAFETY: the host passes `len` readable bytes at `value`, for the call.
            unsafe { core::slice::from_raw_parts(value, len) }
        };
        let value = daedalus_made::lit_from_bytes(bytes)
            .map_err(|error| NotTaken::Refused(format!("the value can't be read here: {error}")))?;
        patches.offer(NodeIndex(node), port, &value)
    }));
    let (status, why) = match taken {
        Ok(Ok(())) => return Status::OK,
        Ok(Err(NotTaken::NoReader)) => return Status::NOT_SUPPORTED,
        Ok(Err(NotTaken::Refused(why))) => (Status::from_errno(22), why),
        Err(payload) => (
            Status::PANIC,
            format!(
                "the plugin panicked taking the value: {}",
                daedalus_abi::panic_message(&*payload)
            ),
        ),
    };
    // SAFETY: the reason room is the host's, as this function's contract says.
    unsafe { say(&why, reason, reason_cap, reason_len) };
    status
}

/// # Safety
/// As [`daedalus_abi::PatchReadsFn`]: `data` is a live `Patches` from [`patch_of`].
unsafe extern "C" fn reads(data: *mut ()) -> bool {
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `data` is a live `Patches`, as this function's contract says.
        let patches = unsafe { &*data.cast::<Patches>() };
        patches.0.iter().any(|patch| patch.reads())
    }))
    .unwrap_or(false)
}

/// # Safety
/// As [`daedalus_abi::PatchReleaseFn`]: `data` came from [`patch_of`] and is released once.
unsafe extern "C" fn release(data: *mut ()) {
    // A panic in a reader's drop goes no further than here.
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: as this function's contract says.
        drop(unsafe { Box::from_raw(data.cast::<Patches>()) });
    }));
}

// ---- the host's side -----------------------------------------------------------------------------

/// A plugin's way of taking later values for its steps' constants, as the host offers them. It
/// keeps the plugin's library loaded, and calls the plugin's `release` once, when it is dropped
/// or released: an offer after that is no reader's, and never reaches the plugin.
pub(crate) struct PluginRepatch {
    /// `None` once released.
    patch: Mutex<Option<PatchC>>,
    /// Keeps the code `patch` points into loaded.
    _library: Arc<dyn Send + Sync>,
}

// SAFETY: `PatchC`'s contract lets `offer` and `reads` be called from any thread while the
// steps run on theirs; the mutex keeps a call from racing `release`, and nothing else touches
// `data`.
unsafe impl Send for PluginRepatch {}
// SAFETY: as above.
unsafe impl Sync for PluginRepatch {}

impl std::fmt::Debug for PluginRepatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PluginRepatch")
    }
}

impl PluginRepatch {
    /// Takes the `PatchC` a plugin's compile wrote, `None` when it wrote none.
    ///
    /// # Safety
    /// `patch` must be what the plugin whose code `library` keeps loaded wrote, not yet
    /// released, and given to nothing else.
    pub(crate) unsafe fn new(
        patch: PatchC,
        library: Arc<dyn Send + Sync>,
    ) -> Option<PluginRepatch> {
        patch.is_written().then(|| PluginRepatch {
            patch: Mutex::new(Some(patch)),
            _library: library,
        })
    }

    /// Over this build's own [`patch_of`], with nothing to keep loaded.
    #[cfg(test)]
    fn own(patches: Vec<Arc<dyn Repatch>>) -> PluginRepatch {
        // SAFETY: the `PatchC` is this build's own, fresh, and given to nothing else.
        unsafe { PluginRepatch::new(patch_of(patches), Arc::new(())) }.expect("written")
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<PatchC>> {
        self.patch.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Gives the plugin its `PatchC` back. Once only: a second call, and the drop after it, do
    /// nothing.
    pub(crate) fn release(&self) {
        let Some(patch) = self.held().take() else {
            return;
        };
        if let Some(release) = patch.release {
            // SAFETY: the plugin wrote `data` with this `release`, its code is loaded while
            // `_library` is held, and `take` above makes this its one call.
            unsafe { release(patch.data) };
        }
    }
}

impl Drop for PluginRepatch {
    fn drop(&mut self) {
        self.release();
    }
}

impl Repatch for PluginRepatch {
    fn offer(&self, node: NodeIndex, port: &str, value: &Lit) -> Result<(), NotTaken> {
        let bytes = daedalus_made::lit_bytes(value)
            .map_err(|error| NotTaken::Refused(error.to_string()))?;
        // Held through the call, so a release waits for it.
        let held = self.held();
        let Some(patch) = *held else {
            return Err(NotTaken::NoReader);
        };
        let mut reason = [0u8; REASON_ROOM];
        let mut written = 0usize;
        let name = Text {
            ptr: port.as_ptr(),
            len: port.len(),
        };
        // SAFETY: the plugin wrote `patch` and has not had it back; its code is loaded while
        // `_library` is held; the name, the bytes and the reason room live through the call.
        let status = unsafe {
            (patch.offer)(
                patch.data,
                node.0,
                name,
                bytes.as_ptr(),
                bytes.len(),
                reason.as_mut_ptr(),
                reason.len(),
                &mut written,
            )
        };
        drop(held);
        match status {
            Status::OK => Ok(()),
            Status::NOT_SUPPORTED => Err(NotTaken::NoReader),
            other => {
                let said = &reason[..written.min(REASON_ROOM)];
                Err(NotTaken::Refused(match said.is_empty() {
                    true => format!("the plugin refused the value, with status {}", other.0),
                    false => String::from_utf8_lossy(said).into_owned(),
                }))
            }
        }
    }

    fn reads(&self) -> bool {
        let held = self.held();
        let Some(patch) = *held else {
            return false;
        };
        // SAFETY: as in `offer`.
        unsafe { (patch.reads)(patch.data) }
    }
}

/// A plugin built before constants could be patched across: its node is refused by name while
/// its step lives, so a patch says why rather than that no step reads the constant.
#[derive(Debug)]
pub(crate) struct Before {
    pub(crate) node: NodeIndex,
    pub(crate) words: String,
    /// Dead once the step is dropped.
    pub(crate) alive: Weak<()>,
}

impl Repatch for Before {
    fn offer(&self, node: NodeIndex, _: &str, _: &Lit) -> Result<(), NotTaken> {
        if node != self.node || !self.reads() {
            return Err(NotTaken::NoReader);
        }
        Err(NotTaken::Refused(self.words.clone()))
    }

    fn reads(&self) -> bool {
        self.alive.strong_count() > 0
    }
}

/// A unit's way in, with the planner's node numbers: the plugin numbers its nodes by their place
/// among those it was given, `theirs`.
#[derive(Debug)]
pub(crate) struct Renumbered {
    pub(crate) inner: Arc<dyn Repatch>,
    pub(crate) theirs: Vec<NodeIndex>,
}

impl Repatch for Renumbered {
    fn offer(&self, node: NodeIndex, port: &str, value: &Lit) -> Result<(), NotTaken> {
        let Some(place) = self.theirs.iter().position(|one| *one == node) else {
            return Err(NotTaken::NoReader);
        };
        self.inner.offer(NodeIndex(place as u32), port, value)
    }

    fn reads(&self) -> bool {
        self.inner.reads()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Takes every value for node 0's `k`, and refuses one of 13.
    #[derive(Debug)]
    struct Counted;

    impl Repatch for Counted {
        fn offer(&self, node: NodeIndex, port: &str, value: &Lit) -> Result<(), NotTaken> {
            match (node.0, port, value) {
                (0, "k", Lit::Int(13)) => Err(NotTaken::Refused("not 13".to_string())),
                (0, "k", Lit::Int(666)) => panic!("the devil's own"),
                (0, "k", _) => Ok(()),
                _ => Err(NotTaken::NoReader),
            }
        }

        fn reads(&self) -> bool {
            true
        }
    }

    #[test]
    fn each_answer_crosses_as_its_status_and_words() {
        let patch = PluginRepatch::own(vec![Arc::new(Counted)]);
        assert_eq!(patch.offer(NodeIndex(0), "k", &Lit::Int(1)), Ok(()));
        assert_eq!(
            patch.offer(NodeIndex(1), "k", &Lit::Int(1)),
            Err(NotTaken::NoReader)
        );
        assert_eq!(
            patch.offer(NodeIndex(0), "k", &Lit::Int(13)),
            Err(NotTaken::Refused("not 13".to_string()))
        );
        assert!(patch.reads());
    }

    #[test]
    fn a_panic_taking_a_value_comes_back_as_words() {
        let patch = PluginRepatch::own(vec![Arc::new(Counted)]);
        assert_eq!(
            patch.offer(NodeIndex(0), "k", &Lit::Int(666)),
            Err(NotTaken::Refused(
                "the plugin panicked taking the value: the devil's own".to_string()
            ))
        );
        assert_eq!(patch.offer(NodeIndex(0), "k", &Lit::Int(2)), Ok(()));
    }

    #[test]
    fn released_once_and_an_offer_after_is_no_readers() {
        let counted: Arc<dyn Repatch> = Arc::new(Counted);
        let patch = PluginRepatch::own(vec![Arc::clone(&counted)]);
        assert_eq!(Arc::strong_count(&counted), 2);
        patch.release();
        assert_eq!(Arc::strong_count(&counted), 1, "the plugin freed its side");
        assert_eq!(
            patch.offer(NodeIndex(0), "k", &Lit::Int(1)),
            Err(NotTaken::NoReader)
        );
        assert!(!patch.reads());
        patch.release();
        drop(patch);
        assert_eq!(Arc::strong_count(&counted), 1);
        // Dropped without a release of its own: the drop releases.
        let patch = PluginRepatch::own(vec![Arc::clone(&counted)]);
        drop(patch);
        assert_eq!(Arc::strong_count(&counted), 1, "the drop released it");
    }
}
