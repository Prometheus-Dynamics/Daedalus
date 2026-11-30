//! A loaded plugin: its nodes, its backends, and the loader that opened it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use daedalus_abi::{
    BackendTable, BoundaryPort, BytesC, CanTakeFn, CompileFn, ConstC, HANDOVER_PENDING, InnerEdgeC,
    OWNER_HANDED, OwnedStep, PluginEntry, RegionView, SharedBytes, Slot, SlotState, Slots, Status,
    Step, StepCx, StepEnd, Text, UnitOut,
};
use daedalus_backend::{Decode, PortRef, StepUnit, UnitInfo};
use daedalus_integrity::{Checked, Integrity};
use daedalus_registry::{OwnedDecl, Registry};
use daedalus_types::{NodeIndex, PortIndex};

use crate::codec::{Codec, read_codecs};
use crate::generation::Generation;
use crate::open::{LoadError, open_library, read_table};
use crate::owned::Holder;
use crate::records::{join, read_node};

/// The regions a backend is asked about: node ids in order, and boundary ports.
pub struct RegionIn<'a> {
    pub nodes: &'a [&'a str],
    pub inputs: &'a [BoundaryPort],
    pub outputs: &'a [BoundaryPort],
    /// The constants the graph gives the region's nodes. Empty when it gives none.
    pub consts: &'a [ConstIn<'a>],
    /// The edges between the region's nodes whose value no node outside the region reads. Their
    /// values may stay in the backend's own form. Empty when there are none.
    pub inner: &'a [InnerEdgeC],
}

/// A constant of one input of a region's node: the node's index in the region, the port, and
/// the value as a stored plan keeps it (`daedalus_made::lit_bytes`).
#[derive(Clone, Copy, Debug)]
pub struct ConstIn<'a> {
    pub node: u32,
    pub port: &'a str,
    pub value: &'a [u8],
}

/// Opens plugins. Loading a name again makes a new generation of it.
#[derive(Default)]
pub struct Loader {
    numbers: BTreeMap<String, u64>,
    integrity: Integrity,
}

impl Loader {
    /// A loader that checks nothing. See [`Loader::with_integrity`].
    pub fn new() -> Loader {
        Loader::default()
    }

    /// A loader that checks the files it opens under `integrity`: each is opened once, hashed,
    /// and loaded from that open file, so the bytes checked are the bytes loaded.
    pub fn with_integrity(integrity: Integrity) -> Loader {
        Loader {
            numbers: BTreeMap::new(),
            integrity,
        }
    }

    /// Opens the library at `path`, checks its layout, and copies out what it declares.
    pub fn open(&mut self, path: impl AsRef<Path>) -> Result<Plugin, LoadError> {
        let checked = self.integrity.open(path).map_err(LoadError::from)?;
        self.open_checked(checked)
    }

    /// Opens a file that was already checked. The loader keeps the file open for the life of the
    /// generation it makes. In Record mode it writes the file's entry into the lock once it has
    /// loaded.
    pub fn open_checked(&mut self, mut checked: Checked) -> Result<Plugin, LoadError> {
        let path: PathBuf = checked.path().to_path_buf();
        // SAFETY: the caller names a trusted plugin library, as `open` documents.
        let opened = unsafe { open_library(&checked.dlopen_path(), &path, &checked)? };
        let name = {
            // SAFETY: the library is loaded and the entry's name is valid text for it.
            unsafe { opened.entry.name.as_str() }.to_owned()
        };
        let number = self.numbers.get(&name).map_or(1, |last| last + 1);
        self.numbers.insert(name.clone(), number);
        let digest = checked.digest().copied();
        let file = checked.take_file();
        let generation = Arc::new(Generation::new(
            name.clone(),
            number,
            path.clone(),
            opened.library,
            file,
            digest,
        ));

        TABLES_HELD.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the entry's nodes and backends are read while the library is held by
        // `generation`, which the loop below keeps alive through every backend it hands out.
        let read = unsafe { read_entry(&opened.entry, &opened.shapes, &path, &name, &generation) };
        // SAFETY: as above, for the entry's codecs.
        let codec_read = unsafe { read_codecs(&opened.entry, &opened.shapes, &path, &generation) };
        // The host has copied what it needs, so the plugin takes its tables back now, whether or
        // not the read succeeded.
        release_tables(&opened.entry);
        let (nodes, backends) = read?;
        let (codecs, conversions) = codec_read?;
        checked.record().map_err(LoadError::from)?;
        let holder = Holder::new(generation.clone(), 0);
        Ok(Plugin {
            name,
            generation,
            nodes,
            backends,
            codecs,
            conversions,
            produce: opened.entry.produce,
            holder,
        })
    }
}

/// Entries the loader has read whose tables the plugin has not taken back. A plugin that frees
/// its tables brings this back down, so it grows only with a plugin that never releases them.
static TABLES_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many plugin entries are read but not released. A reload of a plugin that releases its
/// tables leaves this where it was.
pub fn plugin_tables_held() -> usize {
    TABLES_HELD.load(Ordering::Relaxed)
}

/// Hands the entry's tables back to the plugin, which frees them. Nothing reads them afterwards.
fn release_tables(entry: &PluginEntry) {
    if let Some(release) = entry.release {
        // SAFETY: the entry came from the plugin's entry call, and this is the one release of it.
        // The tables are read only before this call, and the library is still loaded here.
        unsafe { release(entry) }
        TABLES_HELD.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Reads the entry's nodes and backends. Strings are copied; backends keep the generation.
///
/// # Safety
/// `entry` must come from a library that `generation` holds.
unsafe fn read_entry(
    entry: &daedalus_abi::PluginEntry,
    shapes: &[daedalus_abi::ShapeDesc],
    path: &Path,
    plugin: &str,
    generation: &Arc<Generation>,
) -> Result<(Vec<OwnedDecl>, Vec<Backend>), LoadError> {
    // SAFETY: the entry declares `node_count` nodes at `nodes`, valid while the library is held,
    // and `shapes` are that plugin's, as the caller says.
    let declared = unsafe { read_table(entry.nodes, entry.node_count, shapes, path, "node list")? };
    let mut nodes = Vec::with_capacity(declared.len());
    for node in &declared {
        // SAFETY: each node comes from the entry this function was given.
        nodes.push(unsafe { read_node(node, path, plugin)? });
    }
    // SAFETY: as above, for the `backend_count` tables at `backends`.
    let tables = unsafe {
        read_table(
            entry.backends,
            entry.backend_count,
            shapes,
            path,
            "backend list",
        )?
    };
    let mut backends = Vec::with_capacity(tables.len());
    #[cfg(not(daedalus_abi_baseline))]
    let foreign = crate::foreign::knows_foreign(shapes);
    #[cfg(daedalus_abi_baseline)]
    let foreign = false;
    #[cfg(not(daedalus_abi_baseline))]
    let decodes = knows_field(shapes, "RegionView", "decode_len");
    #[cfg(daedalus_abi_baseline)]
    let decodes = false;
    for table in &tables {
        backends.push(Backend::from_table(
            table, path, generation, foreign, decodes,
        )?);
    }
    Ok((nodes, backends))
}

/// A plugin that is loaded. Its generation stays open while this or any step from it lives.
pub struct Plugin {
    name: String,
    generation: Arc<Generation>,
    nodes: Vec<OwnedDecl>,
    backends: Vec<Backend>,
    codecs: Vec<Codec>,
    /// The conversion nodes the codecs declare. They join the registry with the nodes.
    conversions: Vec<OwnedDecl>,
    /// The plugin's way of making bytes without a copy. Its code belongs to `generation`.
    produce: Option<daedalus_abi::ProduceBytesFn>,
    /// The records `share` and `produce` make. It has no pool: each is made when it is asked for.
    holder: Arc<Holder>,
}

impl std::fmt::Debug for Plugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Plugin")
            .field("name", &self.name)
            .field("generation", &self.generation.number())
            .finish()
    }
}

impl Plugin {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Which load of this plugin this is.
    pub fn generation(&self) -> &Generation {
        &self.generation
    }

    /// A handle that stops upgrading once this generation is retired.
    pub fn generation_probe(&self) -> Weak<Generation> {
        Arc::downgrade(&self.generation)
    }

    pub fn nodes(&self) -> &[OwnedDecl] {
        &self.nodes
    }

    /// The conversion nodes the plugin's codecs make, four a codec. [`Plugin::join`] registers
    /// them with the nodes; a host that registers a plugin's declarations itself registers these
    /// too, or the planner has no conversion to place for the plugin's types.
    pub fn conversions(&self) -> &[OwnedDecl] {
        &self.conversions
    }

    pub fn backends(&self) -> &[Backend] {
        &self.backends
    }

    pub fn codecs(&self) -> &[Codec] {
        &self.codecs
    }

    pub fn backend(&self, id: &str) -> Option<&Backend> {
        self.backends.iter().find(|backend| backend.id == id)
    }

    /// A value of this plugin's generation holding `bytes`. The value keeps the library open.
    pub fn share(&self, bytes: &[u8]) -> SharedBytes {
        Holder::handle(self.holder.copy(bytes))
    }

    /// The bytes the plugin makes for `index`, handed over without a copy. The value keeps the
    /// library open, and the plugin frees the bytes when the last value of them is dropped.
    pub fn produce(&self, index: u32) -> Result<SharedBytes, LoadError> {
        let produce = self.produce.ok_or_else(|| LoadError::Produce {
            plugin: self.name.clone(),
            status: Status::NOT_SUPPORTED,
        })?;
        let mut made = daedalus_abi::BytesC {
            ptr: std::ptr::null(),
            len: 0,
            data: std::ptr::null_mut(),
            release: None,
        };
        // SAFETY: `produce` is the plugin's code, held by `generation`, and `made` is writable for
        // the one `BytesC` the call writes.
        let status = unsafe { produce(index, &mut made) };
        if status != Status::OK {
            return Err(LoadError::Produce {
                plugin: self.name.clone(),
                status,
            });
        }
        if made.len > 0 && made.ptr.is_null() {
            // A plugin that says it has bytes and gives none has nothing to hold: release what it gave.
            if let Some(release) = made.release {
                // SAFETY: the plugin handed `data` out with this release, and this is the one call.
                unsafe { release(made.data) };
            }
            return Err(LoadError::Produce {
                plugin: self.name.clone(),
                status: Status::from_errno(22),
            });
        }
        // The record takes the plugin's bytes as they are, with no copy: its last release calls the
        // plugin's release, and it keeps the generation open.
        Ok(Holder::handle(self.holder.wrap(made)))
    }

    /// Joins this plugin's nodes into `registry`, under the rules for a compiled-in record.
    pub fn join(&self, registry: &mut Registry) -> Result<(), LoadError> {
        join(&self.nodes, self.generation.path(), registry)?;
        join(&self.conversions, self.generation.path(), registry)
    }
}

/// A backend a plugin provides, with its tables.
pub struct Backend {
    id: String,
    can_take: CanTakeFn,
    compile: CompileFn,
    generation: Arc<Generation>,
    /// The pool of hand-over records this backend's steps use, made when it loaded.
    holder: Arc<Holder>,
    /// Whether the plugin knows foreign cells (`StepCx::foreign_more` is in its shape).
    foreign: bool,
    /// Whether the plugin says what its steps decode (`RegionView::decode_len` is in its shape).
    decodes: bool,
}

/// Whether the plugin's build has `field` in its shape `shape`: a field added since some builds
/// were made, which a build from before has not.
#[cfg(not(daedalus_abi_baseline))]
fn knows_field(shapes: &[daedalus_abi::ShapeDesc], shape: &str, field: &str) -> bool {
    let Some(ours) = daedalus_abi::SHAPES.iter().find(|one| one.name == shape) else {
        return false;
    };
    let Some(needed) = ours.fields.iter().position(|one| one.name == field) else {
        return false;
    };
    daedalus_abi::find(shapes, ours.id).is_some_and(|theirs| theirs.fields as usize > needed)
}

/// How many bytes of a refusal's words a backend is given room for.
const REASON_ROOM: usize = 256;
/// Bytes of room for each decode's two texts, a type name and why: a text past it is cut.
const DECODE_WORDS: usize = 512;

/// How many hand-over records a backend's pool holds. A hand-over past that copies its bytes.
const POOL_RECORDS: usize = 16;

impl Backend {
    fn from_table(
        table: &BackendTable,
        path: &Path,
        generation: &Arc<Generation>,
        foreign: bool,
        decodes: bool,
    ) -> Result<Backend, LoadError> {
        // SAFETY: the table's text belongs to the library `generation` holds.
        let id = unsafe { table.id.as_str() }.to_owned();
        if id.is_empty() {
            return Err(LoadError::BadText {
                path: path.to_path_buf(),
                what: "backend id",
            });
        }
        Ok(Backend {
            id,
            can_take: table.can_take,
            compile: table.compile,
            generation: generation.clone(),
            holder: Holder::new(generation.clone(), POOL_RECORDS),
            foreign,
            decodes,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// Whether the plugin was built knowing foreign cells, so a value held by a foreign handle
    /// may be handed to its steps (`daedalus_abi::OWNER_FOREIGN`).
    pub fn knows_foreign(&self) -> bool {
        self.foreign
    }

    /// One flag per region node: whether this backend takes it.
    pub fn can_take(&self, region: &RegionIn<'_>) -> Result<Vec<bool>, LoadError> {
        self.with_view(region, None, |view| {
            let mut needed = 0usize;
            // SAFETY: `view` and its arrays live for this call, and `needed` is writable. A null
            // output asks only for the size.
            let status = unsafe { (self.can_take)(view, ptr::null_mut(), 0, &mut needed) };
            if status != Status::OK {
                return Err(status);
            }
            let mut flags = vec![0u8; needed];
            // SAFETY: `flags` holds `needed` bytes, the size the backend asked for.
            let status =
                unsafe { (self.can_take)(view, flags.as_mut_ptr(), flags.len(), &mut needed) };
            if status != Status::OK {
                return Err(status);
            }
            Ok(flags.iter().map(|flag| *flag != 0).collect())
        })
    }

    /// Compiles the region's nodes into steps. Each step keeps this generation alive until it is
    /// released. Room is lent for a decode on each of the region's inputs, which is every one
    /// there can be.
    pub fn compile(&self, region: &RegionIn<'_>) -> Result<Vec<StepUnit>, LoadError> {
        self.compile_with_room(region, region.inputs.len())
    }

    /// As [`compile`](Backend::compile), with room for `room` decodes: those past it are counted,
    /// and left out.
    pub fn compile_with_room(
        &self,
        region: &RegionIn<'_>,
        room: usize,
    ) -> Result<Vec<StepUnit>, LoadError> {
        let mut said = vec![daedalus_abi::DecodeC::EMPTY; room];
        let mut words = vec![0u8; room * DECODE_WORDS];
        let mut count = 0usize;
        // The plugin writes the texts into `words`; they are copied out before it is dropped.
        let mut decodes: Vec<(u32, Decode)> = Vec::new();
        let mut total = 0usize;
        let lent = self
            .decodes
            .then_some((&mut said[..], &mut words[..], &mut count));
        let mut units = self.with_view(region, lent, |view| {
            let mut needed = 0usize;
            // SAFETY: as in `can_take`: a null output asks only for the size.
            let status = unsafe { (self.compile)(view, ptr::null_mut(), 0, &mut needed) };
            if status != Status::OK {
                return Err(status);
            }
            if needed > region.nodes.len() {
                return Err(Status::BUFFER_TOO_SMALL);
            }
            let mut units: Vec<UnitOut> = (0..needed)
                .map(|_| UnitOut {
                    step: noop_step(),
                    node: 0,
                    reserved: 0,
                })
                .collect();
            // SAFETY: `units` holds `needed` writable entries, which the backend fills in full.
            let status =
                unsafe { (self.compile)(view, units.as_mut_ptr(), units.len(), &mut needed) };
            if status != Status::OK {
                // The backend may have written steps into the entries: free them before refusing.
                for unit in units {
                    unit.step.discard();
                }
                return Err(status);
            }
            // SAFETY: the view's room is the one lent above, written by the plugin as it says,
            // and its texts are in `words`, which outlives the call.
            let (shown, all) = unsafe { view.reported_decodes() };
            // SAFETY: as above.
            decodes = unsafe { copied(shown) };
            total = all;
            Ok(units
                .into_iter()
                .map(|unit| self.unit(unit, region))
                .collect::<Vec<_>>())
        })?;
        for unit in &mut units {
            unit.info.decodes_unreported = !self.decodes;
            let node = unit.info.covers.first().copied();
            unit.info.decodes = decodes
                .iter()
                .filter(|(at, _)| Some(NodeIndex(*at)) == node)
                .map(|(_, decode)| decode.clone())
                .collect();
        }
        if let Some(first) = units.first_mut() {
            first.info.decodes_unshown =
                u32::try_from(total.saturating_sub(room)).unwrap_or(u32::MAX);
        }
        Ok(units)
    }

    fn unit(&self, unit: UnitOut, region: &RegionIn<'_>) -> StepUnit {
        let node = unit.node;
        let reads: Vec<PortRef> = region
            .inputs
            .iter()
            .filter(|port| port.node == node)
            .map(|port| PortRef {
                node: NodeIndex(port.node),
                port: PortIndex(port.port),
            })
            .collect();
        let writes: Vec<PortRef> = region
            .outputs
            .iter()
            .filter(|port| port.node == node)
            .map(|port| PortRef {
                node: NodeIndex(port.node),
                port: PortIndex(port.port),
            })
            .collect();
        StepUnit {
            step: Step::boxed(Pinned {
                step: unit.step,
                _generation: self.generation.clone(),
                holder: self.holder.clone(),
                inputs: reads.len(),
                outputs: writes.len(),
                more: Room(vec![daedalus_abi::NO_BYTES; writes.len().saturating_sub(2)]),
                #[cfg(not(daedalus_abi_baseline))]
                foreign: self
                    .foreign
                    .then(|| crate::foreign::ForeignOut::new(writes.len())),
                #[cfg(not(daedalus_abi_baseline))]
                node,
            }),
            info: UnitInfo {
                covers: vec![NodeIndex(node)],
                reads,
                writes,
                absorbed: Vec::new(),
                // A plugin's step may return `Pending`, and the plugin ABI doesn't say which do,
                // so every plugin unit can.
                may_pend: true,
                ..UnitInfo::default()
            },
            patch: None,
        }
    }

    /// Builds the view the backend reads, and runs `body` with it. The node texts are kept here,
    /// for the call only. A status `body` refuses with becomes the error, with the words the
    /// backend wrote when it wrote any.
    fn with_view<R>(
        &self,
        region: &RegionIn<'_>,
        decodes: Option<(&mut [daedalus_abi::DecodeC], &mut [u8], &mut usize)>,
        body: impl FnOnce(&RegionView) -> Result<R, Status>,
    ) -> Result<R, LoadError> {
        let nodes: Vec<Text> = region
            .nodes
            .iter()
            .map(|id| Text {
                ptr: id.as_ptr(),
                len: id.len(),
            })
            .collect();
        let consts: Vec<ConstC> = region
            .consts
            .iter()
            .map(|one| ConstC {
                node: one.node,
                reserved: 0,
                port: Text {
                    ptr: one.port.as_ptr(),
                    len: one.port.len(),
                },
                value: one.value.as_ptr(),
                len: one.value.len(),
            })
            .collect();
        // Room for the backend to say why, when it refuses.
        let mut reason = [0u8; REASON_ROOM];
        let mut written = 0usize;
        let view = RegionView::of(&nodes, region.inputs, region.outputs)
            .with_consts(&consts)
            .with_edges(region.inner)
            .with_reason(&mut reason, &mut written);
        let view = match decodes {
            Some((room, words, len)) => view.with_decodes(room, words, len),
            None => view,
        };
        let status = match body(&view) {
            Ok(result) => return Ok(result),
            Err(status) => status,
        };
        let said = &reason[..written.min(REASON_ROOM)];
        if said.is_empty() {
            return Err(LoadError::Compile {
                backend: self.id.clone(),
                status,
            });
        }
        Err(LoadError::Said {
            backend: self.id.clone(),
            reason: String::from_utf8_lossy(said).into_owned(),
        })
    }
}

/// The decodes a plugin wrote, with their texts copied: each with the region node it is for.
///
/// # Safety
/// Each entry's texts must be valid for the call.
unsafe fn copied(said: &[daedalus_abi::DecodeC]) -> Vec<(u32, Decode)> {
    let text = |one: &Text| {
        if one.len == 0 || one.ptr.is_null() {
            return String::new();
        }
        // SAFETY: as the caller promises, the text's `len` bytes are valid for the call. They
        // are read as words, a plugin's, so bytes that aren't UTF-8 are replaced, not trusted.
        String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(one.ptr, one.len) })
            .into_owned()
    };
    said.iter()
        .map(|one| {
            let decode = Decode {
                input: PortRef {
                    node: NodeIndex(one.node),
                    port: PortIndex(u16::try_from(one.port).unwrap_or(u16::MAX)),
                },
                ty: std::borrow::Cow::Owned(text(&one.ty)),
                reason: std::borrow::Cow::Owned(text(&one.reason)),
            };
            (one.node, decode)
        })
        .collect()
}

/// A step the loader holds: forwards to the plugin's step and keeps its generation open.
struct Pinned {
    step: Step,
    _generation: Arc<Generation>,
    holder: Arc<Holder>,
    /// The frame's inputs come first, so output `k` is cell `inputs + k`.
    inputs: usize,
    outputs: usize,
    /// Room for the hand-overs of outputs past the first two, lent to the step for each call.
    more: Room,
    /// Room for the foreign handles of its outputs, for a plugin that knows them.
    #[cfg(not(daedalus_abi_baseline))]
    foreign: Option<crate::foreign::ForeignOut>,
    /// The node this step runs, for a fault to name.
    #[cfg(not(daedalus_abi_baseline))]
    node: u32,
}

/// Hand-over entries, empty between calls: each call's entries are settled and cleared before
/// `run` returns, so no pointer in them outlives the call.
struct Room(Vec<BytesC>);

// SAFETY: between calls every entry is `NO_BYTES` (null pointers, no release); the pointers a
// plugin writes during a call are settled and cleared in that same call, on the calling thread.
unsafe impl Send for Room {}

impl OwnedStep for Pinned {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        // A step of two outputs or fewer hands them over in the context's own room.
        let more = !self.more.0.is_empty();
        if more {
            cx.lend_handover_room(&mut self.more.0);
        }
        #[cfg(not(daedalus_abi_baseline))]
        if let Some(room) = &mut self.foreign {
            cx.lend_foreign_room(room.room());
        }
        // SAFETY: the step's `run` and `data` belong together, and `_generation` keeps the code
        // loaded. The runner passes exclusive `slots` and `cx` for this call.
        let mut end = unsafe { (self.step.run)(self.step.data, slots, cx) };
        if !self.settle_handovers(slots, cx) && !matches!(end, StepEnd::Fault) {
            end = StepEnd::Fault;
        }
        #[cfg(not(daedalus_abi_baseline))]
        if self.foreign.is_some() {
            cx.end_foreign_room();
        }
        if more {
            // The room is this step's: no other step's call sees it, and it is left empty.
            cx.end_handover_room();
            self.more.0.fill(daedalus_abi::NO_BYTES);
        }
        end
    }
}

/// The owner word of a value held by an `Arc` of the build that wrote the cell. The host would
/// rebuild and drop a plugin's as its own, in its own layout and heap, so a plugin's output never
/// holds one: it hands its values over, through its own release.
#[cfg(not(daedalus_abi_baseline))]
const TYPED: u32 = daedalus_runner::OWNER_TYPED;

impl Pinned {
    /// Turns each output cell the step marked as a hand-over, or as a foreign handle, into a
    /// record. Every marked cell is settled, even when the step faulted, so no marked cell reaches
    /// the runner. A cell with an owner word this host doesn't know, or a foreign mark from a
    /// plugin given no room for it, is emptied and faults, named: read on, it would be nothing.
    /// `false` when one did.
    #[inline]
    fn settle_handovers(&mut self, slots: &mut Slots, cx: &mut StepCx) -> bool {
        #[cfg_attr(daedalus_abi_baseline, allow(unused_mut))]
        let mut fine = true;
        for k in 0..self.outputs {
            let Some(cell) = slots.cell(self.inputs + k) else {
                break;
            };
            if cell.owner == OWNER_HANDED && cell.reserved == HANDOVER_PENDING {
                self.settle(cell, cx.handed(k));
                continue;
            }
            #[cfg(not(daedalus_abi_baseline))]
            if crate::foreign::pending(cell) {
                let settled = match &mut self.foreign {
                    Some(room) => room.settle(cell, &self.holder),
                    None => false,
                };
                if !settled {
                    *cell = Slot::EMPTY;
                    cx.fault(
                        Some(self.node),
                        "the plugin marked an output as a foreign handle it never wrote",
                    );
                    fine = false;
                }
                continue;
            }
            #[cfg(not(daedalus_abi_baseline))]
            if cell.state == SlotState::Full as u32
                && (!daedalus_runner::known_owner(cell.owner) || cell.owner == TYPED)
            {
                let word = cell.owner;
                *cell = Slot::EMPTY;
                let reason = match word {
                    TYPED => format!(
                        "the plugin wrote owner word {word} on output {k}, a value only the plugin's build can hold"
                    ),
                    _ => format!(
                        "the plugin wrote owner word {word} on output {k}, which this host does not know"
                    ),
                };
                cx.fault(Some(self.node), &reason);
                fine = false;
            }
        }
        fine
    }

    /// Settles one output cell the step marked as handed over, from what it handed.
    #[inline(never)]
    fn settle(&self, cell: &mut Slot, handed: Option<BytesC>) {
        let Some(bytes) = handed.filter(|b| !b.ptr.is_null() || b.len == 0) else {
            *cell = Slot::EMPTY;
            return;
        };
        let record = match self.holder.take(bytes) {
            Some(record) => record,
            // A hand-over of no bytes is a value only the plugin reads, which a copy would
            // lose: it is wrapped as it is, and the record keeps the library open as any does.
            None if bytes.len == 0 && !bytes.data.is_null() => self.holder.wrap(bytes),
            None => {
                // The pool has no record to spare: copy the bytes, and let the plugin free its own.
                let plugin = if bytes.len == 0 {
                    &[][..]
                } else {
                    // SAFETY: the plugin's bytes are `len` valid bytes until its release, which
                    // runs below, after the copy.
                    unsafe { std::slice::from_raw_parts(bytes.ptr, bytes.len) }
                };
                let record = self.holder.copy(plugin);
                if let Some(release) = bytes.release {
                    // SAFETY: the plugin handed `data` out with this release, and this is its one call.
                    unsafe { release(bytes.data) };
                }
                record
            }
        };
        cell.state = SlotState::Full as u32;
        cell.owner = OWNER_HANDED;
        cell.reserved = 0;
        // SAFETY: `record` holds one count for the cell, and the handle reads only that record.
        let fields = unsafe { record.as_ref() };
        cell.data = fields.bytes.ptr.cast_mut();
        cell.len = fields.bytes.len;
        cell.cap = record.as_ptr().expose_provenance();
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        if let Some(release) = self.step.release {
            // SAFETY: `release` runs once, on the `data` it was stored with, while the library
            // is still held by `_generation`, which drops after this.
            unsafe { release(self.step.data) }
        }
    }
}

/// A placeholder for a unit the backend has not written yet.
fn noop_step() -> Step {
    Step {
        run: noop_run,
        data: ptr::null_mut(),
        release: None,
    }
}

// SAFETY: this function takes no pointer it reads, and returns a constant.
unsafe extern "C" fn noop_run(_: *mut (), _: *mut Slots, _: *mut StepCx) -> StepEnd {
    StepEnd::Skipped
}
