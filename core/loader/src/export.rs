//! The plugin side: what a plugin's crate uses to declare its nodes and backends. The
//! [`export_plugin!`](crate::export_plugin) macro writes the entry point. Every node's run is
//! wrapped in a panic guard, so a panic in a node is a fault and never crosses the boundary.

use std::panic::{AssertUnwindSafe, catch_unwind};

use daedalus_abi::{
    BackendTable, ByteCodecFn, BytesC, CodecC, ConstC, DecodeC, NodeC, OwnedStep, PluginEntry,
    PortC, ProduceBytesFn, RegionView, Slots, Status, Step, StepCx, StepEnd, Text, UnitOut,
    guard_or,
};
use daedalus_abi::{CanTakeFn, CompileFn, write_out};

/// The most backends one plugin may declare.
pub(crate) const MAX_BACKENDS: usize = 8;

/// A node's body. It reads its inputs from the first cells of `Slots` and writes its outputs
/// after them, in declaration order.
pub type RunFn = fn(&mut Slots, &mut StepCx) -> StepEnd;

/// One port: a name, a type key, and whether it may stay unwired. `copy_refused` is set when the
/// port's type refuses a copy: the entry then declares the key refused, so a host refuses every
/// copy of it. A plugin whose entry says nothing about it declares nothing.
pub struct PortDef {
    pub name: &'static str,
    pub key: &'static str,
    pub optional: bool,
    pub copy_refused: bool,
}

/// One node a plugin declares.
pub struct NodeDef {
    pub id: &'static str,
    pub source: &'static str,
    /// The backend this node's body is for. It must be one of the plugin's backends.
    pub backend: &'static str,
    pub text: &'static str,
    pub inputs: &'static [PortDef],
    pub outputs: &'static [PortDef],
    pub run: RunFn,
}

/// What a node's step is built for: its place in the region, for a fault to name, and the
/// constants the graph gives its inputs, by port, each in the form a stored plan keeps it in
/// (`daedalus_made::lit_from_bytes` reads it). A node's config is the constant `config`.
pub struct Ask<'a> {
    pub position: u32,
    pub consts: &'a [(&'a str, &'a [u8])],
    /// The inputs whose value comes from another node of this plugin in the region and from
    /// nowhere else, by index: they read the value as the producer made it.
    pub inner_inputs: &'a [u16],
    /// The outputs only nodes of this plugin in the region read, by index: they may hand the value
    /// over as it is, for those readers alone.
    pub inner_outputs: &'a [u16],
    /// The decodes the step says it makes, for the host's `explain_plan`.
    decoded: &'a core::cell::RefCell<Vec<(u32, u16, String, String)>>,
    /// What the compile's steps read later values for their constants through.
    patches: &'a core::cell::RefCell<Vec<std::sync::Arc<dyn daedalus_backend::Repatch>>>,
}

impl Ask<'_> {
    /// Says the step decodes input `port` as it reads it, from the form its value arrives in to
    /// `ty`, and why: the host's `explain_plan` lists it beside the transfers, so the cost shows.
    pub fn decodes(&self, port: u16, ty: &str, reason: &str) {
        self.decoded
            .borrow_mut()
            .push((self.position, port, ty.to_string(), reason.to_string()));
    }

    /// Says how a later value reaches the constants this step reads, so a host's `patch_const`
    /// reaches it while the graph runs: one of this compile's, by the node's place in the region
    /// and the port. A step that says nothing has its constants fixed as it is built, and a patch
    /// of one is refused by name. Offers may come from any thread while the step runs, and a
    /// panic taking one is caught and refuses the value in words.
    pub fn patch(&self, patch: std::sync::Arc<dyn daedalus_backend::Repatch>) {
        self.patches.borrow_mut().push(patch);
    }
}

/// Builds a node's step for one place in one graph. `data` is the [`MadeNode`]'s own. An `Err`
/// refuses the region, and its words reach the host's refusal.
pub type MakeFn =
    fn(data: &'static (dyn core::any::Any + Send + Sync), ask: &Ask<'_>) -> Result<Step, String>;

/// A node whose step is built for each graph it is in, where a [`NodeDef`] has one function for
/// all of them: a body that keeps state of its own between ticks is one.
pub struct MadeNode {
    pub id: &'static str,
    pub source: &'static str,
    /// The backend this node's body is for. It must be one of the plugin's backends.
    pub backend: &'static str,
    pub inputs: &'static [PortDef],
    pub outputs: &'static [PortDef],
    pub make: MakeFn,
    /// What `make` is given: whatever it builds the step from.
    pub data: &'static (dyn core::any::Any + Send + Sync),
    /// The node's whole declaration, which the entry carries to the host: its words, its ports'
    /// labels, defaults and rules, its config, fan-in and metrics. Its ports must be the ones
    /// `inputs` and `outputs` name, in order. `None` for a node that is its ports alone.
    pub decl: Option<&'static daedalus_registry::NodeDecl>,
}

/// Everything a plugin declares.
pub struct PluginDef {
    pub name: &'static str,
    pub backends: &'static [&'static str],
    pub nodes: &'static [NodeDef],
    /// Nodes whose steps are built for each graph. Empty for a plugin that has none.
    pub made: &'static [MadeNode],
    pub codecs: &'static [CodecDef],
    /// Makes the bytes for an index, for the host to take without a copy. `None` for an index the
    /// plugin does not make. Unset for a plugin that makes none.
    pub produce: Option<ProduceFn>,
}

/// The bytes a plugin makes for an index.
pub(crate) type ProduceFn = fn(u32) -> Option<Vec<u8>>;

/// The most codecs one plugin may declare.
pub(crate) const MAX_CODECS: usize = 4;

/// A codec's conversion over bytes: the output for an input, or `None` to refuse it.
pub(crate) type CodecFn = fn(&[u8]) -> Option<Vec<u8>>;

/// One codec a plugin declares for a plain-data type. The four functions convert the type's bytes
/// to and from the host value form and the wire form. Each conversion becomes a registered node.
pub struct CodecDef {
    /// The plugin's type key.
    pub key: &'static str,
    /// The host value type the value conversions name.
    pub value_key: &'static str,
    /// The wire type the wire conversions name.
    pub wire_key: &'static str,
    /// The backend the conversion nodes name. It must be one of the plugin's backends.
    pub backend: &'static str,
    /// The layout hash of the plugin's type, from `daedalus_abi::PlainData::LAYOUT`.
    pub layout: u64,
    pub cost: u32,
    pub lossy: bool,
    pub to_value: CodecFn,
    pub from_value: CodecFn,
    pub to_bytes: CodecFn,
    pub from_bytes: CodecFn,
}

/// Implemented by [`export_plugin!`](crate::export_plugin) for the plugin's own type.
pub trait PluginSpec: 'static {
    /// What the plugin declares, or why it can't: the words reach the host with the load's
    /// error, in place of a panic inside the entry point that would abort it.
    fn def() -> Result<&'static PluginDef, &'static str>;
}

/// A node's step on the plugin side: runs the body under a panic guard that names the node.
pub struct NodeStep {
    run: RunFn,
    node: u32,
}

impl OwnedStep for NodeStep {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        let run = self.run;
        match catch_unwind(AssertUnwindSafe(|| run(slots, cx))) {
            Ok(end) => end,
            Err(payload) => {
                cx.at = self.node;
                cx.fault_panic(daedalus_abi::panic_message(&*payload));
                StepEnd::Fault
            }
        }
    }
}

/// Writes this build's shape descriptors, which the host checks before it calls the entry.
/// Called by the generated `daedalus_plugin_shapes`.
///
/// # Safety
/// `out` must point at an `AbiDesc` the caller owns and may write. The loader passes one.
pub unsafe fn shapes(out: *mut daedalus_abi::AbiDesc) -> Status {
    if out.is_null() {
        return Status::from_errno(22);
    }
    // SAFETY: `out` is writable, as this function's contract says.
    unsafe { out.write(daedalus_abi::abi_desc()) };
    Status::OK
}

/// Writes the entry for plugin `P`. Called by the generated `daedalus_plugin_describe`, after
/// the host has checked this build's shapes against its own.
///
/// # Safety
/// `out` must point at `room` bytes the caller owns and may write. The loader passes a
/// `PluginEntry` of its own, which is at least this build's when the shapes fit.
pub unsafe fn entry<P: PluginSpec>(out: *mut PluginEntry, room: usize) -> Status {
    if out.is_null() {
        return Status::from_errno(22);
    }
    if room < size_of::<PluginEntry>() {
        return Status::VERSION_MISMATCH;
    }
    let def = match P::def() {
        Ok(def) => def,
        Err(why) => {
            // SAFETY: `out` is writable for a whole entry, as checked above.
            unsafe { out.write(refused(why)) };
            return Status::NOT_SUPPORTED;
        }
    };
    if def.backends.len() > MAX_BACKENDS || def.codecs.len() > MAX_CODECS {
        return Status::from_errno(22);
    }
    // Every declaration is written before anything is handed over, so a node whose declaration
    // can't be written leaves nothing to free.
    let mut decls = Vec::with_capacity(def.nodes.len() + def.made.len());
    decls.extend(def.nodes.iter().map(|_| crate::decl::ports_only_decl()));
    for made in def.made {
        match made.decl.map(crate::decl::write_decl) {
            None => decls.push(crate::decl::ports_only_decl()),
            Some(Ok(bytes)) => decls.push(bytes),
            Some(Err(why)) => {
                let why = kept_refusal(format!("node `{}` can't be exported: {why}", made.id));
                // SAFETY: `out` is writable for a whole entry, as checked above.
                unsafe { out.write(refused(why)) };
                return Status::NOT_SUPPORTED;
            }
        }
    }
    let (plain, made) = decls.split_at(def.nodes.len());
    let nodes: Vec<NodeC> = def
        .nodes
        .iter()
        .zip(plain)
        .map(|(node, decl)| node_c(node, decl.clone()))
        .chain(
            def.made
                .iter()
                .zip(made)
                .map(|(node, decl)| made_c(node, decl.clone())),
        )
        .collect();
    let tables: Vec<BackendTable> = def
        .backends
        .iter()
        .enumerate()
        .map(|(index, id)| BackendTable {
            id: Text::of(id),
            can_take: can_tables::<P>()[index],
            compile: compile_tables::<P>()[index],
        })
        .collect();
    let codecs: Vec<CodecC> = def
        .codecs
        .iter()
        .enumerate()
        .map(|(index, codec)| {
            let fns = codec_fns::<P>()[index];
            CodecC {
                key: Text::of(codec.key),
                value_key: Text::of(codec.value_key),
                wire_key: Text::of(codec.wire_key),
                backend: Text::of(codec.backend),
                layout: codec.layout,
                cost: codec.cost,
                lossy: codec.lossy,
                to_value: fns[0],
                from_value: fns[1],
                to_bytes: fns[2],
                from_bytes: fns[3],
            }
        })
        .collect();
    let node_ptr = hand_over(nodes);
    let table_ptr = hand_over(tables);
    let codec_ptr = hand_over(codecs);
    #[cfg(not(daedalus_abi_baseline))]
    let rule_ptr = hand_over(crate::copies::type_rules(def));
    let produce = def.produce.map(|_| produce_at::<P> as ProduceBytesFn);
    let entry = PluginEntry {
        name: Text::of(def.name),
        nodes: node_ptr.0,
        node_count: node_ptr.1,
        backends: table_ptr.0,
        backend_count: table_ptr.1,
        codecs: codec_ptr.0,
        codec_count: codec_ptr.1,
        produce,
        release: Some(release_entry),
        #[cfg(not(daedalus_abi_baseline))]
        refusal: Text::EMPTY,
        #[cfg(not(daedalus_abi_baseline))]
        type_rules: rule_ptr.0,
        #[cfg(not(daedalus_abi_baseline))]
        type_rule_count: rule_ptr.1,
    };
    // SAFETY: `out` is writable, as this function's contract says.
    unsafe { out.write(entry) };
    Status::OK
}

/// Words of a refusal, kept for the host to read after the call: the first refusal's, once.
fn kept_refusal(words: String) -> &'static str {
    static WORDS: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    WORDS.get_or_init(|| words).as_str()
}

#[cfg_attr(daedalus_abi_baseline, allow(unused_variables))]
fn node_c(node: &NodeDef, decl: Vec<u8>) -> NodeC {
    let inputs = hand_over(node.inputs.iter().map(port_c).collect::<Vec<_>>());
    let outputs = hand_over(node.outputs.iter().map(port_c).collect::<Vec<_>>());
    #[cfg(not(daedalus_abi_baseline))]
    let decl = hand_over(decl);
    NodeC {
        id: Text::of(node.id),
        source: Text::of(node.source),
        backend: Text::of(node.backend),
        text: Text::of(node.text),
        inputs: inputs.0,
        input_count: inputs.1,
        outputs: outputs.0,
        output_count: outputs.1,
        #[cfg(not(daedalus_abi_baseline))]
        decl: decl.0,
        #[cfg(not(daedalus_abi_baseline))]
        decl_len: decl.1,
    }
}

#[cfg_attr(daedalus_abi_baseline, allow(unused_variables))]
fn made_c(node: &MadeNode, decl: Vec<u8>) -> NodeC {
    let inputs = hand_over(node.inputs.iter().map(port_c).collect::<Vec<_>>());
    let outputs = hand_over(node.outputs.iter().map(port_c).collect::<Vec<_>>());
    #[cfg(not(daedalus_abi_baseline))]
    let decl = hand_over(decl);
    NodeC {
        id: Text::of(node.id),
        source: Text::of(node.source),
        backend: Text::of(node.backend),
        text: Text::of(""),
        inputs: inputs.0,
        input_count: inputs.1,
        outputs: outputs.0,
        output_count: outputs.1,
        #[cfg(not(daedalus_abi_baseline))]
        decl: decl.0,
        #[cfg(not(daedalus_abi_baseline))]
        decl_len: decl.1,
    }
}

fn port_c(port: &PortDef) -> PortC {
    PortC {
        name: Text::of(port.name),
        key: Text::of(port.key),
        optional: port.optional,
    }
}

/// An entry that holds only why the plugin refused: no tables, nothing to release.
#[allow(unused_variables)]
fn refused(why: &'static str) -> PluginEntry {
    PluginEntry {
        name: Text::EMPTY,
        nodes: core::ptr::null(),
        node_count: 0,
        backends: core::ptr::null(),
        backend_count: 0,
        codecs: core::ptr::null(),
        codec_count: 0,
        produce: None,
        release: None,
        #[cfg(not(daedalus_abi_baseline))]
        refusal: Text {
            ptr: why.as_ptr(),
            len: why.len(),
        },
        #[cfg(not(daedalus_abi_baseline))]
        type_rules: core::ptr::null(),
        #[cfg(not(daedalus_abi_baseline))]
        type_rule_count: 0,
    }
}

/// Gives a vector to the entry as a raw slice. The entry owns it until [`release_entry`] takes it
/// back, so nothing is leaked when the host has finished reading the entry.
fn hand_over<T>(items: Vec<T>) -> (*const T, usize) {
    let slice: *mut [T] = Box::into_raw(items.into_boxed_slice());
    (slice.cast::<T>().cast_const(), slice.len())
}

/// Frees the tables an entry handed over. The host calls it once, after copying every table.
///
/// # Safety
/// `entry` must be the entry [`entry`] wrote, and it must not be used again afterwards.
pub unsafe extern "C" fn release_entry(entry: *const PluginEntry) {
    // SAFETY: the host passes the entry it was given, and reads it before this call only.
    let entry = unsafe { *entry };
    if !entry.nodes.is_null() {
        let nodes = core::ptr::slice_from_raw_parts_mut(entry.nodes.cast_mut(), entry.node_count);
        // SAFETY: `nodes` came from `hand_over` in `entry`, and no one else holds it.
        let nodes = unsafe { Box::from_raw(nodes) };
        for node in nodes.iter() {
            // SAFETY: each node's port lists came from `hand_over` in `node_c`, once each.
            unsafe { free_ports(node.inputs, node.input_count) };
            // SAFETY: as above.
            unsafe { free_ports(node.outputs, node.output_count) };
            #[cfg(not(daedalus_abi_baseline))]
            // SAFETY: the declaration's bytes came from `hand_over` in `node_c` or `made_c`,
            // once each.
            unsafe {
                free_ports(node.decl, node.decl_len)
            };
        }
    }
    if !entry.backends.is_null() {
        let tables =
            core::ptr::slice_from_raw_parts_mut(entry.backends.cast_mut(), entry.backend_count);
        // SAFETY: `tables` came from `hand_over` in `entry`, and no one else holds it.
        drop(unsafe { Box::from_raw(tables) });
    }
    if !entry.codecs.is_null() {
        let codecs =
            core::ptr::slice_from_raw_parts_mut(entry.codecs.cast_mut(), entry.codec_count);
        // SAFETY: `codecs` came from `hand_over` in `entry`, and no one else holds it.
        drop(unsafe { Box::from_raw(codecs) });
    }
    #[cfg(not(daedalus_abi_baseline))]
    if !entry.type_rules.is_null() {
        let rules =
            core::ptr::slice_from_raw_parts_mut(entry.type_rules.cast_mut(), entry.type_rule_count);
        // SAFETY: `rules` came from `hand_over` in `entry`, and no one else holds it. Its keys are
        // the plugin's static text, which nothing here frees, as for the other strings.
        drop(unsafe { Box::from_raw(rules) });
    }
}

/// Frees a list the entry handed over: a node's ports, or its declaration's bytes.
///
/// # Safety
/// `ports` and `count` must describe a list that [`hand_over`] produced, freed only here.
unsafe fn free_ports<T>(ports: *const T, count: usize) {
    if ports.is_null() {
        return;
    }
    let ports = core::ptr::slice_from_raw_parts_mut(ports.cast_mut(), count);
    // SAFETY: as this function's contract says.
    drop(unsafe { Box::from_raw(ports) });
}

/// The index of the node in `def`, and the node, for each node of the region the backend `index`
/// takes.
/// A node of a plugin, of either kind.
enum Body<'a> {
    Run(&'a NodeDef),
    Made(&'a MadeNode),
}

fn body_of<'a>(def: &'a PluginDef, id: &str) -> Option<(&'a str, Body<'a>)> {
    if let Some(node) = def.nodes.iter().find(|node| node.id == id) {
        return Some((node.backend, Body::Run(node)));
    }
    let made = def.made.iter().find(|node| node.id == id)?;
    Some((made.backend, Body::Made(made)))
}

fn taken<'a>(def: &'a PluginDef, index: usize, view: &RegionView) -> Option<Vec<(u32, Body<'a>)>> {
    let backend = def.backends.get(index)?;
    // SAFETY: the host passes a view whose node texts are valid for this call.
    let ids = unsafe { region_nodes(view) };
    let mut taken = Vec::new();
    for (position, id) in ids.iter().enumerate() {
        // SAFETY: as above.
        let id = unsafe { id.as_str() };
        let (serves, node) = body_of(def, id)?;
        if serves != *backend {
            return None;
        }
        taken.push((position as u32, node));
    }
    Some(taken)
}

/// # Safety
/// `view.nodes` must be valid for `view.node_count` texts for the duration of the call.
unsafe fn region_nodes<'a>(view: &RegionView) -> &'a [Text] {
    if view.node_count == 0 || view.nodes.is_null() {
        return &[];
    }
    // SAFETY: the host passes `node_count` texts at `nodes`, valid for the call.
    unsafe { std::slice::from_raw_parts(view.nodes, view.node_count) }
}

/// Makes the bytes for `index` with the plugin's `produce`, and hands them over in a box that
/// `release_bytes` frees. The bytes are not copied.
///
/// # Safety
/// As [`ProduceBytesFn`]: `out` is writable for one `BytesC`.
unsafe extern "C" fn produce_at<P: PluginSpec>(index: u32, out: *mut BytesC) -> Status {
    guard_or(Status::PANIC, || {
        if out.is_null() {
            return Status::from_errno(22);
        }
        let Some(produce) = P::def().ok().and_then(|def| def.produce) else {
            return Status::NOT_SUPPORTED;
        };
        let Some(bytes) = produce(index) else {
            return Status::NOT_SUPPORTED;
        };
        let boxed = Box::new(bytes);
        let made = BytesC {
            ptr: boxed.as_ptr(),
            len: boxed.len(),
            data: Box::into_raw(boxed).cast(),
            release: Some(release_bytes),
        };
        // SAFETY: `out` is writable, as this function's contract says.
        unsafe { out.write(made) };
        Status::OK
    })
}

/// Frees a buffer `produce_at` handed out. The host calls it once, when its last value is dropped.
///
/// # Safety
/// `data` must be the box `produce_at` made, and it must not be freed twice.
unsafe extern "C" fn release_bytes(data: *mut ()) {
    // SAFETY: as this function's contract says.
    drop(unsafe { Box::from_raw(data.cast::<Vec<u8>>()) });
}

/// The four conversion functions for each codec index, in the order to_value, from_value,
/// to_bytes, from_bytes.
fn codec_fns<P: PluginSpec>() -> [[ByteCodecFn; 4]; MAX_CODECS] {
    [
        [
            codec_at::<P, 0, 0>,
            codec_at::<P, 0, 1>,
            codec_at::<P, 0, 2>,
            codec_at::<P, 0, 3>,
        ],
        [
            codec_at::<P, 1, 0>,
            codec_at::<P, 1, 1>,
            codec_at::<P, 1, 2>,
            codec_at::<P, 1, 3>,
        ],
        [
            codec_at::<P, 2, 0>,
            codec_at::<P, 2, 1>,
            codec_at::<P, 2, 2>,
            codec_at::<P, 2, 3>,
        ],
        [
            codec_at::<P, 3, 0>,
            codec_at::<P, 3, 1>,
            codec_at::<P, 3, 2>,
            codec_at::<P, 3, 3>,
        ],
    ]
}

/// Runs conversion `D` of codec `I` over the input bytes, with the buffer pattern of [`ByteCodecFn`].
///
/// # Safety
/// As [`ByteCodecFn`]: the input is valid for `input_len` bytes, `needed` is writable, and `out` is
/// null or valid for `cap` bytes.
unsafe extern "C" fn codec_at<P: PluginSpec, const I: usize, const D: usize>(
    input: *const u8,
    input_len: usize,
    out: *mut u8,
    cap: usize,
    needed: *mut usize,
) -> Status {
    guard_or(Status::PANIC, || {
        if needed.is_null() {
            return Status::from_errno(22);
        }
        let Some(codec) = P::def().ok().and_then(|def| def.codecs.get(I)) else {
            return Status::NOT_SUPPORTED;
        };
        let input: &[u8] = if input.is_null() || input_len == 0 {
            &[]
        } else {
            // SAFETY: the host passes `input_len` readable bytes at `input`, for this call.
            unsafe { std::slice::from_raw_parts(input, input_len) }
        };
        let convert = match D {
            0 => codec.to_value,
            1 => codec.from_value,
            2 => codec.to_bytes,
            _ => codec.from_bytes,
        };
        let Some(value) = convert(input) else {
            return Status::from_errno(22);
        };
        let slot = if out.is_null() {
            None
        } else {
            // SAFETY: the host gives `cap` writable bytes at `out`, for this call.
            Some(unsafe { std::slice::from_raw_parts_mut(out, cap) })
        };
        let written = write_out(&value, slot);
        // SAFETY: `needed` is writable, as this function's contract says.
        unsafe { needed.write(written.needed) };
        written.status
    })
}

fn can_tables<P: PluginSpec>() -> [CanTakeFn; MAX_BACKENDS] {
    [
        can_at::<P, 0>,
        can_at::<P, 1>,
        can_at::<P, 2>,
        can_at::<P, 3>,
        can_at::<P, 4>,
        can_at::<P, 5>,
        can_at::<P, 6>,
        can_at::<P, 7>,
    ]
}

fn compile_tables<P: PluginSpec>() -> [CompileFn; MAX_BACKENDS] {
    [
        compile_at::<P, 0>,
        compile_at::<P, 1>,
        compile_at::<P, 2>,
        compile_at::<P, 3>,
        compile_at::<P, 4>,
        compile_at::<P, 5>,
        compile_at::<P, 6>,
        compile_at::<P, 7>,
    ]
}

/// # Safety
/// As [`CanTakeFn`]: `view` is a valid view, `needed` is writable, and `out` is null or valid for
/// `cap` bytes.
unsafe extern "C" fn can_at<P: PluginSpec, const I: usize>(
    view: *const RegionView,
    out: *mut u8,
    cap: usize,
    needed: *mut usize,
) -> Status {
    guard_or(Status::PANIC, || {
        if view.is_null() || needed.is_null() {
            return Status::from_errno(22);
        }
        // SAFETY: the host passes a valid view for this call.
        let view = unsafe { &*view };
        let Some(taken) = P::def().ok().and_then(|def| taken(def, I, view)) else {
            return Status::NOT_SUPPORTED;
        };
        let mut flags = vec![0u8; view.node_count];
        for (position, _) in &taken {
            flags[*position as usize] = 1;
        }
        let slot = if out.is_null() {
            None
        } else {
            // SAFETY: the host gives `cap` writable bytes at `out`, for this call.
            Some(unsafe { std::slice::from_raw_parts_mut(out, cap) })
        };
        let written = write_out(&flags, slot);
        // SAFETY: `needed` is writable, as this function's contract says.
        unsafe { needed.write(written.needed) };
        written.status
    })
}

/// # Safety
/// As [`CompileFn`]: `view` is a valid view, `needed` is writable, and `out` is null or valid for
/// `cap` entries.
unsafe extern "C" fn compile_at<P: PluginSpec, const I: usize>(
    view: *const RegionView,
    out: *mut UnitOut,
    cap: usize,
    needed: *mut usize,
) -> Status {
    guard_or(Status::PANIC, || {
        if view.is_null() || needed.is_null() {
            return Status::from_errno(22);
        }
        // SAFETY: the host passes a valid view for this call.
        let view = unsafe { &*view };
        let Some(taken) = P::def().ok().and_then(|def| taken(def, I, view)) else {
            return Status::NOT_SUPPORTED;
        };
        // SAFETY: `needed` is writable, as this function's contract says.
        unsafe { needed.write(taken.len()) };
        if out.is_null() {
            return Status::OK;
        }
        if cap < taken.len() {
            return Status::BUFFER_TOO_SMALL;
        }
        // Every step is built before any is written, so a node that can't be built leaves
        // the host's entries as they were.
        // SAFETY: the host's view is valid for this call, its constants and edges with it.
        let (consts, edges) = unsafe { (view.consts(), view.edges()) };
        let mut steps = Vec::with_capacity(taken.len());
        let decoded = core::cell::RefCell::new(Vec::new());
        let patches = core::cell::RefCell::new(Vec::new());
        for (position, node) in taken {
            let step = match node {
                Body::Run(node) => Step::boxed(NodeStep {
                    run: node.run,
                    node: position,
                }),
                Body::Made(made) => {
                    let mine: Vec<(&str, &[u8])> = consts
                        .iter()
                        .filter(|c| c.node == position)
                        // SAFETY: each constant's port and bytes are valid for this call.
                        .map(|c| unsafe { (c.port.as_str(), const_value(c)) })
                        .collect();
                    let inner_inputs: Vec<u16> = edges
                        .iter()
                        .filter(|edge| edge.to_node == position)
                        .map(|edge| edge.to_port)
                        .collect();
                    let mut inner_outputs: Vec<u16> = edges
                        .iter()
                        .filter(|edge| edge.from_node == position)
                        .map(|edge| edge.from_port)
                        .collect();
                    inner_outputs.sort_unstable();
                    inner_outputs.dedup();
                    let ask = Ask {
                        position,
                        consts: &mine,
                        inner_inputs: &inner_inputs,
                        inner_outputs: &inner_outputs,
                        decoded: &decoded,
                        patches: &patches,
                    };
                    match (made.make)(made.data, &ask) {
                        Ok(step) => step,
                        Err(why) => {
                            for (_, step) in steps {
                                Step::discard(step);
                            }
                            // SAFETY: the view's room for words is the host's, valid for the call.
                            unsafe { view.refuse(&why) };
                            return Status::NOT_SUPPORTED;
                        }
                    }
                }
            };
            steps.push((position, step));
        }
        for (slot, (position, step)) in steps.into_iter().enumerate() {
            // SAFETY: `slot` is below `cap`, the writable entries the host gave.
            unsafe {
                out.add(slot).write(UnitOut {
                    step,
                    node: position,
                    reserved: 0,
                })
            };
        }
        let decoded = decoded.into_inner();
        let text = |words: &str| Text {
            ptr: words.as_ptr(),
            len: words.len(),
        };
        let said: Vec<DecodeC> = decoded
            .iter()
            .map(|(node, port, ty, reason)| DecodeC {
                node: *node,
                port: u32::from(*port),
                ty: text(ty),
                reason: text(reason),
            })
            .collect();
        // SAFETY: the view's room for decodes is the host's, valid for the call, and the texts
        // live until this function returns.
        unsafe { view.report_decodes(&said) };
        // Last, once nothing can refuse: a `PatchC` handed over is the host's to release.
        // SAFETY: the view's room for it is the host's, valid for the call.
        unsafe { crate::patch::hand_over(view, patches.into_inner()) };
        Status::OK
    })
}

/// The bytes of a constant the host gave.
///
/// # Safety
/// `one.value` must be valid for `one.len` bytes for `'a`.
unsafe fn const_value<'a>(one: &ConstC) -> &'a [u8] {
    if one.value.is_null() || one.len == 0 {
        return &[];
    }
    // SAFETY: the caller promises `len` valid bytes at `value` for `'a`.
    unsafe { core::slice::from_raw_parts(one.value, one.len) }
}
