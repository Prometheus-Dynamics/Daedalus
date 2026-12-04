//! A plugin the loader's foreign-value tests open. Its port type `fixture.handle` holds values
//! owned through a `fixture:probe` handle.
//!
//! - `foreign.read` views its input as `fixture:probe`, faults with the mismatch's words when the
//!   handle is another interface, and otherwise hands the input on by reference.
//! - `foreign.make` makes a handle the plugin owns, for its output: its functions and its
//!   interface's text are in this library, so the host has to keep the library while it holds it.
//! - `foreign.bad_owner` writes the owner word its input names, a full cell with nothing behind
//!   it: one no host knows, or one whose value only the plugin's build could hold.
//!   `foreign.unwritten` marks an output as a foreign handle it never wrote. Both are faults, named.
//!
//! Built with `--cfg daedalus_abi_baseline`, it is a plugin made before foreign cells: its
//! `StepCx` has no room for them.

use std::ffi::c_void;
use std::sync::{Arc, OnceLock};

use daedalus_abi::{
    ForeignHandle, Slot, SlotState, Slots, StepCx, StepEnd, foreign_interface, input_foreign,
    output_foreign, provide_foreign,
};
use daedalus_loader::export::{NodeDef, PluginDef, PortDef};

foreign_interface! {
    pub interface Probe("fixture:probe", version = 1);
    pub struct ProbeTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

/// The tag the handles this plugin makes answer with.
const MADE_TAG: u32 = 5;
/// The tag `foreign.read` hands on.
const READ_TAG: u32 = 77;

/// What the plugin owns behind a handle it made.
struct Made;

extern "C" fn made_tag(_: *const c_void) -> u32 {
    MADE_TAG
}

static MADE_TABLE: ProbeTable = ProbeTable { tag: made_tag };
provide_foreign!(Made: Probe = &MADE_TABLE);

fn read(slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    let Some(input) = slots.cell(0).map(|cell| *cell) else {
        return StepEnd::Fault;
    };
    let Some(handle) = input_foreign(&input) else {
        cx.fault(
            None,
            "foreign.read was given a value with no foreign handle",
        );
        return StepEnd::Fault;
    };
    let view = match handle.view::<Probe>() {
        Ok(view) => view,
        Err(mismatch) => {
            let reason = mismatch.to_string();
            cx.fault(None, &reason);
            return StepEnd::Fault;
        }
    };
    if (view.vtable().tag)(view.data()) != READ_TAG {
        cx.fault(None, "foreign.read was given a handle with another tag");
        return StepEnd::Fault;
    }
    match slots.cell(1) {
        Some(output) => {
            daedalus_abi::forward(output, 0);
            StepEnd::Done
        }
        None => StepEnd::Fault,
    }
}

fn make(slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    let handle = ForeignHandle::from_arc::<Made, Probe>(Arc::new(Made));
    let Some(output) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    match output_foreign(cx, output, 0, handle) {
        Ok(()) => StepEnd::Done,
        Err(_handle) => {
            cx.fault(None, "foreign.make was given no room for its handle");
            StepEnd::Fault
        }
    }
}

/// Makes a `CopyRule::Refused` foreign handle backed by one shared `Arc<Made>`, so steady-state
/// ticks perform zero heap allocations and hand out the exact same underlying object pointer.
fn make_refused(slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    static SHARED: OnceLock<Arc<Made>> = OnceLock::new();
    let shared = SHARED.get_or_init(|| Arc::new(Made));
    let handle = ForeignHandle::from_arc::<Made, Probe>(Arc::clone(shared));
    let Some(output) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    match output_foreign(cx, output, 0, handle) {
        Ok(()) => StepEnd::Done,
        Err(_handle) => {
            cx.fault(
                None,
                "foreign.make_refused was given no room for its handle",
            );
            StepEnd::Fault
        }
    }
}

/// Reads a `CopyRule::Refused` foreign handle (`fixture:probe` v1) and forwards it by reference.
fn read_refused(slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    let Some(input) = slots.cell(0).map(|cell| *cell) else {
        return StepEnd::Fault;
    };
    let Some(handle) = input_foreign(&input) else {
        cx.fault(
            None,
            "foreign.read_refused was given a value with no foreign handle",
        );
        return StepEnd::Fault;
    };
    let view = match handle.view::<Probe>() {
        Ok(view) => view,
        Err(mismatch) => {
            let reason = mismatch.to_string();
            cx.fault(None, &reason);
            return StepEnd::Fault;
        }
    };
    if (view.vtable().tag)(view.data()) != MADE_TAG {
        cx.fault(None, "foreign.read_refused was given an unexpected tag");
        return StepEnd::Fault;
    }
    match slots.cell(1) {
        Some(output) => {
            daedalus_abi::forward(output, 0);
            StepEnd::Done
        }
        None => StepEnd::Fault,
    }
}

fn bad_owner(slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
    let Some(word) = slots
        .cell(0)
        .and_then(|cell| cell.bytes()?.first_chunk::<4>().copied())
    else {
        return StepEnd::Fault;
    };
    let Some(output) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    *output = Slot {
        state: SlotState::Full as u32,
        owner: u32::from_le_bytes(word),
        ..Slot::EMPTY
    };
    StepEnd::Done
}

fn unwritten(slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
    let Some(output) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    *output = Slot {
        state: SlotState::Full as u32,
        owner: daedalus_abi::OWNER_FOREIGN,
        reserved: daedalus_abi::FOREIGN_PENDING,
        len: 5,
        ..Slot::EMPTY
    };
    StepEnd::Done
}

static HANDLE: [PortDef; 1] = [PortDef {
    name: "in",
    key: "fixture.handle",
    optional: false,
    copy_refused: false,
}];
static HANDLE_OUT: [PortDef; 1] = [PortDef {
    name: "out",
    key: "fixture.handle",
    optional: false,
    copy_refused: false,
}];
static REFUSED_HANDLE: [PortDef; 1] = [PortDef {
    name: "in",
    key: "fixture.refused_handle",
    optional: false,
    copy_refused: true,
}];
static REFUSED_HANDLE_OUT: [PortDef; 1] = [PortDef {
    name: "out",
    key: "fixture.refused_handle",
    optional: false,
    copy_refused: true,
}];
static NUMBER: [PortDef; 1] = [PortDef {
    name: "in",
    key: "u32",
    optional: false,
    copy_refused: false,
}];
static NUMBER_OUT: [PortDef; 1] = [PortDef {
    name: "out",
    key: "u32",
    optional: false,
    copy_refused: false,
}];

const fn node(
    id: &'static str,
    inputs: &'static [PortDef],
    outputs: &'static [PortDef],
    run: fn(&mut Slots, &mut StepCx) -> StepEnd,
) -> NodeDef {
    NodeDef {
        id,
        source: "dylib-foreign-fixture",
        backend: "foreign.cpu",
        text: id,
        inputs,
        outputs,
        run,
    }
}

static NODES: [NodeDef; 6] = [
    node("foreign.read", &HANDLE, &HANDLE_OUT, read),
    node("foreign.make", &NUMBER, &HANDLE_OUT, make),
    node("foreign.bad_owner", &NUMBER, &NUMBER_OUT, bad_owner),
    node("foreign.unwritten", &NUMBER, &HANDLE_OUT, unwritten),
    node(
        "foreign.make_refused",
        &NUMBER,
        &REFUSED_HANDLE_OUT,
        make_refused,
    ),
    node(
        "foreign.read_refused",
        &REFUSED_HANDLE,
        &REFUSED_HANDLE_OUT,
        read_refused,
    ),
];

static DEF: PluginDef = PluginDef {
    name: "dylib-foreign-fixture",
    backends: &["foreign.cpu"],
    nodes: &NODES,
    made: &[],
    codecs: &[],
    produce: None,
    foreign_types: &["fixture.handle", "fixture.refused_handle"],
};

/// The plugin, or, when the process that loads it says so, a plugin that can't declare a node:
/// what a host gets from one is its words, not an abort.
struct Spec;

impl daedalus_loader::export::PluginSpec for Spec {
    fn def() -> Result<&'static PluginDef, &'static str> {
        if std::env::var_os("DAEDALUS_FIXTURE_REFUSES").is_some() {
            return Err(
                "node `foreign.keyless` can't be exported: its input `a` has a type \
                        with no key of its own",
            );
        }
        Ok(&DEF)
    }
}

daedalus_loader::export_plugin_spec!(Spec);
