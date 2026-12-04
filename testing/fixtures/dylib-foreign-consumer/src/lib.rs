//! A second independent `cdylib` plugin that consumes a `CopyRule::Refused` foreign handle
//! (`fixture.refused_handle`, `fixture:probe` v1) produced by another plugin, with zero Rust
//! dependency on the producer crate.

#![forbid(unsafe_code)]

use std::cell::RefCell;
use std::ffi::c_void;

use daedalus_abi::{Slot, SlotState, Slots, StepCx, StepEnd, foreign_interface, input_foreign};
use daedalus_loader::export::{NodeDef, PluginDef, PortDef};

foreign_interface! {
    pub interface Probe("fixture:probe", version = 1);
    pub struct ProbeTable {
        pub tag: extern "C" fn(*const c_void) -> u32,
    }
}

thread_local! {
    static OUT: RefCell<[u8; 4]> = const { RefCell::new([0; 4]) };
}

/// Views its `fixture.refused_handle` input in place, calls `ProbeTable::tag`, and writes
/// `(tag << 24) | (data_ptr & 0x00ff_ffff)` to its `u32` output cell with zero copies and zero
/// heap allocations.
fn read_refused_tag(slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
    let Some(input) = slots.cell(0).map(|cell| *cell) else {
        return StepEnd::Fault;
    };
    let Some(handle) = input_foreign(&input) else {
        cx.fault(
            None,
            "foreign_consumer.read_refused was given a value with no foreign handle",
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
    let tag = (view.vtable().tag)(view.data());
    let ptr_lo = (view.data() as usize as u32) & 0x00ff_ffff;
    let encoded = (tag << 24) | ptr_lo;
    let Some(output) = slots.cell(1) else {
        return StepEnd::Fault;
    };
    OUT.with(|buf| {
        let mut bytes = buf.borrow_mut();
        *bytes = encoded.to_le_bytes();
        *output = Slot {
            state: SlotState::Full as u32,
            data: bytes.as_mut_ptr(),
            len: 4,
            cap: 4,
            ..Slot::EMPTY
        };
    });
    StepEnd::Done
}

static REFUSED_IN: [PortDef; 1] = [PortDef {
    name: "in",
    key: "fixture.refused_handle",
    optional: false,
    copy_refused: true,
}];

static NUMBER_OUT: [PortDef; 1] = [PortDef {
    name: "out",
    key: "u32",
    optional: false,
    copy_refused: false,
}];

static NODES: [NodeDef; 1] = [NodeDef {
    id: "foreign_consumer.read_refused",
    source: "dylib-foreign-consumer-fixture",
    backend: "foreign_consumer.cpu",
    text: "foreign_consumer.read_refused",
    inputs: &REFUSED_IN,
    outputs: &NUMBER_OUT,
    run: read_refused_tag,
}];

daedalus_loader::export_plugin!(PluginDef {
    name: "dylib-foreign-consumer-fixture",
    backends: &["foreign_consumer.cpu"],
    nodes: &NODES,
    made: &[],
    codecs: &[],
    produce: None,
    foreign_types: &["fixture.refused_handle"],
});
