//! Runtime `OwnedStep` implementations for the seven built-in nodes.

use std::string::String;
use std::sync::Arc;
use std::time::Duration;

use daedalus_abi::{OwnedStep, SlotState, Slots, StepCx, StepEnd};
use daedalus_graph::Lit;
use daedalus_runner::{Forward, INLINE_BYTES, InlineCell, hand_on, put_shared, write_inline};
use daedalus_types::{SpaceIndex, TypeExpr, TypeIndex};

use super::json::{CompareOp, compare_values, is_wire_none, read_bool_slot, value_to_json};
use crate::channel_bus::TopicSlot;
use crate::listen::WireCodecs;

/// Resolves a readable type name from `types[type_index]`.
fn type_name_of(types: &[TypeExpr], type_index: u32) -> String {
    match types.get(type_index as usize) {
        Some(expr) => crate::load::type_text(expr),
        None => String::from("unknown"),
    }
}

fn forward_cell(slots: &mut Slots, input_count: usize, in_idx: usize, out_idx: usize) {
    let slice = slots.as_mut_slice();
    if in_idx >= input_count || input_count + out_idx >= slice.len() {
        return;
    }
    let (inputs, outputs) = slice.split_at_mut(input_count);
    hand_on(&mut inputs[in_idx], &mut outputs[out_idx]);
}

/// `daedalus:pipeline.publish` / topic publish — inputs: `[value, ...]`, outputs: `[out]`.
pub(crate) struct PublishStep {
    pub slot: Arc<TopicSlot>,
    pub graph: String,
    pub channel: String,
    pub types: Arc<[TypeExpr]>,
    /// Cached `(type_index, type_name, parsed_expr)` populated once on the first tick so
    /// steady-state publishes allocate zero `String`s and clone zero `TypeExpr`s.
    pub cached_type: Option<(u32, String, Option<TypeExpr>)>,
    pub input_count: usize,
}

impl OwnedStep for PublishStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(input) = slots.cell(0) else {
            return StepEnd::Skipped;
        };
        if input.state != SlotState::Full as u32 {
            return StepEnd::Skipped;
        }
        let type_index = input.type_index;
        let needs_refresh = self
            .cached_type
            .as_ref()
            .is_none_or(|(cached_idx, _, _)| *cached_idx != type_index);
        if needs_refresh {
            let parsed_expr = self.types.get(type_index as usize).cloned();
            let type_name = type_name_of(&self.types, type_index);
            self.cached_type = Some((type_index, type_name, parsed_expr));
        }
        if let Some(captured) = Forward::capture_slot(input) {
            let (_, type_name, parsed_expr) = self
                .cached_type
                .as_ref()
                .expect("cached_type initialized above");
            self.slot.publish_fast(
                &self.graph,
                &self.channel,
                type_name,
                type_name,
                parsed_expr.as_ref(),
                None,
                captured,
            );
        }
        forward_cell(slots, self.input_count, 0, 0);
        StepEnd::Done
    }
}

/// `daedalus:pipeline.subscribe` / topic subscribe — outputs: `[value, available, age_ms]`.
pub(crate) struct SubscribeStep {
    pub slot: Arc<TopicSlot>,
    pub max_age_ms: u32,
    pub wait_ms: u32,
    pub last_seq: u64,
    pub input_count: usize,
    pub out_value_inline: InlineCell,
    pub out_avail_inline: InlineCell,
    pub out_age_inline: InlineCell,
}

impl OwnedStep for SubscribeStep {
    fn run(&mut self, slots: &mut Slots, cx: &mut StepCx) -> StepEnd {
        let out_base = self.input_count;
        if self.wait_ms > 0 {
            let Some(reading) = self.slot.wait_for_fresh(
                self.last_seq,
                self.max_age_ms,
                Duration::from_millis(u64::from(self.wait_ms)),
                || cx.cancelled(),
            ) else {
                return StepEnd::Skipped;
            };
            self.last_seq = reading.seq;
            if let Some(out_val) = slots.cell(out_base) {
                reading
                    .value
                    .write_to_slot(out_val, &mut self.out_value_inline);
            }
            if let Some(out_avail) = slots.cell(out_base + 1) {
                let flag = 1u8;
                write_inline(&flag, &mut self.out_avail_inline, out_avail);
            }
            if let Some(out_age) = slots.cell(out_base + 2) {
                write_inline(&reading.age_ms, &mut self.out_age_inline, out_age);
            }
            return StepEnd::Done;
        }
        let reading = self.slot.read_fast();
        let (fresh, age_ms) = match &reading {
            Some(r) => (r.age_ms <= f64::from(self.max_age_ms), r.age_ms),
            None => (false, -1.0),
        };
        if fresh {
            if let (Some(r), Some(out_val)) = (&reading, slots.cell(out_base)) {
                r.value.write_to_slot(out_val, &mut self.out_value_inline);
            }
        } else {
            let has_fallback = slots
                .cell(0)
                .is_some_and(|c| c.state == SlotState::Full as u32);
            if has_fallback {
                forward_cell(slots, self.input_count, 0, 0);
            }
        }
        if let Some(out_avail) = slots.cell(out_base + 1) {
            let flag = u8::from(fresh);
            write_inline(&flag, &mut self.out_avail_inline, out_avail);
        }
        if let Some(out_age) = slots.cell(out_base + 2) {
            write_inline(&age_ms, &mut self.out_age_inline, out_age);
        }
        StepEnd::Done
    }
}

/// `daedalus:data.to_json` — inputs: `[value, pretty]`, outputs: `[json]`.
pub(crate) struct ToJsonStep {
    pub pretty: bool,
    pub types: Arc<[TypeExpr]>,
    pub codecs: Arc<WireCodecs>,
    pub input_count: usize,
}

impl OwnedStep for ToJsonStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(input) = slots.cell(0) else {
            return StepEnd::Skipped;
        };
        let Some(captured) = Forward::capture_slot(input) else {
            return StepEnd::Skipped;
        };
        let Some(value) = captured.to_value() else {
            return StepEnd::Skipped;
        };
        let expr = self.types.get(input.type_index as usize);
        let json_val = value_to_json(&value, expr, &self.codecs);
        let text = if self.pretty {
            serde_json::to_string_pretty(&json_val)
        } else {
            serde_json::to_string(&json_val)
        }
        .unwrap_or_else(|_| String::from("null"));
        if let Some(out) = slots.cell(self.input_count) {
            put_shared(
                out,
                TypeIndex(0),
                SpaceIndex(0),
                Arc::from(text.into_bytes()),
            );
        }
        StepEnd::Done
    }
}

/// `daedalus:logic.switch` — inputs: `[cond, when_true, when_false]`, outputs: `[out]`.
pub(crate) struct SwitchStep {
    pub input_count: usize,
}

impl OwnedStep for SwitchStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let Some(cond) = slots.cell(0).and_then(|c| read_bool_slot(c)) else {
            return StepEnd::Skipped;
        };
        let chosen = if cond { 1usize } else { 2usize };
        let present = slots
            .cell(chosen)
            .is_some_and(|c| c.state == SlotState::Full as u32);
        if !present {
            return StepEnd::Skipped;
        }
        forward_cell(slots, self.input_count, chosen, 0);
        StepEnd::Done
    }
}

/// `daedalus:logic.gate` — inputs: `[value, allow]`, outputs: `[out]`.
pub(crate) struct GateStep {
    pub input_count: usize,
}

impl OwnedStep for GateStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let has_val = slots
            .cell(0)
            .is_some_and(|c| c.state == SlotState::Full as u32);
        let allow = slots
            .cell(1)
            .and_then(|c| read_bool_slot(c))
            .unwrap_or(false);
        if !has_val || !allow {
            return StepEnd::Skipped;
        }
        forward_cell(slots, self.input_count, 0, 0);
        StepEnd::Done
    }
}

/// `daedalus:logic.coalesce` — inputs: `[primary, fallback]`, outputs: `[out, used_primary]`.
pub(crate) struct CoalesceStep {
    pub types: Arc<[TypeExpr]>,
    pub codecs: Arc<WireCodecs>,
    pub input_count: usize,
    pub out_flag_inline: InlineCell,
}

impl OwnedStep for CoalesceStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let primary_valid = slots.cell(0).is_some_and(|c| {
            if c.state != SlotState::Full as u32 {
                return false;
            }
            let Some(captured) = Forward::capture_slot(c) else {
                return false;
            };
            let Some(value) = captured.to_value() else {
                return false;
            };
            let expr = self.types.get(c.type_index as usize);
            !is_wire_none(&value, expr, &self.codecs)
        });
        let fallback_valid = slots
            .cell(1)
            .is_some_and(|c| c.state == SlotState::Full as u32);
        let (chosen, used_primary) = if primary_valid {
            (0usize, true)
        } else if fallback_valid {
            (1usize, false)
        } else {
            return StepEnd::Skipped;
        };
        forward_cell(slots, self.input_count, chosen, 0);
        if let Some(out_flag) = slots.cell(self.input_count + 1) {
            let byte = u8::from(used_primary);
            write_inline(&byte, &mut self.out_flag_inline, out_flag);
        }
        StepEnd::Done
    }
}

/// `daedalus:logic.compare` — inputs: `[a, b, op(const)]`, outputs: `[out]`.
pub(crate) struct CompareStep {
    pub op: CompareOp,
    pub const_a: Option<Lit>,
    pub const_b: Option<Lit>,
    pub types: Arc<[TypeExpr]>,
    pub codecs: Arc<WireCodecs>,
    pub input_count: usize,
    pub out_inline: InlineCell,
}

impl OwnedStep for CompareStep {
    fn run(&mut self, slots: &mut Slots, _cx: &mut StepCx) -> StepEnd {
        let (a_val, b_val, type_index) = {
            let slice = slots.as_mut_slice();
            let a_cell = slice.first();
            let b_cell = slice.get(1);
            let a_val = a_cell
                .and_then(Forward::capture_slot)
                .and_then(|f| f.to_value());
            let b_val = b_cell
                .and_then(Forward::capture_slot)
                .and_then(|f| f.to_value());
            let type_index = a_cell
                .filter(|c| c.state == SlotState::Full as u32)
                .or_else(|| b_cell.filter(|c| c.state == SlotState::Full as u32))
                .map(|c| c.type_index);
            (a_val, b_val, type_index)
        };
        let expr = type_index.and_then(|idx| self.types.get(idx as usize));
        let Some(result) = compare_values(
            a_val.as_ref(),
            self.const_a.as_ref(),
            b_val.as_ref(),
            self.const_b.as_ref(),
            expr,
            &self.codecs,
            self.op,
        ) else {
            return StepEnd::Skipped;
        };
        if let Some(out) = slots.cell(self.input_count) {
            let byte = u8::from(result);
            write_inline(&byte, &mut self.out_inline, out);
        }
        StepEnd::Done
    }
}

pub(crate) const ZERO_INLINE: InlineCell = [0u8; INLINE_BYTES];
