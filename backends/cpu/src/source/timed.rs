//! Opt-in stage-timed source backend emitting `STAGE_COUNT`, `step_timed`, and `tick_at_timed`
//! alongside the standard zero-overhead `tick` / `tick_at` methods.

use alloc::format;
use alloc::vec;
use alloc::vec::Vec;

use daedalus_backend::{
    Backend, CompileCx, Compiled, GeneratedCode, MemorySpace, NodeRef, Offer, Refusal, Region,
    Transfer, UnitInfo,
};

use super::emit::{CHIP, SourceBackend};
use crate::backend::{BACKEND_ID, CpuBackend};

pub(super) fn timed_header(out: &mut alloc::string::String) {
    use core::fmt::Write as _;
    let _ = writeln!(
        out,
        "\n    /// Runs every node once at time zero while recording per-node durations into `budget`.\n    pub fn step_timed(\n        &mut self,\n        clock: &impl {CHIP}::StageClock,\n        budget: &mut {CHIP}::PipelineBudget<STAGE_COUNT>,\n    ) -> Result<{CHIP}::BudgetStatus, {CHIP}::ChipError> {{\n        self.tick_at_timed(0, clock, budget)\n    }}\n\n    /// Runs every node once at `now_ns` while recording per-node durations into `budget`.\n    pub fn tick_at_timed(\n        &mut self,\n        now_ns: u64,\n        clock: &impl {CHIP}::StageClock,\n        budget: &mut {CHIP}::PipelineBudget<STAGE_COUNT>,\n    ) -> Result<{CHIP}::BudgetStatus, {CHIP}::ChipError> {{\n        let __frame_start = {CHIP}::StageClock::now_us(clock);"
    );
}

pub(super) fn timed_footer(out: &mut alloc::string::String) {
    use core::fmt::Write as _;
    let _ = writeln!(
        out,
        "        Ok(budget.finish_frame_with({CHIP}::StageClock::now_us(clock).wrapping_sub(__frame_start)))\n    }}"
    );
}

pub(super) fn timed_stage_start(out: &mut alloc::string::String) {
    use core::fmt::Write as _;
    let _ = writeln!(
        out,
        "            let __stage_start = {CHIP}::StageClock::now_us(clock);"
    );
}

pub(super) fn timed_stage_end(out: &mut alloc::string::String, step: usize) {
    use core::fmt::Write as _;
    let _ = writeln!(
        out,
        "            budget.record_stage({step}, {CHIP}::StageClock::now_us(clock).wrapping_sub(__stage_start));"
    );
}

/// Wrapper around [`SourceBackend`] that also emits `STAGE_COUNT`, `step_timed`, and
/// `tick_at_timed` instrumented against [`crate::chip::StageClock`] and
/// [`crate::chip::PipelineBudget`].
///
/// Unused timed methods are stripped by LTO/dead-code elimination on bare-metal targets (0 B
/// overhead when unused), and [`SourceBackend`] without `.timed()` remains byte-for-byte
/// unchanged.
#[derive(Clone, Copy, Debug)]
pub struct TimedSourceBackend {
    pub(super) inner: SourceBackend,
}

impl Backend for TimedSourceBackend {
    fn id(&self) -> &str {
        BACKEND_ID
    }

    fn memory(&self) -> Vec<MemorySpace> {
        CpuBackend.memory()
    }

    fn transfers(&self) -> Vec<Transfer> {
        Vec::new()
    }

    fn can_take(&self, offer: &Offer<'_>) -> Vec<NodeRef> {
        CpuBackend.can_take(offer)
    }

    fn compile(&self, region: &Region<'_>, cx: &CompileCx<'_>) -> Result<Compiled, Refusal> {
        let text = self.inner.generate_with(region, cx, true)?;
        Ok(Compiled::Source {
            code: GeneratedCode {
                file: format!("{}.rs", self.inner.name.to_lowercase()),
                text,
            },
            units: vec![UnitInfo {
                covers: region.nodes.to_vec(),
                reads: region.inputs.to_vec(),
                writes: region.outputs.to_vec(),
                absorbed: Vec::new(),
                may_pend: false,
                decodes: Vec::new(),
                ..Default::default()
            }],
        })
    }
}
