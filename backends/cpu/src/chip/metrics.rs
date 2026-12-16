//! Zero-alloc integer microsecond stage metrics and frame-budget tracking for bare-metal
//! pipelines, with a compact deterministic little-endian binary wire codec.

#[cfg(feature = "alloc")]
use alloc::vec::Vec;

use super::stats::ratio_to_permille;
use super::wire::{
    Reader, SliceWriter, TAG_PIPELINE_BUDGET, TAG_STAGE_METRICS, WIRE_VERSION, WireError, Write,
};

/// Maximum allowed EMA right-shift (`alpha = 1 / 2^shift`).
const MAX_EMA_SHIFT: u8 = 15;

/// Fixed-width little-endian size of one [`StageStat`] on the wire (`5 * u32`).
pub const STAGE_STAT_WIRE_LEN: usize = 20;

/// Integer microsecond timing summary for one pipeline stage or whole frame.
///
/// Uses pure 32-bit unsigned integer EMA arithmetic (no floats, no division helpers).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StageStat {
    /// Most recent sample in microseconds.
    pub last_us: u32,
    /// Minimum observed sample in microseconds (`0` before the first sample).
    pub min_us: u32,
    /// Maximum observed sample in microseconds.
    pub max_us: u32,
    /// Integer exponential moving average in microseconds (primed to the first sample).
    pub ema_us: u32,
    /// Number of recorded samples (saturates at `u32::MAX`).
    pub count: u32,
}

impl StageStat {
    /// An empty stage statistic with zero samples.
    pub const EMPTY: Self = Self {
        last_us: 0,
        min_us: 0,
        max_us: 0,
        ema_us: 0,
        count: 0,
    };

    /// Records one duration sample in microseconds using smoothing factor `1 / 2^ema_shift`.
    #[inline]
    pub fn record(&mut self, duration_us: u32, ema_shift: u8) {
        let shift = if ema_shift > MAX_EMA_SHIFT {
            MAX_EMA_SHIFT
        } else {
            ema_shift
        };
        self.last_us = duration_us;
        if self.count == 0 {
            self.min_us = duration_us;
            self.max_us = duration_us;
            self.ema_us = duration_us;
            self.count = 1;
            return;
        }
        if duration_us < self.min_us {
            self.min_us = duration_us;
        }
        if duration_us > self.max_us {
            self.max_us = duration_us;
        }
        if duration_us > self.ema_us {
            let step = ((duration_us - self.ema_us) >> shift).max(1);
            self.ema_us = self.ema_us.saturating_add(step);
        } else if duration_us < self.ema_us {
            let step = ((self.ema_us - duration_us) >> shift).max(1);
            self.ema_us = self.ema_us.saturating_sub(step);
        }
        self.count = self.count.saturating_add(1);
    }

    /// Writes this stat as 20 deterministic little-endian bytes.
    pub fn encode(&self, out: &mut impl Write) {
        out.u32_le(self.last_us);
        out.u32_le(self.min_us);
        out.u32_le(self.max_us);
        out.u32_le(self.ema_us);
        out.u32_le(self.count);
    }

    /// Reads 20 deterministic little-endian bytes into a [`StageStat`].
    pub fn decode_from(reader: &mut Reader<'_>) -> Result<Self, WireError> {
        Ok(Self {
            last_us: reader.u32_le()?,
            min_us: reader.u32_le()?,
            max_us: reader.u32_le()?,
            ema_us: reader.u32_le()?,
            count: reader.u32_le()?,
        })
    }
}

/// Fixed-size, heap-free per-stage microsecond timing metrics for an `N`-stage pipeline.
///
/// Constructible in a `const` / `static` with [`Self::new`], uses pure 32-bit integer arithmetic,
/// and encodes deterministically to `4 + 20 * N` little-endian bytes via [`Self::encode`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageMetrics<const N: usize> {
    ema_shift: u8,
    stages: [StageStat; N],
}

impl<const N: usize> Default for StageMetrics<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> StageMetrics<N> {
    /// Default EMA shift (`3` -> `alpha = 1/8`).
    pub const DEFAULT_EMA_SHIFT: u8 = 3;
    /// Exact little-endian wire size in bytes (`4`-byte header + `20` bytes per stage).
    pub const WIRE_LEN: usize = 4 + N * STAGE_STAT_WIRE_LEN;

    /// Creates empty metrics with [`Self::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(Self::DEFAULT_EMA_SHIFT)
    }

    /// Creates empty metrics with a custom EMA shift (`0..=15`; values above `15` clamp to `15`).
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        let shift = if ema_shift > MAX_EMA_SHIFT {
            MAX_EMA_SHIFT
        } else {
            ema_shift
        };
        Self {
            ema_shift: shift,
            stages: [StageStat::EMPTY; N],
        }
    }

    pub const fn ema_shift(&self) -> u8 {
        self.ema_shift
    }

    pub const fn len(&self) -> usize {
        N
    }

    pub const fn is_empty(&self) -> bool {
        N == 0
    }

    /// Records `duration_us` for `stage`. Returns `false` if `stage >= N`.
    #[inline]
    pub fn record(&mut self, stage: usize, duration_us: u32) -> bool {
        let Some(slot) = self.stages.get_mut(stage) else {
            return false;
        };
        slot.record(duration_us, self.ema_shift);
        true
    }

    /// Records all `N` stage durations in order.
    #[inline]
    pub fn record_all(&mut self, durations_us: &[u32; N]) {
        for (slot, &duration_us) in self.stages.iter_mut().zip(durations_us.iter()) {
            slot.record(duration_us, self.ema_shift);
        }
    }

    pub fn stage(&self, stage: usize) -> Option<&StageStat> {
        self.stages.get(stage)
    }

    pub const fn stages(&self) -> &[StageStat; N] {
        &self.stages
    }

    /// Clears all stage statistics while keeping `ema_shift`.
    pub fn reset(&mut self) {
        self.stages = [StageStat::EMPTY; N];
    }

    /// Saturating sum of `last_us` across all stages.
    pub fn total_last_us(&self) -> u32 {
        let mut total = 0u32;
        for s in &self.stages {
            total = total.saturating_add(s.last_us);
        }
        total
    }

    /// Saturating sum of `ema_us` across all stages.
    pub fn total_ema_us(&self) -> u32 {
        let mut total = 0u32;
        for s in &self.stages {
            total = total.saturating_add(s.ema_us);
        }
        total
    }

    /// Returns `(stage_index, ema_us)` for the slowest stage by EMA, or `None` if no stage ran.
    pub fn bottleneck(&self) -> Option<(usize, u32)> {
        let mut best: Option<(usize, u32)> = None;
        for (idx, s) in self.stages.iter().enumerate() {
            if s.count == 0 {
                continue;
            }
            if best.is_none_or(|(_, ema)| s.ema_us > ema) {
                best = Some((idx, s.ema_us));
            }
        }
        best
    }

    /// Computes each stage's smoothed (`ema_us`) share of [`Self::total_ema_us`] in integer
    /// permille (`0..=1000`, zero floats, zero 64-bit division), ready for stacked-bar widgets.
    pub fn stage_shares_permille(&self) -> [u16; N] {
        self.stage_shares_of_permille(self.total_ema_us())
    }

    /// Computes each stage's smoothed (`ema_us`) share relative to an explicit denominator
    /// `denom_us` (e.g. a frame period budget `target_us`) in permille (`0..=1000` per stage,
    /// zero floats, zero 64-bit division). Returns all zeros when `denom_us == 0`.
    pub fn stage_shares_of_permille(&self, denom_us: u32) -> [u16; N] {
        let mut shares = [0u16; N];
        if denom_us == 0 {
            return shares;
        }
        for (slot, s) in shares.iter_mut().zip(self.stages.iter()) {
            *slot = ratio_to_permille(s.ema_us, denom_us);
        }
        shares
    }

    /// Computes each stage's instantaneous (`last_us`) share of [`Self::total_last_us`] in integer
    /// permille (`0..=1000`, zero floats, zero 64-bit division).
    pub fn last_stage_shares_permille(&self) -> [u16; N] {
        let total = self.total_last_us();
        let mut shares = [0u16; N];
        if total == 0 {
            return shares;
        }
        for (slot, s) in shares.iter_mut().zip(self.stages.iter()) {
            *slot = ratio_to_permille(s.last_us, total);
        }
        shares
    }

    /// Encodes a deterministic little-endian report frame into `buf` (`4 + 20 * N` bytes).
    ///
    /// Fails with [`WireError`] if `N > 255` or `buf` is smaller than [`Self::WIRE_LEN`].
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let count = u8::try_from(N).map_err(|_| WireError)?;
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_STAGE_METRICS, WIRE_VERSION, self.ema_shift, count]);
        for s in &self.stages {
            s.encode(&mut out);
        }
        out.finish()
    }

    /// Decodes a deterministic little-endian report frame into `StageMetrics<N>`.
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let ema_shift = reader.u8()?;
        let count = usize::from(reader.u8()?);
        if tag != TAG_STAGE_METRICS
            || version != WIRE_VERSION
            || ema_shift > MAX_EMA_SHIFT
            || count != N
        {
            return Err(WireError);
        }
        let mut stages = [StageStat::EMPTY; N];
        for slot in &mut stages {
            *slot = StageStat::decode_from(&mut reader)?;
        }
        reader.finish()?;
        Ok(Self { ema_shift, stages })
    }
}

/// Outcome of closing one frame against a [`PipelineBudget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct BudgetStatus {
    /// Total frame duration in microseconds.
    pub frame_us: u32,
    /// Target frame period in microseconds (`0` disables overrun detection).
    pub target_us: u32,
    /// Amount by which `frame_us` exceeded `target_us` (`0` when within budget).
    pub overrun_us: u32,
}

impl BudgetStatus {
    pub const fn is_overrun(&self) -> bool {
        self.overrun_us > 0
    }

    pub const fn headroom_us(&self) -> u32 {
        self.target_us.saturating_sub(self.frame_us)
    }
}

/// Per-stage metrics plus frame-period budget and overrun tracking for an `N`-stage pipeline.
///
/// Typical usage in a bare-metal loop:
/// 1. Record each stage with [`Self::record_stage`] (or all at once via [`Self::record_frame`]).
/// 2. Close the frame with [`Self::finish_frame`] (or [`Self::finish_frame_with`] for a direct
///    wall-clock frame measurement) to check against `target_us` (e.g. `33_333` us for 30 FPS).
/// 3. Periodically publish a binary report with [`Self::encode`] into a stack buffer of
///    [`Self::WIRE_LEN`] bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PipelineBudget<const N: usize> {
    target_us: u32,
    frame: StageStat,
    overruns: u32,
    max_overrun_us: u32,
    current_frame_us: u32,
    metrics: StageMetrics<N>,
}

impl<const N: usize> PipelineBudget<N> {
    /// Exact little-endian wire size in bytes (`36`-byte header/frame summary + `20` per stage).
    pub const WIRE_LEN: usize = 36 + N * STAGE_STAT_WIRE_LEN;

    /// Creates a budget tracker for `target_us` microseconds per frame (`0` disables overruns).
    pub const fn new(target_us: u32) -> Self {
        Self::with_ema_shift(target_us, StageMetrics::<N>::DEFAULT_EMA_SHIFT)
    }

    /// Creates a budget tracker with a custom EMA shift (`0..=15`).
    pub const fn with_ema_shift(target_us: u32, ema_shift: u8) -> Self {
        Self {
            target_us,
            frame: StageStat::EMPTY,
            overruns: 0,
            max_overrun_us: 0,
            current_frame_us: 0,
            metrics: StageMetrics::with_ema_shift(ema_shift),
        }
    }

    pub const fn target_us(&self) -> u32 {
        self.target_us
    }

    /// Updates the target frame period in microseconds (e.g. when tuning FPS live).
    pub fn set_target_us(&mut self, target_us: u32) {
        self.target_us = target_us;
    }

    /// Records one stage duration and adds it to the in-progress frame total.
    #[inline]
    pub fn record_stage(&mut self, stage: usize, duration_us: u32) -> bool {
        if !self.metrics.record(stage, duration_us) {
            return false;
        }
        self.current_frame_us = self.current_frame_us.saturating_add(duration_us);
        true
    }

    /// Closes the in-progress frame using the sum of recorded stage durations and resets the
    /// per-frame accumulator.
    #[inline]
    pub fn finish_frame(&mut self) -> BudgetStatus {
        let total = self.current_frame_us;
        self.current_frame_us = 0;
        self.finish_frame_with(total)
    }

    /// Closes the in-progress frame using an externally measured `total_frame_us` (clearing any
    /// accumulated stage sum).
    #[inline]
    pub fn finish_frame_with(&mut self, total_frame_us: u32) -> BudgetStatus {
        self.current_frame_us = 0;
        self.frame.record(total_frame_us, self.metrics.ema_shift());
        let overrun_us = if self.target_us > 0 && total_frame_us > self.target_us {
            total_frame_us - self.target_us
        } else {
            0
        };
        if overrun_us > 0 {
            self.overruns = self.overruns.saturating_add(1);
            if overrun_us > self.max_overrun_us {
                self.max_overrun_us = overrun_us;
            }
        }
        BudgetStatus {
            frame_us: total_frame_us,
            target_us: self.target_us,
            overrun_us,
        }
    }

    /// Records all `N` stage durations and closes the frame in one call.
    #[inline]
    pub fn record_frame(&mut self, durations_us: &[u32; N]) -> BudgetStatus {
        self.metrics.record_all(durations_us);
        let mut total = 0u32;
        for &d in durations_us {
            total = total.saturating_add(d);
        }
        self.finish_frame_with(total)
    }

    pub const fn frame(&self) -> &StageStat {
        &self.frame
    }

    pub const fn metrics(&self) -> &StageMetrics<N> {
        &self.metrics
    }

    /// Computes each stage's smoothed (`ema_us`) share relative to `target_us` in permille
    /// (`0..=1000` per stage; falls back to total stage EMA time when `target_us == 0`).
    ///
    /// Uses pure 32-bit unsigned arithmetic (zero floats, zero 64-bit division), ready to feed a
    /// stacked budget bar showing per-stage cost and remaining frame headroom.
    pub fn stage_shares_permille(&self) -> [u16; N] {
        if self.target_us > 0 {
            self.metrics.stage_shares_of_permille(self.target_us)
        } else {
            self.metrics.stage_shares_permille()
        }
    }

    /// Computes each stage's smoothed (`ema_us`) share relative to the sum of all stage EMAs
    /// (`100%`-normalized stacked bar, regardless of `target_us`).
    pub fn stage_shares_of_total_permille(&self) -> [u16; N] {
        self.metrics.stage_shares_permille()
    }

    pub const fn frames(&self) -> u32 {
        self.frame.count
    }

    pub const fn overruns(&self) -> u32 {
        self.overruns
    }

    pub const fn max_overrun_us(&self) -> u32 {
        self.max_overrun_us
    }

    /// Remaining EMA headroom in microseconds (`0` when EMA meets or exceeds `target_us`).
    pub const fn headroom_us(&self) -> u32 {
        self.target_us.saturating_sub(self.frame.ema_us)
    }

    /// Clears all recorded statistics and overrun counters while keeping `target_us` and shift.
    pub fn reset(&mut self) {
        self.frame = StageStat::EMPTY;
        self.overruns = 0;
        self.max_overrun_us = 0;
        self.current_frame_us = 0;
        self.metrics.reset();
    }

    /// Encodes a deterministic little-endian budget report frame into `buf` (`36 + 20 * N` bytes).
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let count = u8::try_from(N).map_err(|_| WireError)?;
        let mut out = SliceWriter::new(buf);
        out.put(&[
            TAG_PIPELINE_BUDGET,
            WIRE_VERSION,
            self.metrics.ema_shift(),
            count,
        ]);
        out.u32_le(self.target_us);
        out.u32_le(self.overruns);
        out.u32_le(self.max_overrun_us);
        self.frame.encode(&mut out);
        for s in self.metrics.stages() {
            s.encode(&mut out);
        }
        out.finish()
    }

    /// Decodes a deterministic little-endian budget report frame into `PipelineBudget<N>`.
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let ema_shift = reader.u8()?;
        let count = usize::from(reader.u8()?);
        if tag != TAG_PIPELINE_BUDGET
            || version != WIRE_VERSION
            || ema_shift > MAX_EMA_SHIFT
            || count != N
        {
            return Err(WireError);
        }
        let target_us = reader.u32_le()?;
        let overruns = reader.u32_le()?;
        let max_overrun_us = reader.u32_le()?;
        let frame_stat = StageStat::decode_from(&mut reader)?;
        let mut stages = [StageStat::EMPTY; N];
        for slot in &mut stages {
            *slot = StageStat::decode_from(&mut reader)?;
        }
        reader.finish()?;
        Ok(Self {
            target_us,
            frame: frame_stat,
            overruns,
            max_overrun_us,
            current_frame_us: 0,
            metrics: StageMetrics { ema_shift, stages },
        })
    }
}

/// Monotonic wrapping 32-bit microsecond clock for timing bare-metal pipeline stages.
///
/// Elapsed durations are computed with `now.wrapping_sub(start)`, so 32-bit timer wraparound
/// (~71.5 minutes) is handled cleanly without 64-bit arithmetic.
pub trait StageClock {
    /// Current monotonic timestamp in microseconds (may wrap at `u32::MAX`).
    fn now_us(&self) -> u32;
}

/// Owns a [`PipelineBudget<N>`] and drives timed `N`-stage frames against any [`StageClock`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PipelineRunner<const N: usize> {
    budget: PipelineBudget<N>,
}

impl<const N: usize> PipelineRunner<N> {
    /// Creates a runner for `target_us` microseconds per frame (`const fn` for `static` storage).
    pub const fn new(target_us: u32) -> Self {
        Self {
            budget: PipelineBudget::new(target_us),
        }
    }

    /// Creates a runner with a custom EMA shift (`0..=15`).
    pub const fn with_ema_shift(target_us: u32, ema_shift: u8) -> Self {
        Self {
            budget: PipelineBudget::with_ema_shift(target_us, ema_shift),
        }
    }

    pub const fn budget(&self) -> &PipelineBudget<N> {
        &self.budget
    }

    pub fn budget_mut(&mut self) -> &mut PipelineBudget<N> {
        &mut self.budget
    }

    pub fn reset(&mut self) {
        self.budget.reset();
    }

    /// Starts timing one frame against `clock`.
    #[inline]
    pub fn begin_frame<'a, C: StageClock>(&'a mut self, clock: &'a C) -> FrameTimer<'a, C, N> {
        FrameTimer {
            budget: &mut self.budget,
            clock,
            frame_start_us: clock.now_us(),
            next_stage: 0,
        }
    }
}

/// Scoped per-frame timer returned by [`PipelineRunner::begin_frame`].
///
/// Times sequential stages via [`Self::stage`] (or explicit indices via [`Self::stage_at`]) using
/// wrapping `u32` subtraction, then records the total frame duration on [`Self::finish`].
pub struct FrameTimer<'a, C: StageClock, const N: usize> {
    budget: &'a mut PipelineBudget<N>,
    clock: &'a C,
    frame_start_us: u32,
    next_stage: usize,
}

impl<C: StageClock, const N: usize> FrameTimer<'_, C, N> {
    /// Runs `f`, records its wrapping elapsed microseconds into the next sequential stage, and
    /// returns `f`'s output.
    #[inline]
    pub fn stage<R>(&mut self, f: impl FnOnce() -> R) -> R {
        let idx = self.next_stage;
        self.next_stage = idx.saturating_add(1);
        self.stage_at(idx, f)
    }

    /// Runs `f`, records its wrapping elapsed microseconds into stage `stage`, and returns `f`'s
    /// output.
    #[inline]
    pub fn stage_at<R>(&mut self, stage: usize, f: impl FnOnce() -> R) -> R {
        let start = self.clock.now_us();
        let out = f();
        let elapsed = self.clock.now_us().wrapping_sub(start);
        self.budget.record_stage(stage, elapsed);
        out
    }

    /// Closes the frame using total wall-clock elapsed microseconds since `begin_frame`
    /// (wrapping-safe, capturing any inter-stage overhead).
    #[inline]
    pub fn finish(self) -> BudgetStatus {
        let total_us = self.clock.now_us().wrapping_sub(self.frame_start_us);
        self.budget.finish_frame_with(total_us)
    }

    /// Closes the frame using only the sum of recorded stage durations.
    #[inline]
    pub fn finish_sum(self) -> BudgetStatus {
        self.budget.finish_frame()
    }
}

/// Host-side dynamically sized decode of a [`StageMetrics`] wire report.
#[cfg(feature = "alloc")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageMetricsReport {
    pub ema_shift: u8,
    pub stages: Vec<StageStat>,
}

/// Host-side dynamically sized decode of a [`PipelineBudget`] wire report.
#[cfg(feature = "alloc")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PipelineBudgetReport {
    pub target_us: u32,
    pub overruns: u32,
    pub max_overrun_us: u32,
    pub ema_shift: u8,
    pub frame: StageStat,
    pub stages: Vec<StageStat>,
}

/// Decodes a [`StageMetrics`] binary report for any stage count `N`.
#[cfg(feature = "alloc")]
pub fn decode_stage_metrics(frame: &[u8]) -> Result<StageMetricsReport, WireError> {
    let mut reader = Reader::new(frame);
    let tag = reader.u8()?;
    let version = reader.u8()?;
    let ema_shift = reader.u8()?;
    let count = usize::from(reader.u8()?);
    if tag != TAG_STAGE_METRICS || version != WIRE_VERSION || ema_shift > MAX_EMA_SHIFT {
        return Err(WireError);
    }
    let mut stages = Vec::with_capacity(count);
    for _ in 0..count {
        stages.push(StageStat::decode_from(&mut reader)?);
    }
    reader.finish()?;
    Ok(StageMetricsReport { ema_shift, stages })
}

/// Decodes a [`PipelineBudget`] binary report for any stage count `N`.
#[cfg(feature = "alloc")]
pub fn decode_pipeline_budget(frame: &[u8]) -> Result<PipelineBudgetReport, WireError> {
    let mut reader = Reader::new(frame);
    let tag = reader.u8()?;
    let version = reader.u8()?;
    let ema_shift = reader.u8()?;
    let count = usize::from(reader.u8()?);
    if tag != TAG_PIPELINE_BUDGET || version != WIRE_VERSION || ema_shift > MAX_EMA_SHIFT {
        return Err(WireError);
    }
    let target_us = reader.u32_le()?;
    let overruns = reader.u32_le()?;
    let max_overrun_us = reader.u32_le()?;
    let frame_stat = StageStat::decode_from(&mut reader)?;
    let mut stages = Vec::with_capacity(count);
    for _ in 0..count {
        stages.push(StageStat::decode_from(&mut reader)?);
    }
    reader.finish()?;
    Ok(PipelineBudgetReport {
        target_us,
        overruns,
        max_overrun_us,
        ema_shift,
        frame: frame_stat,
        stages,
    })
}
