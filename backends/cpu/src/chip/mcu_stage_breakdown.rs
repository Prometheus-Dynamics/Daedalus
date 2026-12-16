//! Zero-alloc, zero-`unsafe`, `#![no_std]` sub-stage spike-cause profiler & dominant-stage
//! attribution ([`McuStageTimingBreakdown`]).
//!
//! Tracks per-stage rolling `AVG / P50 / P90 / P99 / MAX` latency windows (strictly omitting
//! `min`), captures the full sub-stage vector of the worst-case `MAX` frame (`peak_total_us`,
//! `peak_stages`, `peak_frame_seq`, `dominant_stage_idx`, `dominant_share_permille`), and
//! computes `spike_ratio_x100 = (max * 100) / p50` using pure 32-bit integer arithmetic.
//!
//! Provides zero-`core::fmt` compact single-line serial diagnostics ([`write_breakdown_line`])
//! and JSON export ([`write_breakdown_json`]).

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindowStats, WindowStageProfiler};
use super::str_buf::StrBuf;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default number of tracked sub-stages (`8`).
pub const DEFAULT_BREAKDOWN_STAGES: usize = 8;
/// Default sliding-window depth (`32` frames).
pub const DEFAULT_BREAKDOWN_WINDOW: usize = 32;

/// Canonical 8-stage vision detector sub-stage labels.
pub const DEFAULT_DETECTOR_STAGE_NAMES: [&str; DEFAULT_BREAKDOWN_STAGES] = [
    "relock",
    "windows",
    "recovery",
    "discovery",
    "decode",
    "refine",
    "pnp",
    "overlay",
];

const GENERIC_STAGE_NAMES: [&str; 16] = [
    "s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10", "s11", "s12", "s13", "s14",
    "s15",
];

/// Snapshot of the worst-case `MAX` frame recorded by [`McuStageTimingBreakdown`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeakFrameBreakdown<const STAGES: usize = DEFAULT_BREAKDOWN_STAGES> {
    /// 1-based monotonic frame sequence on which `peak_total_us` occurred (`0` if empty).
    pub peak_frame_seq: u32,
    /// Worst-case total frame duration in microseconds.
    pub peak_total_us: u32,
    /// Exact sub-stage microsecond timings captured on that worst-case frame.
    pub peak_stages: [u32; STAGES],
    /// Index (`0..STAGES`) of the sub-stage with the largest duration on the peak frame.
    pub dominant_stage_idx: u8,
    /// Duration of `dominant_stage_idx` on the peak frame in microseconds.
    pub dominant_stage_us: u32,
    /// Share of `dominant_stage_us` relative to `peak_total_us` in permille (`0..=1000`).
    pub dominant_share_permille: u16,
    /// Difference `peak_total_us.saturating_sub(sum(peak_stages))` (uninstrumented overhead).
    pub unaccounted_us: u32,
    /// Window spike ratio `(window_max_us * 100) / window_p50_us` (`100` = `1.00x`, `0` if empty).
    pub spike_ratio_x100: u32,
    /// Lifetime spike ratio `(peak_total_us * 100) / window_p50_us`.
    pub peak_spike_ratio_x100: u32,
}

/// Zero-alloc `#![no_std]` sub-stage spike-cause profiler & dominant-stage attribution engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuStageTimingBreakdown<
    const STAGES: usize = DEFAULT_BREAKDOWN_STAGES,
    const WINDOW: usize = DEFAULT_BREAKDOWN_WINDOW,
> {
    names: [&'static str; STAGES],
    profiler: WindowStageProfiler<STAGES, WINDOW>,
    frames: u32,
    peak_frame_seq: u32,
    peak_total_us: u32,
    peak_stages: [u32; STAGES],
    dominant_stage_idx: u8,
    dominant_stage_us: u32,
    dominant_share_permille: u16,
    unaccounted_us: u32,
}

impl Default for McuStageTimingBreakdown<DEFAULT_BREAKDOWN_STAGES, DEFAULT_BREAKDOWN_WINDOW> {
    fn default() -> Self {
        Self::detector_default()
    }
}

impl McuStageTimingBreakdown<DEFAULT_BREAKDOWN_STAGES, DEFAULT_BREAKDOWN_WINDOW> {
    /// Creates an 8-stage, 32-frame profiler pre-labeled with [`DEFAULT_DETECTOR_STAGE_NAMES`]
    /// (`relock`, `windows`, `recovery`, `discovery`, `decode`, `refine`, `pnp`, `overlay`).
    pub const fn detector_default() -> Self {
        Self::with_names(DEFAULT_DETECTOR_STAGE_NAMES)
    }
}

impl<const STAGES: usize, const WINDOW: usize> McuStageTimingBreakdown<STAGES, WINDOW> {
    /// Creates an empty profiler with default generic names (`"s0"`, `"s1"`, ...).
    pub const fn new() -> Self {
        let mut names = ["s"; STAGES];
        let mut i = 0;
        while i < STAGES {
            names[i] = if i < GENERIC_STAGE_NAMES.len() {
                GENERIC_STAGE_NAMES[i]
            } else {
                "sN"
            };
            i += 1;
        }
        Self::with_names(names)
    }

    /// Creates an empty profiler with caller-provided static sub-stage labels (`const fn`).
    pub const fn with_names(names: [&'static str; STAGES]) -> Self {
        Self {
            names,
            profiler: WindowStageProfiler::new(),
            frames: 0,
            peak_frame_seq: 0,
            peak_total_us: 0,
            peak_stages: [0; STAGES],
            dominant_stage_idx: 0,
            dominant_stage_us: 0,
            dominant_share_permille: 0,
            unaccounted_us: 0,
        }
    }

    /// Resets all rolling windows and peak-frame attribution while keeping stage labels.
    pub fn reset(&mut self) {
        self.profiler.reset();
        self.frames = 0;
        self.peak_frame_seq = 0;
        self.peak_total_us = 0;
        self.peak_stages = [0; STAGES];
        self.dominant_stage_idx = 0;
        self.dominant_stage_us = 0;
        self.dominant_share_permille = 0;
        self.unaccounted_us = 0;
    }

    /// Records one frame's sub-stage durations `stage_us` and end-to-end `total_us` (`O(STAGES)`,
    /// zero allocation, zero float, zero `div64`).
    ///
    /// Returns `true` if this frame established a new worst-case `peak_total_us`.
    pub fn record_frame(&mut self, stage_us: [u32; STAGES], total_us: u32) -> bool {
        let is_first = self.frames == 0;
        self.frames = self.frames.saturating_add(1);

        let mut i = 0;
        while i < STAGES {
            let _ = self.profiler.record_stage(i, stage_us[i]);
            i += 1;
        }
        self.profiler.record_frame_total(total_us);

        if is_first || total_us > self.peak_total_us {
            self.peak_frame_seq = self.frames;
            self.peak_total_us = total_us;
            self.peak_stages = stage_us;

            let mut dom_idx = 0usize;
            let mut dom_us = 0u32;
            let mut sum_us = 0u32;
            let mut j = 0;
            while j < STAGES {
                let v = stage_us[j];
                sum_us = sum_us.saturating_add(v);
                if j == 0 || v > dom_us {
                    dom_idx = j;
                    dom_us = v;
                }
                j += 1;
            }
            let denom = if total_us > 0 { total_us } else { sum_us };
            self.dominant_stage_idx = dom_idx as u8;
            self.dominant_stage_us = dom_us;
            self.dominant_share_permille = permille_u32(dom_us, denom);
            self.unaccounted_us = total_us.saturating_sub(sum_us);
            return true;
        }
        false
    }

    #[inline]
    pub const fn frames(&self) -> u32 {
        self.frames
    }

    #[inline]
    pub const fn stage_name(&self, idx: usize) -> &'static str {
        if idx < STAGES { self.names[idx] } else { "" }
    }

    #[inline]
    pub const fn peak_frame_seq(&self) -> u32 {
        self.peak_frame_seq
    }

    #[inline]
    pub const fn peak_total_us(&self) -> u32 {
        self.peak_total_us
    }

    #[inline]
    pub const fn peak_stages(&self) -> &[u32; STAGES] {
        &self.peak_stages
    }

    #[inline]
    pub const fn dominant_stage_idx(&self) -> u8 {
        self.dominant_stage_idx
    }

    #[inline]
    pub const fn dominant_stage_name(&self) -> &'static str {
        self.stage_name(self.dominant_stage_idx as usize)
    }

    #[inline]
    pub const fn dominant_stage_us(&self) -> u32 {
        self.dominant_stage_us
    }

    #[inline]
    pub const fn dominant_share_permille(&self) -> u16 {
        self.dominant_share_permille
    }

    #[inline]
    pub const fn unaccounted_us(&self) -> u32 {
        self.unaccounted_us
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for total frame duration (omitting `min`).
    #[inline]
    pub fn frame_stats(&self) -> StageWindowStats {
        self.profiler.frame_stats()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for sub-stage `idx` (omitting `min`).
    #[inline]
    pub fn stage_stats(&self, idx: usize) -> Option<StageWindowStats> {
        self.profiler.stage_stats(idx)
    }

    /// Window spike ratio `(window_max_us * 100) / window_p50_us` (`100` = `1.00x`, `0` if empty).
    #[inline]
    pub fn spike_ratio_x100(&self) -> u32 {
        let st = self.profiler.frame_stats();
        ratio_x100(st.max_us, st.p50_us)
    }

    /// Lifetime worst-case spike ratio `(peak_total_us * 100) / window_p50_us`.
    #[inline]
    pub fn peak_spike_ratio_x100(&self) -> u32 {
        let st = self.profiler.frame_stats();
        ratio_x100(self.peak_total_us, st.p50_us)
    }

    /// Captures the full peak-frame attribution summary.
    pub fn peak_breakdown(&self) -> PeakFrameBreakdown<STAGES> {
        let st = self.profiler.frame_stats();
        PeakFrameBreakdown {
            peak_frame_seq: self.peak_frame_seq,
            peak_total_us: self.peak_total_us,
            peak_stages: self.peak_stages,
            dominant_stage_idx: self.dominant_stage_idx,
            dominant_stage_us: self.dominant_stage_us,
            dominant_share_permille: self.dominant_share_permille,
            unaccounted_us: self.unaccounted_us,
            spike_ratio_x100: ratio_x100(st.max_us, st.p50_us),
            peak_spike_ratio_x100: ratio_x100(self.peak_total_us, st.p50_us),
        }
    }

    /// Writes a compact single-line serial diagnostic into `out` without `core::fmt`.
    pub fn write_breakdown_line<const BUF: usize>(&self, out: &mut StrBuf<BUF>) -> bool {
        write_breakdown_line(self, out)
    }

    /// Writes a zero-`core::fmt` JSON diagnostic into `out` (strictly omitting any `min` keys).
    pub fn write_breakdown_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_breakdown_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc single-line serial spike-cause diagnostic (strictly omitting
/// `min`).
pub fn write_breakdown_line<const STAGES: usize, const WINDOW: usize, const BUF: usize>(
    breakdown: &McuStageTimingBreakdown<STAGES, WINDOW>,
    out: &mut StrBuf<BUF>,
) -> bool {
    let st = breakdown.frame_stats();
    let ratio = ratio_x100(breakdown.peak_total_us(), st.p50_us);

    let mut ok = out.push_str("SPIKE: seq=");
    ok &= out.push_u32(breakdown.peak_frame_seq());
    ok &= out.push_str(" max=");
    ok &= out.push_u32(breakdown.peak_total_us());
    ok &= out.push_str("us avg=");
    ok &= out.push_u32(st.avg_us);
    ok &= out.push_str("us p50=");
    ok &= out.push_u32(st.p50_us);
    ok &= out.push_str("us p90=");
    ok &= out.push_u32(st.p90_us);
    ok &= out.push_str("us p99=");
    ok &= out.push_u32(st.p99_us);
    ok &= out.push_str("us ratio=");
    ok &= push_hundredths(out, ratio);
    ok &= out.push_str("x dom=");
    ok &= out.push_str(breakdown.dominant_stage_name());
    ok &= out.push_byte(b'(');
    ok &= out.push_u32(breakdown.dominant_stage_us());
    ok &= out.push_str("us,");
    ok &= out.push_u32(u32::from(breakdown.dominant_share_permille()));
    ok &= out.push_str("pm) stages=[");
    let peak = breakdown.peak_stages();
    let mut i = 0;
    while i < STAGES {
        if i > 0 {
            ok &= out.push_byte(b',');
        }
        ok &= out.push_str(breakdown.stage_name(i));
        ok &= out.push_byte(b':');
        ok &= out.push_u32(peak[i]);
        i += 1;
    }
    ok &= out.push_byte(b']');
    ok
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuStageTimingBreakdown`] (strictly
/// omitting any `min` keys).
pub fn write_breakdown_json<const STAGES: usize, const WINDOW: usize>(
    breakdown: &McuStageTimingBreakdown<STAGES, WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let frame_st = breakdown.frame_stats();
    let win_ratio = ratio_x100(frame_st.max_us, frame_st.p50_us);
    let peak_ratio = ratio_x100(breakdown.peak_total_us(), frame_st.p50_us);
    let peak = breakdown.peak_stages();

    w.bytes(b"{\"frames\":")?;
    w.u32(breakdown.frames())?;
    w.bytes(b",\"frame\":")?;
    write_window_stats_json(&mut w, &frame_st)?;
    w.bytes(b",\"spike_ratio_x100\":")?;
    w.u32(win_ratio)?;
    w.bytes(b",\"peak_spike_ratio_x100\":")?;
    w.u32(peak_ratio)?;
    w.bytes(b",\"peak_frame\":{\"seq\":")?;
    w.u32(breakdown.peak_frame_seq())?;
    w.bytes(b",\"total_us\":")?;
    w.u32(breakdown.peak_total_us())?;
    w.bytes(b",\"unaccounted_us\":")?;
    w.u32(breakdown.unaccounted_us())?;
    w.bytes(b",\"dominant_stage_idx\":")?;
    w.u32(u32::from(breakdown.dominant_stage_idx()))?;
    w.bytes(b",\"dominant_stage\":\"")?;
    w.bytes(breakdown.dominant_stage_name().as_bytes())?;
    w.bytes(b"\",\"dominant_stage_us\":")?;
    w.u32(breakdown.dominant_stage_us())?;
    w.bytes(b",\"dominant_share_permille\":")?;
    w.u32(u32::from(breakdown.dominant_share_permille()))?;
    w.bytes(b",\"stages_us\":[")?;
    let mut i = 0;
    while i < STAGES {
        if i > 0 {
            w.byte(b',')?;
        }
        w.u32(peak[i])?;
        i += 1;
    }
    w.bytes(b"]},\"stages\":[")?;
    let mut j = 0;
    while j < STAGES {
        if j > 0 {
            w.byte(b',')?;
        }
        let st = breakdown.stage_stats(j).unwrap_or(StageWindowStats::EMPTY);
        let stage_ratio = ratio_x100(st.max_us, st.p50_us);
        w.bytes(b"{\"idx\":")?;
        w.u32(j as u32)?;
        w.bytes(b",\"name\":\"")?;
        w.bytes(breakdown.stage_name(j).as_bytes())?;
        w.bytes(b"\",\"peak_us\":")?;
        w.u32(peak[j])?;
        w.bytes(b",\"spike_ratio_x100\":")?;
        w.u32(stage_ratio)?;
        w.bytes(b",\"stats\":")?;
        write_window_stats_json(&mut w, &st)?;
        w.byte(b'}')?;
        j += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}

#[inline]
const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1000;
    }
    let val = if part <= (u32::MAX / 1000) {
        match (part * 1000).checked_div(total) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((part >> 10) * 1000).checked_div(total >> 10) {
            Some(v) => v,
            None => 1000,
        }
    };
    if val > 1000 { 1000 } else { val as u16 }
}

#[inline]
const fn ratio_x100(num: u32, den: u32) -> u32 {
    if den == 0 {
        return 0;
    }
    if num <= (u32::MAX / 100) {
        match (num * 100).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((num >> 7) * 100).checked_div(den >> 7) {
            Some(v) => v,
            None => u32::MAX,
        }
    }
}

#[inline]
fn push_hundredths<const BUF: usize>(out: &mut StrBuf<BUF>, val_x100: u32) -> bool {
    let whole = val_x100 / 100;
    let frac = (val_x100 % 100) as u8;
    let mut ok = out.push_u32(whole);
    ok &= out.push_byte(b'.');
    ok &= out.push_byte(b'0' + (frac / 10));
    ok &= out.push_byte(b'0' + (frac % 10));
    ok
}
