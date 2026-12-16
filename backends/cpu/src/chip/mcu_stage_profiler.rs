//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! rolling multi-stage pipeline latency profiler and worst-frame spike attribution
//! ([`McuPipelineStageProfiler`]).
//!
//! Solves end-to-end frame spike attribution when individual stage averages look healthy while
//! full-frame latency spikes: tracks double-buffered rolling `AVG / P50 / P90 / P99 / MAX`
//! (strictly omitting `min`) via [`RollingLogLinearHist`] for both overall `total_us` and up to
//! `MAX_STAGES` dynamically registered named pipeline stages (sanitized 8-byte ASCII tags),
//! captures the exact single worst `total_us` frame ([`WorstFrameRecord`]) in both the active
//! and published rolling windows (plus lifetime), counts frames exceeding a configurable
//! `spike_threshold_us`, and exports compact zero-`core::fmt` JSON via
//! [`write_stage_profiler_json`].

use super::log_linear_hist::RollingLogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of registered pipeline stages (`8`).
pub const DEFAULT_STAGE_PROFILER_STAGES: usize = 8;
/// Default log-linear histogram octave count (`16`, covering `0..262_143 us` at `base_shift = 0`
/// with exact `1 us` low-end bins and `<= 6.25%` quantile midpoint error).
pub const DEFAULT_STAGE_PROFILER_OCTAVES: usize = 16;
/// Default rolling window length in frames (`120`).
pub const DEFAULT_STAGE_PROFILER_WINDOW: u32 = 120;
/// Default frame spike threshold in microseconds (`50_000 us` = `50 ms`).
pub const DEFAULT_SPIKE_THRESHOLD_US: u32 = 50_000;
/// Fixed width in bytes of a sanitized ASCII stage tag.
pub const STAGE_TAG_LEN: usize = 8;
/// Sentinel stage index used when no stage is registered or no frame has been recorded.
pub const STAGE_IDX_NONE: u8 = u8::MAX;

/// Error returned when registering a pipeline stage into [`McuPipelineStageProfiler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StageProfilerError {
    /// All `MAX_STAGES` stage slots (or the `255`-stage index limit) are already occupied.
    StagesFull,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` microsecond latency summary (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageLatencyStats {
    /// Sample count in the reported window (`published` once a window closes, else `active`).
    pub samples: u32,
    /// Integer mean latency in microseconds (`0` when empty).
    pub avg_us: u32,
    /// 50th-percentile (median) latency estimate in microseconds.
    pub p50_us: u32,
    /// 90th-percentile latency estimate in microseconds.
    pub p90_us: u32,
    /// 99th-percentile latency estimate in microseconds.
    pub p99_us: u32,
    /// Exact maximum latency observed in the reported rolling window.
    pub max_us: u32,
    /// Exact all-time maximum latency observed since creation or reset.
    pub lifetime_max_us: u32,
}

impl StageLatencyStats {
    /// Empty zeroed summary.
    pub const EMPTY: Self = Self {
        samples: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
        lifetime_max_us: 0,
    };

    #[inline]
    fn from_rolling<const OCTAVES: usize>(hist: &RollingLogLinearHist<OCTAVES>) -> Self {
        let cur = hist.current();
        Self {
            samples: cur.count(),
            avg_us: cur.avg_us(),
            p50_us: cur.p50_us(),
            p90_us: cur.p90_us(),
            p99_us: cur.p99_us(),
            max_us: cur.max_us(),
            lifetime_max_us: hist.lifetime_max_us(),
        }
    }
}

/// Snapshot of the single worst `total_us` frame in a rolling window or across lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorstFrameRecord<const MAX_STAGES: usize = DEFAULT_STAGE_PROFILER_STAGES> {
    /// `true` once at least one frame has been captured in this record.
    pub valid: bool,
    /// Caller-supplied monotonic frame index of the worst frame.
    pub frame_idx: u32,
    /// End-to-end total frame latency in microseconds.
    pub total_us: u32,
    /// Index (`0..stage_count`) of the largest stage on this frame, or [`STAGE_IDX_NONE`].
    pub dominant_stage_idx: u8,
    /// Duration in microseconds of `dominant_stage_idx` on this frame (`0` when none).
    pub dominant_stage_us: u32,
    /// Share of `dominant_stage_us` relative to `total_us` in permille (`0..=1000`).
    pub dominant_share_permille: u16,
    /// Uninstrumented overhead `total_us.saturating_sub(sum(stage_us[..stage_count]))`.
    pub unaccounted_us: u32,
    /// Exact per-stage durations in microseconds (`0` for unregistered or omitted slots).
    pub stage_us: [u32; MAX_STAGES],
}

impl<const MAX_STAGES: usize> Default for WorstFrameRecord<MAX_STAGES> {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl<const MAX_STAGES: usize> WorstFrameRecord<MAX_STAGES> {
    /// Empty invalid worst-frame record.
    pub const EMPTY: Self = Self {
        valid: false,
        frame_idx: 0,
        total_us: 0,
        dominant_stage_idx: STAGE_IDX_NONE,
        dominant_stage_us: 0,
        dominant_share_permille: 0,
        unaccounted_us: 0,
        stage_us: [0; MAX_STAGES],
    };
}

/// Outcome returned by [`McuPipelineStageProfiler::record_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameProfileOutcome {
    /// `true` when `spike_threshold_us > 0 && total_us > spike_threshold_us`.
    pub is_spike: bool,
    /// `true` when this frame set a new worst `total_us` in the active rolling window.
    pub new_window_worst: bool,
    /// `true` when this frame set a new all-time worst `total_us`.
    pub new_lifetime_worst: bool,
    /// `true` when this frame closed the active rolling window and promoted it to `published`.
    pub window_closed: bool,
}

/// Sanitizes up to [`STAGE_TAG_LEN`] (`8`) bytes of `name` into a NUL-padded ASCII tag safe for
/// unescaped JSON strings (`0x20..=0x7E` excluding `"` and `\`; disallowed bytes map to `_`).
pub const fn sanitize_stage_tag(name: &str) -> [u8; STAGE_TAG_LEN] {
    sanitize_stage_tag_bytes(name.as_bytes())
}

/// Sanitizes a raw byte slice into a NUL-padded [`STAGE_TAG_LEN`]-byte JSON-safe ASCII tag,
/// stopping at the first NUL byte.
pub const fn sanitize_stage_tag_bytes(src: &[u8]) -> [u8; STAGE_TAG_LEN] {
    let mut tag = [0u8; STAGE_TAG_LEN];
    let mut i = 0;
    while i < src.len() && i < STAGE_TAG_LEN {
        let b = src[i];
        if b == 0 {
            break;
        }
        tag[i] = sanitize_ascii_byte(b);
        i += 1;
    }
    tag
}

/// Zero-alloc `#![no_std]` multi-stage pipeline latency profiler and worst-frame spike tracker.
///
/// Maintains double-buffered [`RollingLogLinearHist`] distributions (`AVG / P50 / P90 / P99 / MAX`,
/// strictly omitting `min`) for end-to-end `total_us` and each registered stage, synchronized
/// active/published/lifetime [`WorstFrameRecord`] spike snapshots, and spike counters over a
/// configurable `spike_threshold_us`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuPipelineStageProfiler<
    const MAX_STAGES: usize = DEFAULT_STAGE_PROFILER_STAGES,
    const OCTAVES: usize = DEFAULT_STAGE_PROFILER_OCTAVES,
> {
    stage_tags: [[u8; STAGE_TAG_LEN]; MAX_STAGES],
    stage_count: u8,
    total_hist: RollingLogLinearHist<OCTAVES>,
    stage_hists: [RollingLogLinearHist<OCTAVES>; MAX_STAGES],
    active_worst: WorstFrameRecord<MAX_STAGES>,
    published_worst: WorstFrameRecord<MAX_STAGES>,
    lifetime_worst: WorstFrameRecord<MAX_STAGES>,
    spike_threshold_us: u32,
    active_spike_count: u32,
    published_spike_count: u32,
    lifetime_spike_count: u32,
    total_frames: u32,
}

impl<const MAX_STAGES: usize, const OCTAVES: usize> Default
    for McuPipelineStageProfiler<MAX_STAGES, OCTAVES>
{
    fn default() -> Self {
        Self::new(DEFAULT_STAGE_PROFILER_WINDOW, DEFAULT_SPIKE_THRESHOLD_US)
    }
}

impl<const MAX_STAGES: usize, const OCTAVES: usize> McuPipelineStageProfiler<MAX_STAGES, OCTAVES> {
    /// Creates an empty profiler with `1 us` base resolution (`base_shift = 0`), swapping windows
    /// every `window_samples` frames (`0` clamps to `1`), and counting frames with
    /// `total_us > spike_threshold_us` (`0` disables spike counting).
    pub const fn new(window_samples: u32, spike_threshold_us: u32) -> Self {
        Self::with_base_shift(window_samples, spike_threshold_us, 0)
    }

    /// Creates an empty profiler with `2^base_shift` microsecond base resolution for all
    /// [`RollingLogLinearHist`] distributions.
    pub const fn with_base_shift(
        window_samples: u32,
        spike_threshold_us: u32,
        base_shift: u8,
    ) -> Self {
        let hist = RollingLogLinearHist::with_base_shift(window_samples, base_shift);
        Self {
            stage_tags: [[0; STAGE_TAG_LEN]; MAX_STAGES],
            stage_count: 0,
            total_hist: hist,
            stage_hists: [hist; MAX_STAGES],
            active_worst: WorstFrameRecord::EMPTY,
            published_worst: WorstFrameRecord::EMPTY,
            lifetime_worst: WorstFrameRecord::EMPTY,
            spike_threshold_us,
            active_spike_count: 0,
            published_spike_count: 0,
            lifetime_spike_count: 0,
            total_frames: 0,
        }
    }

    /// Registers one named pipeline stage (sanitized to an 8-byte ASCII tag) and returns its
    /// stage index (`0..MAX_STAGES`).
    pub fn register_stage(&mut self, name: &str) -> Result<u8, StageProfilerError> {
        self.register_stage_tag(sanitize_stage_tag(name))
    }

    /// Registers one stage from an 8-byte raw tag (sanitized on insertion) and returns its index.
    pub fn register_stage_tag(
        &mut self,
        tag: [u8; STAGE_TAG_LEN],
    ) -> Result<u8, StageProfilerError> {
        let idx = usize::from(self.stage_count);
        let limit = if MAX_STAGES < usize::from(STAGE_IDX_NONE) {
            MAX_STAGES
        } else {
            usize::from(STAGE_IDX_NONE)
        };
        if idx >= limit {
            return Err(StageProfilerError::StagesFull);
        }
        self.stage_tags[idx] = sanitize_stage_tag_bytes(&tag);
        self.stage_hists[idx].reset();
        self.stage_count += 1;
        Ok(idx as u8)
    }

    /// Atomically registers all stage names in `names`, returning the new total stage count or
    /// [`StageProfilerError::StagesFull`] without mutating if they do not all fit.
    pub fn register_stages(&mut self, names: &[&str]) -> Result<u8, StageProfilerError> {
        let limit = if MAX_STAGES < usize::from(STAGE_IDX_NONE) {
            MAX_STAGES
        } else {
            usize::from(STAGE_IDX_NONE)
        };
        let cur = usize::from(self.stage_count);
        if names.len() > limit.saturating_sub(cur) {
            return Err(StageProfilerError::StagesFull);
        }
        for name in names {
            let _ = self.register_stage(name)?;
        }
        Ok(self.stage_count)
    }

    /// Number of registered pipeline stages (`0..=MAX_STAGES`).
    #[inline]
    pub const fn stage_count(&self) -> usize {
        self.stage_count as usize
    }

    /// Returns the sanitized 8-byte NUL-padded tag of registered stage `idx`.
    #[inline]
    pub const fn stage_tag(&self, idx: usize) -> Option<[u8; STAGE_TAG_LEN]> {
        if idx < self.stage_count as usize && idx < MAX_STAGES {
            Some(self.stage_tags[idx])
        } else {
            None
        }
    }

    /// Returns the trimmed ASCII bytes of registered stage `idx` (empty slice if out of bounds).
    #[inline]
    pub fn stage_name_bytes(&self, idx: usize) -> &[u8] {
        if idx < self.stage_count as usize && idx < MAX_STAGES {
            let tag = &self.stage_tags[idx];
            &tag[..tag_len(tag)]
        } else {
            &[]
        }
    }

    /// Total frames recorded since creation or [`Self::reset`].
    #[inline]
    pub const fn total_frames(&self) -> u32 {
        self.total_frames
    }

    /// Configured rolling window size in frames (`>= 1`).
    #[inline]
    pub const fn window_samples(&self) -> u32 {
        self.total_hist.window_samples()
    }

    /// Updates rolling window length in frames (`0` clamps to `1`) for `total_us` and all stages.
    pub fn set_window_samples(&mut self, window_samples: u32) {
        self.total_hist.set_window_samples(window_samples);
        for h in &mut self.stage_hists {
            h.set_window_samples(window_samples);
        }
    }

    /// Number of samples accumulated in the in-progress active window.
    #[inline]
    pub const fn active_count(&self) -> u32 {
        self.total_hist.active_count()
    }

    /// Number of full rolling windows published since creation or [`Self::reset`].
    #[inline]
    pub const fn windows_completed(&self) -> u32 {
        self.total_hist.windows_completed()
    }

    /// Configured spike threshold in microseconds (`0` disables spike counting).
    #[inline]
    pub const fn spike_threshold_us(&self) -> u32 {
        self.spike_threshold_us
    }

    /// Updates the spike threshold in microseconds (`0` disables spike counting).
    #[inline]
    pub fn set_spike_threshold_us(&mut self, spike_threshold_us: u32) {
        self.spike_threshold_us = spike_threshold_us;
    }

    /// Spike count in the currently reported window (`published` once a window completes, else
    /// `active`).
    #[inline]
    pub const fn spike_count(&self) -> u32 {
        if self.total_hist.has_published() {
            self.published_spike_count
        } else {
            self.active_spike_count
        }
    }

    /// Spike count accumulated so far in the in-progress active rolling window.
    #[inline]
    pub const fn active_spike_count(&self) -> u32 {
        self.active_spike_count
    }

    /// Spike count from the most recently published rolling window (`0` before first window).
    #[inline]
    pub const fn published_spike_count(&self) -> u32 {
        self.published_spike_count
    }

    /// Cumulative spike count across all frames since creation or [`Self::reset`].
    #[inline]
    pub const fn lifetime_spike_count(&self) -> u32 {
        self.lifetime_spike_count
    }

    /// Rolling `AVG / P50 / P90 / P99 / MAX` stats for overall `total_us` (strictly omitting `min`).
    #[inline]
    pub fn total_stats(&self) -> StageLatencyStats {
        StageLatencyStats::from_rolling(&self.total_hist)
    }

    /// Rolling `AVG / P50 / P90 / P99 / MAX` stats for registered stage `idx` (omitting `min`).
    #[inline]
    pub fn stage_stats(&self, idx: usize) -> Option<StageLatencyStats> {
        if idx < self.stage_count as usize && idx < MAX_STAGES {
            Some(StageLatencyStats::from_rolling(&self.stage_hists[idx]))
        } else {
            None
        }
    }

    /// Read-only view of the overall `total_us` rolling histogram.
    #[inline]
    pub const fn total_hist(&self) -> &RollingLogLinearHist<OCTAVES> {
        &self.total_hist
    }

    /// Read-only view of registered stage `idx`'s rolling histogram.
    #[inline]
    pub const fn stage_hist(&self, idx: usize) -> Option<&RollingLogLinearHist<OCTAVES>> {
        if idx < self.stage_count as usize && idx < MAX_STAGES {
            Some(&self.stage_hists[idx])
        } else {
            None
        }
    }

    /// Worst-frame snapshot for the currently reported window (`published` once a window closes,
    /// falling back to `active` before the first window closes so live metrics show immediately).
    #[inline]
    pub const fn worst_frame(&self) -> &WorstFrameRecord<MAX_STAGES> {
        if self.total_hist.has_published() {
            &self.published_worst
        } else {
            &self.active_worst
        }
    }

    /// Worst-frame snapshot for the in-progress active rolling window.
    #[inline]
    pub const fn active_worst_frame(&self) -> &WorstFrameRecord<MAX_STAGES> {
        &self.active_worst
    }

    /// Worst-frame snapshot for the most recently completed rolling window.
    #[inline]
    pub const fn published_worst_frame(&self) -> &WorstFrameRecord<MAX_STAGES> {
        &self.published_worst
    }

    /// All-time worst-frame snapshot since creation or [`Self::reset`].
    #[inline]
    pub const fn lifetime_worst_frame(&self) -> &WorstFrameRecord<MAX_STAGES> {
        &self.lifetime_worst
    }

    /// Records one frame's `frame_idx`, end-to-end `total_us`, and per-stage `stage_us` slice
    /// (`O(stage_count)`, zero heap, zero float, zero `div64`).
    ///
    /// Trailing registered stages omitted from `stage_us` default to `0`; extra elements beyond
    /// `stage_count` are ignored.
    pub fn record_frame(
        &mut self,
        frame_idx: u32,
        total_us: u32,
        stage_us: &[u32],
    ) -> FrameProfileOutcome {
        self.total_frames = self.total_frames.saturating_add(1);

        let is_spike = self.spike_threshold_us > 0 && total_us > self.spike_threshold_us;
        if is_spike {
            self.active_spike_count = self.active_spike_count.saturating_add(1);
            self.lifetime_spike_count = self.lifetime_spike_count.saturating_add(1);
        }

        let count = usize::from(self.stage_count).min(MAX_STAGES);
        let mut captured = [0u32; MAX_STAGES];
        for (i, slot) in captured.iter_mut().enumerate().take(count) {
            let v = stage_us.get(i).copied().unwrap_or(0);
            *slot = v;
            let _ = self.stage_hists[i].record(v);
        }

        let new_window_worst = !self.active_worst.valid || total_us > self.active_worst.total_us;
        let new_lifetime_worst =
            !self.lifetime_worst.valid || total_us > self.lifetime_worst.total_us;

        if new_window_worst || new_lifetime_worst {
            let rec = build_worst_record(frame_idx, total_us, captured, count);
            if new_window_worst {
                self.active_worst = rec;
            }
            if new_lifetime_worst {
                self.lifetime_worst = rec;
            }
        }

        let window_closed = self.total_hist.record(total_us);
        if window_closed {
            // Keep any stage registered mid-window phase-locked to total_hist.
            for hist in self.stage_hists.iter_mut().take(count) {
                if hist.active_count() > 0 {
                    let _ = hist.flush();
                }
            }
            self.published_worst = self.active_worst;
            self.active_worst = WorstFrameRecord::EMPTY;
            self.published_spike_count = self.active_spike_count;
            self.active_spike_count = 0;
        }

        FrameProfileOutcome {
            is_spike,
            new_window_worst,
            new_lifetime_worst,
            window_closed,
        }
    }

    /// Promotes the in-progress active window (histograms, worst-frame snapshot, and spike count)
    /// to `published` early if at least one frame was recorded in it.
    pub fn flush_window(&mut self) -> bool {
        if !self.total_hist.flush() {
            return false;
        }
        let count = usize::from(self.stage_count).min(MAX_STAGES);
        for hist in self.stage_hists.iter_mut().take(count) {
            let _ = hist.flush();
        }
        self.published_worst = self.active_worst;
        self.active_worst = WorstFrameRecord::EMPTY;
        self.published_spike_count = self.active_spike_count;
        self.active_spike_count = 0;
        true
    }

    /// Clears all histograms, worst-frame snapshots, frame counters, and spike counters while
    /// keeping registered stage names, `window_samples`, `spike_threshold_us`, and `base_shift`.
    pub fn reset(&mut self) {
        self.total_hist.reset();
        for hist in &mut self.stage_hists {
            hist.reset();
        }
        self.active_worst = WorstFrameRecord::EMPTY;
        self.published_worst = WorstFrameRecord::EMPTY;
        self.lifetime_worst = WorstFrameRecord::EMPTY;
        self.active_spike_count = 0;
        self.published_spike_count = 0;
        self.lifetime_spike_count = 0;
        self.total_frames = 0;
    }

    /// Clears all measurements (as in [`Self::reset`]) and unregisters all stage names.
    pub fn clear_stages(&mut self) {
        self.reset();
        self.stage_tags = [[0; STAGE_TAG_LEN]; MAX_STAGES];
        self.stage_count = 0;
    }

    /// Serializes overall `total` stats, per-stage stats, and `worst_frame` /
    /// `lifetime_worst_frame` breakdowns into `out` as compact zero-`core::fmt` JSON (strictly
    /// omitting any `min` keys).
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_stage_profiler_json(self, out)
    }
}

fn build_worst_record<const MAX_STAGES: usize>(
    frame_idx: u32,
    total_us: u32,
    stage_us: [u32; MAX_STAGES],
    stage_count: usize,
) -> WorstFrameRecord<MAX_STAGES> {
    let mut dom_idx = STAGE_IDX_NONE;
    let mut dom_us = 0u32;
    let mut sum_us = 0u32;

    for (i, &v) in stage_us.iter().enumerate().take(stage_count) {
        sum_us = sum_us.saturating_add(v);
        if dom_idx == STAGE_IDX_NONE || v > dom_us {
            dom_idx = i as u8;
            dom_us = v;
        }
    }

    let denom = if total_us > 0 { total_us } else { sum_us };
    let dominant_share_permille = if dom_idx == STAGE_IDX_NONE {
        0
    } else {
        permille_u32(dom_us, denom)
    };

    WorstFrameRecord {
        valid: true,
        frame_idx,
        total_us,
        dominant_stage_idx: dom_idx,
        dominant_stage_us: dom_us,
        dominant_share_permille,
        unaccounted_us: total_us.saturating_sub(sum_us),
        stage_us,
    }
}

#[inline]
const fn sanitize_ascii_byte(b: u8) -> u8 {
    if b >= 0x20 && b <= 0x7E && b != b'"' && b != b'\\' {
        b
    } else {
        b'_'
    }
}

#[inline]
const fn tag_len(tag: &[u8; STAGE_TAG_LEN]) -> usize {
    let mut i = 0;
    while i < STAGE_TAG_LEN {
        if tag[i] == 0 {
            break;
        }
        i += 1;
    }
    i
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
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_sanitized_tag(
    w: &mut ByteWriter<'_>,
    tag: &[u8; STAGE_TAG_LEN],
) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(sanitize_ascii_byte(b))?;
    }
    Ok(())
}

fn write_latency_stats_fields(
    w: &mut ByteWriter<'_>,
    st: &StageLatencyStats,
    leading_comma: bool,
) -> Result<(), WebFrameError> {
    if leading_comma {
        w.byte(b',')?;
    }
    kv_u32(w, b"\"samples\":", st.samples)?;
    kv_u32(w, b",\"avg_us\":", st.avg_us)?;
    kv_u32(w, b",\"p50_us\":", st.p50_us)?;
    kv_u32(w, b",\"p90_us\":", st.p90_us)?;
    kv_u32(w, b",\"p99_us\":", st.p99_us)?;
    kv_u32(w, b",\"max_us\":", st.max_us)?;
    kv_u32(w, b",\"lifetime_max_us\":", st.lifetime_max_us)
}

fn write_worst_frame_json<const MAX_STAGES: usize>(
    w: &mut ByteWriter<'_>,
    rec: &WorstFrameRecord<MAX_STAGES>,
    tags: &[[u8; STAGE_TAG_LEN]; MAX_STAGES],
    stage_count: usize,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"valid\":")?;
    w.bool_lit(rec.valid)?;
    kv_u32(w, b",\"frame_idx\":", rec.frame_idx)?;
    kv_u32(w, b",\"total_us\":", rec.total_us)?;
    w.bytes(b",\"dominant_stage_idx\":")?;
    let dom_idx = usize::from(rec.dominant_stage_idx);
    if rec.valid && rec.dominant_stage_idx != STAGE_IDX_NONE && dom_idx < stage_count {
        w.u32(u32::from(rec.dominant_stage_idx))?;
        w.bytes(b",\"dominant_stage\":\"")?;
        write_sanitized_tag(w, &tags[dom_idx])?;
        w.byte(b'"')?;
    } else {
        w.bytes(b"null,\"dominant_stage\":\"\"")?;
    }
    kv_u32(w, b",\"dominant_stage_us\":", rec.dominant_stage_us)?;
    kv_u32(
        w,
        b",\"dominant_share_permille\":",
        u32::from(rec.dominant_share_permille),
    )?;
    kv_u32(w, b",\"unaccounted_us\":", rec.unaccounted_us)?;
    w.bytes(b",\"stages\":[")?;
    for (i, (&tag, &dur)) in tags
        .iter()
        .zip(rec.stage_us.iter())
        .enumerate()
        .take(stage_count)
    {
        if i > 0 {
            w.byte(b',')?;
        }
        kv_u32(w, b"{\"idx\":", i as u32)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(w, &tag)?;
        kv_u32(w, b"\",\"us\":", dur)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuPipelineStageProfiler`] (strictly omitting any `min` keys).
///
/// Emits overall `total` rolling stats, `worst_frame` (current window) and
/// `lifetime_worst_frame` stage breakdowns, spike counts, and per-stage `AVG / P50 / P90 / P99 /
/// MAX` rolling stats so any MCU `/v1/metrics` endpoint exposes exact spike attribution in one
/// glance.
pub fn write_stage_profiler_json<const MAX_STAGES: usize, const OCTAVES: usize>(
    profiler: &McuPipelineStageProfiler<MAX_STAGES, OCTAVES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let total = profiler.total_stats();
    let count = profiler.stage_count().min(MAX_STAGES);

    kv_u32(&mut w, b"{\"frames\":", profiler.total_frames())?;
    kv_u32(&mut w, b",\"window_samples\":", profiler.window_samples())?;
    kv_u32(
        &mut w,
        b",\"windows_completed\":",
        profiler.windows_completed(),
    )?;
    kv_u32(
        &mut w,
        b",\"spike_threshold_us\":",
        profiler.spike_threshold_us(),
    )?;
    kv_u32(&mut w, b",\"spike_count\":", profiler.spike_count())?;
    kv_u32(
        &mut w,
        b",\"lifetime_spike_count\":",
        profiler.lifetime_spike_count(),
    )?;
    w.bytes(b",\"total\":{")?;
    write_latency_stats_fields(&mut w, &total, false)?;
    w.bytes(b"},\"worst_frame\":")?;
    write_worst_frame_json(&mut w, profiler.worst_frame(), &profiler.stage_tags, count)?;
    w.bytes(b",\"lifetime_worst_frame\":")?;
    write_worst_frame_json(
        &mut w,
        profiler.lifetime_worst_frame(),
        &profiler.stage_tags,
        count,
    )?;
    w.bytes(b",\"stages\":[")?;
    for (i, tag) in profiler.stage_tags.iter().enumerate().take(count) {
        if i > 0 {
            w.byte(b',')?;
        }
        let st = profiler.stage_stats(i).unwrap_or(StageLatencyStats::EMPTY);
        kv_u32(&mut w, b"{\"idx\":", i as u32)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(&mut w, tag)?;
        w.byte(b'"')?;
        write_latency_stats_fields(&mut w, &st, true)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}
