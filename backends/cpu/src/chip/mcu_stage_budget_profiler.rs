//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! per-stage latency profiler & spike-culprit ranker ([`McuStageBudgetProfiler`]).
//!
//! Registers up to `STAGES` named pipeline stages (`[u8; 8]` tags + per-stage `budget_us`) under
//! an overall `frame_budget_us` ceiling, ingests per-frame `[u32; STAGES]` microsecond tuples in
//! `O(STAGES)` time into fixed-capacity sliding windows of depth `W`, and computes exact monotonic
//! `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` per stage (strictly omitting `min`), per-stage
//! `share_permille` of total frame time, `dominant_avg_stage_idx`, `dominant_p99_stage_idx`,
//! `spike_frame_count`, `worst_spike_stage_idx`, and [`StageBudgetVerdict`].
//!
//! Exports compact `/v1/vision/stages` JSON via [`write_stage_budget_profiler_json`].

use super::stats::ratio_to_permille;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed ASCII tag width per stage (`8` bytes, e.g. `b"det"`, `b"mcu_host"`).
pub const STAGE_BUDGET_TAG_LEN: usize = 8;
/// Default stage slot capacity (`8` stages).
pub const DEFAULT_STAGE_BUDGET_STAGES: usize = 8;
/// Default sliding-window depth in frames (`64` frames).
pub const DEFAULT_STAGE_BUDGET_WINDOW: usize = 64;
/// Default end-to-end frame budget ceiling in microseconds (`20,000 us` = `50.0 FPS`).
pub const DEFAULT_STAGE_FRAME_BUDGET_US: u32 = 20_000;
/// Default utilization permille (`1,250` = `125.0%`) that escalates verdict to `Critical`.
pub const DEFAULT_STAGE_CRITICAL_OVERRUN_PERMILLE: u16 = 1_250;
/// Default sliding-window spike frame count (`4`) that escalates verdict to `Critical`.
pub const DEFAULT_STAGE_CRITICAL_SPIKES: u32 = 4;
/// Sentinel stage index indicating no stage is present or no spike occurred (`255`).
pub const STAGE_BUDGET_NO_STAGE: u8 = u8::MAX;

/// Non-latching per-stage and frame-budget health verdict over the sliding window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum StageBudgetVerdict {
    /// Frame and stage tail latencies stay within budget with zero window spikes.
    #[default]
    Nominal = 0,
    /// Frame or stage `p99` exceeded budget, or at least one spike occurred in window.
    OverBudget = 1,
    /// Severe budget overrun (`>= critical_overrun_permille`) or repeated spikes in window.
    Critical = 2,
}

impl StageBudgetVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::OverBudget => "over_budget",
            Self::Critical => "critical",
        }
    }
}

/// Registration error returned by [`McuStageBudgetProfiler::register_stage`] / `set_stage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StageBudgetError {
    /// All `STAGES` slots are already registered.
    TableFull,
    /// Requested stage index is `>= STAGES`.
    InvalidIndex,
    /// Sanitized stage tag contained zero valid ASCII identifier bytes.
    EmptyTag,
}

/// Configuration for [`McuStageBudgetProfiler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageBudgetProfilerConfig {
    /// Overall per-frame time budget ceiling in microseconds (`>= 1`).
    pub frame_budget_us: u32,
    /// Overrun threshold in permille (`> 1000`, e.g. `1250` = `125%`) triggering `Critical`.
    pub critical_overrun_permille: u16,
    /// Sliding-window spike count (`>= 1`) triggering `Critical`.
    pub critical_spike_count: u32,
}

impl Default for StageBudgetProfilerConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl StageBudgetProfilerConfig {
    /// Default 50 Hz frame budget (`20_000 us`), `125%` critical overrun, `4` critical spikes.
    pub const fn new() -> Self {
        Self {
            frame_budget_us: DEFAULT_STAGE_FRAME_BUDGET_US,
            critical_overrun_permille: DEFAULT_STAGE_CRITICAL_OVERRUN_PERMILLE,
            critical_spike_count: DEFAULT_STAGE_CRITICAL_SPIKES,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.frame_budget_us == 0 {
            self.frame_budget_us = 1;
        }
        if self.critical_overrun_permille < 1_001 {
            self.critical_overrun_permille = 1_001;
        }
        if self.critical_spike_count == 0 {
            self.critical_spike_count = 1;
        }
        self
    }
}

/// Per-frame classification returned by [`McuStageBudgetProfiler::record`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageBudgetFrameOutcome {
    /// Sum of active stage durations on this frame (saturating `u32`).
    pub frame_total_us: u32,
    /// `true` if `frame_total_us > frame_budget_us` or any active stage exceeded its budget.
    pub is_spike: bool,
    /// Blamed stage index on a spike frame, or [`STAGE_BUDGET_NO_STAGE`] when nominal.
    pub culprit_stage_idx: u8,
}

/// Exact sliding-window `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` latency stats
/// (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageBudgetDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Per-stage snapshot inside [`StageBudgetProfilerSnapshot`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageBudgetSlotSnapshot {
    pub tag: [u8; STAGE_BUDGET_TAG_LEN],
    pub budget_us: u32,
    pub share_permille: u16,
    pub budget_util_permille: u16,
    pub window_overruns: u32,
    pub window_culprit_spikes: u32,
    pub stats: StageBudgetDistStats,
}

impl StageBudgetSlotSnapshot {
    /// Active ASCII prefix of `tag` (up to the first NUL byte).
    #[inline]
    pub fn tag_str(&self) -> &str {
        tag_as_str(&self.tag)
    }
}

/// Complete point-in-time snapshot of [`McuStageBudgetProfiler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageBudgetProfilerSnapshot<const STAGES: usize = DEFAULT_STAGE_BUDGET_STAGES> {
    pub verdict: StageBudgetVerdict,
    pub frame_budget_us: u32,
    pub frame_util_permille: u16,
    pub stage_count: u8,
    pub window_frames: u32,
    pub lifetime_frames: u32,
    pub spike_frame_count: u32,
    pub lifetime_spike_frames: u32,
    pub dominant_avg_stage_idx: u8,
    pub dominant_p99_stage_idx: u8,
    pub worst_spike_stage_idx: u8,
    pub frame_total_us: StageBudgetDistStats,
    pub stages: [StageBudgetSlotSnapshot; STAGES],
}

/// Sanitizes a stage tag into a JSON-safe fixed `[u8; 8]` ASCII identifier (`[A-Za-z0-9_-]`),
/// replacing disallowed bytes with `_` and NUL-padding unused trailing bytes.
pub const fn sanitize_stage_budget_tag(raw: &[u8]) -> [u8; STAGE_BUDGET_TAG_LEN] {
    let mut out = [0u8; STAGE_BUDGET_TAG_LEN];
    let mut i = 0usize;
    let mut o = 0usize;
    while i < raw.len() && o < STAGE_BUDGET_TAG_LEN {
        let b = raw[i];
        if b == 0 {
            break;
        }
        out[o] = if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            b
        } else {
            b'_'
        };
        o += 1;
        i += 1;
    }
    out
}

/// Pure-32-bit utilization permille (`val / budget * 1000`, capped at `10_000` = `1000.0%`).
#[inline]
pub const fn stage_util_permille_u32(val: u32, budget: u32) -> u16 {
    if budget == 0 || val == 0 {
        return 0;
    }
    if val / 10 >= budget {
        return 10_000;
    }
    let bits = 32 - val.leading_zeros();
    let shift = bits.saturating_sub(22);
    let v = val >> shift;
    let b = budget >> shift;
    if b == 0 {
        return 10_000;
    }
    let rounded = (v * 1_000 + (b >> 1)) / b;
    if rounded > 10_000 {
        10_000
    } else {
        rounded as u16
    }
}

/// Zero-alloc `#![no_std]` multi-stage latency profiler & spike-culprit ranker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuStageBudgetProfiler<
    const STAGES: usize = DEFAULT_STAGE_BUDGET_STAGES,
    const W: usize = DEFAULT_STAGE_BUDGET_WINDOW,
> {
    cfg: StageBudgetProfilerConfig,
    stage_count: usize,
    tags: [[u8; STAGE_BUDGET_TAG_LEN]; STAGES],
    budgets: [u32; STAGES],
    stage_rings: [[u32; W]; STAGES],
    frame_ring: [u32; W],
    culprit_ring: [u8; W],
    head: usize,
    count: usize,
    window_spike_frames: u32,
    lifetime_frames: u32,
    lifetime_spike_frames: u32,
    stage_lifetime_max: [u32; STAGES],
    frame_lifetime_max: u32,
}

impl<const STAGES: usize, const W: usize> Default for McuStageBudgetProfiler<STAGES, W> {
    fn default() -> Self {
        Self::new(StageBudgetProfilerConfig::new())
    }
}

impl<const STAGES: usize, const W: usize> McuStageBudgetProfiler<STAGES, W> {
    /// Creates an empty profiler with normalized `cfg`.
    pub const fn new(cfg: StageBudgetProfilerConfig) -> Self {
        Self {
            cfg: cfg.normalized(),
            stage_count: 0,
            tags: [[0; STAGE_BUDGET_TAG_LEN]; STAGES],
            budgets: [0; STAGES],
            stage_rings: [[0; W]; STAGES],
            frame_ring: [0; W],
            culprit_ring: [STAGE_BUDGET_NO_STAGE; W],
            head: 0,
            count: 0,
            window_spike_frames: 0,
            lifetime_frames: 0,
            lifetime_spike_frames: 0,
            stage_lifetime_max: [0; STAGES],
            frame_lifetime_max: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &StageBudgetProfilerConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: StageBudgetProfilerConfig) {
        self.cfg = cfg.normalized();
    }

    #[inline]
    pub fn set_frame_budget_us(&mut self, frame_budget_us: u32) {
        self.cfg.frame_budget_us = if frame_budget_us == 0 {
            1
        } else {
            frame_budget_us
        };
    }

    /// Number of explicitly registered stages (`0..=STAGES`).
    #[inline]
    pub const fn stage_count(&self) -> usize {
        self.stage_count
    }

    /// Appends a named stage with per-stage `budget_us` (`0` = budgetless, counted in frame total).
    pub fn register_stage(
        &mut self,
        tag: &[u8],
        budget_us: u32,
    ) -> Result<usize, StageBudgetError> {
        if self.stage_count >= STAGES {
            return Err(StageBudgetError::TableFull);
        }
        let clean = sanitize_stage_budget_tag(tag);
        if clean[0] == 0 {
            return Err(StageBudgetError::EmptyTag);
        }
        let idx = self.stage_count;
        self.tags[idx] = clean;
        self.budgets[idx] = budget_us;
        self.stage_count += 1;
        Ok(idx)
    }

    /// Configures or updates stage `idx` directly (`idx < STAGES`), advancing `stage_count` if
    /// needed.
    pub fn set_stage(
        &mut self,
        idx: usize,
        tag: &[u8],
        budget_us: u32,
    ) -> Result<(), StageBudgetError> {
        if idx >= STAGES {
            return Err(StageBudgetError::InvalidIndex);
        }
        let clean = sanitize_stage_budget_tag(tag);
        if clean[0] == 0 {
            return Err(StageBudgetError::EmptyTag);
        }
        self.tags[idx] = clean;
        self.budgets[idx] = budget_us;
        if idx + 1 > self.stage_count {
            self.stage_count = idx + 1;
        }
        Ok(())
    }

    /// Clears recorded sliding-window samples and lifetime counters while keeping registered
    /// stages and budgets intact.
    pub fn reset_samples(&mut self) {
        let mut s = 0usize;
        while s < STAGES {
            let mut i = 0usize;
            while i < W {
                self.stage_rings[s][i] = 0;
                i += 1;
            }
            self.stage_lifetime_max[s] = 0;
            s += 1;
        }
        let mut i = 0usize;
        while i < W {
            self.frame_ring[i] = 0;
            self.culprit_ring[i] = STAGE_BUDGET_NO_STAGE;
            i += 1;
        }
        self.head = 0;
        self.count = 0;
        self.window_spike_frames = 0;
        self.lifetime_frames = 0;
        self.lifetime_spike_frames = 0;
        self.frame_lifetime_max = 0;
    }

    /// Ingests one frame's `[u32; STAGES]` microsecond tuple in `O(STAGES)` time.
    pub fn record(&mut self, stage_us: [u32; STAGES]) -> StageBudgetFrameOutcome {
        let active = self.active_stages();
        let mut frame_total_us = 0u32;
        let mut any_stage_over = false;
        let mut best_over_idx = STAGE_BUDGET_NO_STAGE;
        let mut best_over_excess = 0u32;
        let mut best_over_val = 0u32;
        let mut best_raw_idx = STAGE_BUDGET_NO_STAGE;
        let mut best_raw_val = 0u32;

        let mut s = 0usize;
        while s < active {
            let v = stage_us[s];
            frame_total_us = frame_total_us.saturating_add(v);
            if v > self.stage_lifetime_max[s] {
                self.stage_lifetime_max[s] = v;
            }
            if best_raw_idx == STAGE_BUDGET_NO_STAGE || v > best_raw_val {
                best_raw_idx = s as u8;
                best_raw_val = v;
            }
            let budget = self.budgets[s];
            if budget > 0 && v > budget {
                let excess = v - budget;
                if !any_stage_over
                    || excess > best_over_excess
                    || (excess == best_over_excess && v > best_over_val)
                {
                    any_stage_over = true;
                    best_over_idx = s as u8;
                    best_over_excess = excess;
                    best_over_val = v;
                }
            }
            s += 1;
        }

        self.lifetime_frames = self.lifetime_frames.saturating_add(1);
        if frame_total_us > self.frame_lifetime_max {
            self.frame_lifetime_max = frame_total_us;
        }
        let is_spike = any_stage_over || frame_total_us > self.cfg.frame_budget_us;
        let culprit_stage_idx = if !is_spike {
            STAGE_BUDGET_NO_STAGE
        } else if any_stage_over {
            best_over_idx
        } else {
            best_raw_idx
        };
        if is_spike {
            self.lifetime_spike_frames = self.lifetime_spike_frames.saturating_add(1);
        }

        if W > 0 {
            if self.count == W {
                if self.culprit_ring[self.head] != STAGE_BUDGET_NO_STAGE {
                    self.window_spike_frames = self.window_spike_frames.saturating_sub(1);
                }
            } else {
                self.count += 1;
            }
            let mut i = 0usize;
            while i < STAGES {
                self.stage_rings[i][self.head] = if i < active { stage_us[i] } else { 0 };
                i += 1;
            }
            self.frame_ring[self.head] = frame_total_us;
            self.culprit_ring[self.head] = culprit_stage_idx;
            if culprit_stage_idx != STAGE_BUDGET_NO_STAGE {
                self.window_spike_frames = self.window_spike_frames.saturating_add(1);
            }
            self.head += 1;
            if self.head == W {
                self.head = 0;
            }
        }

        StageBudgetFrameOutcome {
            frame_total_us,
            is_spike,
            culprit_stage_idx,
        }
    }

    /// Convenience wrapper accepting a slice of stage durations (missing trailing entries default
    /// to `0`).
    pub fn record_slice(&mut self, stage_us: &[u32]) -> StageBudgetFrameOutcome {
        let mut arr = [0u32; STAGES];
        let lim = if stage_us.len() < STAGES {
            stage_us.len()
        } else {
            STAGES
        };
        let mut i = 0usize;
        while i < lim {
            arr[i] = stage_us[i];
            i += 1;
        }
        self.record(arr)
    }

    /// Captures a full point-in-time snapshot with exact monotonic per-stage quantiles, frame
    /// shares, dominant stage rankings, spike-culprit attribution, and [`StageBudgetVerdict`].
    pub fn snapshot(&self) -> StageBudgetProfilerSnapshot<STAGES> {
        let active = self.active_stages();
        let frame_total_us =
            compute_dist_stats(&self.frame_ring, self.count, self.frame_lifetime_max);
        let frame_util_permille =
            stage_util_permille_u32(frame_total_us.p99, self.cfg.frame_budget_us);

        let mut stages = [StageBudgetSlotSnapshot::default(); STAGES];
        let mut dom_avg_idx = STAGE_BUDGET_NO_STAGE;
        let mut dom_avg_val = 0u32;
        let mut dom_p99_idx = STAGE_BUDGET_NO_STAGE;
        let mut dom_p99_val = 0u32;
        let mut worst_spike_idx = STAGE_BUDGET_NO_STAGE;
        let mut worst_spike_hits = 0u32;
        let mut worst_spike_max = 0u32;

        let mut any_stage_over_p99 = false;
        let mut any_stage_critical_p99 = false;

        let mut s = 0usize;
        while s < active {
            let stats =
                compute_dist_stats(&self.stage_rings[s], self.count, self.stage_lifetime_max[s]);
            let budget = self.budgets[s];
            let share_permille = ratio_to_permille(stats.avg, frame_total_us.avg);
            let budget_util_permille = stage_util_permille_u32(stats.p99, budget);

            let mut window_overruns = 0u32;
            let mut window_culprit_spikes = 0u32;
            let mut i = 0usize;
            while i < self.count {
                if budget > 0 && self.stage_rings[s][i] > budget {
                    window_overruns = window_overruns.saturating_add(1);
                }
                if self.culprit_ring[i] == s as u8 {
                    window_culprit_spikes = window_culprit_spikes.saturating_add(1);
                }
                i += 1;
            }

            if self.count > 0 {
                if dom_avg_idx == STAGE_BUDGET_NO_STAGE || stats.avg > dom_avg_val {
                    dom_avg_idx = s as u8;
                    dom_avg_val = stats.avg;
                }
                if dom_p99_idx == STAGE_BUDGET_NO_STAGE || stats.p99 > dom_p99_val {
                    dom_p99_idx = s as u8;
                    dom_p99_val = stats.p99;
                }
                if window_culprit_spikes > 0
                    && (worst_spike_idx == STAGE_BUDGET_NO_STAGE
                        || window_culprit_spikes > worst_spike_hits
                        || (window_culprit_spikes == worst_spike_hits
                            && stats.max > worst_spike_max))
                {
                    worst_spike_idx = s as u8;
                    worst_spike_hits = window_culprit_spikes;
                    worst_spike_max = stats.max;
                }
                if budget > 0 && stats.p99 > budget {
                    any_stage_over_p99 = true;
                }
                if budget > 0 && budget_util_permille >= self.cfg.critical_overrun_permille {
                    any_stage_critical_p99 = true;
                }
            }

            stages[s] = StageBudgetSlotSnapshot {
                tag: self.tags[s],
                budget_us: budget,
                share_permille,
                budget_util_permille,
                window_overruns,
                window_culprit_spikes,
                stats,
            };
            s += 1;
        }

        let verdict = if self.count == 0 {
            StageBudgetVerdict::Nominal
        } else if frame_util_permille >= self.cfg.critical_overrun_permille
            || self.window_spike_frames >= self.cfg.critical_spike_count
            || any_stage_critical_p99
        {
            StageBudgetVerdict::Critical
        } else if frame_total_us.p99 > self.cfg.frame_budget_us
            || self.window_spike_frames > 0
            || any_stage_over_p99
        {
            StageBudgetVerdict::OverBudget
        } else {
            StageBudgetVerdict::Nominal
        };

        StageBudgetProfilerSnapshot {
            verdict,
            frame_budget_us: self.cfg.frame_budget_us,
            frame_util_permille,
            stage_count: active as u8,
            window_frames: self.count as u32,
            lifetime_frames: self.lifetime_frames,
            spike_frame_count: self.window_spike_frames,
            lifetime_spike_frames: self.lifetime_spike_frames,
            dominant_avg_stage_idx: dom_avg_idx,
            dominant_p99_stage_idx: dom_p99_idx,
            worst_spike_stage_idx: worst_spike_idx,
            frame_total_us,
            stages,
        }
    }

    #[inline]
    const fn active_stages(&self) -> usize {
        if self.stage_count > 0 {
            self.stage_count
        } else {
            STAGES
        }
    }
}

/// Serializes [`StageBudgetProfilerSnapshot`] as compact zero-`core::fmt` JSON for
/// `/v1/vision/stages` (strictly omitting `min` keys).
pub fn write_stage_budget_profiler_json<const STAGES: usize>(
    out: &mut [u8],
    snap: &StageBudgetProfilerSnapshot<STAGES>,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/vision/stages\",\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.byte(b'"')?;
    json_u32(&mut w, b",\"frame_budget_us\":", snap.frame_budget_us)?;
    json_u32(
        &mut w,
        b",\"frame_util_permille\":",
        snap.frame_util_permille as u32,
    )?;
    json_u32(&mut w, b",\"stage_count\":", snap.stage_count as u32)?;
    json_u32(&mut w, b",\"window_frames\":", snap.window_frames)?;
    json_u32(&mut w, b",\"lifetime_frames\":", snap.lifetime_frames)?;
    json_u32(&mut w, b",\"spike_frame_count\":", snap.spike_frame_count)?;
    json_u32(
        &mut w,
        b",\"lifetime_spike_frames\":",
        snap.lifetime_spike_frames,
    )?;
    json_opt_idx(
        &mut w,
        b",\"dominant_avg_stage_idx\":",
        snap.dominant_avg_stage_idx,
    )?;
    json_opt_idx(
        &mut w,
        b",\"dominant_p99_stage_idx\":",
        snap.dominant_p99_stage_idx,
    )?;
    json_opt_idx(
        &mut w,
        b",\"worst_spike_stage_idx\":",
        snap.worst_spike_stage_idx,
    )?;
    w.bytes(b",\"frame_total_us\":")?;
    write_dist_stats_json(&mut w, &snap.frame_total_us)?;
    w.bytes(b",\"stages\":[")?;
    let active = if (snap.stage_count as usize) < STAGES {
        snap.stage_count as usize
    } else {
        STAGES
    };
    let mut s = 0usize;
    while s < active {
        if s > 0 {
            w.byte(b',')?;
        }
        let st = &snap.stages[s];
        json_u32(&mut w, b"{\"idx\":", s as u32)?;
        w.bytes(b",\"tag\":\"")?;
        w.bytes(&st.tag[..tag_len(&st.tag)])?;
        w.byte(b'"')?;
        json_u32(&mut w, b",\"budget_us\":", st.budget_us)?;
        json_u32(&mut w, b",\"share_permille\":", st.share_permille as u32)?;
        json_u32(
            &mut w,
            b",\"budget_util_permille\":",
            st.budget_util_permille as u32,
        )?;
        json_u32(&mut w, b",\"window_overruns\":", st.window_overruns)?;
        json_u32(
            &mut w,
            b",\"window_culprit_spikes\":",
            st.window_culprit_spikes,
        )?;
        w.bytes(b",\"stats\":")?;
        write_dist_stats_json(&mut w, &st.stats)?;
        w.byte(b'}')?;
        s += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}

#[inline]
fn json_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn json_opt_idx(w: &mut ByteWriter<'_>, key: &[u8], idx: u8) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    if idx == STAGE_BUDGET_NO_STAGE {
        w.bytes(b"null")
    } else {
        w.u32(idx as u32)
    }
}

fn write_dist_stats_json(
    w: &mut ByteWriter<'_>,
    stats: &StageBudgetDistStats,
) -> Result<(), WebFrameError> {
    json_u32(w, b"{\"samples\":", stats.samples)?;
    json_u32(w, b",\"avg\":", stats.avg)?;
    json_u32(w, b",\"p50\":", stats.p50)?;
    json_u32(w, b",\"p90\":", stats.p90)?;
    json_u32(w, b",\"p99\":", stats.p99)?;
    json_u32(w, b",\"max\":", stats.max)?;
    json_u32(w, b",\"lifetime_max\":", stats.lifetime_max)?;
    w.byte(b'}')
}

#[inline]
const fn tag_len(tag: &[u8; STAGE_BUDGET_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < STAGE_BUDGET_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; STAGE_BUDGET_TAG_LEN]) -> &str {
    core::str::from_utf8(&tag[..tag_len(tag)]).unwrap_or("")
}

fn compute_dist_stats<const W: usize>(
    ring: &[u32; W],
    count: usize,
    lifetime_max: u32,
) -> StageBudgetDistStats {
    if count == 0 || W == 0 {
        return StageBudgetDistStats {
            samples: 0,
            avg: 0,
            p50: 0,
            p90: 0,
            p99: 0,
            max: 0,
            lifetime_max,
        };
    }
    let n = if count > W { W } else { count };
    let mut sorted = [0u32; W];
    let mut i = 0usize;
    while i < n {
        sorted[i] = ring[i];
        i += 1;
    }

    let mut pos = 1usize;
    while pos < n {
        let key = sorted[pos];
        let mut j = pos;
        while j > 0 && sorted[j - 1] > key {
            sorted[j] = sorted[j - 1];
            j -= 1;
        }
        sorted[j] = key;
        pos += 1;
    }

    let n_u32 = n as u32;
    let mut q_sum = 0u32;
    let mut r_sum = 0u32;
    let mut k = 0usize;
    while k < n {
        let v = sorted[k];
        q_sum = q_sum.saturating_add(v / n_u32);
        r_sum += v % n_u32;
        if r_sum >= n_u32 {
            q_sum = q_sum.saturating_add(1);
            r_sum -= n_u32;
        }
        k += 1;
    }

    StageBudgetDistStats {
        samples: n_u32,
        avg: q_sum,
        p50: sorted[quantile_index(n, 50)],
        p90: sorted[quantile_index(n, 90)],
        p99: sorted[quantile_index(n, 99)],
        max: sorted[n - 1],
        lifetime_max,
    }
}

#[inline]
const fn quantile_index(n: usize, pct: usize) -> usize {
    if n <= 1 {
        return 0;
    }
    let rank = (n.saturating_mul(pct).saturating_add(99)) / 100;
    if rank == 0 {
        0
    } else if rank >= n {
        n - 1
    } else {
        rank - 1
    }
}
