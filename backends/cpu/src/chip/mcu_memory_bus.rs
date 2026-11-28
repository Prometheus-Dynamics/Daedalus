//! Zero-alloc, zero-`unsafe`, zero-float, `#![no_std]` shared external-memory/DMA bus-utilization
//! & internal-SRAM / external-RAM high-water-mark guard ([`McuMemoryBusGuard`]).
//!
//! Tracks per-frame aggregate bus throughput (`KiB/s`) across 5 standard DMA/compute channels
//! (`[csi, ppa, dsi, vision, net]`), bus utilization in permille, rolling `AVG / P50 / P90 / P99 /
//! MAX` throughput & utilization windows (strictly omitting `min`), dominant consumer attribution
//! on the worst-case peak bus frame, and monotonic L2 / PSRAM heap high-water marks with
//! fail-loud [`MemoryPressure`] classification.

use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::throughput::rate_per_sec_from_us;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default sliding-window depth (`32` frames).
pub const DEFAULT_MEMORY_BUS_WINDOW: usize = 32;
/// Number of tracked DMA/memory-bus channels (`[csi, ppa, dsi, vision, net]`).
pub const MEMORY_BUS_CHANNELS: usize = 5;
/// Canonical names for the 5 tracked memory-bus channels.
pub const MEMORY_BUS_CHANNEL_NAMES: [&str; MEMORY_BUS_CHANNELS] =
    ["csi", "ppa", "dsi", "vision", "net"];

/// Canonical memory-bus consumer channel index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum MemoryBusChannel {
    Csi = 0,
    Ppa = 1,
    Dsi = 2,
    Vision = 3,
    Net = 4,
}

impl MemoryBusChannel {
    /// Converts a channel index (`0..5`) into a [`MemoryBusChannel`].
    #[inline]
    pub const fn from_index(idx: usize) -> Option<Self> {
        match idx {
            0 => Some(Self::Csi),
            1 => Some(Self::Ppa),
            2 => Some(Self::Dsi),
            3 => Some(Self::Vision),
            4 => Some(Self::Net),
            _ => None,
        }
    }

    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        MEMORY_BUS_CHANNEL_NAMES[self as usize]
    }
}

/// Fail-loud memory & bus pressure level classified by [`McuMemoryBusGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MemoryPressure {
    /// Bus utilization and L2/PSRAM headroom are comfortably within limits.
    Nominal,
    /// Bus utilization reached `warn_bus_permille` or L2/PSRAM free headroom dropped to `<= 2x`
    /// the OOM floor.
    HighWater,
    /// Aggregate memory-bus utilization reached or exceeded `sat_bus_permille`.
    BusSaturated,
    /// Free L2 SRAM or PSRAM dropped to or below the configured OOM floor (`oom_free_*_kb`).
    OomImminent,
}

impl MemoryPressure {
    /// Stable lowercase identifier for telemetry / JSON export.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::HighWater => "high_water",
            Self::BusSaturated => "bus_saturated",
            Self::OomImminent => "oom_imminent",
        }
    }
}

/// Pure-integer bus bandwidth & memory headroom configuration for [`McuMemoryBusGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuMemoryBusConfig {
    /// Effective shared memory-bus bandwidth ceiling in `KiB/s`.
    pub bus_cap_kb_per_s: u32,
    /// Total internal L2 SRAM budget in `KiB` (`0` disables L2 OOM checks).
    pub l2_total_kb: u32,
    /// Total external PSRAM budget in `KiB` (`0` disables PSRAM OOM checks).
    pub psram_total_kb: u32,
    /// Bus utilization warning threshold in permille (e.g., `700` = `70.0%`).
    pub warn_bus_permille: u16,
    /// Bus utilization saturation threshold in permille (e.g., `900` = `90.0%`).
    pub sat_bus_permille: u16,
    /// Free L2 SRAM floor in `KiB` at or below which [`MemoryPressure::OomImminent`] triggers.
    pub oom_free_l2_kb: u32,
    /// Free PSRAM floor in `KiB` at or below which [`MemoryPressure::OomImminent`] triggers.
    pub oom_free_psram_kb: u32,
}

impl Default for McuMemoryBusConfig {
    fn default() -> Self {
        Self {
            bus_cap_kb_per_s: 1_000_000,
            l2_total_kb: 768,
            psram_total_kb: 32_768,
            warn_bus_permille: 700,
            sat_bus_permille: 900,
            oom_free_l2_kb: 64,
            oom_free_psram_kb: 2_048,
        }
    }
}

/// Snapshot of the worst-case peak bus-throughput frame and its dominant channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeakBusFrame {
    /// 1-based monotonic frame sequence on which `throughput_kb_per_s` peaked (`0` if empty).
    pub seq: u32,
    /// Peak aggregate memory-bus throughput in `KiB/s`.
    pub throughput_kb_per_s: u32,
    /// Bus utilization on that peak frame in permille (`1000` = `100.0%`).
    pub util_permille: u16,
    /// Per-channel `KiB` transferred on the peak frame (`[csi, ppa, dsi, vision, net]`).
    pub channel_kb: [u32; MEMORY_BUS_CHANNELS],
    /// Index (`0..5`) of the largest contributing bus channel on the peak frame.
    pub dominant_channel_idx: u8,
    /// `KiB` transferred by the dominant channel on the peak frame.
    pub dominant_channel_kb: u32,
    /// Share of the dominant channel relative to total peak-frame traffic in permille (`0..=1000`).
    pub dominant_share_permille: u16,
}

impl PeakBusFrame {
    /// Canonical name of `dominant_channel_idx`.
    #[inline]
    pub const fn dominant_channel_name(&self) -> &'static str {
        let idx = self.dominant_channel_idx as usize;
        if idx < MEMORY_BUS_CHANNELS {
            MEMORY_BUS_CHANNEL_NAMES[idx]
        } else {
            ""
        }
    }
}

/// Complete aggregate snapshot of [`McuMemoryBusGuard`] state, peak marks, and rolling windows
/// (strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuMemoryBusSummary {
    pub pressure: MemoryPressure,
    pub frames: u32,
    pub high_water_events: u32,
    pub bus_sat_events: u32,
    pub oom_events: u32,
    pub last_throughput_kb_per_s: u32,
    pub last_util_permille: u16,
    pub last_l2_used_kb: u32,
    pub last_l2_free_kb: u32,
    pub peak_l2_used_kb: u32,
    pub peak_l2_util_permille: u16,
    pub last_psram_used_kb: u32,
    pub last_psram_free_kb: u32,
    pub peak_psram_used_kb: u32,
    pub peak_psram_util_permille: u16,
    pub peak_frame: PeakBusFrame,
    pub throughput_stats: StageWindowStats,
    pub util_stats: StageWindowStats,
}

/// Zero-alloc `#![no_std]` pure-integer memory-bus utilization & heap high-water-mark guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuMemoryBusGuard<const WINDOW: usize = DEFAULT_MEMORY_BUS_WINDOW> {
    cfg: McuMemoryBusConfig,
    throughput_window: StageWindow<WINDOW>,
    util_window: StageWindow<WINDOW>,
    frames: u32,
    high_water_events: u32,
    bus_sat_events: u32,
    oom_events: u32,
    last_pressure: MemoryPressure,
    last_throughput_kb_per_s: u32,
    last_util_permille: u16,
    last_l2_used_kb: u32,
    peak_l2_used_kb: u32,
    last_psram_used_kb: u32,
    peak_psram_used_kb: u32,
    peak_frame: PeakBusFrame,
}

impl Default for McuMemoryBusGuard<DEFAULT_MEMORY_BUS_WINDOW> {
    fn default() -> Self {
        Self::new(McuMemoryBusConfig::default())
    }
}

impl<const WINDOW: usize> McuMemoryBusGuard<WINDOW> {
    /// Creates an empty memory-bus guard (`const fn` for `static` or stack placement).
    pub const fn new(cfg: McuMemoryBusConfig) -> Self {
        Self {
            cfg,
            throughput_window: StageWindow::new(),
            util_window: StageWindow::new(),
            frames: 0,
            high_water_events: 0,
            bus_sat_events: 0,
            oom_events: 0,
            last_pressure: MemoryPressure::Nominal,
            last_throughput_kb_per_s: 0,
            last_util_permille: 0,
            last_l2_used_kb: 0,
            peak_l2_used_kb: 0,
            last_psram_used_kb: 0,
            peak_psram_used_kb: 0,
            peak_frame: PeakBusFrame {
                seq: 0,
                throughput_kb_per_s: 0,
                util_permille: 0,
                channel_kb: [0; MEMORY_BUS_CHANNELS],
                dominant_channel_idx: 0,
                dominant_channel_kb: 0,
                dominant_share_permille: 0,
            },
        }
    }

    /// Resets all rolling windows, high-water marks, and event counters while preserving config.
    pub fn reset(&mut self) {
        self.throughput_window.reset();
        self.util_window.reset();
        self.frames = 0;
        self.high_water_events = 0;
        self.bus_sat_events = 0;
        self.oom_events = 0;
        self.last_pressure = MemoryPressure::Nominal;
        self.last_throughput_kb_per_s = 0;
        self.last_util_permille = 0;
        self.last_l2_used_kb = 0;
        self.peak_l2_used_kb = 0;
        self.last_psram_used_kb = 0;
        self.peak_psram_used_kb = 0;
        self.peak_frame = PeakBusFrame {
            seq: 0,
            throughput_kb_per_s: 0,
            util_permille: 0,
            channel_kb: [0; MEMORY_BUS_CHANNELS],
            dominant_channel_idx: 0,
            dominant_channel_kb: 0,
            dominant_share_permille: 0,
        };
    }

    #[inline]
    pub const fn config(&self) -> McuMemoryBusConfig {
        self.cfg
    }

    /// Records one frame's per-channel memory-bus traffic (`[csi_kb, ppa_kb, dsi_kb, vision_kb,
    /// net_kb]`), `frame_period_us`, and current L2 SRAM / PSRAM usage (`KiB`).
    ///
    /// Pure `u32` arithmetic (zero float, zero `div64`, zero allocation).
    pub fn record_frame(
        &mut self,
        frame_period_us: u32,
        channel_kb: [u32; MEMORY_BUS_CHANNELS],
        l2_used_kb: u32,
        psram_used_kb: u32,
    ) -> MemoryPressure {
        let is_first = self.frames == 0;
        self.frames = self.frames.saturating_add(1);

        let mut total_kb = 0u32;
        let mut dom_idx = 0usize;
        let mut dom_kb = 0u32;
        let mut i = 0;
        while i < MEMORY_BUS_CHANNELS {
            let v = channel_kb[i];
            total_kb = total_kb.saturating_add(v);
            if i == 0 || v > dom_kb {
                dom_idx = i;
                dom_kb = v;
            }
            i += 1;
        }

        let throughput_kb_per_s = rate_per_sec_from_us(total_kb, frame_period_us);
        let util_permille = permille_u32_capped(throughput_kb_per_s, self.cfg.bus_cap_kb_per_s);

        self.throughput_window.record(throughput_kb_per_s);
        self.util_window.record(u32::from(util_permille));

        self.last_throughput_kb_per_s = throughput_kb_per_s;
        self.last_util_permille = util_permille;
        self.last_l2_used_kb = l2_used_kb;
        self.last_psram_used_kb = psram_used_kb;

        if l2_used_kb > self.peak_l2_used_kb {
            self.peak_l2_used_kb = l2_used_kb;
        }
        if psram_used_kb > self.peak_psram_used_kb {
            self.peak_psram_used_kb = psram_used_kb;
        }

        if is_first || throughput_kb_per_s > self.peak_frame.throughput_kb_per_s {
            let share = permille_u32_capped(dom_kb, total_kb);
            self.peak_frame = PeakBusFrame {
                seq: self.frames,
                throughput_kb_per_s,
                util_permille,
                channel_kb,
                dominant_channel_idx: dom_idx as u8,
                dominant_channel_kb: dom_kb,
                dominant_share_permille: if share > 1000 { 1000 } else { share },
            };
        }

        let l2_free_kb = self.cfg.l2_total_kb.saturating_sub(l2_used_kb);
        let psram_free_kb = self.cfg.psram_total_kb.saturating_sub(psram_used_kb);

        let l2_oom = self.cfg.l2_total_kb > 0 && l2_free_kb <= self.cfg.oom_free_l2_kb;
        let psram_oom = self.cfg.psram_total_kb > 0 && psram_free_kb <= self.cfg.oom_free_psram_kb;
        let oom_imminent = l2_oom || psram_oom;

        let bus_saturated = self.cfg.bus_cap_kb_per_s > 0
            && self.cfg.sat_bus_permille > 0
            && util_permille >= self.cfg.sat_bus_permille;

        let bus_warn = self.cfg.bus_cap_kb_per_s > 0
            && self.cfg.warn_bus_permille > 0
            && util_permille >= self.cfg.warn_bus_permille;
        let l2_warn = self.cfg.l2_total_kb > 0
            && self.cfg.oom_free_l2_kb > 0
            && l2_free_kb <= self.cfg.oom_free_l2_kb.saturating_mul(2);
        let psram_warn = self.cfg.psram_total_kb > 0
            && self.cfg.oom_free_psram_kb > 0
            && psram_free_kb <= self.cfg.oom_free_psram_kb.saturating_mul(2);

        if oom_imminent {
            self.oom_events = self.oom_events.saturating_add(1);
        }
        if bus_saturated {
            self.bus_sat_events = self.bus_sat_events.saturating_add(1);
        }

        let pressure = if oom_imminent {
            MemoryPressure::OomImminent
        } else if bus_saturated {
            MemoryPressure::BusSaturated
        } else if bus_warn || l2_warn || psram_warn {
            self.high_water_events = self.high_water_events.saturating_add(1);
            MemoryPressure::HighWater
        } else {
            MemoryPressure::Nominal
        };

        self.last_pressure = pressure;
        pressure
    }

    #[inline]
    pub const fn frames(&self) -> u32 {
        self.frames
    }

    #[inline]
    pub const fn pressure(&self) -> MemoryPressure {
        self.last_pressure
    }

    #[inline]
    pub const fn high_water_events(&self) -> u32 {
        self.high_water_events
    }

    #[inline]
    pub const fn bus_sat_events(&self) -> u32 {
        self.bus_sat_events
    }

    #[inline]
    pub const fn oom_events(&self) -> u32 {
        self.oom_events
    }

    #[inline]
    pub const fn last_throughput_kb_per_s(&self) -> u32 {
        self.last_throughput_kb_per_s
    }

    #[inline]
    pub const fn last_util_permille(&self) -> u16 {
        self.last_util_permille
    }

    #[inline]
    pub const fn peak_l2_used_kb(&self) -> u32 {
        self.peak_l2_used_kb
    }

    #[inline]
    pub const fn peak_psram_used_kb(&self) -> u32 {
        self.peak_psram_used_kb
    }

    #[inline]
    pub const fn peak_frame(&self) -> PeakBusFrame {
        self.peak_frame
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for aggregate bus throughput (`KiB/s`).
    #[inline]
    pub fn throughput_stats(&self) -> StageWindowStats {
        self.throughput_window.summary()
    }

    /// Sliding-window `AVG / P50 / P90 / P99 / MAX` for bus utilization (`permille`).
    #[inline]
    pub fn util_stats(&self) -> StageWindowStats {
        self.util_window.summary()
    }

    /// Returns a full snapshot of bus pressure, peak marks, dominant consumer, and rolling stats.
    pub fn summary(&self) -> McuMemoryBusSummary {
        let last_l2_free_kb = self.cfg.l2_total_kb.saturating_sub(self.last_l2_used_kb);
        let last_psram_free_kb = self
            .cfg
            .psram_total_kb
            .saturating_sub(self.last_psram_used_kb);
        McuMemoryBusSummary {
            pressure: self.last_pressure,
            frames: self.frames,
            high_water_events: self.high_water_events,
            bus_sat_events: self.bus_sat_events,
            oom_events: self.oom_events,
            last_throughput_kb_per_s: self.last_throughput_kb_per_s,
            last_util_permille: self.last_util_permille,
            last_l2_used_kb: self.last_l2_used_kb,
            last_l2_free_kb,
            peak_l2_used_kb: self.peak_l2_used_kb,
            peak_l2_util_permille: permille_u32_capped(self.peak_l2_used_kb, self.cfg.l2_total_kb),
            last_psram_used_kb: self.last_psram_used_kb,
            last_psram_free_kb,
            peak_psram_used_kb: self.peak_psram_used_kb,
            peak_psram_util_permille: permille_u32_capped(
                self.peak_psram_used_kb,
                self.cfg.psram_total_kb,
            ),
            peak_frame: self.peak_frame,
            throughput_stats: self.throughput_window.summary(),
            util_stats: self.util_window.summary(),
        }
    }

    /// Zero-`core::fmt`, zero-alloc JSON export (strictly omitting any `min` metric keys).
    pub fn write_memory_bus_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_memory_bus_json(self, out)
    }
}

/// Zero-`core::fmt`, zero-alloc JSON serializer for [`McuMemoryBusGuard`] (strictly omitting any
/// `min` metric keys).
pub fn write_memory_bus_json<const WINDOW: usize>(
    guard: &McuMemoryBusGuard<WINDOW>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    let s = guard.summary();
    let cfg = guard.config();
    let pf = s.peak_frame;

    w.bytes(b"{\"pressure\":\"")?;
    w.bytes(s.pressure.as_str().as_bytes())?;
    w.bytes(b"\",\"frames\":")?;
    w.u32(s.frames)?;
    w.bytes(b",\"high_water_events\":")?;
    w.u32(s.high_water_events)?;
    w.bytes(b",\"bus_sat_events\":")?;
    w.u32(s.bus_sat_events)?;
    w.bytes(b",\"oom_events\":")?;
    w.u32(s.oom_events)?;
    w.bytes(b",\"bus_cap_kb_per_s\":")?;
    w.u32(cfg.bus_cap_kb_per_s)?;
    w.bytes(b",\"warn_bus_permille\":")?;
    w.u32(u32::from(cfg.warn_bus_permille))?;
    w.bytes(b",\"sat_bus_permille\":")?;
    w.u32(u32::from(cfg.sat_bus_permille))?;
    w.bytes(b",\"last_throughput_kb_per_s\":")?;
    w.u32(s.last_throughput_kb_per_s)?;
    w.bytes(b",\"last_util_permille\":")?;
    w.u32(u32::from(s.last_util_permille))?;

    w.bytes(b",\"l2\":{\"total_kb\":")?;
    w.u32(cfg.l2_total_kb)?;
    w.bytes(b",\"used_kb\":")?;
    w.u32(s.last_l2_used_kb)?;
    w.bytes(b",\"free_kb\":")?;
    w.u32(s.last_l2_free_kb)?;
    w.bytes(b",\"peak_used_kb\":")?;
    w.u32(s.peak_l2_used_kb)?;
    w.bytes(b",\"peak_util_permille\":")?;
    w.u32(u32::from(s.peak_l2_util_permille))?;
    w.bytes(b",\"oom_free_kb\":")?;
    w.u32(cfg.oom_free_l2_kb)?;

    w.bytes(b"},\"psram\":{\"total_kb\":")?;
    w.u32(cfg.psram_total_kb)?;
    w.bytes(b",\"used_kb\":")?;
    w.u32(s.last_psram_used_kb)?;
    w.bytes(b",\"free_kb\":")?;
    w.u32(s.last_psram_free_kb)?;
    w.bytes(b",\"peak_used_kb\":")?;
    w.u32(s.peak_psram_used_kb)?;
    w.bytes(b",\"peak_util_permille\":")?;
    w.u32(u32::from(s.peak_psram_util_permille))?;
    w.bytes(b",\"oom_free_kb\":")?;
    w.u32(cfg.oom_free_psram_kb)?;

    w.bytes(b"},\"peak_bus_frame\":{\"seq\":")?;
    w.u32(pf.seq)?;
    w.bytes(b",\"throughput_kb_per_s\":")?;
    w.u32(pf.throughput_kb_per_s)?;
    w.bytes(b",\"util_permille\":")?;
    w.u32(u32::from(pf.util_permille))?;
    w.bytes(b",\"dominant_channel_idx\":")?;
    w.u32(u32::from(pf.dominant_channel_idx))?;
    w.bytes(b",\"dominant_channel\":\"")?;
    w.bytes(pf.dominant_channel_name().as_bytes())?;
    w.bytes(b"\",\"dominant_channel_kb\":")?;
    w.u32(pf.dominant_channel_kb)?;
    w.bytes(b",\"dominant_share_permille\":")?;
    w.u32(u32::from(pf.dominant_share_permille))?;
    w.bytes(b",\"channels_kb\":[")?;
    let mut i = 0;
    while i < MEMORY_BUS_CHANNELS {
        if i > 0 {
            w.byte(b',')?;
        }
        w.u32(pf.channel_kb[i])?;
        i += 1;
    }
    w.bytes(b"]},\"throughput_kb_per_s\":")?;
    write_window_stats_json(&mut w, &s.throughput_stats)?;
    w.bytes(b",\"util_permille\":")?;
    write_window_stats_json(&mut w, &s.util_stats)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn permille_u32_capped(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    let val = if num <= (u32::MAX / 1000) {
        match (num * 1000).checked_div(den) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match ((num >> 10) * 1000).checked_div(den >> 10) {
            Some(v) => v,
            None => u16::MAX as u32,
        }
    };
    if val > u16::MAX as u32 {
        u16::MAX
    } else {
        val as u16
    }
}
