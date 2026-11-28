//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! real-time hardware interrupt / DMA-callback latency & storm monitor ([`McuIsrLatencyMonitor`]).
//!
//! Tracks up to `IRQS` interrupt sources (e.g. CSI SOF, DMA, VSYNC, UART, EMAC, timer) in
//! lockstep rolling windows plus lifetime totals:
//! - Per-IRQ sanitized ASCII `tag`, `fire_count`, `overrun_count`, `missed_count`, and lockstep
//!   double-buffered [`LogLinearHist`] `handler_us` (`AVG / P50 / P90 / P99 / MAX` +
//!   `lifetime_max`, strictly omitting `min`),
//! - Aggregate pure-32-bit `isr_duty_permille` (fraction of CPU window spent inside ISRs),
//!   `worst_irq_idx`, and non-latching [`IsrVerdict`] (`Quiet | Busy | Storm`), and
//! - Zero-`core::fmt` `/v1/isr/health` JSON via [`write_isr_latency_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_ISR_IRQS: usize = 8;
pub const DEFAULT_ISR_OCTAVES: usize = 16;
pub const DEFAULT_ISR_WINDOW: u32 = 120;
pub const DEFAULT_ISR_OVERRUN_BUDGET_US: u32 = 250;
pub const DEFAULT_ISR_BUSY_DUTY_PERMILLE: u16 = 100;
pub const DEFAULT_ISR_STORM_DUTY_PERMILLE: u16 = 300;
pub const DEFAULT_ISR_BUSY_HANDLER_P99_US: u32 = 200;
pub const DEFAULT_ISR_STORM_HANDLER_P99_US: u32 = 1_000;
pub const DEFAULT_ISR_BUSY_OVERRUNS: u32 = 1;
pub const DEFAULT_ISR_STORM_OVERRUNS: u32 = 5;
pub const DEFAULT_ISR_BUSY_MISSED: u32 = 1;
pub const DEFAULT_ISR_STORM_MISSED: u32 = 2;
pub const ISR_IRQ_TAG_LEN: usize = 12;
pub const ISR_NO_IRQ: u8 = u8::MAX;

/// Non-latching real-time ISR latency & interrupt-storm verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum IsrVerdict {
    #[default]
    Quiet = 0,
    Busy = 1,
    Storm = 2,
}

impl IsrVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quiet => "quiet",
            Self::Busy => "busy",
            Self::Storm => "storm",
        }
    }
}

/// Errors returned by [`McuIsrLatencyMonitor`] IRQ slot operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum IsrMonitorError {
    InvalidIrqIndex,
}

/// Configuration for [`McuIsrLatencyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsrLatencyConfig {
    pub default_overrun_budget_us: u32,
    pub busy_duty_permille: u16,
    pub storm_duty_permille: u16,
    pub busy_handler_p99_us: u32,
    pub storm_handler_p99_us: u32,
    pub busy_overruns: u32,
    pub storm_overruns: u32,
    pub busy_missed: u32,
    pub storm_missed: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for IsrLatencyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl IsrLatencyConfig {
    pub const fn new() -> Self {
        Self {
            default_overrun_budget_us: DEFAULT_ISR_OVERRUN_BUDGET_US,
            busy_duty_permille: DEFAULT_ISR_BUSY_DUTY_PERMILLE,
            storm_duty_permille: DEFAULT_ISR_STORM_DUTY_PERMILLE,
            busy_handler_p99_us: DEFAULT_ISR_BUSY_HANDLER_P99_US,
            storm_handler_p99_us: DEFAULT_ISR_STORM_HANDLER_P99_US,
            busy_overruns: DEFAULT_ISR_BUSY_OVERRUNS,
            storm_overruns: DEFAULT_ISR_STORM_OVERRUNS,
            busy_missed: DEFAULT_ISR_BUSY_MISSED,
            storm_missed: DEFAULT_ISR_STORM_MISSED,
            window_samples: DEFAULT_ISR_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-ISR firing observation fed to [`McuIsrLatencyMonitor::record_irq`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IsrFireSample {
    pub irq_idx: usize,
    pub handler_us: u32,
    pub missed: u16,
    pub now_us: u32,
}

/// Per-IRQ or aggregate rolling/lifetime counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IrqCounts {
    pub fire_count: u32,
    pub overrun_count: u32,
    pub missed_count: u32,
    pub total_handler_us: u32,
}

impl IrqCounts {
    pub const EMPTY: Self = Self {
        fire_count: 0,
        overrun_count: 0,
        missed_count: 0,
        total_handler_us: 0,
    };

    #[inline]
    fn record(&mut self, handler_us: u32, overrun: bool, missed: u16) {
        self.fire_count = self.fire_count.saturating_add(1);
        if overrun {
            self.overrun_count = self.overrun_count.saturating_add(1);
        }
        self.missed_count = self.missed_count.saturating_add(u32::from(missed));
        self.total_handler_us = self.total_handler_us.saturating_add(handler_us);
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` handler latency summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IsrDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl IsrDistStats {
    #[inline]
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Point-in-time snapshot of one registered hardware IRQ source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IrqSlotSnapshot {
    pub index: u8,
    pub enabled: bool,
    pub tag: [u8; ISR_IRQ_TAG_LEN],
    pub tag_len: u8,
    pub overrun_budget_us: u32,
    pub fire_count: u32,
    pub overrun_count: u32,
    pub missed_count: u32,
    pub handler_us: IsrDistStats,
    pub lifetime: IrqCounts,
}

impl IrqSlotSnapshot {
    #[inline]
    pub fn tag_str(&self) -> &str {
        let len = (self.tag_len as usize).min(ISR_IRQ_TAG_LEN);
        core::str::from_utf8(&self.tag[..len]).unwrap_or("irq")
    }
}

/// Complete point-in-time snapshot of [`McuIsrLatencyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsrLatencySnapshot<const IRQS: usize = DEFAULT_ISR_IRQS> {
    pub verdict: IsrVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub enabled_irqs: u8,
    pub total_fires: u32,
    pub total_overruns: u32,
    pub total_missed: u32,
    pub total_handler_us: u32,
    pub isr_duty_permille: u16,
    pub worst_irq_idx: u8,
    pub worst_p99_us: u32,
    pub lifetime: IrqCounts,
    pub irqs: [IrqSlotSnapshot; IRQS],
}

impl<const IRQS: usize> IsrLatencySnapshot<IRQS> {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_isr_latency_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IrqSlot<const OCTAVES: usize> {
    enabled: bool,
    tag: [u8; ISR_IRQ_TAG_LEN],
    tag_len: u8,
    overrun_budget_us: u32,
    active: IrqCounts,
    published: IrqCounts,
    lifetime: IrqCounts,
    active_hist: LogLinearHist<OCTAVES>,
    published_hist: LogLinearHist<OCTAVES>,
    lifetime_max_us: u32,
}

impl<const OCTAVES: usize> IrqSlot<OCTAVES> {
    const fn new(base_shift: u8) -> Self {
        let h = LogLinearHist::with_base_shift(base_shift);
        Self {
            enabled: false,
            tag: [0u8; ISR_IRQ_TAG_LEN],
            tag_len: 0,
            overrun_budget_us: 0,
            active: IrqCounts::EMPTY,
            published: IrqCounts::EMPTY,
            lifetime: IrqCounts::EMPTY,
            active_hist: h,
            published_hist: h,
            lifetime_max_us: 0,
        }
    }
}

/// Sanitizes `raw` into up to [`ISR_IRQ_TAG_LEN`] JSON-safe ASCII bytes (`[a-z0-9_-]`).
pub const fn sanitize_isr_irq_tag(raw: &[u8]) -> ([u8; ISR_IRQ_TAG_LEN], u8) {
    let mut out = [0u8; ISR_IRQ_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < ISR_IRQ_TAG_LEN {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else if matches!(b, b' ' | b'.' | b'/' | b':') {
            b'_'
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    if len == 0 {
        return (*b"irq\0\0\0\0\0\0\0\0\0", 3);
    }
    (out, len as u8)
}

const fn default_irq_tag(idx: usize) -> ([u8; ISR_IRQ_TAG_LEN], u8) {
    let mut out = *b"irq00\0\0\0\0\0\0\0";
    if idx < 10 {
        out[3] = b'0' + idx as u8;
        (out, 4)
    } else {
        out[3] = b'0' + ((idx / 10) % 10) as u8;
        out[4] = b'0' + (idx % 10) as u8;
        (out, 5)
    }
}

/// Zero-alloc `#![no_std]` real-time hardware interrupt / DMA-callback latency & storm monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuIsrLatencyMonitor<
    const IRQS: usize = DEFAULT_ISR_IRQS,
    const OCTAVES: usize = DEFAULT_ISR_OCTAVES,
> {
    cfg: IsrLatencyConfig,
    windows_completed: u32,
    active_has_start: bool,
    active_start_us: u32,
    active_end_us: u32,
    published_elapsed_us: u32,
    active_agg: IrqCounts,
    published_agg: IrqCounts,
    lifetime_agg: IrqCounts,
    irqs: [IrqSlot<OCTAVES>; IRQS],
}

impl Default for McuIsrLatencyMonitor<DEFAULT_ISR_IRQS, DEFAULT_ISR_OCTAVES> {
    fn default() -> Self {
        Self::new(IsrLatencyConfig::default())
    }
}

impl<const IRQS: usize, const OCTAVES: usize> McuIsrLatencyMonitor<IRQS, OCTAVES> {
    pub const fn new(cfg: IsrLatencyConfig) -> Self {
        let cfg = sanitize_config(cfg);
        Self {
            cfg,
            windows_completed: 0,
            active_has_start: false,
            active_start_us: 0,
            active_end_us: 0,
            published_elapsed_us: 0,
            active_agg: IrqCounts::EMPTY,
            published_agg: IrqCounts::EMPTY,
            lifetime_agg: IrqCounts::EMPTY,
            irqs: [IrqSlot::new(cfg.base_shift); IRQS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &IsrLatencyConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: IsrLatencyConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Registers IRQ slot `irq_idx` with sanitized ASCII `tag` and optional per-IRQ
    /// `overrun_budget_us` (`0` uses `config().default_overrun_budget_us`).
    pub fn register_irq(
        &mut self,
        irq_idx: usize,
        tag: &[u8],
        overrun_budget_us: u32,
    ) -> Result<(), IsrMonitorError> {
        if irq_idx >= IRQS {
            return Err(IsrMonitorError::InvalidIrqIndex);
        }
        let (clean, len) = sanitize_isr_irq_tag(tag);
        let slot = &mut self.irqs[irq_idx];
        slot.enabled = true;
        slot.tag = clean;
        slot.tag_len = len;
        slot.overrun_budget_us = overrun_budget_us;
        Ok(())
    }

    pub fn disable_irq(&mut self, irq_idx: usize) -> Result<(), IsrMonitorError> {
        if irq_idx >= IRQS {
            return Err(IsrMonitorError::InvalidIrqIndex);
        }
        self.irqs[irq_idx].enabled = false;
        Ok(())
    }

    /// Records one hardware interrupt or DMA callback execution, updates lockstep rolling windows,
    /// and returns the current non-latching [`IsrVerdict`].
    pub fn record_irq(&mut self, s: IsrFireSample) -> Result<IsrVerdict, IsrMonitorError> {
        if s.irq_idx >= IRQS {
            return Err(IsrMonitorError::InvalidIrqIndex);
        }
        if !self.active_has_start {
            self.active_start_us = s.now_us;
            self.active_has_start = true;
        }
        self.active_end_us = s.now_us;

        let default_budget = self.cfg.default_overrun_budget_us;
        let slot = &mut self.irqs[s.irq_idx];
        if !slot.enabled {
            slot.enabled = true;
            if slot.tag_len == 0 {
                let (tag, len) = default_irq_tag(s.irq_idx);
                slot.tag = tag;
                slot.tag_len = len;
            }
        }
        let budget = if slot.overrun_budget_us > 0 {
            slot.overrun_budget_us
        } else {
            default_budget
        };
        let overrun = budget > 0 && s.handler_us > budget;

        slot.active.record(s.handler_us, overrun, s.missed);
        slot.lifetime.record(s.handler_us, overrun, s.missed);
        slot.active_hist.record(s.handler_us);
        if s.handler_us > slot.lifetime_max_us {
            slot.lifetime_max_us = s.handler_us;
        }

        self.active_agg.record(s.handler_us, overrun, s.missed);
        self.lifetime_agg.record(s.handler_us, overrun, s.missed);

        if self.active_agg.fire_count >= self.cfg.window_samples {
            self.published_agg = self.active_agg;
            self.active_agg = IrqCounts::EMPTY;
            self.published_elapsed_us = elapsed_us_since(self.active_end_us, self.active_start_us);
            self.active_start_us = self.active_end_us;
            for q in &mut self.irqs {
                q.published = q.active;
                q.active = IrqCounts::EMPTY;
                q.published_hist = q.active_hist;
                q.active_hist.reset();
            }
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        Ok(self.verdict())
    }

    #[inline]
    pub fn verdict(&self) -> IsrVerdict {
        let agg = self.window_agg();
        let duty_pm = permille_u32(agg.total_handler_us, self.window_elapsed_us());
        let (_, worst_p99) = self.find_worst_irq();
        classify_verdict(&self.cfg, &agg, duty_pm, worst_p99)
    }

    pub fn snapshot(&self) -> IsrLatencySnapshot<IRQS> {
        let use_pub = self.windows_completed > 0;
        let agg = self.window_agg();
        let duty_pm = permille_u32(agg.total_handler_us, self.window_elapsed_us());

        let mut out = [IrqSlotSnapshot::default(); IRQS];
        let mut enabled_irqs = 0u8;
        let mut worst_irq_idx = ISR_NO_IRQ;
        let mut worst_p99_us = 0u32;
        let mut worst_max_us = 0u32;
        let mut worst_overruns = 0u32;

        for (i, slot) in self.irqs.iter().enumerate() {
            if slot.enabled {
                enabled_irqs = enabled_irqs.saturating_add(1);
            }
            let wc = if use_pub { slot.published } else { slot.active };
            let hist = if use_pub {
                &slot.published_hist
            } else {
                &slot.active_hist
            };
            let dist = IsrDistStats::from_hist(hist, slot.lifetime_max_us);
            if slot.enabled && dist.samples > 0 {
                let better = worst_irq_idx == ISR_NO_IRQ
                    || dist.p99 > worst_p99_us
                    || (dist.p99 == worst_p99_us && dist.max > worst_max_us)
                    || (dist.p99 == worst_p99_us
                        && dist.max == worst_max_us
                        && wc.overrun_count > worst_overruns);
                if better {
                    worst_irq_idx = i as u8;
                    worst_p99_us = dist.p99;
                    worst_max_us = dist.max;
                    worst_overruns = wc.overrun_count;
                }
            }
            let eff_budget = if slot.overrun_budget_us > 0 {
                slot.overrun_budget_us
            } else {
                self.cfg.default_overrun_budget_us
            };
            out[i] = IrqSlotSnapshot {
                index: i as u8,
                enabled: slot.enabled,
                tag: slot.tag,
                tag_len: slot.tag_len,
                overrun_budget_us: eff_budget,
                fire_count: wc.fire_count,
                overrun_count: wc.overrun_count,
                missed_count: wc.missed_count,
                handler_us: dist,
                lifetime: slot.lifetime,
            };
        }

        IsrLatencySnapshot {
            verdict: classify_verdict(&self.cfg, &agg, duty_pm, worst_p99_us),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            enabled_irqs,
            total_fires: agg.fire_count,
            total_overruns: agg.overrun_count,
            total_missed: agg.missed_count,
            total_handler_us: agg.total_handler_us,
            isr_duty_permille: duty_pm,
            worst_irq_idx,
            worst_p99_us,
            lifetime: self.lifetime_agg,
            irqs: out,
        }
    }

    pub fn reset(&mut self) {
        let mut fresh = Self::new(self.cfg);
        for (dst, src) in fresh.irqs.iter_mut().zip(self.irqs.iter()) {
            dst.enabled = src.enabled;
            dst.tag = src.tag;
            dst.tag_len = src.tag_len;
            dst.overrun_budget_us = src.overrun_budget_us;
        }
        *self = fresh;
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_isr_latency_health_json(&self.snapshot(), out)
    }

    const fn window_agg(&self) -> IrqCounts {
        if self.windows_completed > 0 {
            self.published_agg
        } else {
            self.active_agg
        }
    }

    const fn window_elapsed_us(&self) -> u32 {
        if self.windows_completed > 0 {
            self.published_elapsed_us
        } else if self.active_has_start {
            elapsed_us_since(self.active_end_us, self.active_start_us)
        } else {
            0
        }
    }

    fn find_worst_irq(&self) -> (u8, u32) {
        let use_pub = self.windows_completed > 0;
        let mut worst_idx = ISR_NO_IRQ;
        let mut worst_p99 = 0u32;
        let mut worst_max = 0u32;
        for (i, slot) in self.irqs.iter().enumerate() {
            if !slot.enabled {
                continue;
            }
            let hist = if use_pub {
                &slot.published_hist
            } else {
                &slot.active_hist
            };
            if hist.count() == 0 {
                continue;
            }
            let p99 = hist.p99_us();
            let mx = hist.max_us();
            if worst_idx == ISR_NO_IRQ || p99 > worst_p99 || (p99 == worst_p99 && mx > worst_max) {
                worst_idx = i as u8;
                worst_p99 = p99;
                worst_max = mx;
            }
        }
        (worst_idx, worst_p99)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: IsrLatencyConfig) -> IsrLatencyConfig {
    cfg.busy_duty_permille = clamp_pm(cfg.busy_duty_permille);
    cfg.storm_duty_permille = clamp_pm(cfg.storm_duty_permille);
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn elapsed_us_since(now_us: u32, then_us: u32) -> u32 {
    let d = now_us.wrapping_sub(then_us);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    if num >= den {
        return 1_000;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else if num <= (u32::MAX / 100) {
        let scaled = num * 100;
        let t = scaled / den;
        let r = scaled % den;
        let sub = if r <= (u32::MAX / 10) {
            (r * 10) / den
        } else {
            match ((r >> 4) * 10).checked_div(den >> 4) {
                Some(v) => v,
                None => 0,
            }
        };
        t * 10 + sub
    } else {
        match ((num >> 10) * 1_000).checked_div(den >> 10) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &IsrLatencyConfig,
    agg: &IrqCounts,
    duty_pm: u16,
    worst_p99_us: u32,
) -> IsrVerdict {
    if agg.fire_count == 0 {
        return IsrVerdict::Quiet;
    }
    if hits(duty_pm as u32, cfg.storm_duty_permille as u32)
        || hits(worst_p99_us, cfg.storm_handler_p99_us)
        || hits(agg.overrun_count, cfg.storm_overruns)
        || hits(agg.missed_count, cfg.storm_missed)
    {
        return IsrVerdict::Storm;
    }
    if hits(duty_pm as u32, cfg.busy_duty_permille as u32)
        || hits(worst_p99_us, cfg.busy_handler_p99_us)
        || hits(agg.overrun_count, cfg.busy_overruns)
        || hits(agg.missed_count, cfg.busy_missed)
    {
        IsrVerdict::Busy
    } else {
        IsrVerdict::Quiet
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_irq_entry(w: &mut ByteWriter<'_>, q: &IrqSlotSnapshot) -> Result<(), WebFrameError> {
    let d = &q.handler_us;
    w.bytes(b"{\"index\":")?;
    w.u32(u32::from(q.index))?;
    w.bytes(b",\"tag\":\"")?;
    w.bytes(q.tag_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"fire_count\":", q.fire_count),
            (b",\"overrun_count\":", q.overrun_count),
            (b",\"missed_count\":", q.missed_count),
            (b",\"overrun_budget_us\":", q.overrun_budget_us),
            (b",\"handler_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`IsrLatencySnapshot`] suitable for `/v1/isr/health` (strictly omitting any `min` keys).
pub fn write_isr_latency_health_json<const IRQS: usize>(
    snap: &IsrLatencySnapshot<IRQS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let lt = &snap.lifetime;
    let duty = u32::from(snap.isr_duty_permille);
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"enabled_irqs\":", u32::from(snap.enabled_irqs)),
            (b",\"total_fires\":", snap.total_fires),
            (b",\"total_overruns\":", snap.total_overruns),
            (b",\"total_missed\":", snap.total_missed),
            (b",\"total_handler_us\":", snap.total_handler_us),
            (b",\"isr_duty_permille\":", duty),
            (b",\"worst_irq_idx\":", u32::from(snap.worst_irq_idx)),
            (b",\"worst_p99_us\":", snap.worst_p99_us),
            (b",\"lifetime\":{\"fire_count\":", lt.fire_count),
            (b",\"overrun_count\":", lt.overrun_count),
            (b",\"missed_count\":", lt.missed_count),
            (b",\"total_handler_us\":", lt.total_handler_us),
        ],
    )?;
    w.bytes(b"},\"irqs\":[")?;
    let mut first = true;
    for q in &snap.irqs {
        if !q.enabled {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_irq_entry(w, q)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
