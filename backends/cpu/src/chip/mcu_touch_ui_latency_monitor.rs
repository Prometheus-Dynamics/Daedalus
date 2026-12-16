//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! capacitive touch & HUD response latency monitor ([`McuTouchUiLatencyMonitor`]).
//!
//! Tracks lockstep rolling `touches_processed`, `i2c_err_count`, `dropped_events`,
//! `active_view_id: u8`, `view_switches`, pure-32-bit `i2c_err_rate_permille`, rolling
//! `LogLinearHist` `response_us` (touch-to-HUD-update latency `AVG/P50/P90/P99/MAX` +
//! `lifetime_max`, strictly omitting `min`), non-latching [`TouchUiVerdict`], and
//! `/v1/touch/health` JSON via [`write_touch_ui_latency_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_TOUCH_UI_OCTAVES: usize = 16;
pub const DEFAULT_TOUCH_UI_WINDOW: u32 = 120;
pub const DEFAULT_TOUCH_SLUGGISH_P99_US: u32 = 33_000;
pub const DEFAULT_TOUCH_FAULTED_P99_US: u32 = 100_000;
pub const DEFAULT_TOUCH_SLUGGISH_I2C_ERR_PERMILLE: u16 = 50;
pub const DEFAULT_TOUCH_FAULTED_I2C_ERR_PERMILLE: u16 = 250;
pub const DEFAULT_TOUCH_SLUGGISH_DROPS: u32 = 2;
pub const DEFAULT_TOUCH_FAULTED_DROPS: u32 = 16;

/// Non-latching touch input & HUD responsiveness verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum TouchUiVerdict {
    #[default]
    Responsive = 0,
    Sluggish = 1,
    Faulted = 2,
}

impl TouchUiVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Responsive => "responsive",
            Self::Sluggish => "sluggish",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuTouchUiLatencyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TouchUiConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub sluggish_response_p99_us: u32,
    pub faulted_response_p99_us: u32,
    pub sluggish_i2c_err_permille: u16,
    pub faulted_i2c_err_permille: u16,
    pub sluggish_dropped_events: u32,
    pub faulted_dropped_events: u32,
}

impl Default for TouchUiConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl TouchUiConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_TOUCH_UI_WINDOW,
            base_shift: 0,
            sluggish_response_p99_us: DEFAULT_TOUCH_SLUGGISH_P99_US,
            faulted_response_p99_us: DEFAULT_TOUCH_FAULTED_P99_US,
            sluggish_i2c_err_permille: DEFAULT_TOUCH_SLUGGISH_I2C_ERR_PERMILLE,
            faulted_i2c_err_permille: DEFAULT_TOUCH_FAULTED_I2C_ERR_PERMILLE,
            sluggish_dropped_events: DEFAULT_TOUCH_SLUGGISH_DROPS,
            faulted_dropped_events: DEFAULT_TOUCH_FAULTED_DROPS,
        }
    }
}

/// One touch controller & HUD interaction sample fed into [`McuTouchUiLatencyMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TouchUiSample {
    /// Touch-event-to-HUD-update latency in microseconds.
    pub response_us: u32,
    /// Target / active HUD view identifier.
    pub view_id: u8,
    /// `true` if controller I2C read succeeded; `false` on NACK/timeout/CRC error.
    pub i2c_ok: bool,
    /// `true` if event was dropped under input queue backpressure.
    pub dropped: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TouchUiDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl TouchUiDistStats {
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

/// Complete point-in-time snapshot of [`McuTouchUiLatencyMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TouchUiSnapshot {
    pub verdict: TouchUiVerdict,
    pub active_view_id: u8,
    pub view_switches: u32,
    pub touches_processed: u32,
    pub i2c_err_count: u32,
    pub dropped_events: u32,
    pub i2c_err_rate_permille: u16,
    pub lifetime_touches_processed: u32,
    pub lifetime_i2c_errors: u32,
    pub lifetime_dropped_events: u32,
    pub windows_completed: u32,
    pub response_us: TouchUiDistStats,
}

impl TouchUiSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_touch_ui_latency_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TouchWindowCounts {
    samples: u32,
    processed: u32,
    i2c_errors: u32,
    dropped: u32,
}

impl TouchWindowCounts {
    const ZERO: Self = Self {
        samples: 0,
        processed: 0,
        i2c_errors: 0,
        dropped: 0,
    };
}

/// Zero-alloc `#![no_std]` capacitive touch & HUD response latency monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuTouchUiLatencyMonitor<const OCTAVES: usize = DEFAULT_TOUCH_UI_OCTAVES> {
    cfg: TouchUiConfig,
    has_view: bool,
    active_view_id: u8,
    view_switches: u32,
    lifetime_touches_processed: u32,
    lifetime_i2c_errors: u32,
    lifetime_dropped_events: u32,
    windows_completed: u32,
    response_lifetime_max_us: u32,
    active: TouchWindowCounts,
    published: TouchWindowCounts,
    active_resp: LogLinearHist<OCTAVES>,
    published_resp: LogLinearHist<OCTAVES>,
}

impl Default for McuTouchUiLatencyMonitor<DEFAULT_TOUCH_UI_OCTAVES> {
    fn default() -> Self {
        Self::new(TouchUiConfig::default())
    }
}

impl<const OCTAVES: usize> McuTouchUiLatencyMonitor<OCTAVES> {
    pub const fn new(cfg: TouchUiConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            has_view: false,
            active_view_id: 0,
            view_switches: 0,
            lifetime_touches_processed: 0,
            lifetime_i2c_errors: 0,
            lifetime_dropped_events: 0,
            windows_completed: 0,
            response_lifetime_max_us: 0,
            active: TouchWindowCounts::ZERO,
            published: TouchWindowCounts::ZERO,
            active_resp: h,
            published_resp: h,
        }
    }

    pub const fn config(&self) -> &TouchUiConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: TouchUiConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn record_event(&mut self, sample: TouchUiSample) -> TouchUiVerdict {
        self.active.samples = self.active.samples.saturating_add(1);
        if !sample.i2c_ok {
            self.active.i2c_errors = self.active.i2c_errors.saturating_add(1);
            self.lifetime_i2c_errors = self.lifetime_i2c_errors.saturating_add(1);
        } else if sample.dropped {
            self.active.dropped = self.active.dropped.saturating_add(1);
            self.lifetime_dropped_events = self.lifetime_dropped_events.saturating_add(1);
        } else {
            if self.has_view && sample.view_id != self.active_view_id {
                self.view_switches = self.view_switches.saturating_add(1);
            }
            self.has_view = true;
            self.active_view_id = sample.view_id;
            self.active.processed = self.active.processed.saturating_add(1);
            self.lifetime_touches_processed = self.lifetime_touches_processed.saturating_add(1);
            self.active_resp.record(sample.response_us);
            if sample.response_us > self.response_lifetime_max_us {
                self.response_lifetime_max_us = sample.response_us;
            }
        }

        if self.active.samples >= self.cfg.window_samples {
            self.published = self.active;
            self.published_resp = self.active_resp;
            self.active = TouchWindowCounts::ZERO;
            self.active_resp.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn verdict(&self) -> TouchUiVerdict {
        let (win, hist) = self.effective_window();
        let i2c_pm = permille_u32(win.i2c_errors, win.samples);
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if i2c_pm >= self.cfg.faulted_i2c_err_permille
            || (self.cfg.faulted_dropped_events > 0
                && win.dropped >= self.cfg.faulted_dropped_events)
            || (has_hist && p99 >= self.cfg.faulted_response_p99_us)
        {
            return TouchUiVerdict::Faulted;
        }
        if i2c_pm >= self.cfg.sluggish_i2c_err_permille
            || (self.cfg.sluggish_dropped_events > 0
                && win.dropped >= self.cfg.sluggish_dropped_events)
            || (has_hist && p99 >= self.cfg.sluggish_response_p99_us)
        {
            return TouchUiVerdict::Sluggish;
        }
        TouchUiVerdict::Responsive
    }

    pub fn snapshot(&self) -> TouchUiSnapshot {
        let (win, hist) = self.effective_window();
        let i2c_pm = permille_u32(win.i2c_errors, win.samples);
        TouchUiSnapshot {
            verdict: self.verdict(),
            active_view_id: self.active_view_id,
            view_switches: self.view_switches,
            touches_processed: win.processed,
            i2c_err_count: win.i2c_errors,
            dropped_events: win.dropped,
            i2c_err_rate_permille: i2c_pm,
            lifetime_touches_processed: self.lifetime_touches_processed,
            lifetime_i2c_errors: self.lifetime_i2c_errors,
            lifetime_dropped_events: self.lifetime_dropped_events,
            windows_completed: self.windows_completed,
            response_us: TouchUiDistStats::from_hist(hist, self.response_lifetime_max_us),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_touch_ui_latency_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (&TouchWindowCounts, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_resp)
        } else {
            (&self.active, &self.active_resp)
        }
    }
}

const fn sanitize_config(mut cfg: TouchUiConfig) -> TouchUiConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.faulted_response_p99_us < cfg.sluggish_response_p99_us {
        cfg.faulted_response_p99_us = cfg.sluggish_response_p99_us;
    }
    if cfg.sluggish_i2c_err_permille > 1_000 {
        cfg.sluggish_i2c_err_permille = 1_000;
    }
    if cfg.faulted_i2c_err_permille > 1_000 {
        cfg.faulted_i2c_err_permille = 1_000;
    }
    if cfg.faulted_i2c_err_permille < cfg.sluggish_i2c_err_permille {
        cfg.faulted_i2c_err_permille = cfg.sluggish_i2c_err_permille;
    }
    if cfg.faulted_dropped_events < cfg.sluggish_dropped_events {
        cfg.faulted_dropped_events = cfg.sluggish_dropped_events;
    }
    cfg
}

const fn permille_u32(part: u32, total: u32) -> u16 {
    if total == 0 {
        return 0;
    }
    if part >= total {
        return 1_000;
    }
    let val = if part <= u32::MAX / 1_000 {
        (part * 1_000) / total
    } else if part <= u32::MAX / 100 {
        let p100 = part * 100;
        let q = p100 / total;
        let r = p100 % total;
        q.saturating_mul(10)
            .saturating_add(r.saturating_mul(10) / total)
    } else {
        ((part >> 10) * 1_000) / (total >> 10)
    };
    if val > 1_000 { 1_000 } else { val as u16 }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`TouchUiSnapshot`] suitable for `/v1/touch/health` (strictly omitting any `min` keys).
pub fn write_touch_ui_latency_json(
    snap: &TouchUiSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.response_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"active_view_id\":", u32::from(snap.active_view_id)),
            (b",\"view_switches\":", snap.view_switches),
            (b",\"touches_processed\":", snap.touches_processed),
            (b",\"i2c_err_count\":", snap.i2c_err_count),
            (b",\"dropped_events\":", snap.dropped_events),
            (
                b",\"i2c_err_rate_permille\":",
                u32::from(snap.i2c_err_rate_permille),
            ),
            (
                b",\"lifetime_touches_processed\":",
                snap.lifetime_touches_processed,
            ),
            (b",\"lifetime_i2c_errors\":", snap.lifetime_i2c_errors),
            (
                b",\"lifetime_dropped_events\":",
                snap.lifetime_dropped_events,
            ),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"response_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
