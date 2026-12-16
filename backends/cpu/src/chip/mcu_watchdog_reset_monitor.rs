//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! hardware watchdog feed discipline & reset telemetry monitor ([`McuWatchdogResetMonitor`]).
//!
//! Tracks [`WdtResetCause`] (`PowerOn`, `Software`, `Watchdog`, `Brownout`, `Panic`, `Unknown`),
//! `boot_count`, `unexpected_reset_count`, `wdt_timeout_ms`, `wdt_feeds`, `wdt_near_miss_count`,
//! `uptime_s`, lockstep rolling `LogLinearHist` `feed_interval_ms` (`AVG/P50/P90/P99/MAX` +
//! `lifetime_max`, strictly omitting `min`), non-latching [`WatchdogVerdict`], and
//! `/v1/watchdog/health` JSON via [`write_watchdog_reset_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_WDT_RESET_OCTAVES: usize = 16;
pub const DEFAULT_WDT_RESET_WINDOW: u32 = 120;
pub const DEFAULT_WDT_TIMEOUT_MS: u32 = 5_000;
pub const DEFAULT_WDT_NEAR_MISS_PERMILLE: u16 = 750;
pub const DEFAULT_WDT_FAULT_NEAR_MISSES: u32 = 4;
pub const DEFAULT_WDT_UNEXPECTED_SOAK_S: u32 = 60;

/// Hardware / software reset cause recorded at boot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum WdtResetCause {
    #[default]
    PowerOn = 0,
    Software = 1,
    Watchdog = 2,
    Brownout = 3,
    Panic = 4,
    Unknown = 5,
}

impl WdtResetCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PowerOn => "power_on",
            Self::Software => "software",
            Self::Watchdog => "watchdog",
            Self::Brownout => "brownout",
            Self::Panic => "panic",
            Self::Unknown => "unknown",
        }
    }

    pub const fn is_unexpected(self) -> bool {
        matches!(
            self,
            Self::Watchdog | Self::Brownout | Self::Panic | Self::Unknown
        )
    }
}

/// Non-latching hardware watchdog feed & reset health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum WatchdogVerdict {
    #[default]
    Nominal = 0,
    NearMiss = 1,
    Faulted = 2,
}

impl WatchdogVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::NearMiss => "near_miss",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuWatchdogResetMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchdogResetConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub wdt_timeout_ms: u32,
    pub near_miss_permille: u16,
    pub fault_near_misses: u32,
    pub unexpected_reset_soak_s: u32,
}

impl Default for WatchdogResetConfig {
    fn default() -> Self {
        Self::new(DEFAULT_WDT_TIMEOUT_MS)
    }
}

impl WatchdogResetConfig {
    pub const fn new(wdt_timeout_ms: u32) -> Self {
        Self {
            window_samples: DEFAULT_WDT_RESET_WINDOW,
            base_shift: 0,
            wdt_timeout_ms,
            near_miss_permille: DEFAULT_WDT_NEAR_MISS_PERMILLE,
            fault_near_misses: DEFAULT_WDT_FAULT_NEAR_MISSES,
            unexpected_reset_soak_s: DEFAULT_WDT_UNEXPECTED_SOAK_S,
        }
    }

    pub const fn near_miss_threshold_ms(&self) -> u32 {
        scale_permille_u32(self.wdt_timeout_ms, self.near_miss_permille)
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WatchdogDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl WatchdogDistStats {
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

/// Complete point-in-time snapshot of [`McuWatchdogResetMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchdogResetSnapshot {
    pub verdict: WatchdogVerdict,
    pub last_reset_cause: WdtResetCause,
    pub boot_count: u32,
    pub unexpected_reset_count: u32,
    pub wdt_timeout_ms: u32,
    pub near_miss_threshold_ms: u32,
    pub wdt_feeds: u32,
    pub wdt_near_miss_count: u32,
    pub lifetime_feeds: u32,
    pub lifetime_near_misses: u32,
    pub uptime_s: u32,
    pub last_feed_ms: u32,
    pub current_gap_ms: u32,
    pub windows_completed: u32,
    pub feed_interval_ms: WatchdogDistStats,
}

impl WatchdogResetSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_watchdog_reset_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WdtWindowCounts {
    feeds: u32,
    near_misses: u32,
    breaches: u32,
}

impl WdtWindowCounts {
    const ZERO: Self = Self {
        feeds: 0,
        near_misses: 0,
        breaches: 0,
    };
}

/// Zero-alloc `#![no_std]` hardware watchdog feed discipline & reset telemetry monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuWatchdogResetMonitor<const OCTAVES: usize = DEFAULT_WDT_RESET_OCTAVES> {
    cfg: WatchdogResetConfig,
    last_reset_cause: WdtResetCause,
    boot_count: u32,
    unexpected_reset_count: u32,
    boot_fault_active: bool,
    has_feed: bool,
    last_clock_ms: u32,
    last_feed_ms: u32,
    uptime_s: u32,
    lifetime_feeds: u32,
    lifetime_near_misses: u32,
    windows_completed: u32,
    interval_lifetime_max_ms: u32,
    active: WdtWindowCounts,
    published: WdtWindowCounts,
    active_interval: LogLinearHist<OCTAVES>,
    published_interval: LogLinearHist<OCTAVES>,
}

impl Default for McuWatchdogResetMonitor<DEFAULT_WDT_RESET_OCTAVES> {
    fn default() -> Self {
        Self::new(WatchdogResetConfig::default())
    }
}

impl<const OCTAVES: usize> McuWatchdogResetMonitor<OCTAVES> {
    pub const fn new(cfg: WatchdogResetConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            last_reset_cause: WdtResetCause::PowerOn,
            boot_count: 0,
            unexpected_reset_count: 0,
            boot_fault_active: false,
            has_feed: false,
            last_clock_ms: 0,
            last_feed_ms: 0,
            uptime_s: 0,
            lifetime_feeds: 0,
            lifetime_near_misses: 0,
            windows_completed: 0,
            interval_lifetime_max_ms: 0,
            active: WdtWindowCounts::ZERO,
            published: WdtWindowCounts::ZERO,
            active_interval: h,
            published_interval: h,
        }
    }

    pub const fn config(&self) -> &WatchdogResetConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: WatchdogResetConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Records a boot event with persisted counters from NVRAM / RTC retention RAM.
    pub fn record_boot(
        &mut self,
        cause: WdtResetCause,
        persisted_boot_count: u32,
        persisted_unexpected_resets: u32,
    ) -> WatchdogVerdict {
        self.last_reset_cause = cause;
        self.boot_count = persisted_boot_count.saturating_add(1);
        self.unexpected_reset_count =
            persisted_unexpected_resets.saturating_add(u32::from(cause.is_unexpected()));
        self.boot_fault_active = cause.is_unexpected();
        self.has_feed = false;
        self.last_clock_ms = 0;
        self.last_feed_ms = 0;
        self.uptime_s = 0;
        self.verdict_at(0)
    }

    /// Records a hardware watchdog feed at monotonic timestamp `now_ms`.
    pub fn record_feed(&mut self, now_ms: u32) -> WatchdogVerdict {
        self.last_clock_ms = now_ms;
        self.uptime_s = now_ms / 1_000;
        if self.uptime_s >= self.cfg.unexpected_reset_soak_s {
            self.boot_fault_active = false;
        }

        let interval_ms = if self.has_feed {
            elapsed_ms_since(now_ms, self.last_feed_ms)
        } else {
            now_ms
        };
        self.has_feed = true;
        self.last_feed_ms = now_ms;

        let near_ms = self.cfg.near_miss_threshold_ms();
        self.active.feeds = self.active.feeds.saturating_add(1);
        self.lifetime_feeds = self.lifetime_feeds.saturating_add(1);
        if interval_ms >= near_ms {
            self.active.near_misses = self.active.near_misses.saturating_add(1);
            self.lifetime_near_misses = self.lifetime_near_misses.saturating_add(1);
        }
        if interval_ms >= self.cfg.wdt_timeout_ms {
            self.active.breaches = self.active.breaches.saturating_add(1);
        }

        self.active_interval.record(interval_ms);
        if interval_ms > self.interval_lifetime_max_ms {
            self.interval_lifetime_max_ms = interval_ms;
        }

        if self.active.feeds >= self.cfg.window_samples {
            self.published = self.active;
            self.published_interval = self.active_interval;
            self.active = WdtWindowCounts::ZERO;
            self.active_interval.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict_at(now_ms)
    }

    pub fn poll(&mut self, now_ms: u32) -> WatchdogVerdict {
        self.last_clock_ms = now_ms;
        self.uptime_s = now_ms / 1_000;
        if self.uptime_s >= self.cfg.unexpected_reset_soak_s {
            self.boot_fault_active = false;
        }
        self.verdict_at(now_ms)
    }

    pub fn verdict(&self) -> WatchdogVerdict {
        self.verdict_at(self.last_clock_ms)
    }

    pub fn verdict_at(&self, now_ms: u32) -> WatchdogVerdict {
        let gap_ms = self.current_gap_ms(now_ms);
        let near_ms = self.cfg.near_miss_threshold_ms();
        let (win, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if (self.boot_fault_active && (now_ms / 1_000) < self.cfg.unexpected_reset_soak_s)
            || gap_ms >= self.cfg.wdt_timeout_ms
            || win.breaches > 0
            || (self.cfg.fault_near_misses > 0 && win.near_misses >= self.cfg.fault_near_misses)
            || (has_hist && p99 >= self.cfg.wdt_timeout_ms)
        {
            return WatchdogVerdict::Faulted;
        }
        if gap_ms >= near_ms || win.near_misses > 0 || (has_hist && p99 >= near_ms) {
            return WatchdogVerdict::NearMiss;
        }
        WatchdogVerdict::Nominal
    }

    pub fn snapshot(&self) -> WatchdogResetSnapshot {
        self.snapshot_at(self.last_clock_ms)
    }

    pub fn snapshot_at(&self, now_ms: u32) -> WatchdogResetSnapshot {
        let (win, hist) = self.effective_window();
        WatchdogResetSnapshot {
            verdict: self.verdict_at(now_ms),
            last_reset_cause: self.last_reset_cause,
            boot_count: self.boot_count,
            unexpected_reset_count: self.unexpected_reset_count,
            wdt_timeout_ms: self.cfg.wdt_timeout_ms,
            near_miss_threshold_ms: self.cfg.near_miss_threshold_ms(),
            wdt_feeds: win.feeds,
            wdt_near_miss_count: win.near_misses,
            lifetime_feeds: self.lifetime_feeds,
            lifetime_near_misses: self.lifetime_near_misses,
            uptime_s: now_ms / 1_000,
            last_feed_ms: self.last_feed_ms,
            current_gap_ms: self.current_gap_ms(now_ms),
            windows_completed: self.windows_completed,
            feed_interval_ms: WatchdogDistStats::from_hist(hist, self.interval_lifetime_max_ms),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_watchdog_reset_health_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (&WdtWindowCounts, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_interval)
        } else {
            (&self.active, &self.active_interval)
        }
    }

    const fn current_gap_ms(&self, now_ms: u32) -> u32 {
        if self.has_feed {
            elapsed_ms_since(now_ms, self.last_feed_ms)
        } else {
            now_ms
        }
    }
}

const fn sanitize_config(mut cfg: WatchdogResetConfig) -> WatchdogResetConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.wdt_timeout_ms == 0 {
        cfg.wdt_timeout_ms = 1;
    }
    if cfg.near_miss_permille > 1_000 {
        cfg.near_miss_permille = 1_000;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn scale_permille_u32(val: u32, pm: u16) -> u32 {
    let p = pm as u32;
    if p >= 1_000 {
        return val;
    }
    if val <= u32::MAX / 1_000 {
        (val * p) / 1_000
    } else {
        (val / 1_000) * p + ((val % 1_000) * p) / 1_000
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`WatchdogResetSnapshot`] suitable for `/v1/watchdog/health` (strictly omitting any `min`
/// keys).
pub fn write_watchdog_reset_health_json(
    snap: &WatchdogResetSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.feed_interval_ms;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"last_reset_cause\":\"")?;
    w.bytes(snap.last_reset_cause.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"boot_count\":", snap.boot_count),
            (b",\"unexpected_reset_count\":", snap.unexpected_reset_count),
            (b",\"wdt_timeout_ms\":", snap.wdt_timeout_ms),
            (b",\"near_miss_threshold_ms\":", snap.near_miss_threshold_ms),
            (b",\"wdt_feeds\":", snap.wdt_feeds),
            (b",\"wdt_near_miss_count\":", snap.wdt_near_miss_count),
            (b",\"lifetime_feeds\":", snap.lifetime_feeds),
            (b",\"lifetime_near_misses\":", snap.lifetime_near_misses),
            (b",\"uptime_s\":", snap.uptime_s),
            (b",\"last_feed_ms\":", snap.last_feed_ms),
            (b",\"current_gap_ms\":", snap.current_gap_ms),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"feed_interval_ms\":{\"samples\":", d.samples),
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
