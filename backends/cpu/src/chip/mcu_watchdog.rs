//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, `#![no_std]` multi-task cooperative
//! heartbeat & hardware watchdog (WDT) starvation supervisor ([`McuWatchdogSupervisor`]).
//!
//! Registers up to `N` concurrent tasks (`task_id`, `name_tag: [u8; 8]`, `timeout_ms`, `critical`),
//! tracks each task's rolling `W`-sample inter-heartbeat gap (`AVG / P50 / P90 / P99 / MAX` ms,
//! strictly omitting `min`), and decides on `evaluate(now_ms)` whether to feed or starve the
//! hardware WDT using wrap-safe `u32` arithmetic. Exports a `16`-byte CRC-32C
//! [`WatchdogCrashBreadcrumb`] (ready for RTC retention RAM or `DMBH` v1 reserved-tail storage)
//! and zero-`core::fmt` JSON via [`write_watchdog_json`].

use super::mcu_pipeline::write_window_stats_json;
use super::nv_blob::crc32c;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_WATCHDOG_TASKS: usize = 8;
pub const DEFAULT_WATCHDOG_WINDOW: usize = 32;
pub const WATCHDOG_BREADCRUMB_MAGIC: [u8; 2] = *b"DW";
pub const WATCHDOG_BREADCRUMB_VERSION: u8 = 1;
pub const WATCHDOG_BREADCRUMB_LEN: usize = 16;
pub const WATCHDOG_NO_TASK: u8 = 0xFF;

/// Failure returned when registering or updating a task in [`McuWatchdogSupervisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum WatchdogError {
    RegistryFull,
    DuplicateTaskId,
    InvalidTimeout,
    UnknownTask,
}

/// Failure returned when encoding or decoding a `16`-byte [`WatchdogCrashBreadcrumb`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum WatchdogBreadcrumbError {
    BufferTooSmall,
    InvalidLength,
    BadMagic,
    UnsupportedVersion,
    BadCrc,
}

/// Configuration for one task supervised by [`McuWatchdogSupervisor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchdogTaskConfig {
    pub task_id: u8,
    pub name_tag: [u8; 8],
    pub timeout_ms: u32,
    pub critical: bool,
    pub enabled: bool,
}

impl WatchdogTaskConfig {
    pub const fn new(task_id: u8, name: &str, timeout_ms: u32, critical: bool) -> Self {
        let mut tag = [0u8; 8];
        let src = name.as_bytes();
        let mut i = 0;
        while i < src.len() && i < 8 {
            tag[i] = src[i];
            i += 1;
        }
        Self::from_tag(task_id, tag, timeout_ms, critical)
    }

    pub const fn from_tag(task_id: u8, name_tag: [u8; 8], timeout_ms: u32, critical: bool) -> Self {
        Self {
            task_id,
            name_tag,
            timeout_ms,
            critical,
            enabled: true,
        }
    }

    pub const fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }
}

/// Rolling `W`-sample inter-heartbeat gap summary in ms (`AVG / P50 / P90 / P99 / MAX`,
/// strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct HeartbeatGapStats {
    pub samples: u32,
    pub window_count: u16,
    pub last_ms: u32,
    pub avg_ms: u32,
    pub p50_ms: u32,
    pub p90_ms: u32,
    pub p99_ms: u32,
    pub max_ms: u32,
    pub lifetime_max_ms: u32,
}

impl HeartbeatGapStats {
    pub const EMPTY: Self = Self::from_window_stats(StageWindowStats::EMPTY);

    #[inline]
    const fn from_window_stats(s: StageWindowStats) -> Self {
        Self {
            samples: s.samples,
            window_count: s.window_count,
            last_ms: s.last_us,
            avg_ms: s.avg_us,
            p50_ms: s.p50_us,
            p90_ms: s.p90_us,
            p99_ms: s.p99_us,
            max_ms: s.max_us,
            lifetime_max_ms: s.lifetime_max_us,
        }
    }
}

/// Hardware watchdog action decided by [`McuWatchdogSupervisor::evaluate`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum WatchdogAction {
    #[default]
    FeedHardwareWdt,
    WarnNonCritical {
        overdue_mask: u32,
    },
    StarveHardwareWdt {
        hung_mask: u32,
        first_hung_task: u8,
        overdue_ms: u32,
    },
}

impl WatchdogAction {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FeedHardwareWdt => "feed_hardware_wdt",
            Self::WarnNonCritical { .. } => "warn_non_critical",
            Self::StarveHardwareWdt { .. } => "starve_hardware_wdt",
        }
    }

    #[inline]
    pub const fn should_feed_hardware_wdt(self) -> bool {
        !matches!(self, Self::StarveHardwareWdt { .. })
    }
}

/// Compact `16`-byte pure-integer crash breadcrumb ready for RTC retention RAM or `DMBH` v1
/// reserved-tail persistence immediately before hardware WDT reset.
///
/// Layout (`16` B LE, zero padding): `magic(2)="DW" | version(1)=1 | first_hung_task(1) |
/// hung_mask(4) | overdue_ms(4) | crc32c(4)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(C)]
pub struct WatchdogCrashBreadcrumb {
    pub magic: [u8; 2],
    pub version: u8,
    pub first_hung_task: u8,
    pub hung_mask: u32,
    pub overdue_ms: u32,
    pub crc32c: u32,
}

const _: () = assert!(core::mem::size_of::<WatchdogCrashBreadcrumb>() == WATCHDOG_BREADCRUMB_LEN);

impl Default for WatchdogCrashBreadcrumb {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl WatchdogCrashBreadcrumb {
    pub const EMPTY: Self = Self {
        magic: [0, 0],
        version: 0,
        first_hung_task: WATCHDOG_NO_TASK,
        hung_mask: 0,
        overdue_ms: 0,
        crc32c: 0,
    };

    /// Constructs a valid Castagnoli CRC-32C-authenticated `16`-byte crash breadcrumb (`const fn`).
    pub const fn new(first_hung_task: u8, hung_mask: u32, overdue_ms: u32) -> Self {
        let payload = Self::payload_bytes(first_hung_task, hung_mask, overdue_ms);
        Self {
            magic: WATCHDOG_BREADCRUMB_MAGIC,
            version: WATCHDOG_BREADCRUMB_VERSION,
            first_hung_task,
            hung_mask,
            overdue_ms,
            crc32c: crc32c(&payload),
        }
    }

    #[inline]
    const fn payload_bytes(first_hung_task: u8, hung_mask: u32, overdue_ms: u32) -> [u8; 12] {
        let mut b = [0u8; 12];
        b[0] = WATCHDOG_BREADCRUMB_MAGIC[0];
        b[1] = WATCHDOG_BREADCRUMB_MAGIC[1];
        b[2] = WATCHDOG_BREADCRUMB_VERSION;
        b[3] = first_hung_task;
        let m = hung_mask.to_le_bytes();
        let o = overdue_ms.to_le_bytes();
        let mut i = 0;
        while i < 4 {
            b[4 + i] = m[i];
            b[8 + i] = o[i];
            i += 1;
        }
        b
    }

    #[inline]
    pub const fn is_valid(&self) -> bool {
        self.magic[0] == WATCHDOG_BREADCRUMB_MAGIC[0]
            && self.magic[1] == WATCHDOG_BREADCRUMB_MAGIC[1]
            && self.version == WATCHDOG_BREADCRUMB_VERSION
            && self.crc32c
                == crc32c(&Self::payload_bytes(
                    self.first_hung_task,
                    self.hung_mask,
                    self.overdue_ms,
                ))
    }

    pub const fn to_le_bytes(self) -> [u8; WATCHDOG_BREADCRUMB_LEN] {
        let mut b = [0u8; WATCHDOG_BREADCRUMB_LEN];
        b[0] = self.magic[0];
        b[1] = self.magic[1];
        b[2] = self.version;
        b[3] = self.first_hung_task;
        let (m, o, c) = (
            self.hung_mask.to_le_bytes(),
            self.overdue_ms.to_le_bytes(),
            self.crc32c.to_le_bytes(),
        );
        let mut i = 0;
        while i < 4 {
            b[4 + i] = m[i];
            b[8 + i] = o[i];
            b[12 + i] = c[i];
            i += 1;
        }
        b
    }

    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WatchdogBreadcrumbError> {
        if out.len() < WATCHDOG_BREADCRUMB_LEN {
            return Err(WatchdogBreadcrumbError::BufferTooSmall);
        }
        let raw = self.to_le_bytes();
        let (dst, _) = out.split_at_mut(WATCHDOG_BREADCRUMB_LEN);
        dst.copy_from_slice(&raw);
        Ok(WATCHDOG_BREADCRUMB_LEN)
    }

    pub const fn from_le_bytes(
        b: &[u8; WATCHDOG_BREADCRUMB_LEN],
    ) -> Result<Self, WatchdogBreadcrumbError> {
        if b[0] != WATCHDOG_BREADCRUMB_MAGIC[0] || b[1] != WATCHDOG_BREADCRUMB_MAGIC[1] {
            return Err(WatchdogBreadcrumbError::BadMagic);
        }
        if b[2] != WATCHDOG_BREADCRUMB_VERSION {
            return Err(WatchdogBreadcrumbError::UnsupportedVersion);
        }
        let payload = [
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
        ];
        let crc = u32::from_le_bytes([b[12], b[13], b[14], b[15]]);
        if crc != crc32c(&payload) {
            return Err(WatchdogBreadcrumbError::BadCrc);
        }
        Ok(Self {
            magic: [b[0], b[1]],
            version: b[2],
            first_hung_task: b[3],
            hung_mask: u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
            overdue_ms: u32::from_le_bytes([b[8], b[9], b[10], b[11]]),
            crc32c: crc,
        })
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WatchdogBreadcrumbError> {
        if bytes.len() != WATCHDOG_BREADCRUMB_LEN {
            return Err(WatchdogBreadcrumbError::InvalidLength);
        }
        let mut raw = [0u8; WATCHDOG_BREADCRUMB_LEN];
        raw.copy_from_slice(bytes);
        Self::from_le_bytes(&raw)
    }
}

/// Decision returned by [`McuWatchdogSupervisor::evaluate`] and [`McuWatchdogSupervisor::inspect`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WatchdogDecision {
    pub action: WatchdogAction,
    pub feed_hardware_wdt: bool,
    pub hung_critical_mask: u32,
    pub overdue_non_critical_mask: u32,
    pub first_hung_task: u8,
    pub overdue_ms: u32,
    pub evaluated_at_ms: u32,
}

/// Per-task point-in-time snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchdogTaskSnapshot {
    pub slot: u8,
    pub task_id: u8,
    pub name_tag: [u8; 8],
    pub timeout_ms: u32,
    pub critical: bool,
    pub enabled: bool,
    pub overdue: bool,
    pub elapsed_ms: u32,
    pub overdue_ms: u32,
    pub heartbeats: u32,
    pub hang_events: u32,
    pub gap_ms: HeartbeatGapStats,
}

/// Aggregate supervisor snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchdogSnapshot {
    pub decision: WatchdogDecision,
    pub registered_tasks: u16,
    pub enabled_tasks: u16,
    pub critical_tasks: u16,
    pub feed_count: u32,
    pub warn_count: u32,
    pub starve_count: u32,
    pub breadcrumb: WatchdogCrashBreadcrumb,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TaskSlot<const W: usize> {
    cfg: WatchdogTaskConfig,
    has_heartbeat: bool,
    currently_overdue: bool,
    last_heartbeat_ms: u32,
    heartbeats: u32,
    hang_events: u32,
    gaps: StageWindow<W>,
}

impl<const W: usize> TaskSlot<W> {
    const fn empty() -> Self {
        Self {
            cfg: WatchdogTaskConfig::from_tag(0, [0; 8], 0, false).with_enabled(false),
            has_heartbeat: false,
            currently_overdue: false,
            last_heartbeat_ms: 0,
            heartbeats: 0,
            hang_events: 0,
            gaps: StageWindow::new(),
        }
    }

    #[inline]
    const fn elapsed_and_overdue(&self, now_ms: u32) -> (u32, bool, u32) {
        if !self.cfg.enabled {
            return (0, false, 0);
        }
        let elapsed = wrap_elapsed_ms(now_ms, self.last_heartbeat_ms);
        if elapsed > self.cfg.timeout_ms {
            (elapsed, true, elapsed - self.cfg.timeout_ms)
        } else {
            (elapsed, false, 0)
        }
    }
}

/// Wrap-safe monotonic elapsed ms (`u32` wrap safe up to `2^31 - 1` ms; slight negative skew -> 0).
#[inline]
const fn wrap_elapsed_ms(now_ms: u32, since_ms: u32) -> u32 {
    let delta = now_ms.wrapping_sub(since_ms);
    if (delta as i32) < 0 { 0 } else { delta }
}

/// Zero-alloc `#![no_std]` multi-task cooperative heartbeat & hardware WDT starvation supervisor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuWatchdogSupervisor<
    const N: usize = DEFAULT_WATCHDOG_TASKS,
    const W: usize = DEFAULT_WATCHDOG_WINDOW,
> {
    slots: [TaskSlot<W>; N],
    len: usize,
    feed_count: u32,
    warn_count: u32,
    starve_count: u32,
    last_breadcrumb: WatchdogCrashBreadcrumb,
}

impl<const N: usize, const W: usize> Default for McuWatchdogSupervisor<N, W> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize, const W: usize> McuWatchdogSupervisor<N, W> {
    pub const fn new() -> Self {
        Self {
            slots: [TaskSlot::empty(); N],
            len: 0,
            feed_count: 0,
            warn_count: 0,
            starve_count: 0,
            last_breadcrumb: WatchdogCrashBreadcrumb::EMPTY,
        }
    }

    #[inline]
    pub const fn registered_count(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn task_slot(&self, task_id: u8) -> Option<usize> {
        let mut i = 0;
        while i < self.len {
            if self.slots[i].cfg.task_id == task_id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// Registers a task starting its initial deadline at `now_ms`; returns slot index (`0..N`).
    pub fn register_task(
        &mut self,
        cfg: WatchdogTaskConfig,
        now_ms: u32,
    ) -> Result<usize, WatchdogError> {
        if cfg.timeout_ms == 0 {
            return Err(WatchdogError::InvalidTimeout);
        }
        if self.task_slot(cfg.task_id).is_some() {
            return Err(WatchdogError::DuplicateTaskId);
        }
        if self.len >= N {
            return Err(WatchdogError::RegistryFull);
        }
        let idx = self.len;
        self.slots[idx] = TaskSlot {
            cfg,
            has_heartbeat: false,
            currently_overdue: false,
            last_heartbeat_ms: now_ms,
            heartbeats: 0,
            hang_events: 0,
            gaps: StageWindow::new(),
        };
        self.len += 1;
        Ok(idx)
    }

    /// Records a cooperative heartbeat for `task_id` at `now_ms`; returns measured gap in ms.
    pub fn heartbeat(&mut self, task_id: u8, now_ms: u32) -> Result<u32, WatchdogError> {
        let slot = self.task_slot(task_id).ok_or(WatchdogError::UnknownTask)?;
        self.heartbeat_slot(slot, now_ms)
    }

    /// `O(1)` cooperative heartbeat by slot index.
    pub fn heartbeat_slot(&mut self, slot: usize, now_ms: u32) -> Result<u32, WatchdogError> {
        if slot >= self.len {
            return Err(WatchdogError::UnknownTask);
        }
        let s = &mut self.slots[slot];
        let gap_ms = if s.has_heartbeat {
            let gap = wrap_elapsed_ms(now_ms, s.last_heartbeat_ms);
            s.gaps.record(gap);
            gap
        } else {
            0
        };
        s.has_heartbeat = true;
        s.last_heartbeat_ms = now_ms;
        s.currently_overdue = false;
        s.heartbeats = s.heartbeats.saturating_add(1);
        Ok(gap_ms)
    }

    /// Manually enables or disables `task_id`; re-enabling re-anchors its deadline to `now_ms`.
    pub fn set_task_enabled(
        &mut self,
        task_id: u8,
        enabled: bool,
        now_ms: u32,
    ) -> Result<(), WatchdogError> {
        let slot = self.task_slot(task_id).ok_or(WatchdogError::UnknownTask)?;
        let s = &mut self.slots[slot];
        let was_enabled = s.cfg.enabled;
        s.cfg.enabled = enabled;
        if !enabled {
            s.currently_overdue = false;
        } else if !was_enabled {
            s.last_heartbeat_ms = now_ms;
            s.has_heartbeat = false;
            s.currently_overdue = false;
        }
        Ok(())
    }

    /// Updates `timeout_ms` (`>= 1`) for an already-registered task.
    pub fn set_task_timeout(&mut self, task_id: u8, timeout_ms: u32) -> Result<(), WatchdogError> {
        if timeout_ms == 0 {
            return Err(WatchdogError::InvalidTimeout);
        }
        let slot = self.task_slot(task_id).ok_or(WatchdogError::UnknownTask)?;
        self.slots[slot].cfg.timeout_ms = timeout_ms;
        Ok(())
    }

    /// Side-effect-free inspection of the watchdog decision at `now_ms`.
    pub fn inspect(&self, now_ms: u32) -> WatchdogDecision {
        let mut hung_crit = 0u32;
        let mut over_non = 0u32;
        let mut any_crit = false;
        let mut any_non = false;
        let mut first_hung = WATCHDOG_NO_TASK;
        let mut worst_crit = 0u32;
        let mut worst_non = 0u32;

        let mut i = 0;
        while i < self.len {
            let s = &self.slots[i];
            let (_, overdue, over) = s.elapsed_and_overdue(now_ms);
            if overdue {
                if s.cfg.critical {
                    if i < 32 {
                        hung_crit |= 1u32 << i;
                    }
                    if !any_crit || over > worst_crit {
                        any_crit = true;
                        worst_crit = over;
                        first_hung = s.cfg.task_id;
                    }
                } else {
                    if i < 32 {
                        over_non |= 1u32 << i;
                    }
                    if !any_non || over > worst_non {
                        any_non = true;
                        worst_non = over;
                    }
                }
            }
            i += 1;
        }

        let action = if any_crit {
            WatchdogAction::StarveHardwareWdt {
                hung_mask: hung_crit,
                first_hung_task: first_hung,
                overdue_ms: worst_crit,
            }
        } else if any_non {
            WatchdogAction::WarnNonCritical {
                overdue_mask: over_non,
            }
        } else {
            WatchdogAction::FeedHardwareWdt
        };

        WatchdogDecision {
            action,
            feed_hardware_wdt: action.should_feed_hardware_wdt(),
            hung_critical_mask: if any_crit { hung_crit } else { 0 },
            overdue_non_critical_mask: over_non,
            first_hung_task: if any_crit {
                first_hung
            } else {
                WATCHDOG_NO_TASK
            },
            overdue_ms: if any_crit { worst_crit } else { worst_non },
            evaluated_at_ms: now_ms,
        }
    }

    /// Evaluates every enabled task at `now_ms`, updates counters & `16`-byte crash breadcrumb.
    pub fn evaluate(&mut self, now_ms: u32) -> WatchdogDecision {
        let mut i = 0;
        while i < self.len {
            let s = &mut self.slots[i];
            let (_, overdue, _) = s.elapsed_and_overdue(now_ms);
            if overdue {
                if !s.currently_overdue {
                    s.currently_overdue = true;
                    s.hang_events = s.hang_events.saturating_add(1);
                }
            } else {
                s.currently_overdue = false;
            }
            i += 1;
        }

        let decision = self.inspect(now_ms);
        match decision.action {
            WatchdogAction::FeedHardwareWdt => {
                self.feed_count = self.feed_count.saturating_add(1);
            }
            WatchdogAction::WarnNonCritical { .. } => {
                self.warn_count = self.warn_count.saturating_add(1);
            }
            WatchdogAction::StarveHardwareWdt {
                hung_mask,
                first_hung_task,
                overdue_ms,
            } => {
                self.starve_count = self.starve_count.saturating_add(1);
                self.last_breadcrumb =
                    WatchdogCrashBreadcrumb::new(first_hung_task, hung_mask, overdue_ms);
            }
        }
        decision
    }

    #[inline]
    pub const fn crash_breadcrumb(&self) -> WatchdogCrashBreadcrumb {
        self.last_breadcrumb
    }

    #[inline]
    pub fn clear_breadcrumb(&mut self) {
        self.last_breadcrumb = WatchdogCrashBreadcrumb::EMPTY;
    }

    /// Resets windows, counters, and breadcrumb while preserving registered tasks at `now_ms`.
    pub fn reset(&mut self, now_ms: u32) {
        let mut i = 0;
        while i < self.len {
            let s = &mut self.slots[i];
            s.has_heartbeat = false;
            s.currently_overdue = false;
            s.last_heartbeat_ms = now_ms;
            s.heartbeats = 0;
            s.hang_events = 0;
            s.gaps.reset();
            i += 1;
        }
        self.feed_count = 0;
        self.warn_count = 0;
        self.starve_count = 0;
        self.last_breadcrumb = WatchdogCrashBreadcrumb::EMPTY;
    }

    /// Removes all registered tasks and resets all counters and breadcrumbs.
    pub fn clear_all(&mut self) {
        *self = Self::new();
    }

    pub fn task_gap_stats(&self, task_id: u8) -> Option<HeartbeatGapStats> {
        let slot = self.task_slot(task_id)?;
        Some(HeartbeatGapStats::from_window_stats(
            self.slots[slot].gaps.summary(),
        ))
    }

    pub fn task_snapshot(&self, slot: usize, now_ms: u32) -> Option<WatchdogTaskSnapshot> {
        if slot >= self.len {
            return None;
        }
        let s = &self.slots[slot];
        let (elapsed_ms, overdue, overdue_ms) = s.elapsed_and_overdue(now_ms);
        Some(WatchdogTaskSnapshot {
            slot: slot as u8,
            task_id: s.cfg.task_id,
            name_tag: s.cfg.name_tag,
            timeout_ms: s.cfg.timeout_ms,
            critical: s.cfg.critical,
            enabled: s.cfg.enabled,
            overdue,
            elapsed_ms,
            overdue_ms,
            heartbeats: s.heartbeats,
            hang_events: s.hang_events,
            gap_ms: HeartbeatGapStats::from_window_stats(s.gaps.summary()),
        })
    }

    pub fn snapshot(&self, now_ms: u32) -> WatchdogSnapshot {
        let mut enabled_tasks = 0u16;
        let mut critical_tasks = 0u16;
        let mut i = 0;
        while i < self.len {
            let cfg = &self.slots[i].cfg;
            if cfg.enabled {
                enabled_tasks = enabled_tasks.saturating_add(1);
            }
            if cfg.critical {
                critical_tasks = critical_tasks.saturating_add(1);
            }
            i += 1;
        }
        WatchdogSnapshot {
            decision: self.inspect(now_ms),
            registered_tasks: self.len as u16,
            enabled_tasks,
            critical_tasks,
            feed_count: self.feed_count,
            warn_count: self.warn_count,
            starve_count: self.starve_count,
            breadcrumb: self.last_breadcrumb,
        }
    }
}

fn write_sanitized_tag(w: &mut ByteWriter<'_>, tag: &[u8; 8]) -> Result<(), WebFrameError> {
    let mut i = 0;
    while i < tag.len() && tag[i] != 0 {
        let b = tag[i];
        let safe = if (0x20..=0x7E).contains(&b) && b != b'"' && b != b'\\' {
            b
        } else {
            b'_'
        };
        w.byte(safe)?;
        i += 1;
    }
    Ok(())
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_bool(w: &mut ByteWriter<'_>, key: &[u8], val: bool) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.bool_lit(val)
}

/// Serializes [`McuWatchdogSupervisor`] state and per-task rolling `AVG / P50 / P90 / P99 / MAX`
/// heartbeat gaps (strictly omitting any `min` keys) as compact single-line JSON with zero
/// `core::fmt`, zero floats, zero `div64`, and zero heap allocations.
pub fn write_watchdog_json<const N: usize, const W: usize>(
    sup: &McuWatchdogSupervisor<N, W>,
    now_ms: u32,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = sup.snapshot(now_ms);
    let (d, bc) = (snap.decision, snap.breadcrumb);
    let mut w = ByteWriter::new(out);

    w.bytes(b"{\"action\":\"")?;
    w.bytes(d.action.as_str().as_bytes())?;
    kv_bool(&mut w, b"\",\"feed_wdt\":", d.feed_hardware_wdt)?;
    kv_u32(&mut w, b",\"registered\":", snap.registered_tasks as u32)?;
    kv_u32(&mut w, b",\"enabled\":", snap.enabled_tasks as u32)?;
    kv_u32(&mut w, b",\"critical\":", snap.critical_tasks as u32)?;
    kv_u32(&mut w, b",\"hung_mask\":", d.hung_critical_mask)?;
    kv_u32(&mut w, b",\"overdue_mask\":", d.overdue_non_critical_mask)?;
    kv_u32(&mut w, b",\"first_hung_task\":", d.first_hung_task as u32)?;
    kv_u32(&mut w, b",\"overdue_ms\":", d.overdue_ms)?;
    kv_u32(&mut w, b",\"feed_count\":", snap.feed_count)?;
    kv_u32(&mut w, b",\"warn_count\":", snap.warn_count)?;
    kv_u32(&mut w, b",\"starve_count\":", snap.starve_count)?;
    kv_bool(&mut w, b",\"breadcrumb\":{\"valid\":", bc.is_valid())?;
    kv_u32(&mut w, b",\"first_hung_task\":", bc.first_hung_task as u32)?;
    kv_u32(&mut w, b",\"hung_mask\":", bc.hung_mask)?;
    kv_u32(&mut w, b",\"overdue_ms\":", bc.overdue_ms)?;
    kv_u32(&mut w, b",\"crc32c\":", bc.crc32c)?;
    w.bytes(b"},\"tasks\":[")?;

    let mut i = 0;
    while i < sup.len {
        if i > 0 {
            w.byte(b',')?;
        }
        let s = &sup.slots[i];
        let (elapsed_ms, overdue, overdue_ms) = s.elapsed_and_overdue(now_ms);
        kv_u32(&mut w, b"{\"slot\":", i as u32)?;
        kv_u32(&mut w, b",\"id\":", s.cfg.task_id as u32)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(&mut w, &s.cfg.name_tag)?;
        kv_bool(&mut w, b"\",\"critical\":", s.cfg.critical)?;
        kv_bool(&mut w, b",\"enabled\":", s.cfg.enabled)?;
        kv_bool(&mut w, b",\"overdue\":", overdue)?;
        kv_u32(&mut w, b",\"elapsed_ms\":", elapsed_ms)?;
        kv_u32(&mut w, b",\"overdue_ms\":", overdue_ms)?;
        kv_u32(&mut w, b",\"timeout_ms\":", s.cfg.timeout_ms)?;
        kv_u32(&mut w, b",\"heartbeats\":", s.heartbeats)?;
        kv_u32(&mut w, b",\"hang_events\":", s.hang_events)?;
        w.bytes(b",\"gap_ms\":")?;
        write_window_stats_json(&mut w, &s.gaps.summary())?;
        w.byte(b'}')?;
        i += 1;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}
