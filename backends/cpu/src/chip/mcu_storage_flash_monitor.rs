//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! embedded flash / NVRAM / OTA-slot health & wear monitor ([`McuStorageFlashMonitor`]).
//!
//! Tracks `partition_capacity_kib`, `partition_used_kib`, pure-32-bit `utilization_permille`,
//! `erase_count`, `erase_limit`, `wear_permille`, lockstep rolling `commits_ok` /
//! `crc_verify_failures` / `rollback_count`, rolling `LogLinearHist` `commit_us`
//! (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`), non-latching
//! [`StorageHealthVerdict`], and `/v1/storage/health` JSON via
//! [`write_storage_flash_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_STORAGE_FLASH_OCTAVES: usize = 16;
pub const DEFAULT_STORAGE_FLASH_WINDOW: u32 = 120;
pub const DEFAULT_STORAGE_CAPACITY_KIB: u32 = 4_096;
pub const DEFAULT_STORAGE_ERASE_LIMIT: u32 = 100_000;
pub const DEFAULT_STORAGE_WARN_UTIL_PERMILLE: u16 = 800;
pub const DEFAULT_STORAGE_FAULT_UTIL_PERMILLE: u16 = 950;
pub const DEFAULT_STORAGE_WARN_WEAR_PERMILLE: u16 = 750;
pub const DEFAULT_STORAGE_FAULT_WEAR_PERMILLE: u16 = 950;
pub const DEFAULT_STORAGE_WARN_COMMIT_P99_US: u32 = 25_000;
pub const DEFAULT_STORAGE_FAULT_COMMIT_P99_US: u32 = 100_000;
pub const DEFAULT_STORAGE_FAULT_CRC_FAILURES: u32 = 1;
pub const DEFAULT_STORAGE_WARN_ROLLBACKS: u32 = 1;
pub const DEFAULT_STORAGE_FAULT_ROLLBACKS: u32 = 3;

/// Non-latching flash / NVRAM / OTA-slot storage health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum StorageHealthVerdict {
    #[default]
    Healthy = 0,
    WearWarn = 1,
    Faulted = 2,
}

impl StorageHealthVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::WearWarn => "wear_warn",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuStorageFlashMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageFlashConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub partition_capacity_kib: u32,
    pub erase_limit: u32,
    pub warn_util_permille: u16,
    pub fault_util_permille: u16,
    pub warn_wear_permille: u16,
    pub fault_wear_permille: u16,
    pub warn_commit_p99_us: u32,
    pub fault_commit_p99_us: u32,
    pub fault_crc_failures: u32,
    pub warn_rollbacks: u32,
    pub fault_rollbacks: u32,
}

impl Default for StorageFlashConfig {
    fn default() -> Self {
        Self::new(DEFAULT_STORAGE_CAPACITY_KIB, DEFAULT_STORAGE_ERASE_LIMIT)
    }
}

impl StorageFlashConfig {
    pub const fn new(partition_capacity_kib: u32, erase_limit: u32) -> Self {
        Self {
            window_samples: DEFAULT_STORAGE_FLASH_WINDOW,
            base_shift: 0,
            partition_capacity_kib,
            erase_limit,
            warn_util_permille: DEFAULT_STORAGE_WARN_UTIL_PERMILLE,
            fault_util_permille: DEFAULT_STORAGE_FAULT_UTIL_PERMILLE,
            warn_wear_permille: DEFAULT_STORAGE_WARN_WEAR_PERMILLE,
            fault_wear_permille: DEFAULT_STORAGE_FAULT_WEAR_PERMILLE,
            warn_commit_p99_us: DEFAULT_STORAGE_WARN_COMMIT_P99_US,
            fault_commit_p99_us: DEFAULT_STORAGE_FAULT_COMMIT_P99_US,
            fault_crc_failures: DEFAULT_STORAGE_FAULT_CRC_FAILURES,
            warn_rollbacks: DEFAULT_STORAGE_WARN_ROLLBACKS,
            fault_rollbacks: DEFAULT_STORAGE_FAULT_ROLLBACKS,
        }
    }
}

/// One flash / NVRAM / OTA commit observation fed into [`McuStorageFlashMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageCommitSample {
    /// Current partition space used in KiB.
    pub partition_used_kib: u32,
    /// Erase cycles incurred during this commit.
    pub erase_delta: u32,
    /// End-to-end commit duration in microseconds.
    pub commit_us: u32,
    /// `true` if post-write CRC verification succeeded; `false` on CRC mismatch.
    pub crc_ok: bool,
    /// `true` if an A/B slot or journal transaction rolled back.
    pub rolled_back: bool,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl StorageDistStats {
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

/// Complete point-in-time snapshot of [`McuStorageFlashMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageFlashSnapshot {
    pub verdict: StorageHealthVerdict,
    pub partition_capacity_kib: u32,
    pub partition_used_kib: u32,
    pub utilization_permille: u16,
    pub erase_count: u32,
    pub erase_limit: u32,
    pub wear_permille: u16,
    pub commits_ok: u32,
    pub crc_verify_failures: u32,
    pub rollback_count: u32,
    pub lifetime_commits_ok: u32,
    pub lifetime_crc_failures: u32,
    pub lifetime_rollbacks: u32,
    pub windows_completed: u32,
    pub commit_us: StorageDistStats,
}

impl StorageFlashSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_storage_flash_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WindowCounts {
    samples: u32,
    commits_ok: u32,
    crc_failures: u32,
    rollbacks: u32,
}

impl WindowCounts {
    const ZERO: Self = Self {
        samples: 0,
        commits_ok: 0,
        crc_failures: 0,
        rollbacks: 0,
    };
}

/// Zero-alloc `#![no_std]` flash / NVRAM / OTA-slot health & wear monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuStorageFlashMonitor<const OCTAVES: usize = DEFAULT_STORAGE_FLASH_OCTAVES> {
    cfg: StorageFlashConfig,
    partition_used_kib: u32,
    erase_count: u32,
    lifetime_commits_ok: u32,
    lifetime_crc_failures: u32,
    lifetime_rollbacks: u32,
    windows_completed: u32,
    commit_lifetime_max_us: u32,
    active: WindowCounts,
    published: WindowCounts,
    active_commit: LogLinearHist<OCTAVES>,
    published_commit: LogLinearHist<OCTAVES>,
}

impl Default for McuStorageFlashMonitor<DEFAULT_STORAGE_FLASH_OCTAVES> {
    fn default() -> Self {
        Self::new(StorageFlashConfig::default())
    }
}

impl<const OCTAVES: usize> McuStorageFlashMonitor<OCTAVES> {
    pub const fn new(cfg: StorageFlashConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            partition_used_kib: 0,
            erase_count: 0,
            lifetime_commits_ok: 0,
            lifetime_crc_failures: 0,
            lifetime_rollbacks: 0,
            windows_completed: 0,
            commit_lifetime_max_us: 0,
            active: WindowCounts::ZERO,
            published: WindowCounts::ZERO,
            active_commit: h,
            published_commit: h,
        }
    }

    pub const fn config(&self) -> &StorageFlashConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: StorageFlashConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn set_erase_count(&mut self, erase_count: u32) {
        self.erase_count = erase_count;
    }

    pub fn record_commit(&mut self, sample: StorageCommitSample) -> StorageHealthVerdict {
        self.partition_used_kib = sample.partition_used_kib;
        self.erase_count = self.erase_count.saturating_add(sample.erase_delta);

        self.active.samples = self.active.samples.saturating_add(1);
        if sample.crc_ok && !sample.rolled_back {
            self.active.commits_ok = self.active.commits_ok.saturating_add(1);
            self.lifetime_commits_ok = self.lifetime_commits_ok.saturating_add(1);
        }
        if !sample.crc_ok {
            self.active.crc_failures = self.active.crc_failures.saturating_add(1);
            self.lifetime_crc_failures = self.lifetime_crc_failures.saturating_add(1);
        }
        if sample.rolled_back {
            self.active.rollbacks = self.active.rollbacks.saturating_add(1);
            self.lifetime_rollbacks = self.lifetime_rollbacks.saturating_add(1);
        }

        self.active_commit.record(sample.commit_us);
        if sample.commit_us > self.commit_lifetime_max_us {
            self.commit_lifetime_max_us = sample.commit_us;
        }

        if self.active.samples >= self.cfg.window_samples {
            self.published = self.active;
            self.published_commit = self.active_commit;
            self.active = WindowCounts::ZERO;
            self.active_commit.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn verdict(&self) -> StorageHealthVerdict {
        let util_pm = permille_u32(self.partition_used_kib, self.cfg.partition_capacity_kib);
        let wear_pm = permille_u32(self.erase_count, self.cfg.erase_limit);
        let (win, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if util_pm >= self.cfg.fault_util_permille
            || wear_pm >= self.cfg.fault_wear_permille
            || (self.cfg.fault_crc_failures > 0 && win.crc_failures >= self.cfg.fault_crc_failures)
            || (self.cfg.fault_rollbacks > 0 && win.rollbacks >= self.cfg.fault_rollbacks)
            || (has_hist && p99 >= self.cfg.fault_commit_p99_us)
        {
            return StorageHealthVerdict::Faulted;
        }
        if util_pm >= self.cfg.warn_util_permille
            || wear_pm >= self.cfg.warn_wear_permille
            || (self.cfg.warn_rollbacks > 0 && win.rollbacks >= self.cfg.warn_rollbacks)
            || (has_hist && p99 >= self.cfg.warn_commit_p99_us)
        {
            return StorageHealthVerdict::WearWarn;
        }
        StorageHealthVerdict::Healthy
    }

    pub fn snapshot(&self) -> StorageFlashSnapshot {
        let util_pm = permille_u32(self.partition_used_kib, self.cfg.partition_capacity_kib);
        let wear_pm = permille_u32(self.erase_count, self.cfg.erase_limit);
        let (win, hist) = self.effective_window();
        StorageFlashSnapshot {
            verdict: self.verdict(),
            partition_capacity_kib: self.cfg.partition_capacity_kib,
            partition_used_kib: self.partition_used_kib,
            utilization_permille: util_pm,
            erase_count: self.erase_count,
            erase_limit: self.cfg.erase_limit,
            wear_permille: wear_pm,
            commits_ok: win.commits_ok,
            crc_verify_failures: win.crc_failures,
            rollback_count: win.rollbacks,
            lifetime_commits_ok: self.lifetime_commits_ok,
            lifetime_crc_failures: self.lifetime_crc_failures,
            lifetime_rollbacks: self.lifetime_rollbacks,
            windows_completed: self.windows_completed,
            commit_us: StorageDistStats::from_hist(hist, self.commit_lifetime_max_us),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_storage_flash_health_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (&WindowCounts, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_commit)
        } else {
            (&self.active, &self.active_commit)
        }
    }
}

const fn sanitize_config(mut cfg: StorageFlashConfig) -> StorageFlashConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.warn_util_permille > 1_000 {
        cfg.warn_util_permille = 1_000;
    }
    if cfg.fault_util_permille > 1_000 {
        cfg.fault_util_permille = 1_000;
    }
    if cfg.fault_util_permille < cfg.warn_util_permille {
        cfg.fault_util_permille = cfg.warn_util_permille;
    }
    if cfg.warn_wear_permille > 1_000 {
        cfg.warn_wear_permille = 1_000;
    }
    if cfg.fault_wear_permille > 1_000 {
        cfg.fault_wear_permille = 1_000;
    }
    if cfg.fault_wear_permille < cfg.warn_wear_permille {
        cfg.fault_wear_permille = cfg.warn_wear_permille;
    }
    if cfg.fault_commit_p99_us < cfg.warn_commit_p99_us {
        cfg.fault_commit_p99_us = cfg.warn_commit_p99_us;
    }
    if cfg.fault_rollbacks < cfg.warn_rollbacks {
        cfg.fault_rollbacks = cfg.warn_rollbacks;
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
/// [`StorageFlashSnapshot`] suitable for `/v1/storage/health` (strictly omitting any `min` keys).
pub fn write_storage_flash_health_json(
    snap: &StorageFlashSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.commit_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"partition_capacity_kib\":",
                snap.partition_capacity_kib,
            ),
            (b",\"partition_used_kib\":", snap.partition_used_kib),
            (
                b",\"utilization_permille\":",
                u32::from(snap.utilization_permille),
            ),
            (b",\"erase_count\":", snap.erase_count),
            (b",\"erase_limit\":", snap.erase_limit),
            (b",\"wear_permille\":", u32::from(snap.wear_permille)),
            (b",\"commits_ok\":", snap.commits_ok),
            (b",\"crc_verify_failures\":", snap.crc_verify_failures),
            (b",\"rollback_count\":", snap.rollback_count),
            (b",\"lifetime_commits_ok\":", snap.lifetime_commits_ok),
            (b",\"lifetime_crc_failures\":", snap.lifetime_crc_failures),
            (b",\"lifetime_rollbacks\":", snap.lifetime_rollbacks),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"commit_us\":{\"samples\":", d.samples),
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
