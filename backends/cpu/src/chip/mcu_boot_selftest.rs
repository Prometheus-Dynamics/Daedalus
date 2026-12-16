//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! deterministic boot-time hardware & peripheral self-test ledger
//! ([`McuBootSelfTestLedger`]).
//!
//! Records up to `MAX_CHECKS` named boot checks (sanitized 8-byte ASCII tags) with
//! [`SelfTestOutcome`] (`Pass | Warn | Fail | Skipped`), `required` criticality, `duration_us`,
//! and `detail_code`, computes `total_boot_us`, outcome counts, slowest check attribution, and
//! [`BootReadiness`] (`Ready | Degraded | Blocked`), and exports compact zero-`core::fmt`
//! `/v1/selftest` JSON via [`write_boot_selftest_json`] (strictly omitting any `min` keys).

use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of recorded boot self-test checks (`16`).
pub const DEFAULT_BOOT_SELFTEST_CHECKS: usize = 16;
/// Fixed width in bytes of a sanitized ASCII check name tag (`8`).
pub const SELFTEST_TAG_LEN: usize = 8;

/// Error returned when recording a check into a full [`McuBootSelfTestLedger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum SelfTestError {
    LedgerFull,
}

/// Outcome of one boot-time hardware or peripheral self-test check.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum SelfTestOutcome {
    #[default]
    Pass = 0,
    Warn = 1,
    Fail = 2,
    Skipped = 3,
}

impl SelfTestOutcome {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Warn => "warn",
            Self::Fail => "fail",
            Self::Skipped => "skipped",
        }
    }
}

/// Overall boot readiness derived from recorded self-test outcomes and criticality.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BootReadiness {
    #[default]
    Ready = 0,
    Degraded = 1,
    Blocked = 2,
}

impl BootReadiness {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Blocked => "blocked",
        }
    }
}

/// One recorded boot self-test check entry inside [`McuBootSelfTestLedger`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SelfTestRecord {
    /// Sanitized NUL-padded 8-byte JSON-safe ASCII check label (e.g. `"psram"`, `"csi"`).
    pub name_tag: [u8; SELFTEST_TAG_LEN],
    pub outcome: SelfTestOutcome,
    /// `true` if a [`SelfTestOutcome::Fail`] blocks normal boot ([`BootReadiness::Blocked`]).
    pub required: bool,
    pub duration_us: u32,
    /// Optional driver/HAL diagnostic code (`0` on clean pass).
    pub detail_code: u16,
}

impl SelfTestRecord {
    pub const EMPTY: Self = Self {
        name_tag: [0; SELFTEST_TAG_LEN],
        outcome: SelfTestOutcome::Pass,
        required: false,
        duration_us: 0,
        detail_code: 0,
    };

    /// Builds a [`SelfTestRecord`] with a sanitized 8-byte ASCII name tag.
    pub const fn new(
        name: &str,
        outcome: SelfTestOutcome,
        required: bool,
        duration_us: u32,
        detail_code: u16,
    ) -> Self {
        Self {
            name_tag: sanitize_selftest_tag(name),
            outcome,
            required,
            duration_us,
            detail_code,
        }
    }

    /// Returns the trimmed ASCII bytes of `name_tag`.
    #[inline]
    pub fn name_bytes(&self) -> &[u8] {
        &self.name_tag[..tag_len(&self.name_tag)]
    }
}

/// Point-in-time aggregate summary returned by [`McuBootSelfTestLedger::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BootSelfTestSnapshot {
    pub readiness: BootReadiness,
    pub total_checks: u16,
    pub capacity: u16,
    pub total_boot_us: u32,
    pub passed_count: u16,
    pub warn_count: u16,
    pub failed_count: u16,
    pub required_failed_count: u16,
    pub skipped_count: u16,
    pub slowest_check_idx: Option<u8>,
    pub slowest_check_us: u32,
    pub slowest_check_tag: [u8; SELFTEST_TAG_LEN],
}

/// Sanitizes up to [`SELFTEST_TAG_LEN`] (`8`) bytes of `name` into a NUL-padded ASCII tag safe
/// for unescaped JSON strings (`0x20..=0x7E` excluding `"` and `\`; disallowed bytes map to `_`).
pub const fn sanitize_selftest_tag(name: &str) -> [u8; SELFTEST_TAG_LEN] {
    sanitize_selftest_tag_bytes(name.as_bytes())
}

/// Sanitizes a raw byte slice into a NUL-padded [`SELFTEST_TAG_LEN`]-byte JSON-safe ASCII tag,
/// stopping at the first NUL byte.
pub const fn sanitize_selftest_tag_bytes(src: &[u8]) -> [u8; SELFTEST_TAG_LEN] {
    let mut tag = [0u8; SELFTEST_TAG_LEN];
    let mut i = 0;
    while i < src.len() && i < SELFTEST_TAG_LEN {
        let b = src[i];
        if b == 0 {
            break;
        }
        tag[i] = sanitize_ascii_byte(b);
        i += 1;
    }
    tag
}

/// Zero-alloc `#![no_std]` deterministic boot-time hardware & peripheral self-test ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuBootSelfTestLedger<const MAX_CHECKS: usize = DEFAULT_BOOT_SELFTEST_CHECKS> {
    records: [SelfTestRecord; MAX_CHECKS],
    count: u16,
    total_boot_us: u32,
    passed_count: u16,
    warn_count: u16,
    failed_count: u16,
    required_failed_count: u16,
    skipped_count: u16,
    slowest_idx: u8,
    has_slowest: bool,
    slowest_us: u32,
}

impl<const MAX_CHECKS: usize> Default for McuBootSelfTestLedger<MAX_CHECKS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const MAX_CHECKS: usize> McuBootSelfTestLedger<MAX_CHECKS> {
    /// Creates an empty boot self-test ledger (`const fn` for `static` placement).
    pub const fn new() -> Self {
        Self {
            records: [SelfTestRecord::EMPTY; MAX_CHECKS],
            count: 0,
            total_boot_us: 0,
            passed_count: 0,
            warn_count: 0,
            failed_count: 0,
            required_failed_count: 0,
            skipped_count: 0,
            slowest_idx: 0,
            has_slowest: false,
            slowest_us: 0,
        }
    }

    /// Records one named boot self-test check, sanitizing `name` to an 8-byte JSON-safe ASCII tag.
    pub fn record_check(
        &mut self,
        name: &str,
        outcome: SelfTestOutcome,
        required: bool,
        duration_us: u32,
        detail_code: u16,
    ) -> Result<u8, SelfTestError> {
        self.record(SelfTestRecord::new(
            name,
            outcome,
            required,
            duration_us,
            detail_code,
        ))
    }

    /// Records one check from a pre-built raw 8-byte tag (sanitized defensively on insert).
    pub fn record_check_tag(
        &mut self,
        name_tag: [u8; SELFTEST_TAG_LEN],
        outcome: SelfTestOutcome,
        required: bool,
        duration_us: u32,
        detail_code: u16,
    ) -> Result<u8, SelfTestError> {
        self.record(SelfTestRecord {
            name_tag: sanitize_selftest_tag_bytes(&name_tag),
            outcome,
            required,
            duration_us,
            detail_code,
        })
    }

    /// Appends one [`SelfTestRecord`] to the ledger (`O(1)`, zero heap, zero float, zero `div64`).
    pub fn record(&mut self, mut rec: SelfTestRecord) -> Result<u8, SelfTestError> {
        let idx = usize::from(self.count);
        let cap = if MAX_CHECKS < 255 { MAX_CHECKS } else { 255 };
        if idx >= cap {
            return Err(SelfTestError::LedgerFull);
        }
        rec.name_tag = sanitize_selftest_tag_bytes(&rec.name_tag);
        self.records[idx] = rec;
        self.count += 1;
        self.total_boot_us = self.total_boot_us.saturating_add(rec.duration_us);

        match rec.outcome {
            SelfTestOutcome::Pass => self.passed_count = self.passed_count.saturating_add(1),
            SelfTestOutcome::Warn => self.warn_count = self.warn_count.saturating_add(1),
            SelfTestOutcome::Fail => {
                self.failed_count = self.failed_count.saturating_add(1);
                if rec.required {
                    self.required_failed_count = self.required_failed_count.saturating_add(1);
                }
            }
            SelfTestOutcome::Skipped => self.skipped_count = self.skipped_count.saturating_add(1),
        }

        if !self.has_slowest || rec.duration_us > self.slowest_us {
            self.has_slowest = true;
            self.slowest_idx = idx as u8;
            self.slowest_us = rec.duration_us;
        }
        Ok(idx as u8)
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.count as usize
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        MAX_CHECKS
    }

    #[inline]
    pub const fn total_boot_us(&self) -> u32 {
        self.total_boot_us
    }

    #[inline]
    pub fn checks(&self) -> &[SelfTestRecord] {
        &self.records[..usize::from(self.count).min(MAX_CHECKS)]
    }

    #[inline]
    pub const fn get(&self, idx: usize) -> Option<&SelfTestRecord> {
        if idx < self.count as usize && idx < MAX_CHECKS {
            Some(&self.records[idx])
        } else {
            None
        }
    }

    /// Computes overall [`BootReadiness`] (`Blocked` if any required check failed, `Degraded` if
    /// any optional check failed or any check warned, else `Ready`).
    #[inline]
    pub const fn readiness(&self) -> BootReadiness {
        if self.required_failed_count > 0 {
            BootReadiness::Blocked
        } else if self.failed_count > 0 || self.warn_count > 0 {
            BootReadiness::Degraded
        } else {
            BootReadiness::Ready
        }
    }

    /// Captures a complete point-in-time [`BootSelfTestSnapshot`].
    pub const fn snapshot(&self) -> BootSelfTestSnapshot {
        let (slowest_idx, slowest_tag) =
            if self.has_slowest && (self.slowest_idx as usize) < MAX_CHECKS {
                (
                    Some(self.slowest_idx),
                    self.records[self.slowest_idx as usize].name_tag,
                )
            } else {
                (None, [0; SELFTEST_TAG_LEN])
            };
        BootSelfTestSnapshot {
            readiness: self.readiness(),
            total_checks: self.count,
            capacity: MAX_CHECKS as u16,
            total_boot_us: self.total_boot_us,
            passed_count: self.passed_count,
            warn_count: self.warn_count,
            failed_count: self.failed_count,
            required_failed_count: self.required_failed_count,
            skipped_count: self.skipped_count,
            slowest_check_idx: slowest_idx,
            slowest_check_us: self.slowest_us,
            slowest_check_tag: slowest_tag,
        }
    }

    /// Clears all recorded checks and counters.
    pub fn reset(&mut self) {
        *self = Self::new();
    }

    /// Serializes this boot self-test ledger into `/v1/selftest` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_boot_selftest_json(self, out)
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
const fn tag_len(tag: &[u8; SELFTEST_TAG_LEN]) -> usize {
    let mut i = 0;
    while i < SELFTEST_TAG_LEN {
        if tag[i] == 0 {
            break;
        }
        i += 1;
    }
    i
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_sanitized_tag(
    w: &mut ByteWriter<'_>,
    tag: &[u8; SELFTEST_TAG_LEN],
) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(sanitize_ascii_byte(b))?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuBootSelfTestLedger`] suitable for `/v1/selftest` (strictly omitting any `min` keys).
pub fn write_boot_selftest_json<const MAX_CHECKS: usize>(
    ledger: &McuBootSelfTestLedger<MAX_CHECKS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let s = ledger.snapshot();
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"readiness\":\"")?;
    w.bytes(s.readiness.as_str().as_bytes())?;
    w.byte(b'"')?;
    kv_u32(w, b",\"total_checks\":", u32::from(s.total_checks))?;
    kv_u32(w, b",\"capacity\":", u32::from(s.capacity))?;
    kv_u32(w, b",\"total_boot_us\":", s.total_boot_us)?;
    kv_u32(w, b",\"passed_count\":", u32::from(s.passed_count))?;
    kv_u32(w, b",\"warn_count\":", u32::from(s.warn_count))?;
    kv_u32(w, b",\"failed_count\":", u32::from(s.failed_count))?;
    kv_u32(
        w,
        b",\"required_failed_count\":",
        u32::from(s.required_failed_count),
    )?;
    kv_u32(w, b",\"skipped_count\":", u32::from(s.skipped_count))?;
    w.bytes(b",\"slowest_check\":\"")?;
    write_sanitized_tag(w, &s.slowest_check_tag)?;
    kv_u32(w, b"\",\"slowest_check_us\":", s.slowest_check_us)?;
    w.bytes(b",\"checks\":[")?;

    for (idx, rec) in ledger.checks().iter().enumerate() {
        if idx > 0 {
            w.byte(b',')?;
        }
        kv_u32(w, b"{\"idx\":", idx as u32)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(w, &rec.name_tag)?;
        w.bytes(b"\",\"outcome\":\"")?;
        w.bytes(rec.outcome.as_str().as_bytes())?;
        w.bytes(b"\",\"required\":")?;
        w.bool_lit(rec.required)?;
        kv_u32(w, b",\"duration_us\":", rec.duration_us)?;
        kv_u32(w, b",\"detail_code\":", u32::from(rec.detail_code))?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
