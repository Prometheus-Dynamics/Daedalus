//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-monitor architectural audit receipt composer ([`McuArchitectureAuditReceipt`]) +
//! lossless 48-byte `"DAA1"` Castagnoli CRC-32C binary wire codec +
//! `/v1/platform/arch-audit` JSON.
//!
//! Composes optional borrowed snapshots from
//! [`super::mcu_flash_xip_bench_monitor::McuFlashXipBenchMonitor`] (`xip`),
//! [`super::mcu_memory_tier_budget_monitor::McuMemoryTierBudgetMonitor`] (`memory_tiers`), and
//! [`super::mcu_dual_core_barrier_monitor::McuDualCoreBarrierMonitor`] (`dual_core`) into one
//! deterministic [`ArchitectureAuditReceipt`] (strictly omitting `min`), serializes compact JSON
//! via [`write_architecture_audit_receipt_json`], and packs/unpacks lossless 48-byte LE `"DAA1"`
//! frames via [`encode_daa1`] / [`decode_daa1`].

use super::mcu_dual_core_barrier_monitor::{DualCoreBalanceVerdict, DualCoreBarrierSnapshot};
use super::mcu_flash_xip_bench_monitor::{FlashBusMode, FlashXipBenchSnapshot, FlashXipVerdict};
use super::mcu_memory_tier_budget_monitor::{MemoryTierBudgetSnapshot, MemoryTierVerdict};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Architecture Audit Receipt frames (`"DAA1"`).
pub const DAA1_MAGIC: [u8; 4] = *b"DAA1";
/// Wire format version (`1`).
pub const DAA1_VERSION: u8 = 1;
/// Exact wire length in bytes (`44 B` payload + `4 B` Castagnoli CRC-32C = `48 B`).
pub const DAA1_WIRE_LEN: usize = 48;
/// Fixed ASCII tag width for `worst_monitor_tag` (`8` bytes).
pub const ARCH_AUDIT_TAG_LEN: usize = 8;

/// `active_monitor_mask` bit indicating `xip` (`McuFlashXipBenchMonitor`) was supplied.
pub const ARCH_MASK_XIP: u8 = 1 << 0;
/// `active_monitor_mask` bit indicating `memory_tiers` (`McuMemoryTierBudgetMonitor`) was supplied.
pub const ARCH_MASK_MEM_TIER: u8 = 1 << 1;
/// `active_monitor_mask` bit indicating `dual_core` (`McuDualCoreBarrierMonitor`) was supplied.
pub const ARCH_MASK_DUAL_CORE: u8 = 1 << 2;
/// All 3 architectural monitor bits (`0x07`).
pub const ARCH_MASK_ALL: u8 = ARCH_MASK_XIP | ARCH_MASK_MEM_TIER | ARCH_MASK_DUAL_CORE;

pub const DEFAULT_ARCH_BOTTLENECKED_PENALTY: u16 = 200;
pub const DEFAULT_ARCH_FAULTED_PENALTY: u16 = 450;

/// Canonical monitor tag when all active monitors are optimal (`"none"`).
pub const ARCH_TAG_NONE: [u8; ARCH_AUDIT_TAG_LEN] = *b"none\0\0\0\0";
/// Canonical monitor tag for `McuFlashXipBenchMonitor` (`"xip"`).
pub const ARCH_TAG_XIP: [u8; ARCH_AUDIT_TAG_LEN] = *b"xip\0\0\0\0\0";
/// Canonical monitor tag for `McuMemoryTierBudgetMonitor` (`"mem_tier"`).
pub const ARCH_TAG_MEM_TIER: [u8; ARCH_AUDIT_TAG_LEN] = *b"mem_tier";
/// Canonical monitor tag for `McuDualCoreBarrierMonitor` (`"dualcore"`).
pub const ARCH_TAG_DUAL_CORE: [u8; ARCH_AUDIT_TAG_LEN] = *b"dualcore";

/// Combined 3-monitor architectural audit verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ArchitectureAuditVerdict {
    /// Flash XIP bus, internal/external memory tiers, and dual-core balance are all optimal.
    #[default]
    Optimal = 0,
    /// Suboptimal flash bus mode, external-RAM spill / IRAM shortfall, or dual-core skew.
    Bottlenecked = 1,
    /// Flash XIP bandwidth bottleneck, steady-state heap drift, or dual-core saturation.
    Faulted = 2,
}

impl ArchitectureAuditVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Optimal => "optimal",
            Self::Bottlenecked => "bottlenecked",
            Self::Faulted => "faulted",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Optimal),
            1 => Some(Self::Bottlenecked),
            2 => Some(Self::Faulted),
            _ => None,
        }
    }
}

/// Fail-closed validation error returned by [`encode_daa1`] and [`decode_daa1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Daa1Error {
    /// Input or output slice has fewer than [`DAA1_WIRE_LEN`] (`48`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DAA1_MAGIC`] (`"DAA1"`).
    BadMagic,
    /// Version byte did not match [`DAA1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..44]`.
    BadCrc,
    /// `active_monitor_mask > 0x07` or reserved flag bits/bytes were non-zero.
    InvalidMask,
    /// Unknown `ArchitectureAuditVerdict` discriminant (`> 2`).
    InvalidVerdict,
    /// Monitor counts disagreed with `active_monitor_mask` or `overall`.
    InvalidCounts,
    /// `arch_score_permille` or `imbalance_max_permille` exceeded `1_000`.
    InvalidScore,
    /// `worst_monitor_tag` did not match one of `"none" | "xip" | "mem_tier" | "dualcore"`.
    InvalidTag,
}

/// Scoring penalties for [`McuArchitectureAuditReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchitectureAuditConfig {
    pub bottlenecked_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for ArchitectureAuditConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ArchitectureAuditConfig {
    pub const fn new() -> Self {
        Self {
            bottlenecked_penalty_permille: DEFAULT_ARCH_BOTTLENECKED_PENALTY,
            faulted_penalty_permille: DEFAULT_ARCH_FAULTED_PENALTY,
        }
    }
}

/// Borrowed inputs to [`McuArchitectureAuditReceipt::compose`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ArchitectureAuditInputs<'a> {
    pub xip: Option<&'a FlashXipBenchSnapshot>,
    pub memory_tiers: Option<&'a MemoryTierBudgetSnapshot>,
    pub dual_core: Option<&'a DualCoreBarrierSnapshot>,
}

/// Deterministic composed 3-monitor architectural audit receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchitectureAuditReceipt {
    pub overall: ArchitectureAuditVerdict,
    pub active_monitor_mask: u8,
    pub optimal_count: u8,
    pub bottlenecked_count: u8,
    pub faulted_count: u8,
    pub arch_score_permille: u16,
    pub worst_monitor_tag: [u8; ARCH_AUDIT_TAG_LEN],
    pub actual_bus_mode: FlashBusMode,
    pub actual_flash_mhz: u16,
    pub hot_iram_text_bytes: u32,
    pub total_ext_spills: u32,
    pub max_abs_heap_delta_bytes: u32,
    pub imbalance_max_permille: u16,
    pub xip_stall_p99_us: u32,
}

impl Default for ArchitectureAuditReceipt {
    fn default() -> Self {
        Self {
            overall: ArchitectureAuditVerdict::Optimal,
            active_monitor_mask: 0,
            optimal_count: 0,
            bottlenecked_count: 0,
            faulted_count: 0,
            arch_score_permille: 1_000,
            worst_monitor_tag: ARCH_TAG_NONE,
            actual_bus_mode: FlashBusMode::Quad,
            actual_flash_mhz: 0,
            hot_iram_text_bytes: 0,
            total_ext_spills: 0,
            max_abs_heap_delta_bytes: 0,
            imbalance_max_permille: 0,
            xip_stall_p99_us: 0,
        }
    }
}

impl ArchitectureAuditReceipt {
    /// Active ASCII prefix of `worst_monitor_tag`.
    #[inline]
    pub fn worst_monitor_str(&self) -> &str {
        tag_as_str(&self.worst_monitor_tag)
    }
}

/// Borrowed 3-monitor architectural composer combining `McuFlashXipBenchMonitor`,
/// `McuMemoryTierBudgetMonitor`, and `McuDualCoreBarrierMonitor`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuArchitectureAuditReceipt {
    cfg: ArchitectureAuditConfig,
}

impl McuArchitectureAuditReceipt {
    pub const fn new(cfg: ArchitectureAuditConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &ArchitectureAuditConfig {
        &self.cfg
    }

    /// Composes optional borrowed architectural monitor snapshots into one deterministic
    /// [`ArchitectureAuditReceipt`] with zero allocations.
    pub fn compose(&self, inputs: &ArchitectureAuditInputs<'_>) -> ArchitectureAuditReceipt {
        let mut mask = 0u8;
        let (mut optimal, mut bottlenecked, mut faulted) = (0u8, 0u8, 0u8);
        let mut score = 1_000u16;
        let mut actual_bus_mode = FlashBusMode::Quad;
        let mut actual_flash_mhz = 0u16;
        let mut hot_iram_text_bytes = 0u32;
        let mut total_ext_spills = 0u32;
        let mut max_abs_heap_delta_bytes = 0u32;
        let mut imbalance_max_permille = 0u16;
        let mut xip_stall_p99_us = 0u32;

        let mut worst_v = ArchitectureAuditVerdict::Optimal;
        let mut worst_weight = 0u32;
        let mut worst_tag = ARCH_TAG_NONE;

        if let Some(xip) = inputs.xip {
            mask |= ARCH_MASK_XIP;
            actual_bus_mode = xip.actual_bus_mode;
            actual_flash_mhz = xip.actual_flash_mhz;
            xip_stall_p99_us = xip.xip_stall_us.p99;
            let v = match xip.verdict {
                FlashXipVerdict::Optimal => ArchitectureAuditVerdict::Optimal,
                FlashXipVerdict::SuboptimalBusMode => ArchitectureAuditVerdict::Bottlenecked,
                FlashXipVerdict::BandwidthBottleneck => ArchitectureAuditVerdict::Faulted,
            };
            let weight = xip_stall_p99_us
                .saturating_add(1_000u32.saturating_sub(xip.bus_peak_ratio_permille as u32));
            record_monitor(
                v,
                weight,
                ARCH_TAG_XIP,
                self.cfg,
                &mut optimal,
                &mut bottlenecked,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        if let Some(m) = inputs.memory_tiers {
            mask |= ARCH_MASK_MEM_TIER;
            hot_iram_text_bytes = m.actual_hot_iram_text_bytes;
            total_ext_spills = m.window_ext_spills;
            max_abs_heap_delta_bytes = m.abs_steady_heap_delta_bytes.max;
            let v = match m.verdict {
                MemoryTierVerdict::InternalOptimal => ArchitectureAuditVerdict::Optimal,
                MemoryTierVerdict::ExtRamSpill => ArchitectureAuditVerdict::Bottlenecked,
                MemoryTierVerdict::HeapDrift => ArchitectureAuditVerdict::Faulted,
            };
            let weight = max_abs_heap_delta_bytes.saturating_add(total_ext_spills);
            record_monitor(
                v,
                weight,
                ARCH_TAG_MEM_TIER,
                self.cfg,
                &mut optimal,
                &mut bottlenecked,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        if let Some(dc) = inputs.dual_core {
            mask |= ARCH_MASK_DUAL_CORE;
            imbalance_max_permille = clamp_permille_u32(dc.imbalance_permille.max);
            let v = match dc.verdict {
                DualCoreBalanceVerdict::Balanced => ArchitectureAuditVerdict::Optimal,
                DualCoreBalanceVerdict::Skewed => ArchitectureAuditVerdict::Bottlenecked,
                DualCoreBalanceVerdict::Saturated => ArchitectureAuditVerdict::Faulted,
            };
            let weight = dc
                .barrier_wait_us
                .p99
                .saturating_add(imbalance_max_permille as u32);
            record_monitor(
                v,
                weight,
                ARCH_TAG_DUAL_CORE,
                self.cfg,
                &mut optimal,
                &mut bottlenecked,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        let overall = if faulted > 0 {
            ArchitectureAuditVerdict::Faulted
        } else if bottlenecked > 0 {
            ArchitectureAuditVerdict::Bottlenecked
        } else {
            ArchitectureAuditVerdict::Optimal
        };

        ArchitectureAuditReceipt {
            overall,
            active_monitor_mask: mask,
            optimal_count: optimal,
            bottlenecked_count: bottlenecked,
            faulted_count: faulted,
            arch_score_permille: score,
            worst_monitor_tag: worst_tag,
            actual_bus_mode,
            actual_flash_mhz,
            hot_iram_text_bytes,
            total_ext_spills,
            max_abs_heap_delta_bytes,
            imbalance_max_permille,
            xip_stall_p99_us,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_monitor(
    v: ArchitectureAuditVerdict,
    weight: u32,
    tag: [u8; ARCH_AUDIT_TAG_LEN],
    cfg: ArchitectureAuditConfig,
    optimal: &mut u8,
    bottlenecked: &mut u8,
    faulted: &mut u8,
    score: &mut u16,
    worst_v: &mut ArchitectureAuditVerdict,
    worst_weight: &mut u32,
    worst_tag: &mut [u8; ARCH_AUDIT_TAG_LEN],
) {
    match v {
        ArchitectureAuditVerdict::Optimal => *optimal = optimal.saturating_add(1),
        ArchitectureAuditVerdict::Bottlenecked => {
            *bottlenecked = bottlenecked.saturating_add(1);
            *score = score.saturating_sub(cfg.bottlenecked_penalty_permille);
        }
        ArchitectureAuditVerdict::Faulted => {
            *faulted = faulted.saturating_add(1);
            *score = score.saturating_sub(cfg.faulted_penalty_permille);
        }
    }
    if v != ArchitectureAuditVerdict::Optimal
        && (v > *worst_v
            || (v == *worst_v && (*worst_tag == ARCH_TAG_NONE || weight > *worst_weight)))
    {
        *worst_v = v;
        *worst_weight = weight;
        *worst_tag = tag;
    }
}

/// Encodes `r` into a lossless 48-byte little-endian `"DAA1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_daa1(r: &ArchitectureAuditReceipt, out: &mut [u8]) -> Result<usize, Daa1Error> {
    if out.len() < DAA1_WIRE_LEN {
        return Err(Daa1Error::BufferTooShort);
    }
    if r.active_monitor_mask > ARCH_MASK_ALL {
        return Err(Daa1Error::InvalidMask);
    }
    if !counts_consistent(
        r.active_monitor_mask,
        r.overall,
        r.optimal_count,
        r.bottlenecked_count,
        r.faulted_count,
    ) {
        return Err(Daa1Error::InvalidCounts);
    }
    if r.arch_score_permille > 1_000 || r.imbalance_max_permille > 1_000 {
        return Err(Daa1Error::InvalidScore);
    }
    if !is_valid_monitor_tag(&r.worst_monitor_tag) {
        return Err(Daa1Error::InvalidTag);
    }

    let flags = (r.overall as u8)
        | ((r.active_monitor_mask & 0x07) << 2)
        | (bus_mode_to_2bit(r.actual_bus_mode) << 5);
    let packed_counts = (r.optimal_count & 0x03)
        | ((r.bottlenecked_count & 0x03) << 2)
        | ((r.faulted_count & 0x03) << 4);

    let mut f = [0u8; DAA1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DAA1_MAGIC[i];
        i += 1;
    }
    f[4] = DAA1_VERSION;
    f[5] = flags;
    f[6] = packed_counts;
    f[7] = 0;
    put_u16_le(&mut f, 8, r.arch_score_permille);
    put_u16_le(&mut f, 10, r.actual_flash_mhz);
    put_u16_le(&mut f, 12, r.imbalance_max_permille);
    put_u32_le(&mut f, 14, r.hot_iram_text_bytes);
    put_u32_le(&mut f, 18, r.total_ext_spills);
    put_u32_le(&mut f, 22, r.max_abs_heap_delta_bytes);
    put_u32_le(&mut f, 26, r.xip_stall_p99_us);

    i = 0;
    while i < ARCH_AUDIT_TAG_LEN {
        f[30 + i] = r.worst_monitor_tag[i];
        i += 1;
    }
    // Bytes [38..44] remain 0 (reserved).

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);

    i = 0;
    while i < DAA1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DAA1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DAA1"` Castagnoli CRC-32C frame into an exact
/// [`ArchitectureAuditReceipt`].
pub fn decode_daa1(wire: &[u8]) -> Result<ArchitectureAuditReceipt, Daa1Error> {
    if wire.len() < DAA1_WIRE_LEN {
        return Err(Daa1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DAA1_MAGIC[i] {
            return Err(Daa1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DAA1_VERSION {
        return Err(Daa1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..44]) != get_u32_le(wire, 44) {
        return Err(Daa1Error::BadCrc);
    }

    let flags = wire[5];
    let packed_counts = wire[6];
    if (flags & 0x80) != 0 || (packed_counts & 0xC0) != 0 || wire[7] != 0 {
        return Err(Daa1Error::InvalidMask);
    }
    i = 38;
    while i < 44 {
        if wire[i] != 0 {
            return Err(Daa1Error::InvalidMask);
        }
        i += 1;
    }

    let overall =
        ArchitectureAuditVerdict::from_u8(flags & 0x03).ok_or(Daa1Error::InvalidVerdict)?;
    let active_monitor_mask = (flags >> 2) & 0x07;
    let actual_bus_mode = bus_mode_from_2bit((flags >> 5) & 0x03);

    let optimal_count = packed_counts & 0x03;
    let bottlenecked_count = (packed_counts >> 2) & 0x03;
    let faulted_count = (packed_counts >> 4) & 0x03;
    if !counts_consistent(
        active_monitor_mask,
        overall,
        optimal_count,
        bottlenecked_count,
        faulted_count,
    ) {
        return Err(Daa1Error::InvalidCounts);
    }

    let arch_score_permille = get_u16_le(wire, 8);
    let actual_flash_mhz = get_u16_le(wire, 10);
    let imbalance_max_permille = get_u16_le(wire, 12);
    if arch_score_permille > 1_000 || imbalance_max_permille > 1_000 {
        return Err(Daa1Error::InvalidScore);
    }

    let hot_iram_text_bytes = get_u32_le(wire, 14);
    let total_ext_spills = get_u32_le(wire, 18);
    let max_abs_heap_delta_bytes = get_u32_le(wire, 22);
    let xip_stall_p99_us = get_u32_le(wire, 26);

    let mut worst_monitor_tag = [0u8; ARCH_AUDIT_TAG_LEN];
    i = 0;
    while i < ARCH_AUDIT_TAG_LEN {
        worst_monitor_tag[i] = wire[30 + i];
        i += 1;
    }
    if !is_valid_monitor_tag(&worst_monitor_tag) {
        return Err(Daa1Error::InvalidTag);
    }

    Ok(ArchitectureAuditReceipt {
        overall,
        active_monitor_mask,
        optimal_count,
        bottlenecked_count,
        faulted_count,
        arch_score_permille,
        worst_monitor_tag,
        actual_bus_mode,
        actual_flash_mhz,
        hot_iram_text_bytes,
        total_ext_spills,
        max_abs_heap_delta_bytes,
        imbalance_max_permille,
        xip_stall_p99_us,
    })
}

/// Serializes [`ArchitectureAuditReceipt`] as compact zero-`core::fmt` JSON for
/// `/v1/platform/arch-audit` (strictly omitting `min` keys).
pub fn write_architecture_audit_receipt_json(
    out: &mut [u8],
    r: &ArchitectureAuditReceipt,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/platform/arch-audit\",\"overall\":\"")?;
    w.bytes(r.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"active_monitor_mask\":")?;
    w.u32(r.active_monitor_mask as u32)?;
    w.bytes(b",\"optimal_count\":")?;
    w.u32(r.optimal_count as u32)?;
    w.bytes(b",\"bottlenecked_count\":")?;
    w.u32(r.bottlenecked_count as u32)?;
    w.bytes(b",\"faulted_count\":")?;
    w.u32(r.faulted_count as u32)?;
    w.bytes(b",\"arch_score_permille\":")?;
    w.u32(r.arch_score_permille as u32)?;
    w.bytes(b",\"worst_monitor_tag\":\"")?;
    w.bytes(&r.worst_monitor_tag[..tag_len(&r.worst_monitor_tag)])?;
    w.bytes(b"\",\"actual_bus_mode\":\"")?;
    w.bytes(r.actual_bus_mode.as_str().as_bytes())?;
    w.bytes(b"\",\"actual_flash_mhz\":")?;
    w.u32(r.actual_flash_mhz as u32)?;
    w.bytes(b",\"hot_iram_text_bytes\":")?;
    w.u32(r.hot_iram_text_bytes)?;
    w.bytes(b",\"total_ext_spills\":")?;
    w.u32(r.total_ext_spills)?;
    w.bytes(b",\"max_abs_heap_delta_bytes\":")?;
    w.u32(r.max_abs_heap_delta_bytes)?;
    w.bytes(b",\"imbalance_max_permille\":")?;
    w.u32(r.imbalance_max_permille as u32)?;
    w.bytes(b",\"xip_stall_p99_us\":")?;
    w.u32(r.xip_stall_p99_us)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn bus_mode_to_2bit(m: FlashBusMode) -> u8 {
    match m {
        FlashBusMode::Spi => 0,
        FlashBusMode::Dual => 1,
        FlashBusMode::Quad => 2,
        FlashBusMode::Octal => 3,
    }
}

#[inline]
const fn bus_mode_from_2bit(v: u8) -> FlashBusMode {
    match v {
        0 => FlashBusMode::Spi,
        1 => FlashBusMode::Dual,
        2 => FlashBusMode::Quad,
        _ => FlashBusMode::Octal,
    }
}

#[inline]
const fn popcount_u3(mask: u8) -> u8 {
    (mask & 1) + ((mask >> 1) & 1) + ((mask >> 2) & 1)
}

#[inline]
const fn counts_consistent(
    mask: u8,
    overall: ArchitectureAuditVerdict,
    optimal: u8,
    bottlenecked: u8,
    faulted: u8,
) -> bool {
    let total = optimal.saturating_add(bottlenecked).saturating_add(faulted);
    if total != popcount_u3(mask) {
        return false;
    }
    match overall {
        ArchitectureAuditVerdict::Faulted => faulted > 0,
        ArchitectureAuditVerdict::Bottlenecked => faulted == 0 && bottlenecked > 0,
        ArchitectureAuditVerdict::Optimal => faulted == 0 && bottlenecked == 0,
    }
}

#[inline]
const fn clamp_permille_u32(v: u32) -> u16 {
    if v > 1_000 { 1_000 } else { v as u16 }
}

#[inline]
const fn is_valid_monitor_tag(tag: &[u8; ARCH_AUDIT_TAG_LEN]) -> bool {
    eq_tag(tag, &ARCH_TAG_NONE)
        || eq_tag(tag, &ARCH_TAG_XIP)
        || eq_tag(tag, &ARCH_TAG_MEM_TIER)
        || eq_tag(tag, &ARCH_TAG_DUAL_CORE)
}

#[inline]
const fn eq_tag(a: &[u8; ARCH_AUDIT_TAG_LEN], b: &[u8; ARCH_AUDIT_TAG_LEN]) -> bool {
    let mut i = 0usize;
    while i < ARCH_AUDIT_TAG_LEN {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
const fn tag_len(tag: &[u8; ARCH_AUDIT_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < ARCH_AUDIT_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; ARCH_AUDIT_TAG_LEN]) -> &str {
    core::str::from_utf8(&tag[..tag_len(tag)]).unwrap_or("")
}

#[inline]
fn put_u16_le(dst: &mut [u8], off: usize, v: u16) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
}

#[inline]
fn put_u32_le(dst: &mut [u8], off: usize, v: u32) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
    dst[off + 2] = b[2];
    dst[off + 3] = b[3];
}

#[inline]
fn get_u16_le(src: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([src[off], src[off + 1]])
}

#[inline]
fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}
