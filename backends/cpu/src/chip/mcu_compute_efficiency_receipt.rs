//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 2-monitor compute-efficiency receipt composer ([`McuComputeEfficiencyReceipt`]) +
//! lossless 48-byte `"DCE1"` Castagnoli CRC-32C binary wire codec +
//! `/v1/runtime/compute-efficiency` JSON.
//!
//! Composes borrowed snapshots from [`super::mcu_flash_xip_bench_monitor::McuFlashXipBenchMonitor`]
//! and [`super::mcu_dual_core_barrier_monitor::McuDualCoreBarrierMonitor`] into one deterministic
//! [`ComputeEfficiencyReceipt`] (strictly omitting `min`), serializes compact JSON via
//! [`write_compute_efficiency_receipt_json`], and packs/unpacks lossless 48-byte LE `"DCE1"` frames
//! via [`encode_dce1`] / [`decode_dce1`].

use super::mcu_dual_core_barrier_monitor::{DualCoreBalanceVerdict, DualCoreBarrierSnapshot};
use super::mcu_flash_xip_bench_monitor::{FlashBusMode, FlashXipBenchSnapshot, FlashXipVerdict};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Compute Efficiency Receipt frames (`"DCE1"`).
pub const DCE1_MAGIC: [u8; 4] = *b"DCE1";
/// Wire format version (`1`).
pub const DCE1_VERSION: u8 = 1;
/// Exact wire length in bytes (`44 B` payload + `4 B` Castagnoli CRC-32C = `48 B`).
pub const DCE1_WIRE_LEN: usize = 48;
/// Fixed ASCII tag width for `primary_bottleneck_tag` (`8` bytes).
pub const COMPUTE_EFF_TAG_LEN: usize = 8;
/// `active_mask` bit indicating a [`FlashXipBenchSnapshot`] was supplied.
pub const COMPUTE_EFF_MASK_FLASH_XIP: u8 = 1 << 0;
/// `active_mask` bit indicating a [`DualCoreBarrierSnapshot`] was supplied.
pub const COMPUTE_EFF_MASK_DUAL_CORE: u8 = 1 << 1;
/// Valid mask bits (`0b11`).
pub const COMPUTE_EFF_MASK_ALL: u8 = COMPUTE_EFF_MASK_FLASH_XIP | COMPUTE_EFF_MASK_DUAL_CORE;

pub const DEFAULT_EFF_XIP_BUS_PENALTY: u16 = 250;
pub const DEFAULT_EFF_XIP_BW_PENALTY: u16 = 300;
pub const DEFAULT_EFF_CORE_SKEW_PENALTY: u16 = 200;
pub const DEFAULT_EFF_CORE_SAT_PENALTY: u16 = 400;

/// Canonical bottleneck tag: no active bottleneck (`"none"`).
pub const BOTTLENECK_TAG_NONE: [u8; COMPUTE_EFF_TAG_LEN] = *b"none\0\0\0\0";
/// Canonical bottleneck tag: flash bus width or clock misconfiguration (`"xip_bus"`).
pub const BOTTLENECK_TAG_XIP_BUS: [u8; COMPUTE_EFF_TAG_LEN] = *b"xip_bus\0";
/// Canonical bottleneck tag: Flash XIP / external-RAM bandwidth or stall bottleneck (`"xip_bw"`).
pub const BOTTLENECK_TAG_XIP_BW: [u8; COMPUTE_EFF_TAG_LEN] = *b"xip_bw\0\0";
/// Canonical bottleneck tag: dual-core load imbalance (`"core_imb"`).
pub const BOTTLENECK_TAG_CORE_IMB: [u8; COMPUTE_EFF_TAG_LEN] = *b"core_imb";
/// Canonical bottleneck tag: at least one CPU core saturated (`"core_sat"`).
pub const BOTTLENECK_TAG_CORE_SAT: [u8; COMPUTE_EFF_TAG_LEN] = *b"core_sat";
/// Canonical bottleneck tag: inter-core barrier wait or count skew (`"barrier"`).
pub const BOTTLENECK_TAG_BARRIER: [u8; COMPUTE_EFF_TAG_LEN] = *b"barrier\0";

/// Combined 2-monitor compute-efficiency verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ComputeEfficiencyVerdict {
    /// Flash XIP bus, external RAM, and dual-core balance/barriers are all healthy.
    #[default]
    Optimal = 0,
    /// Bus misconfiguration, memory bandwidth bottleneck, core imbalance, or barrier skew.
    Bottlenecked = 1,
    /// At least one CPU core is saturated above `max_core_util_permille`.
    Saturated = 2,
}

impl ComputeEfficiencyVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Optimal => "optimal",
            Self::Bottlenecked => "bottlenecked",
            Self::Saturated => "saturated",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Optimal),
            1 => Some(Self::Bottlenecked),
            2 => Some(Self::Saturated),
            _ => None,
        }
    }
}

/// Fail-closed validation error returned by [`encode_dce1`] and [`decode_dce1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dce1Error {
    /// Input or output slice has fewer than [`DCE1_WIRE_LEN`] (`48`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DCE1_MAGIC`] (`"DCE1"`).
    BadMagic,
    /// Version byte did not match [`DCE1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..44]`.
    BadCrc,
    /// Reserved bytes were non-zero or `active_mask > 0b11`.
    InvalidFlags,
    /// Unknown `ComputeEfficiencyVerdict` discriminant (`> 2`).
    InvalidVerdict,
    /// Unknown `FlashBusMode` encoding (not `1`, `2`, `4`, or `8`).
    InvalidBusMode,
    /// Score or permille field exceeded `1_000`.
    InvalidScore,
    /// Stall quantiles violated `xip_stall_p99_us <= xip_stall_max_us`.
    InvalidTimings,
    /// `primary_bottleneck_tag` did not match one of the 6 canonical tags.
    InvalidTag,
}

/// Scoring penalties for [`McuComputeEfficiencyReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComputeEfficiencyConfig {
    pub xip_bus_penalty_permille: u16,
    pub xip_bw_penalty_permille: u16,
    pub core_skew_penalty_permille: u16,
    pub core_sat_penalty_permille: u16,
}

impl Default for ComputeEfficiencyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ComputeEfficiencyConfig {
    pub const fn new() -> Self {
        Self {
            xip_bus_penalty_permille: DEFAULT_EFF_XIP_BUS_PENALTY,
            xip_bw_penalty_permille: DEFAULT_EFF_XIP_BW_PENALTY,
            core_skew_penalty_permille: DEFAULT_EFF_CORE_SKEW_PENALTY,
            core_sat_penalty_permille: DEFAULT_EFF_CORE_SAT_PENALTY,
        }
    }
}

/// Borrowed inputs to [`McuComputeEfficiencyReceipt::compose`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ComputeEfficiencyInputs<'a> {
    pub flash_xip: Option<&'a FlashXipBenchSnapshot>,
    pub dual_core: Option<&'a DualCoreBarrierSnapshot>,
}

/// Deterministic composed compute-efficiency receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComputeEfficiencyReceipt {
    pub overall: ComputeEfficiencyVerdict,
    pub active_mask: u8,
    pub compute_efficiency_score_permille: u16,
    pub actual_bus_mode: FlashBusMode,
    pub actual_flash_mhz: u16,
    pub xip_stall_p99_us: u32,
    pub xip_stall_max_us: u32,
    pub core0_util_p99_permille: u16,
    pub core1_util_p99_permille: u16,
    pub imbalance_max_permille: u16,
    pub barrier_wait_p99_us: u32,
    pub primary_bottleneck_tag: [u8; COMPUTE_EFF_TAG_LEN],
}

impl Default for ComputeEfficiencyReceipt {
    fn default() -> Self {
        Self {
            overall: ComputeEfficiencyVerdict::Optimal,
            active_mask: 0,
            compute_efficiency_score_permille: 1_000,
            actual_bus_mode: FlashBusMode::Quad,
            actual_flash_mhz: 0,
            xip_stall_p99_us: 0,
            xip_stall_max_us: 0,
            core0_util_p99_permille: 0,
            core1_util_p99_permille: 0,
            imbalance_max_permille: 0,
            barrier_wait_p99_us: 0,
            primary_bottleneck_tag: BOTTLENECK_TAG_NONE,
        }
    }
}

impl ComputeEfficiencyReceipt {
    /// Active ASCII prefix of `primary_bottleneck_tag`.
    #[inline]
    pub fn primary_bottleneck_str(&self) -> &str {
        tag_as_str(&self.primary_bottleneck_tag)
    }
}

/// Borrowed 2-monitor composer combining [`super::mcu_flash_xip_bench_monitor::McuFlashXipBenchMonitor`]
/// and [`super::mcu_dual_core_barrier_monitor::McuDualCoreBarrierMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuComputeEfficiencyReceipt {
    cfg: ComputeEfficiencyConfig,
}

impl McuComputeEfficiencyReceipt {
    pub const fn new(cfg: ComputeEfficiencyConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &ComputeEfficiencyConfig {
        &self.cfg
    }

    /// Composes borrowed Flash XIP and dual-core barrier snapshots into one deterministic
    /// [`ComputeEfficiencyReceipt`] with zero allocations.
    pub fn compose(&self, inputs: &ComputeEfficiencyInputs<'_>) -> ComputeEfficiencyReceipt {
        let mut active_mask = 0u8;
        let mut overall = ComputeEfficiencyVerdict::Optimal;
        let mut score = 1_000u16;
        let mut actual_bus_mode = FlashBusMode::Quad;
        let mut actual_flash_mhz = 0u16;
        let mut xip_stall_p99_us = 0u32;
        let mut xip_stall_max_us = 0u32;
        let mut core0_util_p99_permille = 0u16;
        let mut core1_util_p99_permille = 0u16;
        let mut imbalance_max_permille = 0u16;
        let mut barrier_wait_p99_us = 0u32;

        let mut xip_bus_issue = false;
        let mut xip_bw_issue = false;
        let mut core_sat_issue = false;
        let mut core_imb_issue = false;
        let mut barrier_issue = false;

        if let Some(xip) = inputs.flash_xip {
            active_mask |= COMPUTE_EFF_MASK_FLASH_XIP;
            actual_bus_mode = xip.actual_bus_mode;
            actual_flash_mhz = xip.actual_flash_mhz;
            xip_stall_p99_us = xip.xip_stall_us.p99;
            xip_stall_max_us = xip.xip_stall_us.max;
            if xip_stall_p99_us > xip_stall_max_us {
                xip_stall_max_us = xip_stall_p99_us;
            }
            if xip.bus_mode_mismatch
                || xip.flash_mhz_shortfall
                || xip.verdict == FlashXipVerdict::SuboptimalBusMode
            {
                xip_bus_issue = true;
                score = score.saturating_sub(self.cfg.xip_bus_penalty_permille);
            }
            if xip.verdict == FlashXipVerdict::BandwidthBottleneck {
                xip_bw_issue = true;
                score = score.saturating_sub(self.cfg.xip_bw_penalty_permille);
            }
            if xip.verdict != FlashXipVerdict::Optimal
                && ComputeEfficiencyVerdict::Bottlenecked > overall
            {
                overall = ComputeEfficiencyVerdict::Bottlenecked;
            }
        }

        if let Some(dc) = inputs.dual_core {
            active_mask |= COMPUTE_EFF_MASK_DUAL_CORE;
            core0_util_p99_permille = clamp_permille_u32(dc.core0_util_permille.p99);
            core1_util_p99_permille = clamp_permille_u32(dc.core1_util_permille.p99);
            imbalance_max_permille = clamp_permille_u32(dc.imbalance_permille.max);
            barrier_wait_p99_us = dc.barrier_wait_us.p99;

            match dc.verdict {
                DualCoreBalanceVerdict::Balanced => {}
                DualCoreBalanceVerdict::Skewed => {
                    score = score.saturating_sub(self.cfg.core_skew_penalty_permille);
                    if ComputeEfficiencyVerdict::Bottlenecked > overall {
                        overall = ComputeEfficiencyVerdict::Bottlenecked;
                    }
                    if dc.barrier_wait_us.p99 > dc.max_barrier_wait_us
                        || dc.barrier_count_overruns > 0
                    {
                        barrier_issue = true;
                    }
                    if dc.imbalance_permille.p99 > dc.max_imbalance_permille as u32
                        || !barrier_issue
                    {
                        core_imb_issue = true;
                    }
                }
                DualCoreBalanceVerdict::Saturated => {
                    core_sat_issue = true;
                    score = score.saturating_sub(self.cfg.core_sat_penalty_permille);
                    overall = ComputeEfficiencyVerdict::Saturated;
                }
            }
        }

        let primary_bottleneck_tag = if core_sat_issue {
            BOTTLENECK_TAG_CORE_SAT
        } else if xip_bus_issue {
            BOTTLENECK_TAG_XIP_BUS
        } else if xip_bw_issue {
            BOTTLENECK_TAG_XIP_BW
        } else if barrier_issue {
            BOTTLENECK_TAG_BARRIER
        } else if core_imb_issue {
            BOTTLENECK_TAG_CORE_IMB
        } else {
            BOTTLENECK_TAG_NONE
        };

        ComputeEfficiencyReceipt {
            overall,
            active_mask,
            compute_efficiency_score_permille: score,
            actual_bus_mode,
            actual_flash_mhz,
            xip_stall_p99_us,
            xip_stall_max_us,
            core0_util_p99_permille,
            core1_util_p99_permille,
            imbalance_max_permille,
            barrier_wait_p99_us,
            primary_bottleneck_tag,
        }
    }
}

/// Encodes `r` into a lossless 48-byte little-endian `"DCE1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_dce1(r: &ComputeEfficiencyReceipt, out: &mut [u8]) -> Result<usize, Dce1Error> {
    if out.len() < DCE1_WIRE_LEN {
        return Err(Dce1Error::BufferTooShort);
    }
    if r.active_mask > COMPUTE_EFF_MASK_ALL {
        return Err(Dce1Error::InvalidFlags);
    }
    if r.compute_efficiency_score_permille > 1_000
        || r.core0_util_p99_permille > 1_000
        || r.core1_util_p99_permille > 1_000
        || r.imbalance_max_permille > 1_000
    {
        return Err(Dce1Error::InvalidScore);
    }
    if r.xip_stall_p99_us > r.xip_stall_max_us {
        return Err(Dce1Error::InvalidTimings);
    }
    if !is_valid_bottleneck_tag(&r.primary_bottleneck_tag) {
        return Err(Dce1Error::InvalidTag);
    }

    let flags =
        (r.overall as u8) | ((r.active_mask & 0x03) << 2) | ((r.actual_bus_mode as u8) << 4);

    let mut f = [0u8; DCE1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DCE1_MAGIC[i];
        i += 1;
    }
    f[4] = DCE1_VERSION;
    f[5] = flags;
    put_u16_le(&mut f, 6, r.compute_efficiency_score_permille);
    put_u16_le(&mut f, 8, r.actual_flash_mhz);
    put_u16_le(&mut f, 10, r.core0_util_p99_permille);
    put_u16_le(&mut f, 12, r.core1_util_p99_permille);
    put_u16_le(&mut f, 14, r.imbalance_max_permille);
    put_u32_le(&mut f, 16, r.xip_stall_p99_us);
    put_u32_le(&mut f, 20, r.xip_stall_max_us);
    put_u32_le(&mut f, 24, r.barrier_wait_p99_us);

    i = 0;
    while i < COMPUTE_EFF_TAG_LEN {
        f[28 + i] = r.primary_bottleneck_tag[i];
        i += 1;
    }
    // Bytes [36..44] remain 0 (reserved).

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);

    i = 0;
    while i < DCE1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DCE1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DCE1"` Castagnoli CRC-32C frame into an exact
/// [`ComputeEfficiencyReceipt`].
pub fn decode_dce1(wire: &[u8]) -> Result<ComputeEfficiencyReceipt, Dce1Error> {
    if wire.len() < DCE1_WIRE_LEN {
        return Err(Dce1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DCE1_MAGIC[i] {
            return Err(Dce1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DCE1_VERSION {
        return Err(Dce1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..44]) != get_u32_le(wire, 44) {
        return Err(Dce1Error::BadCrc);
    }

    i = 36;
    while i < 44 {
        if wire[i] != 0 {
            return Err(Dce1Error::InvalidFlags);
        }
        i += 1;
    }

    let flags = wire[5];
    let overall =
        ComputeEfficiencyVerdict::from_u8(flags & 0x03).ok_or(Dce1Error::InvalidVerdict)?;
    let active_mask = (flags >> 2) & 0x03;
    let actual_bus_mode =
        FlashBusMode::from_width_bits(flags >> 4).ok_or(Dce1Error::InvalidBusMode)?;

    let compute_efficiency_score_permille = get_u16_le(wire, 6);
    let actual_flash_mhz = get_u16_le(wire, 8);
    let core0_util_p99_permille = get_u16_le(wire, 10);
    let core1_util_p99_permille = get_u16_le(wire, 12);
    let imbalance_max_permille = get_u16_le(wire, 14);
    if compute_efficiency_score_permille > 1_000
        || core0_util_p99_permille > 1_000
        || core1_util_p99_permille > 1_000
        || imbalance_max_permille > 1_000
    {
        return Err(Dce1Error::InvalidScore);
    }

    let xip_stall_p99_us = get_u32_le(wire, 16);
    let xip_stall_max_us = get_u32_le(wire, 20);
    let barrier_wait_p99_us = get_u32_le(wire, 24);
    if xip_stall_p99_us > xip_stall_max_us {
        return Err(Dce1Error::InvalidTimings);
    }

    let mut primary_bottleneck_tag = [0u8; COMPUTE_EFF_TAG_LEN];
    i = 0;
    while i < COMPUTE_EFF_TAG_LEN {
        primary_bottleneck_tag[i] = wire[28 + i];
        i += 1;
    }
    if !is_valid_bottleneck_tag(&primary_bottleneck_tag) {
        return Err(Dce1Error::InvalidTag);
    }

    Ok(ComputeEfficiencyReceipt {
        overall,
        active_mask,
        compute_efficiency_score_permille,
        actual_bus_mode,
        actual_flash_mhz,
        xip_stall_p99_us,
        xip_stall_max_us,
        core0_util_p99_permille,
        core1_util_p99_permille,
        imbalance_max_permille,
        barrier_wait_p99_us,
        primary_bottleneck_tag,
    })
}

/// Serializes [`ComputeEfficiencyReceipt`] as compact zero-`core::fmt` JSON for
/// `/v1/runtime/compute-efficiency` (strictly omitting `min` keys).
pub fn write_compute_efficiency_receipt_json(
    out: &mut [u8],
    r: &ComputeEfficiencyReceipt,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/runtime/compute-efficiency\",\"overall\":\"")?;
    w.bytes(r.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"active_mask\":")?;
    w.u32(r.active_mask as u32)?;
    w.bytes(b",\"compute_efficiency_score_permille\":")?;
    w.u32(r.compute_efficiency_score_permille as u32)?;
    w.bytes(b",\"actual_bus_mode\":\"")?;
    w.bytes(r.actual_bus_mode.as_str().as_bytes())?;
    w.bytes(b"\",\"actual_flash_mhz\":")?;
    w.u32(r.actual_flash_mhz as u32)?;
    w.bytes(b",\"xip_stall_p99_us\":")?;
    w.u32(r.xip_stall_p99_us)?;
    w.bytes(b",\"xip_stall_max_us\":")?;
    w.u32(r.xip_stall_max_us)?;
    w.bytes(b",\"core0_util_p99_permille\":")?;
    w.u32(r.core0_util_p99_permille as u32)?;
    w.bytes(b",\"core1_util_p99_permille\":")?;
    w.u32(r.core1_util_p99_permille as u32)?;
    w.bytes(b",\"imbalance_max_permille\":")?;
    w.u32(r.imbalance_max_permille as u32)?;
    w.bytes(b",\"barrier_wait_p99_us\":")?;
    w.u32(r.barrier_wait_p99_us)?;
    w.bytes(b",\"primary_bottleneck_tag\":\"")?;
    w.bytes(&r.primary_bottleneck_tag[..tag_len(&r.primary_bottleneck_tag)])?;
    w.bytes(b"\"}")?;
    Ok(w.len())
}

#[inline]
const fn clamp_permille_u32(v: u32) -> u16 {
    if v > 1_000 { 1_000 } else { v as u16 }
}

#[inline]
const fn is_valid_bottleneck_tag(tag: &[u8; COMPUTE_EFF_TAG_LEN]) -> bool {
    eq_tag(tag, &BOTTLENECK_TAG_NONE)
        || eq_tag(tag, &BOTTLENECK_TAG_XIP_BUS)
        || eq_tag(tag, &BOTTLENECK_TAG_XIP_BW)
        || eq_tag(tag, &BOTTLENECK_TAG_CORE_IMB)
        || eq_tag(tag, &BOTTLENECK_TAG_CORE_SAT)
        || eq_tag(tag, &BOTTLENECK_TAG_BARRIER)
}

#[inline]
const fn eq_tag(a: &[u8; COMPUTE_EFF_TAG_LEN], b: &[u8; COMPUTE_EFF_TAG_LEN]) -> bool {
    let mut i = 0usize;
    while i < COMPUTE_EFF_TAG_LEN {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
const fn tag_len(tag: &[u8; COMPUTE_EFF_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < COMPUTE_EFF_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; COMPUTE_EFF_TAG_LEN]) -> &str {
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
