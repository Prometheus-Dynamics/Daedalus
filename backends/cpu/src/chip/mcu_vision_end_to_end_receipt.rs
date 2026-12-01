//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-stage end-to-end vision pipeline receipt composer
//! ([`McuVisionPipelineEndToEndReceipt`]) + lossless 48-byte `"DVE1"` Castagnoli CRC-32C binary
//! wire codec + `/v1/vision/end-to-end` JSON.
//!
//! Composes optional borrowed snapshots/receipts from
//! [`super::mcu_mipi_csi_phy_monitor::McuMipiCsiPhyMonitor`] (`csi_phy`),
//! [`super::mcu_vision_pacing_receipt::McuVisionPacingReceipt`] (`pacing`), and
//! [`super::mcu_display_subsystem_receipt::McuDisplaySubsystemReceipt`] (`display`) into one
//! deterministic [`VisionPipelineEndToEndReceipt`] (strictly omitting `min`), serializes compact
//! JSON via [`write_vision_end_to_end_receipt_json`], and packs/unpacks lossless 48-byte LE
//! `"DVE1"` frames via [`encode_dve1`] / [`decode_dve1`].

use super::mcu_display_subsystem_receipt::{DisplaySubsystemReceipt, DisplaySubsystemVerdict};
use super::mcu_mipi_csi_phy_monitor::{MipiCsiPhySnapshot, MipiCsiPhyVerdict};
use super::mcu_vision_pacing_receipt::{PacingReceiptVerdict, VisionPacingReceipt};
use super::nv_blob::crc32c;
use super::stats::period_us_to_fps_x10;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for End-to-End Vision Pipeline Receipt frames (`"DVE1"`).
pub const DVE1_MAGIC: [u8; 4] = *b"DVE1";
/// Wire format version (`1`).
pub const DVE1_VERSION: u8 = 1;
/// Exact wire length in bytes (`44 B` payload + `4 B` Castagnoli CRC-32C = `48 B`).
pub const DVE1_WIRE_LEN: usize = 48;
/// Fixed ASCII tag width for `worst_stage_tag` (`8` bytes).
pub const VISION_E2E_TAG_LEN: usize = 8;

/// `active_stage_mask` bit indicating `csi_phy` (`McuMipiCsiPhyMonitor`) was supplied.
pub const VISION_E2E_MASK_CSI_PHY: u8 = 1 << 0;
/// `active_stage_mask` bit indicating `pacing` (`McuVisionPacingReceipt`) was supplied.
pub const VISION_E2E_MASK_PACING: u8 = 1 << 1;
/// `active_stage_mask` bit indicating `display` (`McuDisplaySubsystemReceipt`) was supplied.
pub const VISION_E2E_MASK_DISPLAY: u8 = 1 << 2;
/// All 3 end-to-end vision stage bits (`0x07`).
pub const VISION_E2E_MASK_ALL: u8 =
    VISION_E2E_MASK_CSI_PHY | VISION_E2E_MASK_PACING | VISION_E2E_MASK_DISPLAY;

/// Default score penalty (permille) for each `Tight` stage (`200`).
pub const DEFAULT_VISION_E2E_TIGHT_PENALTY: u16 = 200;
/// Default score penalty (permille) for each `Faulted` stage (`450`).
pub const DEFAULT_VISION_E2E_FAULTED_PENALTY: u16 = 450;

/// Canonical stage tag when all active stages are locked (`"none"`).
pub const VISION_E2E_TAG_NONE: [u8; VISION_E2E_TAG_LEN] = *b"none\0\0\0\0";
/// Canonical stage tag for `McuMipiCsiPhyMonitor` (`"csi_phy"`).
pub const VISION_E2E_TAG_CSI_PHY: [u8; VISION_E2E_TAG_LEN] = *b"csi_phy\0";
/// Canonical stage tag for `McuVisionPacingReceipt` (`"pacing"`).
pub const VISION_E2E_TAG_PACING: [u8; VISION_E2E_TAG_LEN] = *b"pacing\0\0";
/// Canonical stage tag for `McuDisplaySubsystemReceipt` (`"display"`).
pub const VISION_E2E_TAG_DISPLAY: [u8; VISION_E2E_TAG_LEN] = *b"display\0";

/// Combined 3-stage end-to-end vision pipeline verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum EndToEndVisionVerdict {
    /// Capture PHY, frame pacing/stage budgets, and display subsystem are all locked/clean.
    #[default]
    Locked = 0,
    /// At least one stage is degraded or tight (ECC/jitter, tight pacing headroom, display risk).
    Tight = 1,
    /// At least one stage is faulted (CSI link fault, pacing slip, display underrun/fault).
    Faulted = 2,
}

impl EndToEndVisionVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Tight => "tight",
            Self::Faulted => "faulted",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Locked),
            1 => Some(Self::Tight),
            2 => Some(Self::Faulted),
            _ => None,
        }
    }
}

/// Fail-closed validation error returned by [`encode_dve1`] and [`decode_dve1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dve1Error {
    /// Input or output slice has fewer than [`DVE1_WIRE_LEN`] (`48`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DVE1_MAGIC`] (`"DVE1"`).
    BadMagic,
    /// Version byte did not match [`DVE1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..44]`.
    BadCrc,
    /// `active_stage_mask > 0x07` or reserved flag bits/bytes were non-zero.
    InvalidMask,
    /// Unknown `EndToEndVisionVerdict` discriminant (`> 2`).
    InvalidVerdict,
    /// Stage counts disagreed with `active_stage_mask` or `overall`.
    InvalidCounts,
    /// `end_to_end_score_permille` exceeded `1_000`.
    InvalidScore,
    /// `worst_stage_tag` did not match one of `"none" | "csi_phy" | "pacing" | "display"`.
    InvalidTag,
}

/// Scoring penalties for [`McuVisionPipelineEndToEndReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionEndToEndConfig {
    pub tight_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for VisionEndToEndConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl VisionEndToEndConfig {
    pub const fn new() -> Self {
        Self {
            tight_penalty_permille: DEFAULT_VISION_E2E_TIGHT_PENALTY,
            faulted_penalty_permille: DEFAULT_VISION_E2E_FAULTED_PENALTY,
        }
    }
}

/// Borrowed inputs to [`McuVisionPipelineEndToEndReceipt::compose`].
#[derive(Clone, Copy, Debug, Default)]
pub struct VisionPipelineEndToEndInputs<'a> {
    pub csi_phy: Option<&'a MipiCsiPhySnapshot>,
    pub pacing: Option<&'a VisionPacingReceipt>,
    pub display: Option<&'a DisplaySubsystemReceipt>,
}

/// Deterministic composed 3-stage end-to-end vision pipeline receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionPipelineEndToEndReceipt {
    pub overall: EndToEndVisionVerdict,
    pub active_stage_mask: u8,
    pub locked_count: u8,
    pub tight_count: u8,
    pub faulted_count: u8,
    pub end_to_end_score_permille: u16,
    pub worst_stage_tag: [u8; VISION_E2E_TAG_LEN],
    pub measured_fps_x10: u16,
    pub loop_max_us: u32,
    pub det_max_us: u32,
    pub total_link_errors: u32,
    pub total_display_faults: u32,
}

impl Default for VisionPipelineEndToEndReceipt {
    fn default() -> Self {
        Self {
            overall: EndToEndVisionVerdict::Locked,
            active_stage_mask: 0,
            locked_count: 0,
            tight_count: 0,
            faulted_count: 0,
            end_to_end_score_permille: 1_000,
            worst_stage_tag: VISION_E2E_TAG_NONE,
            measured_fps_x10: 0,
            loop_max_us: 0,
            det_max_us: 0,
            total_link_errors: 0,
            total_display_faults: 0,
        }
    }
}

impl VisionPipelineEndToEndReceipt {
    /// Active ASCII prefix of `worst_stage_tag`.
    #[inline]
    pub fn worst_stage_str(&self) -> &str {
        tag_as_str(&self.worst_stage_tag)
    }
}

/// Borrowed 3-stage end-to-end vision composer combining `McuMipiCsiPhyMonitor`,
/// `McuVisionPacingReceipt`, and `McuDisplaySubsystemReceipt`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuVisionPipelineEndToEndReceipt {
    cfg: VisionEndToEndConfig,
}

impl McuVisionPipelineEndToEndReceipt {
    pub const fn new(cfg: VisionEndToEndConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &VisionEndToEndConfig {
        &self.cfg
    }

    /// Composes optional borrowed capture, pacing, and display stage receipts/snapshots into one
    /// deterministic [`VisionPipelineEndToEndReceipt`] with zero allocations.
    pub fn compose(
        &self,
        inputs: &VisionPipelineEndToEndInputs<'_>,
    ) -> VisionPipelineEndToEndReceipt {
        let mut mask = 0u8;
        let (mut locked, mut tight, mut faulted) = (0u8, 0u8, 0u8);
        let mut score = 1_000u16;
        let mut measured_fps_x10 = 0u16;
        let mut loop_max_us = 0u32;
        let mut det_max_us = 0u32;
        let mut total_link_errors = 0u32;
        let mut total_display_faults = 0u32;

        let mut worst_v = EndToEndVisionVerdict::Locked;
        let mut worst_weight = 0u32;
        let mut worst_tag = VISION_E2E_TAG_NONE;

        if let Some(c) = inputs.csi_phy {
            mask |= VISION_E2E_MASK_CSI_PHY;
            measured_fps_x10 = clamp_u16(c.measured_fps_x10);
            total_link_errors = c
                .window_ecc_corrections
                .saturating_add(c.window_crc_errors)
                .saturating_add(c.window_fifo_underruns);
            let v = match c.verdict {
                MipiCsiPhyVerdict::Locked => EndToEndVisionVerdict::Locked,
                MipiCsiPhyVerdict::EccDegraded => EndToEndVisionVerdict::Tight,
                MipiCsiPhyVerdict::LinkFaulted => EndToEndVisionVerdict::Faulted,
            };
            let hard_errs = c.window_crc_errors.saturating_add(c.window_fifo_underruns);
            let weight = hard_errs
                .saturating_mul(1_000)
                .saturating_add(c.window_ecc_corrections)
                .saturating_add(c.abs_vsync_jitter_us.p99);
            record_stage(
                v,
                weight,
                VISION_E2E_TAG_CSI_PHY,
                self.cfg,
                &mut locked,
                &mut tight,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        if let Some(p) = inputs.pacing {
            mask |= VISION_E2E_MASK_PACING;
            loop_max_us = p.loop_max_us;
            det_max_us = p.det_max_us;
            if inputs.csi_phy.is_none() {
                measured_fps_x10 = clamp_u16(period_us_to_fps_x10(p.current_period_us));
            }
            let v = match p.overall {
                PacingReceiptVerdict::Locked => EndToEndVisionVerdict::Locked,
                PacingReceiptVerdict::HeadroomTight => EndToEndVisionVerdict::Tight,
                PacingReceiptVerdict::Slipping => EndToEndVisionVerdict::Faulted,
            };
            let weight = p
                .loop_max_us
                .saturating_add(p.det_max_us)
                .saturating_add(p.spike_frame_count as u32);
            record_stage(
                v,
                weight,
                VISION_E2E_TAG_PACING,
                self.cfg,
                &mut locked,
                &mut tight,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        if let Some(d) = inputs.display {
            mask |= VISION_E2E_MASK_DISPLAY;
            total_display_faults = d.total_underruns.saturating_add(d.total_tear_events);
            let v = match d.overall {
                DisplaySubsystemVerdict::Clean => EndToEndVisionVerdict::Locked,
                DisplaySubsystemVerdict::Degraded => EndToEndVisionVerdict::Tight,
                DisplaySubsystemVerdict::Faulted => EndToEndVisionVerdict::Faulted,
            };
            let weight = total_display_faults
                .saturating_mul(1_000)
                .saturating_add(d.worst_commit_or_wait_p99_us);
            record_stage(
                v,
                weight,
                VISION_E2E_TAG_DISPLAY,
                self.cfg,
                &mut locked,
                &mut tight,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_weight,
                &mut worst_tag,
            );
        }

        let overall = if faulted > 0 {
            EndToEndVisionVerdict::Faulted
        } else if tight > 0 {
            EndToEndVisionVerdict::Tight
        } else {
            EndToEndVisionVerdict::Locked
        };

        VisionPipelineEndToEndReceipt {
            overall,
            active_stage_mask: mask,
            locked_count: locked,
            tight_count: tight,
            faulted_count: faulted,
            end_to_end_score_permille: score,
            worst_stage_tag: worst_tag,
            measured_fps_x10,
            loop_max_us,
            det_max_us,
            total_link_errors,
            total_display_faults,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_stage(
    v: EndToEndVisionVerdict,
    weight: u32,
    tag: [u8; VISION_E2E_TAG_LEN],
    cfg: VisionEndToEndConfig,
    locked: &mut u8,
    tight: &mut u8,
    faulted: &mut u8,
    score: &mut u16,
    worst_v: &mut EndToEndVisionVerdict,
    worst_weight: &mut u32,
    worst_tag: &mut [u8; VISION_E2E_TAG_LEN],
) {
    match v {
        EndToEndVisionVerdict::Locked => *locked = locked.saturating_add(1),
        EndToEndVisionVerdict::Tight => {
            *tight = tight.saturating_add(1);
            *score = score.saturating_sub(cfg.tight_penalty_permille);
        }
        EndToEndVisionVerdict::Faulted => {
            *faulted = faulted.saturating_add(1);
            *score = score.saturating_sub(cfg.faulted_penalty_permille);
        }
    }
    if v != EndToEndVisionVerdict::Locked
        && (v > *worst_v
            || (v == *worst_v && (*worst_tag == VISION_E2E_TAG_NONE || weight > *worst_weight)))
    {
        *worst_v = v;
        *worst_weight = weight;
        *worst_tag = tag;
    }
}

/// Encodes `r` into a lossless 48-byte little-endian `"DVE1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_dve1(r: &VisionPipelineEndToEndReceipt, out: &mut [u8]) -> Result<usize, Dve1Error> {
    if out.len() < DVE1_WIRE_LEN {
        return Err(Dve1Error::BufferTooShort);
    }
    if r.active_stage_mask > VISION_E2E_MASK_ALL {
        return Err(Dve1Error::InvalidMask);
    }
    if !counts_consistent(
        r.active_stage_mask,
        r.overall,
        r.locked_count,
        r.tight_count,
        r.faulted_count,
    ) {
        return Err(Dve1Error::InvalidCounts);
    }
    if r.end_to_end_score_permille > 1_000 {
        return Err(Dve1Error::InvalidScore);
    }
    if !is_valid_stage_tag(&r.worst_stage_tag) {
        return Err(Dve1Error::InvalidTag);
    }

    let flags = (r.overall as u8) | ((r.active_stage_mask & 0x07) << 2);
    let packed_counts =
        (r.locked_count & 0x03) | ((r.tight_count & 0x03) << 2) | ((r.faulted_count & 0x03) << 4);

    let mut f = [0u8; DVE1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DVE1_MAGIC[i];
        i += 1;
    }
    f[4] = DVE1_VERSION;
    f[5] = flags;
    f[6] = packed_counts;
    f[7] = 0;
    put_u16_le(&mut f, 8, r.end_to_end_score_permille);
    put_u16_le(&mut f, 10, r.measured_fps_x10);
    put_u32_le(&mut f, 12, r.loop_max_us);
    put_u32_le(&mut f, 16, r.det_max_us);
    put_u32_le(&mut f, 20, r.total_link_errors);
    put_u32_le(&mut f, 24, r.total_display_faults);

    i = 0;
    while i < VISION_E2E_TAG_LEN {
        f[28 + i] = r.worst_stage_tag[i];
        i += 1;
    }
    // Bytes [36..44] remain 0 (reserved).

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);

    i = 0;
    while i < DVE1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DVE1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DVE1"` Castagnoli CRC-32C frame into an exact
/// [`VisionPipelineEndToEndReceipt`].
pub fn decode_dve1(wire: &[u8]) -> Result<VisionPipelineEndToEndReceipt, Dve1Error> {
    if wire.len() < DVE1_WIRE_LEN {
        return Err(Dve1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DVE1_MAGIC[i] {
            return Err(Dve1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DVE1_VERSION {
        return Err(Dve1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..44]) != get_u32_le(wire, 44) {
        return Err(Dve1Error::BadCrc);
    }

    let flags = wire[5];
    let packed_counts = wire[6];
    if (flags & 0xE0) != 0 || (packed_counts & 0xC0) != 0 || wire[7] != 0 {
        return Err(Dve1Error::InvalidMask);
    }
    i = 36;
    while i < 44 {
        if wire[i] != 0 {
            return Err(Dve1Error::InvalidMask);
        }
        i += 1;
    }

    let overall = EndToEndVisionVerdict::from_u8(flags & 0x03).ok_or(Dve1Error::InvalidVerdict)?;
    let active_stage_mask = (flags >> 2) & 0x07;

    let locked_count = packed_counts & 0x03;
    let tight_count = (packed_counts >> 2) & 0x03;
    let faulted_count = (packed_counts >> 4) & 0x03;
    if !counts_consistent(
        active_stage_mask,
        overall,
        locked_count,
        tight_count,
        faulted_count,
    ) {
        return Err(Dve1Error::InvalidCounts);
    }

    let end_to_end_score_permille = get_u16_le(wire, 8);
    if end_to_end_score_permille > 1_000 {
        return Err(Dve1Error::InvalidScore);
    }
    let measured_fps_x10 = get_u16_le(wire, 10);
    let loop_max_us = get_u32_le(wire, 12);
    let det_max_us = get_u32_le(wire, 16);
    let total_link_errors = get_u32_le(wire, 20);
    let total_display_faults = get_u32_le(wire, 24);

    let mut worst_stage_tag = [0u8; VISION_E2E_TAG_LEN];
    i = 0;
    while i < VISION_E2E_TAG_LEN {
        worst_stage_tag[i] = wire[28 + i];
        i += 1;
    }
    if !is_valid_stage_tag(&worst_stage_tag) {
        return Err(Dve1Error::InvalidTag);
    }

    Ok(VisionPipelineEndToEndReceipt {
        overall,
        active_stage_mask,
        locked_count,
        tight_count,
        faulted_count,
        end_to_end_score_permille,
        worst_stage_tag,
        measured_fps_x10,
        loop_max_us,
        det_max_us,
        total_link_errors,
        total_display_faults,
    })
}

/// Serializes [`VisionPipelineEndToEndReceipt`] as compact zero-`core::fmt` JSON for
/// `/v1/vision/end-to-end` (strictly omitting `min` keys).
pub fn write_vision_end_to_end_receipt_json(
    out: &mut [u8],
    r: &VisionPipelineEndToEndReceipt,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/vision/end-to-end\",\"overall\":\"")?;
    w.bytes(r.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"active_stage_mask\":")?;
    w.u32(r.active_stage_mask as u32)?;
    w.bytes(b",\"locked_count\":")?;
    w.u32(r.locked_count as u32)?;
    w.bytes(b",\"tight_count\":")?;
    w.u32(r.tight_count as u32)?;
    w.bytes(b",\"faulted_count\":")?;
    w.u32(r.faulted_count as u32)?;
    w.bytes(b",\"end_to_end_score_permille\":")?;
    w.u32(r.end_to_end_score_permille as u32)?;
    w.bytes(b",\"worst_stage_tag\":\"")?;
    w.bytes(&r.worst_stage_tag[..tag_len(&r.worst_stage_tag)])?;
    w.bytes(b"\",\"measured_fps_x10\":")?;
    w.u32(r.measured_fps_x10 as u32)?;
    w.bytes(b",\"loop_max_us\":")?;
    w.u32(r.loop_max_us)?;
    w.bytes(b",\"det_max_us\":")?;
    w.u32(r.det_max_us)?;
    w.bytes(b",\"total_link_errors\":")?;
    w.u32(r.total_link_errors)?;
    w.bytes(b",\"total_display_faults\":")?;
    w.u32(r.total_display_faults)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn popcount_u3(mask: u8) -> u8 {
    (mask & 1) + ((mask >> 1) & 1) + ((mask >> 2) & 1)
}

#[inline]
const fn counts_consistent(
    mask: u8,
    overall: EndToEndVisionVerdict,
    locked: u8,
    tight: u8,
    faulted: u8,
) -> bool {
    let total = locked.saturating_add(tight).saturating_add(faulted);
    if total != popcount_u3(mask) {
        return false;
    }
    match overall {
        EndToEndVisionVerdict::Faulted => faulted > 0,
        EndToEndVisionVerdict::Tight => faulted == 0 && tight > 0,
        EndToEndVisionVerdict::Locked => faulted == 0 && tight == 0,
    }
}

#[inline]
const fn clamp_u16(v: u32) -> u16 {
    if v > u16::MAX as u32 {
        u16::MAX
    } else {
        v as u16
    }
}

#[inline]
const fn is_valid_stage_tag(tag: &[u8; VISION_E2E_TAG_LEN]) -> bool {
    eq_tag(tag, &VISION_E2E_TAG_NONE)
        || eq_tag(tag, &VISION_E2E_TAG_CSI_PHY)
        || eq_tag(tag, &VISION_E2E_TAG_PACING)
        || eq_tag(tag, &VISION_E2E_TAG_DISPLAY)
}

#[inline]
const fn eq_tag(a: &[u8; VISION_E2E_TAG_LEN], b: &[u8; VISION_E2E_TAG_LEN]) -> bool {
    let mut i = 0usize;
    while i < VISION_E2E_TAG_LEN {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
const fn tag_len(tag: &[u8; VISION_E2E_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < VISION_E2E_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; VISION_E2E_TAG_LEN]) -> &str {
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
