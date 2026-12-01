//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 3-monitor display subsystem receipt composer ([`McuDisplaySubsystemReceipt`]) +
//! lossless 48-byte `"DDP1"` Castagnoli CRC-32C binary wire codec +
//! `/v1/display/health-receipt` JSON.
//!
//! Composes optional borrowed snapshots from
//! [`super::mcu_display_pipeline_monitor::McuDisplayPipelineMonitor`] (`pipeline`),
//! [`super::mcu_dsi_display_phy_monitor::McuDsiDisplayPhyMonitor`] (`dsi_phy`), and
//! [`super::mcu_spi_lcd_dma_monitor::McuSpiLcdDmaMonitor`] (`spi_dma`) into one deterministic
//! [`DisplaySubsystemReceipt`] (strictly omitting `min`), serializes compact JSON via
//! [`write_display_subsystem_receipt_json`], and packs/unpacks lossless 48-byte LE `"DDP1"`
//! frames via [`encode_ddp1`] / [`decode_ddp1`].

use super::mcu_display_pipeline_monitor::{DisplayPipelineSnapshot, DisplayVerdict};
use super::mcu_dsi_display_phy_monitor::{DsiDisplayPhySnapshot, DsiDisplayPhyVerdict};
use super::mcu_spi_lcd_dma_monitor::{SpiLcdDmaSnapshot, SpiLcdDmaVerdict};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Display Subsystem Receipt frames (`"DDP1"`).
pub const DDP1_MAGIC: [u8; 4] = *b"DDP1";
/// Wire format version (`1`).
pub const DDP1_VERSION: u8 = 1;
/// Exact wire length in bytes (`44 B` payload + `4 B` Castagnoli CRC-32C = `48 B`).
pub const DDP1_WIRE_LEN: usize = 48;
/// Fixed ASCII tag width for `worst_monitor_tag` (`8` bytes).
pub const DISPLAY_SUBSYSTEM_TAG_LEN: usize = 8;

/// `active_monitor_mask` bit indicating `pipeline` (`McuDisplayPipelineMonitor`) was supplied.
pub const DISPLAY_MASK_PIPELINE: u8 = 1 << 0;
/// `active_monitor_mask` bit indicating `dsi_phy` (`McuDsiDisplayPhyMonitor`) was supplied.
pub const DISPLAY_MASK_DSI_PHY: u8 = 1 << 1;
/// `active_monitor_mask` bit indicating `spi_dma` (`McuSpiLcdDmaMonitor`) was supplied.
pub const DISPLAY_MASK_SPI_DMA: u8 = 1 << 2;
/// All 3 display monitor bits (`0x07`).
pub const DISPLAY_MASK_ALL: u8 =
    DISPLAY_MASK_PIPELINE | DISPLAY_MASK_DSI_PHY | DISPLAY_MASK_SPI_DMA;

pub const DEFAULT_DISPLAY_DEGRADED_PENALTY: u16 = 200;
pub const DEFAULT_DISPLAY_FAULTED_PENALTY: u16 = 450;

/// Canonical monitor tag when all active monitors are clean (`"none"`).
pub const DISPLAY_TAG_NONE: [u8; DISPLAY_SUBSYSTEM_TAG_LEN] = *b"none\0\0\0\0";
/// Canonical monitor tag for `McuDisplayPipelineMonitor` (`"pipeline"`).
pub const DISPLAY_TAG_PIPELINE: [u8; DISPLAY_SUBSYSTEM_TAG_LEN] = *b"pipeline";
/// Canonical monitor tag for `McuDsiDisplayPhyMonitor` (`"dsi_phy"`).
pub const DISPLAY_TAG_DSI_PHY: [u8; DISPLAY_SUBSYSTEM_TAG_LEN] = *b"dsi_phy\0";
/// Canonical monitor tag for `McuSpiLcdDmaMonitor` (`"spi_dma"`).
pub const DISPLAY_TAG_SPI_DMA: [u8; DISPLAY_SUBSYSTEM_TAG_LEN] = *b"spi_dma\0";

/// Combined 3-monitor display subsystem verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum DisplaySubsystemVerdict {
    /// All active display monitors are clean/overlapped/smooth.
    #[default]
    Clean = 0,
    /// At least one active display monitor is degraded (tearing risk, slow commit, CPU stalled).
    Degraded = 1,
    /// At least one active display monitor is faulted (underrun, tear fault, bus underclocked).
    Faulted = 2,
}

impl DisplaySubsystemVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Clean),
            1 => Some(Self::Degraded),
            2 => Some(Self::Faulted),
            _ => None,
        }
    }
}

/// Fail-closed validation error returned by [`encode_ddp1`] and [`decode_ddp1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Ddp1Error {
    /// Input or output slice has fewer than [`DDP1_WIRE_LEN`] (`48`) bytes.
    BufferTooShort,
    /// Magic bytes did not match [`DDP1_MAGIC`] (`"DDP1"`).
    BadMagic,
    /// Version byte did not match [`DDP1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..44]`.
    BadCrc,
    /// `active_monitor_mask > 0x07` or reserved bytes/bits were non-zero.
    InvalidMask,
    /// Unknown `DisplaySubsystemVerdict` discriminant (`> 2`).
    InvalidVerdict,
    /// Monitor counts disagreed with `active_monitor_mask` or `overall`.
    InvalidCounts,
    /// `display_score_permille` or `spi_overlap_permille` exceeded `1_000`.
    InvalidScore,
    /// `worst_monitor_tag` did not match one of `"none" | "pipeline" | "dsi_phy" | "spi_dma"`.
    InvalidTag,
}

/// Scoring penalties for [`McuDisplaySubsystemReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DisplaySubsystemConfig {
    pub degraded_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for DisplaySubsystemConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl DisplaySubsystemConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_DISPLAY_DEGRADED_PENALTY,
            faulted_penalty_permille: DEFAULT_DISPLAY_FAULTED_PENALTY,
        }
    }
}

/// Borrowed inputs to [`McuDisplaySubsystemReceipt::compose`].
#[derive(Clone, Copy, Debug, Default)]
pub struct DisplaySubsystemInputs<'a> {
    pub pipeline: Option<&'a DisplayPipelineSnapshot>,
    pub dsi_phy: Option<&'a DsiDisplayPhySnapshot>,
    pub spi_dma: Option<&'a SpiLcdDmaSnapshot>,
}

/// Deterministic composed 3-monitor display subsystem receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DisplaySubsystemReceipt {
    pub overall: DisplaySubsystemVerdict,
    pub active_monitor_mask: u8,
    pub clean_count: u8,
    pub degraded_count: u8,
    pub faulted_count: u8,
    pub display_score_permille: u16,
    pub worst_monitor_tag: [u8; DISPLAY_SUBSYSTEM_TAG_LEN],
    pub total_underruns: u32,
    pub total_tear_events: u32,
    pub worst_commit_or_wait_p99_us: u32,
    pub spi_overlap_permille: u16,
}

impl Default for DisplaySubsystemReceipt {
    fn default() -> Self {
        Self {
            overall: DisplaySubsystemVerdict::Clean,
            active_monitor_mask: 0,
            clean_count: 0,
            degraded_count: 0,
            faulted_count: 0,
            display_score_permille: 1_000,
            worst_monitor_tag: DISPLAY_TAG_NONE,
            total_underruns: 0,
            total_tear_events: 0,
            worst_commit_or_wait_p99_us: 0,
            spi_overlap_permille: 0,
        }
    }
}

impl DisplaySubsystemReceipt {
    /// Active ASCII prefix of `worst_monitor_tag`.
    #[inline]
    pub fn worst_monitor_str(&self) -> &str {
        tag_as_str(&self.worst_monitor_tag)
    }
}

/// Borrowed 3-monitor display subsystem composer combining `McuDisplayPipelineMonitor`,
/// `McuDsiDisplayPhyMonitor`, and `McuSpiLcdDmaMonitor`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuDisplaySubsystemReceipt {
    cfg: DisplaySubsystemConfig,
}

impl McuDisplaySubsystemReceipt {
    pub const fn new(cfg: DisplaySubsystemConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &DisplaySubsystemConfig {
        &self.cfg
    }

    /// Composes optional borrowed display monitor snapshots into one deterministic
    /// [`DisplaySubsystemReceipt`] with zero allocations.
    pub fn compose(&self, inputs: &DisplaySubsystemInputs<'_>) -> DisplaySubsystemReceipt {
        let mut mask = 0u8;
        let (mut clean, mut degraded, mut faulted) = (0u8, 0u8, 0u8);
        let mut score = 1_000u16;
        let mut total_underruns = 0u32;
        let mut total_tear_events = 0u32;
        let mut worst_p99 = 0u32;
        let mut spi_overlap_permille = 0u16;

        let mut worst_v = DisplaySubsystemVerdict::Clean;
        let mut worst_tie_p99 = 0u32;
        let mut worst_tag = DISPLAY_TAG_NONE;

        if let Some(p) = inputs.pipeline {
            mask |= DISPLAY_MASK_PIPELINE;
            let v = match p.verdict {
                DisplayVerdict::Smooth => DisplaySubsystemVerdict::Clean,
                DisplayVerdict::TearingRisk => DisplaySubsystemVerdict::Degraded,
                DisplayVerdict::Underrun => DisplaySubsystemVerdict::Faulted,
            };
            total_underruns = total_underruns.saturating_add(p.window.underrun_count);
            total_tear_events = total_tear_events.saturating_add(p.window.vsync_timeout_count);
            let p99 = max_u32(p.redraw_us.p99, p.vsync_wait_us.p99);
            if p99 > worst_p99 {
                worst_p99 = p99;
            }
            record_monitor(
                v,
                p99,
                DISPLAY_TAG_PIPELINE,
                self.cfg,
                &mut clean,
                &mut degraded,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_tie_p99,
                &mut worst_tag,
            );
        }

        if let Some(d) = inputs.dsi_phy {
            mask |= DISPLAY_MASK_DSI_PHY;
            let v = match d.verdict {
                DsiDisplayPhyVerdict::Clean => DisplaySubsystemVerdict::Clean,
                DsiDisplayPhyVerdict::CommitSlow => DisplaySubsystemVerdict::Degraded,
                DsiDisplayPhyVerdict::UnderrunFaulted => DisplaySubsystemVerdict::Faulted,
            };
            total_underruns = total_underruns.saturating_add(d.window_underruns);
            total_tear_events = total_tear_events.saturating_add(d.window_tear_events);
            let p99 = d.commit_us.p99;
            if p99 > worst_p99 {
                worst_p99 = p99;
            }
            record_monitor(
                v,
                p99,
                DISPLAY_TAG_DSI_PHY,
                self.cfg,
                &mut clean,
                &mut degraded,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_tie_p99,
                &mut worst_tag,
            );
        }

        if let Some(s) = inputs.spi_dma {
            mask |= DISPLAY_MASK_SPI_DMA;
            let v = match s.verdict {
                SpiLcdDmaVerdict::Overlapped => DisplaySubsystemVerdict::Clean,
                SpiLcdDmaVerdict::CpuStalled => DisplaySubsystemVerdict::Degraded,
                SpiLcdDmaVerdict::BusUnderclocked => DisplaySubsystemVerdict::Faulted,
            };
            spi_overlap_permille = if s.overlap_permille > 1_000 {
                1_000
            } else {
                s.overlap_permille
            };
            let p99 = max_u32(s.dma_tx_us.p99, s.cpu_wait_us.p99);
            if p99 > worst_p99 {
                worst_p99 = p99;
            }
            record_monitor(
                v,
                p99,
                DISPLAY_TAG_SPI_DMA,
                self.cfg,
                &mut clean,
                &mut degraded,
                &mut faulted,
                &mut score,
                &mut worst_v,
                &mut worst_tie_p99,
                &mut worst_tag,
            );
        }

        let overall = if faulted > 0 {
            DisplaySubsystemVerdict::Faulted
        } else if degraded > 0 {
            DisplaySubsystemVerdict::Degraded
        } else {
            DisplaySubsystemVerdict::Clean
        };

        DisplaySubsystemReceipt {
            overall,
            active_monitor_mask: mask,
            clean_count: clean,
            degraded_count: degraded,
            faulted_count: faulted,
            display_score_permille: score,
            worst_monitor_tag: worst_tag,
            total_underruns,
            total_tear_events,
            worst_commit_or_wait_p99_us: worst_p99,
            spi_overlap_permille,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_monitor(
    v: DisplaySubsystemVerdict,
    p99: u32,
    tag: [u8; DISPLAY_SUBSYSTEM_TAG_LEN],
    cfg: DisplaySubsystemConfig,
    clean: &mut u8,
    degraded: &mut u8,
    faulted: &mut u8,
    score: &mut u16,
    worst_v: &mut DisplaySubsystemVerdict,
    worst_tie_p99: &mut u32,
    worst_tag: &mut [u8; DISPLAY_SUBSYSTEM_TAG_LEN],
) {
    match v {
        DisplaySubsystemVerdict::Clean => *clean = clean.saturating_add(1),
        DisplaySubsystemVerdict::Degraded => {
            *degraded = degraded.saturating_add(1);
            *score = score.saturating_sub(cfg.degraded_penalty_permille);
        }
        DisplaySubsystemVerdict::Faulted => {
            *faulted = faulted.saturating_add(1);
            *score = score.saturating_sub(cfg.faulted_penalty_permille);
        }
    }
    if v != DisplaySubsystemVerdict::Clean
        && (v > *worst_v
            || (v == *worst_v && (*worst_tag == DISPLAY_TAG_NONE || p99 > *worst_tie_p99)))
    {
        *worst_v = v;
        *worst_tie_p99 = p99;
        *worst_tag = tag;
    }
}

/// Encodes `r` into a lossless 48-byte little-endian `"DDP1"` Castagnoli CRC-32C frame using
/// element-wise writes (zero range-slice panics).
pub fn encode_ddp1(r: &DisplaySubsystemReceipt, out: &mut [u8]) -> Result<usize, Ddp1Error> {
    if out.len() < DDP1_WIRE_LEN {
        return Err(Ddp1Error::BufferTooShort);
    }
    if r.active_monitor_mask > DISPLAY_MASK_ALL {
        return Err(Ddp1Error::InvalidMask);
    }
    if !counts_consistent(
        r.active_monitor_mask,
        r.overall,
        r.clean_count,
        r.degraded_count,
        r.faulted_count,
    ) {
        return Err(Ddp1Error::InvalidCounts);
    }
    if r.display_score_permille > 1_000 || r.spi_overlap_permille > 1_000 {
        return Err(Ddp1Error::InvalidScore);
    }
    if !is_valid_monitor_tag(&r.worst_monitor_tag) {
        return Err(Ddp1Error::InvalidTag);
    }

    let packed_counts =
        (r.clean_count & 0x03) | ((r.degraded_count & 0x03) << 2) | ((r.faulted_count & 0x03) << 4);

    let mut f = [0u8; DDP1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DDP1_MAGIC[i];
        i += 1;
    }
    f[4] = DDP1_VERSION;
    f[5] = r.overall as u8;
    f[6] = r.active_monitor_mask;
    f[7] = packed_counts;
    put_u16_le(&mut f, 8, r.display_score_permille);
    put_u16_le(&mut f, 10, r.spi_overlap_permille);
    put_u32_le(&mut f, 12, r.total_underruns);
    put_u32_le(&mut f, 16, r.total_tear_events);
    put_u32_le(&mut f, 20, r.worst_commit_or_wait_p99_us);

    i = 0;
    while i < DISPLAY_SUBSYSTEM_TAG_LEN {
        f[24 + i] = r.worst_monitor_tag[i];
        i += 1;
    }
    // Bytes [32..44] remain 0 (reserved).

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);

    i = 0;
    while i < DDP1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DDP1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DDP1"` Castagnoli CRC-32C frame into an exact
/// [`DisplaySubsystemReceipt`].
pub fn decode_ddp1(wire: &[u8]) -> Result<DisplaySubsystemReceipt, Ddp1Error> {
    if wire.len() < DDP1_WIRE_LEN {
        return Err(Ddp1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DDP1_MAGIC[i] {
            return Err(Ddp1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DDP1_VERSION {
        return Err(Ddp1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..44]) != get_u32_le(wire, 44) {
        return Err(Ddp1Error::BadCrc);
    }

    let overall = DisplaySubsystemVerdict::from_u8(wire[5]).ok_or(Ddp1Error::InvalidVerdict)?;
    let mask = wire[6];
    let packed_counts = wire[7];
    if mask > DISPLAY_MASK_ALL || (packed_counts & 0xC0) != 0 {
        return Err(Ddp1Error::InvalidMask);
    }
    i = 32;
    while i < 44 {
        if wire[i] != 0 {
            return Err(Ddp1Error::InvalidMask);
        }
        i += 1;
    }

    let clean_count = packed_counts & 0x03;
    let degraded_count = (packed_counts >> 2) & 0x03;
    let faulted_count = (packed_counts >> 4) & 0x03;
    if !counts_consistent(mask, overall, clean_count, degraded_count, faulted_count) {
        return Err(Ddp1Error::InvalidCounts);
    }

    let display_score_permille = get_u16_le(wire, 8);
    let spi_overlap_permille = get_u16_le(wire, 10);
    if display_score_permille > 1_000 || spi_overlap_permille > 1_000 {
        return Err(Ddp1Error::InvalidScore);
    }

    let total_underruns = get_u32_le(wire, 12);
    let total_tear_events = get_u32_le(wire, 16);
    let worst_commit_or_wait_p99_us = get_u32_le(wire, 20);

    let mut worst_monitor_tag = [0u8; DISPLAY_SUBSYSTEM_TAG_LEN];
    i = 0;
    while i < DISPLAY_SUBSYSTEM_TAG_LEN {
        worst_monitor_tag[i] = wire[24 + i];
        i += 1;
    }
    if !is_valid_monitor_tag(&worst_monitor_tag) {
        return Err(Ddp1Error::InvalidTag);
    }

    Ok(DisplaySubsystemReceipt {
        overall,
        active_monitor_mask: mask,
        clean_count,
        degraded_count,
        faulted_count,
        display_score_permille,
        worst_monitor_tag,
        total_underruns,
        total_tear_events,
        worst_commit_or_wait_p99_us,
        spi_overlap_permille,
    })
}

/// Serializes [`DisplaySubsystemReceipt`] as compact zero-`core::fmt` JSON for
/// `/v1/display/health-receipt` (strictly omitting `min` keys).
pub fn write_display_subsystem_receipt_json(
    out: &mut [u8],
    r: &DisplaySubsystemReceipt,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/display/health-receipt\",\"overall\":\"")?;
    w.bytes(r.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"active_monitor_mask\":")?;
    w.u32(r.active_monitor_mask as u32)?;
    w.bytes(b",\"clean_count\":")?;
    w.u32(r.clean_count as u32)?;
    w.bytes(b",\"degraded_count\":")?;
    w.u32(r.degraded_count as u32)?;
    w.bytes(b",\"faulted_count\":")?;
    w.u32(r.faulted_count as u32)?;
    w.bytes(b",\"display_score_permille\":")?;
    w.u32(r.display_score_permille as u32)?;
    w.bytes(b",\"worst_monitor_tag\":\"")?;
    w.bytes(&r.worst_monitor_tag[..tag_len(&r.worst_monitor_tag)])?;
    w.bytes(b"\",\"total_underruns\":")?;
    w.u32(r.total_underruns)?;
    w.bytes(b",\"total_tear_events\":")?;
    w.u32(r.total_tear_events)?;
    w.bytes(b",\"worst_commit_or_wait_p99_us\":")?;
    w.u32(r.worst_commit_or_wait_p99_us)?;
    w.bytes(b",\"spi_overlap_permille\":")?;
    w.u32(r.spi_overlap_permille as u32)?;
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
    overall: DisplaySubsystemVerdict,
    clean: u8,
    degraded: u8,
    faulted: u8,
) -> bool {
    let total = clean.saturating_add(degraded).saturating_add(faulted);
    if total != popcount_u3(mask) {
        return false;
    }
    match overall {
        DisplaySubsystemVerdict::Faulted => faulted > 0,
        DisplaySubsystemVerdict::Degraded => faulted == 0 && degraded > 0,
        DisplaySubsystemVerdict::Clean => faulted == 0 && degraded == 0,
    }
}

#[inline]
const fn is_valid_monitor_tag(tag: &[u8; DISPLAY_SUBSYSTEM_TAG_LEN]) -> bool {
    eq_tag(tag, &DISPLAY_TAG_NONE)
        || eq_tag(tag, &DISPLAY_TAG_PIPELINE)
        || eq_tag(tag, &DISPLAY_TAG_DSI_PHY)
        || eq_tag(tag, &DISPLAY_TAG_SPI_DMA)
}

#[inline]
const fn eq_tag(a: &[u8; DISPLAY_SUBSYSTEM_TAG_LEN], b: &[u8; DISPLAY_SUBSYSTEM_TAG_LEN]) -> bool {
    let mut i = 0usize;
    while i < DISPLAY_SUBSYSTEM_TAG_LEN {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
const fn max_u32(a: u32, b: u32) -> u32 {
    if a >= b { a } else { b }
}

#[inline]
const fn tag_len(tag: &[u8; DISPLAY_SUBSYSTEM_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < DISPLAY_SUBSYSTEM_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; DISPLAY_SUBSYSTEM_TAG_LEN]) -> &str {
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
