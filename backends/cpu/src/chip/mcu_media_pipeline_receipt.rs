//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 4-stage media pipeline receipt composer ([`McuMediaPipelineReceipt`],
//! [`MediaPipelineReceipt`]).
//!
//! Composes optional live snapshots from `vision_budget` ([`VisionPipelineBudgetSnapshot`]),
//! `camera_integrity` ([`CameraFrameIntegritySnapshot`]), `relay_link`
//! ([`RelayLinkHealthSnapshot`]), and `display_pipeline` ([`DisplayPipelineSnapshot`]) via
//! [`MediaPipelineInputs`] into a single deterministic [`MediaPipelineReceipt`]:
//! - `overall: MediaVerdict` (`Nominal | Degraded | Critical`),
//! - `active_stage_mask: u8` (`0x0F` when all 4 stages are present),
//! - `nominal_count`, `degraded_count`, `critical_count`,
//! - integer `media_score_permille` (`0..=1000`),
//! - `worst_stage_tag: [u8; 8]`, `worst_total_max_us`, `total_crc_errors`, `total_underruns`,
//! - strictly zero `min` fields, and compact `/v1/media/receipt` JSON via
//!   [`write_media_pipeline_receipt_json`].

use super::mcu_camera_frame_integrity::{CameraFrameIntegritySnapshot, IntegrityVerdict};
use super::mcu_display_pipeline_monitor::{DisplayPipelineSnapshot, DisplayVerdict};
use super::mcu_relay_link_monitor::{DEFAULT_RELAY_SINKS, RelayLinkHealthSnapshot, RelayVerdict};
use super::mcu_vision_pipeline_budget::{BudgetVerdict, VisionPipelineBudgetSnapshot};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of media pipeline stages composed by [`McuMediaPipelineReceipt`] (`4`).
pub const MEDIA_PIPELINE_STAGE_COUNT: usize = 4;
/// Default `media_score_permille` penalty per [`MediaVerdict::Degraded`] stage (`150`).
pub const DEFAULT_MEDIA_DEGRADED_PENALTY: u16 = 150;
/// Default `media_score_permille` penalty per [`MediaVerdict::Critical`] stage (`400`).
pub const DEFAULT_MEDIA_CRITICAL_PENALTY: u16 = 400;

/// Canonical media pipeline stage identifier and bit position inside `active_stage_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MediaStage {
    VisionBudget = 0,
    CameraIntegrity = 1,
    RelayLink = 2,
    DisplayPipeline = 3,
}

impl MediaStage {
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VisionBudget => "vision",
            Self::CameraIntegrity => "camera",
            Self::RelayLink => "relay",
            Self::DisplayPipeline => "display",
        }
    }

    /// Fixed 8-byte NUL-padded ASCII tag matching [`Self::as_str`].
    #[inline]
    pub const fn tag(self) -> [u8; 8] {
        let src = self.as_str().as_bytes();
        let mut out = [0u8; 8];
        let mut i = 0;
        while i < src.len() && i < 8 {
            out[i] = src[i];
            i += 1;
        }
        out
    }
}

/// Unified three-level verdict mapped across all 4 media pipeline stages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum MediaVerdict {
    #[default]
    Nominal = 0,
    Degraded = 1,
    Critical = 2,
}

impl MediaVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Degraded => "degraded",
            Self::Critical => "critical",
        }
    }
}

/// Scoring penalty configuration for [`McuMediaPipelineReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaPipelineConfig {
    pub degraded_penalty_permille: u16,
    pub critical_penalty_permille: u16,
}

impl Default for MediaPipelineConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MediaPipelineConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_MEDIA_DEGRADED_PENALTY,
            critical_penalty_permille: DEFAULT_MEDIA_CRITICAL_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional live media pipeline snapshots.
#[derive(Clone, Copy, Debug)]
pub struct MediaPipelineInputs<'a, const SINKS: usize = DEFAULT_RELAY_SINKS> {
    pub vision_budget: Option<&'a VisionPipelineBudgetSnapshot>,
    pub camera_integrity: Option<&'a CameraFrameIntegritySnapshot>,
    pub relay_link: Option<&'a RelayLinkHealthSnapshot<SINKS>>,
    pub display_pipeline: Option<&'a DisplayPipelineSnapshot>,
}

impl<'a, const SINKS: usize> Default for MediaPipelineInputs<'a, SINKS> {
    fn default() -> Self {
        Self {
            vision_budget: None,
            camera_integrity: None,
            relay_link: None,
            display_pipeline: None,
        }
    }
}

/// Per-stage evaluated entry inside [`MediaPipelineReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaStageEntry {
    pub present: bool,
    pub stage: MediaStage,
    pub verdict: MediaVerdict,
    /// Primary triage metric for this stage (`vision_budget.total_us.max`,
    /// `camera_integrity.drop_rate_permille`, `relay_link.crc_err_rate_permille`, or
    /// `display_pipeline.redraw_us.max`).
    pub detail: u32,
}

impl MediaStageEntry {
    const fn absent(stage: MediaStage) -> Self {
        Self {
            present: false,
            stage,
            verdict: MediaVerdict::Nominal,
            detail: 0,
        }
    }

    const fn present(stage: MediaStage, verdict: MediaVerdict, detail: u32) -> Self {
        Self {
            present: true,
            stage,
            verdict,
            detail,
        }
    }
}

/// Deterministic composed 4-stage media pipeline health receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaPipelineReceipt {
    pub overall: MediaVerdict,
    pub active_stage_mask: u8,
    pub nominal_count: u8,
    pub degraded_count: u8,
    pub critical_count: u8,
    pub media_score_permille: u16,
    pub worst_stage_tag: [u8; 8],
    pub worst_total_max_us: u32,
    pub total_crc_errors: u32,
    pub total_underruns: u32,
    pub stages: [MediaStageEntry; MEDIA_PIPELINE_STAGE_COUNT],
}

impl MediaPipelineReceipt {
    /// Returns the evaluated entry for `stage`.
    #[inline]
    pub const fn stage(&self, stage: MediaStage) -> &MediaStageEntry {
        &self.stages[stage.index()]
    }

    /// Returns `worst_stage_tag` as a trimmed ASCII string (`"none"` when all active stages are
    /// [`MediaVerdict::Nominal`]).
    #[inline]
    pub fn worst_stage_str(&self) -> &str {
        let mut len = 0usize;
        while len < self.worst_stage_tag.len() && self.worst_stage_tag[len] != 0 {
            len += 1;
        }
        if len == 0 {
            return "none";
        }
        core::str::from_utf8(&self.worst_stage_tag[..len]).unwrap_or("none")
    }

    /// Serializes this receipt into compact `/v1/media/receipt` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_media_pipeline_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` borrowed 4-stage media pipeline receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuMediaPipelineReceipt {
    cfg: MediaPipelineConfig,
}

impl Default for McuMediaPipelineReceipt {
    fn default() -> Self {
        Self::new(MediaPipelineConfig::default())
    }
}

impl McuMediaPipelineReceipt {
    pub const fn new(cfg: MediaPipelineConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    #[inline]
    pub const fn config(&self) -> &MediaPipelineConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: MediaPipelineConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed stage snapshots into one deterministic
    /// [`MediaPipelineReceipt`].
    pub fn compose<const SINKS: usize>(
        &self,
        inputs: &MediaPipelineInputs<'_, SINKS>,
    ) -> MediaPipelineReceipt {
        let mut worst_total_max_us = 0u32;
        let mut total_crc_errors = 0u32;
        let mut total_underruns = 0u32;

        let e_vision = match inputs.vision_budget {
            Some(s) => {
                if s.total_us.max > worst_total_max_us {
                    worst_total_max_us = s.total_us.max;
                }
                MediaStageEntry::present(
                    MediaStage::VisionBudget,
                    map_budget(s.verdict),
                    s.total_us.max,
                )
            }
            None => MediaStageEntry::absent(MediaStage::VisionBudget),
        };

        let e_camera = match inputs.camera_integrity {
            Some(s) => {
                if s.jitter_us.max > worst_total_max_us {
                    worst_total_max_us = s.jitter_us.max;
                }
                total_crc_errors = total_crc_errors.saturating_add(s.crc_err_count);
                total_underruns = total_underruns.saturating_add(s.dma_underrun_count);
                MediaStageEntry::present(
                    MediaStage::CameraIntegrity,
                    map_camera(s.verdict),
                    u32::from(s.drop_rate_permille),
                )
            }
            None => MediaStageEntry::absent(MediaStage::CameraIntegrity),
        };

        let e_relay = match inputs.relay_link {
            Some(s) => {
                if s.latency_us.max > worst_total_max_us {
                    worst_total_max_us = s.latency_us.max;
                }
                total_crc_errors = total_crc_errors.saturating_add(s.total_crc_errors);
                MediaStageEntry::present(
                    MediaStage::RelayLink,
                    map_relay(s.verdict),
                    u32::from(s.crc_err_rate_permille),
                )
            }
            None => MediaStageEntry::absent(MediaStage::RelayLink),
        };

        let e_display = match inputs.display_pipeline {
            Some(s) => {
                if s.redraw_us.max > worst_total_max_us {
                    worst_total_max_us = s.redraw_us.max;
                }
                total_underruns = total_underruns.saturating_add(s.underrun_count);
                MediaStageEntry::present(
                    MediaStage::DisplayPipeline,
                    map_display(s.verdict),
                    s.redraw_us.max,
                )
            }
            None => MediaStageEntry::absent(MediaStage::DisplayPipeline),
        };

        let stages = [e_vision, e_camera, e_relay, e_display];
        let mut active_stage_mask = 0u8;
        let (mut nominal_count, mut degraded_count, mut critical_count) = (0u8, 0u8, 0u8);
        let mut overall = MediaVerdict::Nominal;
        let mut score = 1_000u16;

        for entry in &stages {
            if !entry.present {
                continue;
            }
            active_stage_mask |= entry.stage.bit();
            match entry.verdict {
                MediaVerdict::Nominal => nominal_count = nominal_count.saturating_add(1),
                MediaVerdict::Degraded => {
                    degraded_count = degraded_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    if overall < MediaVerdict::Degraded {
                        overall = MediaVerdict::Degraded;
                    }
                }
                MediaVerdict::Critical => {
                    critical_count = critical_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.critical_penalty_permille);
                    overall = MediaVerdict::Critical;
                }
            }
        }

        let mut worst_stage_tag = [0u8; 8];
        if overall != MediaVerdict::Nominal {
            for entry in &stages {
                if entry.present && entry.verdict == overall {
                    worst_stage_tag = entry.stage.tag();
                    break;
                }
            }
        }

        MediaPipelineReceipt {
            overall,
            active_stage_mask,
            nominal_count,
            degraded_count,
            critical_count,
            media_score_permille: score,
            worst_stage_tag,
            worst_total_max_us,
            total_crc_errors,
            total_underruns,
            stages,
        }
    }

    /// Composes and directly serializes `/v1/media/receipt` JSON without `core::fmt`.
    #[inline]
    pub fn write_json<const SINKS: usize>(
        &self,
        inputs: &MediaPipelineInputs<'_, SINKS>,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        let receipt = self.compose(inputs);
        write_media_pipeline_receipt_json(&receipt, out)
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: MediaPipelineConfig) -> MediaPipelineConfig {
    cfg.degraded_penalty_permille = clamp_pm(cfg.degraded_penalty_permille);
    cfg.critical_penalty_permille = clamp_pm(cfg.critical_penalty_permille);
    cfg
}

const fn map_budget(v: BudgetVerdict) -> MediaVerdict {
    match v {
        BudgetVerdict::OnBudget => MediaVerdict::Nominal,
        BudgetVerdict::Tight => MediaVerdict::Degraded,
        BudgetVerdict::Overrun => MediaVerdict::Critical,
    }
}

const fn map_camera(v: IntegrityVerdict) -> MediaVerdict {
    match v {
        IntegrityVerdict::Clean => MediaVerdict::Nominal,
        IntegrityVerdict::Degraded => MediaVerdict::Degraded,
        IntegrityVerdict::Faulted => MediaVerdict::Critical,
    }
}

const fn map_relay(v: RelayVerdict) -> MediaVerdict {
    match v {
        RelayVerdict::Healthy => MediaVerdict::Nominal,
        RelayVerdict::Lossy => MediaVerdict::Degraded,
        RelayVerdict::Stalled => MediaVerdict::Critical,
    }
}

const fn map_display(v: DisplayVerdict) -> MediaVerdict {
    match v {
        DisplayVerdict::Smooth => MediaVerdict::Nominal,
        DisplayVerdict::TearingRisk => MediaVerdict::Degraded,
        DisplayVerdict::Underrun => MediaVerdict::Critical,
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_stage_entry(w: &mut ByteWriter<'_>, e: &MediaStageEntry) -> Result<(), WebFrameError> {
    w.bytes(b"{\"present\":")?;
    w.bool_lit(e.present)?;
    w.bytes(b",\"verdict\":\"")?;
    w.bytes(e.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"detail\":")?;
    w.u32(e.detail)?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`MediaPipelineReceipt`] suitable for `/v1/media/receipt` (strictly omitting any `min` keys).
pub fn write_media_pipeline_receipt_json(
    receipt: &MediaPipelineReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_stage\":\"")?;
    w.bytes(receipt.worst_stage_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"active_stage_mask\":",
                u32::from(receipt.active_stage_mask),
            ),
            (b",\"nominal_count\":", u32::from(receipt.nominal_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"critical_count\":", u32::from(receipt.critical_count)),
            (
                b",\"media_score_permille\":",
                u32::from(receipt.media_score_permille),
            ),
            (b",\"worst_total_max_us\":", receipt.worst_total_max_us),
            (b",\"total_crc_errors\":", receipt.total_crc_errors),
            (b",\"total_underruns\":", receipt.total_underruns),
        ],
    )?;

    w.bytes(b",\"stages\":{")?;
    let keys: [&[u8]; MEDIA_PIPELINE_STAGE_COUNT] = [
        b"\"vision\":",
        b",\"camera\":",
        b",\"relay\":",
        b",\"display\":",
    ];
    for (k, e) in keys.iter().zip(receipt.stages.iter()) {
        w.bytes(k)?;
        write_stage_entry(w, e)?;
    }
    w.bytes(b"}}")?;
    Ok(writer.len())
}
