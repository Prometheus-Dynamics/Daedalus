//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! borrowed 2-monitor vision pacing receipt composer ([`McuVisionPacingReceipt`]) + lossless
//! 48-byte `"DVP1"` Castagnoli CRC-32C binary wire codec + `/v1/vision/pacing-receipt` JSON.
//!
//! Composes borrowed snapshots from [`super::mcu_frame_pacing_advisor::McuFramePacingAdvisor`]
//! and [`super::mcu_stage_budget_profiler::McuStageBudgetProfiler`] into a single deterministic
//! [`VisionPacingReceipt`] (strictly omitting `min`), serializes compact JSON via
//! [`write_vision_pacing_receipt_json`], and packs/unpacks lossless 48-byte LE `"DVP1"` frames
//! via [`encode_dvp1`] / [`decode_dvp1`].

use super::mcu_frame_pacing_advisor::{
    FramePacingAdvisorSnapshot, PacingAction, PacingAdvisorVerdict,
};
use super::mcu_stage_budget_profiler::{
    DEFAULT_STAGE_BUDGET_STAGES, STAGE_BUDGET_TAG_LEN, StageBudgetProfilerSnapshot,
    StageBudgetVerdict, sanitize_stage_budget_tag,
};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed 4-byte wire magic for Vision Pacing Receipt frames (`"DVP1"`).
pub const DVP1_MAGIC: [u8; 4] = *b"DVP1";
/// Wire format version (`1`).
pub const DVP1_VERSION: u8 = 1;
/// Exact wire length in bytes (`44 B` payload + `4 B` Castagnoli CRC-32C = `48 B`).
pub const DVP1_WIRE_LEN: usize = 48;
/// Maximum lossless microsecond timing representable in a `"DVP1"` 24-bit field (`16.77 s`).
pub const DVP1_MAX_US: u32 = 0x00FF_FFFF;
/// Fixed ASCII tag width (`8` bytes).
pub const VISION_PACING_TAG_LEN: usize = STAGE_BUDGET_TAG_LEN;
/// `active_mask` bit indicating a [`FramePacingAdvisorSnapshot`] was supplied.
pub const VISION_PACING_MASK_ADVISOR: u8 = 1 << 0;
/// `active_mask` bit indicating a [`StageBudgetProfilerSnapshot`] was supplied.
pub const VISION_PACING_MASK_STAGES: u8 = 1 << 1;
/// Valid mask bits (`0b11`).
pub const VISION_PACING_MASK_ALL: u8 = VISION_PACING_MASK_ADVISOR | VISION_PACING_MASK_STAGES;
/// Default headroom floor (`2_000 us`) below which [`PacingReceiptVerdict::Locked`] tightens.
pub const DEFAULT_RECEIPT_TIGHT_HEADROOM_US: u32 = 2_000;
/// Default stage-profiler frame utilization (`850` = `85.0%`) that tightens verdict.
pub const DEFAULT_RECEIPT_TIGHT_UTIL_PERMILLE: u16 = 850;

/// Combined 2-monitor vision pacing receipt verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum PacingReceiptVerdict {
    /// Sensor VTS and stage budgets are comfortably locked with full SOF-cliff headroom.
    #[default]
    Locked = 0,
    /// Headroom is tight, advisor is near the SOF cliff, or stages are mildly over budget.
    HeadroomTight = 1,
    /// Over the SOF cliff, dropping VSYNCs, or experiencing critical stage budget spikes.
    Slipping = 2,
}

impl PacingReceiptVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::HeadroomTight => "headroom_tight",
            Self::Slipping => "slipping",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Locked),
            1 => Some(Self::HeadroomTight),
            2 => Some(Self::Slipping),
            _ => None,
        }
    }
}

/// Fail-closed validation error returned by [`encode_dvp1`] and [`decode_dvp1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dvp1Error {
    /// Input or output slice has fewer than [`DVP1_WIRE_LEN`] (`48`) bytes.
    BufferTooShort,
    /// Frame magic bytes did not match [`DVP1_MAGIC`] (`"DVP1"`).
    BadMagic,
    /// Frame version byte did not match [`DVP1_VERSION`] (`1`).
    UnsupportedVersion,
    /// Castagnoli CRC-32C mismatch over bytes `[0..44]`.
    BadCrc,
    /// Reserved flag bits or reserved byte were non-zero, or `active_mask > 0b11`.
    InvalidFlags,
    /// Unknown `PacingReceiptVerdict` discriminant (`> 2`).
    InvalidVerdict,
    /// Unknown `PacingAction` discriminant (`> 2`) or `Hold` with mismatched `recommended_vts`.
    InvalidAction,
    /// Timing exceeded [`DVP1_MAX_US`], violated `p99 <= max`, or mismatched `headroom_us`.
    InvalidTimings,
    /// Stage tag contained non-identifier ASCII bytes or non-zero bytes after NUL padding.
    InvalidTag,
}

/// Configuration for [`McuVisionPacingReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionPacingReceiptConfig {
    /// Headroom floor in microseconds below which verdict promotes to `HeadroomTight`.
    pub tight_headroom_us: u32,
    /// Stage-profiler frame utilization permille (`>=`) promoting verdict to `HeadroomTight`.
    pub tight_util_permille: u16,
}

impl Default for VisionPacingReceiptConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl VisionPacingReceiptConfig {
    pub const fn new() -> Self {
        Self {
            tight_headroom_us: DEFAULT_RECEIPT_TIGHT_HEADROOM_US,
            tight_util_permille: DEFAULT_RECEIPT_TIGHT_UTIL_PERMILLE,
        }
    }
}

/// Borrowed inputs to [`McuVisionPacingReceipt::compose`].
#[derive(Clone, Copy, Debug)]
pub struct VisionPacingInputs<'a, const STAGES: usize = DEFAULT_STAGE_BUDGET_STAGES> {
    pub advisor: Option<&'a FramePacingAdvisorSnapshot>,
    pub stages: Option<&'a StageBudgetProfilerSnapshot<STAGES>>,
}

impl<'a, const STAGES: usize> Default for VisionPacingInputs<'a, STAGES> {
    fn default() -> Self {
        Self {
            advisor: None,
            stages: None,
        }
    }
}

/// Deterministic composed vision pacing receipt (strictly omitting `min` fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisionPacingReceipt {
    pub overall: PacingReceiptVerdict,
    pub active_mask: u8,
    pub current_vts: u16,
    pub current_period_us: u32,
    pub recommended_action: PacingAction,
    pub dominant_stage_tag: [u8; VISION_PACING_TAG_LEN],
    pub worst_spike_stage_tag: [u8; VISION_PACING_TAG_LEN],
    pub loop_p99_us: u32,
    pub loop_max_us: u32,
    pub det_p99_us: u32,
    pub det_max_us: u32,
    pub headroom_us: i32,
    pub spike_frame_count: u16,
}

impl VisionPacingReceipt {
    /// Active ASCII prefix of `dominant_stage_tag`.
    #[inline]
    pub fn dominant_stage_str(&self) -> &str {
        tag_as_str(&self.dominant_stage_tag)
    }

    /// Active ASCII prefix of `worst_spike_stage_tag`.
    #[inline]
    pub fn worst_spike_stage_str(&self) -> &str {
        tag_as_str(&self.worst_spike_stage_tag)
    }

    /// Recommended VTS (`current_vts` for `Hold`, or `target_vts` for `SpeedUp`/`BackOff`).
    #[inline]
    pub const fn recommended_vts(&self) -> u16 {
        match self.recommended_action.target_vts() {
            Some(v) => v,
            None => self.current_vts,
        }
    }
}

/// Borrowed 2-monitor composer combining [`super::mcu_frame_pacing_advisor::McuFramePacingAdvisor`]
/// and [`super::mcu_stage_budget_profiler::McuStageBudgetProfiler`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuVisionPacingReceipt {
    cfg: VisionPacingReceiptConfig,
}

impl McuVisionPacingReceipt {
    pub const fn new(cfg: VisionPacingReceiptConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &VisionPacingReceiptConfig {
        &self.cfg
    }

    /// Composes borrowed advisor and stage-profiler snapshots into a single
    /// [`VisionPacingReceipt`] with zero allocations.
    pub fn compose<const STAGES: usize>(
        &self,
        inputs: &VisionPacingInputs<'_, STAGES>,
    ) -> VisionPacingReceipt {
        let mut active_mask = 0u8;
        let mut overall = PacingReceiptVerdict::Locked;
        let mut current_vts = 0u16;
        let mut current_period_us = 0u32;
        let mut recommended_action = PacingAction::Hold;
        let mut loop_p99_us = 0u32;
        let mut loop_max_us = 0u32;
        let mut det_p99_us = 0u32;
        let mut det_max_us = 0u32;
        let mut dominant_stage_tag = [0u8; VISION_PACING_TAG_LEN];
        let mut worst_spike_stage_tag = [0u8; VISION_PACING_TAG_LEN];
        let mut spike_frame_count = 0u16;

        if let Some(adv) = inputs.advisor {
            active_mask |= VISION_PACING_MASK_ADVISOR;
            current_vts = adv.current_vts;
            current_period_us = clamp_dvp1_us(adv.current_period_us);
            recommended_action = adv.action;
            loop_p99_us = clamp_dvp1_us(adv.loop_us.p99);
            loop_max_us = clamp_dvp1_us(adv.loop_us.max);
            if loop_p99_us > loop_max_us {
                loop_max_us = loop_p99_us;
            }
            det_p99_us = clamp_dvp1_us(adv.det_us.p99);
            det_max_us = clamp_dvp1_us(adv.det_us.max);
            if det_p99_us > det_max_us {
                det_max_us = det_p99_us;
            }
            let adv_v = match adv.verdict {
                PacingAdvisorVerdict::OverCliff => PacingReceiptVerdict::Slipping,
                PacingAdvisorVerdict::NearCliff => PacingReceiptVerdict::HeadroomTight,
                PacingAdvisorVerdict::Optimal | PacingAdvisorVerdict::HeadroomAvailable => {
                    if adv.window_frames > 0
                        && adv.headroom_us < (self.cfg.tight_headroom_us as i32)
                    {
                        PacingReceiptVerdict::HeadroomTight
                    } else {
                        PacingReceiptVerdict::Locked
                    }
                }
            };
            if adv_v > overall {
                overall = adv_v;
            }
        }

        if let Some(st) = inputs.stages {
            active_mask |= VISION_PACING_MASK_STAGES;
            spike_frame_count = if st.spike_frame_count > u16::MAX as u32 {
                u16::MAX
            } else {
                st.spike_frame_count as u16
            };
            let dom_idx = if (st.dominant_p99_stage_idx as usize) < STAGES {
                st.dominant_p99_stage_idx as usize
            } else if (st.dominant_avg_stage_idx as usize) < STAGES {
                st.dominant_avg_stage_idx as usize
            } else {
                STAGES
            };
            if dom_idx < STAGES {
                dominant_stage_tag = sanitize_stage_budget_tag(&st.stages[dom_idx].tag);
            }
            let spike_idx = st.worst_spike_stage_idx as usize;
            if spike_idx < STAGES {
                worst_spike_stage_tag = sanitize_stage_budget_tag(&st.stages[spike_idx].tag);
            }
            if inputs.advisor.is_none() {
                current_period_us = clamp_dvp1_us(st.frame_budget_us);
                loop_p99_us = clamp_dvp1_us(st.frame_total_us.p99);
                loop_max_us = clamp_dvp1_us(st.frame_total_us.max);
                if loop_p99_us > loop_max_us {
                    loop_max_us = loop_p99_us;
                }
            }
            let st_v = match st.verdict {
                StageBudgetVerdict::Critical => PacingReceiptVerdict::Slipping,
                StageBudgetVerdict::OverBudget => PacingReceiptVerdict::HeadroomTight,
                StageBudgetVerdict::Nominal => {
                    if st.window_frames > 0
                        && st.frame_util_permille >= self.cfg.tight_util_permille
                    {
                        PacingReceiptVerdict::HeadroomTight
                    } else {
                        PacingReceiptVerdict::Locked
                    }
                }
            };
            if st_v > overall {
                overall = st_v;
            }
        }

        let headroom_us = (current_period_us as i32) - (loop_p99_us as i32);

        VisionPacingReceipt {
            overall,
            active_mask,
            current_vts,
            current_period_us,
            recommended_action,
            dominant_stage_tag,
            worst_spike_stage_tag,
            loop_p99_us,
            loop_max_us,
            det_p99_us,
            det_max_us,
            headroom_us,
            spike_frame_count,
        }
    }
}

/// Encodes `r` into a lossless 48-byte little-endian `"DVP1"` Castagnoli CRC-32C binary frame
/// using element-wise writes (zero range-slice panics).
pub fn encode_dvp1(r: &VisionPacingReceipt, out: &mut [u8]) -> Result<usize, Dvp1Error> {
    if out.len() < DVP1_WIRE_LEN {
        return Err(Dvp1Error::BufferTooShort);
    }
    if r.active_mask > VISION_PACING_MASK_ALL {
        return Err(Dvp1Error::InvalidFlags);
    }
    if r.current_period_us > DVP1_MAX_US
        || r.loop_p99_us > DVP1_MAX_US
        || r.loop_max_us > DVP1_MAX_US
        || r.det_p99_us > DVP1_MAX_US
        || r.det_max_us > DVP1_MAX_US
        || r.loop_p99_us > r.loop_max_us
        || r.det_p99_us > r.det_max_us
        || r.headroom_us != (r.current_period_us as i32) - (r.loop_p99_us as i32)
    {
        return Err(Dvp1Error::InvalidTimings);
    }
    if !is_canonical_tag(&r.dominant_stage_tag) || !is_canonical_tag(&r.worst_spike_stage_tag) {
        return Err(Dvp1Error::InvalidTag);
    }

    let (action_kind, recommended_vts) = match r.recommended_action {
        PacingAction::Hold => (0u8, r.current_vts),
        PacingAction::SpeedUp { target_vts } => (1u8, target_vts),
        PacingAction::BackOff { target_vts } => (2u8, target_vts),
    };
    let flags = (r.overall as u8) | (action_kind << 2) | (r.active_mask << 4);

    let mut f = [0u8; DVP1_WIRE_LEN];
    let mut i = 0usize;
    while i < 4 {
        f[i] = DVP1_MAGIC[i];
        i += 1;
    }
    f[4] = DVP1_VERSION;
    f[5] = flags;
    put_u16_le(&mut f, 6, r.current_vts);
    put_u16_le(&mut f, 8, recommended_vts);
    put_u16_le(&mut f, 10, r.spike_frame_count);
    put_u24_le(&mut f, 12, r.current_period_us);
    put_u24_le(&mut f, 15, r.loop_p99_us);
    put_u24_le(&mut f, 18, r.loop_max_us);
    put_u24_le(&mut f, 21, r.det_p99_us);
    put_u24_le(&mut f, 24, r.det_max_us);
    f[27] = 0;

    i = 0;
    while i < VISION_PACING_TAG_LEN {
        f[28 + i] = r.dominant_stage_tag[i];
        f[36 + i] = r.worst_spike_stage_tag[i];
        i += 1;
    }

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);

    i = 0;
    while i < DVP1_WIRE_LEN {
        out[i] = f[i];
        i += 1;
    }
    Ok(DVP1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DVP1"` Castagnoli CRC-32C frame into an exact
/// [`VisionPacingReceipt`].
pub fn decode_dvp1(wire: &[u8]) -> Result<VisionPacingReceipt, Dvp1Error> {
    if wire.len() < DVP1_WIRE_LEN {
        return Err(Dvp1Error::BufferTooShort);
    }
    let mut i = 0usize;
    while i < 4 {
        if wire[i] != DVP1_MAGIC[i] {
            return Err(Dvp1Error::BadMagic);
        }
        i += 1;
    }
    if wire[4] != DVP1_VERSION {
        return Err(Dvp1Error::UnsupportedVersion);
    }
    if crc32c(&wire[..44]) != get_u32_le(wire, 44) {
        return Err(Dvp1Error::BadCrc);
    }

    let flags = wire[5];
    if (flags & 0xC0) != 0 || wire[27] != 0 {
        return Err(Dvp1Error::InvalidFlags);
    }
    let overall = PacingReceiptVerdict::from_u8(flags & 0x03).ok_or(Dvp1Error::InvalidVerdict)?;
    let action_kind = (flags >> 2) & 0x03;
    let active_mask = (flags >> 4) & 0x03;

    let current_vts = get_u16_le(wire, 6);
    let recommended_vts = get_u16_le(wire, 8);
    let recommended_action = match action_kind {
        0 => {
            if recommended_vts != current_vts {
                return Err(Dvp1Error::InvalidAction);
            }
            PacingAction::Hold
        }
        1 => PacingAction::SpeedUp {
            target_vts: recommended_vts,
        },
        2 => PacingAction::BackOff {
            target_vts: recommended_vts,
        },
        _ => return Err(Dvp1Error::InvalidAction),
    };

    let spike_frame_count = get_u16_le(wire, 10);
    let current_period_us = get_u24_le(wire, 12);
    let loop_p99_us = get_u24_le(wire, 15);
    let loop_max_us = get_u24_le(wire, 18);
    let det_p99_us = get_u24_le(wire, 21);
    let det_max_us = get_u24_le(wire, 24);
    if loop_p99_us > loop_max_us || det_p99_us > det_max_us {
        return Err(Dvp1Error::InvalidTimings);
    }

    let mut dominant_stage_tag = [0u8; VISION_PACING_TAG_LEN];
    let mut worst_spike_stage_tag = [0u8; VISION_PACING_TAG_LEN];
    i = 0;
    while i < VISION_PACING_TAG_LEN {
        dominant_stage_tag[i] = wire[28 + i];
        worst_spike_stage_tag[i] = wire[36 + i];
        i += 1;
    }
    if !is_canonical_tag(&dominant_stage_tag) || !is_canonical_tag(&worst_spike_stage_tag) {
        return Err(Dvp1Error::InvalidTag);
    }

    let headroom_us = (current_period_us as i32) - (loop_p99_us as i32);
    Ok(VisionPacingReceipt {
        overall,
        active_mask,
        current_vts,
        current_period_us,
        recommended_action,
        dominant_stage_tag,
        worst_spike_stage_tag,
        loop_p99_us,
        loop_max_us,
        det_p99_us,
        det_max_us,
        headroom_us,
        spike_frame_count,
    })
}

/// Serializes [`VisionPacingReceipt`] as compact zero-`core::fmt` JSON for
/// `/v1/vision/pacing-receipt` (strictly omitting `min` keys).
pub fn write_vision_pacing_receipt_json(
    out: &mut [u8],
    r: &VisionPacingReceipt,
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"endpoint\":\"/v1/vision/pacing-receipt\",\"overall\":\"")?;
    w.bytes(r.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"active_mask\":")?;
    w.u32(r.active_mask as u32)?;
    w.bytes(b",\"current_vts\":")?;
    w.u32(r.current_vts as u32)?;
    w.bytes(b",\"current_period_us\":")?;
    w.u32(r.current_period_us)?;
    w.bytes(b",\"recommended_action\":\"")?;
    w.bytes(r.recommended_action.as_str().as_bytes())?;
    w.bytes(b"\",\"recommended_vts\":")?;
    w.u32(r.recommended_vts() as u32)?;
    w.bytes(b",\"dominant_stage_tag\":\"")?;
    w.bytes(&r.dominant_stage_tag[..tag_len(&r.dominant_stage_tag)])?;
    w.bytes(b"\",\"worst_spike_stage_tag\":\"")?;
    w.bytes(&r.worst_spike_stage_tag[..tag_len(&r.worst_spike_stage_tag)])?;
    w.bytes(b"\",\"loop_p99_us\":")?;
    w.u32(r.loop_p99_us)?;
    w.bytes(b",\"loop_max_us\":")?;
    w.u32(r.loop_max_us)?;
    w.bytes(b",\"det_p99_us\":")?;
    w.u32(r.det_p99_us)?;
    w.bytes(b",\"det_max_us\":")?;
    w.u32(r.det_max_us)?;
    w.bytes(b",\"headroom_us\":")?;
    w.i32(r.headroom_us)?;
    w.bytes(b",\"spike_frame_count\":")?;
    w.u32(r.spike_frame_count as u32)?;
    w.byte(b'}')?;
    Ok(w.len())
}

#[inline]
const fn clamp_dvp1_us(v: u32) -> u32 {
    if v > DVP1_MAX_US { DVP1_MAX_US } else { v }
}

#[inline]
const fn is_canonical_tag(tag: &[u8; VISION_PACING_TAG_LEN]) -> bool {
    let mut seen_nul = false;
    let mut i = 0usize;
    while i < VISION_PACING_TAG_LEN {
        let b = tag[i];
        if b == 0 {
            seen_nul = true;
        } else {
            if seen_nul {
                return false;
            }
            if !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
                return false;
            }
        }
        i += 1;
    }
    true
}

#[inline]
const fn tag_len(tag: &[u8; VISION_PACING_TAG_LEN]) -> usize {
    let mut len = 0usize;
    while len < VISION_PACING_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    len
}

#[inline]
fn tag_as_str(tag: &[u8; VISION_PACING_TAG_LEN]) -> &str {
    core::str::from_utf8(&tag[..tag_len(tag)]).unwrap_or("")
}

#[inline]
fn put_u16_le(dst: &mut [u8], off: usize, v: u16) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
}

#[inline]
fn put_u24_le(dst: &mut [u8], off: usize, v: u32) {
    dst[off] = (v & 0xFF) as u8;
    dst[off + 1] = ((v >> 8) & 0xFF) as u8;
    dst[off + 2] = ((v >> 16) & 0xFF) as u8;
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
fn get_u24_le(src: &[u8], off: usize) -> u32 {
    (src[off] as u32) | ((src[off + 1] as u32) << 8) | ((src[off + 2] as u32) << 16)
}

#[inline]
fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}
