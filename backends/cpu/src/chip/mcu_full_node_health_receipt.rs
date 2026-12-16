//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! 7-domain full-node health crown composer ([`McuFullNodeHealthReceipt`],
//! [`FullNodeHealthReceipt`]) + 48-byte `"DFN1"` Castagnoli CRC-32C binary wire codec
//! ([`encode_dfn1`], [`decode_dfn1`]).
//!
//! Composes optional borrowed receipts from all 7 health domains — `vision`
//! ([`VisionComplianceReceipt`]), `media` ([`MediaPipelineReceipt`]), `runtime`
//! ([`RuntimeAuditReceipt`]), `platform` ([`PlatformHealthReceipt`]), `ops`
//! ([`OpsHealthReceipt`]), `reliability` ([`ReliabilityReceipt`]), and `peripherals`
//! ([`PeripheralsHealthReceipt`]) — via [`FullNodeHealthInputs`] into one deterministic
//! [`FullNodeHealthReceipt`] with `/v1/node/full-health` JSON via
//! [`write_full_node_health_receipt_json`] (strictly omitting any `min` keys) and a lossless
//! 48-byte `"DFN1"` Castagnoli CRC-32C wire codec for fleet telemetry transport.

use super::mcu_media_pipeline_receipt::{MediaPipelineReceipt, MediaVerdict};
use super::mcu_ops_health_receipt::{OpsHealthReceipt, OpsHealthVerdict};
use super::mcu_peripherals_health_receipt::{PeripheralsHealthReceipt, PeripheralsVerdict};
use super::mcu_platform_health_receipt::{PlatformHealthReceipt, PlatformHealthVerdict};
use super::mcu_reliability_receipt::{ReliabilityReceipt, ReliabilityVerdict};
use super::mcu_runtime_audit_receipt::{RuntimeAuditReceipt, RuntimeAuditVerdict};
use super::mcu_vision_compliance::{ComplianceVerdict, VisionComplianceReceipt};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

pub const FULL_NODE_DOMAIN_COUNT: usize = 7;
pub const FULL_NODE_DOMAIN_MASK_ALL: u8 = 0x7F;
pub const FULL_NODE_TAG_LEN: usize = 12;
pub const DEFAULT_FULL_NODE_DEGRADED_PENALTY: u16 = 120;
pub const DEFAULT_FULL_NODE_FAULTED_PENALTY: u16 = 350;

pub const DFN1_MAGIC: [u8; 4] = *b"DFN1";
pub const DFN1_VERSION: u8 = 1;
pub const DFN1_WIRE_LEN: usize = 48;

/// Canonical 7-domain full-node health identifier and bit position inside `active_domain_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FullNodeDomain {
    Vision = 0,
    Media = 1,
    Runtime = 2,
    Platform = 3,
    Ops = 4,
    Reliability = 5,
    Peripherals = 6,
}

impl FullNodeDomain {
    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn bit(self) -> u8 {
        1u8 << (self as u8)
    }

    pub const fn from_index(idx: usize) -> Option<Self> {
        match idx {
            0 => Some(Self::Vision),
            1 => Some(Self::Media),
            2 => Some(Self::Runtime),
            3 => Some(Self::Platform),
            4 => Some(Self::Ops),
            5 => Some(Self::Reliability),
            6 => Some(Self::Peripherals),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Vision => "vision",
            Self::Media => "media",
            Self::Runtime => "runtime",
            Self::Platform => "platform",
            Self::Ops => "ops",
            Self::Reliability => "reliability",
            Self::Peripherals => "peripherals",
        }
    }

    /// Fixed 12-byte NUL-padded ASCII tag matching [`Self::as_str`].
    pub const fn tag(self) -> [u8; FULL_NODE_TAG_LEN] {
        let src = self.as_str().as_bytes();
        let mut out = [0u8; FULL_NODE_TAG_LEN];
        let mut i = 0;
        while i < src.len() && i < FULL_NODE_TAG_LEN {
            out[i] = src[i];
            i += 1;
        }
        out
    }
}

/// Unified three-level full-node health verdict across all 7 domains.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FullNodeVerdict {
    #[default]
    Nominal = 0,
    Degraded = 1,
    Faulted = 2,
}

impl FullNodeVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }

    const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Nominal),
            1 => Some(Self::Degraded),
            2 => Some(Self::Faulted),
            _ => None,
        }
    }
}

/// Fail-closed errors returned by [`encode_dfn1`] and [`decode_dfn1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dfn1Error {
    BufferTooShort,
    BadMagic,
    UnsupportedVersion,
    BadCrc,
    InvalidVerdict,
    InvalidMask,
    InvalidScore,
    InvalidCounts,
}

/// Scoring penalty configuration for [`McuFullNodeHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FullNodeHealthConfig {
    pub degraded_penalty_permille: u16,
    pub faulted_penalty_permille: u16,
}

impl Default for FullNodeHealthConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FullNodeHealthConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_FULL_NODE_DEGRADED_PENALTY,
            faulted_penalty_permille: DEFAULT_FULL_NODE_FAULTED_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional receipts from all 7 health domains.
#[derive(Clone, Copy, Debug, Default)]
pub struct FullNodeHealthInputs<'a> {
    pub vision: Option<&'a VisionComplianceReceipt>,
    pub media: Option<&'a MediaPipelineReceipt>,
    pub runtime: Option<&'a RuntimeAuditReceipt>,
    pub platform: Option<&'a PlatformHealthReceipt>,
    pub ops: Option<&'a OpsHealthReceipt>,
    pub reliability: Option<&'a ReliabilityReceipt>,
    pub peripherals: Option<&'a PeripheralsHealthReceipt>,
}

/// Per-domain evaluated entry inside [`FullNodeHealthReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FullNodeDomainEntry {
    pub present: bool,
    pub domain: FullNodeDomain,
    pub verdict: FullNodeVerdict,
    pub score_permille: u16,
}

impl FullNodeDomainEntry {
    const fn absent(domain: FullNodeDomain) -> Self {
        Self {
            present: false,
            domain,
            verdict: FullNodeVerdict::Nominal,
            score_permille: 0,
        }
    }

    const fn present(
        domain: FullNodeDomain,
        verdict: FullNodeVerdict,
        score_permille: u16,
    ) -> Self {
        Self {
            present: true,
            domain,
            verdict,
            score_permille: if score_permille > 1_000 {
                1_000
            } else {
                score_permille
            },
        }
    }
}

/// Single deterministic 7-domain full-node health receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FullNodeHealthReceipt {
    pub overall: FullNodeVerdict,
    pub active_domain_mask: u8,
    pub nominal_count: u8,
    pub degraded_count: u8,
    pub faulted_count: u8,
    pub full_score_permille: u16,
    pub worst_domain_tag: [u8; FULL_NODE_TAG_LEN],
    pub total_faults: u32,
    pub domains: [FullNodeDomainEntry; FULL_NODE_DOMAIN_COUNT],
}

impl FullNodeHealthReceipt {
    pub fn worst_domain_str(&self) -> &str {
        tag12_as_str(&self.worst_domain_tag)
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_full_node_health_receipt_json(self, out)
    }

    pub fn encode_dfn1(&self, out: &mut [u8]) -> Result<usize, Dfn1Error> {
        encode_dfn1(self, out)
    }
}

/// Zero-alloc `#![no_std]` 7-domain full-node health crown composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFullNodeHealthReceipt {
    cfg: FullNodeHealthConfig,
}

impl Default for McuFullNodeHealthReceipt {
    fn default() -> Self {
        Self::new(FullNodeHealthConfig::default())
    }
}

impl McuFullNodeHealthReceipt {
    pub const fn new(cfg: FullNodeHealthConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    pub const fn config(&self) -> &FullNodeHealthConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: FullNodeHealthConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed domain receipts into one deterministic
    /// [`FullNodeHealthReceipt`].
    pub fn compose(&self, inputs: &FullNodeHealthInputs<'_>) -> FullNodeHealthReceipt {
        let mut total_faults = 0u32;

        let e_vision = match inputs.vision {
            Some(r) => {
                total_faults = total_faults.saturating_add(u32::from(r.fail_count));
                FullNodeDomainEntry::present(
                    FullNodeDomain::Vision,
                    map_vision(r.overall),
                    r.vision_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Vision),
        };

        let e_media = match inputs.media {
            Some(r) => {
                total_faults = total_faults
                    .saturating_add(r.total_crc_errors)
                    .saturating_add(r.total_underruns);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Media,
                    map_media(r.overall),
                    r.media_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Media),
        };

        let e_runtime = match inputs.runtime {
            Some(r) => {
                total_faults = total_faults
                    .saturating_add(r.total_crc_errors)
                    .saturating_add(r.total_frame_gaps);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Runtime,
                    map_runtime(r.overall),
                    r.runtime_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Runtime),
        };

        let e_platform = match inputs.platform {
            Some(r) => {
                total_faults = total_faults
                    .saturating_add(r.total_alloc_failures)
                    .saturating_add(r.total_isr_overruns);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Platform,
                    map_platform(r.overall),
                    r.platform_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Platform),
        };

        let e_ops = match inputs.ops {
            Some(r) => {
                total_faults = total_faults
                    .saturating_add(r.total_brownouts)
                    .saturating_add(r.total_net_conflicts);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Ops,
                    map_ops(r.overall),
                    r.ops_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Ops),
        };

        let e_rel = match inputs.reliability {
            Some(r) => {
                total_faults = total_faults
                    .saturating_add(r.total_rollbacks)
                    .saturating_add(r.total_unexpected_resets);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Reliability,
                    map_reliability(r.overall),
                    r.reliability_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Reliability),
        };

        let e_periph = match inputs.peripherals {
            Some(r) => {
                total_faults = total_faults.saturating_add(r.total_i2c_errors);
                FullNodeDomainEntry::present(
                    FullNodeDomain::Peripherals,
                    map_peripherals(r.overall),
                    r.peripherals_score_permille,
                )
            }
            None => FullNodeDomainEntry::absent(FullNodeDomain::Peripherals),
        };

        let domains = [
            e_vision, e_media, e_runtime, e_platform, e_ops, e_rel, e_periph,
        ];
        let mut active_mask = 0u8;
        let (mut nominal, mut degraded, mut faulted) = (0u8, 0u8, 0u8);
        let mut score = 1_000u16;
        let mut worst_verdict = FullNodeVerdict::Nominal;
        let mut worst_score = u16::MAX;
        let mut worst_tag = [0u8; FULL_NODE_TAG_LEN];

        let mut i = 0;
        while i < FULL_NODE_DOMAIN_COUNT {
            let e = domains[i];
            if e.present {
                active_mask |= e.domain.bit();
                match e.verdict {
                    FullNodeVerdict::Nominal => nominal = nominal.saturating_add(1),
                    FullNodeVerdict::Degraded => {
                        degraded = degraded.saturating_add(1);
                        score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    }
                    FullNodeVerdict::Faulted => {
                        faulted = faulted.saturating_add(1);
                        score = score.saturating_sub(self.cfg.faulted_penalty_permille);
                    }
                }
                if (e.verdict as u8) > 0
                    && ((e.verdict as u8) > (worst_verdict as u8)
                        || ((e.verdict as u8) == (worst_verdict as u8)
                            && (worst_tag[0] == 0 || e.score_permille < worst_score)))
                {
                    worst_verdict = e.verdict;
                    worst_score = e.score_permille;
                    worst_tag = e.domain.tag();
                }
            }
            i += 1;
        }

        let overall = if faulted > 0 {
            FullNodeVerdict::Faulted
        } else if degraded > 0 {
            FullNodeVerdict::Degraded
        } else {
            FullNodeVerdict::Nominal
        };

        FullNodeHealthReceipt {
            overall,
            active_domain_mask: active_mask,
            nominal_count: nominal,
            degraded_count: degraded,
            faulted_count: faulted,
            full_score_permille: score,
            worst_domain_tag: worst_tag,
            total_faults,
            domains,
        }
    }
}

/// Encodes `r` into a deterministic 48-byte little-endian `"DFN1"` Castagnoli CRC-32C frame
/// using element-wise writes (zero range-slice panics).
pub fn encode_dfn1(r: &FullNodeHealthReceipt, out: &mut [u8]) -> Result<usize, Dfn1Error> {
    if out.len() < DFN1_WIRE_LEN {
        return Err(Dfn1Error::BufferTooShort);
    }
    let mut f = [0u8; DFN1_WIRE_LEN];
    let mut i = 0;
    while i < 4 {
        f[i] = DFN1_MAGIC[i];
        i += 1;
    }
    f[4] = DFN1_VERSION;
    f[5] = r.overall as u8;
    f[6] = r.active_domain_mask & FULL_NODE_DOMAIN_MASK_ALL;
    f[7] = (r.nominal_count & 0x0F) | ((r.degraded_count & 0x0F) << 4);
    let widx = domain_idx_from_tag(&r.worst_domain_tag);
    f[8] = (r.faulted_count & 0x0F) | ((widx & 0x0F) << 4);

    let mut packed_v = 0u16;
    i = 0;
    while i < FULL_NODE_DOMAIN_COUNT {
        packed_v |= u16::from(r.domains[i].verdict as u8) << (i * 2);
        put_u16_le(&mut f, 30 + i * 2, r.domains[i].score_permille.min(1_000));
        i += 1;
    }
    put_u16_le(&mut f, 9, packed_v);
    f[11] = 0;
    put_u16_le(&mut f, 12, r.full_score_permille.min(1_000));
    put_u32_le(&mut f, 14, r.total_faults);

    let tag = sanitize_tag12(r.worst_domain_tag);
    i = 0;
    while i < FULL_NODE_TAG_LEN {
        f[18 + i] = tag[i];
        i += 1;
    }

    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);
    for (dst, &src) in out.iter_mut().zip(f.iter()) {
        *dst = src;
    }
    Ok(DFN1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DFN1"` Castagnoli CRC-32C frame into an exact
/// [`FullNodeHealthReceipt`].
pub fn decode_dfn1(w: &[u8]) -> Result<FullNodeHealthReceipt, Dfn1Error> {
    if w.len() < DFN1_WIRE_LEN {
        return Err(Dfn1Error::BufferTooShort);
    }
    if (0..4).any(|i| w[i] != DFN1_MAGIC[i]) {
        return Err(Dfn1Error::BadMagic);
    }
    if w[4] != DFN1_VERSION {
        return Err(Dfn1Error::UnsupportedVersion);
    }
    if crc32c(&w[..44]) != get_u32_le(w, 44) {
        return Err(Dfn1Error::BadCrc);
    }
    let overall = FullNodeVerdict::from_u8(w[5]).ok_or(Dfn1Error::InvalidVerdict)?;
    let mask = w[6];
    if mask > FULL_NODE_DOMAIN_MASK_ALL || w[11] != 0 {
        return Err(Dfn1Error::InvalidMask);
    }
    let (nom, deg, flt, widx) = (w[7] & 0x0F, w[7] >> 4, w[8] & 0x0F, w[8] >> 4);
    let active_pop = popcount_u7(mask);
    if nom.saturating_add(deg).saturating_add(flt) != active_pop || (widx > 6 && widx != 0x0F) {
        return Err(Dfn1Error::InvalidCounts);
    }
    let packed_v = get_u16_le(w, 9);
    if (packed_v >> 14) != 0 {
        return Err(Dfn1Error::InvalidVerdict);
    }
    let full_score = get_u16_le(w, 12);
    if full_score > 1_000 {
        return Err(Dfn1Error::InvalidScore);
    }

    let mut domains = [
        FullNodeDomainEntry::absent(FullNodeDomain::Vision),
        FullNodeDomainEntry::absent(FullNodeDomain::Media),
        FullNodeDomainEntry::absent(FullNodeDomain::Runtime),
        FullNodeDomainEntry::absent(FullNodeDomain::Platform),
        FullNodeDomainEntry::absent(FullNodeDomain::Ops),
        FullNodeDomainEntry::absent(FullNodeDomain::Reliability),
        FullNodeDomainEntry::absent(FullNodeDomain::Peripherals),
    ];
    let mut i = 0;
    while i < FULL_NODE_DOMAIN_COUNT {
        let dom = FullNodeDomain::from_index(i).ok_or(Dfn1Error::InvalidMask)?;
        let dv = FullNodeVerdict::from_u8(((packed_v >> (i * 2)) & 3) as u8)
            .ok_or(Dfn1Error::InvalidVerdict)?;
        let sc = get_u16_le(w, 30 + i * 2);
        if sc > 1_000 {
            return Err(Dfn1Error::InvalidScore);
        }
        let present = (mask & dom.bit()) != 0;
        domains[i] = FullNodeDomainEntry {
            present,
            domain: dom,
            verdict: dv,
            score_permille: sc,
        };
        i += 1;
    }

    let mut raw_tag = [0u8; FULL_NODE_TAG_LEN];
    i = 0;
    while i < FULL_NODE_TAG_LEN {
        raw_tag[i] = w[18 + i];
        i += 1;
    }

    Ok(FullNodeHealthReceipt {
        overall,
        active_domain_mask: mask,
        nominal_count: nom,
        degraded_count: deg,
        faulted_count: flt,
        full_score_permille: full_score,
        worst_domain_tag: sanitize_tag12(raw_tag),
        total_faults: get_u32_le(w, 14),
        domains,
    })
}

const fn sanitize_config(mut cfg: FullNodeHealthConfig) -> FullNodeHealthConfig {
    if cfg.degraded_penalty_permille > 1_000 {
        cfg.degraded_penalty_permille = 1_000;
    }
    if cfg.faulted_penalty_permille > 1_000 {
        cfg.faulted_penalty_permille = 1_000;
    }
    cfg
}

const fn map_vision(v: ComplianceVerdict) -> FullNodeVerdict {
    match v {
        ComplianceVerdict::Pass => FullNodeVerdict::Nominal,
        ComplianceVerdict::Warn => FullNodeVerdict::Degraded,
        ComplianceVerdict::Fail => FullNodeVerdict::Faulted,
    }
}

const fn map_media(v: MediaVerdict) -> FullNodeVerdict {
    match v {
        MediaVerdict::Nominal => FullNodeVerdict::Nominal,
        MediaVerdict::Degraded => FullNodeVerdict::Degraded,
        MediaVerdict::Critical => FullNodeVerdict::Faulted,
    }
}

const fn map_runtime(v: RuntimeAuditVerdict) -> FullNodeVerdict {
    match v {
        RuntimeAuditVerdict::Clean => FullNodeVerdict::Nominal,
        RuntimeAuditVerdict::Degraded => FullNodeVerdict::Degraded,
        RuntimeAuditVerdict::Faulted => FullNodeVerdict::Faulted,
    }
}

const fn map_platform(v: PlatformHealthVerdict) -> FullNodeVerdict {
    match v {
        PlatformHealthVerdict::Healthy => FullNodeVerdict::Nominal,
        PlatformHealthVerdict::Degraded => FullNodeVerdict::Degraded,
        PlatformHealthVerdict::Critical => FullNodeVerdict::Faulted,
    }
}

const fn map_ops(v: OpsHealthVerdict) -> FullNodeVerdict {
    match v {
        OpsHealthVerdict::Ready => FullNodeVerdict::Nominal,
        OpsHealthVerdict::Degraded => FullNodeVerdict::Degraded,
        OpsHealthVerdict::Critical => FullNodeVerdict::Faulted,
    }
}

const fn map_reliability(v: ReliabilityVerdict) -> FullNodeVerdict {
    match v {
        ReliabilityVerdict::Healthy => FullNodeVerdict::Nominal,
        ReliabilityVerdict::Degraded => FullNodeVerdict::Degraded,
        ReliabilityVerdict::Faulted => FullNodeVerdict::Faulted,
    }
}

const fn map_peripherals(v: PeripheralsVerdict) -> FullNodeVerdict {
    match v {
        PeripheralsVerdict::Nominal => FullNodeVerdict::Nominal,
        PeripheralsVerdict::Degraded => FullNodeVerdict::Degraded,
        PeripheralsVerdict::Faulted => FullNodeVerdict::Faulted,
    }
}

const fn domain_idx_from_tag(tag: &[u8; FULL_NODE_TAG_LEN]) -> u8 {
    match (tag[0], tag[1]) {
        (b'v', _) => 0,
        (b'm', _) => 1,
        (b'r', b'u') => 2,
        (b'p', b'l') => 3,
        (b'o', _) => 4,
        (b'r', b'e') => 5,
        (b'p', b'e') => 6,
        _ => 0x0F,
    }
}

const fn popcount_u7(mut x: u8) -> u8 {
    x &= 0x7F;
    x -= (x >> 1) & 0x55;
    x = (x & 0x33) + ((x >> 2) & 0x33);
    (x + (x >> 4)) & 0x0F
}

const fn sanitize_tag12(raw: [u8; FULL_NODE_TAG_LEN]) -> [u8; FULL_NODE_TAG_LEN] {
    let (mut out, mut len, mut i) = ([0u8; FULL_NODE_TAG_LEN], 0usize, 0usize);
    while i < FULL_NODE_TAG_LEN && raw[i] != 0 {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    out
}

fn tag12_as_str(tag: &[u8; FULL_NODE_TAG_LEN]) -> &str {
    let mut len = 0usize;
    while len < FULL_NODE_TAG_LEN && tag[len] != 0 {
        len += 1;
    }
    if len == 0 {
        return "none";
    }
    core::str::from_utf8(&tag[..len]).unwrap_or("none")
}

fn put_u16_le(dst: &mut [u8; DFN1_WIRE_LEN], off: usize, v: u16) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
}

fn put_u32_le(dst: &mut [u8; DFN1_WIRE_LEN], off: usize, v: u32) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
    dst[off + 2] = b[2];
    dst[off + 3] = b[3];
}

const fn get_u16_le(src: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([src[off], src[off + 1]])
}

const fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`FullNodeHealthReceipt`] suitable for `/v1/node/full-health` (strictly omitting any `min`
/// keys).
pub fn write_full_node_health_receipt_json(
    receipt: &FullNodeHealthReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_domain\":\"")?;
    w.bytes(receipt.worst_domain_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"active_domain_mask\":",
                u32::from(receipt.active_domain_mask),
            ),
            (b",\"nominal_count\":", u32::from(receipt.nominal_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"faulted_count\":", u32::from(receipt.faulted_count)),
            (
                b",\"full_score_permille\":",
                u32::from(receipt.full_score_permille),
            ),
            (b",\"total_faults\":", receipt.total_faults),
        ],
    )?;
    w.bytes(b",\"domains\":[")?;
    for (idx, e) in receipt.domains.iter().enumerate() {
        if idx > 0 {
            w.byte(b',')?;
        }
        w.bytes(b"{\"name\":\"")?;
        w.bytes(e.domain.as_str().as_bytes())?;
        w.bytes(b"\",\"present\":")?;
        w.bool_lit(e.present)?;
        w.bytes(b",\"verdict\":\"")?;
        w.bytes(e.verdict.as_str().as_bytes())?;
        w.bytes(b"\",\"score_permille\":")?;
        w.u32(u32::from(e.score_permille))?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
