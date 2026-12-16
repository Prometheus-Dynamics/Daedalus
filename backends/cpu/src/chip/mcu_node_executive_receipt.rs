//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! top-level 4-domain node executive receipt composer ([`McuNodeExecutiveReceipt`],
//! [`NodeExecutiveReceipt`]).
//!
//! Composes optional borrowed domain receipts — `vision_compliance` ([`VisionComplianceReceipt`]),
//! `media_pipeline` ([`MediaPipelineReceipt`]), `runtime_audit` ([`RuntimeAuditReceipt`]), and
//! `platform_health` ([`PlatformHealthReceipt`]) — via [`NodeExecutiveInputs`] into one
//! deterministic [`NodeExecutiveReceipt`]:
//! - `overall: ExecutiveVerdict` (`Ready | Degraded | Blocked`),
//! - `active_domain_mask: u8` (`0x0F` when all 4 domains are supplied),
//! - `ready_count`, `degraded_count`, `blocked_count`,
//! - integer `executive_score_permille` (`0..=1000`),
//! - `worst_domain_tag: [u8; 8]`, `worst_sub_tag: [u8; 8]`, `worst_latency_us`,
//!   `total_fault_events`,
//! - strictly zero `min` fields, and compact `/v1/node/executive` JSON via
//!   [`write_node_executive_receipt_json`].

use super::mcu_media_pipeline_receipt::{MediaPipelineReceipt, MediaVerdict};
use super::mcu_platform_health_receipt::{PlatformHealthReceipt, PlatformHealthVerdict};
use super::mcu_runtime_audit_receipt::{RuntimeAuditReceipt, RuntimeAuditVerdict};
use super::mcu_vision_compliance::{ComplianceVerdict, VisionComplianceReceipt};
use super::web_frame::{ByteWriter, WebFrameError};

/// Fixed number of health domains composed by [`McuNodeExecutiveReceipt`] (`4`).
pub const NODE_EXECUTIVE_DOMAIN_COUNT: usize = 4;
/// Default `executive_score_permille` penalty per [`ExecutiveVerdict::Degraded`] domain (`150`).
pub const DEFAULT_EXECUTIVE_DEGRADED_PENALTY: u16 = 150;
/// Default `executive_score_permille` penalty per [`ExecutiveVerdict::Blocked`] domain (`400`).
pub const DEFAULT_EXECUTIVE_BLOCKED_PENALTY: u16 = 400;

/// Canonical node executive domain identifier and bit position inside `active_domain_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ExecutiveDomain {
    VisionCompliance = 0,
    MediaPipeline = 1,
    RuntimeAudit = 2,
    PlatformHealth = 3,
}

impl ExecutiveDomain {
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
            Self::VisionCompliance => "vision",
            Self::MediaPipeline => "media",
            Self::RuntimeAudit => "runtime",
            Self::PlatformHealth => "platform",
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

/// Top-level three-level node readiness verdict across all 4 health domains.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ExecutiveVerdict {
    #[default]
    Ready = 0,
    Degraded = 1,
    Blocked = 2,
}

impl ExecutiveVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Blocked => "blocked",
        }
    }
}

/// Scoring penalty configuration for [`McuNodeExecutiveReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeExecutiveConfig {
    pub degraded_penalty_permille: u16,
    pub blocked_penalty_permille: u16,
}

impl Default for NodeExecutiveConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeExecutiveConfig {
    pub const fn new() -> Self {
        Self {
            degraded_penalty_permille: DEFAULT_EXECUTIVE_DEGRADED_PENALTY,
            blocked_penalty_permille: DEFAULT_EXECUTIVE_BLOCKED_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional 4-domain health receipts.
#[derive(Clone, Copy, Debug, Default)]
pub struct NodeExecutiveInputs<'a> {
    pub vision_compliance: Option<&'a VisionComplianceReceipt>,
    pub media_pipeline: Option<&'a MediaPipelineReceipt>,
    pub runtime_audit: Option<&'a RuntimeAuditReceipt>,
    pub platform_health: Option<&'a PlatformHealthReceipt>,
}

/// Per-domain evaluated entry inside [`NodeExecutiveReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutiveDomainEntry {
    pub present: bool,
    pub domain: ExecutiveDomain,
    pub verdict: ExecutiveVerdict,
    pub score_permille: u16,
    pub worst_sub_tag: [u8; 8],
}

impl ExecutiveDomainEntry {
    const fn absent(domain: ExecutiveDomain) -> Self {
        Self {
            present: false,
            domain,
            verdict: ExecutiveVerdict::Ready,
            score_permille: 1_000,
            worst_sub_tag: [0u8; 8],
        }
    }

    const fn present(
        domain: ExecutiveDomain,
        verdict: ExecutiveVerdict,
        score_permille: u16,
        worst_sub_tag: [u8; 8],
    ) -> Self {
        Self {
            present: true,
            domain,
            verdict,
            score_permille,
            worst_sub_tag,
        }
    }

    #[inline]
    pub fn worst_sub_str(&self) -> &str {
        tag8_as_str(&self.worst_sub_tag)
    }
}

/// Deterministic composed 4-domain node executive health receipt (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeExecutiveReceipt {
    pub overall: ExecutiveVerdict,
    pub active_domain_mask: u8,
    pub ready_count: u8,
    pub degraded_count: u8,
    pub blocked_count: u8,
    pub executive_score_permille: u16,
    pub worst_domain_tag: [u8; 8],
    pub worst_sub_tag: [u8; 8],
    pub worst_latency_us: u32,
    pub total_fault_events: u32,
    pub domains: [ExecutiveDomainEntry; NODE_EXECUTIVE_DOMAIN_COUNT],
}

impl NodeExecutiveReceipt {
    #[inline]
    pub const fn domain(&self, d: ExecutiveDomain) -> &ExecutiveDomainEntry {
        &self.domains[d.index()]
    }

    /// Returns `worst_domain_tag` as a trimmed ASCII string (`"none"` when `overall == Ready`).
    #[inline]
    pub fn worst_domain_str(&self) -> &str {
        tag8_as_str(&self.worst_domain_tag)
    }

    /// Returns `worst_sub_tag` as a trimmed ASCII string (`"none"` when none).
    #[inline]
    pub fn worst_sub_str(&self) -> &str {
        tag8_as_str(&self.worst_sub_tag)
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_node_executive_receipt_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` top-level 4-domain node executive receipt composer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuNodeExecutiveReceipt {
    cfg: NodeExecutiveConfig,
}

impl Default for McuNodeExecutiveReceipt {
    fn default() -> Self {
        Self::new(NodeExecutiveConfig::default())
    }
}

impl McuNodeExecutiveReceipt {
    pub const fn new(cfg: NodeExecutiveConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
        }
    }

    #[inline]
    pub const fn config(&self) -> &NodeExecutiveConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: NodeExecutiveConfig) {
        self.cfg = sanitize_config(cfg);
    }

    /// Composes all supplied borrowed domain receipts into one deterministic
    /// [`NodeExecutiveReceipt`].
    pub fn compose(&self, inputs: &NodeExecutiveInputs<'_>) -> NodeExecutiveReceipt {
        let mut worst_latency_us = 0u32;
        let mut total_fault_events = 0u32;

        let e_vision = match inputs.vision_compliance {
            Some(r) => {
                total_fault_events = total_fault_events.saturating_add(u32::from(r.fail_count));
                ExecutiveDomainEntry::present(
                    ExecutiveDomain::VisionCompliance,
                    map_vision(r.overall),
                    r.vision_score_permille,
                    r.worst_check_tag,
                )
            }
            None => ExecutiveDomainEntry::absent(ExecutiveDomain::VisionCompliance),
        };

        let e_media = match inputs.media_pipeline {
            Some(r) => {
                if r.worst_total_max_us > worst_latency_us {
                    worst_latency_us = r.worst_total_max_us;
                }
                total_fault_events = total_fault_events
                    .saturating_add(r.total_crc_errors)
                    .saturating_add(r.total_underruns);
                ExecutiveDomainEntry::present(
                    ExecutiveDomain::MediaPipeline,
                    map_media(r.overall),
                    r.media_score_permille,
                    r.worst_stage_tag,
                )
            }
            None => ExecutiveDomainEntry::absent(ExecutiveDomain::MediaPipeline),
        };

        let e_runtime = match inputs.runtime_audit {
            Some(r) => {
                if r.worst_p99_us > worst_latency_us {
                    worst_latency_us = r.worst_p99_us;
                }
                total_fault_events = total_fault_events
                    .saturating_add(r.total_crc_errors)
                    .saturating_add(r.total_frame_gaps);
                ExecutiveDomainEntry::present(
                    ExecutiveDomain::RuntimeAudit,
                    map_runtime(r.overall),
                    r.runtime_score_permille,
                    r.worst_monitor_tag,
                )
            }
            None => ExecutiveDomainEntry::absent(ExecutiveDomain::RuntimeAudit),
        };

        let e_platform = match inputs.platform_health {
            Some(r) => {
                if r.worst_stall_p99_us > worst_latency_us {
                    worst_latency_us = r.worst_stall_p99_us;
                }
                total_fault_events = total_fault_events
                    .saturating_add(r.total_alloc_failures)
                    .saturating_add(r.total_isr_overruns);
                ExecutiveDomainEntry::present(
                    ExecutiveDomain::PlatformHealth,
                    map_platform(r.overall),
                    r.platform_score_permille,
                    r.worst_monitor_tag,
                )
            }
            None => ExecutiveDomainEntry::absent(ExecutiveDomain::PlatformHealth),
        };

        let domains = [e_vision, e_media, e_runtime, e_platform];
        let mut active_domain_mask = 0u8;
        let (mut ready_count, mut degraded_count, mut blocked_count) = (0u8, 0u8, 0u8);
        let mut overall = ExecutiveVerdict::Ready;
        let mut score = 1_000u16;

        for entry in &domains {
            if !entry.present {
                continue;
            }
            active_domain_mask |= entry.domain.bit();
            match entry.verdict {
                ExecutiveVerdict::Ready => ready_count = ready_count.saturating_add(1),
                ExecutiveVerdict::Degraded => {
                    degraded_count = degraded_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.degraded_penalty_permille);
                    if overall < ExecutiveVerdict::Degraded {
                        overall = ExecutiveVerdict::Degraded;
                    }
                }
                ExecutiveVerdict::Blocked => {
                    blocked_count = blocked_count.saturating_add(1);
                    score = score.saturating_sub(self.cfg.blocked_penalty_permille);
                    overall = ExecutiveVerdict::Blocked;
                }
            }
        }

        let mut worst_domain_tag = [0u8; 8];
        let mut worst_sub_tag = [0u8; 8];
        if overall != ExecutiveVerdict::Ready {
            for entry in &domains {
                if entry.present && entry.verdict == overall {
                    worst_domain_tag = entry.domain.tag();
                    worst_sub_tag = entry.worst_sub_tag;
                    break;
                }
            }
        }

        NodeExecutiveReceipt {
            overall,
            active_domain_mask,
            ready_count,
            degraded_count,
            blocked_count,
            executive_score_permille: score,
            worst_domain_tag,
            worst_sub_tag,
            worst_latency_us,
            total_fault_events,
            domains,
        }
    }

    /// Composes and directly serializes `/v1/node/executive` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(
        &self,
        inputs: &NodeExecutiveInputs<'_>,
        out: &mut [u8],
    ) -> Result<usize, WebFrameError> {
        let receipt = self.compose(inputs);
        write_node_executive_receipt_json(&receipt, out)
    }
}

fn tag8_as_str(tag: &[u8; 8]) -> &str {
    let mut len = 0usize;
    while len < tag.len() && tag[len] != 0 {
        len += 1;
    }
    if len == 0 {
        return "none";
    }
    core::str::from_utf8(&tag[..len]).unwrap_or("none")
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: NodeExecutiveConfig) -> NodeExecutiveConfig {
    cfg.degraded_penalty_permille = clamp_pm(cfg.degraded_penalty_permille);
    cfg.blocked_penalty_permille = clamp_pm(cfg.blocked_penalty_permille);
    cfg
}

const fn map_vision(v: ComplianceVerdict) -> ExecutiveVerdict {
    match v {
        ComplianceVerdict::Pass => ExecutiveVerdict::Ready,
        ComplianceVerdict::Warn => ExecutiveVerdict::Degraded,
        ComplianceVerdict::Fail => ExecutiveVerdict::Blocked,
    }
}

const fn map_media(v: MediaVerdict) -> ExecutiveVerdict {
    match v {
        MediaVerdict::Nominal => ExecutiveVerdict::Ready,
        MediaVerdict::Degraded => ExecutiveVerdict::Degraded,
        MediaVerdict::Critical => ExecutiveVerdict::Blocked,
    }
}

const fn map_runtime(v: RuntimeAuditVerdict) -> ExecutiveVerdict {
    match v {
        RuntimeAuditVerdict::Clean => ExecutiveVerdict::Ready,
        RuntimeAuditVerdict::Degraded => ExecutiveVerdict::Degraded,
        RuntimeAuditVerdict::Faulted => ExecutiveVerdict::Blocked,
    }
}

const fn map_platform(v: PlatformHealthVerdict) -> ExecutiveVerdict {
    match v {
        PlatformHealthVerdict::Healthy => ExecutiveVerdict::Ready,
        PlatformHealthVerdict::Degraded => ExecutiveVerdict::Degraded,
        PlatformHealthVerdict::Critical => ExecutiveVerdict::Blocked,
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_domain_entry(
    w: &mut ByteWriter<'_>,
    e: &ExecutiveDomainEntry,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"present\":")?;
    w.bool_lit(e.present)?;
    w.bytes(b",\"verdict\":\"")?;
    w.bytes(e.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"score_permille\":")?;
    w.u32(u32::from(e.score_permille))?;
    w.bytes(b",\"worst_sub\":\"")?;
    w.bytes(e.worst_sub_str().as_bytes())?;
    w.bytes(b"\"}")
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`NodeExecutiveReceipt`] suitable for `/v1/node/executive` (strictly omitting any `min` keys).
pub fn write_node_executive_receipt_json(
    receipt: &NodeExecutiveReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_domain\":\"")?;
    w.bytes(receipt.worst_domain_str().as_bytes())?;
    w.bytes(b"\",\"worst_sub\":\"")?;
    w.bytes(receipt.worst_sub_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (
                b"\",\"active_domain_mask\":",
                u32::from(receipt.active_domain_mask),
            ),
            (b",\"ready_count\":", u32::from(receipt.ready_count)),
            (b",\"degraded_count\":", u32::from(receipt.degraded_count)),
            (b",\"blocked_count\":", u32::from(receipt.blocked_count)),
            (
                b",\"executive_score_permille\":",
                u32::from(receipt.executive_score_permille),
            ),
            (b",\"worst_latency_us\":", receipt.worst_latency_us),
            (b",\"total_fault_events\":", receipt.total_fault_events),
        ],
    )?;

    w.bytes(b",\"domains\":{")?;
    let keys: [&[u8]; NODE_EXECUTIVE_DOMAIN_COUNT] = [
        b"\"vision\":",
        b",\"media\":",
        b",\"runtime\":",
        b",\"platform\":",
    ];
    for (k, e) in keys.iter().zip(receipt.domains.iter()) {
        w.bytes(k)?;
        write_domain_entry(w, e)?;
    }
    w.bytes(b"}}")?;
    Ok(writer.len())
}
