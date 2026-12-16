//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! unified vision compliance receipt composer ([`McuVisionComplianceReceipt`],
//! [`VisionComplianceReceipt`]).
//!
//! Composes optional borrowed snapshots from up to 6 vision quality & timing monitors
//! (`pose_stability`, `coplanar_consensus`, `latency_guard`, `frame_pacer`, `ae_budget`,
//! `multicam_sync`) via [`VisionComplianceInputs`] into a single deterministic
//! [`VisionComplianceReceipt`]: maps each present check to [`ComplianceVerdict`] (`Pass | Warn |
//! Fail`), computes `pass_count`, `warn_count`, `fail_count`, `active_check_mask: u8` (`0x3F`
//! when all 6 are supplied), integer `vision_score_permille` (`0..=1000`), and `worst_check_tag:
//! [u8; 8]`, and exports compact single-call `/v1/vision/compliance` JSON via
//! [`write_vision_compliance_json`] (strictly omitting any `min` keys).

use super::mcu_ae_budget::{AeBudgetSnapshot, AeBudgetState};
use super::mcu_coplanar_consensus::{CoplanarConsensusHealth, CoplanarConsensusSnapshot};
use super::mcu_frame_pacer::{FramePacerSnapshot, FramePacingHealth};
use super::mcu_latency_guard::{LatencyGuardSnapshot, LatencySlaVerdict};
use super::mcu_multicam_sync::{MultiCamSyncHealth, MultiCamSyncSnapshot};
use super::mcu_pose_stability::{PoseStabilityHealth, PoseStabilitySnapshot};
use super::web_frame::{ByteWriter, WebFrameError};

/// Total number of compliance checks supported by [`McuVisionComplianceReceipt`] (`6`).
pub const VISION_COMPLIANCE_CHECK_COUNT: usize = 6;
/// Default `vision_score_permille` penalty per [`ComplianceVerdict::Warn`] check (`125`).
pub const DEFAULT_COMPLIANCE_WARN_PENALTY: u16 = 125;
/// Default `vision_score_permille` penalty per [`ComplianceVerdict::Fail`] check (`350`).
pub const DEFAULT_COMPLIANCE_FAIL_PENALTY: u16 = 350;

/// Canonical vision compliance check identifier and bit position inside `active_check_mask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ComplianceCheck {
    PoseStability = 0,
    CoplanarConsensus = 1,
    LatencyGuard = 2,
    FramePacer = 3,
    AeBudget = 4,
    MultiCamSync = 5,
}

impl ComplianceCheck {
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
            Self::PoseStability => "pose",
            Self::CoplanarConsensus => "coplanar",
            Self::LatencyGuard => "latency",
            Self::FramePacer => "pacer",
            Self::AeBudget => "ae",
            Self::MultiCamSync => "sync",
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

/// Unified three-level compliance verdict mapped across all vision & timing checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum ComplianceVerdict {
    #[default]
    Pass = 0,
    Warn = 1,
    Fail = 2,
}

impl ComplianceVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

/// Scoring penalty configuration for [`McuVisionComplianceReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionComplianceConfig {
    /// Permille deducted from `1000` per check at [`ComplianceVerdict::Warn`].
    pub warn_penalty_permille: u16,
    /// Permille deducted from `1000` per check at [`ComplianceVerdict::Fail`].
    pub fail_penalty_permille: u16,
}

impl Default for VisionComplianceConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl VisionComplianceConfig {
    pub const fn new() -> Self {
        Self {
            warn_penalty_permille: DEFAULT_COMPLIANCE_WARN_PENALTY,
            fail_penalty_permille: DEFAULT_COMPLIANCE_FAIL_PENALTY,
        }
    }
}

/// Lightweight borrowed collection of optional vision compliance snapshots.
///
/// Any field may be `None` so single-camera or constrained nodes only pass the monitors they run.
#[derive(Clone, Copy, Debug, Default)]
pub struct VisionComplianceInputs<'a> {
    pub pose_stability: Option<&'a PoseStabilitySnapshot>,
    pub coplanar_consensus: Option<&'a CoplanarConsensusSnapshot>,
    pub latency_guard: Option<&'a LatencyGuardSnapshot>,
    pub frame_pacer: Option<&'a FramePacerSnapshot>,
    pub ae_budget: Option<&'a AeBudgetSnapshot>,
    pub multicam_sync: Option<&'a MultiCamSyncSnapshot>,
}

/// Per-check evaluated entry inside [`VisionComplianceReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComplianceCheckEntry {
    pub present: bool,
    pub check: ComplianceCheck,
    pub verdict: ComplianceVerdict,
    /// Compact primary diagnostic metric for triage (e.g. compliance/sync/on-time permille,
    /// exposure microseconds, or flip/jump event count).
    pub detail: u32,
}

impl ComplianceCheckEntry {
    const fn absent(check: ComplianceCheck) -> Self {
        Self {
            present: false,
            check,
            verdict: ComplianceVerdict::Pass,
            detail: 0,
        }
    }

    const fn present(check: ComplianceCheck, verdict: ComplianceVerdict, detail: u32) -> Self {
        Self {
            present: true,
            check,
            verdict,
            detail,
        }
    }
}

/// Evaluated deterministic multi-monitor vision compliance receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisionComplianceReceipt {
    pub overall: ComplianceVerdict,
    pub vision_score_permille: u16,
    pub active_count: u8,
    pub pass_count: u8,
    pub warn_count: u8,
    pub fail_count: u8,
    pub active_check_mask: u8,
    pub worst_check: Option<ComplianceCheck>,
    pub worst_check_tag: [u8; 8],
    pub checks: [ComplianceCheckEntry; VISION_COMPLIANCE_CHECK_COUNT],
}

impl VisionComplianceReceipt {
    /// Returns the evaluated [`ComplianceCheckEntry`] for `check` if it was supplied.
    #[inline]
    pub const fn get(&self, check: ComplianceCheck) -> Option<&ComplianceCheckEntry> {
        let e = &self.checks[check.index()];
        if e.present { Some(e) } else { None }
    }

    /// Serializes this receipt into compact `/v1/vision/compliance` JSON without `core::fmt`.
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_vision_compliance_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` composer evaluating optional vision & timing monitor snapshots into a
/// deterministic [`VisionComplianceReceipt`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McuVisionComplianceReceipt {
    cfg: VisionComplianceConfig,
}

impl McuVisionComplianceReceipt {
    pub const fn new(cfg: VisionComplianceConfig) -> Self {
        Self { cfg }
    }

    #[inline]
    pub const fn config(&self) -> &VisionComplianceConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: VisionComplianceConfig) {
        self.cfg = cfg;
    }

    /// Evaluates all supplied optional monitors into a deterministic [`VisionComplianceReceipt`].
    pub fn evaluate(&self, inputs: &VisionComplianceInputs<'_>) -> VisionComplianceReceipt {
        let mut checks = [
            ComplianceCheckEntry::absent(ComplianceCheck::PoseStability),
            ComplianceCheckEntry::absent(ComplianceCheck::CoplanarConsensus),
            ComplianceCheckEntry::absent(ComplianceCheck::LatencyGuard),
            ComplianceCheckEntry::absent(ComplianceCheck::FramePacer),
            ComplianceCheckEntry::absent(ComplianceCheck::AeBudget),
            ComplianceCheckEntry::absent(ComplianceCheck::MultiCamSync),
        ];

        if let Some(p) = inputs.pose_stability {
            let (v, d) = eval_pose_stability(p);
            checks[ComplianceCheck::PoseStability.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::PoseStability, v, d);
        }
        if let Some(c) = inputs.coplanar_consensus {
            let (v, d) = eval_coplanar_consensus(c);
            checks[ComplianceCheck::CoplanarConsensus.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::CoplanarConsensus, v, d);
        }
        if let Some(g) = inputs.latency_guard {
            let (v, d) = eval_latency_guard(g);
            checks[ComplianceCheck::LatencyGuard.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::LatencyGuard, v, d);
        }
        if let Some(fp) = inputs.frame_pacer {
            let (v, d) = eval_frame_pacer(fp);
            checks[ComplianceCheck::FramePacer.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::FramePacer, v, d);
        }
        if let Some(ae) = inputs.ae_budget {
            let (v, d) = eval_ae_budget(ae);
            checks[ComplianceCheck::AeBudget.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::AeBudget, v, d);
        }
        if let Some(mc) = inputs.multicam_sync {
            let (v, d) = eval_multicam_sync(mc);
            checks[ComplianceCheck::MultiCamSync.index()] =
                ComplianceCheckEntry::present(ComplianceCheck::MultiCamSync, v, d);
        }

        let mut overall = ComplianceVerdict::Pass;
        let mut active_count = 0u8;
        let mut pass_count = 0u8;
        let mut warn_count = 0u8;
        let mut fail_count = 0u8;
        let mut active_mask = 0u8;
        let mut worst_check: Option<ComplianceCheck> = None;
        let mut penalty = 0u16;

        for e in &checks {
            if !e.present {
                continue;
            }
            active_count = active_count.saturating_add(1);
            active_mask |= e.check.bit();
            match e.verdict {
                ComplianceVerdict::Pass => pass_count = pass_count.saturating_add(1),
                ComplianceVerdict::Warn => {
                    warn_count = warn_count.saturating_add(1);
                    penalty = penalty.saturating_add(self.cfg.warn_penalty_permille);
                }
                ComplianceVerdict::Fail => {
                    fail_count = fail_count.saturating_add(1);
                    penalty = penalty.saturating_add(self.cfg.fail_penalty_permille);
                }
            }
            if e.verdict > overall {
                overall = e.verdict;
                worst_check = Some(e.check);
            }
        }

        let worst_check_tag = match worst_check {
            Some(c) => c.tag(),
            None => [0; 8],
        };

        VisionComplianceReceipt {
            overall,
            vision_score_permille: 1_000u16.saturating_sub(penalty),
            active_count,
            pass_count,
            warn_count,
            fail_count,
            active_check_mask: active_mask,
            worst_check,
            worst_check_tag,
            checks,
        }
    }

    /// Evaluates `inputs` and writes compact `/v1/vision/compliance` JSON directly into `out`.
    pub fn evaluate_and_write_json(
        &self,
        inputs: &VisionComplianceInputs<'_>,
        out: &mut [u8],
    ) -> Result<(VisionComplianceReceipt, usize), WebFrameError> {
        let receipt = self.evaluate(inputs);
        let written = write_vision_compliance_json(&receipt, out)?;
        Ok((receipt, written))
    }
}

const fn eval_pose_stability(p: &PoseStabilitySnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match p.health {
        PoseStabilityHealth::Locked => ComplianceVerdict::Pass,
        PoseStabilityHealth::Jittery => ComplianceVerdict::Warn,
        PoseStabilityHealth::Flipping | PoseStabilityHealth::Unstable => ComplianceVerdict::Fail,
    };
    let events = p
        .window
        .pose_flips
        .saturating_add(p.window.translation_jumps);
    let detail = if events > 0 { events } else { p.jitter_mpx.p99 };
    (verdict, detail)
}

const fn eval_coplanar_consensus(c: &CoplanarConsensusSnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match c.health {
        CoplanarConsensusHealth::Locked => ComplianceVerdict::Pass,
        CoplanarConsensusHealth::Partial | CoplanarConsensusHealth::NoBoard => {
            ComplianceVerdict::Warn
        }
        CoplanarConsensusHealth::Fragmented => ComplianceVerdict::Fail,
    };
    (verdict, c.consensus_permille as u32)
}

const fn eval_latency_guard(g: &LatencyGuardSnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match g.verdict {
        LatencySlaVerdict::Compliant => ComplianceVerdict::Pass,
        LatencySlaVerdict::MarginTight => ComplianceVerdict::Warn,
        LatencySlaVerdict::Breached | LatencySlaVerdict::ChronicBreach => ComplianceVerdict::Fail,
    };
    (verdict, g.compliance_permille as u32)
}

const fn eval_frame_pacer(fp: &FramePacerSnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match fp.pacing_verdict {
        FramePacingHealth::Locked => ComplianceVerdict::Pass,
        FramePacingHealth::Jittery | FramePacingHealth::Slipping => ComplianceVerdict::Warn,
        FramePacingHealth::Stalled => ComplianceVerdict::Fail,
    };
    (verdict, fp.on_time_permille as u32)
}

const fn eval_ae_budget(ae: &AeBudgetSnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match ae.state {
        AeBudgetState::Locked | AeBudgetState::Converging => ComplianceVerdict::Pass,
        AeBudgetState::GainLimited | AeBudgetState::DisplayBoosted => ComplianceVerdict::Warn,
        AeBudgetState::ClipBackoff | AeBudgetState::SaturatedDark => ComplianceVerdict::Fail,
    };
    (verdict, ae.command.exposure_us)
}

const fn eval_multicam_sync(mc: &MultiCamSyncSnapshot) -> (ComplianceVerdict, u32) {
    let verdict = match mc.health {
        MultiCamSyncHealth::Locked => ComplianceVerdict::Pass,
        MultiCamSyncHealth::Drifting => ComplianceVerdict::Warn,
        MultiCamSyncHealth::Skewed | MultiCamSyncHealth::Desynced => ComplianceVerdict::Fail,
    };
    (verdict, mc.sync_permille as u32)
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn write_tag(w: &mut ByteWriter<'_>, tag: &[u8; 8]) -> Result<(), WebFrameError> {
    for &b in tag {
        if b == 0 {
            break;
        }
        w.byte(b)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`VisionComplianceReceipt`] suitable for `/v1/vision/compliance` (strictly omitting any `min`
/// keys).
pub fn write_vision_compliance_json(
    receipt: &VisionComplianceReceipt,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"overall\":\"")?;
    w.bytes(receipt.overall.as_str().as_bytes())?;
    let top: [(&[u8], u32); 6] = [
        (
            b"\",\"vision_score_permille\":",
            u32::from(receipt.vision_score_permille),
        ),
        (b",\"active_count\":", u32::from(receipt.active_count)),
        (b",\"pass_count\":", u32::from(receipt.pass_count)),
        (b",\"warn_count\":", u32::from(receipt.warn_count)),
        (b",\"fail_count\":", u32::from(receipt.fail_count)),
        (
            b",\"active_check_mask\":",
            u32::from(receipt.active_check_mask),
        ),
    ];
    for (k, v) in top {
        kv_u32(w, k, v)?;
    }

    w.bytes(b",\"worst_check\":\"")?;
    write_tag(w, &receipt.worst_check_tag)?;
    w.bytes(b"\",\"checks\":[")?;

    let mut first = true;
    for e in &receipt.checks {
        if !e.present {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        kv_u32(w, b"{\"id\":", e.check.index() as u32)?;
        w.bytes(b",\"name\":\"")?;
        w.bytes(e.check.as_str().as_bytes())?;
        w.bytes(b"\",\"verdict\":\"")?;
        w.bytes(e.verdict.as_str().as_bytes())?;
        kv_u32(w, b"\",\"detail\":", e.detail)?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
