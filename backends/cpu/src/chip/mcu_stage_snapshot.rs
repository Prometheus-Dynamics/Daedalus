//! Compact fixed-size CRC-32C binary MCU pipeline stage snapshot ([`McuStageSnapshot`], wire tag
//! `0x1B`, `184` B LE) for low-bandwidth binary streaming over UART / serial telemetry links.
//!
//! Strictly carries lossless 32-bit `AVG / P50 / P90 / P99 / MAX` microsecond timings (omitting
//! `min`) for the active compiled pipeline and up to 6 stages, protected by a Castagnoli CRC-32C
//! trailer (`super::nv_blob::crc32c`). Zero heap, zero float, zero `u64` division, zero
//! `core::fmt`.

use super::mcu_pipeline::{DEFAULT_MCU_PIPELINE_STAGES, McuStageKind, write_window_stats_json};
use super::mcu_pipeline_bank::{McuBankRunner, McuPipelineBank, PIPELINE_SLOT_NONE};
use super::mcu_pipeline_config::write_config_json;
use super::nv_blob::crc32c;
use super::stage_window_profiler::StageWindowStats;
use super::str_buf::StrBuf;
use super::web_frame::{ByteWriter, WebFrameError};
use super::wire::{Reader, SliceWriter, TAG_MCU_STAGE_SNAPSHOT, WIRE_VERSION, WireError, Write};

/// Maximum per-stage entries packed into [`McuStageSnapshot`].
pub const MAX_SNAPSHOT_STAGES: usize = DEFAULT_MCU_PIPELINE_STAGES;

/// Per-stage lossless microsecond quantile summary inside [`McuStageSnapshot`] (`24` B LE,
/// strictly `AVG / P50 / P90 / P99 / MAX`, omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuStageSnapshotEntry {
    pub kind: McuStageKind,
    pub flags: u8,
    pub avg_us: u32,
    pub p50_us: u32,
    pub p90_us: u32,
    pub p99_us: u32,
    pub max_us: u32,
}

impl McuStageSnapshotEntry {
    /// Stage is enabled in the compiled plan.
    pub const FLAG_ENABLED: u8 = 1 << 0;
    /// Stage window `max_us` exceeded its configured stage budget hint.
    pub const FLAG_OVER_BUDGET: u8 = 1 << 1;

    pub const EMPTY: Self = Self {
        kind: McuStageKind::Capture,
        flags: 0,
        avg_us: 0,
        p50_us: 0,
        p90_us: 0,
        p99_us: 0,
        max_us: 0,
    };

    #[inline]
    pub const fn is_enabled(&self) -> bool {
        (self.flags & Self::FLAG_ENABLED) != 0
    }

    #[inline]
    pub const fn is_over_budget(&self) -> bool {
        (self.flags & Self::FLAG_OVER_BUDGET) != 0
    }
}

/// Fixed-size CRC-32C protected binary MCU pipeline snapshot (`184` B LE, tag `0x1B`, 4-byte
/// aligned, strictly omitting `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuStageSnapshot {
    pub active_slot: u8,
    pub stage_count: u8,
    pub pipeline_id: u16,
    pub flags: u16,
    pub config_generation: u32,
    pub frame_seq: u32,
    pub frame_avg_us: u32,
    pub frame_p50_us: u32,
    pub frame_p90_us: u32,
    pub frame_p99_us: u32,
    pub frame_max_us: u32,
    pub stages: [McuStageSnapshotEntry; MAX_SNAPSHOT_STAGES],
}

impl Default for McuStageSnapshot {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl McuStageSnapshot {
    /// Fixed wire payload length before trailing CRC-32C (`36` B header + `6 * 24` B stages = `180` B).
    pub const PAYLOAD_LEN: usize = 36 + MAX_SNAPSHOT_STAGES * 24;
    /// Total fixed wire frame length including trailing 4-byte Castagnoli CRC-32C (`184` B LE).
    pub const WIRE_LEN: usize = Self::PAYLOAD_LEN + 4;

    /// Active pipeline is currently running (`active_slot != PIPELINE_SLOT_NONE` and `enabled`).
    pub const FLAG_RUNNING: u16 = 1 << 0;
    /// Frame `max_us` exceeded the active pipeline's configured `target_us`.
    pub const FLAG_OVERRUN: u16 = 1 << 1;

    pub const EMPTY: Self = Self {
        active_slot: PIPELINE_SLOT_NONE,
        stage_count: 0,
        pipeline_id: 0,
        flags: 0,
        config_generation: 0,
        frame_seq: 0,
        frame_avg_us: 0,
        frame_p50_us: 0,
        frame_p90_us: 0,
        frame_p99_us: 0,
        frame_max_us: 0,
        stages: [McuStageSnapshotEntry::EMPTY; MAX_SNAPSHOT_STAGES],
    };

    /// Captures a binary snapshot directly from the currently active slot of `runner` and `bank`
    /// with zero allocation.
    pub fn from_bank_runner<const N: usize, const STAGES: usize, const WINDOW: usize>(
        runner: &McuBankRunner<N, STAGES, WINDOW>,
        bank: &McuPipelineBank<N, STAGES>,
        frame_seq: u32,
    ) -> Self {
        let Some(slot_idx) = runner.applied_slot() else {
            return Self {
                frame_seq,
                ..Self::EMPTY
            };
        };
        let Some(slot) = bank.slot(slot_idx) else {
            return Self {
                frame_seq,
                ..Self::EMPTY
            };
        };
        let Some(prof) = runner.slot_profiler(slot_idx) else {
            return Self {
                frame_seq,
                ..Self::EMPTY
            };
        };
        let cfg = runner.slot_config(slot_idx).unwrap_or_default();
        let config_generation = runner.slot_config_generation(slot_idx).unwrap_or(0);
        let frame = prof.frame_stats();

        let mut flags: u16 = 0;
        if cfg.enabled {
            flags |= Self::FLAG_RUNNING;
        }
        if slot.plan.target_us > 0 && frame.max_us > slot.plan.target_us {
            flags |= Self::FLAG_OVERRUN;
        }

        let plan_stages = slot.plan.stages();
        let count = if plan_stages.len() > MAX_SNAPSHOT_STAGES {
            MAX_SNAPSHOT_STAGES
        } else {
            plan_stages.len()
        };
        let mut stages = [McuStageSnapshotEntry::EMPTY; MAX_SNAPSHOT_STAGES];
        let mut i = 0;
        while i < count {
            let desc = plan_stages[i];
            let st = prof.stage_stats(i).unwrap_or(StageWindowStats::EMPTY);
            let mut sflags: u8 = 0;
            if desc.enabled {
                sflags |= McuStageSnapshotEntry::FLAG_ENABLED;
            }
            if desc.budget_us > 0 && st.max_us > desc.budget_us {
                sflags |= McuStageSnapshotEntry::FLAG_OVER_BUDGET;
            }
            stages[i] = McuStageSnapshotEntry {
                kind: desc.kind,
                flags: sflags,
                avg_us: st.avg_us,
                p50_us: st.p50_us,
                p90_us: st.p90_us,
                p99_us: st.p99_us,
                max_us: st.max_us,
            };
            i += 1;
        }

        Self {
            active_slot: slot_idx as u8,
            stage_count: count as u8,
            pipeline_id: slot.id,
            flags,
            config_generation,
            frame_seq,
            frame_avg_us: frame.avg_us,
            frame_p50_us: frame.p50_us,
            frame_p90_us: frame.p90_us,
            frame_p99_us: frame.p99_us,
            frame_max_us: frame.max_us,
            stages,
        }
    }

    #[inline]
    pub const fn is_running(&self) -> bool {
        (self.flags & Self::FLAG_RUNNING) != 0
    }

    #[inline]
    pub const fn is_overrun(&self) -> bool {
        (self.flags & Self::FLAG_OVERRUN) != 0
    }

    /// Encodes this snapshot into `out` as a deterministic `184`-byte LE frame with trailing
    /// Castagnoli CRC-32C (`0x1B`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        if out.len() < Self::WIRE_LEN || usize::from(self.stage_count) > MAX_SNAPSHOT_STAGES {
            return Err(WireError);
        }
        let (payload, rest) = out.split_at_mut(Self::PAYLOAD_LEN);
        let mut w = SliceWriter::new(payload);
        w.put(&[
            TAG_MCU_STAGE_SNAPSHOT,
            WIRE_VERSION,
            self.active_slot,
            self.stage_count,
        ]);
        w.u16_le(self.pipeline_id);
        w.u16_le(self.flags);
        w.u32_le(self.config_generation);
        w.u32_le(self.frame_seq);
        w.u32_le(self.frame_avg_us);
        w.u32_le(self.frame_p50_us);
        w.u32_le(self.frame_p90_us);
        w.u32_le(self.frame_p99_us);
        w.u32_le(self.frame_max_us);
        let mut i = 0;
        while i < MAX_SNAPSHOT_STAGES {
            let e = self.stages[i];
            w.put(&[e.kind as u8, e.flags]);
            w.u16_le(0);
            w.u32_le(e.avg_us);
            w.u32_le(e.p50_us);
            w.u32_le(e.p90_us);
            w.u32_le(e.p99_us);
            w.u32_le(e.max_us);
            i += 1;
        }
        let written = w.finish()?;
        if written != Self::PAYLOAD_LEN {
            return Err(WireError);
        }
        let crc = crc32c(payload);
        let crc_bytes = crc.to_le_bytes();
        rest[0] = crc_bytes[0];
        rest[1] = crc_bytes[1];
        rest[2] = crc_bytes[2];
        rest[3] = crc_bytes[3];
        Ok(Self::WIRE_LEN)
    }

    /// Decodes and CRC-32C verifies a `184`-byte LE `0x1B` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        if frame.len() != Self::WIRE_LEN {
            return Err(WireError);
        }
        let expected_crc = crc32c(&frame[..Self::PAYLOAD_LEN]);
        let actual_crc = u32::from_le_bytes([
            frame[Self::PAYLOAD_LEN],
            frame[Self::PAYLOAD_LEN + 1],
            frame[Self::PAYLOAD_LEN + 2],
            frame[Self::PAYLOAD_LEN + 3],
        ]);
        if expected_crc != actual_crc {
            return Err(WireError);
        }

        let mut r = Reader::new(&frame[..Self::PAYLOAD_LEN]);
        let tag = r.u8()?;
        let version = r.u8()?;
        let active_slot = r.u8()?;
        let stage_count = r.u8()?;
        if tag != TAG_MCU_STAGE_SNAPSHOT
            || version != WIRE_VERSION
            || usize::from(stage_count) > MAX_SNAPSHOT_STAGES
        {
            return Err(WireError);
        }
        let pipeline_id = r.u16_le()?;
        let flags = r.u16_le()?;
        let config_generation = r.u32_le()?;
        let frame_seq = r.u32_le()?;
        let frame_avg_us = r.u32_le()?;
        let frame_p50_us = r.u32_le()?;
        let frame_p90_us = r.u32_le()?;
        let frame_p99_us = r.u32_le()?;
        let frame_max_us = r.u32_le()?;

        let mut stages = [McuStageSnapshotEntry::EMPTY; MAX_SNAPSHOT_STAGES];
        let mut i = 0;
        while i < MAX_SNAPSHOT_STAGES {
            let kind = McuStageKind::from_u8(r.u8()?).ok_or(WireError)?;
            let sflags = r.u8()?;
            let reserved = r.u16_le()?;
            if reserved != 0 {
                return Err(WireError);
            }
            stages[i] = McuStageSnapshotEntry {
                kind,
                flags: sflags,
                avg_us: r.u32_le()?,
                p50_us: r.u32_le()?,
                p90_us: r.u32_le()?,
                p99_us: r.u32_le()?,
                max_us: r.u32_le()?,
            };
            i += 1;
        }
        r.finish()?;
        Ok(Self {
            active_slot,
            stage_count,
            pipeline_id,
            flags,
            config_generation,
            frame_seq,
            frame_avg_us,
            frame_p50_us,
            frame_p90_us,
            frame_p99_us,
            frame_max_us,
            stages,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float summary into `out`, e.g.
    /// `"SNAP#0 G1 #42 AVG:13.2 P99:14.8 MAX:15.2ms"`.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.active_slot == PIPELINE_SLOT_NONE {
            return out.push_str("SNAP:IDLE");
        }
        let mut ok = out.push_str("SNAP#");
        ok &= out.push_u32(u32::from(self.pipeline_id));
        ok &= out.push_str(" G");
        ok &= out.push_u32(self.config_generation);
        ok &= out.push_str(" #");
        ok &= out.push_u32(self.frame_seq);
        ok &= out.push_str(" AVG:");
        ok &= out.push_ms_tenths(self.frame_avg_us);
        ok &= out.push_str(" P99:");
        ok &= out.push_ms_tenths(self.frame_p99_us);
        ok &= out.push_str(" MAX:");
        ok &= out.push_ms_tenths(self.frame_max_us);
        ok &= out.push_str("ms");
        if self.is_overrun() {
            ok &= out.push_str(" OVR!");
        }
        ok
    }
}

pub(super) fn write_pipelines_json_no_std<
    const N: usize,
    const STAGES: usize,
    const WINDOW: usize,
>(
    runner: &McuBankRunner<N, STAGES, WINDOW>,
    bank: &McuPipelineBank<N, STAGES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"active_id\":")?;
    match runner.applied_slot() {
        Some(idx) => {
            if let Some(slot) = bank.slot(idx) {
                w.u32(u32::from(slot.id))?;
            } else {
                w.bytes(b"null")?;
            }
        }
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"switch_generation\":")?;
    w.u32(runner.applied_switch_generation())?;
    w.bytes(b",\"switch_count\":")?;
    w.u32(runner.switch_count())?;
    w.bytes(b",\"frames_executed\":")?;
    w.u32(runner.frames_executed())?;
    w.bytes(b",\"frames_idle\":")?;
    w.u32(runner.frames_idle())?;
    w.bytes(b",\"pipelines\":[")?;

    let mut i = 0;
    while i < N {
        if i > 0 {
            w.byte(b',')?;
        }
        let slot = &bank.slots()[i];
        let (live_gen, live_cfg) = slot.config.load();
        let is_active = runner.applied_slot() == Some(i);
        let running = is_active && live_cfg.enabled;
        let prof = runner.slot_profiler(i);
        w.bytes(b"{\"id\":")?;
        w.u32(u32::from(slot.id))?;
        w.bytes(b",\"slug\":\"")?;
        w.bytes(slot.slug.as_bytes())?;
        w.bytes(b"\",\"label\":\"")?;
        w.bytes(slot.label.as_bytes())?;
        w.bytes(b"\",\"template\":\"")?;
        w.bytes(slot.template.as_bytes())?;
        w.bytes(b"\",\"active\":")?;
        w.bool_lit(is_active)?;
        w.bytes(b",\"running\":")?;
        w.bool_lit(running)?;
        w.bytes(b",\"target_us\":")?;
        w.u32(slot.plan.target_us)?;
        w.bytes(b",\"generation\":")?;
        w.u32(live_gen)?;
        w.bytes(b",\"config\":")?;
        write_config_json(&mut w, &live_cfg)?;
        w.bytes(b",\"frame_latency_us\":")?;
        let frame_stats = match prof {
            Some(p) => p.frame_stats(),
            None => StageWindowStats::EMPTY,
        };
        write_window_stats_json(&mut w, &frame_stats)?;
        w.bytes(b",\"stages\":[")?;
        let stages = slot.plan.stages();
        let mut s = 0;
        while s < stages.len() {
            if s > 0 {
                w.byte(b',')?;
            }
            let st = match prof {
                Some(p) => p.stage_stats(s).unwrap_or(StageWindowStats::EMPTY),
                None => StageWindowStats::EMPTY,
            };
            w.bytes(b"{\"name\":\"")?;
            w.bytes(stages[s].kind.display_name().as_bytes())?;
            w.bytes(b"\",\"tag\":\"")?;
            w.bytes(stages[s].kind.short_name().as_bytes())?;
            w.bytes(b"\",\"enabled\":")?;
            w.bool_lit(stages[s].enabled)?;
            w.bytes(b",\"latency_us\":")?;
            write_window_stats_json(&mut w, &st)?;
            w.byte(b'}')?;
            s += 1;
        }
        w.bytes(b"]}")?;
        i += 1;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}

/// Serializes the `GET /v1/pipelines/templates` JSON response for `bank` directly into `out` with
/// zero heap, zero `core::fmt`, and zero floats.
pub fn write_pipeline_templates_json_no_std<const N: usize, const STAGES: usize>(
    bank: &McuPipelineBank<N, STAGES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut w = ByteWriter::new(out);
    w.bytes(b"{\"templates\":[")?;
    let mut i = 0;
    while i < N {
        if i > 0 {
            w.byte(b',')?;
        }
        let slot = &bank.slots()[i];
        w.bytes(b"{\"id\":")?;
        w.u32(u32::from(slot.id))?;
        w.bytes(b",\"slug\":\"")?;
        w.bytes(slot.slug.as_bytes())?;
        w.bytes(b"\",\"label\":\"")?;
        w.bytes(slot.label.as_bytes())?;
        w.bytes(b"\",\"template\":\"")?;
        w.bytes(slot.template.as_bytes())?;
        w.bytes(b"\",\"target_us\":")?;
        w.u32(slot.plan.target_us)?;
        w.bytes(b",\"stages\":[")?;
        let stages = slot.plan.stages();
        let mut s = 0;
        while s < stages.len() {
            if s > 0 {
                w.byte(b',')?;
            }
            w.byte(b'"')?;
            w.bytes(stages[s].kind.display_name().as_bytes())?;
            w.byte(b'"')?;
            s += 1;
        }
        w.bytes(b"],\"default_config\":")?;
        write_config_json(&mut w, &slot.default_config)?;
        w.byte(b'}')?;
        i += 1;
    }
    w.bytes(b"]}")?;
    Ok(w.len())
}
