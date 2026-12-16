//! Wire types, CRC-32C binary encoding (`TAG_MCU_FAULT_EVENT = 0x1C`), and zero-`core::fmt`
//! `FAULT:` ASCII line formatting for [`super::McuFaultWatchdog`].

use super::mcu_pipeline::{McuStageKind, StageExecError};
use super::mcu_pipeline_bank::McuStageBus;
use super::nv_blob::crc32c;
use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_MCU_FAULT_EVENT, WIRE_VERSION, WireError, Write};

/// Bitmask flag: capture stage exceeded `capture_timeout_us`.
pub const FAULT_BIT_CSI_TIMEOUT: u8 = 1 << 0;
/// Bitmask flag: ISP reported a non-zero hardware error mask.
pub const FAULT_BIT_ISP_ERROR: u8 = 1 << 1;
/// Bitmask flag: frame luma was flat (`min_luma == max_luma` or variance at/below threshold).
pub const FAULT_BIT_BLANK_FRAME: u8 = 1 << 2;
/// Bitmask flag: DMA ring reported one or more underruns.
pub const FAULT_BIT_DMA_UNDERRUN: u8 = 1 << 3;
/// Bitmask flag: image sensor driver reported a non-zero error code.
pub const FAULT_BIT_SENSOR_ERROR: u8 = 1 << 4;
/// Bitmask covering all defined fault bits (`0x1F`).
pub const FAULT_MASK_ALL: u8 = 0x1F;
/// Wire sentinel indicating no pipeline ID (`u16::MAX`, since `0` is a valid pipeline ID).
pub const PIPELINE_ID_NONE: u16 = u16::MAX;

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// Canonical camera/pipeline fault categories emitted in binary events, `FAULT:` lines, and JSON.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum McuCameraFault {
    #[default]
    None = 0,
    CsiTimeout = 1,
    IspError = 2,
    BlankFrame = 3,
    DmaUnderrun = 4,
    SensorError = 5,
}

impl McuCameraFault {
    /// Decodes a wire discriminant into a [`McuCameraFault`].
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::None),
            1 => Some(Self::CsiTimeout),
            2 => Some(Self::IspError),
            3 => Some(Self::BlankFrame),
            4 => Some(Self::DmaUnderrun),
            5 => Some(Self::SensorError),
            _ => None,
        }
    }

    /// Selects the highest-priority primary fault from a fault bitmask.
    #[inline]
    pub const fn from_mask(mask: u8) -> Self {
        if (mask & FAULT_BIT_CSI_TIMEOUT) != 0 {
            Self::CsiTimeout
        } else if (mask & FAULT_BIT_DMA_UNDERRUN) != 0 {
            Self::DmaUnderrun
        } else if (mask & FAULT_BIT_SENSOR_ERROR) != 0 {
            Self::SensorError
        } else if (mask & FAULT_BIT_ISP_ERROR) != 0 {
            Self::IspError
        } else if (mask & FAULT_BIT_BLANK_FRAME) != 0 {
            Self::BlankFrame
        } else {
            Self::None
        }
    }

    /// Returns the bitmask bit associated with this fault (`0` for [`Self::None`]).
    #[inline]
    pub const fn mask_bit(self) -> u8 {
        match self {
            Self::None => 0,
            Self::CsiTimeout => FAULT_BIT_CSI_TIMEOUT,
            Self::IspError => FAULT_BIT_ISP_ERROR,
            Self::BlankFrame => FAULT_BIT_BLANK_FRAME,
            Self::DmaUnderrun => FAULT_BIT_DMA_UNDERRUN,
            Self::SensorError => FAULT_BIT_SENSOR_ERROR,
        }
    }

    /// Canonical lowercase snake_case fault name used in `FAULT:` lines and JSON.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CsiTimeout => "csi_timeout",
            Self::IspError => "isp_error",
            Self::BlankFrame => "blank_frame",
            Self::DmaUnderrun => "dma_underrun",
            Self::SensorError => "sensor_error",
        }
    }
}

/// Current operating state of [`super::McuFaultWatchdog`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum McuWatchdogState {
    /// No active fault streak; pipeline running normally.
    #[default]
    Healthy = 0,
    /// One or more faults seen, still below `consecutive_fault_limit`.
    Degraded = 1,
    /// Reached `consecutive_fault_limit` with no safe fallback switch active.
    Tripped = 2,
    /// Switched to the configured opt-in safe profile slot awaiting hysteresis recovery.
    FallbackActive = 3,
}

impl McuWatchdogState {
    /// Decodes a wire byte into [`McuWatchdogState`].
    #[inline]
    pub const fn from_u8(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Healthy),
            1 => Some(Self::Degraded),
            2 => Some(Self::Tripped),
            3 => Some(Self::FallbackActive),
            _ => None,
        }
    }

    /// Canonical lowercase state string for `FAULT:` lines and JSON.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Tripped => "tripped",
            Self::FallbackActive => "fallback_active",
        }
    }
}

/// Monotonic per-fault-category counters maintained by [`super::McuFaultWatchdog`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFaultCounts {
    pub csi_timeout: u32,
    pub isp_error: u32,
    pub blank_frame: u32,
    pub dma_underrun: u32,
    pub sensor_error: u32,
}

impl McuFaultCounts {
    pub const ZERO: Self = Self {
        csi_timeout: 0,
        isp_error: 0,
        blank_frame: 0,
        dma_underrun: 0,
        sensor_error: 0,
    };

    #[inline]
    pub(super) fn record_mask(&mut self, mask: u8) {
        if (mask & FAULT_BIT_CSI_TIMEOUT) != 0 {
            self.csi_timeout = self.csi_timeout.saturating_add(1);
        }
        if (mask & FAULT_BIT_ISP_ERROR) != 0 {
            self.isp_error = self.isp_error.saturating_add(1);
        }
        if (mask & FAULT_BIT_BLANK_FRAME) != 0 {
            self.blank_frame = self.blank_frame.saturating_add(1);
        }
        if (mask & FAULT_BIT_DMA_UNDERRUN) != 0 {
            self.dma_underrun = self.dma_underrun.saturating_add(1);
        }
        if (mask & FAULT_BIT_SENSOR_ERROR) != 0 {
            self.sensor_error = self.sensor_error.saturating_add(1);
        }
    }
}

/// Compact `48`-byte little-endian binary fault/recovery event (`TAG_MCU_FAULT_EVENT = 0x1C`)
/// protected by trailing Castagnoli CRC-32C.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFaultEvent {
    pub primary_fault: McuCameraFault,
    pub fault_mask: u8,
    pub watchdog_state: McuWatchdogState,
    pub active_slot: u8,
    pub pipeline_id: u16,
    pub frame_seq: u32,
    pub capture_elapsed_us: u32,
    pub isp_error_mask: u32,
    pub min_luma: u8,
    pub max_luma: u8,
    pub luma_variance: u16,
    pub dma_underrun_count: u16,
    pub sensor_error_code: u16,
    pub consecutive_faults: u16,
    pub consecutive_healthy: u16,
    pub total_faults: u32,
    pub backoff_us: u32,
    pub fallback_pipeline_id: u16,
    pub flags: u16,
}

impl McuFaultEvent {
    /// Payload length before trailing 4-byte CRC-32C.
    pub const PAYLOAD_LEN: usize = 44;
    /// Fixed wire frame size in bytes (`44` payload + `4` CRC-32C = `48` B LE).
    pub const WIRE_LEN: usize = 48;

    /// Flag: safe fallback profile is active on the pipeline bank.
    pub const FLAG_FALLBACK_ACTIVE: u16 = 1 << 0;
    /// Flag: this event triggered the switch into safe fallback.
    pub const FLAG_FALLBACK_TRIGGERED: u16 = 1 << 1;
    /// Flag: this event marks hysteresis recovery back to healthy/primary.
    pub const FLAG_RECOVERED: u16 = 1 << 2;
    /// Flag: originating frame ended with a hard stage execution error.
    pub const FLAG_STAGE_EXEC_ERR: u16 = 1 << 3;

    /// Encodes this event into `out` as a deterministic `48`-byte LE `0x1C` frame with CRC-32C.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        if out.len() < Self::WIRE_LEN {
            return Err(WireError);
        }
        let (payload, rest) = out.split_at_mut(Self::PAYLOAD_LEN);
        let mut w = SliceWriter::new(payload);
        w.put(&[
            TAG_MCU_FAULT_EVENT,
            WIRE_VERSION,
            self.primary_fault as u8,
            self.fault_mask & FAULT_MASK_ALL,
            self.watchdog_state as u8,
            self.active_slot,
        ]);
        w.u16_le(self.pipeline_id);
        w.u32_le(self.frame_seq);
        w.u32_le(self.capture_elapsed_us);
        w.u32_le(self.isp_error_mask);
        w.put(&[self.min_luma, self.max_luma]);
        w.u16_le(self.luma_variance);
        w.u16_le(self.dma_underrun_count);
        w.u16_le(self.sensor_error_code);
        w.u16_le(self.consecutive_faults);
        w.u16_le(self.consecutive_healthy);
        w.u32_le(self.total_faults);
        w.u32_le(self.backoff_us);
        w.u16_le(self.fallback_pipeline_id);
        w.u16_le(self.flags);
        let written = w.finish()?;
        if written != Self::PAYLOAD_LEN {
            return Err(WireError);
        }
        let crc = crc32c(payload).to_le_bytes();
        rest[0] = crc[0];
        rest[1] = crc[1];
        rest[2] = crc[2];
        rest[3] = crc[3];
        Ok(Self::WIRE_LEN)
    }

    /// Decodes and CRC-32C verifies a `48`-byte LE `0x1C` frame produced by [`Self::encode`].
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
        if tag != TAG_MCU_FAULT_EVENT || version != WIRE_VERSION {
            return Err(WireError);
        }
        let primary_fault = McuCameraFault::from_u8(r.u8()?).ok_or(WireError)?;
        let fault_mask = r.u8()?;
        if (fault_mask & !FAULT_MASK_ALL) != 0 {
            return Err(WireError);
        }
        let watchdog_state = McuWatchdogState::from_u8(r.u8()?).ok_or(WireError)?;
        let active_slot = r.u8()?;
        let pipeline_id = r.u16_le()?;
        let frame_seq = r.u32_le()?;
        let capture_elapsed_us = r.u32_le()?;
        let isp_error_mask = r.u32_le()?;
        let min_luma = r.u8()?;
        let max_luma = r.u8()?;
        let luma_variance = r.u16_le()?;
        let dma_underrun_count = r.u16_le()?;
        let sensor_error_code = r.u16_le()?;
        let consecutive_faults = r.u16_le()?;
        let consecutive_healthy = r.u16_le()?;
        let total_faults = r.u32_le()?;
        let backoff_us = r.u32_le()?;
        let fallback_pipeline_id = r.u16_le()?;
        let flags = r.u16_le()?;
        if !r.rest().is_empty() {
            return Err(WireError);
        }
        Ok(Self {
            primary_fault,
            fault_mask,
            watchdog_state,
            active_slot,
            pipeline_id,
            frame_seq,
            capture_elapsed_us,
            isp_error_mask,
            min_luma,
            max_luma,
            luma_variance,
            dma_underrun_count,
            sensor_error_code,
            consecutive_faults,
            consecutive_healthy,
            total_faults,
            backoff_us,
            fallback_pipeline_id,
            flags,
        })
    }

    /// Formats a deterministic single-line `FAULT:` ASCII record for serial monitors without
    /// pulling `core::fmt`. Returns `true` if the full line fit in `out`.
    pub fn format_fault_line<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str("FAULT: kind=");
        ok &= out.push_str(self.primary_fault.as_str());
        ok &= out.push_str(" mask=0x");
        ok &= push_hex_u8(out, self.fault_mask);
        ok &= out.push_str(" state=");
        ok &= out.push_str(self.watchdog_state.as_str());
        ok &= out.push_str(" pipe=");
        ok &= out.push_u32(u32::from(self.pipeline_id));
        ok &= out.push_str(" seq=");
        ok &= out.push_u32(self.frame_seq);
        ok &= out.push_str(" cap_us=");
        ok &= out.push_u32(self.capture_elapsed_us);
        ok &= out.push_str(" isp=0x");
        ok &= out.push_hex_u16((self.isp_error_mask >> 16) as u16);
        ok &= out.push_hex_u16(self.isp_error_mask as u16);
        ok &= out.push_str(" luma=");
        ok &= out.push_u32(u32::from(self.min_luma));
        ok &= out.push_str("..");
        ok &= out.push_u32(u32::from(self.max_luma));
        ok &= out.push_str(" var=");
        ok &= out.push_u32(u32::from(self.luma_variance));
        ok &= out.push_str(" dma=");
        ok &= out.push_u32(u32::from(self.dma_underrun_count));
        ok &= out.push_str(" sens=");
        ok &= out.push_u32(u32::from(self.sensor_error_code));
        ok &= out.push_str(" streak=");
        ok &= out.push_u32(u32::from(self.consecutive_faults));
        ok &= out.push_str(" backoff_us=");
        ok &= out.push_u32(self.backoff_us);
        if self.fallback_pipeline_id != PIPELINE_ID_NONE {
            ok &= out.push_str(" fb=");
            ok &= out.push_u32(u32::from(self.fallback_pipeline_id));
        }
        ok
    }
}

#[inline]
fn push_hex_u8<const N: usize>(out: &mut StrBuf<N>, value: u8) -> bool {
    let hi = out.push_byte(HEX_UPPER[((value >> 4) & 0x0f) as usize]);
    let lo = out.push_byte(HEX_UPPER[(value & 0x0f) as usize]);
    hi && lo
}

/// Per-frame health observation fed to [`super::McuFaultWatchdog::observe_sample`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuFrameHealthSample {
    pub active_slot: u8,
    pub pipeline_id: u16,
    pub frame_seq: u32,
    pub capture_elapsed_us: u32,
    pub isp_error_mask: u32,
    pub min_luma: u8,
    pub max_luma: u8,
    pub luma_variance: u16,
    pub dma_underrun_count: u16,
    pub sensor_error_code: u16,
    pub frame_present: bool,
    pub stage_exec_err: bool,
}

impl McuFrameHealthSample {
    /// Extracts a health sample from a completed frame's [`McuStageBus`].
    #[inline]
    pub const fn from_stage_bus(slot_index: u8, pipeline_id: u16, bus: &McuStageBus) -> Self {
        let frame_present =
            (bus.flags & McuStageBus::FLAG_FRAME_READY) != 0 || (bus.width > 0 && bus.height > 0);
        Self {
            active_slot: slot_index,
            pipeline_id,
            frame_seq: bus.frame_seq,
            capture_elapsed_us: bus.capture_elapsed_us,
            isp_error_mask: bus.isp_error_mask,
            min_luma: bus.min_luma,
            max_luma: bus.max_luma,
            luma_variance: bus.luma_variance,
            dma_underrun_count: bus.dma_underrun_count,
            sensor_error_code: bus.sensor_error_code,
            frame_present,
            stage_exec_err: false,
        }
    }

    /// Extracts a health sample from a failed stage execution so hard capture/ISP errors always
    /// fail loud even if the stage aborted before filling all bus fields.
    pub fn from_stage_error<E>(
        slot_index: u8,
        pipeline_id: u16,
        bus: &McuStageBus,
        err: &StageExecError<E>,
    ) -> Self {
        let mut s = Self::from_stage_bus(slot_index, pipeline_id, bus);
        s.stage_exec_err = true;
        match err.kind {
            McuStageKind::Capture => {
                if (bus.flags & McuStageBus::FLAG_FRAME_READY) == 0 {
                    s.frame_present = false;
                }
                if err.elapsed_us > s.capture_elapsed_us {
                    s.capture_elapsed_us = err.elapsed_us;
                }
                if s.sensor_error_code == 0 && s.dma_underrun_count == 0 {
                    s.sensor_error_code = 1;
                }
            }
            McuStageKind::Isp => {
                if s.isp_error_mask == 0 {
                    s.isp_error_mask = 1;
                }
            }
            _ => {
                if s.isp_error_mask == 0 && s.sensor_error_code == 0 && s.dma_underrun_count == 0 {
                    s.isp_error_mask = 1u32 << (err.kind as u8);
                }
            }
        }
        s
    }
}
