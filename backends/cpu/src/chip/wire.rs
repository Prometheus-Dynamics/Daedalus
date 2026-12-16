//! Compact binary wire encoding for chip parameters, metrics, and budgets, without serde: the
//! device decodes with [`Reader`] and encodes into caller slices with [`SliceWriter`]. Postcard
//! varint/zigzag helpers remain for compact [`super::ParamUpdate`] messages, while fixed-width
//! little-endian helpers power deterministic framed snapshots, patches, and stage-metrics reports.

#[cfg(feature = "chip-params")]
use super::scalar::Scalar;
#[cfg(feature = "chip-params")]
use crate::scalar_kind::ScalarKind;

/// Wire format version for framed chip metrics, budgets, and parameter snapshots/patches.
pub const WIRE_VERSION: u8 = 1;
/// Frame tag for [`super::StageMetrics`] reports.
pub const TAG_STAGE_METRICS: u8 = 0x01;
/// Frame tag for [`super::PipelineBudget`] reports.
pub const TAG_PIPELINE_BUDGET: u8 = 0x02;
/// Frame tag for framed [`super::Tunable`] parameter snapshots.
pub const TAG_PARAM_SNAPSHOT: u8 = 0x03;
/// Frame tag for framed [`super::Tunable`] parameter patches.
pub const TAG_PARAM_PATCH: u8 = 0x04;
/// Frame tag for [`super::DeviceStats`] telemetry reports.
pub const TAG_DEVICE_STATS: u8 = 0x05;
/// Frame tag for [`super::FaultLog`] diagnostic fault-event drains.
pub const TAG_FAULT_LOG: u8 = 0x06;
/// Frame tag for [`super::SystemMetrics`] per-core CPU, memory, and temperature telemetry.
pub const TAG_SYSTEM_METRICS: u8 = 0x07;
/// Frame tag for [`super::StreamInfo`] active capture/detection stream metadata.
pub const TAG_STREAM_INFO: u8 = 0x08;
/// Frame tag for [`super::PowerMetrics`] fixed-point bus power & cumulative energy telemetry.
pub const TAG_POWER_METRICS: u8 = 0x09;
/// Frame tag for [`super::LinkMetrics`] transport throughput, errors, drops, reconnects, and RTT.
pub const TAG_LINK_METRICS: u8 = 0x0A;
/// Frame tag for [`super::SensorMetrics`] fixed-point attitude, heading, barometer, and humidity.
pub const TAG_SENSOR_METRICS: u8 = 0x0B;
/// Frame tag for [`super::BootMetrics`] reset reason, boot/crash/watchdog counts, slot, FW hash.
pub const TAG_BOOT_METRICS: u8 = 0x0C;
/// Frame tag for [`super::CameraMetrics`] ISP exposure/gain/WB, luma, CSI drops, display underruns.
pub const TAG_CAMERA_METRICS: u8 = 0x0D;
/// Frame tag for [`super::VisionMetrics`] detection/tracking timings, counts, poses, subpx error.
pub const TAG_VISION_METRICS: u8 = 0x0E;
/// Frame tag for [`super::StageTimeline`] per-frame named stage breakdown (up to 6 stages, 36 B LE).
pub const TAG_STAGE_TIMELINE: u8 = 0x0F;
/// Frame tag for [`super::PoseMetrics`] 6-DOF marker/target pose telemetry (`32` B LE).
pub const TAG_POSE_METRICS: u8 = 0x10;
/// Frame tag for [`super::CycleProfile`] hardware cycle sub-stage profile (up to 8 entries, `72` B LE).
pub const TAG_CYCLE_PROFILE: u8 = 0x11;
/// Frame tag for [`super::FlowMetrics`] optical-flow, corner-tracking & blob telemetry (`28` B LE).
pub const TAG_FLOW_METRICS: u8 = 0x12;
/// Frame tag for [`super::DisplayMetrics`] display panel, VSYNC, backlight & touch telemetry (`32` B LE).
pub const TAG_DISPLAY_METRICS: u8 = 0x13;
/// Frame tag for [`super::StereoMetrics`] stereo disparity, LRC & nearest-obstacle depth (`24` B LE).
pub const TAG_STEREO_METRICS: u8 = 0x14;
/// Frame tag for [`super::ColorBlobMetrics`] color-target mask, morph & blob telemetry (`28` B LE).
pub const TAG_COLOR_BLOB_METRICS: u8 = 0x15;
/// Frame tag for [`super::VisualOdometryMetrics`] 2D similarity VO telemetry (`20` B LE).
pub const TAG_VO_METRICS: u8 = 0x16;
/// Frame tag for [`super::Camera3aMetrics`] single-pass camera 3A statistics (`28` B LE).
pub const TAG_CAMERA_3A_METRICS: u8 = 0x17;
/// Frame tag for [`super::MultiTagPoseMetrics`] multi-tag 6-DOF field-frame pose (`32` B LE).
pub const TAG_MULTI_TAG_POSE: u8 = 0x18;
/// Frame tag for [`super::SafetyWatchdogMetrics`] safety stop watchdog & obstacle radar (`24` B LE).
pub const TAG_SAFETY_WATCHDOG: u8 = 0x19;
/// Frame tag for [`super::PowerBudgetMetrics`] pack fuel-gauge, rails & brownout governor (`24` B LE).
pub const TAG_POWER_BUDGET: u8 = 0x1A;
/// Frame tag for [`super::McuStageSnapshot`] CRC-32C binary MCU pipeline stage snapshot (`184` B LE).
pub const TAG_MCU_STAGE_SNAPSHOT: u8 = 0x1B;
/// Frame tag for [`super::McuFaultEvent`] CRC-32C binary MCU camera/pipeline fault event (`48` B LE).
pub const TAG_MCU_FAULT_EVENT: u8 = 0x1C;

/// Malformed or truncated input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct WireError;

/// A cursor over encoded bytes.
#[derive(Clone, Copy, Debug)]
pub struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    /// The bytes not read yet.
    pub const fn rest(&self) -> &'a [u8] {
        self.buf
    }

    pub fn bytes<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let (head, rest) = self.buf.split_first_chunk::<N>().ok_or(WireError)?;
        self.buf = rest;
        Ok(*head)
    }

    pub fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.bytes::<1>()?[0])
    }

    pub fn bool(&mut self) -> Result<bool, WireError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(WireError),
        }
    }

    pub fn varint(&mut self) -> Result<u64, WireError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return if shift == 63 && byte > 1 {
                    Err(WireError)
                } else {
                    Ok(value)
                };
            }
        }
        Err(WireError)
    }

    pub fn u16(&mut self) -> Result<u16, WireError> {
        self.varint()?.try_into().map_err(|_| WireError)
    }

    pub fn u32(&mut self) -> Result<u32, WireError> {
        self.varint()?.try_into().map_err(|_| WireError)
    }

    pub fn zigzag(&mut self) -> Result<i64, WireError> {
        let v = self.varint()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    pub fn i16_le(&mut self) -> Result<i16, WireError> {
        Ok(i16::from_le_bytes(self.bytes()?))
    }

    pub fn i32_le(&mut self) -> Result<i32, WireError> {
        Ok(i32::from_le_bytes(self.bytes()?))
    }

    pub fn u16_le(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.bytes()?))
    }

    pub fn u32_le(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.bytes()?))
    }

    pub fn u64_le(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.bytes()?))
    }

    /// A [`Scalar`]: its [`ScalarKind`] tag, then the value.
    #[cfg(feature = "chip-params")]
    pub fn scalar(&mut self) -> Result<Scalar, WireError> {
        let kind = ScalarKind::from_u8(self.u8()?).ok_or(WireError)?;
        let int = |r: &mut Self| r.zigzag();
        Ok(match kind {
            ScalarKind::Bool => Scalar::Bool(self.bool()?),
            ScalarKind::I8 => Scalar::I8(self.u8()? as i8),
            ScalarKind::U8 => Scalar::U8(self.u8()?),
            ScalarKind::I16 => Scalar::I16(int(self)?.try_into().map_err(|_| WireError)?),
            ScalarKind::I32 => Scalar::I32(int(self)?.try_into().map_err(|_| WireError)?),
            ScalarKind::I64 => Scalar::I64(int(self)?),
            ScalarKind::U16 => Scalar::U16(self.u16()?),
            ScalarKind::U32 => Scalar::U32(self.u32()?),
            ScalarKind::U64 => Scalar::U64(self.varint()?),
            ScalarKind::F32 => Scalar::F32(f32::from_le_bytes(self.bytes()?)),
            ScalarKind::F64 => Scalar::F64(f64::from_le_bytes(self.bytes()?)),
        })
    }

    /// A [`Scalar`] in fixed-width little-endian form: its [`ScalarKind`] tag, then 1/2/4/8 LE bytes.
    #[cfg(feature = "chip-params")]
    pub fn scalar_le(&mut self) -> Result<Scalar, WireError> {
        let kind = ScalarKind::from_u8(self.u8()?).ok_or(WireError)?;
        Ok(match kind {
            ScalarKind::Bool => Scalar::Bool(self.bool()?),
            ScalarKind::I8 => Scalar::I8(self.u8()? as i8),
            ScalarKind::U8 => Scalar::U8(self.u8()?),
            ScalarKind::I16 => Scalar::I16(i16::from_le_bytes(self.bytes()?)),
            ScalarKind::I32 => Scalar::I32(i32::from_le_bytes(self.bytes()?)),
            ScalarKind::I64 => Scalar::I64(i64::from_le_bytes(self.bytes()?)),
            ScalarKind::U16 => Scalar::U16(self.u16_le()?),
            ScalarKind::U32 => Scalar::U32(self.u32_le()?),
            ScalarKind::U64 => Scalar::U64(self.u64_le()?),
            ScalarKind::F32 => Scalar::F32(f32::from_le_bytes(self.bytes()?)),
            ScalarKind::F64 => Scalar::F64(f64::from_le_bytes(self.bytes()?)),
        })
    }

    /// Fail unless every byte was read.
    pub fn finish(&self) -> Result<(), WireError> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(WireError)
        }
    }
}

/// An output for the encoder: [`SliceWriter`] on the device, a `Vec` wrapper on the host.
pub trait Write {
    fn put(&mut self, bytes: &[u8]);

    fn varint(&mut self, mut value: u64) {
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                self.put(&[byte]);
                return;
            }
            self.put(&[byte | 0x80]);
        }
    }

    fn zigzag(&mut self, value: i64) {
        self.varint(((value << 1) ^ (value >> 63)) as u64);
    }

    fn i16_le(&mut self, value: i16) {
        self.put(&value.to_le_bytes());
    }

    fn i32_le(&mut self, value: i32) {
        self.put(&value.to_le_bytes());
    }

    fn u16_le(&mut self, value: u16) {
        self.put(&value.to_le_bytes());
    }

    fn u32_le(&mut self, value: u32) {
        self.put(&value.to_le_bytes());
    }

    fn u64_le(&mut self, value: u64) {
        self.put(&value.to_le_bytes());
    }

    #[cfg(feature = "chip-params")]
    fn scalar(&mut self, value: Scalar) {
        self.put(&[value.kind() as u8]);
        match value {
            Scalar::Bool(v) => self.put(&[v.into()]),
            Scalar::I8(v) => self.put(&v.to_le_bytes()),
            Scalar::U8(v) => self.put(&[v]),
            Scalar::I16(v) => self.zigzag(v.into()),
            Scalar::I32(v) => self.zigzag(v.into()),
            Scalar::I64(v) => self.zigzag(v),
            Scalar::U16(v) => self.varint(v.into()),
            Scalar::U32(v) => self.varint(v.into()),
            Scalar::U64(v) => self.varint(v),
            Scalar::F32(v) => self.put(&v.to_le_bytes()),
            Scalar::F64(v) => self.put(&v.to_le_bytes()),
        }
    }

    #[cfg(feature = "chip-params")]
    fn scalar_le(&mut self, value: Scalar) {
        self.put(&[value.kind() as u8]);
        match value {
            Scalar::Bool(v) => self.put(&[v.into()]),
            Scalar::I8(v) => self.put(&v.to_le_bytes()),
            Scalar::U8(v) => self.put(&[v]),
            Scalar::I16(v) => self.put(&v.to_le_bytes()),
            Scalar::I32(v) => self.put(&v.to_le_bytes()),
            Scalar::I64(v) => self.put(&v.to_le_bytes()),
            Scalar::U16(v) => self.u16_le(v),
            Scalar::U32(v) => self.u32_le(v),
            Scalar::U64(v) => self.u64_le(v),
            Scalar::F32(v) => self.put(&v.to_le_bytes()),
            Scalar::F64(v) => self.put(&v.to_le_bytes()),
        }
    }
}

/// Writes into a byte slice; [`SliceWriter::finish`] fails if it did not fit.
pub struct SliceWriter<'a> {
    buf: &'a mut [u8],
    len: usize,
    overflow: bool,
}

impl<'a> SliceWriter<'a> {
    pub fn new(buf: &'a mut [u8]) -> Self {
        Self {
            buf,
            len: 0,
            overflow: false,
        }
    }

    /// The written length.
    pub fn finish(self) -> Result<usize, WireError> {
        if self.overflow {
            Err(WireError)
        } else {
            Ok(self.len)
        }
    }
}

impl Write for SliceWriter<'_> {
    fn put(&mut self, bytes: &[u8]) {
        match self.buf.get_mut(self.len..self.len + bytes.len()) {
            Some(dst) => {
                dst.copy_from_slice(bytes);
                self.len += bytes.len();
            }
            None => self.overflow = true,
        }
    }
}
