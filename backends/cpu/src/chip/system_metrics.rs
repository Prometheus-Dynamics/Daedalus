//! Per-core zero-float CPU utilization tracking ([`CoreLoadTracker`]) and fixed-width system
//! telemetry ([`SystemMetrics`], wire tag `0x07`) for bare-metal multi-core MCU dashboards.

use super::memory::MemoryBreakdown;
use super::stats::{CpuLoadMeter, DeviceStats};
use super::str_buf::StrBuf;
use super::wire::{
    Reader, SliceWriter, TAG_STREAM_INFO, TAG_SYSTEM_METRICS, WIRE_VERSION, WireError, Write,
};

/// Zero-alloc, zero-float per-core CPU utilization tracker wrapping `[CpuLoadMeter; CORES]`
/// (`12 * CORES` bytes RAM; `const fn` constructible for `static` storage).
///
/// Works identically for single-core (`CORES = 1`), dual-core (`CORES = 2`), or wider symmetric
/// and heterogeneous MCU topologies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreLoadTracker<const CORES: usize> {
    cores: [CpuLoadMeter; CORES],
}

impl<const CORES: usize> Default for CoreLoadTracker<CORES> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CORES: usize> CoreLoadTracker<CORES> {
    /// Creates an empty per-core tracker with [`CpuLoadMeter::DEFAULT_EMA_SHIFT`].
    pub const fn new() -> Self {
        Self::with_ema_shift(CpuLoadMeter::DEFAULT_EMA_SHIFT)
    }

    /// Creates an empty per-core tracker with a custom EMA shift (`0..=15`) on every core.
    pub const fn with_ema_shift(ema_shift: u8) -> Self {
        Self {
            cores: [CpuLoadMeter::with_ema_shift(ema_shift); CORES],
        }
    }

    /// Number of tracked cores (`CORES`).
    #[inline]
    pub const fn core_count(&self) -> usize {
        CORES
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        CORES == 0
    }

    /// Records `(active_us, period_us)` for `core_idx` and returns `Some(updated_busy_permille)`
    /// (`0..=1000`), or `None` if `core_idx >= CORES`.
    #[inline]
    pub fn record_core(&mut self, core_idx: usize, active_us: u32, period_us: u32) -> Option<u16> {
        let meter = self.cores.get_mut(core_idx)?;
        Some(meter.record(active_us, period_us))
    }

    /// Records a precomputed permille utilization (`0..=1000`) for `core_idx`.
    #[inline]
    pub fn record_core_permille(&mut self, core_idx: usize, permille: u16) -> Option<u16> {
        let meter = self.cores.get_mut(core_idx)?;
        Some(meter.record_permille(permille))
    }

    /// Smoothed CPU utilization in permille (`0..=1000`) for `core_idx`, or `None` if out of
    /// bounds.
    #[inline]
    pub const fn core_permille(&self, core_idx: usize) -> Option<u16> {
        if core_idx >= CORES {
            None
        } else {
            Some(self.cores[core_idx].busy_permille())
        }
    }

    /// Peak observed CPU utilization in permille (`0..=1000`) for `core_idx`, or `None` if out of
    /// bounds.
    #[inline]
    pub const fn peak_core_permille(&self, core_idx: usize) -> Option<u16> {
        if core_idx >= CORES {
            None
        } else {
            Some(self.cores[core_idx].peak_permille())
        }
    }

    /// Direct reference to core `core_idx`'s underlying [`CpuLoadMeter`].
    #[inline]
    pub const fn core(&self, core_idx: usize) -> Option<&CpuLoadMeter> {
        if core_idx >= CORES {
            None
        } else {
            Some(&self.cores[core_idx])
        }
    }

    /// Rounded mean smoothed utilization across all `CORES` in permille (`0..=1000`; `0` when
    /// `CORES == 0`). Uses pure 32-bit unsigned arithmetic.
    #[inline]
    pub const fn aggregate_permille(&self) -> u16 {
        if CORES == 0 {
            return 0;
        }
        let mut sum = 0u32;
        let mut i = 0;
        while i < CORES {
            sum += self.cores[i].busy_permille() as u32;
            i += 1;
        }
        let count = CORES as u32;
        ((sum + (count >> 1)) / count) as u16
    }

    /// Highest current smoothed utilization across all `CORES` (`0..=1000`).
    #[inline]
    pub const fn max_core_permille(&self) -> u16 {
        let mut hi = 0u16;
        let mut i = 0;
        while i < CORES {
            let v = self.cores[i].busy_permille();
            if v > hi {
                hi = v;
            }
            i += 1;
        }
        hi
    }

    /// Packs up to 4 cores into `(core_count, [c0, c1, c2, c3])` for wire export.
    pub const fn to_core_array4(&self) -> (u8, [u16; 4]) {
        let count = if CORES > 4 { 4 } else { CORES };
        let mut arr = [0u16; 4];
        let mut i = 0;
        while i < count {
            arr[i] = self.cores[i].busy_permille();
            i += 1;
        }
        (count as u8, arr)
    }

    /// Formats a compact zero-`core::fmt`, zero-float per-core utilization string into `out`,
    /// e.g. `"C0:78.4% C1:42.1%"`. Returns `true` if the full label fit without truncation.
    pub fn format_cores_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = true;
        for (idx, meter) in self.cores.iter().enumerate() {
            if idx > 0 {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_byte(b'C');
            ok &= out.push_u32(idx as u32);
            ok &= out.push_byte(b':');
            ok &= out.push_tenths(u32::from(meter.busy_permille()));
            ok &= out.push_byte(b'%');
        }
        ok
    }

    /// Resets every core's peak utilization to its current smoothed utilization.
    pub fn clear_peaks(&mut self) {
        for meter in &mut self.cores {
            meter.clear_peak();
        }
    }

    /// Resets all core meters back to zero while keeping each meter's `ema_shift`.
    pub fn reset(&mut self) {
        for meter in &mut self.cores {
            meter.reset();
        }
    }
}

/// Fixed-width zero-float system telemetry snapshot (`32` bytes little-endian, tag `0x07`,
/// `WIRE_VERSION = 1`) reporting per-core CPU load, SRAM/PSRAM memory usage, and chip/sensor
/// temperatures alongside (without modifying) tag `0x05` [`DeviceStats`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct SystemMetrics {
    /// Number of valid entries in [`Self::core_permille`] (`0..=4`).
    pub core_count: u8,
    /// Per-core smoothed CPU utilization in permille (`0..=1000`; `784` = `78.4%`).
    pub core_permille: [u16; 4],
    /// Used internal SRAM in KiB.
    pub sram_used_kb: u32,
    /// Total internal SRAM in KiB (`0` when unknown).
    pub sram_total_kb: u32,
    /// Used external PSRAM in KiB (`0` on chips without PSRAM).
    pub psram_used_kb: u32,
    /// Total external PSRAM in KiB (`0` on chips without PSRAM).
    pub psram_total_kb: u32,
    /// MCU die temperature in tenths of degrees Celsius ([`Self::TEMP_NA`] = unavailable).
    pub chip_temp_c_x10: i16,
    /// External/imaging sensor temperature in tenths of degrees Celsius ([`Self::TEMP_NA`] = N/A).
    pub sensor_temp_c_x10: i16,
}

impl Default for SystemMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl SystemMetrics {
    /// Sentinel value for temperature fields when no sensor reading is available.
    pub const TEMP_NA: i16 = DeviceStats::TEMP_NA;
    /// Maximum number of cores encoded in one [`SystemMetrics`] frame.
    pub const MAX_CORES: usize = 4;
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `28`-byte body).
    pub const WIRE_LEN: usize = 32;

    /// Zeroed metrics with both temperatures set to [`Self::TEMP_NA`].
    pub const EMPTY: Self = Self {
        core_count: 0,
        core_permille: [0; 4],
        sram_used_kb: 0,
        sram_total_kb: 0,
        psram_used_kb: 0,
        psram_total_kb: 0,
        chip_temp_c_x10: Self::TEMP_NA,
        sensor_temp_c_x10: Self::TEMP_NA,
    };

    /// Populates `core_count` and `core_permille` directly from a [`CoreLoadTracker`].
    pub const fn from_core_tracker<const CORES: usize>(tracker: &CoreLoadTracker<CORES>) -> Self {
        let (core_count, core_permille) = tracker.to_core_array4();
        Self {
            core_count,
            core_permille,
            ..Self::EMPTY
        }
    }

    /// Populates `sram_used_kb`, `sram_total_kb`, `psram_used_kb`, and `psram_total_kb` directly
    /// from a [`MemoryBreakdown`].
    pub const fn with_memory(mut self, mem: &MemoryBreakdown) -> Self {
        self.sram_used_kb = mem.sram_used_kb();
        self.sram_total_kb = mem.sram_total_kb();
        self.psram_used_kb = mem.psram_used_kb();
        self.psram_total_kb = mem.psram_total_kb();
        self
    }

    #[inline]
    pub const fn chip_temp_c_x10(&self) -> Option<i16> {
        if self.chip_temp_c_x10 == Self::TEMP_NA {
            None
        } else {
            Some(self.chip_temp_c_x10)
        }
    }

    #[inline]
    pub const fn sensor_temp_c_x10(&self) -> Option<i16> {
        if self.sensor_temp_c_x10 == Self::TEMP_NA {
            None
        } else {
            Some(self.sensor_temp_c_x10)
        }
    }

    /// Rounded mean utilization across `0..core_count` in permille (`0..=1000`), or `None` when
    /// `core_count == 0`.
    #[inline]
    pub const fn aggregate_cpu_permille(&self) -> Option<u16> {
        let n = if self.core_count as usize > Self::MAX_CORES {
            Self::MAX_CORES
        } else {
            self.core_count as usize
        };
        if n == 0 {
            return None;
        }
        let mut sum = 0u32;
        let mut i = 0;
        while i < n {
            sum += self.core_permille[i] as u32;
            i += 1;
        }
        let count = n as u32;
        Some(((sum + (count >> 1)) / count) as u16)
    }

    /// Encodes a deterministic 32-byte little-endian `SystemMetrics` frame (`tag = 0x07`) into
    /// `buf`. Rejects `core_count > 4` or undersized buffers with [`WireError`].
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        if usize::from(self.core_count) > Self::MAX_CORES {
            return Err(WireError);
        }
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_SYSTEM_METRICS, WIRE_VERSION, self.core_count, 0]);
        for &permille in &self.core_permille {
            out.u16_le(permille);
        }
        out.u32_le(self.sram_used_kb);
        out.u32_le(self.sram_total_kb);
        out.u32_le(self.psram_used_kb);
        out.u32_le(self.psram_total_kb);
        out.i16_le(self.chip_temp_c_x10);
        out.i16_le(self.sensor_temp_c_x10);
        out.finish()
    }

    /// Decodes a deterministic 32-byte little-endian `SystemMetrics` frame (`tag = 0x07`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let core_count = reader.u8()?;
        let reserved = reader.u8()?;
        if tag != TAG_SYSTEM_METRICS
            || version != WIRE_VERSION
            || usize::from(core_count) > Self::MAX_CORES
            || reserved != 0
        {
            return Err(WireError);
        }
        let core_permille = [
            reader.u16_le()?,
            reader.u16_le()?,
            reader.u16_le()?,
            reader.u16_le()?,
        ];
        let metrics = Self {
            core_count,
            core_permille,
            sram_used_kb: reader.u32_le()?,
            sram_total_kb: reader.u32_le()?,
            psram_used_kb: reader.u32_le()?,
            psram_total_kb: reader.u32_le()?,
            chip_temp_c_x10: reader.i16_le()?,
            sensor_temp_c_x10: reader.i16_le()?,
        };
        reader.finish()?;
        Ok(metrics)
    }

    /// Formats a compact zero-`core::fmt`, zero-float system summary into `out`, e.g.
    /// `"C0:78.4% C1:42.1% SRAM:128/512K PSRAM:1024/8192K 41.5C S:38.2C"`.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = true;
        let mut need_space = false;
        let count = usize::from(self.core_count).min(Self::MAX_CORES);
        for (idx, &pm) in self.core_permille[..count].iter().enumerate() {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_byte(b'C');
            ok &= out.push_u32(idx as u32);
            ok &= out.push_byte(b':');
            ok &= out.push_tenths(u32::from(pm));
            ok &= out.push_byte(b'%');
            need_space = true;
        }
        if self.sram_total_kb > 0 || self.sram_used_kb > 0 {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("SRAM:");
            ok &= out.push_u32(self.sram_used_kb);
            if self.sram_total_kb > 0 {
                ok &= out.push_byte(b'/');
                ok &= out.push_u32(self.sram_total_kb);
            }
            ok &= out.push_byte(b'K');
            need_space = true;
        }
        if self.psram_total_kb > 0 || self.psram_used_kb > 0 {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("PSRAM:");
            ok &= out.push_u32(self.psram_used_kb);
            if self.psram_total_kb > 0 {
                ok &= out.push_byte(b'/');
                ok &= out.push_u32(self.psram_total_kb);
            }
            ok &= out.push_byte(b'K');
            need_space = true;
        }
        if let Some(temp) = self.chip_temp_c_x10() {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_signed_tenths(i32::from(temp));
            ok &= out.push_byte(b'C');
            need_space = true;
        }
        if let Some(temp) = self.sensor_temp_c_x10() {
            if need_space {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("S:");
            ok &= out.push_signed_tenths(i32::from(temp));
            ok &= out.push_byte(b'C');
        }
        ok
    }
}

/// Fixed-width zero-float capture/detection stream metadata snapshot (`16` bytes little-endian,
/// tag `0x08`, `WIRE_VERSION = 1`).
///
/// Reports active resolution (`width x height`), 4-byte pixel format `fourcc` (e.g. `*b"RAW8"` or
/// `*b"R8  "`), active detection/target count, stream mode flags, and highest met performance-tier
/// frame rate for live MCU HUD banners and host fleet dashboards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StreamInfo {
    /// Active stream width in pixels.
    pub width: u16,
    /// Active stream height in pixels.
    pub height: u16,
    /// Four-character pixel format code (ASCII, right-padded with spaces if shorter than 4 bytes).
    pub fourcc: [u8; 4],
    /// Number of detections/targets observed in the latest frame.
    pub detected_count: u16,
    /// Mode flags bitmask ([`Self::FLAG_LIVE_CAMERA`], [`Self::FLAG_FULL_SEARCH`]).
    pub flags: u8,
    /// Highest met [`super::PerfTier`] target FPS (`0` when unspecified or none met).
    pub tier_met_fps: u16,
}

impl StreamInfo {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `12`-byte body).
    pub const WIRE_LEN: usize = 16;
    /// Flag bit `0`: stream comes from a live physical sensor/camera (`0` = synthetic/replay).
    pub const FLAG_LIVE_CAMERA: u8 = 1 << 0;
    /// Flag bit `1`: detector is running full-frame search rather than tracked ROI.
    pub const FLAG_FULL_SEARCH: u8 = 1 << 1;

    /// Zeroed stream info with blank `fourcc`.
    pub const EMPTY: Self = Self {
        width: 0,
        height: 0,
        fourcc: *b"    ",
        detected_count: 0,
        flags: 0,
        tier_met_fps: 0,
    };

    /// Returns `true` when [`Self::FLAG_LIVE_CAMERA`] is set.
    #[inline]
    pub const fn is_live_camera(&self) -> bool {
        (self.flags & Self::FLAG_LIVE_CAMERA) != 0
    }

    /// Returns `true` when [`Self::FLAG_FULL_SEARCH`] is set.
    #[inline]
    pub const fn is_full_search(&self) -> bool {
        (self.flags & Self::FLAG_FULL_SEARCH) != 0
    }

    /// Encodes a deterministic 16-byte little-endian `StreamInfo` frame (`tag = 0x08`) into `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_STREAM_INFO, WIRE_VERSION, self.flags, 0]);
        out.u16_le(self.width);
        out.u16_le(self.height);
        out.put(&self.fourcc);
        out.u16_le(self.detected_count);
        out.u16_le(self.tier_met_fps);
        out.finish()
    }

    /// Decodes a deterministic 16-byte little-endian `StreamInfo` frame (`tag = 0x08`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u8()?;
        let reserved = reader.u8()?;
        if tag != TAG_STREAM_INFO || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        let info = Self {
            width: reader.u16_le()?,
            height: reader.u16_le()?,
            fourcc: reader.bytes::<4>()?,
            detected_count: reader.u16_le()?,
            flags,
            tier_met_fps: reader.u16_le()?,
        };
        reader.finish()?;
        Ok(info)
    }

    /// Formats a compact zero-`core::fmt`, zero-float stream banner into `out`, e.g.
    /// `"CAM 640x480 RAW8 5T [60FPS]"` (uses `"SIM "` when [`Self::FLAG_LIVE_CAMERA`] is clear,
    /// trims trailing ASCII spaces from `fourcc`, appends `" FS"` when [`Self::FLAG_FULL_SEARCH`]
    /// is set, and appends `" [<fps>FPS]"` when `tier_met_fps > 0`).
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        let mut ok = out.push_str(if self.is_live_camera() {
            "CAM "
        } else {
            "SIM "
        });
        ok &= out.push_u32(u32::from(self.width));
        ok &= out.push_byte(b'x');
        ok &= out.push_u32(u32::from(self.height));

        let mut fourcc_len = 4;
        while fourcc_len > 0 && self.fourcc[fourcc_len - 1] == b' ' {
            fourcc_len -= 1;
        }
        if fourcc_len > 0 {
            ok &= out.push_byte(b' ');
            for &b in &self.fourcc[..fourcc_len] {
                let ascii = if (0x20..=0x7e).contains(&b) { b } else { b'?' };
                ok &= out.push_byte(ascii);
            }
        }
        ok &= out.push_byte(b' ');
        ok &= out.push_u32(u32::from(self.detected_count));
        ok &= out.push_byte(b'T');
        if self.is_full_search() {
            ok &= out.push_str(" FS");
        }
        if self.tier_met_fps > 0 {
            ok &= out.push_str(" [");
            ok &= out.push_u32(u32::from(self.tier_met_fps));
            ok &= out.push_str("FPS]");
        }
        ok
    }
}
