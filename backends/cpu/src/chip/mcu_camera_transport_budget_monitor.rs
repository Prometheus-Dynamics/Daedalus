//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! camera transport vs memory-bus vs detector-compute ceiling monitor
//! ([`McuCameraTransportBudgetMonitor`]) + lossless 56-byte `"DCT1"` Castagnoli CRC-32C binary
//! wire codec + `/v1/bench/camera-transport` JSON (strictly omitting `min` fields/keys).

pub use super::mcu_camera_transport_budget_codec::{
    DCT1_MAGIC, DCT1_VERSION, DCT1_WIRE_LEN, Dct1Error, decode_dct1, encode_dct1,
    write_camera_transport_budget_json,
};
use super::stats::period_us_to_fps_x10;

/// Default sliding-window depth for detector latency & frame size observations (`64`).
pub const DEFAULT_CAM_TRANSPORT_WINDOW: usize = 64;
/// Default frame width (`640`).
pub const DEFAULT_CAM_TRANSPORT_WIDTH: u16 = 640;
/// Default frame height (`480`).
pub const DEFAULT_CAM_TRANSPORT_HEIGHT: u16 = 480;
/// Default target throughput in tenths of FPS (`500` = `50.0 FPS`).
pub const DEFAULT_CAM_TRANSPORT_TARGET_FPS_X10: u16 = 500;
/// Default MIPI-CSI-2 transport bandwidth in kilobits/sec (`800_000 kbps` = `800 Mbps`).
pub const DEFAULT_CAM_TRANSPORT_BW_KBPS: u32 = 800_000;
/// Default total memory-bus bandwidth in kilobits/sec (`640_000 kbps`).
pub const DEFAULT_CAM_MEMORY_BW_KBPS: u32 = 640_000;
/// Default concurrent display-scanout memory draw in kilobits/sec (`120_000 kbps`).
pub const DEFAULT_CAM_DISPLAY_SCANOUT_KBPS: u32 = 120_000;

/// Camera ingest transport link kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CameraTransportKind {
    DirectDvp8 = 0,
    #[default]
    DirectMipiCsi = 1,
    UsbFullSpeed = 2,
    UsbHighSpeed = 3,
    EthernetLan = 4,
}

impl CameraTransportKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DirectDvp8 => "direct_dvp8",
            Self::DirectMipiCsi => "direct_mipi_csi",
            Self::UsbFullSpeed => "usb_full_speed",
            Self::UsbHighSpeed => "usb_high_speed",
            Self::EthernetLan => "ethernet_lan",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::DirectDvp8),
            1 => Some(Self::DirectMipiCsi),
            2 => Some(Self::UsbFullSpeed),
            3 => Some(Self::UsbHighSpeed),
            4 => Some(Self::EthernetLan),
            _ => None,
        }
    }
}

/// Camera pixel/compression wire encoding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CameraPixelEncoding {
    /// Uncompressed 8-bit grayscale/Bayer (`1 B/px`).
    #[default]
    Raw8 = 0,
    /// Uncompressed 4:2:2 YUV (`2 B/px`).
    Yuv422 = 1,
    /// 4-bit block-truncated coding (`0.5 B/px`).
    Btc4 = 2,
    /// Variable-size Motion-JPEG (nominal `8:1` when observed size is `0`).
    Mjpeg = 3,
}

impl CameraPixelEncoding {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Raw8 => "raw8",
            Self::Yuv422 => "yuv422",
            Self::Btc4 => "btc4",
            Self::Mjpeg => "mjpeg",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Raw8),
            1 => Some(Self::Yuv422),
            2 => Some(Self::Btc4),
            3 => Some(Self::Mjpeg),
            _ => None,
        }
    }

    /// Nominal wire byte size for one `width x height` frame when no observed byte count is given.
    #[inline]
    pub const fn nominal_frame_bytes(self, width: u16, height: u16) -> u32 {
        let px = (width as u32).saturating_mul(height as u32);
        if px == 0 {
            return 0;
        }
        match self {
            Self::Raw8 => px,
            Self::Yuv422 => px.saturating_mul(2),
            Self::Btc4 => px.saturating_add(1) >> 1,
            Self::Mjpeg => {
                let est = px.saturating_add(7) >> 3;
                if est == 0 { 1 } else { est }
            }
        }
    }
}

/// Primary throughput ceiling classification relative to `target_fps_x10`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum CameraTransportLimiter {
    /// Effective ceiling meets or exceeds `target_fps_x10`.
    #[default]
    TargetMet = 0,
    /// Camera ingest transport link bandwidth limits effective frame rate below target.
    TransportBound = 1,
    /// Net memory-bus bandwidth (after display scanout) limits effective frame rate below target.
    MemoryBusBound = 2,
    /// Detector compute latency limits effective frame rate below target.
    ComputeBound = 3,
}

impl CameraTransportLimiter {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TargetMet => "target_met",
            Self::TransportBound => "transport_bound",
            Self::MemoryBusBound => "memory_bus_bound",
            Self::ComputeBound => "compute_bound",
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::TargetMet),
            1 => Some(Self::TransportBound),
            2 => Some(Self::MemoryBusBound),
            3 => Some(Self::ComputeBound),
            _ => None,
        }
    }
}

/// Static link, encoding, resolution, and bus budget parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraTransportBudgetConfig {
    pub transport: CameraTransportKind,
    pub encoding: CameraPixelEncoding,
    pub width: u16,
    pub height: u16,
    pub target_fps_x10: u16,
    /// Usable camera transport link bandwidth in kilobits per second (`1 kbps = 125 B/s`).
    pub transport_bandwidth_kbps: u32,
    /// Total memory-bus bandwidth available to ingest + decode + display in kilobits per second.
    pub memory_bus_bandwidth_kbps: u32,
    /// Concurrent display scanout memory-bus draw deducted from `memory_bus_bandwidth_kbps`.
    pub display_scanout_kbps: u32,
}

impl Default for CameraTransportBudgetConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CameraTransportBudgetConfig {
    pub const fn new() -> Self {
        Self {
            transport: CameraTransportKind::DirectMipiCsi,
            encoding: CameraPixelEncoding::Raw8,
            width: DEFAULT_CAM_TRANSPORT_WIDTH,
            height: DEFAULT_CAM_TRANSPORT_HEIGHT,
            target_fps_x10: DEFAULT_CAM_TRANSPORT_TARGET_FPS_X10,
            transport_bandwidth_kbps: DEFAULT_CAM_TRANSPORT_BW_KBPS,
            memory_bus_bandwidth_kbps: DEFAULT_CAM_MEMORY_BW_KBPS,
            display_scanout_kbps: DEFAULT_CAM_DISPLAY_SCANOUT_KBPS,
        }
    }

    #[inline]
    pub const fn normalized(mut self) -> Self {
        if self.width == 0 {
            self.width = 1;
        }
        if self.height == 0 {
            self.height = 1;
        }
        self
    }

    /// Net memory-bus bandwidth remaining for camera ingest & detector read after display scanout.
    #[inline]
    pub const fn net_memory_bandwidth_kbps(&self) -> u32 {
        self.memory_bus_bandwidth_kbps
            .saturating_sub(self.display_scanout_kbps)
    }
}

/// One per-frame observation fed into [`McuCameraTransportBudgetMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraTransportSample {
    /// Observed detector processing latency in microseconds.
    pub detector_latency_us: u32,
    /// Observed wire frame size in bytes (`0` uses [`CameraPixelEncoding::nominal_frame_bytes`]).
    pub observed_frame_bytes: u32,
}

/// Exact monotonic `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly zero `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CamTransportDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

/// Lossless compact summary packed into 56-byte `"DCT1"` wire frames (strictly zero `min` fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CameraTransportBudgetSummary {
    pub transport: CameraTransportKind,
    pub encoding: CameraPixelEncoding,
    pub limiting_factor: CameraTransportLimiter,
    pub width: u16,
    pub height: u16,
    pub target_fps_x10: u16,
    pub transport_fps_x10: u16,
    pub memory_fps_x10: u16,
    pub compute_fps_x10: u16,
    pub effective_fps_x10: u16,
    /// Signed integer percentage headroom vs `target_fps_x10` (clamped `-100..=999`).
    pub headroom_pct: i16,
    pub transport_bandwidth_kbps: u32,
    pub net_memory_bandwidth_kbps: u32,
    pub effective_frame_bytes: u32,
    pub detector_avg_us: u32,
    pub detector_p99_us: u32,
    pub detector_max_us: u32,
}

/// Complete point-in-time snapshot of [`McuCameraTransportBudgetMonitor`] (strictly zero `min`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CameraTransportBudgetSnapshot {
    pub transport: CameraTransportKind,
    pub encoding: CameraPixelEncoding,
    pub limiting_factor: CameraTransportLimiter,
    pub width: u16,
    pub height: u16,
    pub target_fps_x10: u16,
    pub transport_fps_x10: u16,
    pub memory_fps_x10: u16,
    pub compute_fps_x10: u16,
    pub effective_fps_x10: u16,
    pub headroom_pct: i16,
    pub transport_bandwidth_kbps: u32,
    pub net_memory_bandwidth_kbps: u32,
    pub display_scanout_kbps: u32,
    pub effective_frame_bytes: u32,
    pub peak_frame_bytes: u32,
    pub detector_us: CamTransportDistStats,
}

impl CameraTransportBudgetSnapshot {
    /// Extracts the lossless `"DCT1"` summary projection.
    #[inline]
    pub const fn summary(&self) -> CameraTransportBudgetSummary {
        CameraTransportBudgetSummary {
            transport: self.transport,
            encoding: self.encoding,
            limiting_factor: self.limiting_factor,
            width: self.width,
            height: self.height,
            target_fps_x10: self.target_fps_x10,
            transport_fps_x10: self.transport_fps_x10,
            memory_fps_x10: self.memory_fps_x10,
            compute_fps_x10: self.compute_fps_x10,
            effective_fps_x10: self.effective_fps_x10,
            headroom_pct: self.headroom_pct,
            transport_bandwidth_kbps: self.transport_bandwidth_kbps,
            net_memory_bandwidth_kbps: self.net_memory_bandwidth_kbps,
            effective_frame_bytes: self.effective_frame_bytes,
            detector_avg_us: self.detector_us.avg,
            detector_p99_us: self.detector_us.p99,
            detector_max_us: self.detector_us.max,
        }
    }
}

/// Zero-alloc `#![no_std]` camera transport, memory-bus, and compute ceiling monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuCameraTransportBudgetMonitor<const W: usize = DEFAULT_CAM_TRANSPORT_WINDOW> {
    cfg: CameraTransportBudgetConfig,
    lat_ring: [u32; W],
    size_ring: [u32; W],
    head: usize,
    count: usize,
    lifetime_samples: u32,
    lifetime_max_lat_us: u32,
    peak_frame_bytes: u32,
}

impl<const W: usize> Default for McuCameraTransportBudgetMonitor<W> {
    fn default() -> Self {
        Self::new(CameraTransportBudgetConfig::new())
    }
}

impl<const W: usize> McuCameraTransportBudgetMonitor<W> {
    pub const fn new(cfg: CameraTransportBudgetConfig) -> Self {
        Self {
            cfg: cfg.normalized(),
            lat_ring: [0u32; W],
            size_ring: [0u32; W],
            head: 0,
            count: 0,
            lifetime_samples: 0,
            lifetime_max_lat_us: 0,
            peak_frame_bytes: 0,
        }
    }

    #[inline]
    pub const fn config(&self) -> &CameraTransportBudgetConfig {
        &self.cfg
    }

    #[inline]
    pub fn set_config(&mut self, cfg: CameraTransportBudgetConfig) {
        self.cfg = cfg.normalized();
    }

    /// Clears recorded sliding windows and peak counters while keeping `cfg`.
    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    /// Convenience wrapper accepting a [`CameraTransportSample`].
    #[inline]
    pub fn record_sample(&mut self, sample: CameraTransportSample) -> CameraTransportLimiter {
        self.record(sample.detector_latency_us, sample.observed_frame_bytes)
    }

    /// Records one frame's detector latency and optional wire frame byte size (`0` = nominal),
    /// returning the instant [`CameraTransportLimiter`] for this observation.
    pub fn record(
        &mut self,
        detector_latency_us: u32,
        observed_frame_bytes: u32,
    ) -> CameraTransportLimiter {
        let frame_bytes = if observed_frame_bytes > 0 {
            observed_frame_bytes
        } else {
            self.cfg
                .encoding
                .nominal_frame_bytes(self.cfg.width, self.cfg.height)
        };
        if W > 0 {
            self.lat_ring[self.head] = detector_latency_us;
            self.size_ring[self.head] = frame_bytes;
            self.head = (self.head + 1) % W;
            if self.count < W {
                self.count += 1;
            }
        }
        self.lifetime_samples = self.lifetime_samples.saturating_add(1);
        if detector_latency_us > self.lifetime_max_lat_us {
            self.lifetime_max_lat_us = detector_latency_us;
        }
        if frame_bytes > self.peak_frame_bytes {
            self.peak_frame_bytes = frame_bytes;
        }
        let (_, _, _, _, limiter) = evaluate_ceilings(&self.cfg, frame_bytes, detector_latency_us);
        limiter
    }

    /// Computes a deterministic point-in-time snapshot with zero heap allocations.
    pub fn snapshot(&self) -> CameraTransportBudgetSnapshot {
        let detector_us = self.detector_stats();
        let nominal = self
            .cfg
            .encoding
            .nominal_frame_bytes(self.cfg.width, self.cfg.height);
        let effective_frame_bytes = if self.count > 0 {
            avg_slice(&self.size_ring[..self.count])
        } else {
            nominal
        };
        let effective_bytes_nz = if effective_frame_bytes == 0 {
            nominal
        } else {
            effective_frame_bytes
        };
        let peak_frame_bytes = if self.peak_frame_bytes > 0 {
            self.peak_frame_bytes
        } else {
            nominal
        };
        let ref_lat = if detector_us.samples > 0 {
            detector_us.avg
        } else {
            0
        };
        let (transport_fps_x10, memory_fps_x10, compute_fps_x10, effective_fps_x10, limiter) =
            evaluate_ceilings(&self.cfg, effective_bytes_nz, ref_lat);
        let headroom_pct = compute_headroom_pct(effective_fps_x10, self.cfg.target_fps_x10);

        CameraTransportBudgetSnapshot {
            transport: self.cfg.transport,
            encoding: self.cfg.encoding,
            limiting_factor: limiter,
            width: self.cfg.width,
            height: self.cfg.height,
            target_fps_x10: self.cfg.target_fps_x10,
            transport_fps_x10,
            memory_fps_x10,
            compute_fps_x10,
            effective_fps_x10,
            headroom_pct,
            transport_bandwidth_kbps: self.cfg.transport_bandwidth_kbps,
            net_memory_bandwidth_kbps: self.cfg.net_memory_bandwidth_kbps(),
            display_scanout_kbps: self.cfg.display_scanout_kbps,
            effective_frame_bytes: effective_bytes_nz,
            peak_frame_bytes,
            detector_us,
        }
    }

    fn detector_stats(&self) -> CamTransportDistStats {
        if self.count == 0 {
            return CamTransportDistStats {
                lifetime_max: self.lifetime_max_lat_us,
                ..CamTransportDistStats::default()
            };
        }
        let mut sorted = [0u32; W];
        let mut i = 0usize;
        while i < self.count {
            sorted[i] = self.lat_ring[i];
            i += 1;
        }
        insertion_sort(&mut sorted[..self.count]);
        let avg = avg_slice(&sorted[..self.count]);
        CamTransportDistStats {
            samples: self.lifetime_samples,
            avg,
            p50: sorted[percentile_idx(self.count, 50)],
            p90: sorted[percentile_idx(self.count, 90)],
            p99: sorted[percentile_idx(self.count, 99)],
            max: sorted[self.count - 1],
            lifetime_max: self.lifetime_max_lat_us,
        }
    }
}

/// Pure 32-bit throughput ceiling in `fps_x10` for `bandwidth_kbps` (`1 kbps = 125 B/s`) and
/// `frame_bytes` (`round(bandwidth_kbps * 1_250 / frame_bytes)`, zero float, zero `div64`).
#[inline]
pub const fn bandwidth_kbps_to_fps_x10(bandwidth_kbps: u32, frame_bytes: u32) -> u16 {
    if bandwidth_kbps == 0 || frame_bytes == 0 {
        return 0;
    }
    let shift = (32 - bandwidth_kbps.leading_zeros()).saturating_sub(20);
    let (k, b) = (bandwidth_kbps >> shift, frame_bytes >> shift);
    if b == 0 {
        return u16::MAX;
    }
    clamp_u16(k.saturating_mul(1_250).saturating_add(b >> 1) / b)
}

/// Memory-bus bytes transferred per frame: DMA write of `wire_frame_bytes` plus detector read of
/// one 8-bit luma plane (`width * height`).
#[inline]
pub const fn memory_bus_bytes_per_frame(wire_frame_bytes: u32, width: u16, height: u16) -> u32 {
    let luma = (width as u32).saturating_mul(height as u32);
    wire_frame_bytes.saturating_add(luma)
}

/// Signed integer headroom percentage relative to `target_fps_x10`, clamped to `-100..=999`.
#[inline]
pub const fn compute_headroom_pct(effective_fps_x10: u16, target_fps_x10: u16) -> i16 {
    if target_fps_x10 == 0 {
        return 0;
    }
    let t = target_fps_x10 as u32;
    let e = effective_fps_x10 as u32;
    if e >= t {
        let pct = (e - t).saturating_mul(100).saturating_add(t >> 1) / t;
        if pct > 999 { 999 } else { pct as i16 }
    } else {
        let pct = (t - e).saturating_mul(100).saturating_add(t >> 1) / t;
        if pct >= 100 { -100 } else { -(pct as i16) }
    }
}

fn evaluate_ceilings(
    cfg: &CameraTransportBudgetConfig,
    wire_frame_bytes: u32,
    detector_latency_us: u32,
) -> (u16, u16, u16, u16, CameraTransportLimiter) {
    let transport_fps_x10 =
        bandwidth_kbps_to_fps_x10(cfg.transport_bandwidth_kbps, wire_frame_bytes);
    let mem_bytes = memory_bus_bytes_per_frame(wire_frame_bytes, cfg.width, cfg.height);
    let memory_fps_x10 = bandwidth_kbps_to_fps_x10(cfg.net_memory_bandwidth_kbps(), mem_bytes);
    let compute_fps_x10 = if detector_latency_us > 0 {
        clamp_u16(period_us_to_fps_x10(detector_latency_us))
    } else {
        0
    };

    let mut effective = lower_u16(transport_fps_x10, memory_fps_x10);
    if detector_latency_us > 0 {
        effective = lower_u16(effective, compute_fps_x10);
    }

    let limiter = if cfg.target_fps_x10 > 0 && effective >= cfg.target_fps_x10 {
        CameraTransportLimiter::TargetMet
    } else if effective == transport_fps_x10 {
        CameraTransportLimiter::TransportBound
    } else if effective == memory_fps_x10 {
        CameraTransportLimiter::MemoryBusBound
    } else {
        CameraTransportLimiter::ComputeBound
    };
    (
        transport_fps_x10,
        memory_fps_x10,
        compute_fps_x10,
        effective,
        limiter,
    )
}

fn avg_slice(slice: &[u32]) -> u32 {
    if slice.is_empty() {
        return 0;
    }
    let (mut avg, mut rem, n) = (0u32, 0u32, slice.len() as u32);
    let mut i = 0usize;
    while i < slice.len() {
        let v = slice[i];
        avg = avg.saturating_add(v / n);
        rem = rem.saturating_add(v % n);
        if rem >= n {
            avg = avg.saturating_add(rem / n);
            rem %= n;
        }
        i += 1;
    }
    if rem.saturating_mul(2) >= n {
        avg = avg.saturating_add(1);
    }
    avg
}

#[inline]
const fn lower_u16(a: u16, b: u16) -> u16 {
    if a <= b { a } else { b }
}

#[inline]
const fn clamp_u16(v: u32) -> u16 {
    if v > u16::MAX as u32 {
        u16::MAX
    } else {
        v as u16
    }
}

#[inline]
const fn percentile_idx(len: usize, pct: usize) -> usize {
    if len <= 1 {
        return 0;
    }
    let idx = (len - 1) * pct / 100;
    if idx >= len { len - 1 } else { idx }
}

fn insertion_sort(slice: &mut [u32]) {
    let mut i = 1usize;
    while i < slice.len() {
        let key = slice[i];
        let mut j = i;
        while j > 0 && slice[j - 1] > key {
            slice[j] = slice[j - 1];
            j -= 1;
        }
        slice[j] = key;
        i += 1;
    }
}
