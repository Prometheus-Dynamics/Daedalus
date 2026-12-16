//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! concurrent outbound media stream encoder monitor ([`McuStreamEncoderMonitor`]).
//!
//! Tracks up to `STREAMS` concurrent outbound encoders in lockstep rolling windows plus lifetime
//! totals: per-stream `frames_encoded`, `frames_skipped`, `bytes_out`, `avg_frame_bytes`,
//! `quality_pct`, `bitrate_kbps`, `compression_ratio_x10`, `skip_rate_permille`; aggregate
//! `total_bitrate_kbps`; lockstep double-buffered [`LogLinearHist`] `encode_us`
//! (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting `min`); non-latching
//! [`EncoderVerdict`] (`Nominal | Backpressure | Saturated`); and zero-`core::fmt`
//! `/v1/encoder/health` JSON via [`write_stream_encoder_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_ENCODER_STREAMS: usize = 4;
pub const DEFAULT_ENCODER_OCTAVES: usize = 16;
pub const DEFAULT_ENCODER_WINDOW: u32 = 120;
pub const DEFAULT_ENCODER_BP_SKIP_PERMILLE: u16 = 50;
pub const DEFAULT_ENCODER_SAT_SKIP_PERMILLE: u16 = 250;
pub const DEFAULT_ENCODER_BP_ENCODE_P99_US: u32 = 8_000;
pub const DEFAULT_ENCODER_SAT_ENCODE_P99_US: u32 = 16_000;
pub const ENCODER_STREAM_TAG_LEN: usize = 12;

/// Non-latching concurrent media encoder health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum EncoderVerdict {
    #[default]
    Nominal = 0,
    Backpressure = 1,
    Saturated = 2,
}

impl EncoderVerdict {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::Backpressure => "backpressure",
            Self::Saturated => "saturated",
        }
    }
}

/// Errors returned by [`McuStreamEncoderMonitor`] stream operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StreamEncoderError {
    InvalidStreamIndex,
}

/// Configuration for [`McuStreamEncoderMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamEncoderConfig {
    pub bp_skip_permille: u16,
    pub sat_skip_permille: u16,
    pub bp_encode_p99_us: u32,
    pub sat_encode_p99_us: u32,
    pub bp_bitrate_kbps: u32,
    pub sat_bitrate_kbps: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for StreamEncoderConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamEncoderConfig {
    pub const fn new() -> Self {
        Self {
            bp_skip_permille: DEFAULT_ENCODER_BP_SKIP_PERMILLE,
            sat_skip_permille: DEFAULT_ENCODER_SAT_SKIP_PERMILLE,
            bp_encode_p99_us: DEFAULT_ENCODER_BP_ENCODE_P99_US,
            sat_encode_p99_us: DEFAULT_ENCODER_SAT_ENCODE_P99_US,
            bp_bitrate_kbps: 0,
            sat_bitrate_kbps: 0,
            window_samples: DEFAULT_ENCODER_WINDOW,
            base_shift: 0,
        }
    }
}

/// Per-frame outbound encode event fed to [`McuStreamEncoderMonitor::record_encode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamEncodeSample {
    pub stream_idx: usize,
    pub raw_bytes: u32,
    pub bytes_out: u32,
    pub encode_us: u32,
    pub quality_pct: u8,
    pub skipped: bool,
    pub now_ms: u32,
}

/// Per-stream or aggregate rolling/lifetime encode counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncoderStreamCounts {
    pub frames_encoded: u32,
    pub frames_skipped: u32,
    pub raw_bytes: u32,
    pub bytes_out: u32,
}

impl EncoderStreamCounts {
    pub const EMPTY: Self = Self {
        frames_encoded: 0,
        frames_skipped: 0,
        raw_bytes: 0,
        bytes_out: 0,
    };

    #[inline]
    pub const fn total_events(&self) -> u32 {
        self.frames_encoded.saturating_add(self.frames_skipped)
    }

    #[inline]
    pub const fn avg_frame_bytes(&self) -> u32 {
        match self.bytes_out.checked_div(self.frames_encoded) {
            Some(v) => v,
            None => 0,
        }
    }

    #[inline]
    pub const fn skip_rate_permille(&self) -> u16 {
        permille_u32(self.frames_skipped, self.total_events())
    }

    #[inline]
    pub const fn compression_ratio_x10(&self) -> u32 {
        compression_ratio_x10_u32(self.raw_bytes, self.bytes_out)
    }

    #[inline]
    fn record(&mut self, raw_bytes: u32, bytes_out: u32, skipped: bool) {
        if skipped {
            self.frames_skipped = self.frames_skipped.saturating_add(1);
        } else {
            self.frames_encoded = self.frames_encoded.saturating_add(1);
            self.raw_bytes = self.raw_bytes.saturating_add(raw_bytes);
            self.bytes_out = self.bytes_out.saturating_add(bytes_out);
        }
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` encode latency summary (strictly
/// omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncoderDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl EncoderDistStats {
    #[inline]
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Point-in-time snapshot of one concurrent outbound encoder stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncoderStreamSnapshot {
    pub index: u8,
    pub enabled: bool,
    pub tag: [u8; ENCODER_STREAM_TAG_LEN],
    pub tag_len: u8,
    pub frames_encoded: u32,
    pub frames_skipped: u32,
    pub bytes_out: u32,
    pub avg_frame_bytes: u32,
    pub quality_pct: u8,
    pub bitrate_kbps: u32,
    pub compression_ratio_x10: u32,
    pub skip_rate_permille: u16,
    pub lifetime: EncoderStreamCounts,
}

impl EncoderStreamSnapshot {
    #[inline]
    pub fn tag_str(&self) -> &str {
        let len = (self.tag_len as usize).min(ENCODER_STREAM_TAG_LEN);
        core::str::from_utf8(&self.tag[..len]).unwrap_or("enc")
    }
}

/// Complete point-in-time snapshot of [`McuStreamEncoderMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamEncoderHealthSnapshot<const STREAMS: usize = DEFAULT_ENCODER_STREAMS> {
    pub verdict: EncoderVerdict,
    pub window_samples: u32,
    pub windows_completed: u32,
    pub enabled_streams: u8,
    pub total_frames_encoded: u32,
    pub total_frames_skipped: u32,
    pub total_bytes_out: u32,
    pub skip_rate_permille: u16,
    pub total_bitrate_kbps: u32,
    pub lifetime: EncoderStreamCounts,
    pub encode_us: EncoderDistStats,
    pub streams: [EncoderStreamSnapshot; STREAMS],
}

impl<const STREAMS: usize> StreamEncoderHealthSnapshot<STREAMS> {
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_stream_encoder_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StreamSlot {
    enabled: bool,
    tag: [u8; ENCODER_STREAM_TAG_LEN],
    tag_len: u8,
    quality_pct: u8,
    active: EncoderStreamCounts,
    published: EncoderStreamCounts,
    lifetime: EncoderStreamCounts,
}

impl StreamSlot {
    const EMPTY: Self = Self {
        enabled: false,
        tag: [0u8; ENCODER_STREAM_TAG_LEN],
        tag_len: 0,
        quality_pct: 0,
        active: EncoderStreamCounts::EMPTY,
        published: EncoderStreamCounts::EMPTY,
        lifetime: EncoderStreamCounts::EMPTY,
    };
}

/// Sanitizes `raw` into up to [`ENCODER_STREAM_TAG_LEN`] JSON-safe ASCII bytes (`[a-z0-9_-]`).
pub const fn sanitize_encoder_stream_tag(raw: &[u8]) -> ([u8; ENCODER_STREAM_TAG_LEN], u8) {
    let mut out = [0u8; ENCODER_STREAM_TAG_LEN];
    let (mut len, mut i) = (0usize, 0usize);
    while i < raw.len() && len < ENCODER_STREAM_TAG_LEN {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else if matches!(b, b' ' | b'.' | b'/' | b':') {
            b'_'
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    if len == 0 {
        return (*b"enc\0\0\0\0\0\0\0\0\0", 3);
    }
    (out, len as u8)
}

const fn default_stream_tag(idx: usize) -> ([u8; ENCODER_STREAM_TAG_LEN], u8) {
    let mut out = *b"enc00\0\0\0\0\0\0\0";
    if idx < 10 {
        out[3] = b'0' + idx as u8;
        (out, 4)
    } else {
        out[3] = b'0' + ((idx / 10) % 10) as u8;
        out[4] = b'0' + (idx % 10) as u8;
        (out, 5)
    }
}

/// Zero-alloc `#![no_std]` concurrent outbound media stream encoder monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuStreamEncoderMonitor<
    const STREAMS: usize = DEFAULT_ENCODER_STREAMS,
    const OCTAVES: usize = DEFAULT_ENCODER_OCTAVES,
> {
    cfg: StreamEncoderConfig,
    windows_completed: u32,
    active_has_start: bool,
    active_start_ms: u32,
    active_end_ms: u32,
    published_elapsed_ms: u32,
    encode_lifetime_max_us: u32,
    active_agg: EncoderStreamCounts,
    published_agg: EncoderStreamCounts,
    lifetime_agg: EncoderStreamCounts,
    active_encode: LogLinearHist<OCTAVES>,
    published_encode: LogLinearHist<OCTAVES>,
    streams: [StreamSlot; STREAMS],
}

impl Default for McuStreamEncoderMonitor<DEFAULT_ENCODER_STREAMS, DEFAULT_ENCODER_OCTAVES> {
    fn default() -> Self {
        Self::new(StreamEncoderConfig::default())
    }
}

impl<const STREAMS: usize, const OCTAVES: usize> McuStreamEncoderMonitor<STREAMS, OCTAVES> {
    pub const fn new(cfg: StreamEncoderConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            windows_completed: 0,
            active_has_start: false,
            active_start_ms: 0,
            active_end_ms: 0,
            published_elapsed_ms: 0,
            encode_lifetime_max_us: 0,
            active_agg: EncoderStreamCounts::EMPTY,
            published_agg: EncoderStreamCounts::EMPTY,
            lifetime_agg: EncoderStreamCounts::EMPTY,
            active_encode: h,
            published_encode: h,
            streams: [StreamSlot::EMPTY; STREAMS],
        }
    }

    #[inline]
    pub const fn config(&self) -> &StreamEncoderConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: StreamEncoderConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn register_stream(
        &mut self,
        stream_idx: usize,
        tag: &[u8],
    ) -> Result<(), StreamEncoderError> {
        if stream_idx >= STREAMS {
            return Err(StreamEncoderError::InvalidStreamIndex);
        }
        let (clean, len) = sanitize_encoder_stream_tag(tag);
        let slot = &mut self.streams[stream_idx];
        slot.enabled = true;
        slot.tag = clean;
        slot.tag_len = len;
        Ok(())
    }

    pub fn disable_stream(&mut self, stream_idx: usize) -> Result<(), StreamEncoderError> {
        if stream_idx >= STREAMS {
            return Err(StreamEncoderError::InvalidStreamIndex);
        }
        self.streams[stream_idx].enabled = false;
        Ok(())
    }

    pub fn record_encode(
        &mut self,
        s: StreamEncodeSample,
    ) -> Result<EncoderVerdict, StreamEncoderError> {
        if s.stream_idx >= STREAMS {
            return Err(StreamEncoderError::InvalidStreamIndex);
        }
        if !self.active_has_start {
            self.active_start_ms = s.now_ms;
            self.active_has_start = true;
        }
        self.active_end_ms = s.now_ms;

        let slot = &mut self.streams[s.stream_idx];
        if !slot.enabled {
            slot.enabled = true;
            if slot.tag_len == 0 {
                let (tag, len) = default_stream_tag(s.stream_idx);
                slot.tag = tag;
                slot.tag_len = len;
            }
        }
        slot.quality_pct = if s.quality_pct > 100 {
            100
        } else {
            s.quality_pct
        };
        slot.active.record(s.raw_bytes, s.bytes_out, s.skipped);
        slot.lifetime.record(s.raw_bytes, s.bytes_out, s.skipped);
        self.active_agg.record(s.raw_bytes, s.bytes_out, s.skipped);
        self.lifetime_agg
            .record(s.raw_bytes, s.bytes_out, s.skipped);

        if !s.skipped {
            self.active_encode.record(s.encode_us);
            if s.encode_us > self.encode_lifetime_max_us {
                self.encode_lifetime_max_us = s.encode_us;
            }
        }

        if self.active_agg.total_events() >= self.cfg.window_samples {
            self.published_agg = self.active_agg;
            self.active_agg = EncoderStreamCounts::EMPTY;
            self.published_elapsed_ms = elapsed_ms_since(self.active_end_ms, self.active_start_ms);
            self.active_start_ms = self.active_end_ms;
            self.published_encode = self.active_encode;
            self.active_encode.reset();
            for sl in &mut self.streams {
                sl.published = sl.active;
                sl.active = EncoderStreamCounts::EMPTY;
            }
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        Ok(self.verdict())
    }

    #[inline]
    pub fn verdict(&self) -> EncoderVerdict {
        let agg = self.window_agg();
        let elapsed_ms = self.window_elapsed_ms();
        let enc = EncoderDistStats::from_hist(self.current_enc(), self.encode_lifetime_max_us);
        let total_kbps = bitrate_kbps_u32(agg.bytes_out, elapsed_ms);
        classify_verdict(&self.cfg, &agg, &enc, total_kbps)
    }

    pub fn snapshot(&self) -> StreamEncoderHealthSnapshot<STREAMS> {
        let use_pub = self.windows_completed > 0;
        let agg = self.window_agg();
        let elapsed_ms = self.window_elapsed_ms();
        let enc = EncoderDistStats::from_hist(self.current_enc(), self.encode_lifetime_max_us);
        let total_kbps = bitrate_kbps_u32(agg.bytes_out, elapsed_ms);

        let mut out = [EncoderStreamSnapshot::default(); STREAMS];
        let mut enabled_streams = 0u8;
        for (i, slot) in self.streams.iter().enumerate() {
            if slot.enabled {
                enabled_streams = enabled_streams.saturating_add(1);
            }
            let wc = if use_pub { slot.published } else { slot.active };
            out[i] = EncoderStreamSnapshot {
                index: i as u8,
                enabled: slot.enabled,
                tag: slot.tag,
                tag_len: slot.tag_len,
                frames_encoded: wc.frames_encoded,
                frames_skipped: wc.frames_skipped,
                bytes_out: wc.bytes_out,
                avg_frame_bytes: wc.avg_frame_bytes(),
                quality_pct: slot.quality_pct,
                bitrate_kbps: bitrate_kbps_u32(wc.bytes_out, elapsed_ms),
                compression_ratio_x10: wc.compression_ratio_x10(),
                skip_rate_permille: wc.skip_rate_permille(),
                lifetime: slot.lifetime,
            };
        }

        StreamEncoderHealthSnapshot {
            verdict: classify_verdict(&self.cfg, &agg, &enc, total_kbps),
            window_samples: self.cfg.window_samples,
            windows_completed: self.windows_completed,
            enabled_streams,
            total_frames_encoded: agg.frames_encoded,
            total_frames_skipped: agg.frames_skipped,
            total_bytes_out: agg.bytes_out,
            skip_rate_permille: agg.skip_rate_permille(),
            total_bitrate_kbps: total_kbps,
            lifetime: self.lifetime_agg,
            encode_us: enc,
            streams: out,
        }
    }

    pub fn reset(&mut self) {
        let mut fresh = Self::new(self.cfg);
        for (dst, src) in fresh.streams.iter_mut().zip(self.streams.iter()) {
            dst.enabled = src.enabled;
            dst.tag = src.tag;
            dst.tag_len = src.tag_len;
        }
        *self = fresh;
    }

    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_stream_encoder_health_json(&self.snapshot(), out)
    }

    const fn window_agg(&self) -> EncoderStreamCounts {
        if self.windows_completed > 0 {
            self.published_agg
        } else {
            self.active_agg
        }
    }

    const fn window_elapsed_ms(&self) -> u32 {
        if self.windows_completed > 0 {
            self.published_elapsed_ms
        } else if self.active_has_start {
            elapsed_ms_since(self.active_end_ms, self.active_start_ms)
        } else {
            0
        }
    }

    const fn current_enc(&self) -> &LogLinearHist<OCTAVES> {
        if self.windows_completed > 0 {
            &self.published_encode
        } else {
            &self.active_encode
        }
    }
}

const fn clamp_pm(v: u16) -> u16 {
    if v > 1_000 { 1_000 } else { v }
}

const fn sanitize_config(mut cfg: StreamEncoderConfig) -> StreamEncoderConfig {
    cfg.bp_skip_permille = clamp_pm(cfg.bp_skip_permille);
    cfg.sat_skip_permille = clamp_pm(cfg.sat_skip_permille);
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn permille_u32(num: u32, den: u32) -> u16 {
    if den == 0 {
        return 0;
    }
    if num >= den {
        return 1_000;
    }
    let pm = if num <= (u32::MAX / 1_000) {
        (num * 1_000) / den
    } else {
        match ((num >> 10) * 1_000).checked_div(den >> 10) {
            Some(v) => v,
            None => 0,
        }
    };
    if pm > 1_000 { 1_000 } else { pm as u16 }
}

/// Pure 32-bit bitrate in kbps (`bytes_out * 8 / elapsed_ms`).
#[inline]
pub const fn bitrate_kbps_u32(bytes_out: u32, elapsed_ms: u32) -> u32 {
    if bytes_out == 0 {
        return 0;
    }
    if bytes_out <= (u32::MAX / 8) {
        match (bytes_out * 8).checked_div(elapsed_ms) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match bytes_out.checked_div(elapsed_ms) {
            Some(q) => q.saturating_mul(8),
            None => 0,
        }
    }
}

/// Pure 32-bit compression ratio in tenths (`raw_bytes * 10 / encoded_bytes`).
#[inline]
pub const fn compression_ratio_x10_u32(raw_bytes: u32, encoded_bytes: u32) -> u32 {
    if raw_bytes == 0 {
        return 0;
    }
    if raw_bytes <= (u32::MAX / 10) {
        match (raw_bytes * 10).checked_div(encoded_bytes) {
            Some(v) => v,
            None => 0,
        }
    } else {
        match raw_bytes.checked_div(encoded_bytes) {
            Some(q) => q.saturating_mul(10),
            None => 0,
        }
    }
}

const fn hits(val: u32, threshold: u32) -> bool {
    threshold > 0 && val >= threshold
}

const fn classify_verdict(
    cfg: &StreamEncoderConfig,
    agg: &EncoderStreamCounts,
    enc: &EncoderDistStats,
    total_kbps: u32,
) -> EncoderVerdict {
    if agg.total_events() == 0 {
        return EncoderVerdict::Nominal;
    }
    let skip_pm = agg.skip_rate_permille() as u32;
    let has_enc = enc.samples > 0;
    if hits(skip_pm, cfg.sat_skip_permille as u32)
        || (has_enc && hits(enc.p99, cfg.sat_encode_p99_us))
        || hits(total_kbps, cfg.sat_bitrate_kbps)
    {
        return EncoderVerdict::Saturated;
    }
    if hits(skip_pm, cfg.bp_skip_permille as u32)
        || (has_enc && hits(enc.p99, cfg.bp_encode_p99_us))
        || hits(total_kbps, cfg.bp_bitrate_kbps)
    {
        EncoderVerdict::Backpressure
    } else {
        EncoderVerdict::Nominal
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_stream_entry(
    w: &mut ByteWriter<'_>,
    s: &EncoderStreamSnapshot,
) -> Result<(), WebFrameError> {
    let skip_pm = u32::from(s.skip_rate_permille);
    w.bytes(b"{\"index\":")?;
    w.u32(u32::from(s.index))?;
    w.bytes(b",\"tag\":\"")?;
    w.bytes(s.tag_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"frames_encoded\":", s.frames_encoded),
            (b",\"frames_skipped\":", s.frames_skipped),
            (b",\"bytes_out\":", s.bytes_out),
            (b",\"avg_frame_bytes\":", s.avg_frame_bytes),
            (b",\"quality_pct\":", u32::from(s.quality_pct)),
            (b",\"bitrate_kbps\":", s.bitrate_kbps),
            (b",\"compression_ratio_x10\":", s.compression_ratio_x10),
            (b",\"skip_rate_permille\":", skip_pm),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`StreamEncoderHealthSnapshot`] suitable for `/v1/encoder/health` (strictly omitting any
/// `min` keys).
pub fn write_stream_encoder_health_json<const STREAMS: usize>(
    snap: &StreamEncoderHealthSnapshot<STREAMS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let skip_pm = u32::from(snap.skip_rate_permille);
    let lt = &snap.lifetime;
    let lt_skip = u32::from(lt.skip_rate_permille());
    let d = &snap.encode_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"window_samples\":", snap.window_samples),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"enabled_streams\":", u32::from(snap.enabled_streams)),
            (b",\"total_frames_encoded\":", snap.total_frames_encoded),
            (b",\"total_frames_skipped\":", snap.total_frames_skipped),
            (b",\"total_bytes_out\":", snap.total_bytes_out),
            (b",\"skip_rate_permille\":", skip_pm),
            (b",\"total_bitrate_kbps\":", snap.total_bitrate_kbps),
            (b",\"lifetime\":{\"frames_encoded\":", lt.frames_encoded),
            (b",\"frames_skipped\":", lt.frames_skipped),
            (b",\"bytes_out\":", lt.bytes_out),
            (b",\"avg_frame_bytes\":", lt.avg_frame_bytes()),
            (b",\"compression_ratio_x10\":", lt.compression_ratio_x10()),
            (b",\"skip_rate_permille\":", lt_skip),
            (b"},\"encode_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"},\"streams\":[")?;
    let mut first = true;
    for s in &snap.streams {
        if !s.enabled {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_stream_entry(w, s)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
