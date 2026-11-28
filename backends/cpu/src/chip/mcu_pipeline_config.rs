//! Zero-alloc, zero-`unsafe`, zero-float, zero-`core::fmt` `#![no_std]` typed hot-reconfig
//! parameter table ([`McuPipelineConfig`], [`PipelineConfigPatch`], [`HotReconfigTable`]) with an
//! atomic generation counter for tear-free frame-boundary pipeline updates (`PATCH /v1/pipelines/{id}`).

use core::hint::spin_loop;
use core::sync::atomic::{AtomicU32, Ordering, fence};

use super::web_frame::{ByteWriter, WebFrameError};

/// Validation or parse failure when applying a live pipeline configuration or patch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PipelineConfigError {
    /// `dictionary` exceeded [`McuPipelineConfig::MAX_DICTIONARY`].
    InvalidDictionary,
    /// `tag_size_mm` was outside `[MIN_TAG_SIZE_MM, MAX_TAG_SIZE_MM]`.
    InvalidTagSizeMm,
    /// `min_perimeter_permille` exceeded `1000`.
    InvalidMinPerimeter,
    /// `ar_cubes_max` exceeded [`McuPipelineConfig::MAX_AR_CUBES`].
    InvalidArCubesMax,
    /// `preview_quality` was outside `[1, 100]`.
    InvalidPreviewQuality,
    /// Malformed JSON patch payload.
    MalformedPatch,
    /// Unknown parameter key in a patch payload.
    UnknownField,
}

/// Typed hot-reconfigurable MCU pipeline parameter table (packs losslessly into `2 * u32`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct McuPipelineConfig {
    pub enabled: bool,
    pub dictionary: u8,
    pub tag_size_mm: u16,
    pub min_perimeter_permille: u16,
    pub ar_cubes_max: u8,
    pub preview_quality: u8,
}

impl Default for McuPipelineConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl McuPipelineConfig {
    pub const MAX_DICTIONARY: u8 = 15;
    pub const MIN_TAG_SIZE_MM: u16 = 1;
    pub const MAX_TAG_SIZE_MM: u16 = 10_000;
    pub const MAX_MIN_PERIMETER_PERMILLE: u16 = 1_000;
    pub const MAX_AR_CUBES: u8 = 32;
    pub const MIN_PREVIEW_QUALITY: u8 = 1;
    pub const MAX_PREVIEW_QUALITY: u8 = 100;

    /// Safe baseline configuration (`enabled=true`, `dictionary=0`, `tag_size_mm=165`,
    /// `min_perimeter_permille=40`, `ar_cubes_max=4`, `preview_quality=75`).
    pub const DEFAULT: Self = Self {
        enabled: true,
        dictionary: 0,
        tag_size_mm: 165,
        min_perimeter_permille: 40,
        ar_cubes_max: 4,
        preview_quality: 75,
    };

    /// Validates all fields against hardware-safe bounds.
    pub const fn validate(&self) -> Result<(), PipelineConfigError> {
        if self.dictionary > Self::MAX_DICTIONARY {
            return Err(PipelineConfigError::InvalidDictionary);
        }
        if self.tag_size_mm < Self::MIN_TAG_SIZE_MM || self.tag_size_mm > Self::MAX_TAG_SIZE_MM {
            return Err(PipelineConfigError::InvalidTagSizeMm);
        }
        if self.min_perimeter_permille > Self::MAX_MIN_PERIMETER_PERMILLE {
            return Err(PipelineConfigError::InvalidMinPerimeter);
        }
        if self.ar_cubes_max > Self::MAX_AR_CUBES {
            return Err(PipelineConfigError::InvalidArCubesMax);
        }
        if self.preview_quality < Self::MIN_PREVIEW_QUALITY
            || self.preview_quality > Self::MAX_PREVIEW_QUALITY
        {
            return Err(PipelineConfigError::InvalidPreviewQuality);
        }
        Ok(())
    }

    #[inline]
    pub(crate) const fn pack(self) -> (u32, u32) {
        let w0 = (self.enabled as u32)
            | ((self.dictionary as u32) << 1)
            | ((self.ar_cubes_max as u32) << 9)
            | ((self.preview_quality as u32) << 17);
        let w1 = (self.tag_size_mm as u32) | ((self.min_perimeter_permille as u32) << 16);
        (w0, w1)
    }

    #[inline]
    pub(crate) const fn unpack(w0: u32, w1: u32) -> Self {
        Self {
            enabled: (w0 & 1) != 0,
            dictionary: ((w0 >> 1) & 0xff) as u8,
            ar_cubes_max: ((w0 >> 9) & 0xff) as u8,
            preview_quality: ((w0 >> 17) & 0xff) as u8,
            tag_size_mm: (w1 & 0xffff) as u16,
            min_perimeter_permille: ((w1 >> 16) & 0xffff) as u16,
        }
    }
}

/// Partial hot-reconfiguration patch (e.g. from `PATCH /v1/pipelines/{id}`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PipelineConfigPatch {
    pub enabled: Option<bool>,
    pub dictionary: Option<u8>,
    pub tag_size_mm: Option<u16>,
    pub min_perimeter_permille: Option<u16>,
    pub ar_cubes_max: Option<u8>,
    pub preview_quality: Option<u8>,
}

impl PipelineConfigPatch {
    pub const EMPTY: Self = Self {
        enabled: None,
        dictionary: None,
        tag_size_mm: None,
        min_perimeter_permille: None,
        ar_cubes_max: None,
        preview_quality: None,
    };

    pub const fn with_enabled(mut self, v: bool) -> Self {
        self.enabled = Some(v);
        self
    }

    pub const fn with_dictionary(mut self, v: u8) -> Self {
        self.dictionary = Some(v);
        self
    }

    pub const fn with_tag_size_mm(mut self, v: u16) -> Self {
        self.tag_size_mm = Some(v);
        self
    }

    pub const fn with_min_perimeter_permille(mut self, v: u16) -> Self {
        self.min_perimeter_permille = Some(v);
        self
    }

    pub const fn with_ar_cubes_max(mut self, v: u8) -> Self {
        self.ar_cubes_max = Some(v);
        self
    }

    pub const fn with_preview_quality(mut self, v: u8) -> Self {
        self.preview_quality = Some(v);
        self
    }

    /// Merges non-`None` fields onto `base` and validates the resulting [`McuPipelineConfig`].
    pub const fn apply_to(
        &self,
        base: McuPipelineConfig,
    ) -> Result<McuPipelineConfig, PipelineConfigError> {
        let next = McuPipelineConfig {
            enabled: match self.enabled {
                Some(v) => v,
                None => base.enabled,
            },
            dictionary: match self.dictionary {
                Some(v) => v,
                None => base.dictionary,
            },
            tag_size_mm: match self.tag_size_mm {
                Some(v) => v,
                None => base.tag_size_mm,
            },
            min_perimeter_permille: match self.min_perimeter_permille {
                Some(v) => v,
                None => base.min_perimeter_permille,
            },
            ar_cubes_max: match self.ar_cubes_max {
                Some(v) => v,
                None => base.ar_cubes_max,
            },
            preview_quality: match self.preview_quality {
                Some(v) => v,
                None => base.preview_quality,
            },
        };
        match next.validate() {
            Ok(()) => Ok(next),
            Err(e) => Err(e),
        }
    }

    /// Zero-alloc, zero-`core::fmt` parser for flat JSON patch objects such as
    /// `{"enabled":true,"dictionary":2,"tag_size_mm":165,"min_perimeter_permille":45,"ar_cubes_max":6,"preview_quality":80}`.
    pub fn parse_json_no_std(raw: &[u8]) -> Result<Self, PipelineConfigError> {
        let mut p = JsonSlice::new(raw);
        p.skip_ws();
        p.expect_byte(b'{')?;
        p.skip_ws();

        let mut patch = Self::EMPTY;
        if p.peek() == Some(b'}') {
            p.pos += 1;
            p.skip_ws();
            return if p.pos == p.buf.len() {
                Ok(patch)
            } else {
                Err(PipelineConfigError::MalformedPatch)
            };
        }

        loop {
            p.skip_ws();
            let key = p.parse_ascii_key()?;
            p.skip_ws();
            p.expect_byte(b':')?;
            p.skip_ws();

            if key == b"enabled" {
                patch.enabled = Some(p.parse_bool()?);
            } else if key == b"dictionary" {
                let v = p.parse_u32()?;
                patch.dictionary =
                    Some(u8::try_from(v).map_err(|_| PipelineConfigError::InvalidDictionary)?);
            } else if key == b"tag_size_mm" {
                let v = p.parse_u32()?;
                patch.tag_size_mm =
                    Some(u16::try_from(v).map_err(|_| PipelineConfigError::InvalidTagSizeMm)?);
            } else if key == b"min_perimeter_permille" {
                let v = p.parse_u32()?;
                patch.min_perimeter_permille =
                    Some(u16::try_from(v).map_err(|_| PipelineConfigError::InvalidMinPerimeter)?);
            } else if key == b"ar_cubes_max" {
                let v = p.parse_u32()?;
                patch.ar_cubes_max =
                    Some(u8::try_from(v).map_err(|_| PipelineConfigError::InvalidArCubesMax)?);
            } else if key == b"preview_quality" {
                let v = p.parse_u32()?;
                patch.preview_quality =
                    Some(u8::try_from(v).map_err(|_| PipelineConfigError::InvalidPreviewQuality)?);
            } else {
                return Err(PipelineConfigError::UnknownField);
            }

            p.skip_ws();
            match p.peek() {
                Some(b',') => p.pos += 1,
                Some(b'}') => {
                    p.pos += 1;
                    break;
                }
                _ => return Err(PipelineConfigError::MalformedPatch),
            }
        }
        p.skip_ws();
        if p.pos != p.buf.len() {
            return Err(PipelineConfigError::MalformedPatch);
        }
        Ok(patch)
    }
}

/// Zero-`unsafe`, 12-byte lock-free seqlock table holding [`McuPipelineConfig`] and its atomic
/// generation counter (`const fn` constructible for `static` placement).
///
/// Control handlers (`PATCH /v1/pipelines/{id}`) publish validated updates through
/// [`Self::apply_patch`] / [`Self::apply_patch_json`], while the pipeline loop samples a tear-free
/// snapshot at each frame boundary via [`super::McuPipelineRunner::sync_config`].
pub struct HotReconfigTable {
    /// Even = stable (`generation = seq >> 1`), odd = writer update in progress.
    seq: AtomicU32,
    word0: AtomicU32,
    word1: AtomicU32,
}

impl Default for HotReconfigTable {
    fn default() -> Self {
        Self::new(McuPipelineConfig::DEFAULT)
    }
}

impl HotReconfigTable {
    /// Creates a table initialized to `initial` at generation `0`.
    pub const fn new(initial: McuPipelineConfig) -> Self {
        let (w0, w1) = initial.pack();
        Self {
            seq: AtomicU32::new(0),
            word0: AtomicU32::new(w0),
            word1: AtomicU32::new(w1),
        }
    }

    /// Current committed generation counter (`0, 1, 2, ...`).
    #[inline]
    pub fn generation(&self) -> u32 {
        self.seq.load(Ordering::Acquire) >> 1
    }

    /// Loads a tear-free `(generation, McuPipelineConfig)` snapshot (lock-free, zero `unsafe`).
    pub fn load(&self) -> (u32, McuPipelineConfig) {
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                spin_loop();
                continue;
            }
            let w0 = self.word0.load(Ordering::Relaxed);
            let w1 = self.word1.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Acquire);
            if s1 == s2 {
                return (s1 >> 1, McuPipelineConfig::unpack(w0, w1));
            }
        }
    }

    /// Validates and atomically publishes a complete [`McuPipelineConfig`], returning the new
    /// generation counter.
    pub fn publish(&self, cfg: McuPipelineConfig) -> Result<u32, PipelineConfigError> {
        cfg.validate()?;
        let (w0, w1) = cfg.pack();
        let start = self.begin_write();
        self.word0.store(w0, Ordering::Relaxed);
        self.word1.store(w1, Ordering::Relaxed);
        let next = start.wrapping_add(2);
        self.seq.store(next, Ordering::Release);
        Ok(next >> 1)
    }

    /// Atomically applies a partial [`PipelineConfigPatch`] to the current configuration,
    /// validating before committing. Invalid patches leave the table and generation unchanged.
    pub fn apply_patch(
        &self,
        patch: &PipelineConfigPatch,
    ) -> Result<(u32, McuPipelineConfig), PipelineConfigError> {
        let start = self.begin_write();
        let cur = McuPipelineConfig::unpack(
            self.word0.load(Ordering::Relaxed),
            self.word1.load(Ordering::Relaxed),
        );
        match patch.apply_to(cur) {
            Ok(next_cfg) => {
                let (w0, w1) = next_cfg.pack();
                self.word0.store(w0, Ordering::Relaxed);
                self.word1.store(w1, Ordering::Relaxed);
                let next = start.wrapping_add(2);
                self.seq.store(next, Ordering::Release);
                Ok((next >> 1, next_cfg))
            }
            Err(err) => {
                // Restore even sequence without advancing generation.
                self.seq.store(start, Ordering::Release);
                Err(err)
            }
        }
    }

    /// Parses a flat JSON patch body (`PATCH /v1/pipelines/{id}`) and applies it atomically.
    pub fn apply_patch_json(
        &self,
        json: &[u8],
    ) -> Result<(u32, McuPipelineConfig), PipelineConfigError> {
        let patch = PipelineConfigPatch::parse_json_no_std(json)?;
        self.apply_patch(&patch)
    }

    #[cfg(target_has_atomic = "32")]
    fn begin_write(&self) -> u32 {
        loop {
            let cur = self.seq.load(Ordering::Acquire);
            if (cur & 1) != 0 {
                spin_loop();
                continue;
            }
            if self
                .seq
                .compare_exchange_weak(
                    cur,
                    cur.wrapping_add(1),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return cur;
            }
        }
    }

    #[cfg(not(target_has_atomic = "32"))]
    fn begin_write(&self) -> u32 {
        let cur = self.seq.load(Ordering::Relaxed) & !1;
        self.seq.store(cur.wrapping_add(1), Ordering::Release);
        cur
    }
}

/// Parses a bare-metal REST pipeline path `/v1/pipelines/<id>` into its numeric `u16` pipeline
/// identifier, strictly rejecting query suffixes, traversal, or non-digit characters.
pub fn parse_patch_pipeline_path(path: &[u8]) -> Option<u16> {
    const PREFIX: &[u8] = b"/v1/pipelines/";
    if path.len() <= PREFIX.len() || !path.starts_with(PREFIX) {
        return None;
    }
    let digits = &path[PREFIX.len()..];
    let mut acc: u32 = 0;
    let mut i = 0;
    while i < digits.len() {
        let b = digits[i];
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u32::from(b - b'0'))?;
        if acc > u32::from(u16::MAX) {
            return None;
        }
        i += 1;
    }
    Some(acc as u16)
}

pub(super) fn write_config_json(
    w: &mut ByteWriter<'_>,
    c: &McuPipelineConfig,
) -> Result<(), WebFrameError> {
    w.bytes(b"{\"enabled\":")?;
    w.bool_lit(c.enabled)?;
    w.bytes(b",\"dictionary\":")?;
    w.u32(u32::from(c.dictionary))?;
    w.bytes(b",\"tag_size_mm\":")?;
    w.u32(u32::from(c.tag_size_mm))?;
    w.bytes(b",\"min_perimeter_permille\":")?;
    w.u32(u32::from(c.min_perimeter_permille))?;
    w.bytes(b",\"ar_cubes_max\":")?;
    w.u32(u32::from(c.ar_cubes_max))?;
    w.bytes(b",\"preview_quality\":")?;
    w.u32(u32::from(c.preview_quality))?;
    w.byte(b'}')
}

struct JsonSlice<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> JsonSlice<'a> {
    #[inline]
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        if self.pos < self.buf.len() {
            Some(self.buf[self.pos])
        } else {
            None
        }
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn expect_byte(&mut self, expected: u8) -> Result<(), PipelineConfigError> {
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            Err(PipelineConfigError::MalformedPatch)
        }
    }

    fn parse_ascii_key(&mut self) -> Result<&'a [u8], PipelineConfigError> {
        self.expect_byte(b'"')?;
        let start = self.pos;
        while let Some(b) = self.peek() {
            if b == b'"' {
                let key = &self.buf[start..self.pos];
                self.pos += 1;
                return Ok(key);
            }
            if !(b.is_ascii_alphanumeric() || b == b'_') {
                return Err(PipelineConfigError::MalformedPatch);
            }
            self.pos += 1;
        }
        Err(PipelineConfigError::MalformedPatch)
    }

    fn parse_bool(&mut self) -> Result<bool, PipelineConfigError> {
        let rest = &self.buf[self.pos..];
        if rest.len() >= 4 && &rest[..4] == b"true" {
            self.pos += 4;
            Ok(true)
        } else if rest.len() >= 5 && &rest[..5] == b"false" {
            self.pos += 5;
            Ok(false)
        } else {
            Err(PipelineConfigError::MalformedPatch)
        }
    }

    fn parse_u32(&mut self) -> Result<u32, PipelineConfigError> {
        let start = self.pos;
        let mut acc: u32 = 0;
        while let Some(b) = self.peek() {
            if !b.is_ascii_digit() {
                break;
            }
            acc = acc
                .checked_mul(10)
                .and_then(|v| v.checked_add(u32::from(b - b'0')))
                .ok_or(PipelineConfigError::MalformedPatch)?;
            self.pos += 1;
        }
        if self.pos == start {
            return Err(PipelineConfigError::MalformedPatch);
        }
        Ok(acc)
    }
}
