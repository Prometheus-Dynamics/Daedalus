//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! fixed 64-byte CRC-32C compact fleet health beacon ([`McuCompactHealthBeacon`]).
//!
//! Packs the full 16-subsystem [`SystemHealthRollup`] (`active_subsystem_mask: u16` up to
//! `0xFFFF`, `verdict_packed: u32` = `16 × 2-bit` [`SubsystemVerdict`], `health_score_permille`,
//! `overall_verdict`) together with core node runtime metrics (`node_id_hash`, `uptime_s`,
//! `fps_x10`, `det_p50_us`, `det_max_us`, `loop_p50_us`, `loop_p99_us`, `loop_max_us`,
//! `temp_c_x10`, `sram_util_permille`, `active_tags`, `seq`, `flags`, `active_count`,
//! `worst_subsystem_id`) into a single cache-line-sized 64-byte little-endian `"DHB1"` UDP/serial
//! telemetry packet protected by CRC-32C (strictly omitting any `min` fields or JSON keys).

use super::mcu_health_rollup::{
    ROLLUP_SUBSYSTEM_COUNT, RollupSubsystem, SubsystemVerdict, SystemHealthRollup,
};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

/// 4-byte wire magic prefix for compact health beacon packets (`"DHB1"`).
pub const HEALTH_BEACON_MAGIC: [u8; 4] = *b"DHB1";
/// Exact fixed byte length of one encoded [`McuCompactHealthBeacon`] packet (`64 B`).
pub const HEALTH_BEACON_LEN: usize = 64;
/// Sentinel value for `worst_subsystem_id` when no subsystem has an elevated verdict (`0xFF`).
pub const BEACON_WORST_NONE: u8 = 0xFF;
/// Sentinel value for `temp_c_x10` when no temperature reading is available (`i16::MIN`).
pub const BEACON_TEMP_NA: i16 = i16::MIN;

/// Fail-closed decode/encode error for [`McuCompactHealthBeacon`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum HealthBeaconError {
    BufferTooSmall,
    BadMagic,
    BadCrc,
    InvalidVerdict,
    InvalidField,
}

/// Runtime node telemetry metadata paired with [`SystemHealthRollup`] when building a
/// [`McuCompactHealthBeacon`] via [`McuCompactHealthBeacon::from_rollup`] or
/// [`McuCompactHealthBeacon::encode_from_rollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthBeaconMeta {
    pub node_id_hash: u32,
    pub seq: u32,
    pub uptime_s: u32,
    pub fps_x10: u16,
    pub det_p50_us: u32,
    pub det_max_us: u32,
    pub loop_p50_us: u32,
    pub loop_p99_us: u32,
    pub loop_max_us: u32,
    pub temp_c_x10: i16,
    pub sram_util_permille: u16,
    pub active_tags: u8,
    pub flags: u16,
}

impl Default for HealthBeaconMeta {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl HealthBeaconMeta {
    pub const EMPTY: Self = Self {
        node_id_hash: 0,
        seq: 0,
        uptime_s: 0,
        fps_x10: 0,
        det_p50_us: 0,
        det_max_us: 0,
        loop_p50_us: 0,
        loop_p99_us: 0,
        loop_max_us: 0,
        temp_c_x10: BEACON_TEMP_NA,
        sram_util_permille: 0,
        active_tags: 0,
        flags: 0,
    };
}

/// Fixed 64-byte little-endian CRC-32C compact health beacon (`"DHB1"`).
///
/// Wire layout (64 bytes, all multi-byte integers little-endian, naturally aligned):
/// - `0..4`: magic `"DHB1"`
/// - `4..8`: `node_id_hash: u32`
/// - `8..12`: `uptime_s: u32`
/// - `12..14`: `active_subsystem_mask: u16` (16-bit bitmask, up to `0xFFFF`)
/// - `14..16`: `health_score_permille: u16` (`0..=1000`)
/// - `16..20`: `verdict_packed: u32` (`16 × 2-bit` [`SubsystemVerdict`])
/// - `20..22`: `fps_x10: u16`
/// - `22..24`: `temp_c_x10: i16`
/// - `24..28`: `det_p50_us: u32`
/// - `28..32`: `det_max_us: u32`
/// - `32..36`: `loop_p50_us: u32`
/// - `36..40`: `loop_p99_us: u32`
/// - `40..44`: `loop_max_us: u32`
/// - `44..46`: `sram_util_permille: u16` (`0..=1000`)
/// - `46`: `active_tags: u8`
/// - `47`: `overall_verdict: u8` (`0..=3`)
/// - `48..52`: `seq: u32`
/// - `52..54`: `flags: u16`
/// - `54`: `active_count: u8` (`0..=16`, popcount of `active_subsystem_mask`)
/// - `55`: `worst_subsystem_id: u8` (`0..=15` or [`BEACON_WORST_NONE`])
/// - `56..60`: reserved (`[0; 4]`)
/// - `60..64`: `crc32c: u32` (CRC-32C over bytes `0..60`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuCompactHealthBeacon {
    pub node_id_hash: u32,
    pub uptime_s: u32,
    pub active_subsystem_mask: u16,
    pub verdict_packed: u32,
    pub health_score_permille: u16,
    pub fps_x10: u16,
    pub det_p50_us: u32,
    pub det_max_us: u32,
    pub loop_p50_us: u32,
    pub loop_p99_us: u32,
    pub loop_max_us: u32,
    pub temp_c_x10: i16,
    pub sram_util_permille: u16,
    pub active_tags: u8,
    pub overall_verdict: u8,
    pub seq: u32,
    pub flags: u16,
    pub active_count: u8,
    pub worst_subsystem_id: u8,
    pub crc32c: u32,
}

impl Default for McuCompactHealthBeacon {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl McuCompactHealthBeacon {
    pub const EMPTY: Self = Self {
        node_id_hash: 0,
        uptime_s: 0,
        active_subsystem_mask: 0,
        verdict_packed: 0,
        health_score_permille: 1_000,
        fps_x10: 0,
        det_p50_us: 0,
        det_max_us: 0,
        loop_p50_us: 0,
        loop_p99_us: 0,
        loop_max_us: 0,
        temp_c_x10: BEACON_TEMP_NA,
        sram_util_permille: 0,
        active_tags: 0,
        overall_verdict: SubsystemVerdict::Ok as u8,
        seq: 0,
        flags: 0,
        active_count: 0,
        worst_subsystem_id: BEACON_WORST_NONE,
        crc32c: 0,
    };

    /// Constructs a [`McuCompactHealthBeacon`] from an evaluated [`SystemHealthRollup`] and node
    /// runtime [`HealthBeaconMeta`], computing its wire CRC-32C immediately.
    pub fn from_rollup(rollup: &SystemHealthRollup, meta: HealthBeaconMeta) -> Self {
        let worst_subsystem_id = match rollup.worst_subsystem {
            Some(sub) => sub.index() as u8,
            None => BEACON_WORST_NONE,
        };
        let sram_util = if meta.sram_util_permille > 1_000 {
            1_000
        } else {
            meta.sram_util_permille
        };
        let score = if rollup.health_score_permille > 1_000 {
            1_000
        } else {
            rollup.health_score_permille
        };
        let mut beacon = Self {
            node_id_hash: meta.node_id_hash,
            uptime_s: meta.uptime_s,
            active_subsystem_mask: rollup.active_subsystem_mask,
            verdict_packed: pack_rollup_verdicts(rollup),
            health_score_permille: score,
            fps_x10: meta.fps_x10,
            det_p50_us: meta.det_p50_us,
            det_max_us: meta.det_max_us,
            loop_p50_us: meta.loop_p50_us,
            loop_p99_us: meta.loop_p99_us,
            loop_max_us: meta.loop_max_us,
            temp_c_x10: meta.temp_c_x10,
            sram_util_permille: sram_util,
            active_tags: meta.active_tags,
            overall_verdict: rollup.overall as u8,
            seq: meta.seq,
            flags: meta.flags,
            active_count: popcount_u16(rollup.active_subsystem_mask),
            worst_subsystem_id,
            crc32c: 0,
        };
        let mut raw = [0u8; HEALTH_BEACON_LEN];
        beacon.crc32c = fill_wire_buf(&beacon, &mut raw);
        beacon
    }

    /// Builds and encodes a 64-byte CRC-32C beacon directly from a [`SystemHealthRollup`] and
    /// [`HealthBeaconMeta`].
    pub fn encode_from_rollup(
        rollup: &SystemHealthRollup,
        meta: HealthBeaconMeta,
        out: &mut [u8],
    ) -> Result<usize, HealthBeaconError> {
        let beacon = Self::from_rollup(rollup, meta);
        beacon.encode(out)
    }

    /// Encodes this beacon into a fixed 64-byte little-endian `"DHB1"` CRC-32C packet.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, HealthBeaconError> {
        if out.len() < HEALTH_BEACON_LEN {
            return Err(HealthBeaconError::BufferTooSmall);
        }
        if self.overall_verdict > SubsystemVerdict::Critical as u8 {
            return Err(HealthBeaconError::InvalidVerdict);
        }
        if self.health_score_permille > 1_000
            || self.sram_util_permille > 1_000
            || self.active_count != popcount_u16(self.active_subsystem_mask)
            || (self.worst_subsystem_id != BEACON_WORST_NONE
                && usize::from(self.worst_subsystem_id) >= ROLLUP_SUBSYSTEM_COUNT)
        {
            return Err(HealthBeaconError::InvalidField);
        }
        let mut raw = [0u8; HEALTH_BEACON_LEN];
        let _ = fill_wire_buf(self, &mut raw);
        for (dst, &src) in out.iter_mut().zip(raw.iter()) {
            *dst = src;
        }
        Ok(HEALTH_BEACON_LEN)
    }

    /// Fail-closed decoder validating length (`>= 64 B`), `"DHB1"` magic, CRC-32C, reserved bytes,
    /// `overall_verdict`, `health_score_permille`, `sram_util_permille`, `active_count`, and
    /// `worst_subsystem_id`.
    pub fn decode(src: &[u8]) -> Result<Self, HealthBeaconError> {
        if src.len() < HEALTH_BEACON_LEN {
            return Err(HealthBeaconError::BufferTooSmall);
        }
        let mut buf = [0u8; HEALTH_BEACON_LEN];
        for (dst, &b) in buf.iter_mut().zip(src.iter()) {
            *dst = b;
        }
        if buf[0] != HEALTH_BEACON_MAGIC[0]
            || buf[1] != HEALTH_BEACON_MAGIC[1]
            || buf[2] != HEALTH_BEACON_MAGIC[2]
            || buf[3] != HEALTH_BEACON_MAGIC[3]
        {
            return Err(HealthBeaconError::BadMagic);
        }
        let stored_crc = get_le_u32(&buf, 60);
        let actual_crc = crc32c(&buf[..60]);
        if stored_crc != actual_crc {
            return Err(HealthBeaconError::BadCrc);
        }
        if buf[56] != 0 || buf[57] != 0 || buf[58] != 0 || buf[59] != 0 {
            return Err(HealthBeaconError::InvalidField);
        }
        let overall_verdict = buf[47];
        if SubsystemVerdict::from_u8(overall_verdict).is_none() {
            return Err(HealthBeaconError::InvalidVerdict);
        }
        let active_subsystem_mask = get_le_u16(&buf, 12);
        let health_score_permille = get_le_u16(&buf, 14);
        let sram_util_permille = get_le_u16(&buf, 44);
        let active_count = buf[54];
        let worst_subsystem_id = buf[55];
        if health_score_permille > 1_000
            || sram_util_permille > 1_000
            || active_count != popcount_u16(active_subsystem_mask)
            || (worst_subsystem_id != BEACON_WORST_NONE
                && usize::from(worst_subsystem_id) >= ROLLUP_SUBSYSTEM_COUNT)
        {
            return Err(HealthBeaconError::InvalidField);
        }
        Ok(Self {
            node_id_hash: get_le_u32(&buf, 4),
            uptime_s: get_le_u32(&buf, 8),
            active_subsystem_mask,
            health_score_permille,
            verdict_packed: get_le_u32(&buf, 16),
            fps_x10: get_le_u16(&buf, 20),
            temp_c_x10: get_le_u16(&buf, 22) as i16,
            det_p50_us: get_le_u32(&buf, 24),
            det_max_us: get_le_u32(&buf, 28),
            loop_p50_us: get_le_u32(&buf, 32),
            loop_p99_us: get_le_u32(&buf, 36),
            loop_max_us: get_le_u32(&buf, 40),
            sram_util_permille,
            active_tags: buf[46],
            overall_verdict,
            seq: get_le_u32(&buf, 48),
            flags: get_le_u16(&buf, 52),
            active_count,
            worst_subsystem_id,
            crc32c: stored_crc,
        })
    }

    /// Returns the decoded overall [`SubsystemVerdict`].
    #[inline]
    pub const fn overall(&self) -> SubsystemVerdict {
        match SubsystemVerdict::from_u8(self.overall_verdict) {
            Some(v) => v,
            None => SubsystemVerdict::Critical,
        }
    }

    /// Returns the unpacked 2-bit [`SubsystemVerdict`] for `subsystem` if its bit is set in
    /// `active_subsystem_mask`.
    #[inline]
    pub const fn verdict_for(&self, subsystem: RollupSubsystem) -> Option<SubsystemVerdict> {
        if (self.active_subsystem_mask & subsystem.bit()) == 0 {
            None
        } else {
            Some(unpack_verdict(self.verdict_packed, subsystem))
        }
    }

    /// Returns the worst [`RollupSubsystem`] if one was flagged.
    #[inline]
    pub const fn worst_subsystem(&self) -> Option<RollupSubsystem> {
        RollupSubsystem::from_index(self.worst_subsystem_id)
    }

    /// Serializes this beacon into compact zero-`core::fmt` JSON (strictly omitting `min` keys).
    #[inline]
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_health_beacon_json(self, out)
    }
}

/// Packs all 16 subsystem verdicts (`16 × 2-bit`) from a [`SystemHealthRollup`] into a `u32`.
pub const fn pack_rollup_verdicts(rollup: &SystemHealthRollup) -> u32 {
    let mut packed = 0u32;
    let mut i = 0;
    while i < ROLLUP_SUBSYSTEM_COUNT {
        let e = &rollup.subsystems[i];
        if e.present {
            packed |= ((e.verdict as u32) & 0x3) << (i * 2);
        }
        i += 1;
    }
    packed
}

/// Unpacks the 2-bit [`SubsystemVerdict`] for `subsystem` from `verdict_packed`.
#[inline]
pub const fn unpack_verdict(verdict_packed: u32, subsystem: RollupSubsystem) -> SubsystemVerdict {
    match (verdict_packed >> ((subsystem.index() as u32) * 2)) & 0x3 {
        0 => SubsystemVerdict::Ok,
        1 => SubsystemVerdict::Warn,
        2 => SubsystemVerdict::Degraded,
        _ => SubsystemVerdict::Critical,
    }
}

/// Pure 32-bit FNV-1a hash helper for deriving `node_id_hash` from a board/node label.
pub const fn fnv1a_node_id_hash(label: &[u8]) -> u32 {
    let mut h = 0x811c_9dc5u32;
    let mut i = 0;
    while i < label.len() {
        h ^= label[i] as u32;
        h = h.wrapping_mul(0x0100_0193);
        i += 1;
    }
    h
}

/// Pure SWAR 16-bit popcount avoiding any libgcc popcount helper on RV32IMC.
#[inline]
const fn popcount_u16(mut x: u16) -> u8 {
    x = (x & 0x5555) + ((x >> 1) & 0x5555);
    x = (x & 0x3333) + ((x >> 2) & 0x3333);
    x = (x & 0x0F0F) + ((x >> 4) & 0x0F0F);
    ((x & 0x00FF) + ((x >> 8) & 0x00FF)) as u8
}

fn fill_wire_buf(b: &McuCompactHealthBeacon, raw: &mut [u8; HEALTH_BEACON_LEN]) -> u32 {
    raw[0] = HEALTH_BEACON_MAGIC[0];
    raw[1] = HEALTH_BEACON_MAGIC[1];
    raw[2] = HEALTH_BEACON_MAGIC[2];
    raw[3] = HEALTH_BEACON_MAGIC[3];
    put_le_u32(raw, 4, b.node_id_hash);
    put_le_u32(raw, 8, b.uptime_s);
    put_le_u16(raw, 12, b.active_subsystem_mask);
    put_le_u16(raw, 14, b.health_score_permille);
    put_le_u32(raw, 16, b.verdict_packed);
    put_le_u16(raw, 20, b.fps_x10);
    put_le_u16(raw, 22, b.temp_c_x10 as u16);
    put_le_u32(raw, 24, b.det_p50_us);
    put_le_u32(raw, 28, b.det_max_us);
    put_le_u32(raw, 32, b.loop_p50_us);
    put_le_u32(raw, 36, b.loop_p99_us);
    put_le_u32(raw, 40, b.loop_max_us);
    put_le_u16(raw, 44, b.sram_util_permille);
    raw[46] = b.active_tags;
    raw[47] = b.overall_verdict;
    put_le_u32(raw, 48, b.seq);
    put_le_u16(raw, 52, b.flags);
    raw[54] = b.active_count;
    raw[55] = b.worst_subsystem_id;
    raw[56] = 0;
    raw[57] = 0;
    raw[58] = 0;
    raw[59] = 0;
    let crc = crc32c(&raw[..60]);
    put_le_u32(raw, 60, crc);
    crc
}

#[inline]
fn put_le_u16(buf: &mut [u8; HEALTH_BEACON_LEN], off: usize, v: u16) {
    let b = v.to_le_bytes();
    buf[off] = b[0];
    buf[off + 1] = b[1];
}

#[inline]
fn put_le_u32(buf: &mut [u8; HEALTH_BEACON_LEN], off: usize, v: u32) {
    let b = v.to_le_bytes();
    buf[off] = b[0];
    buf[off + 1] = b[1];
    buf[off + 2] = b[2];
    buf[off + 3] = b[3];
}

#[inline]
fn get_le_u16(buf: &[u8; HEALTH_BEACON_LEN], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline]
fn get_le_u32(buf: &[u8; HEALTH_BEACON_LEN], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuCompactHealthBeacon`] (strictly omitting any `min` keys).
pub fn write_health_beacon_json(
    beacon: &McuCompactHealthBeacon,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    w.bytes(b"{\"magic\":\"DHB1\"")?;
    kv_u32(w, b",\"node_id_hash\":", beacon.node_id_hash)?;
    kv_u32(w, b",\"seq\":", beacon.seq)?;
    kv_u32(w, b",\"uptime_s\":", beacon.uptime_s)?;
    kv_u32(
        w,
        b",\"active_subsystem_mask\":",
        u32::from(beacon.active_subsystem_mask),
    )?;
    kv_u32(w, b",\"active_count\":", u32::from(beacon.active_count))?;
    kv_u32(w, b",\"verdict_packed\":", beacon.verdict_packed)?;
    kv_u32(
        w,
        b",\"health_score_permille\":",
        u32::from(beacon.health_score_permille),
    )?;
    w.bytes(b",\"overall_verdict\":\"")?;
    w.bytes(beacon.overall().as_str().as_bytes())?;
    w.bytes(b"\",\"worst_subsystem\":\"")?;
    if let Some(sub) = beacon.worst_subsystem() {
        w.bytes(sub.as_str().as_bytes())?;
    }
    kv_u32(w, b"\",\"fps_x10\":", u32::from(beacon.fps_x10))?;
    kv_u32(w, b",\"det_p50_us\":", beacon.det_p50_us)?;
    kv_u32(w, b",\"det_max_us\":", beacon.det_max_us)?;
    kv_u32(w, b",\"loop_p50_us\":", beacon.loop_p50_us)?;
    kv_u32(w, b",\"loop_p99_us\":", beacon.loop_p99_us)?;
    kv_u32(w, b",\"loop_max_us\":", beacon.loop_max_us)?;
    kv_i32(w, b",\"temp_c_x10\":", i32::from(beacon.temp_c_x10))?;
    kv_u32(
        w,
        b",\"sram_util_permille\":",
        u32::from(beacon.sram_util_permille),
    )?;
    kv_u32(w, b",\"active_tags\":", u32::from(beacon.active_tags))?;
    kv_u32(w, b",\"flags\":", u32::from(beacon.flags))?;
    kv_u32(w, b",\"crc32c\":", beacon.crc32c)?;
    w.byte(b'}')?;
    Ok(writer.len())
}
