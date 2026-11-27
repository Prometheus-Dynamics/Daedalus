//! Zero-alloc `#![no_std]` safety stop watchdog & obstacle radar telemetry
//! (`SafetyWatchdogMetrics`, wire tag `0x19`, `24` B LE).

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_SAFETY_WATCHDOG, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` safety watchdog & obstacle radar snapshot (`24` B LE, tag `0x19`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct SafetyWatchdogMetrics {
    /// Watchdog state code (`0=Armed`, `1=Ok`, `2=ObstacleEstop`, `3=TimeoutEstop`, `4=Recovering`).
    pub watchdog_state: u8,
    /// Sector index containing the nearest obstacle ([`Self::SECTOR_NONE`] = unassigned).
    pub nearest_sector_idx: u8,
    /// Bitmask of `FLAG_*` safety watchdog status flags.
    pub flags: u16,
    /// Distance to nearest detected obstacle in millimeters (`0` = none/unknown).
    pub nearest_obstacle_mm: u16,
    /// Consecutive clear frames accumulated during recovery.
    pub clear_streak: u16,
    /// Age of the latest valid pose estimate in microseconds.
    pub pose_age_us: u32,
    /// Age of the latest valid obstacle radar frame in microseconds.
    pub radar_age_us: u32,
    /// Cumulative safety emergency-stop assertion count since boot.
    pub estop_count: u32,
}

impl Default for SafetyWatchdogMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl SafetyWatchdogMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `20` B payload).
    pub const WIRE_LEN: usize = 24;
    /// Sentinel for [`Self::nearest_sector_idx`] when no obstacle sector is reported.
    pub const SECTOR_NONE: u8 = 0xFF;

    /// Watchdog armed and waiting for initial fresh inputs.
    pub const STATE_ARMED: u8 = 0;
    /// All inputs fresh and obstacle envelope clear.
    pub const STATE_OK: u8 = 1;
    /// Safety stop asserted due to obstacle proximity.
    pub const STATE_OBSTACLE_ESTOP: u8 = 2;
    /// Safety stop asserted due to stale pose or radar timeout.
    pub const STATE_TIMEOUT_ESTOP: u8 = 3;
    /// Obstacle/timeout cleared; accumulating clear streak before returning to `Ok`.
    pub const STATE_RECOVERING: u8 = 4;

    /// Pose input is within freshness deadline.
    pub const FLAG_POSE_FRESH: u16 = 1 << 0;
    /// Obstacle radar input is within freshness deadline.
    pub const FLAG_RADAR_FRESH: u16 = 1 << 1;
    /// Emergency stop output is currently asserted.
    pub const FLAG_ESTOP_ACTIVE: u16 = 1 << 2;
    /// Manual override engaged.
    pub const FLAG_MANUAL_OVERRIDE: u16 = 1 << 3;
    /// Obstacle within caution/slowdown envelope.
    pub const FLAG_OBSTACLE_WARN: u16 = 1 << 4;

    /// Empty safety watchdog telemetry snapshot.
    pub const EMPTY: Self = Self {
        watchdog_state: Self::STATE_ARMED,
        nearest_sector_idx: Self::SECTOR_NONE,
        flags: 0,
        nearest_obstacle_mm: 0,
        clear_streak: 0,
        pose_age_us: 0,
        radar_age_us: 0,
        estop_count: 0,
    };

    /// Short uppercase state name for HUDs, JSON, and tables.
    #[inline]
    pub const fn state_str(&self) -> &'static str {
        match self.watchdog_state {
            Self::STATE_ARMED => "ARMED",
            Self::STATE_OK => "OK",
            Self::STATE_OBSTACLE_ESTOP => "OBS_ESTOP",
            Self::STATE_TIMEOUT_ESTOP => "TMO_ESTOP",
            Self::STATE_RECOVERING => "RECOVER",
            _ => "UNKNOWN",
        }
    }

    #[inline]
    pub const fn is_pose_fresh(&self) -> bool {
        (self.flags & Self::FLAG_POSE_FRESH) != 0
    }

    #[inline]
    pub const fn is_radar_fresh(&self) -> bool {
        (self.flags & Self::FLAG_RADAR_FRESH) != 0
    }

    #[inline]
    pub const fn is_estop_active(&self) -> bool {
        (self.flags & Self::FLAG_ESTOP_ACTIVE) != 0
            || self.watchdog_state == Self::STATE_OBSTACLE_ESTOP
            || self.watchdog_state == Self::STATE_TIMEOUT_ESTOP
    }

    #[inline]
    pub const fn is_manual_override(&self) -> bool {
        (self.flags & Self::FLAG_MANUAL_OVERRIDE) != 0
    }

    #[inline]
    pub const fn is_obstacle_warn(&self) -> bool {
        (self.flags & Self::FLAG_OBSTACLE_WARN) != 0
    }

    /// Encodes this snapshot into `out` as a deterministic `24`-byte little-endian frame (`0x19`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[
            TAG_SAFETY_WATCHDOG,
            WIRE_VERSION,
            self.watchdog_state,
            self.nearest_sector_idx,
        ]);
        writer.u16_le(self.flags);
        writer.u16_le(self.nearest_obstacle_mm);
        writer.u16_le(self.clear_streak);
        writer.u16_le(0); // reserved
        writer.u32_le(self.pose_age_us);
        writer.u32_le(self.radar_age_us);
        writer.u32_le(self.estop_count);
        writer.finish()
    }

    /// Decodes a `24`-byte little-endian `0x19` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let watchdog_state = reader.u8()?;
        let nearest_sector_idx = reader.u8()?;
        let flags = reader.u16_le()?;
        let nearest_obstacle_mm = reader.u16_le()?;
        let clear_streak = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        let pose_age_us = reader.u32_le()?;
        let radar_age_us = reader.u32_le()?;
        let estop_count = reader.u32_le()?;
        if tag != TAG_SAFETY_WATCHDOG || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            watchdog_state,
            nearest_sector_idx,
            flags,
            nearest_obstacle_mm,
            clear_streak,
            pose_age_us,
            radar_age_us,
            estop_count,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float safety watchdog summary into `out`, e.g.
    /// `"OK OBS:650mm@S3 P:4.2ms R:6.5ms E:0 C:12"`.
    ///
    /// Emits `"SAFE:-"` when unpopulated (`EMPTY`). Returns `true` if the full summary fit
    /// without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.watchdog_state == Self::STATE_ARMED
            && self.flags == 0
            && self.nearest_obstacle_mm == 0
            && self.pose_age_us == 0
            && self.radar_age_us == 0
            && self.estop_count == 0
            && self.clear_streak == 0
        {
            return out.push_str("SAFE:-");
        }
        let mut ok = out.push_str(self.state_str());
        if self.nearest_obstacle_mm > 0 {
            ok &= out.push_str(" OBS:");
            ok &= out.push_u32(u32::from(self.nearest_obstacle_mm));
            ok &= out.push_str("mm");
            if self.nearest_sector_idx != Self::SECTOR_NONE {
                ok &= out.push_str("@S");
                ok &= out.push_u32(u32::from(self.nearest_sector_idx));
            }
        }
        if self.pose_age_us > 0 {
            ok &= out.push_str(" P:");
            ok &= push_us_compact(out, self.pose_age_us);
        }
        if self.radar_age_us > 0 {
            ok &= out.push_str(" R:");
            ok &= push_us_compact(out, self.radar_age_us);
        }
        ok &= out.push_str(" E:");
        ok &= out.push_u32(self.estop_count);
        if self.clear_streak > 0 {
            ok &= out.push_str(" C:");
            ok &= out.push_u32(u32::from(self.clear_streak));
        }
        if self.is_estop_active() {
            ok &= out.push_str(" ESTOP!");
        }
        ok
    }
}

#[inline]
fn push_us_compact<const N: usize>(out: &mut StrBuf<N>, us: u32) -> bool {
    if us >= 1_000 {
        let a = out.push_ms_tenths(us);
        let b = out.push_str("ms");
        a && b
    } else {
        let a = out.push_u32(us);
        let b = out.push_str("us");
        a && b
    }
}
