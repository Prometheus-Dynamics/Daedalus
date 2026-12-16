//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` inertial and environmental sensor
//! telemetry ([`SensorMetrics`], wire tag `0x0B`, `20` bytes LE) for bare-metal MCU pipelines.
//!
//! Carries fixed-point attitude (`roll_cdeg`, `pitch_cdeg`, `yaw_cdeg` in `0.01 deg`), compass
//! heading (`mag_heading_cdeg` in `0.01 deg`), barometric pressure (`pressure_pa` in Pascals),
//! relative humidity (`humidity_pct_x100` in `0.01 %`), and explicit presence bitflags so boards
//! with any subset of 6-DOF IMU, complementary attitude filter, magnetometer, barometer, or
//! hygrometer share one deterministic frame format and zero-`core::fmt` HUD formatter.

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_SENSOR_METRICS, WIRE_VERSION, WireError, Write};

/// Fixed-width zero-float inertial and environmental sensor snapshot (`20` bytes little-endian,
/// tag `0x0B`, `WIRE_VERSION = 1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct SensorMetrics {
    /// Roll angle in centidegrees (`0.01 deg`, e.g. `-1245` = `-12.45 deg`). Valid when
    /// [`Self::FLAG_ATTITUDE`] is set.
    pub roll_cdeg: i16,
    /// Pitch angle in centidegrees (`0.01 deg`, e.g. `340` = `3.40 deg`). Valid when
    /// [`Self::FLAG_ATTITUDE`] is set.
    pub pitch_cdeg: i16,
    /// Yaw angle in centidegrees (`0.01 deg`, e.g. `9000` = `90.00 deg`). Valid when
    /// [`Self::FLAG_YAW`] is set.
    pub yaw_cdeg: i16,
    /// Magnetometer / compass heading in centidegrees (`0..=35999` = `0.00..=359.99 deg`). Valid
    /// when [`Self::FLAG_MAG_HEADING`] is set.
    pub mag_heading_cdeg: u16,
    /// Barometric pressure in Pascals (e.g. `101_325` = `1013.25 hPa`). Valid when
    /// [`Self::FLAG_PRESSURE`] is set.
    pub pressure_pa: u32,
    /// Relative humidity in hundredths of a percent (`0..=10_000` = `0.00..=100.00 %`). Valid
    /// when [`Self::FLAG_HUMIDITY`] is set.
    pub humidity_pct_x100: u16,
    /// Presence bitmask ([`Self::FLAG_ATTITUDE`], [`Self::FLAG_YAW`], [`Self::FLAG_PRESSURE`],
    /// [`Self::FLAG_HUMIDITY`], [`Self::FLAG_MAG_HEADING`]).
    pub flags: u16,
}

impl SensorMetrics {
    /// Exact deterministic little-endian wire size in bytes (`4`-byte header + `16`-byte body).
    pub const WIRE_LEN: usize = 20;
    /// Presence flag bit: `roll_cdeg` and `pitch_cdeg` are populated.
    pub const FLAG_ATTITUDE: u16 = 0x0001;
    /// Presence flag bit: `yaw_cdeg` is populated.
    pub const FLAG_YAW: u16 = 0x0002;
    /// Presence flag bit: `pressure_pa` is populated.
    pub const FLAG_PRESSURE: u16 = 0x0004;
    /// Presence flag bit: `humidity_pct_x100` is populated.
    pub const FLAG_HUMIDITY: u16 = 0x0008;
    /// Presence flag bit: `mag_heading_cdeg` is populated.
    pub const FLAG_MAG_HEADING: u16 = 0x0010;
    /// Mask of all defined sensor presence flags.
    pub const ALL_FLAGS: u16 = Self::FLAG_ATTITUDE
        | Self::FLAG_YAW
        | Self::FLAG_PRESSURE
        | Self::FLAG_HUMIDITY
        | Self::FLAG_MAG_HEADING;

    /// Empty sensor snapshot with no populated fields.
    pub const EMPTY: Self = Self {
        roll_cdeg: 0,
        pitch_cdeg: 0,
        yaw_cdeg: 0,
        mag_heading_cdeg: 0,
        pressure_pa: 0,
        humidity_pct_x100: 0,
        flags: 0,
    };

    /// Populates roll & pitch (in centidegrees) and sets [`Self::FLAG_ATTITUDE`].
    #[inline]
    pub const fn with_attitude(mut self, roll_cdeg: i16, pitch_cdeg: i16) -> Self {
        self.roll_cdeg = roll_cdeg;
        self.pitch_cdeg = pitch_cdeg;
        self.flags |= Self::FLAG_ATTITUDE;
        self
    }

    /// Populates yaw (in centidegrees) and sets [`Self::FLAG_YAW`].
    #[inline]
    pub const fn with_yaw(mut self, yaw_cdeg: i16) -> Self {
        self.yaw_cdeg = yaw_cdeg;
        self.flags |= Self::FLAG_YAW;
        self
    }

    /// Populates roll, pitch, and yaw (in centidegrees) and sets
    /// [`Self::FLAG_ATTITUDE`] | [`Self::FLAG_YAW`].
    #[inline]
    pub const fn with_euler(self, roll_cdeg: i16, pitch_cdeg: i16, yaw_cdeg: i16) -> Self {
        self.with_attitude(roll_cdeg, pitch_cdeg).with_yaw(yaw_cdeg)
    }

    /// Populates barometric pressure (in Pascals) and sets [`Self::FLAG_PRESSURE`].
    #[inline]
    pub const fn with_pressure(mut self, pressure_pa: u32) -> Self {
        self.pressure_pa = pressure_pa;
        self.flags |= Self::FLAG_PRESSURE;
        self
    }

    /// Populates relative humidity (in `0.01 %`) and sets [`Self::FLAG_HUMIDITY`].
    #[inline]
    pub const fn with_humidity(mut self, humidity_pct_x100: u16) -> Self {
        self.humidity_pct_x100 = humidity_pct_x100;
        self.flags |= Self::FLAG_HUMIDITY;
        self
    }

    /// Populates magnetometer heading (in centidegrees) and sets [`Self::FLAG_MAG_HEADING`].
    #[inline]
    pub const fn with_mag_heading(mut self, mag_heading_cdeg: u16) -> Self {
        self.mag_heading_cdeg = mag_heading_cdeg;
        self.flags |= Self::FLAG_MAG_HEADING;
        self
    }

    #[inline]
    pub const fn has_attitude(&self) -> bool {
        (self.flags & Self::FLAG_ATTITUDE) != 0
    }

    #[inline]
    pub const fn has_yaw(&self) -> bool {
        (self.flags & Self::FLAG_YAW) != 0
    }

    #[inline]
    pub const fn has_pressure(&self) -> bool {
        (self.flags & Self::FLAG_PRESSURE) != 0
    }

    #[inline]
    pub const fn has_humidity(&self) -> bool {
        (self.flags & Self::FLAG_HUMIDITY) != 0
    }

    #[inline]
    pub const fn has_mag_heading(&self) -> bool {
        (self.flags & Self::FLAG_MAG_HEADING) != 0
    }

    /// Returns `true` when none of the known sensor presence flags are set.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        (self.flags & Self::ALL_FLAGS) == 0
    }

    #[inline]
    pub const fn roll_cdeg(&self) -> Option<i16> {
        if self.has_attitude() {
            Some(self.roll_cdeg)
        } else {
            None
        }
    }

    #[inline]
    pub const fn pitch_cdeg(&self) -> Option<i16> {
        if self.has_attitude() {
            Some(self.pitch_cdeg)
        } else {
            None
        }
    }

    #[inline]
    pub const fn yaw_cdeg(&self) -> Option<i16> {
        if self.has_yaw() {
            Some(self.yaw_cdeg)
        } else {
            None
        }
    }

    #[inline]
    pub const fn pressure_pa(&self) -> Option<u32> {
        if self.has_pressure() {
            Some(self.pressure_pa)
        } else {
            None
        }
    }

    #[inline]
    pub const fn humidity_pct_x100(&self) -> Option<u16> {
        if self.has_humidity() {
            Some(self.humidity_pct_x100)
        } else {
            None
        }
    }

    #[inline]
    pub const fn mag_heading_cdeg(&self) -> Option<u16> {
        if self.has_mag_heading() {
            Some(self.mag_heading_cdeg)
        } else {
            None
        }
    }

    /// Encodes a deterministic 20-byte little-endian `SensorMetrics` frame (`tag = 0x0B`) into
    /// `buf`.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        let mut out = SliceWriter::new(buf);
        out.put(&[TAG_SENSOR_METRICS, WIRE_VERSION]);
        out.u16_le(self.flags);
        out.i16_le(self.roll_cdeg);
        out.i16_le(self.pitch_cdeg);
        out.i16_le(self.yaw_cdeg);
        out.u16_le(self.mag_heading_cdeg);
        out.u32_le(self.pressure_pa);
        out.u16_le(self.humidity_pct_x100);
        out.u16_le(0);
        out.finish()
    }

    /// Decodes a deterministic 20-byte little-endian `SensorMetrics` frame (`tag = 0x0B`).
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let flags = reader.u16_le()?;
        let roll_cdeg = reader.i16_le()?;
        let pitch_cdeg = reader.i16_le()?;
        let yaw_cdeg = reader.i16_le()?;
        let mag_heading_cdeg = reader.u16_le()?;
        let pressure_pa = reader.u32_le()?;
        let humidity_pct_x100 = reader.u16_le()?;
        let reserved = reader.u16_le()?;
        if tag != TAG_SENSOR_METRICS || version != WIRE_VERSION || reserved != 0 {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            roll_cdeg,
            pitch_cdeg,
            yaw_cdeg,
            mag_heading_cdeg,
            pressure_pa,
            humidity_pct_x100,
            flags,
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float sensor summary into `out`, e.g.
    /// `"R:-12.5 P:3.4 Y:90.0 HDG:274.5 BARO:1013.3hPa RH:48.5%"`.
    ///
    /// Emits only fields enabled in `self.flags`, or `"SENS:-"` when empty. Returns `true` if the
    /// full summary fit without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.is_empty() {
            return out.push_str("SENS:-");
        }
        let mut ok = true;
        let mut any = false;
        if self.has_attitude() {
            ok &= out.push_str("R:");
            ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.roll_cdeg));
            ok &= out.push_str(" P:");
            ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.pitch_cdeg));
            any = true;
        }
        if self.has_yaw() {
            if any {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("Y:");
            ok &= out.push_signed_tenths(cdeg_to_tenths_signed(self.yaw_cdeg));
            any = true;
        }
        if self.has_mag_heading() {
            if any {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("HDG:");
            let tenths = (u32::from(self.mag_heading_cdeg) + 5) / 10;
            ok &= out.push_tenths(tenths);
            any = true;
        }
        if self.has_pressure() {
            if any {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("BARO:");
            let hpa_x10 = self.pressure_pa.saturating_add(5) / 10;
            ok &= out.push_tenths(hpa_x10);
            ok &= out.push_str("hPa");
            any = true;
        }
        if self.has_humidity() {
            if any {
                ok &= out.push_byte(b' ');
            }
            ok &= out.push_str("RH:");
            let rh_x10 = (u32::from(self.humidity_pct_x100) + 5) / 10;
            ok &= out.push_tenths(rh_x10);
            ok &= out.push_byte(b'%');
        }
        ok
    }
}

#[inline]
const fn cdeg_to_tenths_signed(cdeg: i16) -> i32 {
    let v = cdeg as i32;
    if v < 0 {
        -(((v.unsigned_abs() + 5) / 10) as i32)
    } else {
        ((v as u32 + 5) / 10) as i32
    }
}
