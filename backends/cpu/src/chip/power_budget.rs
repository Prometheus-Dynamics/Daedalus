//! Zero-alloc `#![no_std]` power-budget, fuel-gauge, and brownout-governor telemetry
//! (`PowerBudgetMetrics`, wire tag `0x1A`, `24` B LE).

use super::str_buf::StrBuf;
use super::wire::{Reader, SliceWriter, TAG_POWER_BUDGET, WIRE_VERSION, WireError, Write};

/// Zero-alloc `#![no_std]` power-budget & brownout-governor snapshot (`24` B LE, tag `0x1A`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PowerBudgetMetrics {
    /// Pack bus voltage in millivolts (`0` = unknown).
    pub pack_mv: u16,
    /// State of charge in permille (`0..=1000`, [`Self::SOC_NA`] = N/A).
    pub soc_permille: u16,
    /// Pack current in milliamps (signed; negative = discharge, positive = charge).
    pub pack_ma: i32,
    /// Power-stage / fuel-gauge die temperature in centidegrees Celsius ([`Self::TEMP_NA`] = N/A).
    pub die_temp_cdeg: i16,
    /// Power governor tier (`0=Nominal`, `1=ThrottlePreview`, `2=ThrottleDrive`, `3=CriticalShutdown`).
    pub power_tier: u8,
    /// Drive output scale in Q8 (`255` = 100%, `0` = cut).
    pub drive_scale_q8: u8,
    /// Preview refresh rate cap in Hz (`0` = uncapped).
    pub preview_hz_cap: u8,
    /// Bitmask of `FLAG_*` power-budget status flags.
    pub flags: u8,
    /// Cumulative brownout trip counter since boot.
    pub brownout_trips: u16,
    /// Per-rail voltages in millivolts (`[rail0, rail1, rail2]`, `0` = unused/absent).
    pub rail_mv: [u16; 3],
}

impl Default for PowerBudgetMetrics {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl PowerBudgetMetrics {
    /// Fixed little-endian binary frame length (`4` B header + `20` B payload, 4-byte aligned).
    pub const WIRE_LEN: usize = 24;
    /// Sentinel for [`Self::soc_permille`] when fuel-gauge state of charge is unavailable.
    pub const SOC_NA: u16 = 0xFFFF;
    /// Sentinel for [`Self::die_temp_cdeg`] when die temperature is unavailable.
    pub const TEMP_NA: i16 = i16::MIN;

    /// Nominal power budget; no throttling applied.
    pub const TIER_NOMINAL: u8 = 0;
    /// Preview refresh rate throttled to conserve power/thermal headroom.
    pub const TIER_THROTTLE_PREVIEW: u8 = 1;
    /// Drive output scale reduced to prevent brownout.
    pub const TIER_THROTTLE_DRIVE: u8 = 2;
    /// Critical brownout / low-SoC shutdown state.
    pub const TIER_CRITICAL_SHUTDOWN: u8 = 3;

    /// Fuel-gauge telemetry source is healthy and fresh.
    pub const FLAG_FUEL_GAUGE_OK: u8 = 1 << 0;
    /// Multi-rail voltage monitor is healthy and fresh.
    pub const FLAG_RAIL_MON_OK: u8 = 1 << 1;
    /// Active brownout condition detected.
    pub const FLAG_BROWNOUT_ACTIVE: u8 = 1 << 2;
    /// Pack is currently charging.
    pub const FLAG_CHARGING: u8 = 1 << 3;
    /// Thermal derating is active.
    pub const FLAG_THERMAL_DERATE: u8 = 1 << 4;
    /// Pack state of charge is below the low-SoC warning threshold.
    pub const FLAG_LOW_SOC: u8 = 1 << 5;

    /// Empty power-budget telemetry snapshot.
    pub const EMPTY: Self = Self {
        pack_mv: 0,
        soc_permille: Self::SOC_NA,
        pack_ma: 0,
        die_temp_cdeg: Self::TEMP_NA,
        power_tier: Self::TIER_NOMINAL,
        drive_scale_q8: 255,
        preview_hz_cap: 0,
        flags: 0,
        brownout_trips: 0,
        rail_mv: [0, 0, 0],
    };

    /// Short uppercase power-tier name for HUDs, JSON, and tables.
    #[inline]
    pub const fn tier_str(&self) -> &'static str {
        match self.power_tier {
            Self::TIER_NOMINAL => "NOMINAL",
            Self::TIER_THROTTLE_PREVIEW => "THR_PREV",
            Self::TIER_THROTTLE_DRIVE => "THR_DRV",
            Self::TIER_CRITICAL_SHUTDOWN => "CRIT_SD",
            _ => "UNKNOWN",
        }
    }

    /// Validated state of charge in permille (`0..=1000`), or `None` when [`Self::SOC_NA`].
    #[inline]
    pub const fn soc_permille_opt(&self) -> Option<u16> {
        if self.soc_permille == Self::SOC_NA {
            None
        } else if self.soc_permille > 1_000 {
            Some(1_000)
        } else {
            Some(self.soc_permille)
        }
    }

    /// Rounded die temperature in tenths of degrees Celsius, or `None` when [`Self::TEMP_NA`].
    #[inline]
    pub const fn die_temp_c_x10(&self) -> Option<i16> {
        if self.die_temp_cdeg == Self::TEMP_NA {
            None
        } else {
            let t = self.die_temp_cdeg as i32;
            let rounded = if t >= 0 { (t + 5) / 10 } else { (t - 5) / 10 };
            Some(rounded as i16)
        }
    }

    /// Drive output scale expressed as an integer percentage (`0..=100`).
    #[inline]
    pub const fn drive_scale_pct(&self) -> u8 {
        ((self.drive_scale_q8 as u32 * 100 + 127) / 255) as u8
    }

    #[inline]
    pub const fn is_fuel_gauge_ok(&self) -> bool {
        (self.flags & Self::FLAG_FUEL_GAUGE_OK) != 0
    }

    #[inline]
    pub const fn is_rail_mon_ok(&self) -> bool {
        (self.flags & Self::FLAG_RAIL_MON_OK) != 0
    }

    #[inline]
    pub const fn is_brownout_active(&self) -> bool {
        (self.flags & Self::FLAG_BROWNOUT_ACTIVE) != 0
    }

    #[inline]
    pub const fn is_charging(&self) -> bool {
        (self.flags & Self::FLAG_CHARGING) != 0
    }

    #[inline]
    pub const fn is_thermal_derate(&self) -> bool {
        (self.flags & Self::FLAG_THERMAL_DERATE) != 0
    }

    #[inline]
    pub const fn is_low_soc(&self) -> bool {
        (self.flags & Self::FLAG_LOW_SOC) != 0
    }

    #[inline]
    pub const fn is_critical(&self) -> bool {
        self.power_tier >= Self::TIER_CRITICAL_SHUTDOWN || self.is_brownout_active()
    }

    /// Encodes this snapshot into `out` as a deterministic `24`-byte little-endian frame (`0x1A`).
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut writer = SliceWriter::new(out);
        writer.put(&[TAG_POWER_BUDGET, WIRE_VERSION, self.power_tier, self.flags]);
        writer.u16_le(self.pack_mv);
        writer.u16_le(self.soc_permille);
        writer.i32_le(self.pack_ma);
        writer.i16_le(self.die_temp_cdeg);
        writer.put(&[self.drive_scale_q8, self.preview_hz_cap]);
        writer.u16_le(self.brownout_trips);
        writer.u16_le(self.rail_mv[0]);
        writer.u16_le(self.rail_mv[1]);
        writer.u16_le(self.rail_mv[2]);
        writer.finish()
    }

    /// Decodes a `24`-byte little-endian `0x1A` frame produced by [`Self::encode`].
    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(frame);
        let tag = reader.u8()?;
        let version = reader.u8()?;
        let power_tier = reader.u8()?;
        let flags = reader.u8()?;
        let pack_mv = reader.u16_le()?;
        let soc_permille = reader.u16_le()?;
        let pack_ma = reader.i32_le()?;
        let die_temp_cdeg = reader.i16_le()?;
        let drive_scale_q8 = reader.u8()?;
        let preview_hz_cap = reader.u8()?;
        let brownout_trips = reader.u16_le()?;
        let r0 = reader.u16_le()?;
        let r1 = reader.u16_le()?;
        let r2 = reader.u16_le()?;
        if tag != TAG_POWER_BUDGET || version != WIRE_VERSION {
            return Err(WireError);
        }
        reader.finish()?;
        Ok(Self {
            pack_mv,
            soc_permille,
            pack_ma,
            die_temp_cdeg,
            power_tier,
            drive_scale_q8,
            preview_hz_cap,
            flags,
            brownout_trips,
            rail_mv: [r0, r1, r2],
        })
    }

    /// Formats a compact zero-`core::fmt`, zero-float power-budget summary into `out`, e.g.
    /// `"NOMINAL 11.8V 82.5% -1250mA DRV:100% T:38.5C BO:0"`.
    ///
    /// Emits `"PBUD:-"` when unpopulated (`EMPTY`). Returns `true` if the full summary fit
    /// without truncation.
    pub fn format_hud<const N: usize>(&self, out: &mut StrBuf<N>) -> bool {
        if self.pack_mv == 0
            && self.soc_permille == Self::SOC_NA
            && self.pack_ma == 0
            && self.die_temp_cdeg == Self::TEMP_NA
            && self.power_tier == Self::TIER_NOMINAL
            && self.flags == 0
            && self.brownout_trips == 0
            && self.rail_mv == [0, 0, 0]
        {
            return out.push_str("PBUD:-");
        }
        let mut ok = out.push_str(self.tier_str());
        if self.pack_mv > 0 {
            let v_x10 = (u32::from(self.pack_mv) + 50) / 100;
            ok &= out.push_byte(b' ');
            ok &= out.push_tenths(v_x10);
            ok &= out.push_byte(b'V');
        }
        if let Some(soc) = self.soc_permille_opt() {
            ok &= out.push_byte(b' ');
            ok &= out.push_tenths(u32::from(soc));
            ok &= out.push_byte(b'%');
        }
        if self.pack_ma != 0 {
            ok &= out.push_byte(b' ');
            ok &= out.push_i32(self.pack_ma);
            ok &= out.push_str("mA");
        }
        ok &= out.push_str(" DRV:");
        ok &= out.push_u32(u32::from(self.drive_scale_pct()));
        ok &= out.push_byte(b'%');
        if self.preview_hz_cap > 0 {
            ok &= out.push_str(" CAP:");
            ok &= out.push_u32(u32::from(self.preview_hz_cap));
            ok &= out.push_str("Hz");
        }
        if let Some(t_x10) = self.die_temp_c_x10() {
            ok &= out.push_str(" T:");
            ok &= out.push_signed_tenths(i32::from(t_x10));
            ok &= out.push_byte(b'C');
        }
        ok &= out.push_str(" BO:");
        ok &= out.push_u32(u32::from(self.brownout_trips));
        if self.is_brownout_active() {
            ok &= out.push_str(" BROWNOUT!");
        }
        ok
    }
}
