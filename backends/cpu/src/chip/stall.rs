//! Zero-alloc, zero-float, zero-64-bit-division `#![no_std]` multi-channel subsystem heartbeat
//! watchdog ([`StallDetector`] and [`StallReport`]) for bare-metal firmware.
//!
//! Monitors wraparound-safe `u32` microsecond heartbeats across up to `CHANNELS` subsystems (e.g.
//! `CSI`, `DSI`, `CORE1`, `I2C`, `LINK`) with per-channel timeouts, stalled bitmask, longest-stall
//! peak microseconds, zero-`core::fmt` HUD formatting (`"WD:OK"` or `"WD:STALL[CSI,LINK]"`), and
//! edge-triggered [`FaultLog`] emission on fresh stall transitions.

use super::fault_log::{FaultEvent, FaultLog};
use super::str_buf::StrBuf;

/// Result of one [`StallDetector::check`] / [`StallDetector::check_with_faults`] sweep (`12` B).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct StallReport {
    /// Bitmask of channels (`bit i` = channel `i`, for `i < 32`) currently stalled.
    pub stalled_mask: u32,
    /// Bitmask of channels that transitioned from healthy to stalled on this check (edge-triggered).
    pub newly_stalled_mask: u32,
    /// Longest active stall duration in microseconds observed during this check (`0` if all OK).
    pub longest_stall_us: u32,
}

impl StallReport {
    pub const OK: Self = Self {
        stalled_mask: 0,
        newly_stalled_mask: 0,
        longest_stall_us: 0,
    };

    #[inline]
    pub const fn any_stalled(&self) -> bool {
        self.stalled_mask != 0
    }

    #[inline]
    pub const fn any_new_stall(&self) -> bool {
        self.newly_stalled_mask != 0
    }
}

/// Zero-alloc, zero-float, zero-64-bit-div multi-channel heartbeat stall detector (`const fn` /
/// `static` constructible).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StallDetector<const CHANNELS: usize> {
    timeouts_us: [u32; CHANNELS],
    last_beat_us: [u32; CHANNELS],
    max_gap_us: [u32; CHANNELS],
    stall_counts: [u32; CHANNELS],
    seen: [bool; CHANNELS],
    stalled: [bool; CHANNELS],
}

impl<const CHANNELS: usize> StallDetector<CHANNELS> {
    /// Creates a stall detector with explicit per-channel timeout thresholds in microseconds
    /// (`0` disables monitoring for that channel).
    pub const fn new(timeouts_us: [u32; CHANNELS]) -> Self {
        Self {
            timeouts_us,
            last_beat_us: [0; CHANNELS],
            max_gap_us: [0; CHANNELS],
            stall_counts: [0; CHANNELS],
            seen: [false; CHANNELS],
            stalled: [false; CHANNELS],
        }
    }

    /// Creates a stall detector with the same `timeout_us` threshold on every channel.
    pub const fn uniform(timeout_us: u32) -> Self {
        Self::new([timeout_us; CHANNELS])
    }

    /// Number of configured channels (`CHANNELS`).
    #[inline]
    pub const fn channel_count(&self) -> usize {
        CHANNELS
    }

    /// Returns the configured timeout in microseconds for `channel` (`0` if disabled or OOB).
    #[inline]
    pub const fn timeout_us(&self, channel: usize) -> u32 {
        if channel < CHANNELS {
            self.timeouts_us[channel]
        } else {
            0
        }
    }

    /// Updates the timeout threshold for `channel` at runtime (`0` disables monitoring and clears
    /// any active stall state on that channel). Returns `false` if `channel >= CHANNELS`.
    #[inline]
    pub fn set_timeout(&mut self, channel: usize, timeout_us: u32) -> bool {
        if channel >= CHANNELS {
            return false;
        }
        self.timeouts_us[channel] = timeout_us;
        if timeout_us == 0 {
            self.stalled[channel] = false;
        }
        true
    }

    /// Records a heartbeat for `channel` at wrapping `u32` microsecond timestamp `now_us`,
    /// updating its peak gap and clearing any active stall flag. Returns `false` if OOB.
    #[inline]
    pub fn kick(&mut self, channel: usize, now_us: u32) -> bool {
        if channel >= CHANNELS {
            return false;
        }
        if self.seen[channel] {
            let gap = now_us.wrapping_sub(self.last_beat_us[channel]);
            if gap > self.max_gap_us[channel] {
                self.max_gap_us[channel] = gap;
            }
        }
        self.last_beat_us[channel] = now_us;
        self.seen[channel] = true;
        self.stalled[channel] = false;
        true
    }

    /// Primes all enabled channels at startup timestamp `now_us` so even a subsystem that never
    /// emits a second heartbeat will trip after its configured timeout.
    pub fn kick_all(&mut self, now_us: u32) {
        for ch in 0..CHANNELS {
            if self.timeouts_us[ch] > 0 {
                let _ = self.kick(ch, now_us);
            }
        }
    }

    /// Sweeps all primed channels against `now_us` using wraparound-safe subtraction and returns
    /// a [`StallReport`] with active and newly-stalled bitmasks plus the longest active stall.
    pub fn check(&mut self, now_us: u32) -> StallReport {
        let mut stalled_mask = 0u32;
        let mut newly_stalled_mask = 0u32;
        let mut longest_stall_us = 0u32;

        for ch in 0..CHANNELS {
            let timeout = self.timeouts_us[ch];
            if timeout == 0 || !self.seen[ch] {
                continue;
            }
            let elapsed = now_us.wrapping_sub(self.last_beat_us[ch]);
            if elapsed > self.max_gap_us[ch] {
                self.max_gap_us[ch] = elapsed;
            }
            if elapsed > timeout {
                if ch < 32 {
                    stalled_mask |= 1u32 << ch;
                }
                if !self.stalled[ch] {
                    self.stalled[ch] = true;
                    self.stall_counts[ch] = self.stall_counts[ch].saturating_add(1);
                    if ch < 32 {
                        newly_stalled_mask |= 1u32 << ch;
                    }
                }
                if elapsed > longest_stall_us {
                    longest_stall_us = elapsed;
                }
            }
        }

        StallReport {
            stalled_mask,
            newly_stalled_mask,
            longest_stall_us,
        }
    }

    /// Like [`Self::check`], additionally recording one [`FaultEvent::SEVERITY_ERROR`] entry into
    /// `faults` for each channel that newly transitioned to stalled on this sweep (`code =
    /// fault_code_base + channel`, `detail = elapsed_us`).
    ///
    /// Edge-triggered: does not spam `faults` on repeated checks while a channel remains stalled,
    /// and automatically re-arms once [`Self::kick`] clears the stall.
    pub fn check_with_faults<const F: usize>(
        &mut self,
        now_us: u32,
        faults: &mut FaultLog<F>,
        subsystem: u8,
        fault_code_base: u16,
    ) -> StallReport {
        let mut stalled_mask = 0u32;
        let mut newly_stalled_mask = 0u32;
        let mut longest_stall_us = 0u32;

        for ch in 0..CHANNELS {
            let timeout = self.timeouts_us[ch];
            if timeout == 0 || !self.seen[ch] {
                continue;
            }
            let elapsed = now_us.wrapping_sub(self.last_beat_us[ch]);
            if elapsed > self.max_gap_us[ch] {
                self.max_gap_us[ch] = elapsed;
            }
            if elapsed > timeout {
                if ch < 32 {
                    stalled_mask |= 1u32 << ch;
                }
                if !self.stalled[ch] {
                    self.stalled[ch] = true;
                    self.stall_counts[ch] = self.stall_counts[ch].saturating_add(1);
                    if ch < 32 {
                        newly_stalled_mask |= 1u32 << ch;
                    }
                    let code = fault_code_base.saturating_add(if ch > usize::from(u16::MAX) {
                        u16::MAX
                    } else {
                        ch as u16
                    });
                    let _ =
                        faults.record(now_us, subsystem, FaultEvent::SEVERITY_ERROR, code, elapsed);
                }
                if elapsed > longest_stall_us {
                    longest_stall_us = elapsed;
                }
            }
        }

        StallReport {
            stalled_mask,
            newly_stalled_mask,
            longest_stall_us,
        }
    }

    /// Returns `true` if `channel` is currently marked stalled.
    #[inline]
    pub const fn is_stalled(&self, channel: usize) -> bool {
        if channel < CHANNELS {
            self.stalled[channel]
        } else {
            false
        }
    }

    /// Returns `true` if any monitored channel is currently stalled.
    pub const fn any_stalled(&self) -> bool {
        let mut i = 0;
        while i < CHANNELS {
            if self.stalled[i] {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Bitmask of currently stalled channels (`bit i` = channel `i`, for `i < 32`).
    pub const fn stalled_mask(&self) -> u32 {
        let mut mask = 0u32;
        let limit = if CHANNELS < 32 { CHANNELS } else { 32 };
        let mut i = 0;
        while i < limit {
            if self.stalled[i] {
                mask |= 1u32 << i;
            }
            i += 1;
        }
        mask
    }

    /// Number of channels currently in the stalled state.
    pub const fn stalled_count(&self) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < CHANNELS {
            if self.stalled[i] {
                count += 1;
            }
            i += 1;
        }
        count
    }

    /// Total fresh stall transitions recorded for `channel`.
    #[inline]
    pub const fn stall_transitions(&self, channel: usize) -> u32 {
        if channel < CHANNELS {
            self.stall_counts[channel]
        } else {
            0
        }
    }

    /// Longest observed heartbeat gap / stall duration in microseconds for `channel`.
    #[inline]
    pub const fn max_gap_us(&self, channel: usize) -> u32 {
        if channel < CHANNELS {
            self.max_gap_us[channel]
        } else {
            0
        }
    }

    /// Longest heartbeat gap / stall duration in microseconds across all channels.
    pub const fn peak_stall_us(&self) -> u32 {
        let mut hi = 0u32;
        let mut i = 0;
        while i < CHANNELS {
            if self.max_gap_us[i] > hi {
                hi = self.max_gap_us[i];
            }
            i += 1;
        }
        hi
    }

    /// Formats a compact zero-`core::fmt` watchdog status string into `out`:
    /// `"WD:OK"` when healthy, or `"WD:STALL[CSI,LINK]"` listing all stalled channels using
    /// `labels[i]` (falling back to `"C<i>"` when `labels` is shorter or empty).
    pub fn format_hud<const N: usize>(&self, labels: &[&str], out: &mut StrBuf<N>) -> bool {
        if !self.any_stalled() {
            return out.push_str("WD:OK");
        }
        let mut ok = out.push_str("WD:STALL[");
        let mut first = true;
        for (idx, &is_stalled) in self.stalled.iter().enumerate() {
            if !is_stalled {
                continue;
            }
            if !first {
                ok &= out.push_byte(b',');
            }
            first = false;
            match labels.get(idx) {
                Some(label) if !label.is_empty() => ok &= out.push_str(label),
                _ => {
                    ok &= out.push_byte(b'C');
                    ok &= out.push_u32(idx as u32);
                }
            }
        }
        ok &= out.push_byte(b']');
        ok
    }

    /// Clears heartbeat timestamps, stall flags, peak gaps, and transition counts while keeping
    /// configured per-channel timeouts.
    pub fn reset(&mut self) {
        self.last_beat_us = [0; CHANNELS];
        self.max_gap_us = [0; CHANNELS];
        self.stall_counts = [0; CHANNELS];
        self.seen = [false; CHANNELS];
        self.stalled = [false; CHANNELS];
    }
}
