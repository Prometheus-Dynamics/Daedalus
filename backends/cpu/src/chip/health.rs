//! Zero-alloc per-subsystem heartbeat and deadline staleness monitor (`const fn`, `u32`
//! wraparound-safe) for bare-metal MCU dashboards.

/// Tracks per-subsystem heartbeat timestamps and deadline timeouts for up to 32 subsystems.
///
/// Uses wrapping `u32` tick timestamps (milliseconds or microseconds — caller chooses the unit)
/// and produces instant `u32` bitmasks (`stale_mask` / `ok_mask`) for HUD flags without heap
/// allocation or floats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthMonitor<const SUBSYSTEMS: usize> {
    default_timeout: u32,
    seen_mask: u32,
    last_beat: [u32; SUBSYSTEMS],
}

impl<const SUBSYSTEMS: usize> HealthMonitor<SUBSYSTEMS> {
    /// Bitmask covering all valid subsystem bits (`0..SUBSYSTEMS`).
    pub const ALL_MASK: u32 = if SUBSYSTEMS == 0 {
        0
    } else if SUBSYSTEMS >= 32 {
        u32::MAX
    } else {
        (1u32 << SUBSYSTEMS) - 1
    };

    /// Creates a monitor where all subsystems start stale until their first [`Self::heartbeat`].
    /// `const fn` for `static` placement.
    pub const fn new(default_timeout: u32) -> Self {
        const {
            assert!(
                SUBSYSTEMS <= 32,
                "HealthMonitor supports at most 32 subsystems"
            );
        }
        Self {
            default_timeout,
            seen_mask: 0,
            last_beat: [0; SUBSYSTEMS],
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        SUBSYSTEMS
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        SUBSYSTEMS == 0
    }

    #[inline]
    pub const fn default_timeout(&self) -> u32 {
        self.default_timeout
    }

    #[inline]
    pub fn set_default_timeout(&mut self, timeout: u32) {
        self.default_timeout = timeout;
    }

    /// Bitmask of subsystems that have reported at least one heartbeat since creation/reset.
    #[inline]
    pub const fn seen_mask(&self) -> u32 {
        self.seen_mask
    }

    /// Records a heartbeat for `subsystem` at wrapping timestamp `now`. Returns `false` if
    /// `subsystem >= SUBSYSTEMS`.
    #[inline]
    pub fn heartbeat(&mut self, subsystem: usize, now: u32) -> bool {
        let Some(slot) = self.last_beat.get_mut(subsystem) else {
            return false;
        };
        *slot = now;
        self.seen_mask |= 1u32 << subsystem;
        true
    }

    /// Elapsed ticks since `subsystem`'s last heartbeat (wrapping-safe), or `None` if never seen.
    #[inline]
    pub fn elapsed(&self, subsystem: usize, now: u32) -> Option<u32> {
        let &last = self.last_beat.get(subsystem)?;
        if (self.seen_mask & (1u32 << subsystem)) == 0 {
            return None;
        }
        Some(now.wrapping_sub(last))
    }

    /// Returns `true` if `subsystem` has reported a heartbeat within `timeout` ticks of `now`.
    #[inline]
    pub fn is_ok_within(&self, subsystem: usize, now: u32, timeout: u32) -> bool {
        self.elapsed(subsystem, now).is_some_and(|dt| dt <= timeout)
    }

    /// Returns `true` if `subsystem` has reported a heartbeat within `default_timeout` of `now`.
    #[inline]
    pub fn is_ok(&self, subsystem: usize, now: u32) -> bool {
        self.is_ok_within(subsystem, now, self.default_timeout)
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is healthy (seen and within
    /// `default_timeout`).
    #[inline]
    pub fn ok_mask(&self, now: u32) -> u32 {
        let mut mask = 0u32;
        for (i, &last) in self.last_beat.iter().enumerate() {
            let bit = 1u32 << i;
            if (self.seen_mask & bit) != 0 && now.wrapping_sub(last) <= self.default_timeout {
                mask |= bit;
            }
        }
        mask
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is stale (never seen or past
    /// `default_timeout`).
    #[inline]
    pub fn stale_mask(&self, now: u32) -> u32 {
        Self::ALL_MASK & !self.ok_mask(now)
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is stale against its own `timeouts[i]`.
    #[inline]
    pub fn stale_mask_per(&self, now: u32, timeouts: &[u32; SUBSYSTEMS]) -> u32 {
        let mut stale = 0u32;
        for (i, (&last, &limit)) in self.last_beat.iter().zip(timeouts.iter()).enumerate() {
            let bit = 1u32 << i;
            if (self.seen_mask & bit) == 0 || now.wrapping_sub(last) > limit {
                stale |= bit;
            }
        }
        stale
    }

    /// Returns `true` when every subsystem (`0..SUBSYSTEMS`) is within `default_timeout`.
    #[inline]
    pub fn all_ok(&self, now: u32) -> bool {
        self.stale_mask(now) == 0
    }

    /// Clears all heartbeat history while keeping `default_timeout`.
    pub fn reset(&mut self) {
        self.seen_mask = 0;
        self.last_beat = [0; SUBSYSTEMS];
    }
}
